//! Daemon bootstrap: delegated cgroup scope, single-instance lock, private
//! directories, Lightpanda pin check, reconciliation, then serving.

use std::fs;
use std::io::Read;
use std::os::fd::AsRawFd;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use sha2::{Digest, Sha256};
use tokio::net::UnixListener;
use tokio::sync::{mpsc, oneshot, watch};

use crate::config::Config;
use crate::memguard::MemorySource;
use crate::scheduler::{Msg, Scheduler};
use crate::store::Store;
use crate::supervisor::Supervisor;
use crate::supervisor::cgroup::{CgroupSupervisor, init_root};
use crate::sys;

pub const IN_SCOPE_ENV: &str = "BROWSERQ_IN_SCOPE";

/// Re-exec this process inside a fresh transient user scope with cgroup
/// delegation. `systemd-run --scope` execs the command itself, so the PID is
/// unchanged and the scope disappears once every process in it has exited.
pub fn reexec_in_scope(config_path: &Path) -> Result<std::convert::Infallible> {
    let exe = std::env::current_exe()?;
    let unit = format!("browserq-{}", sys::random_hex(4));
    let mut cmd = std::process::Command::new("systemd-run");
    if std::env::var_os("XDG_RUNTIME_DIR").is_none() {
        let dir = format!("/run/user/{}", sys::euid());
        if Path::new(&dir).exists() {
            cmd.env("XDG_RUNTIME_DIR", dir);
        }
    }
    cmd.args([
        "--user",
        "--scope",
        "--quiet",
        "--collect",
        "-p",
        "Delegate=yes",
        "--unit",
        &unit,
        "--",
    ])
    .arg(exe)
    .arg("daemon")
    .arg("--config")
    .arg(config_path)
    .env(IN_SCOPE_ENV, "1");
    let err = cmd.exec();
    Err(err).context("exec systemd-run --user --scope (is a systemd user manager running?)")
}

pub fn ensure_private_dir(p: &Path) -> Result<()> {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(p)
        .with_context(|| format!("creating {}", p.display()))?;
    fs::set_permissions(p, fs::Permissions::from_mode(0o700))?;
    Ok(())
}

/// Hold an exclusive flock for the daemon's lifetime: one daemon per state dir,
/// so reconciliation never races a live owner of the same jobs.
pub fn lock_state_dir(cfg: &Config) -> Result<fs::File> {
    let f = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(cfg.state_dir.join("daemon.lock"))?;
    // SAFETY: flock on an owned, open fd.
    let r = unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if r != 0 {
        bail!(
            "another browserq daemon holds {}",
            cfg.state_dir.join("daemon.lock").display()
        );
    }
    Ok(f)
}

pub fn sha256_file(p: &Path) -> Result<String> {
    let mut f = fs::File::open(p)?;
    let mut h = Sha256::new();
    let mut buf = vec![0u8; 1 << 20];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h.update(&buf[..n]);
    }
    Ok(h.finalize().iter().map(|b| format!("{b:02x}")).collect())
}

fn verify_lightpanda(cfg: &Config) -> bool {
    let Some(p) = &cfg.lightpanda_path else {
        return false;
    };
    let meta = match fs::metadata(p) {
        Ok(m) => m,
        Err(e) => {
            tracing::warn!(path = %p.display(), error = %e, "lightpanda unavailable");
            return false;
        }
    };
    if meta.permissions().mode() & 0o111 == 0 {
        tracing::warn!(path = %p.display(), "lightpanda not executable");
        return false;
    }
    if let Some(want) = &cfg.lightpanda_sha256 {
        match sha256_file(p) {
            Ok(got) if got.eq_ignore_ascii_case(want) => {}
            Ok(got) => {
                tracing::error!(%got, %want, "lightpanda sha256 mismatch; engine disabled");
                return false;
            }
            Err(e) => {
                tracing::error!(error = %e, "hashing lightpanda failed; engine disabled");
                return false;
            }
        }
    }
    true
}

/// Everything after process-level setup; shared by the real daemon and the
/// in-process test harness.
pub struct Running {
    pub tx: mpsc::UnboundedSender<Msg>,
    pub socket: PathBuf,
    stop: watch::Sender<bool>,
    server: tokio::task::JoinHandle<()>,
    scheduler: tokio::task::JoinHandle<()>,
}

impl Running {
    /// Stop accepting, cancel the queue, close active sessions (verified), exit.
    pub async fn shutdown(self, limit: Duration) {
        let _ = self.stop.send(true);
        let _ = self.server.await;
        let (rtx, rrx) = oneshot::channel();
        let _ = self.tx.send(Msg::Shutdown { reply: rtx });
        if tokio::time::timeout(limit, rrx).await.is_err() {
            tracing::warn!(
                "shutdown did not finish within {limit:?}; leaving state for reconciliation"
            );
        }
        self.scheduler.abort();
        let _ = fs::remove_file(&self.socket);
    }

    /// Simulate a crash for tests: stop everything without any cleanup.
    pub fn abort(self) {
        self.server.abort();
        self.scheduler.abort();
        let _ = fs::remove_file(&self.socket);
    }
}

pub async fn start(
    cfg: Arc<Config>,
    sup: Arc<dyn Supervisor>,
    mem: Arc<dyn MemorySource>,
    boot_id: String,
) -> Result<Running> {
    ensure_private_dir(&cfg.state_dir)?;
    ensure_private_dir(&cfg.runtime_dir)?;
    ensure_private_dir(&cfg.jobs_dir())?;
    ensure_private_dir(&cfg.artifacts_dir())?;
    let store = Store::open(&cfg.db_path())?;
    let instance = sys::random_hex(6);
    store.record_instance(&instance, std::process::id(), &boot_id, &sup.root())?;
    let (tx, rx) = mpsc::unbounded_channel();
    let mut sched = Scheduler::new(
        cfg.clone(),
        store,
        sup.clone(),
        mem,
        instance.clone(),
        boot_id,
        tx.clone(),
    );
    let report = sched.recover().await?;
    tracing::info!(
        instance = %instance,
        closed = report.sessions_closed,
        quarantined = report.sessions_quarantined,
        commands_outcome_unknown = report.commands_marked_unknown,
        orphans = report.orphans.len(),
        "reconciliation complete"
    );
    for (p, r) in &report.orphans {
        tracing::warn!(cgroup = %p.display(), result = ?r, "orphan job container reclaimed");
    }

    let socket = cfg.socket_path();
    match fs::remove_file(&socket) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e).context("removing stale socket"),
    }
    let listener = UnixListener::bind(&socket)?;
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o600))?;

    let scheduler = tokio::spawn(sched.run(rx));
    let (stop, stop_rx) = watch::channel(false);
    let server = tokio::spawn(crate::server::serve(
        listener,
        tx.clone(),
        sup,
        sys::euid(),
        stop_rx,
    ));
    Ok(Running {
        tx,
        socket,
        stop,
        server,
        scheduler,
    })
}

/// Entry point for `browserq daemon`. Called before any Tokio runtime exists so
/// the cgroup move happens while the process is single-threaded.
pub fn run(config_path: &Path, no_scope: bool) -> Result<()> {
    let config_path = fs::canonicalize(config_path)
        .with_context(|| format!("config {}", config_path.display()))?;
    let cfg = Arc::new(Config::load(&config_path)?);
    if !no_scope && std::env::var(IN_SCOPE_ENV).as_deref() != Ok("1") {
        reexec_in_scope(&config_path)?;
    }
    sys::set_umask_private();
    ensure_private_dir(&cfg.state_dir)?;
    let _lock = lock_state_dir(&cfg)?;
    let root = init_root().context("cgroup v2 delegation is required for supervision")?;
    let lightpanda_ok = verify_lightpanda(&cfg);
    tracing::info!(
        cgroup_root = %root.path.display(),
        controllers = ?root.controllers,
        lightpanda = lightpanda_ok,
        max_sessions = cfg.max_sessions,
        max_queue = cfg.max_queue,
        memory_guard = ?cfg.memory_guard,
        "browserq daemon starting"
    );
    let sup = Arc::new(CgroupSupervisor::new(root, cfg.clone(), lightpanda_ok));
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    rt.block_on(async move {
        let running = start(
            cfg.clone(),
            sup,
            Arc::new(crate::memguard::ProcMemory),
            sys::boot_id(),
        )
        .await?;
        tracing::info!(socket = %running.socket.display(), "listening");
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        let mut int = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
        tokio::select! {
            _ = term.recv() => {},
            _ = int.recv() => {},
        }
        let limit =
            cfg.cleanup_graceful_timeout + cfg.cleanup_verify_timeout + Duration::from_secs(5);
        running.shutdown(limit).await;
        tracing::info!("stopped");
        Ok(())
    })
}
