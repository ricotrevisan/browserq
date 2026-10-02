//! Linux cgroup v2 supervision.
//!
//! The daemon runs in a cgroup delegated to it (a transient
//! `systemd-run --user --scope -p Delegate=yes` scope). It moves itself into a
//! `daemon` leaf and gives every job its own sibling `job-<id>` cgroup. Every
//! agent-browser invocation is placed into the job cgroup *before exec*, so the
//! daemonized agent-browser server, Chrome/Lightpanda and helpers that re-parent
//! to PID 1 or call setsid (observed: chrome_crashpad_handler) stay inside it.
//! Cleanup is `cgroup.kill` + waiting for `populated 0` + `rmdir`; nothing is
//! ever signalled by PID or by process name.

use std::collections::HashSet;
use std::fs;
use std::io::{self, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio::process::Command;

use super::{CmdResult, JobHandle, Reclaim, Supervisor};
use crate::config::Config;
use crate::protocol::{CommandOutcome, Engine};

/// Fixed agent-browser session name; isolation comes from the per-job socket dir.
const AB_SESSION: &str = "s";
const SOCKET_PATH_MAX: usize = 107;

pub fn own_cgroup() -> Result<PathBuf> {
    let text = fs::read_to_string("/proc/self/cgroup")?;
    for line in text.lines() {
        if let Some(rel) = line.strip_prefix("0::") {
            return Ok(PathBuf::from("/sys/fs/cgroup").join(rel.trim_start_matches('/')));
        }
    }
    bail!("no cgroup v2 entry in /proc/self/cgroup (cgroup v2 unified hierarchy required)")
}

pub struct CgroupRoot {
    pub path: PathBuf,
    pub controllers: Vec<String>,
}

/// Move this (still single-threaded) process into `<own>/daemon` and enable
/// memory/pids accounting for job cgroups. Fails if the cgroup is not writable,
/// i.e. not delegated to this user.
pub fn init_root() -> Result<CgroupRoot> {
    let root = own_cgroup()?;
    let leaf = root.join("daemon");
    match fs::DirBuilder::new().mode(0o755).create(&leaf) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => {}
        Err(e) => {
            return Err(e).with_context(|| {
                format!(
                    "cannot create {} (cgroup not delegated to this user?)",
                    leaf.display()
                )
            });
        }
    }
    fs::write(leaf.join("cgroup.procs"), "0").context("moving daemon into its leaf cgroup")?;
    let available = fs::read_to_string(root.join("cgroup.controllers")).unwrap_or_default();
    let mut enabled = vec![];
    for c in ["memory", "pids"] {
        if available.split_whitespace().any(|a| a == c)
            && fs::write(root.join("cgroup.subtree_control"), format!("+{c}")).is_ok()
        {
            enabled.push(c.to_string());
        }
    }
    Ok(CgroupRoot {
        path: root,
        controllers: enabled,
    })
}

pub struct CgroupSupervisor {
    root: PathBuf,
    cfg: Arc<Config>,
    lightpanda_ok: bool,
    memory_controller: bool,
}

impl CgroupSupervisor {
    pub fn new(root: CgroupRoot, cfg: Arc<Config>, lightpanda_ok: bool) -> CgroupSupervisor {
        CgroupSupervisor {
            memory_controller: root.controllers.iter().any(|c| c == "memory"),
            root: root.path,
            cfg,
            lightpanda_ok,
        }
    }

    fn base_args(&self, h: &JobHandle) -> Vec<String> {
        // Identical on every invocation: agent-browser relaunches the browser
        // (losing page state) when launch options change between commands.
        let backstop =
            self.cfg.idle_timeout + self.cfg.max_command_timeout + Duration::from_secs(60);
        let mut a = vec![
            "--config".to_string(),
            h.job_dir
                .join("agent-browser.json")
                .to_string_lossy()
                .into_owned(),
            "--session".into(),
            AB_SESSION.into(),
            "--idle-timeout".into(),
            backstop.as_millis().to_string(),
            "--engine".into(),
            h.engine.as_str().into(),
        ];
        if h.engine == Engine::Lightpanda
            && let Some(lp) = &self.cfg.lightpanda_path
        {
            a.push("--executable-path".into());
            a.push(lp.to_string_lossy().into_owned());
        }
        a
    }

    async fn spawn_in_job(
        &self,
        h: &JobHandle,
        args: &[String],
        timeout: Duration,
        max_output: usize,
    ) -> CmdResult {
        let started = Instant::now();
        let fail = |msg: String| CmdResult {
            outcome: CommandOutcome::SpawnFailed,
            exit_code: None,
            stdout: String::new(),
            stderr: msg,
            truncated: false,
            duration: started.elapsed(),
        };
        let procs = match fs::OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_CLOEXEC)
            .open(h.cgroup_path.join("cgroup.procs"))
        {
            Ok(f) => f,
            Err(e) => return fail(format!("browserq: job cgroup unavailable: {e}")),
        };
        let procs_fd = procs.as_raw_fd();

        let mut cmd = Command::new(&self.cfg.agent_browser_path);
        cmd.args(self.base_args(h))
            .args(args)
            .env_clear()
            .env("PATH", "/usr/local/bin:/usr/bin:/bin")
            .env("HOME", h.job_dir.join("home"))
            .env("TMPDIR", h.job_dir.join("tmp"))
            .env("LANG", "C.UTF-8")
            .env("AGENT_BROWSER_SOCKET_DIR", h.job_dir.join("sock"))
            .env("AGENT_BROWSER_SCREENSHOT_DIR", &h.artifacts_dir)
            .env("LIGHTPANDA_DISABLE_TELEMETRY", "true")
            .current_dir(&h.job_dir)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .process_group(0)
            .kill_on_drop(true);
        // SAFETY: only async-signal-safe write(2) on an fd opened before fork.
        unsafe {
            cmd.pre_exec(move || {
                let r = libc::write(procs_fd, b"0".as_ptr().cast(), 1);
                if r == 1 {
                    Ok(())
                } else {
                    Err(io::Error::last_os_error())
                }
            });
        }
        h.launched.store(true, Ordering::SeqCst);
        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(e) => return fail(format!("browserq: failed to start agent-browser: {e}")),
        };
        drop(procs);
        let out = tokio::spawn(read_capped(child.stdout.take().unwrap(), max_output));
        let err = tokio::spawn(read_capped(child.stderr.take().unwrap(), max_output));

        let (status, timed_out) = tokio::select! {
            s = child.wait() => (s.ok(), false),
            _ = tokio::time::sleep(timeout) => {
                // Only the direct, unreaped child is signalled (no PID-reuse hazard).
                let _ = child.start_kill();
                (child.wait().await.ok(), true)
            }
        };
        // The client normally closes its pipes on exit; never hang on a
        // descendant that might have inherited them.
        let grace = Duration::from_millis(500);
        let (stdout, t1) = tokio::time::timeout(grace, out)
            .await
            .ok()
            .and_then(|r| r.ok())
            .unwrap_or_else(|| (Vec::new(), true));
        let (stderr, t2) = tokio::time::timeout(grace, err)
            .await
            .ok()
            .and_then(|r| r.ok())
            .unwrap_or_else(|| (Vec::new(), true));

        let (outcome, exit_code) = match (timed_out, status) {
            (true, _) => (CommandOutcome::TimedOut, None),
            (false, Some(s)) if s.success() => (CommandOutcome::Succeeded, Some(0)),
            (false, Some(s)) if s.signal().is_some() => (CommandOutcome::Killed, None),
            (false, Some(s)) => (CommandOutcome::Failed, s.code()),
            (false, None) => (CommandOutcome::OutcomeUnknown, None),
        };
        CmdResult {
            outcome,
            exit_code,
            stdout: String::from_utf8_lossy(&stdout).into_owned(),
            stderr: String::from_utf8_lossy(&stderr).into_owned(),
            truncated: t1 || t2,
            duration: started.elapsed(),
        }
    }

    fn remove_job_dir(&self, dir: &Path) {
        // Only ever remove directories under our own jobs dir.
        if dir.starts_with(self.cfg.jobs_dir()) && dir != self.cfg.jobs_dir() {
            let _ = fs::remove_dir_all(dir);
        }
    }
}

async fn read_capped<R: AsyncRead + Unpin>(mut r: R, cap: usize) -> (Vec<u8>, bool) {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    let mut truncated = false;
    loop {
        match r.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(n) => {
                let room = cap.saturating_sub(buf.len());
                buf.extend_from_slice(&chunk[..n.min(room)]);
                if n > room {
                    truncated = true;
                }
            }
        }
    }
    (buf, truncated)
}

fn populated(cg: &Path) -> io::Result<bool> {
    let ev = fs::read_to_string(cg.join("cgroup.events"))?;
    Ok(ev.lines().any(|l| l.trim() == "populated 1"))
}

/// Kill every process in `cg` (and its descendants), wait for the kernel to
/// report it empty, then remove it. Returns Ok(false) if it never existed.
pub async fn kill_and_verify(cg: &Path, verify_timeout: Duration) -> Result<bool, String> {
    if !cg.exists() {
        return Ok(false);
    }
    match fs::OpenOptions::new()
        .write(true)
        .open(cg.join("cgroup.kill"))
        .and_then(|mut f| f.write_all(b"1"))
    {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(format!("cgroup.kill failed: {e}")),
    }
    let deadline = Instant::now() + verify_timeout;
    loop {
        match populated(cg) {
            Ok(false) => break,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(true),
            Ok(true) | Err(_) if Instant::now() >= deadline => {
                return Err(format!(
                    "processes still present in {} after {:?}",
                    cg.display(),
                    verify_timeout
                ));
            }
            _ => tokio::time::sleep(Duration::from_millis(20)).await,
        }
    }
    remove_cgroup_tree(cg).map_err(|e| format!("rmdir {}: {e}", cg.display()))?;
    Ok(true)
}

fn remove_cgroup_tree(cg: &Path) -> io::Result<()> {
    if let Ok(rd) = fs::read_dir(cg) {
        for e in rd.flatten() {
            if e.file_type().map(|t| t.is_dir()).unwrap_or(false) {
                remove_cgroup_tree(&e.path())?;
            }
        }
    }
    match fs::remove_dir(cg) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        r => r,
    }
}

fn mkdir_private(p: &Path) -> io::Result<()> {
    fs::DirBuilder::new().recursive(true).mode(0o700).create(p)
}

fn read_u64(p: &Path) -> Option<u64> {
    fs::read_to_string(p).ok()?.trim().parse().ok()
}

#[async_trait]
impl Supervisor for CgroupSupervisor {
    fn root(&self) -> String {
        self.root.to_string_lossy().into_owned()
    }

    fn engines(&self) -> Vec<Engine> {
        let mut e = vec![Engine::Chrome];
        if self.lightpanda_ok {
            e.push(Engine::Lightpanda);
        }
        e
    }

    fn plan(&self, job_id: &str) -> (PathBuf, PathBuf) {
        (
            self.root.join(format!("job-{job_id}")),
            self.cfg.jobs_dir().join(job_id),
        )
    }

    fn prepare(&self, job_id: &str, engine: Engine) -> Result<JobHandle, String> {
        if engine == Engine::Lightpanda && !self.lightpanda_ok {
            return Err("lightpanda engine is not configured".into());
        }
        let (cg, job_dir) = self.plan(job_id);
        let artifacts = self.cfg.artifacts_dir().join(job_id);
        let sock = job_dir.join("sock");
        if sock.join(format!("{AB_SESSION}.sock")).as_os_str().len() > SOCKET_PATH_MAX {
            return Err(format!("socket path too long under {}", sock.display()));
        }
        for d in [
            &job_dir.join("home"),
            &job_dir.join("tmp"),
            &job_dir.join("secrets"),
            &sock,
            &artifacts,
        ] {
            mkdir_private(d).map_err(|e| format!("creating {}: {e}", d.display()))?;
        }
        // An empty explicit config stops agent-browser loading the user's
        // ~/.agent-browser/config.json or a project agent-browser.json.
        fs::write(job_dir.join("agent-browser.json"), "{}\n").map_err(|e| e.to_string())?;
        fs::create_dir(&cg).map_err(|e| format!("creating {}: {e}", cg.display()))?;
        let ino = fs::metadata(&cg).map_err(|e| e.to_string())?.ino();
        if let Some(max) = self
            .cfg
            .job_memory_max_bytes
            .filter(|_| self.memory_controller)
        {
            fs::write(cg.join("memory.max"), max.to_string())
                .map_err(|e| format!("memory.max: {e}"))?;
            // OOM inside a job takes down the whole job, never a half-browser.
            let _ = fs::write(cg.join("memory.oom.group"), "1");
        }
        Ok(JobHandle {
            job_id: job_id.to_string(),
            engine,
            cgroup_path: cg,
            cgroup_ino: ino,
            job_dir,
            artifacts_dir: artifacts,
            launched: Arc::new(AtomicBool::new(false)),
            stream_disabled: Arc::new(AtomicBool::new(false)),
        })
    }

    async fn run(&self, h: &JobHandle, args: &[String], timeout: Duration) -> CmdResult {
        let r = self
            .spawn_in_job(h, args, timeout, self.cfg.max_output_bytes)
            .await;
        // agent-browser always opens a loopback WebSocket stream server for a
        // new daemon; turn it off once the daemon exists.
        if r.outcome == CommandOutcome::Succeeded && !h.stream_disabled.swap(true, Ordering::SeqCst)
        {
            let d = self
                .spawn_in_job(
                    h,
                    &["stream".into(), "disable".into()],
                    Duration::from_secs(10),
                    4096,
                )
                .await;
            if d.outcome != CommandOutcome::Succeeded {
                tracing::warn!(job = %h.job_id, outcome = d.outcome.as_str(), "stream disable failed");
            }
        }
        r
    }

    async fn cleanup(&self, h: &JobHandle, graceful: bool) -> Result<(), String> {
        if graceful && h.launched.load(Ordering::SeqCst) && h.cgroup_path.exists() {
            let r = self
                .spawn_in_job(
                    h,
                    &["close".into()],
                    self.cfg.cleanup_graceful_timeout,
                    4096,
                )
                .await;
            tracing::debug!(job = %h.job_id, outcome = r.outcome.as_str(), "graceful close");
        }
        // Always kill: graceful close does not cover every helper, and the
        // kernel's populated flag is the only proof that nothing is left.
        kill_and_verify(&h.cgroup_path, self.cfg.cleanup_verify_timeout).await?;
        self.remove_job_dir(&h.job_dir);
        Ok(())
    }

    async fn reclaim(
        &self,
        cg: &Path,
        expected_ino: Option<u64>,
        job_dir: Option<&Path>,
    ) -> Reclaim {
        let r = match fs::metadata(cg) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Reclaim::Gone,
            Err(e) => return Reclaim::Failed(format!("stat {}: {e}", cg.display())),
            Ok(m) if expected_ino.is_some_and(|i| i != m.ino()) => return Reclaim::Foreign,
            Ok(_) => match kill_and_verify(cg, self.cfg.cleanup_verify_timeout).await {
                Ok(_) => Reclaim::Reclaimed,
                Err(e) => return Reclaim::Failed(e),
            },
        };
        if let Some(d) = job_dir {
            self.remove_job_dir(d);
        }
        r
    }

    async fn reclaim_orphans(
        &self,
        roots: &[String],
        known: &HashSet<PathBuf>,
    ) -> Vec<(PathBuf, Reclaim)> {
        let mut out = vec![];
        for root in roots {
            let root = PathBuf::from(root);
            let Ok(rd) = fs::read_dir(&root) else {
                continue;
            };
            for e in rd.flatten() {
                let name = e.file_name().to_string_lossy().into_owned();
                let p = e.path();
                if name.starts_with("job-") && !known.contains(&p) {
                    let job_dir = self.cfg.jobs_dir().join(name.trim_start_matches("job-"));
                    let r = self.reclaim(&p, None, Some(&job_dir)).await;
                    out.push((p, r));
                }
            }
            // The old daemon leaf is empty once its process is gone.
            let _ = fs::remove_dir(root.join("daemon"));
        }
        out
    }

    fn stage_secret(&self, h: &JobHandle, content: &[u8]) -> Result<PathBuf, String> {
        let p = h
            .job_dir
            .join("secrets")
            .join(format!("cookies-{}", crate::sys::random_hex(8)));
        let mut f = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&p)
            .map_err(|e| format!("staging cookie file: {e}"))?;
        f.write_all(content)
            .map_err(|e| format!("staging cookie file: {e}"))?;
        Ok(p)
    }

    fn discard_secret(&self, path: &Path) {
        if path.starts_with(self.cfg.jobs_dir()) {
            let _ = fs::remove_file(path);
        }
    }

    fn usage(&self, h: &JobHandle) -> (Option<u64>, Option<u64>) {
        (
            read_u64(&h.cgroup_path.join("memory.current")),
            read_u64(&h.cgroup_path.join("pids.current")),
        )
    }
}
