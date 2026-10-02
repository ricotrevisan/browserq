//! Real daemon + real CLI + real cgroup supervision, with a stand-in
//! agent-browser that daemonizes the way the real one was observed to:
//! the "server" calls setsid and re-parents away from the CLI, and a helper
//! double-forks out of that session (as chrome_crashpad_handler does).
//!
//! Needs a systemd user manager with cgroup v2 delegation. When that is not
//! available the tests print SKIPPED and pass without asserting anything.

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use browserq::store::Store;
use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_browserq");

fn systemd_user_available() -> bool {
    let mut c = Command::new("systemd-run");
    if std::env::var_os("XDG_RUNTIME_DIR").is_none() {
        c.env(
            "XDG_RUNTIME_DIR",
            format!("/run/user/{}", unsafe { libc::geteuid() }),
        );
    }
    c.args([
        "--user",
        "--scope",
        "--quiet",
        "--collect",
        "-p",
        "Delegate=yes",
        "true",
    ])
    .stdout(Stdio::null())
    .stderr(Stdio::null())
    .status()
    .map(|s| s.success())
    .unwrap_or(false)
}

const FAKE_AB: &str = r#"#!/bin/bash
# Stand-in for agent-browser used by browserq's cgroup tests.
env | cut -d= -f1 | sort > "__DIR__/env.log"
args=()
while [ $# -gt 0 ]; do
  case "$1" in
    --config|--session|--idle-timeout|--engine|--executable-path) shift 2;;
    --json) shift;;
    *) args+=("$1"); shift;;
  esac
done
SD="$AGENT_BROWSER_SOCKET_DIR"
record() { echo "$1 $(cut -d' ' -f22 /proc/$1/stat)" >> "__DIR__/pids.log"; }
ensure_daemon() {
  if [ -f "$SD/s.pid" ] && kill -0 "$(cat "$SD/s.pid")" 2>/dev/null; then return; fi
  setsid bash -c 'echo $$ > "'"$SD"'/s.pid"; exec sleep 1000' </dev/null >/dev/null 2>&1 &
  ( setsid bash -c 'echo $$ > "'"$SD"'/helper.pid"; exec sleep 1001' </dev/null >/dev/null 2>&1 & )
  for i in $(seq 50); do [ -s "$SD/s.pid" ] && [ -s "$SD/helper.pid" ] && break; sleep 0.02; done
  record "$(cat "$SD/s.pid")"; record "$(cat "$SD/helper.pid")"
}
case "${args[0]}" in
  close) [ -f "$SD/s.pid" ] && kill "$(cat "$SD/s.pid")"; echo closed;;   # leaves the helper behind
  wait) ensure_daemon; sleep $(( ${args[1]} / 1000 )); echo waited;;
  stream) echo "stream ${args[1]}";;
  cookies)
    if [ "${args[1]}" = set ]; then
      f="${args[3]}"
      echo "$(stat -c %a "$f") $(sha256sum < "$f" | cut -d' ' -f1) ${args[4]} ${args[5]} $f" > "__DIR__/cookie.log"
      echo "✓ Done"
    else
      echo "✓ Cookies cleared"
    fi;;
  *) ensure_daemon; echo "fake:${args[*]}";;
esac
"#;

struct Daemon {
    dir: TempDir,
    child: Option<Child>,
    scope_root: Option<PathBuf>,
    cfg_path: PathBuf,
}

impl Daemon {
    fn new() -> Daemon {
        let dir = TempDir::new().unwrap();
        let ab = dir.path().join("fake-agent-browser");
        fs::write(
            &ab,
            FAKE_AB.replace("__DIR__", &dir.path().to_string_lossy()),
        )
        .unwrap();
        fs::set_permissions(&ab, fs::Permissions::from_mode(0o755)).unwrap();
        let cfg_path = dir.path().join("browserq.toml");
        fs::write(
            &cfg_path,
            format!(
                r#"
state_dir = "{d}/state"
runtime_dir = "{d}/run"
max_sessions = 1
max_queue = 4
idle_timeout = "60s"
max_session_lifetime = "5m"
default_command_timeout = "20s"
max_command_timeout = "60s"
cleanup_graceful_timeout = "3s"
cleanup_verify_timeout = "5s"
quarantine_retry_interval = "1s"
agent_browser_path = "{ab}"
"#,
                d = dir.path().display(),
                ab = ab.display()
            ),
        )
        .unwrap();
        let mut d = Daemon {
            dir,
            child: None,
            scope_root: None,
            cfg_path,
        };
        d.spawn();
        d
    }

    fn spawn(&mut self) {
        let log = fs::File::create(self.dir.path().join(format!(
            "daemon-{}.log",
            Instant::now().elapsed().as_nanos()
        )))
        .unwrap();
        let child = Command::new(BIN)
            .args(["daemon", "--config"])
            .arg(&self.cfg_path)
            .env_remove("BROWSERQ_IN_SCOPE")
            .stdout(Stdio::null())
            .stderr(log)
            .spawn()
            .unwrap();
        let pid = child.id();
        self.child = Some(child);
        // Ready = re-exec'd into its scope's leaf and accepting connections
        // (a crashed predecessor may have left a stale socket file behind).
        let deadline = Instant::now() + Duration::from_secs(15);
        let rel = loop {
            let cg = fs::read_to_string(format!("/proc/{pid}/cgroup")).unwrap_or_default();
            let rel = cg.trim().strip_prefix("0::").unwrap_or("").to_string();
            if rel.ends_with("/daemon")
                && std::os::unix::net::UnixStream::connect(self.socket()).is_ok()
            {
                break rel;
            }
            assert!(Instant::now() < deadline, "daemon did not start: {rel}");
            std::thread::sleep(Duration::from_millis(50));
        };
        assert!(rel.ends_with("/daemon"), "daemon not in its leaf: {rel}");
        assert!(
            rel.contains("browserq-"),
            "daemon not in a browserq scope: {rel}"
        );
        self.scope_root = Some(
            Path::new("/sys/fs/cgroup")
                .join(rel.trim_start_matches('/'))
                .parent()
                .unwrap()
                .to_path_buf(),
        );
    }

    fn socket(&self) -> PathBuf {
        self.dir.path().join("run/browserq.sock")
    }

    fn cli(&self, args: &[&str]) -> Output {
        Command::new(BIN)
            .arg("--socket")
            .arg(self.socket())
            .args(args)
            .output()
            .unwrap()
    }

    fn pid(&self) -> u32 {
        self.child.as_ref().unwrap().id()
    }

    fn kill9(&mut self) -> PathBuf {
        let mut c = self.child.take().unwrap();
        c.kill().unwrap();
        c.wait().unwrap();
        self.scope_root.clone().unwrap()
    }

    fn terminate(&mut self) {
        if let Some(mut c) = self.child.take() {
            unsafe { libc::kill(c.id() as i32, libc::SIGTERM) };
            let deadline = Instant::now() + Duration::from_secs(20);
            while c.try_wait().unwrap().is_none() {
                if Instant::now() > deadline {
                    let _ = c.kill();
                    break;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            let _ = c.wait();
        }
    }

    fn recorded_pids(&self) -> Vec<(u32, String)> {
        fs::read_to_string(self.dir.path().join("pids.log"))
            .unwrap_or_default()
            .lines()
            .map(|l| {
                let mut it = l.split_whitespace();
                (
                    it.next().unwrap().parse().unwrap(),
                    it.next().unwrap().to_string(),
                )
            })
            .collect()
    }

    fn store(&self) -> Store {
        Store::open(&self.dir.path().join("state/browserq.sqlite3")).unwrap()
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        self.terminate();
        // Last resort for a failed test: kill exactly this test's scope.
        if let Some(root) = &self.scope_root {
            let _ = fs::write(root.join("cgroup.kill"), "1");
        }
    }
}

/// Alive with the same start time as when recorded (PID-reuse safe).
fn alive(pid: u32, starttime: &str) -> bool {
    fs::read_to_string(format!("/proc/{pid}/stat"))
        .map(|s| {
            let after = &s[s.rfind(')').unwrap() + 2..];
            after.split_whitespace().nth(19) == Some(starttime)
        })
        .unwrap_or(false)
}

fn cgroup_of(pid: u32) -> String {
    fs::read_to_string(format!("/proc/{pid}/cgroup")).unwrap_or_default()
}

fn stdout(o: &Output) -> String {
    String::from_utf8_lossy(&o.stdout).trim().to_string()
}

fn mode(p: &Path) -> u32 {
    fs::metadata(p).unwrap().permissions().mode() & 0o777
}

#[test]
fn cli_daemon_contains_and_cleans_daemonized_descendants() {
    if !systemd_user_available() {
        eprintln!("SKIPPED: systemd user manager with delegation unavailable");
        return;
    }
    let d = Daemon::new();
    let st = d.dir.path().join("state");
    assert_eq!(mode(&st), 0o700);
    assert_eq!(mode(&d.dir.path().join("run")), 0o700);
    assert_eq!(mode(&d.socket()), 0o600);
    assert_eq!(mode(&st.join("browserq.sqlite3")), 0o600);

    let o = d.cli(&["--agent", "t", "start", "--wait", "5s"]);
    assert!(o.status.success(), "{o:?}");
    let job = stdout(&o);

    let o = d.cli(&[
        "--agent",
        "t",
        "exec",
        &job,
        "--",
        "open",
        "https://example.com/",
    ]);
    assert!(o.status.success(), "{o:?}");
    assert_eq!(stdout(&o), "fake:open https://example.com/");

    let pids = d.recorded_pids();
    assert_eq!(pids.len(), 2, "server + escaped helper");
    for (pid, start) in &pids {
        assert!(alive(*pid, start));
        assert!(
            cgroup_of(*pid).contains(&format!("job-{job}")),
            "pid {pid} escaped the job cgroup: {}",
            cgroup_of(*pid)
        );
    }
    // The helper really left the CLI's session and process group.
    let env = fs::read_to_string(d.dir.path().join("env.log")).unwrap();
    for k in [
        "HOME",
        "TMPDIR",
        "AGENT_BROWSER_SOCKET_DIR",
        "LIGHTPANDA_DISABLE_TELEMETRY",
    ] {
        assert!(env.lines().any(|l| l == k), "missing {k}");
    }
    assert!(
        !env.lines()
            .any(|l| l == "AGENT_BROWSER_CDP" || l == "XDG_RUNTIME_DIR")
    );

    // Unsafe passthrough is refused by the real CLI path.
    let o = d.cli(&[
        "--agent",
        "t",
        "exec",
        &job,
        "--",
        "get",
        "url",
        "--session",
        "other",
    ]);
    assert_eq!(o.status.code(), Some(65), "{o:?}");
    // Another agent namespace cannot touch the job.
    let o = d.cli(&["--agent", "intruder", "close", &job]);
    assert_eq!(o.status.code(), Some(66), "{o:?}");

    let o = d.cli(&["--agent", "t", "status", "--json"]);
    let v: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert_eq!(v["leased"], 1);
    assert!(v["sessions"][0]["tasks"].as_u64().unwrap() >= 2);

    let o = d.cli(&["--agent", "t", "close", &job]);
    assert!(o.status.success(), "{o:?}");
    for (pid, start) in &pids {
        assert!(!alive(*pid, start), "pid {pid} survived close");
    }
    let root = d.scope_root.clone().unwrap();
    assert!(!root.join(format!("job-{job}")).exists());
    assert!(!st.join("jobs").join(&job).exists());
    assert_eq!(
        d.store()
            .session(&job)
            .unwrap()
            .unwrap()
            .close_reason
            .as_deref(),
        Some("closed_by_owner")
    );
}

#[test]
fn daemon_crash_then_restart_reclaims_owned_processes_without_replay() {
    if !systemd_user_available() {
        eprintln!("SKIPPED: systemd user manager with delegation unavailable");
        return;
    }
    let mut d = Daemon::new();
    let job = stdout(&d.cli(&["--agent", "t", "start"]));
    assert!(
        d.cli(&[
            "--agent",
            "t",
            "exec",
            &job,
            "--",
            "open",
            "https://example.com/"
        ])
        .status
        .success()
    );
    // A long command is in flight when the daemon is SIGKILLed.
    let inflight = Command::new(BIN)
        .arg("--socket")
        .arg(d.socket())
        .args(["--agent", "t", "exec", &job, "--", "wait", "30000"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(400));
    let old_root = d.kill9();
    let pids = d.recorded_pids();
    assert_eq!(pids.len(), 2);
    for (pid, start) in &pids {
        assert!(
            alive(*pid, start),
            "job processes should outlive a crashed daemon"
        );
    }
    assert!(old_root.join(format!("job-{job}")).exists());

    d.spawn();
    for (pid, start) in &pids {
        assert!(!alive(*pid, start), "pid {pid} not reclaimed after restart");
    }
    assert!(!old_root.join(format!("job-{job}")).exists());
    let row = d.store().session(&job).unwrap().unwrap();
    assert_eq!(row.state, "closed");
    assert_eq!(
        row.close_reason.as_deref(),
        Some("daemon_restart_reclaimed")
    );
    let cmds = d.store().commands_of(&job).unwrap();
    assert_eq!(
        cmds,
        vec![
            ("open".to_string(), "succeeded".to_string()),
            ("wait".to_string(), "outcome_unknown".to_string())
        ]
    );
    // The crashed instance's scope empties and is collected by systemd.
    let deadline = Instant::now() + Duration::from_secs(5);
    while old_root.exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(!old_root.exists(), "old scope not collected");
    drop(inflight);

    // Capacity is available to a replacement only now; no command was replayed.
    let o = d.cli(&["--agent", "t", "start", "--wait", "5s"]);
    assert!(o.status.success(), "{o:?}");
    let new_job = stdout(&o);
    assert!(d.store().commands_of(&new_job).unwrap().is_empty());
    assert_eq!(d.recorded_pids().len(), 2, "nothing re-ran after restart");
}

#[test]
fn sigterm_closes_sessions_and_releases_everything() {
    if !systemd_user_available() {
        eprintln!("SKIPPED: systemd user manager with delegation unavailable");
        return;
    }
    let mut d = Daemon::new();
    let job = stdout(&d.cli(&["--agent", "t", "start"]));
    assert!(
        d.cli(&["--agent", "t", "exec", &job, "--", "snapshot"])
            .status
            .success()
    );
    let pids = d.recorded_pids();
    let root = d.scope_root.clone().unwrap();
    let pid = d.pid();
    d.terminate();
    for (p, s) in &pids {
        assert!(!alive(*p, s));
    }
    assert!(!Path::new(&format!("/proc/{pid}")).exists());
    let row = d.store().session(&job).unwrap().unwrap();
    assert_eq!(row.close_reason.as_deref(), Some("daemon_shutdown"));
    assert!(!d.socket().exists());
    let deadline = Instant::now() + Duration::from_secs(5);
    while root.exists() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(!root.exists(), "daemon scope not collected after exit");
}

#[test]
fn second_daemon_on_same_state_is_refused() {
    if !systemd_user_available() {
        eprintln!("SKIPPED: systemd user manager with delegation unavailable");
        return;
    }
    let d = Daemon::new();
    let o = Command::new(BIN)
        .args(["daemon", "--config"])
        .arg(&d.cfg_path)
        .output()
        .unwrap();
    assert!(!o.status.success());
    assert!(
        String::from_utf8_lossy(&o.stderr).contains("another browserq daemon"),
        "{o:?}"
    );
}

#[test]
fn cookie_import_stages_private_file_and_removes_it() {
    if !systemd_user_available() {
        eprintln!("SKIPPED: systemd user manager with delegation unavailable");
        return;
    }
    let d = Daemon::new();
    let job = stdout(&d.cli(&["--agent", "t", "start"]));
    let secret = "sid=VERYSECRETSESSIONVALUE; theme=dark\n";
    let file = d.dir.path().join("cookies.txt");
    fs::write(&file, secret).unwrap();
    let o = d.cli(&[
        "--agent",
        "t",
        "cookies",
        "import",
        &job,
        file.to_str().unwrap(),
        "--domain",
        "example.com",
    ]);
    assert!(o.status.success(), "{o:?}");
    let log = fs::read_to_string(d.dir.path().join("cookie.log")).unwrap();
    let parts: Vec<&str> = log.split_whitespace().collect();
    assert_eq!(parts[0], "600", "staged file mode");
    let want = Command::new("sha256sum").arg(&file).output().unwrap();
    assert_eq!(
        parts[1],
        String::from_utf8_lossy(&want.stdout)
            .split_whitespace()
            .next()
            .unwrap()
    );
    assert_eq!(&parts[2..4], ["--domain", "example.com"]);
    let staged = Path::new(parts[4]);
    assert!(staged.starts_with(d.dir.path().join("state/jobs").join(&job).join("secrets")));
    assert!(
        !staged.exists(),
        "staged cookie file not removed after the command"
    );

    // Missing scope is refused by the CLI before anything is sent.
    let o = d.cli(&[
        "--agent",
        "t",
        "cookies",
        "import",
        &job,
        file.to_str().unwrap(),
    ]);
    assert!(!o.status.success());
    // stdin works too.
    let mut c = Command::new(BIN)
        .arg("--socket")
        .arg(d.socket())
        .args([
            "--agent",
            "t",
            "cookies",
            "import",
            &job,
            "-",
            "--url",
            "https://example.com/",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    use std::io::Write;
    c.stdin
        .take()
        .unwrap()
        .write_all(secret.as_bytes())
        .unwrap();
    assert!(c.wait_with_output().unwrap().status.success());
    assert!(
        d.cli(&["--agent", "t", "cookies", "clear", &job])
            .status
            .success()
    );
    assert!(d.cli(&["--agent", "t", "close", &job]).status.success());
    assert!(!d.dir.path().join("state/jobs").join(&job).exists());

    // The value never reaches the database or the daemon log.
    let mut hay = Vec::new();
    for e in fs::read_dir(d.dir.path()).unwrap().flatten() {
        if e.file_name().to_string_lossy().starts_with("daemon-") {
            hay.extend(fs::read(e.path()).unwrap());
        }
    }
    for f in ["state/browserq.sqlite3", "state/browserq.sqlite3-wal"] {
        if let Ok(b) = fs::read(d.dir.path().join(f)) {
            hay.extend(b);
        }
    }
    assert!(!String::from_utf8_lossy(&hay).contains("VERYSECRET"));
    let cmds = d.store().commands_of(&job).unwrap();
    let verbs: Vec<&str> = cmds.iter().map(|(v, _)| v.as_str()).collect();
    assert_eq!(verbs, ["cookies import", "cookies import", "cookies clear"]);
}
