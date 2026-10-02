//! Real agent-browser + Chrome/Lightpanda probes through the real daemon and
//! CLI. Opt-in because they need network access, the installed browsers and a
//! systemd user manager:
//!
//!   BROWSERQ_REAL_BROWSER_TESTS=1 cargo test --test real_browsers -- --nocapture --test-threads=1
//!
//! Optional: BROWSERQ_AGENT_BROWSER (default ~/.local/bin/agent-browser),
//! BROWSERQ_LIGHTPANDA (default pilot-assets/lightpanda/1.0.0/lightpanda).

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::time::{Duration, Instant};

use tempfile::TempDir;

const BIN: &str = env!("CARGO_BIN_EXE_browserq");
const LIGHTPANDA_SHA256: &str = "aa5a4b8ed53d1e38b3c73f5b2647d0a84a82e6744557f45f9a9c85858aa031c3";

fn enabled() -> bool {
    if std::env::var("BROWSERQ_REAL_BROWSER_TESTS").as_deref() != Ok("1") {
        eprintln!("SKIPPED: set BROWSERQ_REAL_BROWSER_TESTS=1 to run real browser probes");
        return false;
    }
    true
}

fn agent_browser() -> PathBuf {
    std::env::var_os("BROWSERQ_AGENT_BROWSER")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            PathBuf::from(std::env::var("HOME").unwrap()).join(".local/bin/agent-browser")
        })
}

fn lightpanda() -> PathBuf {
    std::env::var_os("BROWSERQ_LIGHTPANDA")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            Path::new(env!("CARGO_MANIFEST_DIR")).join("pilot-assets/lightpanda/1.0.0/lightpanda")
        })
}

struct Daemon {
    dir: TempDir,
    child: Option<Child>,
    root: PathBuf,
}

impl Daemon {
    fn start() -> Daemon {
        let dir = tempfile::Builder::new()
            .prefix("bq-real-")
            .tempdir()
            .unwrap();
        let cfg = dir.path().join("browserq.toml");
        fs::write(
            &cfg,
            format!(
                r#"
state_dir = "{d}/state"
runtime_dir = "{d}/run"
max_sessions = 2
max_queue = 4
idle_timeout = "2m"
max_session_lifetime = "10m"
default_command_timeout = "45s"
max_command_timeout = "90s"
agent_browser_path = "{ab}"
lightpanda_path = "{lp}"
lightpanda_sha256 = "{sha}"
"#,
                d = dir.path().display(),
                ab = agent_browser().display(),
                lp = lightpanda().display(),
                sha = LIGHTPANDA_SHA256,
            ),
        )
        .unwrap();
        let child = Command::new(BIN)
            .args(["daemon", "--config"])
            .arg(&cfg)
            .stdout(Stdio::null())
            .stderr(fs::File::create(dir.path().join("daemon.log")).unwrap())
            .spawn()
            .unwrap();
        let pid = child.id();
        let sock = dir.path().join("run/browserq.sock");
        let deadline = Instant::now() + Duration::from_secs(30);
        let rel = loop {
            let cg = fs::read_to_string(format!("/proc/{pid}/cgroup")).unwrap_or_default();
            let rel = cg.trim().trim_start_matches("0::").to_string();
            if rel.ends_with("/daemon") && std::os::unix::net::UnixStream::connect(&sock).is_ok() {
                break rel;
            }
            assert!(Instant::now() < deadline, "daemon did not start");
            std::thread::sleep(Duration::from_millis(100));
        };
        let root = Path::new("/sys/fs/cgroup")
            .join(rel.trim_start_matches('/'))
            .parent()
            .unwrap()
            .to_path_buf();
        Daemon {
            dir,
            child: Some(child),
            root,
        }
    }

    fn cli(&self, args: &[&str]) -> Output {
        let o = Command::new(BIN)
            .arg("--socket")
            .arg(self.dir.path().join("run/browserq.sock"))
            .args(["--agent", "probe"])
            .args(args)
            .output()
            .unwrap();
        eprintln!(
            "$ browserq {}\n  exit={:?}\n  stdout: {}\n  stderr: {}",
            args.join(" "),
            o.status.code(),
            excerpt(&o.stdout),
            excerpt(&o.stderr)
        );
        o
    }

    fn job_procs(&self, job: &str) -> Vec<u32> {
        fs::read_to_string(self.root.join(format!("job-{job}/cgroup.procs")))
            .unwrap_or_default()
            .lines()
            .filter_map(|l| l.parse().ok())
            .collect()
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        if let Some(mut c) = self.child.take() {
            unsafe { libc::kill(c.id() as i32, libc::SIGTERM) };
            let deadline = Instant::now() + Duration::from_secs(30);
            while c.try_wait().unwrap().is_none() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(100));
            }
            let _ = c.kill();
            let _ = c.wait();
        }
        let _ = fs::write(self.root.join("cgroup.kill"), "1");
        if let Ok(log) = fs::read_to_string(self.dir.path().join("daemon.log")) {
            eprintln!("--- daemon log ---\n{log}");
        }
    }
}

fn excerpt(b: &[u8]) -> String {
    let s = String::from_utf8_lossy(b);
    let s = s.trim();
    let mut out: String = s.chars().take(300).collect();
    if s.chars().count() > 300 {
        out.push_str(" …");
    }
    out.replace('\n', "\n          ")
}

fn ok(o: &Output) -> String {
    assert!(o.status.success(), "command failed: {o:?}");
    String::from_utf8_lossy(&o.stdout).to_string()
}

/// (pid, starttime) of agent-browser processes outside the given cgroup root.
fn foreign_agent_browsers(root: &Path) -> BTreeSet<(u32, String)> {
    let root = root
        .to_string_lossy()
        .trim_start_matches("/sys/fs/cgroup")
        .to_string();
    let mut s = BTreeSet::new();
    for e in fs::read_dir("/proc").unwrap().flatten() {
        let Ok(pid) = e.file_name().to_string_lossy().parse::<u32>() else {
            continue;
        };
        let exe = fs::read_link(format!("/proc/{pid}/exe")).unwrap_or_default();
        if !exe.to_string_lossy().contains("agent-browser") {
            continue;
        }
        let cg = fs::read_to_string(format!("/proc/{pid}/cgroup")).unwrap_or_default();
        if cg.contains(&root) {
            continue;
        }
        if let Ok(stat) = fs::read_to_string(format!("/proc/{pid}/stat")) {
            let after = &stat[stat.rfind(')').unwrap() + 2..];
            s.insert((pid, after.split_whitespace().nth(19).unwrap().to_string()));
        }
    }
    s
}

fn listeners_of(pids: &[u32]) -> Vec<String> {
    let out = Command::new("ss").args(["-ltnpH"]).output().unwrap();
    String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter(|l| pids.iter().any(|p| l.contains(&format!("pid={p},"))))
        .map(|l| l.split_whitespace().nth(3).unwrap_or("").to_string())
        .collect()
}

fn probe_engine(d: &Daemon, engine: &str) {
    let job = ok(&d.cli(&["start", "--engine", engine, "--wait", "30s"]))
        .trim()
        .to_string();
    ok(&d.cli(&["exec", &job, "--", "open", "https://example.com/"]));
    let title = ok(&d.cli(&["exec", &job, "--", "get", "title"]));
    assert_eq!(title.trim(), "Example Domain", "{engine} title");
    let snap = ok(&d.cli(&["exec", &job, "--", "snapshot"]));
    assert!(snap.contains("Learn more"), "{engine} snapshot: {snap}");
    let n = ok(&d.cli(&[
        "exec",
        &job,
        "--",
        "eval",
        "document.querySelectorAll('a').length",
    ]));
    assert!(n.trim().parse::<u32>().unwrap() >= 1, "{engine} eval: {n}");
    let read = ok(&d.cli(&["exec", &job, "--", "read"]));
    assert!(
        read.contains("documentation examples"),
        "{engine} read: {read}"
    );
    let json = ok(&d.cli(&["exec", &job, "--", "--json", "get", "url"]));
    let v: serde_json::Value = serde_json::from_str(json.trim()).unwrap();
    assert_eq!(v["success"], true);

    let procs = d.job_procs(&job);
    eprintln!("{engine}: {} processes in job cgroup", procs.len());
    assert!(!procs.is_empty());
    let l = listeners_of(&procs);
    eprintln!("{engine}: listeners {l:?}");
    assert!(
        l.iter()
            .all(|a| a.starts_with("127.0.0.1:") || a.starts_with("[::1]:")),
        "{l:?}"
    );
    let ab_listeners = {
        let ab: Vec<u32> = procs
            .iter()
            .copied()
            .filter(|p| {
                fs::read_link(format!("/proc/{p}/exe"))
                    .map(|e| e.to_string_lossy().contains("agent-browser"))
                    .unwrap_or(false)
            })
            .collect();
        listeners_of(&ab)
    };
    assert!(
        ab_listeners.is_empty(),
        "agent-browser stream server still listening: {ab_listeners:?}"
    );
    if engine == "lightpanda" {
        let lp: Vec<u32> = procs
            .iter()
            .copied()
            .filter(|p| {
                fs::read_link(format!("/proc/{p}/exe"))
                    .map(|e| e.ends_with("lightpanda"))
                    .unwrap_or(false)
            })
            .collect();
        assert_eq!(lp.len(), 1, "one lightpanda process");
        let env = fs::read(format!("/proc/{}/environ", lp[0])).unwrap();
        assert!(
            env.split(|b| *b == 0)
                .any(|kv| kv == b"LIGHTPANDA_DISABLE_TELEMETRY=true"),
            "telemetry opt-out missing from lightpanda env"
        );
    }

    let shot = d.cli(&["exec", &job, "--", "screenshot", "probe.png"]);
    let png = d
        .dir
        .path()
        .join(format!("state/artifacts/{job}/probe.png"));
    if shot.status.success() && png.exists() {
        let b = fs::read(&png).unwrap();
        assert_eq!(&b[..8], b"\x89PNG\r\n\x1a\n");
        eprintln!(
            "{engine}: screenshot {} bytes at {}",
            b.len(),
            png.display()
        );
    } else {
        eprintln!("{engine}: screenshot not produced (recorded, not asserted)");
    }

    let status = ok(&d.cli(&["status", "--json"]));
    let v: serde_json::Value = serde_json::from_str(&status).unwrap();
    let s = &v["sessions"][0];
    eprintln!(
        "{engine}: memory.current {} MiB, tasks (threads) {}",
        s["memory_bytes"].as_u64().unwrap_or(0) / (1024 * 1024),
        s["tasks"]
    );

    ok(&d.cli(&["close", &job]));
    assert!(
        !d.root.join(format!("job-{job}")).exists(),
        "job cgroup left behind"
    );
    for p in procs {
        assert!(
            !Path::new(&format!("/proc/{p}")).exists() || {
                // PID may have been reused by an unrelated process; it is ours only
                // if it is still in our scope, which no longer exists.
                !fs::read_to_string(format!("/proc/{p}/cgroup"))
                    .unwrap_or_default()
                    .contains(&format!("job-{job}"))
            }
        );
    }
}

#[test]
fn real_chrome_and_lightpanda_sessions() {
    if !enabled() {
        return;
    }
    assert!(
        lightpanda().exists(),
        "run scripts/fetch-lightpanda.sh first"
    );
    let d = Daemon::start();
    let before = foreign_agent_browsers(&d.root);
    eprintln!("pre-existing agent-browser processes outside browserq: {before:?}");

    probe_engine(&d, "chrome");
    probe_engine(&d, "lightpanda");

    // Shared cap with real browsers: two concurrent sessions, third waits.
    let a = ok(&d.cli(&["start", "--engine", "chrome"]))
        .trim()
        .to_string();
    let b = ok(&d.cli(&["start", "--engine", "lightpanda"]))
        .trim()
        .to_string();
    ok(&d.cli(&["exec", &a, "--", "open", "https://example.com/"]));
    ok(&d.cli(&["exec", &b, "--", "open", "https://example.com/"]));
    let third = d.cli(&["start", "--engine", "lightpanda", "--wait", "2s"]);
    assert_eq!(
        third.status.code(),
        Some(75),
        "third session must time out in queue"
    );
    ok(&d.cli(&["close", &a]));

    // Explicit read-only fallback: Lightpanda session -> fresh Chrome session.
    let fb = d.cli(&["fallback", &b, "--wait", "30s"]);
    let c = ok(&fb).trim().to_string();
    assert_ne!(c, b);
    ok(&d.cli(&["exec", &c, "--", "open", "https://example.com/"]));
    assert_eq!(
        ok(&d.cli(&["exec", &c, "--", "get", "title"])).trim(),
        "Example Domain"
    );
    ok(&d.cli(&["close", &c]));

    let after = foreign_agent_browsers(&d.root);
    eprintln!("agent-browser processes outside browserq after probes: {after:?}");
    let missing: Vec<_> = before.difference(&after).collect();
    eprintln!("pre-existing processes no longer present: {missing:?}");
    let leftover: Vec<_> = fs::read_dir(&d.root)
        .unwrap()
        .flatten()
        .filter(|e| e.file_name().to_string_lossy().starts_with("job-"))
        .map(|e| e.file_name())
        .collect();
    assert!(leftover.is_empty(), "job cgroups left: {leftover:?}");
}

#[test]
fn real_lightpanda_public_page_extraction() {
    if !enabled() {
        return;
    }
    let d = Daemon::start();
    let job = ok(&d.cli(&["start", "--engine", "lightpanda", "--wait", "30s"]))
        .trim()
        .to_string();
    ok(&d.cli(&[
        "exec",
        &job,
        "--timeout",
        "60s",
        "--",
        "open",
        "https://en.wikipedia.org/wiki/Rust_(programming_language)",
    ]));
    let t = ok(&d.cli(&["exec", &job, "--", "get", "title"]));
    assert!(t.contains("Rust"), "{t}");
    let h = ok(&d.cli(&["exec", &job, "--", "get", "text", "#firstHeading"]));
    assert!(h.contains("Rust"), "{h}");
    let snap = ok(&d.cli(&["exec", &job, "--", "snapshot", "-i", "-c", "-d", "4"]));
    assert!(snap.contains("link"), "{snap}");
    let links = ok(&d.cli(&[
        "exec",
        &job,
        "--",
        "eval",
        "document.querySelectorAll('#bodyContent a').length",
    ]));
    assert!(links.trim().parse::<u32>().unwrap() > 50, "{links}");
    ok(&d.cli(&["close", &job]));
}

/// Loopback HTTP server that echoes the request's Cookie header into the page.
fn cookie_echo_server() -> u16 {
    use std::io::{BufRead, BufReader, Write};
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = l.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for s in l.incoming().flatten() {
            let mut r = BufReader::new(s.try_clone().unwrap());
            let mut cookie = String::new();
            let mut line = String::new();
            while r.read_line(&mut line).unwrap_or(0) > 0 && line != "\r\n" {
                if let Some(v) = line
                    .strip_prefix("Cookie: ")
                    .or_else(|| line.strip_prefix("cookie: "))
                {
                    cookie = v.trim().to_string();
                }
                line.clear();
            }
            let body = format!("<html><body><pre id=c>COOKIE[{cookie}]</pre></body></html>");
            let mut s = s;
            let _ = write!(
                s,
                "HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
        }
    });
    port
}

#[test]
fn real_cookie_import_reaches_the_server_and_dies_with_the_session() {
    if !enabled() {
        return;
    }
    let port = cookie_echo_server();
    let d = Daemon::start();
    let file = d.dir.path().join("cookies.txt");
    fs::write(&file, "sid=REALSECRET42; pref=dark\n").unwrap();
    let page = format!("http://127.0.0.1:{port}/");
    for engine in ["chrome", "lightpanda"] {
        let job = ok(&d.cli(&["start", "--engine", engine, "--wait", "30s"]))
            .trim()
            .to_string();
        ok(&d.cli(&[
            "cookies",
            "import",
            &job,
            file.to_str().unwrap(),
            "--domain",
            "127.0.0.1",
        ]));
        ok(&d.cli(&["exec", &job, "--", "open", &page]));
        let seen = ok(&d.cli(&["exec", &job, "--", "get", "text", "#c"]));
        assert!(
            seen.contains("sid=REALSECRET42"),
            "{engine}: server saw {seen}"
        );
        ok(&d.cli(&["cookies", "clear", &job]));
        ok(&d.cli(&["exec", &job, "--", "reload"]));
        let seen = ok(&d.cli(&["exec", &job, "--", "get", "text", "#c"]));
        assert!(seen.contains("COOKIE[]"), "{engine}: after clear {seen}");
        ok(&d.cli(&[
            "cookies",
            "import",
            &job,
            file.to_str().unwrap(),
            "--url",
            &page,
        ]));
        ok(&d.cli(&["close", &job]));
        assert!(!d.dir.path().join("state/jobs").join(&job).exists());

        // A new session starts without the previous session's cookies.
        let job2 = ok(&d.cli(&["start", "--engine", engine, "--wait", "30s"]))
            .trim()
            .to_string();
        ok(&d.cli(&["exec", &job2, "--", "open", &page]));
        let seen = ok(&d.cli(&["exec", &job2, "--", "get", "text", "#c"]));
        assert!(
            seen.contains("COOKIE[]"),
            "{engine}: cookies leaked into a new session: {seen}"
        );
        ok(&d.cli(&["close", &job2]));
    }
    let log = fs::read_to_string(d.dir.path().join("daemon.log")).unwrap();
    assert!(!log.contains("REALSECRET"));
    let db = fs::read(d.dir.path().join("state/browserq.sqlite3")).unwrap();
    assert!(!String::from_utf8_lossy(&db).contains("REALSECRET"));
}
