//! End-to-end tests of the daemon (Unix socket server + scheduler + SQLite)
//! with the in-memory FakeSupervisor. Real-process supervision is covered by
//! tests/cgroup_daemon.rs and the real-browser probes.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use browserq::client::{Conn, call};
use browserq::config::{Config, MemoryGuardConfig};
use browserq::daemon::{self, Running};
use browserq::memguard::{FixedMemory, MemSample};
use browserq::protocol::*;
use browserq::scheduler::{Msg, Owner};
use browserq::store::Store;
use browserq::supervisor::fake::FakeSupervisor;
use tempfile::TempDir;
use tokio::sync::oneshot;

const GIB: u64 = 1024 * 1024 * 1024;

struct H {
    _dir: TempDir,
    cfg: Arc<Config>,
    sup: Arc<FakeSupervisor>,
    mem: Arc<FixedMemory>,
    running: Option<Running>,
}

impl H {
    async fn new(tune: impl FnOnce(&mut Config)) -> H {
        let dir = TempDir::new().unwrap();
        let mut cfg = Config::for_tests(dir.path());
        tune(&mut cfg);
        let cfg = Arc::new(cfg);
        let sup = FakeSupervisor::new("/fake/root");
        let mem = Arc::new(FixedMemory::default());
        mem.set(MemSample {
            mem_available_bytes: Some(8 * GIB),
            psi_some_avg10: Some(0.0),
        });
        let running = daemon::start(cfg.clone(), sup.clone(), mem.clone(), "boot-1".into())
            .await
            .unwrap();
        H {
            _dir: dir,
            cfg,
            sup,
            mem,
            running: Some(running),
        }
    }

    /// Simulate a daemon crash and start a new instance on the same state.
    async fn crash_and_restart(&mut self) {
        self.running.take().unwrap().abort();
        tokio::time::sleep(Duration::from_millis(50)).await;
        self.running = Some(
            daemon::start(
                self.cfg.clone(),
                self.sup.clone(),
                self.mem.clone(),
                "boot-1".into(),
            )
            .await
            .unwrap(),
        );
    }

    fn sock(&self) -> PathBuf {
        self.cfg.socket_path()
    }

    fn store(&self) -> Store {
        Store::open(&self.cfg.db_path()).unwrap()
    }

    async fn open_start(&self, agent: &str, engine: Engine, wait_ms: u64, detach: bool) -> Conn {
        Conn::open(
            &self.sock(),
            &Request::Start {
                agent: agent.into(),
                engine,
                label: None,
                wait_ms: Some(wait_ms),
                detach,
            },
        )
        .await
        .unwrap()
    }

    /// Start and expect immediate admission.
    async fn admitted(&self, agent: &str, engine: Engine) -> String {
        let mut c = self.open_start(agent, engine, 5_000, false).await;
        match next(&mut c).await {
            Response::Admitted { job_id, .. } => job_id,
            other => panic!("expected admission, got {other:?}"),
        }
    }

    async fn exec(
        &self,
        agent: &str,
        job: &str,
        args: &[&str],
        timeout_ms: Option<u64>,
    ) -> Response {
        call(
            &self.sock(),
            &Request::Exec {
                agent: agent.into(),
                job_id: job.into(),
                args: args.iter().map(|s| s.to_string()).collect(),
                timeout_ms,
            },
        )
        .await
        .unwrap()
    }

    async fn close(&self, agent: &str, job: &str) -> Response {
        call(
            &self.sock(),
            &Request::Close {
                agent: agent.into(),
                job_id: job.into(),
            },
        )
        .await
        .unwrap()
    }

    async fn status(&self, agent: &str, all: bool) -> StatusView {
        match call(
            &self.sock(),
            &Request::Status {
                agent: agent.into(),
                all,
            },
        )
        .await
        .unwrap()
        {
            Response::Status(v) => v,
            other => panic!("{other:?}"),
        }
    }

    fn session_state(&self, job: &str) -> (String, Option<String>) {
        let r = self.store().session(job).unwrap().unwrap();
        (r.state, r.close_reason)
    }
}

async fn next(c: &mut Conn) -> Response {
    tokio::time::timeout(Duration::from_secs(10), c.next())
        .await
        .expect("timed out waiting for daemon event")
        .unwrap()
        .expect("connection closed")
}

fn queued_job(r: Response) -> (String, usize) {
    match r {
        Response::Queued {
            job_id, position, ..
        } => (job_id, position),
        other => panic!("expected queued, got {other:?}"),
    }
}

fn err_code(r: &Response) -> ErrorCode {
    match r {
        Response::Error(e) => e.code,
        other => panic!("expected error, got {other:?}"),
    }
}

#[tokio::test]
async fn shared_cap_and_fifo_admission() {
    let h = H::new(|c| c.max_sessions = 2).await;
    let a = h.admitted("agent-a", Engine::Chrome).await;
    let b = h.admitted("agent-b", Engine::Lightpanda).await;

    let mut c = h.open_start("agent-c", Engine::Chrome, 10_000, false).await;
    let mut d = h
        .open_start("agent-a", Engine::Lightpanda, 10_000, false)
        .await;
    let mut e = h.open_start("agent-b", Engine::Chrome, 10_000, false).await;
    let (cj, cp) = queued_job(next(&mut c).await);
    let (dj, dp) = queued_job(next(&mut d).await);
    let (ej, ep) = queued_job(next(&mut e).await);
    assert_eq!((cp, dp, ep), (1, 2, 3));

    let st = h.status("x", true).await;
    assert_eq!((st.leased, st.queued), (2, 3));

    // Releasing one lease admits exactly the head of the queue.
    assert!(matches!(
        h.close("agent-a", &a).await,
        Response::Closed { .. }
    ));
    assert!(matches!(next(&mut c).await, Response::Admitted { job_id, .. } if job_id == cj));
    assert_eq!(queued_job(next(&mut d).await), (dj.clone(), 1));
    assert_eq!(queued_job(next(&mut e).await), (ej.clone(), 2));

    assert!(matches!(
        h.close("agent-b", &b).await,
        Response::Closed { .. }
    ));
    assert!(matches!(next(&mut d).await, Response::Admitted { job_id, .. } if job_id == dj));
    assert_eq!(queued_job(next(&mut e).await), (ej, 1));
    assert_eq!(h.status("x", true).await.leased, 2);
}

#[tokio::test]
async fn full_queue_is_rejected() {
    let h = H::new(|c| {
        c.max_sessions = 1;
        c.max_queue = 2;
    })
    .await;
    let _a = h.admitted("a", Engine::Chrome).await;
    let mut b = h.open_start("a", Engine::Chrome, 10_000, false).await;
    let mut c = h.open_start("a", Engine::Chrome, 10_000, false).await;
    queued_job(next(&mut b).await);
    queued_job(next(&mut c).await);
    let mut d = h.open_start("a", Engine::Chrome, 10_000, false).await;
    assert_eq!(err_code(&next(&mut d).await), ErrorCode::QueueFull);
    assert_eq!(h.status("a", false).await.queued, 2);
}

#[tokio::test]
async fn bounded_queue_wait_times_out_and_leaves_queue() {
    let h = H::new(|c| c.max_sessions = 1).await;
    let a = h.admitted("a", Engine::Chrome).await;
    let mut b = h.open_start("a", Engine::Chrome, 300, false).await;
    let (bj, _) = queued_job(next(&mut b).await);
    assert_eq!(err_code(&next(&mut b).await), ErrorCode::QueueTimeout);
    assert_eq!(
        h.session_state(&bj),
        ("closed".into(), Some("queue_timeout".into()))
    );
    h.close("a", &a).await;
    // The timed-out entry is never admitted later.
    let c = h.admitted("a", Engine::Chrome).await;
    assert_ne!(c, bj);
}

#[tokio::test]
async fn abandoned_waiter_cancels_but_detached_entry_survives() {
    let h = H::new(|c| c.max_sessions = 1).await;
    let a = h.admitted("a", Engine::Chrome).await;

    let mut b = h.open_start("a", Engine::Chrome, 10_000, false).await;
    let (bj, _) = queued_job(next(&mut b).await);
    drop(b); // client went away (e.g. Ctrl-C)
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        h.session_state(&bj),
        ("closed".into(), Some("abandoned_by_waiter".into()))
    );

    let mut c = h.open_start("a", Engine::Chrome, 10_000, true).await;
    let (cj, _) = queued_job(next(&mut c).await);
    drop(c);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(h.session_state(&cj).0, "queued");

    // A later `wait` observes admission once capacity frees up.
    let mut w = Conn::open(
        &h.sock(),
        &Request::Wait {
            agent: "a".into(),
            job_id: cj.clone(),
            wait_ms: Some(5_000),
        },
    )
    .await
    .unwrap();
    assert_eq!(queued_job(next(&mut w).await), (cj.clone(), 1));
    h.close("a", &a).await;
    assert!(matches!(next(&mut w).await, Response::Admitted { job_id, .. } if job_id == cj));
}

#[tokio::test]
async fn explicit_cancel_of_queued_entry() {
    let h = H::new(|c| c.max_sessions = 1).await;
    let _a = h.admitted("a", Engine::Chrome).await;
    let mut b = h.open_start("a", Engine::Chrome, 10_000, true).await;
    let (bj, _) = queued_job(next(&mut b).await);
    match h.close("a", &bj).await {
        Response::Closed { reason, .. } => assert_eq!(reason, "cancelled"),
        other => panic!("{other:?}"),
    }
    assert_eq!(h.status("a", false).await.queued, 0);
}

#[tokio::test]
async fn one_lease_is_held_across_commands_and_idle_gaps() {
    let h = H::new(|c| {
        c.max_sessions = 1;
        c.idle_timeout = Duration::from_millis(1_000);
    })
    .await;
    let a = h.admitted("a", Engine::Chrome).await;
    for _ in 0..3 {
        let r = h.exec("a", &a, &["snapshot", "-i"], None).await;
        assert!(
            matches!(
                r,
                Response::ExecResult {
                    outcome: CommandOutcome::Succeeded,
                    ..
                }
            ),
            "{r:?}"
        );
        // Another session cannot get in while this one idles between commands.
        let mut probe = h.open_start("b", Engine::Chrome, 150, false).await;
        queued_job(next(&mut probe).await);
        assert_eq!(err_code(&next(&mut probe).await), ErrorCode::QueueTimeout);
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    // ~2.2 s since admission, more than idle_timeout, but never idle that long.
    assert_eq!(h.session_state(&a).0, "active");
    assert_eq!(h.sup.state.lock().unwrap().runs.len(), 3);

    // Abandonment: no further commands -> idle expiry releases the lease.
    tokio::time::sleep(Duration::from_millis(1_400)).await;
    assert_eq!(
        h.session_state(&a),
        ("closed".into(), Some("idle_expired".into()))
    );
    assert_eq!(h.sup.live_count(), 0);
    let _b = h.admitted("b", Engine::Chrome).await;
}

#[tokio::test]
async fn command_deadline_marks_timeout_and_keeps_session() {
    let h = H::new(|_| {}).await;
    let a = h.admitted("a", Engine::Chrome).await;
    let r = h.exec("a", &a, &["wait", "3000"], Some(200)).await;
    assert!(
        matches!(
            r,
            Response::ExecResult {
                outcome: CommandOutcome::TimedOut,
                ..
            }
        ),
        "{r:?}"
    );
    assert_eq!(h.session_state(&a).0, "active");
    let cmds = h.store().commands_of(&a).unwrap();
    assert_eq!(cmds, vec![("wait".to_string(), "timed_out".to_string())]);
    // Not retried: exactly one run recorded.
    assert_eq!(h.sup.run_count(), 1);
    let r = h.exec("a", &a, &["get", "title"], None).await;
    assert!(matches!(
        r,
        Response::ExecResult {
            outcome: CommandOutcome::Succeeded,
            ..
        }
    ));
}

#[tokio::test]
async fn concurrent_command_in_same_session_is_busy() {
    let h = Arc::new(H::new(|_| {}).await);
    let a = h.admitted("a", Engine::Chrome).await;
    let (h2, a2) = (h.clone(), a.clone());
    let slow = tokio::spawn(async move { h2.exec("a", &a2, &["wait", "500"], None).await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        err_code(&h.exec("a", &a, &["get", "url"], None).await),
        ErrorCode::Busy
    );
    assert!(matches!(
        slow.await.unwrap(),
        Response::ExecResult {
            outcome: CommandOutcome::Succeeded,
            ..
        }
    ));
}

#[tokio::test]
async fn absolute_lifetime_kills_running_command() {
    let h = H::new(|c| c.max_session_lifetime = Duration::from_millis(500)).await;
    let a = h.admitted("a", Engine::Chrome).await;
    let r = h.exec("a", &a, &["wait", "5000"], Some(10_000)).await;
    assert!(
        matches!(
            r,
            Response::ExecResult {
                outcome: CommandOutcome::Killed,
                ..
            }
        ),
        "{r:?}"
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        h.session_state(&a),
        ("closed".into(), Some("lifetime_expired".into()))
    );
}

#[tokio::test]
async fn failed_cleanup_quarantines_and_retains_capacity() {
    let h = H::new(|c| {
        c.max_sessions = 1;
        c.quarantine_retry_interval = Duration::from_millis(300);
    })
    .await;
    let a = h.admitted("a", Engine::Chrome).await;
    h.sup.fail_cleanups.store(2, Ordering::SeqCst); // close + first retry fail
    let mut b = h.open_start("b", Engine::Chrome, 10_000, false).await;
    queued_job(next(&mut b).await);

    assert_eq!(
        err_code(&h.close("a", &a).await),
        ErrorCode::CleanupUnverified
    );
    assert_eq!(h.session_state(&a).0, "quarantined");
    let st = h.status("x", true).await;
    assert_eq!(
        (st.leased, st.queued),
        (1, 1),
        "quarantine must keep the lease"
    );

    tokio::time::sleep(Duration::from_millis(450)).await; // first retry fails
    assert_eq!(h.session_state(&a).0, "quarantined");
    assert_eq!(h.status("x", true).await.leased, 1);

    // Second retry verifies; only then is the next session admitted.
    assert!(matches!(next(&mut b).await, Response::Admitted { .. }));
    assert_eq!(h.session_state(&a).0, "closed");
    let t = h.store().transitions_of(&a).unwrap();
    let states: Vec<&str> = t.iter().map(|(_, to, _)| to.as_str()).collect();
    assert_eq!(
        states,
        vec!["queued", "active", "closing", "quarantined", "closed"]
    );
}

#[tokio::test]
async fn sessions_are_isolated_by_owner() {
    let h = H::new(|_| {}).await;
    let a = h.admitted("alice", Engine::Chrome).await;
    // Another agent namespace of the same uid cannot see or drive it.
    assert_eq!(
        err_code(&h.exec("bob", &a, &["get", "url"], None).await),
        ErrorCode::NotFound
    );
    assert_eq!(err_code(&h.close("bob", &a).await), ErrorCode::NotFound);
    let w = call(
        &h.sock(),
        &Request::Wait {
            agent: "bob".into(),
            job_id: a.clone(),
            wait_ms: Some(100),
        },
    )
    .await
    .unwrap();
    assert_eq!(err_code(&w), ErrorCode::NotFound);
    assert!(h.status("bob", false).await.sessions.is_empty());
    assert_eq!(
        h.status("bob", true).await.sessions.len(),
        1,
        "--all is per-uid"
    );

    // A different OS uid (as SO_PEERCRED would report it) is refused even with
    // the right agent name. Injected directly: tests cannot change uid.
    let (tx, rx) = oneshot::channel();
    h.running
        .as_ref()
        .unwrap()
        .tx
        .send(Msg::ExecBegin {
            owner: Owner {
                uid: 4242,
                agent: "alice".into(),
            },
            job: a.clone(),
            req: browserq::scheduler::ExecReq::Passthrough(vec!["get".into(), "url".into()]),
            timeout: None,
            reply: tx,
        })
        .ok()
        .unwrap();
    assert_eq!(rx.await.unwrap().err().unwrap().code, ErrorCode::NotFound);
    let (tx, rx) = oneshot::channel();
    h.running
        .as_ref()
        .unwrap()
        .tx
        .send(Msg::Close {
            owner: Owner {
                uid: 4242,
                agent: "alice".into(),
            },
            job: a.clone(),
            reply: tx,
        })
        .ok()
        .unwrap();
    assert_eq!(rx.await.unwrap().err().unwrap().code, ErrorCode::NotFound);
    assert_eq!(h.session_state(&a).0, "active");
    assert_eq!(h.sup.run_count(), 0);
}

#[tokio::test]
async fn unsafe_passthrough_is_rejected_before_running() {
    let h = H::new(|_| {}).await;
    let a = h.admitted("a", Engine::Chrome).await;
    for bad in [
        vec!["get", "url", "--session", "other"],
        vec!["open", "https://example.com", "--cdp", "9222"],
        vec!["connect", "9222"],
        vec!["snapshot", "--auto-connect"],
        vec!["open", "file:///etc/passwd"],
        vec!["close", "--all"],
        vec!["cookies", "get"],
        vec!["screenshot", "/tmp/escape.png"],
    ] {
        let r = h.exec("a", &a, &bad, None).await;
        assert_eq!(err_code(&r), ErrorCode::Rejected, "{bad:?}");
    }
    assert_eq!(h.sup.run_count(), 0);
    assert!(h.store().commands_of(&a).unwrap().is_empty());
}

#[tokio::test]
async fn arguments_and_urls_are_not_persisted() {
    let h = H::new(|_| {}).await;
    let a = h.admitted("a", Engine::Chrome).await;
    h.exec(
        "a",
        &a,
        &[
            "open",
            "https://user:hunter2@example.com/cb?token=S3CR3TTOKEN",
        ],
        None,
    )
    .await;
    h.exec("a", &a, &["fill", "@e1", "pa55w0rd-value"], None)
        .await;
    h.close("a", &a).await;
    let mut bytes = Vec::new();
    for suffix in ["", "-wal"] {
        let p = format!("{}{}", h.cfg.db_path().display(), suffix);
        if let Ok(b) = std::fs::read(&p) {
            bytes.extend(b);
        }
    }
    let text = String::from_utf8_lossy(&bytes);
    for secret in ["hunter2", "S3CR3TTOKEN", "pa55w0rd", "example.com"] {
        assert!(!text.contains(secret), "{secret} leaked into the database");
    }
    let cmds = h.store().commands_of(&a).unwrap();
    assert_eq!(cmds[0].0, "open");
    assert_eq!(cmds[1].0, "fill");
}

#[tokio::test]
async fn restart_reconciles_owned_jobs_without_replay() {
    let mut h = H::new(|c| c.max_sessions = 1).await;
    let a = h.admitted("a", Engine::Chrome).await;
    // A command is in flight when the daemon dies.
    let sock = h.sock();
    let a2 = a.clone();
    let inflight = tokio::spawn(async move {
        call(
            &sock,
            &Request::Exec {
                agent: "a".into(),
                job_id: a2,
                args: vec!["wait".into(), "4000".into()],
                timeout_ms: Some(10_000),
            },
        )
        .await
    });
    let mut q = h.open_start("a", Engine::Chrome, 10_000, true).await;
    let (qj, _) = queued_job(next(&mut q).await);
    tokio::time::sleep(Duration::from_millis(150)).await;
    let runs_before = h.sup.run_count();
    assert_eq!(runs_before, 1);
    // An orphan container from a crash between mkdir and persistence.
    h.sup
        .add_live(PathBuf::from("/fake/root/job-bq-orphan000000"));

    h.crash_and_restart().await;
    inflight.abort();

    assert_eq!(
        h.session_state(&a),
        ("closed".into(), Some("daemon_restart_reclaimed".into()))
    );
    assert_eq!(
        h.session_state(&qj),
        ("closed".into(), Some("daemon_restart".into()))
    );
    assert_eq!(
        h.store().commands_of(&a).unwrap(),
        vec![("wait".to_string(), "outcome_unknown".to_string())]
    );
    assert_eq!(
        h.sup.live_count(),
        0,
        "owned and orphaned containers reclaimed"
    );
    // Capacity is free again and nothing was replayed.
    let b = h.admitted("a", Engine::Chrome).await;
    assert_ne!(b, a);
    assert_eq!(h.sup.run_count(), runs_before);
}

#[tokio::test]
async fn restart_with_unverifiable_job_keeps_capacity_quarantined() {
    let mut h = H::new(|c| {
        c.max_sessions = 1;
        c.quarantine_retry_interval = Duration::from_millis(400);
    })
    .await;
    let a = h.admitted("a", Engine::Chrome).await;
    h.sup.fail_cleanups.store(1, Ordering::SeqCst);
    h.crash_and_restart().await;
    assert_eq!(h.session_state(&a).0, "quarantined");
    let mut b = h.open_start("a", Engine::Chrome, 10_000, false).await;
    queued_job(next(&mut b).await);
    assert_eq!(h.status("a", true).await.leased, 1);
    assert!(matches!(next(&mut b).await, Response::Admitted { .. }));
    assert_eq!(h.session_state(&a).0, "closed");
}

#[tokio::test]
async fn memory_guard_pauses_admission_until_pressure_clears() {
    let h = H::new(|c| {
        c.memory_guard = MemoryGuardConfig {
            min_mem_available_mib: Some(2048),
            max_psi_some_avg10: Some(10.0),
        }
    })
    .await;
    h.mem.set(MemSample {
        mem_available_bytes: Some(GIB),
        psi_some_avg10: Some(0.0),
    });
    let mut a = h.open_start("a", Engine::Chrome, 10_000, false).await;
    match next(&mut a).await {
        Response::Queued {
            blocked_reason: Some(r),
            ..
        } => assert!(r.contains("MemAvailable"), "{r}"),
        other => panic!("{other:?}"),
    }
    let st = h.status("a", false).await;
    assert!(!st.memory_guard.admitting);
    assert_eq!(st.leased, 0);
    h.mem.set(MemSample {
        mem_available_bytes: Some(4 * GIB),
        psi_some_avg10: Some(30.0),
    });
    match next(&mut a).await {
        Response::Queued {
            blocked_reason: Some(r),
            ..
        } => assert!(r.contains("PSI"), "{r}"),
        other => panic!("{other:?}"),
    }
    h.mem.set(MemSample {
        mem_available_bytes: Some(4 * GIB),
        psi_some_avg10: Some(1.0),
    });
    assert!(matches!(next(&mut a).await, Response::Admitted { .. }));
}

#[tokio::test]
async fn read_only_lightpanda_session_can_fall_back_to_chrome() {
    let h = H::new(|c| c.max_sessions = 1).await;
    let lp = h.admitted("a", Engine::Lightpanda).await;
    h.exec("a", &lp, &["open", "https://example.com"], None)
        .await;
    h.exec("a", &lp, &["snapshot"], None).await;
    let mut f = Conn::open(
        &h.sock(),
        &Request::Fallback {
            agent: "a".into(),
            job_id: lp.clone(),
            wait_ms: Some(5_000),
            detach: false,
        },
    )
    .await
    .unwrap();
    let new = match next(&mut f).await {
        Response::Admitted {
            job_id,
            engine: Engine::Chrome,
        } => job_id,
        other => panic!("{other:?}"),
    };
    assert_eq!(
        h.session_state(&lp),
        ("closed".into(), Some("fallback_to_chrome".into()))
    );
    let row = h.store().session(&new).unwrap().unwrap();
    assert_eq!(row.fallback_of.as_deref(), Some(lp.as_str()));
    // Nothing from the Lightpanda session was replayed into Chrome.
    assert!(
        h.sup
            .state
            .lock()
            .unwrap()
            .runs
            .iter()
            .all(|(j, _)| *j == lp)
    );
}

#[tokio::test]
async fn fallback_refused_after_mutation_or_for_chrome() {
    let h = H::new(|_| {}).await;
    let lp = h.admitted("a", Engine::Lightpanda).await;
    h.exec("a", &lp, &["click", "@e1"], None).await;
    let r = call(
        &h.sock(),
        &Request::Fallback {
            agent: "a".into(),
            job_id: lp.clone(),
            wait_ms: None,
            detach: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(err_code(&r), ErrorCode::FallbackNotAllowed);
    assert_eq!(h.session_state(&lp).0, "active");

    let ch = h.admitted("a", Engine::Chrome).await;
    let r = call(
        &h.sock(),
        &Request::Fallback {
            agent: "a".into(),
            job_id: ch,
            wait_ms: None,
            detach: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(err_code(&r), ErrorCode::FallbackNotAllowed);
}

#[tokio::test]
async fn unconfigured_engine_is_unavailable() {
    let h = H::new(|_| {}).await;
    h.sup.lightpanda.store(false, Ordering::SeqCst);
    let mut c = h.open_start("a", Engine::Lightpanda, 1_000, false).await;
    assert_eq!(err_code(&next(&mut c).await), ErrorCode::EngineUnavailable);
}

#[tokio::test]
async fn shutdown_cancels_queue_and_closes_sessions() {
    let mut h = H::new(|c| c.max_sessions = 1).await;
    let a = h.admitted("a", Engine::Chrome).await;
    let mut b = h.open_start("a", Engine::Chrome, 10_000, false).await;
    let (bj, _) = queued_job(next(&mut b).await);
    h.running
        .take()
        .unwrap()
        .shutdown(Duration::from_secs(5))
        .await;
    assert_eq!(
        h.session_state(&a),
        ("closed".into(), Some("daemon_shutdown".into()))
    );
    assert_eq!(
        h.session_state(&bj),
        ("closed".into(), Some("daemon_shutdown".into()))
    );
    assert_eq!(h.sup.live_count(), 0);
}

async fn import_cookies(
    h: &H,
    agent: &str,
    job: &str,
    content: &str,
    url: Option<&str>,
    domain: Option<&str>,
) -> Response {
    call(
        &h.sock(),
        &Request::ImportCookies {
            agent: agent.into(),
            job_id: job.into(),
            content: content.into(),
            url: url.map(Into::into),
            domain: domain.map(Into::into),
            timeout_ms: None,
        },
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn cookie_import_is_staged_then_discarded_and_never_persisted() {
    let h = H::new(|_| {}).await;
    let lp = h.admitted("a", Engine::Lightpanda).await;
    let secret = "sid=SUPERSECRETCOOKIE; pref=x";
    let r = import_cookies(&h, "a", &lp, secret, None, Some("example.com")).await;
    assert!(
        matches!(
            r,
            Response::ExecResult {
                outcome: CommandOutcome::Succeeded,
                ..
            }
        ),
        "{r:?}"
    );

    {
        let st = h.sup.state.lock().unwrap();
        let (_, args) = st.runs.last().unwrap();
        assert_eq!(&args[..3], ["cookies", "set", "--curl"]);
        assert!(
            args[3].starts_with(&format!("/fake/jobs/{lp}/secrets/")),
            "{args:?}"
        );
        assert_eq!(&args[4..], ["--domain", "example.com"]);
        assert!(
            args.iter().all(|a| !a.contains("SUPERSECRET")),
            "value leaked into argv"
        );
        assert_eq!(st.staged_total, 1);
        assert!(st.staged.is_empty(), "staged cookie file not discarded");
    }
    assert_eq!(
        h.store().commands_of(&lp).unwrap(),
        vec![("cookies import".to_string(), "succeeded".to_string())]
    );
    // Imported auth state is never carried into a fallback session.
    let f = call(
        &h.sock(),
        &Request::Fallback {
            agent: "a".into(),
            job_id: lp.clone(),
            wait_ms: None,
            detach: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(err_code(&f), ErrorCode::FallbackNotAllowed);
    // `cookies clear` is allowed passthrough.
    let r = h.exec("a", &lp, &["cookies", "clear"], None).await;
    assert!(matches!(
        r,
        Response::ExecResult {
            outcome: CommandOutcome::Succeeded,
            ..
        }
    ));
    h.close("a", &lp).await;

    let mut bytes = Vec::new();
    for suffix in ["", "-wal"] {
        if let Ok(b) = std::fs::read(format!("{}{}", h.cfg.db_path().display(), suffix)) {
            bytes.extend(b);
        }
    }
    assert!(!String::from_utf8_lossy(&bytes).contains("SUPERSECRET"));
}

#[tokio::test]
async fn cookie_import_validation_and_ownership() {
    let h = H::new(|_| {}).await;
    let a = h.admitted("a", Engine::Chrome).await;
    for (content, url, domain) in [
        ("sid=1", None, None),
        ("sid=1", Some("https://x.example"), Some("x.example")),
        ("sid=1", Some("file:///etc/passwd"), None),
        ("sid=1", None, Some("--cdp")),
        ("   ", None, Some("x.example")),
    ] {
        let r = import_cookies(&h, "a", &a, content, url, domain).await;
        assert_eq!(err_code(&r), ErrorCode::Rejected, "{url:?} {domain:?}");
    }
    let r = import_cookies(&h, "intruder", &a, "sid=1", None, Some("x.example")).await;
    assert_eq!(err_code(&r), ErrorCode::NotFound);
    let st = h.sup.state.lock().unwrap();
    assert_eq!(st.staged_total, 0, "nothing staged for rejected imports");
    assert!(st.runs.is_empty());
}
