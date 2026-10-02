//! In-memory supervisor for scheduler tests. It runs no processes but keeps
//! the same contract: commands can be slow, time out or be killed by cleanup,
//! and cleanup/reclaim can be told to fail so quarantine paths are exercised.
//!
//! Command semantics: `wait <ms>` sleeps that long (like agent-browser's
//! `wait <ms>`); anything else succeeds immediately and echoes its verb.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use tokio::sync::watch;

use super::{CmdResult, JobHandle, Reclaim, Supervisor};
use crate::protocol::{CommandOutcome, Engine};

#[derive(Default)]
pub struct FakeState {
    /// Containers currently "alive" (prepared and not cleaned up).
    pub live: HashSet<PathBuf>,
    /// Every executed command: (job id, args).
    pub runs: Vec<(String, Vec<String>)>,
    pub cleanups: Vec<String>,
    /// Secrets staged and not yet discarded: path -> content.
    pub staged: HashMap<PathBuf, Vec<u8>>,
    pub staged_total: usize,
}

pub struct FakeSupervisor {
    pub root: String,
    pub state: Mutex<FakeState>,
    /// Number of upcoming cleanup/reclaim calls that must fail.
    pub fail_cleanups: AtomicUsize,
    pub lightpanda: AtomicBool,
    kills: Mutex<HashMap<String, watch::Sender<bool>>>,
}

impl FakeSupervisor {
    pub fn new(root: &str) -> Arc<FakeSupervisor> {
        Arc::new(FakeSupervisor {
            root: root.to_string(),
            state: Mutex::new(FakeState::default()),
            fail_cleanups: AtomicUsize::new(0),
            lightpanda: AtomicBool::new(true),
            kills: Mutex::new(HashMap::new()),
        })
    }

    /// Pretend containers from an earlier daemon instance are still running.
    pub fn add_live(&self, p: PathBuf) {
        self.state.lock().unwrap().live.insert(p);
    }

    pub fn live_count(&self) -> usize {
        self.state.lock().unwrap().live.len()
    }

    pub fn run_count(&self) -> usize {
        self.state.lock().unwrap().runs.len()
    }

    fn take_failure(&self) -> bool {
        self.fail_cleanups
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
            .is_ok()
    }
}

#[async_trait]
impl Supervisor for FakeSupervisor {
    fn root(&self) -> String {
        self.root.clone()
    }

    fn engines(&self) -> Vec<Engine> {
        if self.lightpanda.load(Ordering::SeqCst) {
            vec![Engine::Chrome, Engine::Lightpanda]
        } else {
            vec![Engine::Chrome]
        }
    }

    fn plan(&self, job_id: &str) -> (PathBuf, PathBuf) {
        (
            PathBuf::from(format!("{}/job-{job_id}", self.root)),
            PathBuf::from(format!("/fake/jobs/{job_id}")),
        )
    }

    fn prepare(&self, job_id: &str, engine: Engine) -> Result<JobHandle, String> {
        let (cg, job_dir) = self.plan(job_id);
        self.state.lock().unwrap().live.insert(cg.clone());
        let (tx, _rx) = watch::channel(false);
        self.kills.lock().unwrap().insert(job_id.to_string(), tx);
        Ok(JobHandle {
            job_id: job_id.to_string(),
            engine,
            cgroup_path: cg,
            cgroup_ino: 1,
            job_dir,
            artifacts_dir: PathBuf::from(format!("/fake/artifacts/{job_id}")),
            launched: Arc::new(AtomicBool::new(false)),
            stream_disabled: Arc::new(AtomicBool::new(false)),
        })
    }

    async fn run(&self, h: &JobHandle, args: &[String], timeout: Duration) -> CmdResult {
        let started = Instant::now();
        h.launched.store(true, Ordering::SeqCst);
        self.state
            .lock()
            .unwrap()
            .runs
            .push((h.job_id.clone(), args.to_vec()));
        let mut killed = match self.kills.lock().unwrap().get(&h.job_id) {
            Some(tx) => tx.subscribe(),
            None => {
                return CmdResult {
                    outcome: CommandOutcome::SpawnFailed,
                    exit_code: None,
                    stdout: String::new(),
                    stderr: "no container".into(),
                    truncated: false,
                    duration: started.elapsed(),
                };
            }
        };
        let args: Vec<&str> = args
            .iter()
            .map(String::as_str)
            .filter(|a| *a != "--json")
            .collect();
        let sleep_ms = match args.as_slice() {
            ["wait", ms] => ms.parse::<u64>().unwrap_or(0),
            _ => 0,
        };
        let result = |outcome, code: Option<i32>, out: String| CmdResult {
            outcome,
            exit_code: code,
            stdout: out,
            stderr: String::new(),
            truncated: false,
            duration: started.elapsed(),
        };
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_millis(sleep_ms)) => {
                if started.elapsed() > timeout {
                    result(CommandOutcome::TimedOut, None, String::new())
                } else {
                    result(CommandOutcome::Succeeded, Some(0), format!("ok {}\n", args.first().unwrap_or(&"")))
                }
            }
            _ = tokio::time::sleep(timeout) => result(CommandOutcome::TimedOut, None, String::new()),
            _ = killed.wait_for(|k| *k) => result(CommandOutcome::Killed, None, String::new()),
        }
    }

    async fn cleanup(&self, h: &JobHandle, _graceful: bool) -> Result<(), String> {
        if let Some(tx) = self.kills.lock().unwrap().get(&h.job_id) {
            let _ = tx.send(true);
        }
        if self.take_failure() {
            return Err("injected: processes still present".into());
        }
        let mut st = self.state.lock().unwrap();
        st.live.remove(&h.cgroup_path);
        st.cleanups.push(h.job_id.clone());
        Ok(())
    }

    async fn reclaim(&self, cg: &Path, _ino: Option<u64>, _job_dir: Option<&Path>) -> Reclaim {
        if !self.state.lock().unwrap().live.contains(cg) {
            return Reclaim::Gone;
        }
        if self.take_failure() {
            return Reclaim::Failed("injected: processes still present".into());
        }
        self.state.lock().unwrap().live.remove(cg);
        Reclaim::Reclaimed
    }

    async fn reclaim_orphans(
        &self,
        roots: &[String],
        known: &HashSet<PathBuf>,
    ) -> Vec<(PathBuf, Reclaim)> {
        let mut st = self.state.lock().unwrap();
        let orphans: Vec<PathBuf> = st
            .live
            .iter()
            .filter(|p| !known.contains(*p) && roots.iter().any(|r| p.starts_with(r)))
            .cloned()
            .collect();
        for p in &orphans {
            st.live.remove(p);
        }
        orphans
            .into_iter()
            .map(|p| (p, Reclaim::Reclaimed))
            .collect()
    }

    fn stage_secret(&self, h: &JobHandle, content: &[u8]) -> Result<PathBuf, String> {
        let mut st = self.state.lock().unwrap();
        st.staged_total += 1;
        let p = h
            .job_dir
            .join(format!("secrets/cookies-{}", st.staged_total));
        st.staged.insert(p.clone(), content.to_vec());
        Ok(p)
    }

    fn discard_secret(&self, path: &Path) {
        self.state.lock().unwrap().staged.remove(path);
    }

    fn usage(&self, _h: &JobHandle) -> (Option<u64>, Option<u64>) {
        (None, None)
    }
}
