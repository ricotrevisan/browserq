//! Process supervision. The scheduler decides *when* a session runs or stops;
//! a `Supervisor` decides *how* processes are contained, run and verified gone.

pub mod cgroup;
pub mod fake;

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::time::Duration;

use async_trait::async_trait;

use crate::protocol::{CommandOutcome, Engine};

#[derive(Debug, Clone)]
pub struct JobHandle {
    pub job_id: String,
    pub engine: Engine,
    /// Absolute cgroup v2 directory owning every process of this job.
    pub cgroup_path: PathBuf,
    /// Inode of `cgroup_path` at creation: the job's process-container identity.
    /// Unlike PIDs it is not reused while the directory exists, and the
    /// directory name carries the random job id.
    pub cgroup_ino: u64,
    pub job_dir: PathBuf,
    pub artifacts_dir: PathBuf,
    /// Set once any agent-browser invocation was started for this job.
    pub launched: Arc<AtomicBool>,
    pub stream_disabled: Arc<AtomicBool>,
}

#[derive(Debug, Clone)]
pub struct CmdResult {
    pub outcome: CommandOutcome,
    pub exit_code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
    pub truncated: bool,
    pub duration: Duration,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reclaim {
    /// Nothing left: the cgroup no longer exists.
    Gone,
    /// Owned processes were killed and verified gone.
    Reclaimed,
    /// A directory exists at the path but its identity does not match; untouched.
    Foreign,
    /// Kill was attempted but emptiness could not be verified.
    Failed(String),
}

#[async_trait]
pub trait Supervisor: Send + Sync + 'static {
    /// Identifier of this daemon instance's containment root (recorded in the DB).
    fn root(&self) -> String;
    fn engines(&self) -> Vec<Engine>;
    /// Deterministic locations for a job, persisted before creation.
    fn plan(&self, job_id: &str) -> (PathBuf, PathBuf);
    fn prepare(&self, job_id: &str, engine: Engine) -> Result<JobHandle, String>;
    /// Run one agent-browser invocation inside the job's container.
    async fn run(&self, h: &JobHandle, args: &[String], timeout: Duration) -> CmdResult;
    /// Stop everything in the job and verify it is gone. `Err` means capacity
    /// must stay reserved (quarantine).
    async fn cleanup(&self, h: &JobHandle, graceful: bool) -> Result<(), String>;
    /// Restart reconciliation for a job recorded by an earlier instance.
    async fn reclaim(
        &self,
        cgroup: &Path,
        expected_ino: Option<u64>,
        job_dir: Option<&Path>,
    ) -> Reclaim;
    /// Kill job containers under earlier instance roots that no session row
    /// references (crash between creation and persistence).
    async fn reclaim_orphans(
        &self,
        roots: &[String],
        known: &HashSet<PathBuf>,
    ) -> Vec<(PathBuf, Reclaim)>;
    /// Write secret material (cookie file) into the job, readable only by
    /// this user, for a single command. Paired with `discard_secret`.
    fn stage_secret(&self, h: &JobHandle, content: &[u8]) -> Result<PathBuf, String>;
    fn discard_secret(&self, path: &Path);
    /// (memory.current bytes, pids.current). Note pids.current counts tasks,
    /// i.e. threads, not processes.
    fn usage(&self, h: &JobHandle) -> (Option<u64>, Option<u64>);
}
