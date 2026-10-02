//! Wire protocol: one JSON request line per connection, one or more JSON
//! response lines back. `start`, `wait` and `fallback` stream queue events
//! until the session is admitted or the request fails.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Engine {
    Chrome,
    Lightpanda,
}

impl Engine {
    pub fn as_str(self) -> &'static str {
        match self {
            Engine::Chrome => "chrome",
            Engine::Lightpanda => "lightpanda",
        }
    }
    pub fn parse(s: &str) -> Option<Engine> {
        match s {
            "chrome" => Some(Engine::Chrome),
            "lightpanda" => Some(Engine::Lightpanda),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Request {
    Start {
        agent: String,
        engine: Engine,
        #[serde(default)]
        label: Option<String>,
        #[serde(default)]
        wait_ms: Option<u64>,
        /// Keep the queue entry when this connection goes away.
        #[serde(default)]
        detach: bool,
    },
    Wait {
        agent: String,
        job_id: String,
        #[serde(default)]
        wait_ms: Option<u64>,
    },
    Exec {
        agent: String,
        job_id: String,
        args: Vec<String>,
        #[serde(default)]
        timeout_ms: Option<u64>,
    },
    /// Import cookies into a session. `content` is the cookie file (JSON,
    /// cURL dump or Cookie header); it is staged 0600 in the job directory for
    /// the duration of one `cookies set --curl` call and never persisted or logged.
    ImportCookies {
        agent: String,
        job_id: String,
        content: String,
        #[serde(default)]
        url: Option<String>,
        #[serde(default)]
        domain: Option<String>,
        #[serde(default)]
        timeout_ms: Option<u64>,
    },
    Close {
        agent: String,
        job_id: String,
    },
    Fallback {
        agent: String,
        job_id: String,
        #[serde(default)]
        wait_ms: Option<u64>,
        #[serde(default)]
        detach: bool,
    },
    Status {
        agent: String,
        #[serde(default)]
        all: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    BadRequest,
    Rejected,
    NotFound,
    Closed,
    QueueFull,
    QueueTimeout,
    Busy,
    NotActive,
    EngineUnavailable,
    FallbackNotAllowed,
    CleanupUnverified,
    ShuttingDown,
    Internal,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ApiError {
    pub code: ErrorCode,
    pub message: String,
}

impl ApiError {
    pub fn new(code: ErrorCode, message: impl Into<String>) -> ApiError {
        ApiError {
            code,
            message: message.into(),
        }
    }
    pub fn not_found() -> ApiError {
        // Deliberately identical for "absent" and "owned by someone else".
        ApiError::new(ErrorCode::NotFound, "no such session for this owner")
    }
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}: {}", self.code, self.message)
    }
}

/// How a command ended. `TimedOut`, `Killed` and `OutcomeUnknown` all mean the
/// browser-side effect of the command is unknown; browserq never replays it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandOutcome {
    Succeeded,
    Failed,
    TimedOut,
    Killed,
    SpawnFailed,
    OutcomeUnknown,
}

impl CommandOutcome {
    pub fn as_str(self) -> &'static str {
        match self {
            CommandOutcome::Succeeded => "succeeded",
            CommandOutcome::Failed => "failed",
            CommandOutcome::TimedOut => "timed_out",
            CommandOutcome::Killed => "killed",
            CommandOutcome::SpawnFailed => "spawn_failed",
            CommandOutcome::OutcomeUnknown => "outcome_unknown",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Response {
    Queued {
        job_id: String,
        position: usize,
        queue_len: usize,
        #[serde(default)]
        blocked_reason: Option<String>,
    },
    Admitted {
        job_id: String,
        engine: Engine,
    },
    ExecResult {
        command_id: i64,
        outcome: CommandOutcome,
        exit_code: Option<i32>,
        stdout: String,
        stderr: String,
        truncated: bool,
        duration_ms: u64,
        #[serde(default)]
        artifacts: Vec<String>,
    },
    Closed {
        job_id: String,
        reason: String,
    },
    Status(StatusView),
    Error(ApiError),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StatusView {
    pub daemon_pid: u32,
    pub instance_id: String,
    pub cgroup_root: String,
    pub caller_uid: u32,
    pub caller_agent: String,
    pub max_sessions: usize,
    pub leased: usize,
    pub queued: usize,
    pub max_queue: usize,
    pub engines: Vec<Engine>,
    pub memory_guard: MemoryGuardView,
    pub sessions: Vec<SessionView>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MemoryGuardView {
    pub configured: bool,
    pub min_mem_available_mib: Option<u64>,
    pub max_psi_some_avg10: Option<f64>,
    pub mem_available_mib: Option<u64>,
    pub psi_some_avg10: Option<f64>,
    pub admitting: bool,
    pub blocked_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionView {
    pub job_id: String,
    pub agent: String,
    pub label: Option<String>,
    pub engine: Engine,
    pub state: String,
    pub queue_position: Option<usize>,
    pub age_s: u64,
    pub idle_s: Option<u64>,
    pub lifetime_left_s: Option<u64>,
    pub busy: bool,
    pub mutated: bool,
    pub commands: u64,
    pub memory_bytes: Option<u64>,
    /// cgroup `pids.current`: tasks (threads), not processes.
    pub tasks: Option<u64>,
    pub fallback_of: Option<String>,
    pub note: Option<String>,
}

/// Agent namespace names: short, printable, never secret-bearing.
pub fn valid_agent(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 64
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.')
}

pub fn valid_label(s: &str) -> bool {
    valid_agent(s)
}

pub fn valid_job_id(s: &str) -> bool {
    s.len() == 15
        && s.starts_with("bq-")
        && s[3..]
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
}
