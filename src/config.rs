//! Daemon configuration. Every limit is explicit; the memory guard has no
//! built-in thresholds and is reported as "not configured" until set.

use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Durable state: SQLite database, per-job runtime dirs, artifacts.
    pub state_dir: PathBuf,
    /// Directory holding the Unix control socket (created 0700).
    pub runtime_dir: PathBuf,

    /// Shared cap on concurrently leased browser sessions (all engines, all agents).
    #[serde(default = "d_max_sessions")]
    pub max_sessions: usize,
    /// Finite queue: further `start` requests are rejected with `queue_full`.
    #[serde(default = "d_max_queue")]
    pub max_queue: usize,

    #[serde(default = "d_default_queue_wait", with = "humantime_serde_compat")]
    pub default_queue_wait: Duration,
    #[serde(default = "d_max_queue_wait", with = "humantime_serde_compat")]
    pub max_queue_wait: Duration,
    /// Lease released when no command has run for this long.
    #[serde(default = "d_idle_timeout", with = "humantime_serde_compat")]
    pub idle_timeout: Duration,
    /// Absolute lease lifetime from admission, enforced even while busy.
    #[serde(default = "d_max_session_lifetime", with = "humantime_serde_compat")]
    pub max_session_lifetime: Duration,
    #[serde(default = "d_default_command_timeout", with = "humantime_serde_compat")]
    pub default_command_timeout: Duration,
    #[serde(default = "d_max_command_timeout", with = "humantime_serde_compat")]
    pub max_command_timeout: Duration,
    /// Time allowed for `agent-browser close` before the cgroup is killed.
    #[serde(
        default = "d_cleanup_graceful_timeout",
        with = "humantime_serde_compat"
    )]
    pub cleanup_graceful_timeout: Duration,
    /// Time allowed for a killed job cgroup to report `populated 0`.
    #[serde(default = "d_cleanup_verify_timeout", with = "humantime_serde_compat")]
    pub cleanup_verify_timeout: Duration,
    #[serde(
        default = "d_quarantine_retry_interval",
        with = "humantime_serde_compat"
    )]
    pub quarantine_retry_interval: Duration,
    /// Per-stream cap on captured stdout/stderr returned to callers.
    #[serde(default = "d_max_output_bytes")]
    pub max_output_bytes: usize,

    pub agent_browser_path: PathBuf,
    /// Lightpanda is only offered when this is set and verifies.
    #[serde(default)]
    pub lightpanda_path: Option<PathBuf>,
    /// Optional sha256 pin checked at daemon start.
    #[serde(default)]
    pub lightpanda_sha256: Option<String>,

    /// Optional per-job cgroup `memory.max` in bytes. Unset by default.
    #[serde(default)]
    pub job_memory_max_bytes: Option<u64>,

    #[serde(default)]
    pub memory_guard: MemoryGuardConfig,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemoryGuardConfig {
    /// Admission pauses while /proc/meminfo MemAvailable is below this.
    pub min_mem_available_mib: Option<u64>,
    /// Admission pauses while /proc/pressure/memory `some avg10` exceeds this.
    pub max_psi_some_avg10: Option<f64>,
}

impl MemoryGuardConfig {
    pub fn is_configured(&self) -> bool {
        self.min_mem_available_mib.is_some() || self.max_psi_some_avg10.is_some()
    }
}

fn d_max_sessions() -> usize {
    2
}
fn d_max_queue() -> usize {
    8
}
fn d_default_queue_wait() -> Duration {
    Duration::from_secs(60)
}
fn d_max_queue_wait() -> Duration {
    Duration::from_secs(600)
}
fn d_idle_timeout() -> Duration {
    Duration::from_secs(300)
}
fn d_max_session_lifetime() -> Duration {
    Duration::from_secs(1800)
}
fn d_default_command_timeout() -> Duration {
    Duration::from_secs(60)
}
fn d_max_command_timeout() -> Duration {
    Duration::from_secs(300)
}
fn d_cleanup_graceful_timeout() -> Duration {
    Duration::from_secs(10)
}
fn d_cleanup_verify_timeout() -> Duration {
    Duration::from_secs(10)
}
fn d_quarantine_retry_interval() -> Duration {
    Duration::from_secs(30)
}
fn d_max_output_bytes() -> usize {
    4 * 1024 * 1024
}

impl Config {
    pub fn load(path: &Path) -> Result<Config> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let mut cfg: Config =
            toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        let base = path.parent().unwrap_or(Path::new("/"));
        cfg.expand_paths(base);
        cfg.validate()?;
        Ok(cfg)
    }

    /// A config suitable for tests: everything rooted in `root`.
    pub fn for_tests(root: &Path) -> Config {
        Config {
            state_dir: root.join("state"),
            runtime_dir: root.join("run"),
            max_sessions: 2,
            max_queue: 8,
            default_queue_wait: Duration::from_secs(10),
            max_queue_wait: Duration::from_secs(30),
            idle_timeout: Duration::from_secs(30),
            max_session_lifetime: Duration::from_secs(120),
            default_command_timeout: Duration::from_secs(10),
            max_command_timeout: Duration::from_secs(30),
            cleanup_graceful_timeout: Duration::from_secs(2),
            cleanup_verify_timeout: Duration::from_secs(2),
            quarantine_retry_interval: Duration::from_millis(200),
            max_output_bytes: 64 * 1024,
            agent_browser_path: PathBuf::from("/nonexistent/agent-browser"),
            lightpanda_path: None,
            lightpanda_sha256: None,
            job_memory_max_bytes: None,
            memory_guard: MemoryGuardConfig::default(),
        }
    }

    /// `~/` expands to $HOME; other relative paths resolve against the
    /// directory containing the config file (so pilot assets can be referenced
    /// relative to the repository).
    fn expand_paths(&mut self, base: &Path) {
        let home = std::env::var_os("HOME").map(PathBuf::from);
        let fix = |p: &mut PathBuf| {
            if let (Ok(rest), Some(h)) = (p.strip_prefix("~"), home.as_ref()) {
                *p = h.join(rest);
            } else if p.is_relative() {
                *p = base.join(&*p);
            }
        };
        fix(&mut self.state_dir);
        fix(&mut self.runtime_dir);
        fix(&mut self.agent_browser_path);
        if let Some(p) = self.lightpanda_path.as_mut() {
            fix(p);
        }
    }

    pub fn validate(&self) -> Result<()> {
        if self.max_sessions == 0 {
            bail!("max_sessions must be >= 1");
        }
        if self.max_queue == 0 {
            bail!("max_queue must be >= 1");
        }
        if self.default_queue_wait > self.max_queue_wait {
            bail!("default_queue_wait exceeds max_queue_wait");
        }
        if self.default_command_timeout > self.max_command_timeout {
            bail!("default_command_timeout exceeds max_command_timeout");
        }
        if self.idle_timeout.is_zero() || self.max_session_lifetime.is_zero() {
            bail!("idle_timeout and max_session_lifetime must be non-zero");
        }
        for p in [&self.state_dir, &self.runtime_dir, &self.agent_browser_path] {
            if !p.is_absolute() {
                bail!("path {} must be absolute", p.display());
            }
        }
        if let Some(t) = self.memory_guard.max_psi_some_avg10
            && !(0.0..=100.0).contains(&t)
        {
            bail!("memory_guard.max_psi_some_avg10 must be within 0..=100");
        }
        Ok(())
    }

    pub fn socket_path(&self) -> PathBuf {
        self.runtime_dir.join("browserq.sock")
    }
    pub fn db_path(&self) -> PathBuf {
        self.state_dir.join("browserq.sqlite3")
    }
    pub fn jobs_dir(&self) -> PathBuf {
        self.state_dir.join("jobs")
    }
    pub fn artifacts_dir(&self) -> PathBuf {
        self.state_dir.join("artifacts")
    }
}

/// Durations are written as humantime strings ("90s", "5m").
mod humantime_serde_compat {
    use serde::{Deserialize, Deserializer, Serializer};
    use std::time::Duration;

    pub fn serialize<S: Serializer>(d: &Duration, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&humantime::format_duration(*d).to_string())
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
        let s = String::deserialize(d)?;
        humantime::parse_duration(&s).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_pilot_config() {
        let text =
            std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/config/pilot.toml"))
                .unwrap();
        let mut cfg: Config = toml::from_str(&text).unwrap();
        cfg.expand_paths(Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/config")));
        cfg.validate().unwrap();
        assert_eq!(cfg.max_sessions, 2);
        assert!(cfg.memory_guard.is_configured());
    }

    #[test]
    fn rejects_unknown_keys() {
        let text = r#"
            state_dir = "/tmp/x"
            runtime_dir = "/tmp/y"
            agent_browser_path = "/bin/true"
            max_sesions = 3
        "#;
        assert!(toml::from_str::<Config>(text).is_err());
    }
}
