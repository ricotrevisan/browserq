//! Admission memory-pressure guard. Thresholds come only from configuration;
//! when a configured signal cannot be read the guard fails closed.

use std::sync::Mutex;

use crate::config::MemoryGuardConfig;

#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct MemSample {
    pub mem_available_bytes: Option<u64>,
    pub psi_some_avg10: Option<f64>,
}

pub trait MemorySource: Send + Sync + 'static {
    fn sample(&self) -> MemSample;
}

pub struct ProcMemory;

impl MemorySource for ProcMemory {
    fn sample(&self) -> MemSample {
        MemSample {
            mem_available_bytes: std::fs::read_to_string("/proc/meminfo")
                .ok()
                .and_then(|t| parse_meminfo_available(&t)),
            psi_some_avg10: std::fs::read_to_string("/proc/pressure/memory")
                .ok()
                .and_then(|t| parse_psi_some_avg10(&t)),
        }
    }
}

/// Test double whose sample can be changed at runtime.
#[derive(Default)]
pub struct FixedMemory(pub Mutex<MemSample>);

impl FixedMemory {
    pub fn set(&self, s: MemSample) {
        *self.0.lock().unwrap() = s;
    }
}

impl MemorySource for FixedMemory {
    fn sample(&self) -> MemSample {
        *self.0.lock().unwrap()
    }
}

pub fn parse_meminfo_available(text: &str) -> Option<u64> {
    let line = text.lines().find(|l| l.starts_with("MemAvailable:"))?;
    let mut it = line.split_whitespace().skip(1);
    let v: u64 = it.next()?.parse().ok()?;
    match it.next() {
        Some("kB") => Some(v * 1024),
        _ => None,
    }
}

pub fn parse_psi_some_avg10(text: &str) -> Option<f64> {
    let line = text.lines().find(|l| l.starts_with("some "))?;
    line.split_whitespace()
        .find_map(|kv| kv.strip_prefix("avg10="))?
        .parse()
        .ok()
}

/// `None` when admission may proceed, otherwise a human-readable reason.
pub fn blocked_reason(cfg: &MemoryGuardConfig, s: &MemSample) -> Option<String> {
    if let Some(min) = cfg.min_mem_available_mib {
        match s.mem_available_bytes {
            None => return Some("MemAvailable unreadable (guard fails closed)".into()),
            Some(b) if b / (1024 * 1024) < min => {
                return Some(format!(
                    "MemAvailable {} MiB < configured {} MiB",
                    b / (1024 * 1024),
                    min
                ));
            }
            _ => {}
        }
    }
    if let Some(max) = cfg.max_psi_some_avg10 {
        match s.psi_some_avg10 {
            None => return Some("memory PSI unreadable (guard fails closed)".into()),
            Some(v) if v > max => {
                return Some(format!(
                    "memory PSI some avg10 {v:.2} > configured {max:.2}"
                ));
            }
            _ => {}
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_proc_formats() {
        let mi = "MemTotal:       16000000 kB\nMemFree: 1 kB\nMemAvailable:    7340032 kB\n";
        assert_eq!(parse_meminfo_available(mi), Some(7340032 * 1024));
        let psi = "some avg10=1.25 avg60=0.00 avg300=0.05 total=1\nfull avg10=0.50 avg60=0 avg300=0 total=1\n";
        assert_eq!(parse_psi_some_avg10(psi), Some(1.25));
    }

    #[test]
    fn unconfigured_guard_admits() {
        assert_eq!(
            blocked_reason(&MemoryGuardConfig::default(), &MemSample::default()),
            None
        );
    }

    #[test]
    fn configured_guard_blocks_and_fails_closed() {
        let cfg = MemoryGuardConfig {
            min_mem_available_mib: Some(2048),
            max_psi_some_avg10: Some(10.0),
        };
        let ok = MemSample {
            mem_available_bytes: Some(4096 * 1024 * 1024),
            psi_some_avg10: Some(0.5),
        };
        assert_eq!(blocked_reason(&cfg, &ok), None);
        let low = MemSample {
            mem_available_bytes: Some(1024 * 1024 * 1024),
            ..ok
        };
        assert!(blocked_reason(&cfg, &low).unwrap().contains("MemAvailable"));
        let psi = MemSample {
            psi_some_avg10: Some(25.0),
            ..ok
        };
        assert!(blocked_reason(&cfg, &psi).unwrap().contains("PSI"));
        assert!(
            blocked_reason(&cfg, &MemSample::default())
                .unwrap()
                .contains("fails closed")
        );
    }
}
