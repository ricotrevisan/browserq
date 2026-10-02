//! Small Linux helpers.

use std::io;

/// `bq-` + 12 chars of [a-z0-9] from getrandom(2) (~62 bits).
pub fn new_job_id() -> String {
    const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    let mut raw = [0u8; 12];
    fill_random(&mut raw).expect("getrandom");
    let s: String = raw
        .iter()
        .map(|b| ALPHABET[(*b as usize) % ALPHABET.len()] as char)
        .collect();
    format!("bq-{s}")
}

pub fn random_hex(n: usize) -> String {
    let mut raw = vec![0u8; n];
    fill_random(&mut raw).expect("getrandom");
    raw.iter().map(|b| format!("{b:02x}")).collect()
}

fn fill_random(buf: &mut [u8]) -> io::Result<()> {
    let mut off = 0;
    while off < buf.len() {
        // SAFETY: writes at most buf.len()-off bytes into buf[off..].
        let r = unsafe { libc::getrandom(buf[off..].as_mut_ptr().cast(), buf.len() - off, 0) };
        if r < 0 {
            let e = io::Error::last_os_error();
            if e.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(e);
        }
        off += r as usize;
    }
    Ok(())
}

/// Kernel boot id: processes cannot outlive a change of this value.
pub fn boot_id() -> String {
    std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .map(|s| s.trim().to_string())
        .unwrap_or_else(|_| "unknown".into())
}

pub fn euid() -> u32 {
    // SAFETY: geteuid never fails.
    unsafe { libc::geteuid() }
}

pub fn set_umask_private() {
    // SAFETY: umask never fails.
    unsafe {
        libc::umask(0o077);
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn job_ids_are_well_formed_and_distinct() {
        let a = super::new_job_id();
        let b = super::new_job_id();
        assert!(crate::protocol::valid_job_id(&a), "{a}");
        assert_ne!(a, b);
    }
}
