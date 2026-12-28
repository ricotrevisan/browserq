//! Validation of caller-supplied agent-browser arguments.
//!
//! Verified against agent-browser 0.38.1: global options are recognised
//! *anywhere* in argv (`get url --session other` targets session "other"), and
//! `--` is not an end-of-options marker (it is passed through as a positional).
//! A deny-list cannot be made safe under those rules, so this module is an
//! allow-list: known verbs, known per-verb flags, and positionals that never
//! start with `-`. Everything that selects the engine, session, browser
//! endpoint, profile, config, credentials or local files is browserq's job and
//! is rejected here.

use std::path::{Path, PathBuf};

/// Whether a command may have side effects outside the local browser.
/// Only sessions that ran exclusively `ReadOnly` commands may fall back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    ReadOnly,
    Mutating,
}

impl Class {
    pub fn as_str(self) -> &'static str {
        match self {
            Class::ReadOnly => "read_only",
            Class::Mutating => "mutating",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Validated {
    /// Arguments to append after browserq's own global options.
    pub args: Vec<String>,
    /// Verb (and sub-verb) only; safe to persist and log.
    pub verb: String,
    pub class: Class,
    pub artifacts: Vec<PathBuf>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Pos {
    Any,
    Url,
}

struct Spec {
    verb: &'static str,
    subs: &'static [&'static str],
    /// Allowed flags; `true` means the flag consumes one value.
    flags: &'static [(&'static str, bool)],
    min_pos: usize,
    max_pos: usize,
    pos: Pos,
    class: Class,
}

const fn spec(
    verb: &'static str,
    subs: &'static [&'static str],
    flags: &'static [(&'static str, bool)],
    min_pos: usize,
    max_pos: usize,
    pos: Pos,
    class: Class,
) -> Spec {
    Spec {
        verb,
        subs,
        flags,
        min_pos,
        max_pos,
        pos,
        class,
    }
}

use Class::{Mutating as M, ReadOnly as R};

const SNAPSHOT_FLAGS: &[(&str, bool)] = &[
    ("-i", false),
    ("--interactive", false),
    ("-c", false),
    ("--compact", false),
    ("-d", true),
    ("--depth", true),
    ("-s", true),
    ("--selector", true),
];
const WAIT_FLAGS: &[(&str, bool)] = &[
    ("--url", true),
    ("--load", true),
    ("--text", true),
    ("-t", true),
    ("--timeout", true),
];

const SPECS: &[Spec] = &[
    spec("open", &[], &[], 1, 1, Pos::Url, R),
    spec("read", &[], &[], 0, 1, Pos::Url, R),
    spec("snapshot", &[], SNAPSHOT_FLAGS, 0, 0, Pos::Any, R),
    spec(
        "get",
        &[
            "text", "html", "value", "attr", "title", "url", "count", "box", "styles",
        ],
        &[],
        0,
        2,
        Pos::Any,
        R,
    ),
    spec(
        "is",
        &["visible", "enabled", "checked"],
        &[],
        1,
        1,
        Pos::Any,
        R,
    ),
    spec("wait", &[], WAIT_FLAGS, 0, 1, Pos::Any, R),
    spec("scroll", &[], &[], 1, 2, Pos::Any, R),
    spec("scrollintoview", &[], &[], 1, 1, Pos::Any, R),
    spec("back", &[], &[], 0, 0, Pos::Any, R),
    spec("forward", &[], &[], 0, 0, Pos::Any, R),
    spec("reload", &[], &[], 0, 0, Pos::Any, M),
    spec("console", &[], &[("--clear", false)], 0, 0, Pos::Any, R),
    spec("errors", &[], &[("--clear", false)], 0, 0, Pos::Any, R),
    spec("diff", &["snapshot"], &[], 0, 0, Pos::Any, R),
    // Local browser state only. Cookie *import* has its own request type so
    // values never travel in argv; reading cookies back is not offered.
    spec("cookies", &["clear"], &[], 0, 0, Pos::Any, R),
    spec(
        "set",
        &["viewport", "device", "media", "geo", "offline"],
        &[],
        0,
        3,
        Pos::Any,
        R,
    ),
    spec("click", &[], &[("--new-tab", false)], 1, 1, Pos::Any, M),
    spec("dblclick", &[], &[], 1, 1, Pos::Any, M),
    spec("hover", &[], &[], 1, 1, Pos::Any, M),
    spec("focus", &[], &[], 1, 1, Pos::Any, M),
    spec("check", &[], &[], 1, 1, Pos::Any, M),
    spec("uncheck", &[], &[], 1, 1, Pos::Any, M),
    spec(
        "type",
        &[],
        &[("--clear", false), ("--delay", true)],
        2,
        2,
        Pos::Any,
        M,
    ),
    spec("fill", &[], &[], 2, 2, Pos::Any, M),
    spec("press", &[], &[], 1, 1, Pos::Any, M),
    spec("keyboard", &["type", "inserttext"], &[], 1, 1, Pos::Any, M),
    spec("select", &[], &[], 2, 32, Pos::Any, M),
    spec("drag", &[], &[], 2, 2, Pos::Any, M),
    spec("find", &[], &[], 2, 4, Pos::Any, M),
    spec(
        "mouse",
        &["move", "down", "up", "wheel"],
        &[],
        0,
        2,
        Pos::Any,
        M,
    ),
    spec("eval", &[], &[("-b", false)], 1, 1, Pos::Any, M),
];

const MAX_ARGS: usize = 64;
const MAX_ARG_BYTES: usize = 16 * 1024;
const MAX_TOTAL_BYTES: usize = 64 * 1024;

pub fn validate(input: &[String], artifacts_dir: &Path) -> Result<Validated, String> {
    if input.is_empty() {
        return Err("missing agent-browser command".into());
    }
    if input.len() > MAX_ARGS {
        return Err(format!("too many arguments (max {MAX_ARGS})"));
    }
    let mut total = 0;
    for a in input {
        if a.len() > MAX_ARG_BYTES {
            return Err(format!("argument longer than {MAX_ARG_BYTES} bytes"));
        }
        if a.bytes().any(|b| b == 0) {
            return Err("argument contains NUL".into());
        }
        total += a.len();
    }
    if total > MAX_TOTAL_BYTES {
        return Err(format!("arguments exceed {MAX_TOTAL_BYTES} bytes"));
    }

    let mut out = Vec::with_capacity(input.len());
    let mut rest = input;
    // Caller-chosen global options: output format (`--json`) and post-action
    // delta observation (`--observe`). Allowed at most once each before the verb.
    let mut seen_json = false;
    let mut seen_observe = false;
    while let Some(first) = rest.first() {
        if first == "--json" && !seen_json {
            seen_json = true;
            out.push("--json".to_string());
            rest = &rest[1..];
        } else if first == "--observe" && !seen_observe {
            seen_observe = true;
            out.push("--observe".to_string());
            rest = &rest[1..];
        } else {
            break;
        }
    }
    let Some((verb, rest)) = rest.split_first() else {
        return Err("missing agent-browser command".into());
    };

    if verb == "screenshot" {
        return screenshot(out, rest, artifacts_dir);
    }
    if verb == "tab" {
        return tab(out, rest);
    }

    let Some(spec) = SPECS.iter().find(|s| s.verb == verb) else {
        return Err(format!(
            "command '{}' is not allowed through browserq",
            printable(verb)
        ));
    };
    out.push(spec.verb.to_string());
    let mut verb_name = spec.verb.to_string();
    let mut rest = rest;
    if !spec.subs.is_empty() {
        let Some((sub, r)) = rest.split_first() else {
            return Err(format!(
                "'{}' needs one of: {}",
                spec.verb,
                spec.subs.join(", ")
            ));
        };
        let Some(sub) = spec.subs.iter().find(|s| *s == sub) else {
            return Err(format!(
                "'{} {}' is not allowed through browserq",
                spec.verb,
                printable(sub)
            ));
        };
        out.push(sub.to_string());
        verb_name = format!("{} {}", spec.verb, sub);
        rest = r;
    }

    let mut positionals = 0;
    let mut i = 0;
    while i < rest.len() {
        let a = &rest[i];
        if a.starts_with('-') {
            if a == "--observe" && !seen_observe {
                seen_observe = true;
                out.push("--observe".to_string());
                i += 1;
                continue;
            }
            let Some((flag, takes)) = spec.flags.iter().find(|(f, _)| f == a) else {
                return Err(format!(
                    "option '{}' is not allowed for '{}' (values may not start with '-')",
                    printable(a),
                    verb_name
                ));
            };
            out.push(flag.to_string());
            if *takes {
                let Some(v) = rest.get(i + 1) else {
                    return Err(format!("option '{flag}' needs a value"));
                };
                if v.starts_with('-') || v.is_empty() {
                    return Err(format!("value for '{flag}' may not start with '-'"));
                }
                out.push(v.clone());
                i += 1;
            }
        } else {
            positionals += 1;
            match spec.pos {
                Pos::Url => out.push(check_url(a)?),
                Pos::Any => out.push(a.clone()),
            }
        }
        i += 1;
    }
    if positionals < spec.min_pos || positionals > spec.max_pos {
        return Err(format!(
            "'{}' takes {}..={} arguments, got {}",
            verb_name, spec.min_pos, spec.max_pos, positionals
        ));
    }
    Ok(Validated {
        args: out,
        verb: verb_name,
        class: spec.class,
        artifacts: vec![],
    })
}

fn tab(mut out: Vec<String>, rest: &[String]) -> Result<Validated, String> {
    out.push("tab".into());
    let verb = match rest {
        [] => "tab".to_string(),
        [s] if s == "list" || s == "close" => {
            out.push(s.clone());
            format!("tab {s}")
        }
        [n] if !n.is_empty() && n.len() <= 3 && n.bytes().all(|b| b.is_ascii_digit()) => {
            out.push(n.clone());
            "tab select".to_string()
        }
        [s, u] if s == "new" => {
            out.push("new".into());
            out.push(check_url(u)?);
            "tab new".to_string()
        }
        [s] if s == "new" => {
            out.push("new".into());
            "tab new".to_string()
        }
        _ => return Err("allowed: tab [list|close|new [url]|<index>]".into()),
    };
    Ok(Validated {
        args: out,
        verb,
        class: Class::ReadOnly,
        artifacts: vec![],
    })
}

/// `screenshot [selector] [file.png] [--full]`. File names are plain names and
/// are rewritten into the job's artifact directory; callers never choose a path.
fn screenshot(
    mut out: Vec<String>,
    rest: &[String],
    artifacts_dir: &Path,
) -> Result<Validated, String> {
    out.push("screenshot".into());
    let mut selector: Option<&String> = None;
    let mut path: Option<PathBuf> = None;
    let mut full = false;
    for a in rest {
        if a == "--full" {
            full = true;
        } else if a.starts_with('-') {
            return Err(format!(
                "option '{}' is not allowed for 'screenshot'",
                printable(a)
            ));
        } else if is_image_name(a) {
            if path.is_some() {
                return Err("screenshot takes at most one file name".into());
            }
            if !safe_file_name(a) {
                return Err(
                    "screenshot file must be a plain name like page.png (no directories)".into(),
                );
            }
            path = Some(artifacts_dir.join(a));
        } else {
            if selector.is_some() || path.is_some() {
                return Err("usage: screenshot [selector] [name.png] [--full]".into());
            }
            selector = Some(a);
        }
    }
    if let Some(s) = selector {
        out.push(s.clone());
    }
    let mut artifacts = vec![];
    if let Some(p) = path {
        out.push(p.to_string_lossy().into_owned());
        artifacts.push(p);
    }
    if full {
        out.push("--full".into());
    }
    Ok(Validated {
        args: out,
        verb: "screenshot".into(),
        class: Class::ReadOnly,
        artifacts,
    })
}

fn is_image_name(a: &str) -> bool {
    let l = a.to_ascii_lowercase();
    l.ends_with(".png") || l.ends_with(".jpg") || l.ends_with(".jpeg")
}

fn safe_file_name(a: &str) -> bool {
    a.len() <= 100
        && !a.starts_with('.')
        && a.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'_' || b == b'-')
}

/// Largest cookie file accepted for import.
pub const MAX_COOKIE_BYTES: usize = 128 * 1024;

/// Arguments for `cookies set --curl <staged file>` scoped by exactly one of
/// `url` or `domain` (agent-browser rejects unscoped imports on about:blank).
/// The cookie values themselves stay in the 0600 staged file.
pub fn cookie_import_args(
    staged: &Path,
    url: Option<&str>,
    domain: Option<&str>,
) -> Result<Vec<String>, String> {
    let mut a = vec![
        "cookies".to_string(),
        "set".into(),
        "--curl".into(),
        staged.to_string_lossy().into_owned(),
    ];
    match (url, domain) {
        (Some(u), None) => {
            a.push("--url".into());
            a.push(check_url(u)?);
        }
        (None, Some(d)) => {
            if !valid_domain(d) {
                return Err("domain must be a host name like example.com or .example.com".into());
            }
            a.push("--domain".into());
            a.push(d.to_string());
        }
        _ => return Err("cookie import needs exactly one of --url or --domain".into()),
    }
    Ok(a)
}

pub fn check_cookie_content(c: &str) -> Result<(), String> {
    if c.trim().is_empty() {
        return Err("cookie file is empty".into());
    }
    if c.len() > MAX_COOKIE_BYTES {
        return Err(format!("cookie file larger than {MAX_COOKIE_BYTES} bytes"));
    }
    if c.bytes().any(|b| b == 0) {
        return Err("cookie file contains NUL".into());
    }
    Ok(())
}

fn valid_domain(d: &str) -> bool {
    let host = d.strip_prefix('.').unwrap_or(d);
    !host.is_empty()
        && d.len() <= 253
        && !host.starts_with('-')
        && !host.starts_with('.')
        && host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.')
}

/// Only http(s) navigations (and about:blank). No file:, chrome:, devtools:,
/// javascript:, data: or ws: URLs.
fn check_url(u: &str) -> Result<String, String> {
    if u == "about:blank" {
        return Ok(u.to_string());
    }
    let parsed = url::Url::parse(u).map_err(|_| "URL must be absolute http(s)".to_string())?;
    match parsed.scheme() {
        "http" | "https" => {}
        _ => return Err("only http and https URLs are allowed".into()),
    }
    if parsed.host_str().is_none_or(str::is_empty) {
        return Err("URL needs a host".into());
    }
    Ok(parsed.to_string())
}

/// Error messages echo at most a short, sanitised prefix of rejected tokens
/// (they never contain URLs; rejected tokens are flags or verbs).
fn printable(s: &str) -> String {
    let mut p: String = s
        .chars()
        .take(40)
        .map(|c| if c.is_control() { '?' } else { c })
        .collect();
    if s.chars().count() > 40 {
        p.push('…');
    }
    p
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(args: &[&str]) -> Result<Validated, String> {
        let a: Vec<String> = args.iter().map(|s| s.to_string()).collect();
        validate(&a, Path::new("/arts/bq-x"))
    }

    #[test]
    fn allows_common_read_only_workflow() {
        let r = v(&["open", "https://example.com/a?b=c"]).unwrap();
        assert_eq!(r.class, Class::ReadOnly);
        assert_eq!(r.verb, "open");
        assert_eq!(r.args, vec!["open", "https://example.com/a?b=c"]);
        assert_eq!(
            v(&["snapshot", "-i", "-c", "-d", "3"]).unwrap().class,
            Class::ReadOnly
        );
        assert_eq!(v(&["get", "text", "h1"]).unwrap().verb, "get text");
        assert_eq!(
            v(&["--json", "get", "title"]).unwrap().args,
            vec!["--json", "get", "title"]
        );
        assert!(v(&["wait", "--load", "networkidle"]).is_ok());
        assert!(v(&["read"]).is_ok());
    }

    #[test]
    fn classifies_mutations() {
        assert_eq!(v(&["click", "@e1"]).unwrap().class, Class::Mutating);
        assert_eq!(v(&["fill", "@e2", "hello"]).unwrap().class, Class::Mutating);
        assert_eq!(v(&["eval", "1+1"]).unwrap().class, Class::Mutating);
        assert_eq!(v(&["reload"]).unwrap().class, Class::Mutating);
    }

    #[test]
    fn rejects_session_engine_and_endpoint_overrides_anywhere() {
        for bad in [
            vec!["get", "url", "--session", "other"],
            vec!["--session", "x", "open", "https://a.example"],
            vec!["open", "https://a.example", "--cdp", "9222"],
            vec!["snapshot", "--engine", "chrome"],
            vec!["snapshot", "--auto-connect"],
            vec!["open", "https://a.example", "--profile", "Default"],
            vec!["open", "https://a.example", "--executable-path", "/bin/sh"],
            vec!["open", "https://a.example", "--config", "/tmp/c.json"],
            vec!["open", "https://a.example", "--provider", "browserless"],
            vec!["open", "https://a.example", "--state", "/tmp/s.json"],
            vec!["open", "https://a.example", "--headers", "{}"],
            vec![
                "open",
                "https://a.example",
                "--args",
                "--remote-debugging-port=1",
            ],
            vec!["open", "https://a.example", "--namespace", "n"],
            vec!["snapshot", "--cdp=9222"],
            vec!["get", "title", "--", "--cdp", "9222"],
            vec!["snapshot", "-p", "ios"],
        ] {
            assert!(v(&bad).is_err(), "accepted {bad:?}");
        }
    }

    #[test]
    fn rejects_dangerous_verbs() {
        for bad in [
            vec!["connect", "9222"],
            vec!["close"],
            vec!["close", "--all"],
            vec!["storage", "local"],
            vec!["state", "save", "/tmp/x.json"],
            vec!["auth", "login", "x"],
            vec!["upload", "#f", "/etc/passwd"],
            vec!["download", "#a", "/tmp/x"],
            vec!["pdf", "/tmp/x.pdf"],
            vec!["dashboard", "start"],
            vec!["stream", "enable"],
            vec!["inspect"],
            vec!["get", "cdp-url"],
            vec!["set", "credentials", "u", "p"],
            vec!["set", "headers", "{}"],
            vec!["network", "har", "start"],
            vec!["batch", "open https://x"],
            vec!["plugin", "add", "x"],
            vec!["install"],
            vec!["upgrade"],
            vec!["session", "list"],
            vec!["clipboard", "read"],
            vec!["mcp"],
            vec!["chat", "hi"],
            vec!["wait", "--fn", "1"],
        ] {
            assert!(v(&bad).is_err(), "accepted {bad:?}");
        }
    }

    #[test]
    fn rejects_non_http_urls() {
        for bad in [
            "file:///etc/passwd",
            "chrome://settings",
            "javascript:alert(1)",
            "data:text/html,hi",
            "ws://127.0.0.1:9222/devtools/browser",
            "devtools://devtools",
            "example.com",
        ] {
            assert!(v(&["open", bad]).is_err(), "accepted {bad}");
            assert!(v(&["tab", "new", bad]).is_err(), "accepted tab new {bad}");
        }
        assert!(v(&["open", "about:blank"]).is_ok());
    }

    #[test]
    fn positional_values_cannot_look_like_flags() {
        assert!(v(&["fill", "@e1", "-5"]).is_err());
        assert!(v(&["eval", "--cdp"]).is_err());
        assert!(v(&["wait", "--text", "--session"]).is_err());
    }

    #[test]
    fn screenshot_paths_are_confined() {
        let r = v(&["screenshot", "page.png"]).unwrap();
        assert_eq!(r.args, vec!["screenshot", "/arts/bq-x/page.png"]);
        assert_eq!(r.artifacts, vec![PathBuf::from("/arts/bq-x/page.png")]);
        let r = v(&["screenshot", "#main", "m.png", "--full"]).unwrap();
        assert_eq!(
            r.args,
            vec!["screenshot", "#main", "/arts/bq-x/m.png", "--full"]
        );
        for bad in [
            vec!["screenshot", "/tmp/x.png"],
            vec!["screenshot", "../x.png"],
            vec!["screenshot", ".hidden.png"],
            vec!["screenshot", "a.png", "b.png"],
            vec!["screenshot", "--annotate"],
        ] {
            assert!(v(&bad).is_err(), "accepted {bad:?}");
        }
    }

    #[test]
    fn cookie_import_is_scoped_and_value_free() {
        let p = Path::new("/jobs/bq-x/secrets/cookies-1");
        assert_eq!(
            cookie_import_args(p, None, Some("example.com")).unwrap(),
            vec![
                "cookies",
                "set",
                "--curl",
                "/jobs/bq-x/secrets/cookies-1",
                "--domain",
                "example.com"
            ]
        );
        assert_eq!(
            cookie_import_args(p, Some("https://app.example.com/x"), None).unwrap()[4..],
            ["--url".to_string(), "https://app.example.com/x".to_string()]
        );
        assert!(cookie_import_args(p, None, None).is_err());
        assert!(cookie_import_args(p, Some("https://a.example"), Some("a.example")).is_err());
        for bad in ["", "-x.com", "a b.com", "a.com/x", "..com", "--cdp"] {
            assert!(cookie_import_args(p, None, Some(bad)).is_err(), "{bad}");
        }
        assert!(cookie_import_args(p, Some("file:///etc/passwd"), None).is_err());
        assert!(check_cookie_content("").is_err());
        assert!(check_cookie_content(&"a".repeat(MAX_COOKIE_BYTES + 1)).is_err());
        assert!(check_cookie_content("sid=1").is_ok());
    }

    #[test]
    fn cookies_clear_is_the_only_passthrough_cookie_command() {
        assert_eq!(v(&["cookies", "clear"]).unwrap().verb, "cookies clear");
        for bad in [
            vec!["cookies"],
            vec!["cookies", "get"],
            vec!["cookies", "set", "a", "b"],
        ] {
            assert!(v(&bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn allows_observe_flag_leading_or_trailing_once() {
        assert_eq!(
            v(&["--observe", "click", "@e1"]).unwrap().args,
            vec!["--observe", "click", "@e1"]
        );
        assert_eq!(
            v(&["--json", "--observe", "click", "@e1"]).unwrap().args,
            vec!["--json", "--observe", "click", "@e1"]
        );
        assert_eq!(
            v(&["--observe", "--json", "fill", "@e2", "hi"]).unwrap().args,
            vec!["--observe", "--json", "fill", "@e2", "hi"]
        );
        assert_eq!(
            v(&["click", "@e1", "--observe"]).unwrap().args,
            vec!["click", "@e1", "--observe"]
        );
        assert_eq!(
            v(&["wait", "--load", "networkidle", "--observe"]).unwrap().args,
            vec!["wait", "--load", "networkidle", "--observe"]
        );
        for bad in [
            vec!["--observe"],
            vec!["--observe", "--json"],
            vec!["--observe", "--observe", "click", "@e1"],
            vec!["--observe", "click", "@e1", "--observe"],
            vec!["click", "@e1", "--observe", "--observe"],
            vec!["wait", "--text", "--observe"],
        ] {
            assert!(v(&bad).is_err(), "accepted {bad:?}");
        }
    }

    #[test]
    fn size_limits() {
        let big = "x".repeat(MAX_ARG_BYTES + 1);
        assert!(validate(&["eval".into(), big], Path::new("/a")).is_err());
        assert!(validate(&["eval".into(), "a\0b".into()], Path::new("/a")).is_err());
        assert!(validate(&[], Path::new("/a")).is_err());
    }
}
