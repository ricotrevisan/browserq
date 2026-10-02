use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::{Parser, Subcommand};

use browserq::client::{Conn, call};
use browserq::protocol::*;
use browserq::routing::{Workflow, advise};

#[derive(Parser)]
#[command(
    name = "browserq",
    version,
    about = "Admission queue and supervisor for agent-browser sessions (lab pilot)"
)]
struct Cli {
    /// Daemon socket [default: ~/.local/state/browserq/run/browserq.sock]
    #[arg(long, env = "BROWSERQ_SOCKET", global = true)]
    socket: Option<PathBuf>,
    /// Agent namespace within your OS user. Organisational, not a security boundary.
    #[arg(long, env = "BROWSERQ_AGENT", default_value = "default", global = true)]
    agent: String,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the daemon (re-execs itself into a delegated systemd user scope).
    Daemon {
        #[arg(long)]
        config: PathBuf,
        /// The current cgroup is already delegated to this process; do not re-exec.
        #[arg(long)]
        no_scope: bool,
    },
    /// Request a browser session lease; waits in the queue until admitted.
    Start {
        #[arg(long, default_value = "chrome")]
        engine: String,
        #[arg(long)]
        label: Option<String>,
        /// Maximum queue wait, e.g. 30s, 5m (capped by the daemon).
        #[arg(long, value_parser = humantime::parse_duration)]
        wait: Option<Duration>,
        /// Return as soon as the job id is known; the entry stays queued until
        /// its wait elapses even after this command exits.
        #[arg(long)]
        detach: bool,
        #[arg(long)]
        json: bool,
    },
    /// Wait for a detached queued session to be admitted.
    Wait {
        job: String,
        #[arg(long, value_parser = humantime::parse_duration)]
        wait: Option<Duration>,
        #[arg(long)]
        json: bool,
    },
    /// Run one agent-browser command inside the session: browserq exec <job> -- snapshot -i
    Exec {
        job: String,
        #[arg(long, value_parser = humantime::parse_duration)]
        timeout: Option<Duration>,
        /// Print the full result envelope as JSON instead of raw output.
        #[arg(long)]
        json: bool,
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, required = true)]
        args: Vec<String>,
    },
    /// Import or clear cookies in a session (values never travel in argv).
    #[command(subcommand)]
    Cookies(CookiesCmd),
    /// Close a session (or cancel a queued one) and release its lease once
    /// every process is verified gone.
    #[command(alias = "cancel")]
    Close {
        job: String,
        #[arg(long)]
        json: bool,
    },
    /// Close a read-only Lightpanda session and queue a fresh Chrome session.
    Fallback {
        job: String,
        #[arg(long, value_parser = humantime::parse_duration)]
        wait: Option<Duration>,
        #[arg(long)]
        detach: bool,
        #[arg(long)]
        json: bool,
    },
    /// Capacity, queue, memory guard and your sessions.
    Status {
        /// Include every agent namespace of your OS user.
        #[arg(long)]
        all: bool,
        #[arg(long)]
        json: bool,
    },
    /// Print engine guidance for a workflow kind.
    Route {
        /// public-read | visual | authenticated | interactive | unknown
        workflow: String,
        /// Whether lightpanda is configured on your daemon.
        #[arg(long, default_value_t = true)]
        lightpanda_available: bool,
    },
}

#[derive(Subcommand)]
enum CookiesCmd {
    /// Import a cookie file (JSON array, "Copy as cURL" dump, or Cookie header).
    /// The file is read here and sent over the private socket; the daemon
    /// stages it 0600 for one agent-browser call and deletes it. Cookies live
    /// only in this session's temporary profile and disappear on close.
    Import {
        job: String,
        /// Cookie file path, or `-` for stdin.
        file: PathBuf,
        /// Scope cookies to this URL's host.
        #[arg(long, conflicts_with = "domain", required_unless_present = "domain")]
        url: Option<String>,
        /// Scope cookies to this domain (e.g. example.com or .example.com).
        #[arg(long)]
        domain: Option<String>,
        #[arg(long, value_parser = humantime::parse_duration)]
        timeout: Option<Duration>,
    },
    /// Remove all cookies from the session.
    Clear { job: String },
}

fn read_cookie_file(path: &std::path::Path) -> Result<String> {
    use std::io::Read;
    let limit = browserq::passthrough::MAX_COOKIE_BYTES as u64 + 1;
    let mut buf = String::new();
    if path.as_os_str() == "-" {
        std::io::stdin().take(limit).read_to_string(&mut buf)?;
    } else {
        std::fs::File::open(path)
            .with_context(|| format!("opening cookie file {}", path.display()))?
            .take(limit)
            .read_to_string(&mut buf)
            .with_context(|| format!("reading cookie file {}", path.display()))?;
    }
    Ok(buf)
}

/// Print an exec result and map it to an exit code.
fn finish_exec(resp: Response, json: bool) -> Result<u8> {
    if json {
        println!("{}", serde_json::to_string(&resp)?);
    }
    Ok(match resp {
        Response::ExecResult {
            outcome,
            exit_code,
            stdout,
            stderr,
            truncated,
            artifacts,
            ..
        } => {
            if !json {
                print!("{stdout}");
                eprint!("{stderr}");
                if truncated {
                    eprintln!("browserq: output truncated");
                }
                for a in &artifacts {
                    eprintln!("browserq: artifact {a}");
                }
            }
            match outcome {
                CommandOutcome::Succeeded => 0,
                CommandOutcome::Failed => exit_code.unwrap_or(1).clamp(1, 255) as u8,
                CommandOutcome::TimedOut => {
                    eprintln!(
                        "browserq: command deadline exceeded; browser-side outcome unknown (not retried)"
                    );
                    124
                }
                CommandOutcome::Killed => {
                    eprintln!("browserq: command killed (session closed or expired)");
                    137
                }
                CommandOutcome::SpawnFailed | CommandOutcome::OutcomeUnknown => 70,
            }
        }
        other => report(other, json),
    })
}

fn exit_for(code: ErrorCode) -> u8 {
    match code {
        ErrorCode::BadRequest => 64,
        ErrorCode::Rejected | ErrorCode::FallbackNotAllowed => 65,
        ErrorCode::NotFound | ErrorCode::Closed => 66,
        ErrorCode::EngineUnavailable | ErrorCode::ShuttingDown => 69,
        ErrorCode::Internal => 70,
        ErrorCode::CleanupUnverified => 74,
        ErrorCode::QueueFull | ErrorCode::QueueTimeout | ErrorCode::Busy | ErrorCode::NotActive => {
            75
        }
    }
}

fn default_socket() -> PathBuf {
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_default();
    home.join(".local/state/browserq/run/browserq.sock")
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    if let Cmd::Daemon { config, no_scope } = &cli.cmd {
        tracing_subscriber::fmt()
            .with_env_filter(
                tracing_subscriber::EnvFilter::try_from_env("BROWSERQ_LOG")
                    .unwrap_or_else(|_| "info".into()),
            )
            .with_writer(std::io::stderr)
            .init();
        return match browserq::daemon::run(config, *no_scope) {
            Ok(()) => ExitCode::SUCCESS,
            Err(e) => {
                eprintln!("browserq daemon: {e:#}");
                ExitCode::from(70)
            }
        };
    }
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    match rt.block_on(client_main(cli)) {
        Ok(c) => ExitCode::from(c),
        Err(e) => {
            eprintln!("browserq: {e:#}");
            ExitCode::from(69)
        }
    }
}

fn ms(d: Option<Duration>) -> Option<u64> {
    d.map(|d| d.as_millis() as u64)
}

async fn client_main(cli: Cli) -> Result<u8> {
    let socket = cli.socket.clone().unwrap_or_else(default_socket);
    let agent = cli.agent.clone();
    match cli.cmd {
        Cmd::Daemon { .. } => unreachable!(),
        Cmd::Start {
            engine,
            label,
            wait,
            detach,
            json,
        } => {
            let Some(engine) = Engine::parse(&engine) else {
                eprintln!("browserq: --engine must be chrome or lightpanda");
                return Ok(64);
            };
            let req = Request::Start {
                agent,
                engine,
                label,
                wait_ms: ms(wait),
                detach,
            };
            follow_queue(&socket, &req, json).await
        }
        Cmd::Wait { job, wait, json } => {
            let req = Request::Wait {
                agent,
                job_id: job,
                wait_ms: ms(wait),
            };
            follow_queue(&socket, &req, json).await
        }
        Cmd::Fallback {
            job,
            wait,
            detach,
            json,
        } => {
            let req = Request::Fallback {
                agent,
                job_id: job,
                wait_ms: ms(wait),
                detach,
            };
            follow_queue(&socket, &req, json).await
        }
        Cmd::Exec {
            job,
            timeout,
            json,
            args,
        } => {
            let args = match args.first().map(String::as_str) {
                Some("--") => args[1..].to_vec(),
                _ => args,
            };
            let req = Request::Exec {
                agent,
                job_id: job,
                args,
                timeout_ms: ms(timeout),
            };
            let resp = call(&socket, &req).await?;
            finish_exec(resp, json)
        }
        Cmd::Cookies(CookiesCmd::Import {
            job,
            file,
            url,
            domain,
            timeout,
        }) => {
            let content = match read_cookie_file(&file) {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("browserq: {e:#}");
                    return Ok(66);
                }
            };
            let req = Request::ImportCookies {
                agent,
                job_id: job,
                content,
                url,
                domain,
                timeout_ms: ms(timeout),
            };
            finish_exec(call(&socket, &req).await?, false)
        }
        Cmd::Cookies(CookiesCmd::Clear { job }) => {
            let req = Request::Exec {
                agent,
                job_id: job,
                args: vec!["cookies".into(), "clear".into()],
                timeout_ms: None,
            };
            finish_exec(call(&socket, &req).await?, false)
        }
        Cmd::Close { job, json } => {
            let resp = call(&socket, &Request::Close { agent, job_id: job }).await?;
            Ok(match resp {
                Response::Closed { job_id, reason } => {
                    if json {
                        println!(
                            "{}",
                            serde_json::json!({"job_id": job_id, "closed": reason})
                        );
                    } else {
                        println!("{job_id} closed ({reason})");
                    }
                    0
                }
                other => report(other, json),
            })
        }
        Cmd::Status { all, json } => {
            let resp = call(&socket, &Request::Status { agent, all }).await?;
            Ok(match resp {
                Response::Status(v) if json => {
                    println!("{}", serde_json::to_string_pretty(&v)?);
                    0
                }
                Response::Status(v) => {
                    print_status(&v);
                    0
                }
                other => report(other, json),
            })
        }
        Cmd::Route {
            workflow,
            lightpanda_available,
        } => {
            let Some(w) = Workflow::parse(&workflow) else {
                let names: Vec<&str> = Workflow::ALL.iter().map(|(n, _)| *n).collect();
                eprintln!("browserq: workflow must be one of {}", names.join(", "));
                return Ok(64);
            };
            let a = advise(w, lightpanda_available);
            println!("engine: {}\nwhy: {}", a.engine.as_str(), a.rationale);
            Ok(0)
        }
    }
}

/// Stream queue progress to stderr; print the job id on stdout once admitted.
async fn follow_queue(socket: &std::path::Path, req: &Request, json: bool) -> Result<u8> {
    let mut c = Conn::open(socket, req).await?;
    let mut last_job = None;
    while let Some(r) = c.next().await? {
        if json {
            println!("{}", serde_json::to_string(&r)?);
        }
        match r {
            Response::Queued {
                job_id,
                position,
                queue_len,
                blocked_reason,
            } => {
                if !json {
                    let why = blocked_reason
                        .map(|b| format!("; admission paused: {b}"))
                        .unwrap_or_default();
                    eprintln!("browserq: {job_id} queued at {position}/{queue_len}{why}");
                }
                last_job = Some(job_id);
                if matches!(
                    req,
                    Request::Start { detach: true, .. } | Request::Fallback { detach: true, .. }
                ) {
                    if !json {
                        println!("{}", last_job.as_deref().unwrap_or_default());
                    }
                    return Ok(0);
                }
            }
            Response::Admitted { job_id, engine } => {
                if !json {
                    eprintln!("browserq: {job_id} admitted ({})", engine.as_str());
                    println!("{job_id}");
                }
                return Ok(0);
            }
            other => {
                if let (Some(j), false) = (&last_job, json) {
                    eprintln!("browserq: {j}: not admitted");
                }
                return Ok(report(other, json));
            }
        }
    }
    eprintln!("browserq: daemon closed the connection");
    Ok(69)
}

fn report(r: Response, json: bool) -> u8 {
    match r {
        Response::Error(e) => {
            if !json {
                eprintln!("browserq: {:?}: {}", e.code, e.message);
            }
            exit_for(e.code)
        }
        _ => {
            eprintln!("browserq: unexpected response");
            70
        }
    }
}

fn print_status(v: &StatusView) {
    println!(
        "leases {}/{}  queue {}/{}  engines {}  daemon pid {} ({})",
        v.leased,
        v.max_sessions,
        v.queued,
        v.max_queue,
        v.engines
            .iter()
            .map(|e| e.as_str())
            .collect::<Vec<_>>()
            .join(","),
        v.daemon_pid,
        v.instance_id
    );
    let g = &v.memory_guard;
    if g.configured {
        println!(
            "memory guard: {} (MemAvailable {} MiB, min {}; PSI some avg10 {}, max {})",
            if g.admitting {
                "admitting".to_string()
            } else {
                format!("PAUSED: {}", g.blocked_reason.clone().unwrap_or_default())
            },
            g.mem_available_mib.map_or("?".into(), |v| v.to_string()),
            g.min_mem_available_mib
                .map_or("-".into(), |v| v.to_string()),
            g.psi_some_avg10.map_or("?".into(), |v| format!("{v:.2}")),
            g.max_psi_some_avg10
                .map_or("-".into(), |v| format!("{v:.2}")),
        );
    } else {
        println!("memory guard: not configured");
    }
    if v.sessions.is_empty() {
        println!(
            "no sessions (uid {}, agent {})",
            v.caller_uid, v.caller_agent
        );
        return;
    }
    println!(
        "{:<16} {:<12} {:<10} {:<11} {:>4} {:>6} {:>6} {:>9} {:>5}  note",
        "JOB", "AGENT", "ENGINE", "STATE", "POS", "IDLE", "LEFT", "MEM_MiB", "TASKS"
    );
    for s in &v.sessions {
        let opt = |o: Option<u64>| o.map_or("-".to_string(), |v| v.to_string());
        println!(
            "{:<16} {:<12} {:<10} {:<11} {:>4} {:>6} {:>6} {:>9} {:>5}  {}{}",
            s.job_id,
            s.agent,
            s.engine.as_str(),
            if s.busy {
                format!("{}*", s.state)
            } else {
                s.state.clone()
            },
            opt(s.queue_position.map(|p| p as u64)),
            opt(s.idle_s),
            opt(s.lifetime_left_s),
            opt(s.memory_bytes.map(|b| b / (1024 * 1024))),
            opt(s.tasks),
            s.note.clone().unwrap_or_default(),
            s.fallback_of
                .as_ref()
                .map(|f| format!(" fallback_of={f}"))
                .unwrap_or_default(),
        );
    }
}
