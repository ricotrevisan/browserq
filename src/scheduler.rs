//! The scheduler is the single owner of queue and lease state. All requests
//! become messages to one task; it persists each transition before acting on
//! it and is the only code that admits, expires or releases sessions.
//!
//! One lease covers a whole session (from admission until verified cleanup),
//! including idle time between commands. Leases are counted while a session is
//! `active`, `closing` or `quarantined`; capacity is only returned after the
//! supervisor has verified that every process of the job is gone.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, oneshot};

use crate::config::Config;
use crate::memguard::{self, MemSample, MemorySource};
use crate::passthrough::{self, Class};
use crate::protocol::*;
use crate::store::Store;
use crate::supervisor::{JobHandle, Reclaim, Supervisor};
use crate::sys;

pub type ConnId = u64;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Owner {
    /// From SO_PEERCRED, never from the request.
    pub uid: u32,
    /// Caller-chosen namespace inside one OS user. Not a security boundary.
    pub agent: String,
}

pub type Events = mpsc::UnboundedSender<Response>;

pub enum Msg {
    Start {
        owner: Owner,
        engine: Engine,
        label: Option<String>,
        wait: Option<Duration>,
        detach: bool,
        conn: ConnId,
        events: Events,
    },
    Wait {
        owner: Owner,
        job: String,
        wait: Option<Duration>,
        conn: ConnId,
        events: Events,
    },
    WaiterGone {
        conn: ConnId,
    },
    ExecBegin {
        owner: Owner,
        job: String,
        req: ExecReq,
        timeout: Option<Duration>,
        reply: oneshot::Sender<Result<ExecTicket, ApiError>>,
    },
    ExecEnd {
        job: String,
        cmd_id: i64,
        outcome: CommandOutcome,
        exit_code: Option<i32>,
        duration: Duration,
    },
    Close {
        owner: Owner,
        job: String,
        reply: oneshot::Sender<Result<String, ApiError>>,
    },
    Fallback {
        owner: Owner,
        job: String,
        wait: Option<Duration>,
        detach: bool,
        conn: ConnId,
        events: Events,
    },
    Status {
        owner: Owner,
        all: bool,
        reply: oneshot::Sender<StatusView>,
    },
    CleanupDone {
        job: String,
        result: Result<String, String>,
    },
    Tick,
    Shutdown {
        reply: oneshot::Sender<()>,
    },
}

pub enum ExecReq {
    /// Caller-supplied agent-browser arguments (allow-listed).
    Passthrough(Vec<String>),
    /// Cookie file content; staged 0600 for one `cookies set --curl` call.
    CookieImport {
        content: String,
        url: Option<String>,
        domain: Option<String>,
    },
}

pub struct ExecTicket {
    pub cmd_id: i64,
    pub handle: JobHandle,
    pub args: Vec<String>,
    pub timeout: Duration,
    pub artifacts: Vec<PathBuf>,
    /// Staged secret the caller must discard after the command, whatever its outcome.
    pub secret_file: Option<PathBuf>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum St {
    Queued,
    Active,
    Closing,
    Quarantined,
}

impl St {
    fn as_str(self) -> &'static str {
        match self {
            St::Queued => "queued",
            St::Active => "active",
            St::Closing => "closing",
            St::Quarantined => "quarantined",
        }
    }
    fn holds_lease(self) -> bool {
        !matches!(self, St::Queued)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaiterKind {
    /// The `start`/`fallback` connection; its departure cancels a non-detached entry.
    Owner,
    /// A `wait` connection; leaving or timing out does not cancel the entry.
    Observer,
}

struct Waiter {
    conn: ConnId,
    kind: WaiterKind,
    events: Events,
    deadline: Option<Instant>,
}

struct PendingFallback {
    owner: Owner,
    wait: Option<Duration>,
    detach: bool,
    conn: ConnId,
    events: Events,
}

struct Sess {
    id: String,
    seq: i64,
    owner: Owner,
    label: Option<String>,
    engine: Engine,
    st: St,
    detached: bool,
    fallback_of: Option<String>,
    created: Instant,
    queue_deadline: Instant,
    admitted: Option<Instant>,
    last_activity: Instant,
    handle: Option<JobHandle>,
    cgroup_path: Option<PathBuf>,
    cgroup_ino: Option<u64>,
    job_dir: Option<PathBuf>,
    busy: Option<(i64, String)>,
    mutated: bool,
    commands: u64,
    waiters: Vec<Waiter>,
    close_replies: Vec<oneshot::Sender<Result<String, ApiError>>>,
    close_reason: Option<String>,
    pending_fallback: Option<PendingFallback>,
    cleanup_running: bool,
    next_retry: Option<Instant>,
    last_pos: Option<(usize, Option<String>)>,
    note: Option<String>,
}

pub struct Scheduler {
    cfg: Arc<Config>,
    store: Store,
    sup: Arc<dyn Supervisor>,
    mem: Arc<dyn MemorySource>,
    instance: String,
    boot_id: String,
    sessions: HashMap<String, Sess>,
    tx: mpsc::UnboundedSender<Msg>,
    shutting_down: bool,
    shutdown_reply: Option<oneshot::Sender<()>>,
    block_reason: Option<String>,
}

pub struct RecoveryReport {
    pub sessions_closed: usize,
    pub sessions_quarantined: usize,
    pub commands_marked_unknown: usize,
    pub orphans: Vec<(PathBuf, Reclaim)>,
}

impl Scheduler {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        cfg: Arc<Config>,
        store: Store,
        sup: Arc<dyn Supervisor>,
        mem: Arc<dyn MemorySource>,
        instance: String,
        boot_id: String,
        tx: mpsc::UnboundedSender<Msg>,
    ) -> Scheduler {
        Scheduler {
            cfg,
            store,
            sup,
            mem,
            instance,
            boot_id,
            sessions: HashMap::new(),
            tx,
            shutting_down: false,
            shutdown_reply: None,
            block_reason: None,
        }
    }

    /// Restart reconciliation. Runs before the socket accepts requests, so no
    /// replacement is admitted until every previously leased job is either
    /// verified gone or retained as quarantined capacity. Interrupted commands
    /// are marked `outcome_unknown`; nothing is replayed.
    pub async fn recover(&mut self) -> anyhow::Result<RecoveryReport> {
        let commands_marked_unknown = self.store.mark_running_commands_unknown()?;
        let rows = self.store.nonterminal_sessions()?;
        let mut report = RecoveryReport {
            sessions_closed: 0,
            sessions_quarantined: 0,
            commands_marked_unknown,
            orphans: vec![],
        };
        let mut retained = HashSet::new();
        for row in rows {
            if row.state == "queued" {
                self.store
                    .transition(&row.id, "queued", "closed", Some("daemon_restart"))?;
                report.sessions_closed += 1;
                continue;
            }
            let reclaim = match (&row.boot_id, &row.cgroup_path) {
                (Some(b), _) if *b != self.boot_id => Reclaim::Gone,
                (_, None) => Reclaim::Gone,
                (_, Some(cg)) => {
                    self.sup
                        .reclaim(
                            &PathBuf::from(cg),
                            row.cgroup_ino,
                            row.job_dir.as_deref().map(std::path::Path::new),
                        )
                        .await
                }
            };
            tracing::info!(job = %row.id, from = %row.state, result = ?reclaim, "reconciled");
            match reclaim {
                Reclaim::Failed(e) => {
                    if row.state != "quarantined" {
                        self.store.transition(
                            &row.id,
                            &row.state,
                            "quarantined",
                            Some(&format!("restart_cleanup_unverified: {e}")),
                        )?;
                    }
                    if let Some(cg) = &row.cgroup_path {
                        retained.insert(PathBuf::from(cg));
                    }
                    let now = Instant::now();
                    self.sessions.insert(
                        row.id.clone(),
                        Sess {
                            id: row.id.clone(),
                            seq: row.seq,
                            owner: Owner {
                                uid: row.uid,
                                agent: row.agent.clone(),
                            },
                            label: row.label.clone(),
                            engine: row.engine,
                            st: St::Quarantined,
                            detached: row.detached,
                            fallback_of: row.fallback_of.clone(),
                            created: now,
                            queue_deadline: now,
                            admitted: Some(now),
                            last_activity: now,
                            handle: None,
                            cgroup_path: row.cgroup_path.as_ref().map(PathBuf::from),
                            cgroup_ino: row.cgroup_ino,
                            job_dir: row.job_dir.as_ref().map(PathBuf::from),
                            busy: None,
                            mutated: row.mutated,
                            commands: row.commands,
                            waiters: vec![],
                            close_replies: vec![],
                            close_reason: Some("daemon_restart".into()),
                            pending_fallback: None,
                            cleanup_running: false,
                            next_retry: Some(now + self.cfg.quarantine_retry_interval),
                            last_pos: None,
                            note: Some(format!("retained after restart: {e}")),
                        },
                    );
                    report.sessions_quarantined += 1;
                }
                r => {
                    let reason = match r {
                        Reclaim::Reclaimed => "daemon_restart_reclaimed",
                        Reclaim::Foreign => "daemon_restart_container_replaced",
                        _ if row.boot_id.as_deref() != Some(&self.boot_id) => "host_rebooted",
                        _ => "daemon_restart_already_gone",
                    };
                    self.store
                        .transition(&row.id, &row.state, "closed", Some(reason))?;
                    report.sessions_closed += 1;
                }
            }
        }
        let roots = self.store.previous_roots(&self.boot_id, &self.instance)?;
        report.orphans = self.sup.reclaim_orphans(&roots, &retained).await;
        Ok(report)
    }

    pub async fn run(mut self, mut rx: mpsc::UnboundedReceiver<Msg>) {
        let mut tick = tokio::time::interval(Duration::from_millis(100));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            let msg = tokio::select! {
                m = rx.recv() => match m { Some(m) => m, None => break },
                _ = tick.tick() => Msg::Tick,
            };
            self.handle(msg);
            if self.shutting_down && self.shutdown_complete() {
                if let Some(r) = self.shutdown_reply.take() {
                    let _ = self.store.mark_instance_stopped(&self.instance);
                    let _ = r.send(());
                }
                break;
            }
        }
    }

    fn handle(&mut self, msg: Msg) {
        match msg {
            Msg::Start {
                owner,
                engine,
                label,
                wait,
                detach,
                conn,
                events,
            } => {
                if let Err(e) = self.start(owner, engine, label, wait, detach, conn, &events, None)
                {
                    let _ = events.send(Response::Error(e));
                }
            }
            Msg::Wait {
                owner,
                job,
                wait,
                conn,
                events,
            } => self.wait(owner, job, wait, conn, events),
            Msg::WaiterGone { conn } => self.waiter_gone(conn),
            Msg::ExecBegin {
                owner,
                job,
                req,
                timeout,
                reply,
            } => {
                let _ = reply.send(self.exec_begin(&owner, &job, req, timeout));
            }
            Msg::ExecEnd {
                job,
                cmd_id,
                outcome,
                exit_code,
                duration,
            } => self.exec_end(&job, cmd_id, outcome, exit_code, duration),
            Msg::Close { owner, job, reply } => self.close(owner, job, reply),
            Msg::Fallback {
                owner,
                job,
                wait,
                detach,
                conn,
                events,
            } => self.fallback(owner, job, wait, detach, conn, events),
            Msg::Status { owner, all, reply } => {
                let _ = reply.send(self.status(&owner, all));
            }
            Msg::CleanupDone { job, result } => self.cleanup_done(&job, result),
            Msg::Tick => self.tick(),
            Msg::Shutdown { reply } => self.shutdown(reply),
        }
    }

    // ---------------------------------------------------------------- queue

    #[allow(clippy::too_many_arguments)]
    fn start(
        &mut self,
        owner: Owner,
        engine: Engine,
        label: Option<String>,
        wait: Option<Duration>,
        detach: bool,
        conn: ConnId,
        events: &Events,
        fallback_of: Option<String>,
    ) -> Result<(), ApiError> {
        if self.shutting_down {
            return Err(ApiError::new(
                ErrorCode::ShuttingDown,
                "daemon is shutting down",
            ));
        }
        if !self.sup.engines().contains(&engine) {
            return Err(ApiError::new(
                ErrorCode::EngineUnavailable,
                format!(
                    "engine {} is not configured on this daemon",
                    engine.as_str()
                ),
            ));
        }
        let queued = self.queued_ids().len();
        if queued >= self.cfg.max_queue {
            tracing::info!(agent = %owner.agent, queued, "start rejected: queue full");
            return Err(ApiError::new(
                ErrorCode::QueueFull,
                format!("queue is full ({queued}/{})", self.cfg.max_queue),
            ));
        }
        let wait = wait
            .unwrap_or(self.cfg.default_queue_wait)
            .min(self.cfg.max_queue_wait);
        let id = sys::new_job_id();
        let internal = |e: anyhow::Error| ApiError::new(ErrorCode::Internal, e.to_string());
        let seq = self.store.next_seq().map_err(internal)?;
        let deadline_ms = crate::store::now_ms() + wait.as_millis() as i64;
        self.store
            .insert_queued(
                &id,
                seq,
                owner.uid,
                &owner.agent,
                label.as_deref(),
                engine,
                detach,
                fallback_of.as_deref(),
                deadline_ms,
            )
            .map_err(internal)?;
        tracing::info!(job = %id, agent = %owner.agent, engine = engine.as_str(), seq, "queued");
        let now = Instant::now();
        self.sessions.insert(
            id.clone(),
            Sess {
                id: id.clone(),
                seq,
                owner,
                label,
                engine,
                st: St::Queued,
                detached: detach,
                fallback_of,
                created: now,
                queue_deadline: now + wait,
                admitted: None,
                last_activity: now,
                handle: None,
                cgroup_path: None,
                cgroup_ino: None,
                job_dir: None,
                busy: None,
                mutated: false,
                commands: 0,
                waiters: vec![Waiter {
                    conn,
                    kind: WaiterKind::Owner,
                    events: events.clone(),
                    deadline: None,
                }],
                close_replies: vec![],
                close_reason: None,
                pending_fallback: None,
                cleanup_running: false,
                next_retry: None,
                last_pos: None,
                note: None,
            },
        );
        self.try_admit();
        self.notify_positions();
        Ok(())
    }

    fn queued_ids(&self) -> Vec<String> {
        let mut q: Vec<(&i64, &String)> = self
            .sessions
            .values()
            .filter(|s| s.st == St::Queued)
            .map(|s| (&s.seq, &s.id))
            .collect();
        q.sort();
        q.into_iter().map(|(_, id)| id.clone()).collect()
    }

    fn leased(&self) -> usize {
        self.sessions
            .values()
            .filter(|s| s.st.holds_lease())
            .count()
    }

    /// Strict FIFO by enqueue sequence across all owners and engines. The head
    /// of the queue blocks everyone behind it (no overtaking), including while
    /// the memory guard holds admissions.
    fn try_admit(&mut self) {
        while !self.shutting_down && self.leased() < self.cfg.max_sessions {
            let Some(head) = self.queued_ids().into_iter().next() else {
                self.block_reason = None;
                break;
            };
            let sample = self.mem.sample();
            if let Some(reason) = memguard::blocked_reason(&self.cfg.memory_guard, &sample) {
                if self.block_reason.as_ref() != Some(&reason) {
                    tracing::warn!(%reason, "admission paused by memory guard");
                }
                self.block_reason = Some(reason);
                break;
            }
            self.block_reason = None;
            self.admit(&head);
        }
    }

    fn admit(&mut self, id: &str) {
        let (cg, job_dir) = self.sup.plan(id);
        let engine = self.sessions[id].engine;
        if let Err(e) = self.store.admit(
            id,
            &self.instance,
            &self.boot_id,
            &cg.to_string_lossy(),
            &job_dir.to_string_lossy(),
        ) {
            // Leave it queued; a persistent DB failure will surface in logs and
            // the entry will time out rather than run unrecorded.
            tracing::error!(job = %id, error = %e, "persisting admission failed");
            return;
        }
        let s = self.sessions.get_mut(id).unwrap();
        s.st = St::Active;
        s.cgroup_path = Some(cg.clone());
        s.job_dir = Some(job_dir.clone());
        let now = Instant::now();
        s.admitted = Some(now);
        s.last_activity = now;
        match self.sup.prepare(id, engine) {
            Ok(h) => {
                let _ = self.store.set_cgroup_ino(id, h.cgroup_ino);
                let s = self.sessions.get_mut(id).unwrap();
                s.cgroup_ino = Some(h.cgroup_ino);
                s.handle = Some(h);
                tracing::info!(job = %id, engine = engine.as_str(), "admitted");
                for w in s.waiters.drain(..) {
                    let _ = w.events.send(Response::Admitted {
                        job_id: id.to_string(),
                        engine,
                    });
                }
            }
            Err(e) => {
                tracing::error!(job = %id, error = %e, "preparing job container failed");
                let s = self.sessions.get_mut(id).unwrap();
                for w in s.waiters.drain(..) {
                    let _ = w.events.send(Response::Error(ApiError::new(
                        ErrorCode::Internal,
                        format!("could not prepare session: {e}"),
                    )));
                }
                // Whatever prepare managed to create is reclaimed like any job.
                self.begin_cleanup(id, &format!("prepare_failed: {e}"), false);
            }
        }
    }

    fn notify_positions(&mut self) {
        let order = self.queued_ids();
        let len = order.len();
        let block = self.block_reason.clone();
        for (i, id) in order.iter().enumerate() {
            let s = self.sessions.get_mut(id).unwrap();
            let pos = (i + 1, block.clone());
            if s.last_pos.as_ref() == Some(&pos) {
                continue;
            }
            s.last_pos = Some(pos);
            s.waiters.retain(|w| {
                w.events
                    .send(Response::Queued {
                        job_id: id.clone(),
                        position: i + 1,
                        queue_len: len,
                        blocked_reason: block.clone(),
                    })
                    .is_ok()
            });
        }
    }

    fn wait(
        &mut self,
        owner: Owner,
        job: String,
        wait: Option<Duration>,
        conn: ConnId,
        events: Events,
    ) {
        let wait = wait
            .unwrap_or(self.cfg.default_queue_wait)
            .min(self.cfg.max_queue_wait);
        let s = match self.owned(&owner, &job) {
            Ok(s) => s,
            Err(e) => {
                let _ = events.send(Response::Error(e));
                return;
            }
        };
        match s.st {
            St::Queued => {
                s.last_pos = None;
                s.waiters.push(Waiter {
                    conn,
                    kind: WaiterKind::Observer,
                    events,
                    deadline: Some(Instant::now() + wait),
                });
                self.notify_positions();
            }
            St::Active => {
                let _ = events.send(Response::Admitted {
                    job_id: job,
                    engine: s.engine,
                });
            }
            St::Closing | St::Quarantined => {
                let _ = events.send(Response::Error(ApiError::new(
                    ErrorCode::NotActive,
                    format!("session is {}", s.st.as_str()),
                )));
            }
        }
    }

    fn waiter_gone(&mut self, conn: ConnId) {
        let mut cancel = vec![];
        for s in self.sessions.values_mut() {
            let before = s.waiters.len();
            let owner_left = s
                .waiters
                .iter()
                .any(|w| w.conn == conn && w.kind == WaiterKind::Owner);
            s.waiters.retain(|w| w.conn != conn);
            if s.waiters.len() != before && owner_left && s.st == St::Queued && !s.detached {
                cancel.push(s.id.clone());
            }
            if s.pending_fallback.as_ref().is_some_and(|f| f.conn == conn) {
                // Old session still closes; the replacement is simply not queued.
                s.pending_fallback = None;
            }
        }
        for id in cancel {
            self.finish_queued(&id, "abandoned_by_waiter", None);
        }
    }

    fn finish_queued(&mut self, id: &str, reason: &str, err: Option<ApiError>) {
        if let Err(e) = self.store.transition(id, "queued", "closed", Some(reason)) {
            tracing::error!(job = %id, error = %e, "persisting queue exit failed");
        }
        tracing::info!(job = %id, %reason, "left queue");
        if let Some(s) = self.sessions.remove(id) {
            let err = err.unwrap_or_else(|| ApiError::new(ErrorCode::Closed, reason));
            for w in s.waiters {
                let _ = w.events.send(Response::Error(err.clone()));
            }
            for r in s.close_replies {
                let _ = r.send(Ok(reason.to_string()));
            }
        }
        self.try_admit();
        self.notify_positions();
    }

    // ------------------------------------------------------------- commands

    fn owned(&mut self, owner: &Owner, job: &str) -> Result<&mut Sess, ApiError> {
        if !self.sessions.get(job).is_some_and(|s| s.owner == *owner) {
            return Err(self.closed_or_not_found(owner, job));
        }
        Ok(self.sessions.get_mut(job).unwrap())
    }

    fn closed_or_not_found(&self, owner: &Owner, job: &str) -> ApiError {
        match self.store.session(job) {
            Ok(Some(r)) if r.uid == owner.uid && r.agent == owner.agent && r.state == "closed" => {
                ApiError::new(
                    ErrorCode::Closed,
                    format!(
                        "session closed: {}",
                        r.close_reason.unwrap_or_else(|| "unknown".into())
                    ),
                )
            }
            _ => ApiError::not_found(),
        }
    }

    fn exec_begin(
        &mut self,
        owner: &Owner,
        job: &str,
        req: ExecReq,
        timeout: Option<Duration>,
    ) -> Result<ExecTicket, ApiError> {
        let max_t = self.cfg.max_command_timeout;
        let def_t = self.cfg.default_command_timeout;
        let s = self.owned(owner, job)?;
        match s.st {
            St::Active => {}
            St::Queued => {
                return Err(ApiError::new(
                    ErrorCode::NotActive,
                    "session is still queued; run `browserq wait` first",
                ));
            }
            other => {
                return Err(ApiError::new(
                    ErrorCode::NotActive,
                    format!("session is {}", other.as_str()),
                ));
            }
        }
        if let Some((_, verb)) = &s.busy {
            return Err(ApiError::new(
                ErrorCode::Busy,
                format!("a '{verb}' command is still running in this session"),
            ));
        }
        let handle = s.handle.clone().expect("active session has a handle");
        let rejected = |e: String| ApiError::new(ErrorCode::Rejected, e);
        let (v, secret_file) = match req {
            ExecReq::Passthrough(args) => (
                passthrough::validate(&args, &handle.artifacts_dir).map_err(rejected)?,
                None,
            ),
            ExecReq::CookieImport {
                content,
                url,
                domain,
            } => {
                passthrough::check_cookie_content(&content).map_err(rejected)?;
                // Validate scope before anything touches disk.
                passthrough::cookie_import_args(
                    std::path::Path::new("/dev/null"),
                    url.as_deref(),
                    domain.as_deref(),
                )
                .map_err(rejected)?;
                let staged = self
                    .sup
                    .stage_secret(&handle, content.as_bytes())
                    .map_err(|e| ApiError::new(ErrorCode::Internal, e))?;
                let args =
                    passthrough::cookie_import_args(&staged, url.as_deref(), domain.as_deref())
                        .map_err(rejected)?;
                // Imported auth state cannot be carried into a fallback session.
                let v = passthrough::Validated {
                    args,
                    verb: "cookies import".into(),
                    class: Class::Mutating,
                    artifacts: vec![],
                };
                (v, Some(staged))
            }
        };
        let timeout = timeout.unwrap_or(def_t).min(max_t);
        let cmd_id = match self.store.begin_command(
            job,
            &v.verb,
            v.class.as_str(),
            &self.instance,
            v.class == Class::Mutating,
        ) {
            Ok(id) => id,
            Err(e) => {
                if let Some(p) = &secret_file {
                    self.sup.discard_secret(p);
                }
                return Err(ApiError::new(ErrorCode::Internal, e.to_string()));
            }
        };
        let s = self.sessions.get_mut(job).unwrap();
        s.busy = Some((cmd_id, v.verb.clone()));
        s.commands += 1;
        s.mutated |= v.class == Class::Mutating;
        s.last_activity = Instant::now();
        tracing::info!(job = %job, cmd = cmd_id, verb = %v.verb, class = v.class.as_str(), "command start");
        Ok(ExecTicket {
            cmd_id,
            handle,
            args: v.args,
            timeout,
            artifacts: v.artifacts,
            secret_file,
        })
    }

    fn exec_end(
        &mut self,
        job: &str,
        cmd_id: i64,
        outcome: CommandOutcome,
        exit_code: Option<i32>,
        duration: Duration,
    ) {
        if let Err(e) = self.store.finish_command(cmd_id, job, outcome, exit_code) {
            tracing::error!(job = %job, error = %e, "persisting command result failed");
        }
        tracing::info!(job = %job, cmd = cmd_id, outcome = outcome.as_str(), ?exit_code, ms = duration.as_millis() as u64, "command end");
        if let Some(s) = self.sessions.get_mut(job)
            && s.busy.as_ref().is_some_and(|(id, _)| *id == cmd_id)
        {
            s.busy = None;
            s.last_activity = Instant::now();
        }
    }

    // -------------------------------------------------------------- closing

    fn close(
        &mut self,
        owner: Owner,
        job: String,
        reply: oneshot::Sender<Result<String, ApiError>>,
    ) {
        let s = match self.owned(&owner, &job) {
            Ok(s) => s,
            Err(e) => {
                let _ = reply.send(Err(e));
                return;
            }
        };
        match s.st {
            St::Queued => {
                s.close_replies.push(reply);
                self.finish_queued(&job, "cancelled", None);
            }
            St::Active => {
                s.close_replies.push(reply);
                self.begin_cleanup(&job, "closed_by_owner", true);
            }
            St::Closing => s.close_replies.push(reply),
            St::Quarantined => {
                s.close_replies.push(reply);
                s.next_retry = Some(Instant::now());
            }
        }
    }

    /// Active -> closing, then verify in the background. A command still
    /// running is killed with the rest of the job (graceful close is skipped
    /// because agent-browser would queue it behind that command).
    fn begin_cleanup(&mut self, id: &str, reason: &str, graceful: bool) {
        let Some(s) = self.sessions.get_mut(id) else {
            return;
        };
        if s.st != St::Active {
            return;
        }
        if let Err(e) = self.store.transition(id, "active", "closing", Some(reason)) {
            tracing::error!(job = %id, error = %e, "persisting closing failed");
        }
        tracing::info!(job = %id, %reason, "closing");
        s.st = St::Closing;
        s.close_reason = Some(reason.to_string());
        s.cleanup_running = true;
        let graceful = graceful && s.busy.is_none();
        let sup = self.sup.clone();
        let tx = self.tx.clone();
        let job = id.to_string();
        let handle = s.handle.clone();
        let (cg, ino, dir) = (s.cgroup_path.clone(), s.cgroup_ino, s.job_dir.clone());
        tokio::spawn(async move {
            let result = match (handle, cg) {
                (Some(h), _) => sup.cleanup(&h, graceful).await.map(|_| String::new()),
                (None, Some(cg)) => reclaim_to_result(sup.reclaim(&cg, ino, dir.as_deref()).await),
                (None, None) => Ok(String::new()),
            };
            let _ = tx.send(Msg::CleanupDone { job, result });
        });
    }

    fn cleanup_done(&mut self, id: &str, result: Result<String, String>) {
        let Some(s) = self.sessions.get_mut(id) else {
            return;
        };
        s.cleanup_running = false;
        let from = s.st.as_str();
        match result {
            Ok(_) => {
                let reason = s.close_reason.clone().unwrap_or_else(|| "closed".into());
                if let Err(e) = self.store.transition(id, from, "closed", Some(&reason)) {
                    tracing::error!(job = %id, error = %e, "persisting release failed");
                }
                tracing::info!(job = %id, %reason, "released (verified)");
                let s = self.sessions.remove(id).unwrap();
                for r in s.close_replies {
                    let _ = r.send(Ok(reason.clone()));
                }
                if let Some(f) = s.pending_fallback {
                    if !f.detach && f.events.is_closed() {
                        tracing::info!(job = %id, "fallback waiter left; not queueing replacement");
                    } else if let Err(e) = self.start(
                        f.owner,
                        Engine::Chrome,
                        s.label,
                        f.wait,
                        f.detach,
                        f.conn,
                        &f.events,
                        Some(id.to_string()),
                    ) {
                        let _ = f.events.send(Response::Error(e));
                    }
                }
                self.try_admit();
                self.notify_positions();
            }
            Err(e) => {
                if from != "quarantined" {
                    let r = format!("cleanup_unverified: {e}");
                    if let Err(e) = self.store.transition(id, from, "quarantined", Some(&r)) {
                        tracing::error!(job = %id, error = %e, "persisting quarantine failed");
                    }
                }
                tracing::warn!(job = %id, error = %e, "cleanup unverified; capacity retained (quarantined)");
                let s = self.sessions.get_mut(id).unwrap();
                s.st = St::Quarantined;
                s.handle = None;
                s.note = Some(e.clone());
                s.next_retry = Some(Instant::now() + self.cfg.quarantine_retry_interval);
                let err = ApiError::new(
                    ErrorCode::CleanupUnverified,
                    format!("cleanup not verified; lease retained as quarantined: {e}"),
                );
                for r in s.close_replies.drain(..) {
                    let _ = r.send(Err(err.clone()));
                }
                if let Some(f) = s.pending_fallback.take() {
                    let _ = f.events.send(Response::Error(err));
                }
            }
        }
        if self.shutting_down {
            self.notify_shutdown_progress();
        }
    }

    // ------------------------------------------------------------- fallback

    /// Explicit Lightpanda -> Chrome fallback. Allowed only for sessions that
    /// ran nothing but read-only commands. The Lightpanda session is fully
    /// closed and verified first; the Chrome session then queues for capacity
    /// like any other request. Nothing is replayed into the new session.
    fn fallback(
        &mut self,
        owner: Owner,
        job: String,
        wait: Option<Duration>,
        detach: bool,
        conn: ConnId,
        events: Events,
    ) {
        let chrome_ok = self.sup.engines().contains(&Engine::Chrome);
        let check = (|| {
            let s = self.owned(&owner, &job)?;
            let deny = |m: &str| Err(ApiError::new(ErrorCode::FallbackNotAllowed, m));
            if s.engine != Engine::Lightpanda {
                return deny("fallback only applies to lightpanda sessions");
            }
            if s.st != St::Active {
                return deny("session is not active");
            }
            if s.busy.is_some() {
                return deny("a command is still running");
            }
            if s.mutated {
                return deny(
                    "session ran mutating commands; their effects cannot be safely repeated in Chrome",
                );
            }
            if !chrome_ok {
                return Err(ApiError::new(
                    ErrorCode::EngineUnavailable,
                    "chrome unavailable",
                ));
            }
            Ok(())
        })();
        if let Err(e) = check {
            let _ = events.send(Response::Error(e));
            return;
        }
        let s = self.sessions.get_mut(&job).unwrap();
        s.pending_fallback = Some(PendingFallback {
            owner,
            wait,
            detach,
            conn,
            events,
        });
        self.begin_cleanup(&job, "fallback_to_chrome", true);
    }

    // ----------------------------------------------------------------- time

    fn tick(&mut self) {
        let now = Instant::now();
        let mut expired_queue = vec![];
        let mut to_close = vec![];
        let mut retry = vec![];
        for s in self.sessions.values_mut() {
            s.waiters.retain(|w| {
                if w.deadline.is_some_and(|d| now >= d) {
                    let _ = w.events.send(Response::Error(ApiError::new(
                        ErrorCode::QueueTimeout,
                        "wait elapsed; the entry stays queued until its own deadline",
                    )));
                    false
                } else {
                    true
                }
            });
            match s.st {
                St::Queued if now >= s.queue_deadline => expired_queue.push(s.id.clone()),
                St::Active => {
                    let admitted = s.admitted.unwrap_or(s.created);
                    if now.duration_since(admitted) >= self.cfg.max_session_lifetime {
                        to_close.push((s.id.clone(), "lifetime_expired"));
                    } else if s.busy.is_none()
                        && now.duration_since(s.last_activity) >= self.cfg.idle_timeout
                    {
                        to_close.push((s.id.clone(), "idle_expired"));
                    }
                }
                St::Quarantined if !s.cleanup_running && s.next_retry.is_some_and(|t| now >= t) => {
                    retry.push(s.id.clone())
                }
                _ => {}
            }
        }
        for id in expired_queue {
            self.finish_queued(
                &id,
                "queue_timeout",
                Some(ApiError::new(
                    ErrorCode::QueueTimeout,
                    "no capacity within the queue wait; entry removed",
                )),
            );
        }
        for (id, reason) in to_close {
            self.begin_cleanup(&id, reason, true);
        }
        for id in retry {
            self.retry_quarantined(&id);
        }
        self.try_admit();
        self.notify_positions();
    }

    fn retry_quarantined(&mut self, id: &str) {
        let s = self.sessions.get_mut(id).unwrap();
        s.cleanup_running = true;
        s.next_retry = None;
        let (cg, ino, dir) = (s.cgroup_path.clone(), s.cgroup_ino, s.job_dir.clone());
        let sup = self.sup.clone();
        let tx = self.tx.clone();
        let job = id.to_string();
        tracing::info!(job = %id, "retrying quarantined cleanup");
        tokio::spawn(async move {
            let result = match cg {
                Some(cg) => reclaim_to_result(sup.reclaim(&cg, ino, dir.as_deref()).await),
                None => Ok(String::new()),
            };
            let _ = tx.send(Msg::CleanupDone { job, result });
        });
    }

    // ------------------------------------------------------------- shutdown

    fn shutdown(&mut self, reply: oneshot::Sender<()>) {
        tracing::info!("shutdown: cancelling queue and closing active sessions");
        self.shutting_down = true;
        self.shutdown_reply = Some(reply);
        for id in self.queued_ids() {
            self.finish_queued(&id, "daemon_shutdown", None);
        }
        let active: Vec<String> = self
            .sessions
            .values()
            .filter(|s| s.st == St::Active)
            .map(|s| s.id.clone())
            .collect();
        for id in active {
            self.begin_cleanup(&id, "daemon_shutdown", true);
        }
    }

    fn shutdown_complete(&self) -> bool {
        !self
            .sessions
            .values()
            .any(|s| matches!(s.st, St::Active | St::Closing | St::Queued))
    }

    fn notify_shutdown_progress(&self) {
        let left = self
            .sessions
            .values()
            .filter(|s| s.st == St::Closing)
            .count();
        tracing::info!(closing = left, "shutdown progress");
    }

    // --------------------------------------------------------------- status

    fn status(&self, owner: &Owner, all: bool) -> StatusView {
        let sample: MemSample = self.mem.sample();
        let blocked = memguard::blocked_reason(&self.cfg.memory_guard, &sample);
        let order = self.queued_ids();
        let now = Instant::now();
        let mut sessions: Vec<&Sess> = self
            .sessions
            .values()
            .filter(|s| {
                if all {
                    s.owner.uid == owner.uid
                } else {
                    s.owner == *owner
                }
            })
            .collect();
        sessions.sort_by_key(|s| s.seq);
        let sessions = sessions
            .into_iter()
            .map(|s| {
                let (mem, tasks) = s
                    .handle
                    .as_ref()
                    .map(|h| self.sup.usage(h))
                    .unwrap_or((None, None));
                let admitted = s.admitted;
                SessionView {
                    job_id: s.id.clone(),
                    agent: s.owner.agent.clone(),
                    label: s.label.clone(),
                    engine: s.engine,
                    state: s.st.as_str().into(),
                    queue_position: order.iter().position(|i| *i == s.id).map(|p| p + 1),
                    age_s: now.duration_since(s.created).as_secs(),
                    idle_s: (s.st == St::Active && s.busy.is_none())
                        .then(|| now.duration_since(s.last_activity).as_secs()),
                    lifetime_left_s: admitted.filter(|_| s.st == St::Active).map(|a| {
                        self.cfg
                            .max_session_lifetime
                            .saturating_sub(now.duration_since(a))
                            .as_secs()
                    }),
                    busy: s.busy.is_some(),
                    mutated: s.mutated,
                    commands: s.commands,
                    memory_bytes: mem,
                    tasks,
                    fallback_of: s.fallback_of.clone(),
                    note: s.note.clone(),
                }
            })
            .collect();
        StatusView {
            daemon_pid: std::process::id(),
            instance_id: self.instance.clone(),
            cgroup_root: self.sup.root(),
            caller_uid: owner.uid,
            caller_agent: owner.agent.clone(),
            max_sessions: self.cfg.max_sessions,
            leased: self.leased(),
            queued: order.len(),
            max_queue: self.cfg.max_queue,
            engines: self.sup.engines(),
            memory_guard: MemoryGuardView {
                configured: self.cfg.memory_guard.is_configured(),
                min_mem_available_mib: self.cfg.memory_guard.min_mem_available_mib,
                max_psi_some_avg10: self.cfg.memory_guard.max_psi_some_avg10,
                mem_available_mib: sample.mem_available_bytes.map(|b| b / (1024 * 1024)),
                psi_some_avg10: sample.psi_some_avg10,
                admitting: blocked.is_none(),
                blocked_reason: blocked,
            },
            sessions,
        }
    }
}

fn reclaim_to_result(r: Reclaim) -> Result<String, String> {
    match r {
        Reclaim::Gone => Ok("already_gone".into()),
        Reclaim::Reclaimed => Ok("reclaimed".into()),
        Reclaim::Foreign => Ok("container_replaced".into()),
        Reclaim::Failed(e) => Err(e),
    }
}
