//! Durable queue/lease state in SQLite. Every state transition is one
//! transaction that updates the session row and appends an audit row.
//!
//! Persisted per command: verb (and sub-verb), read-only/mutating class,
//! timestamps, exit code and outcome. Never arguments, URLs, page output,
//! cookies or credentials.

use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use anyhow::{Context, Result};
use rusqlite::{Connection, OptionalExtension, params};

use crate::protocol::{CommandOutcome, Engine};

pub const SCHEMA_VERSION: i64 = 1;

/// (from_state, to_state, reason)
pub type Transition = (Option<String>, String, Option<String>);

pub struct Store {
    conn: Connection,
}

#[derive(Debug, Clone)]
pub struct SessionRow {
    pub id: String,
    pub seq: i64,
    pub uid: u32,
    pub agent: String,
    pub label: Option<String>,
    pub engine: Engine,
    pub state: String,
    pub close_reason: Option<String>,
    pub detached: bool,
    pub fallback_of: Option<String>,
    pub created_at: i64,
    pub queue_deadline: Option<i64>,
    pub admitted_at: Option<i64>,
    pub last_activity_at: Option<i64>,
    pub instance_id: Option<String>,
    pub boot_id: Option<String>,
    pub cgroup_path: Option<String>,
    pub cgroup_ino: Option<u64>,
    pub job_dir: Option<String>,
    pub mutated: bool,
    pub launched: bool,
    pub commands: u64,
}

pub fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

impl Store {
    pub fn open(path: &Path) -> Result<Store> {
        let conn = Connection::open(path).with_context(|| format!("opening {}", path.display()))?;
        // The process umask is 077 in the daemon; enforce explicitly anyway.
        for suffix in ["", "-wal", "-shm"] {
            let p = format!("{}{}", path.display(), suffix);
            if Path::new(&p).exists() {
                std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o600))?;
            }
        }
        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "FULL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        conn.execute_batch(
            r#"
            CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS instances(
                id TEXT PRIMARY KEY, pid INTEGER NOT NULL, boot_id TEXT NOT NULL,
                cgroup_root TEXT NOT NULL, started_at INTEGER NOT NULL, stopped_at INTEGER);
            CREATE TABLE IF NOT EXISTS sessions(
                id TEXT PRIMARY KEY, seq INTEGER NOT NULL UNIQUE, uid INTEGER NOT NULL,
                agent TEXT NOT NULL, label TEXT, engine TEXT NOT NULL, state TEXT NOT NULL,
                close_reason TEXT, detached INTEGER NOT NULL, fallback_of TEXT,
                created_at INTEGER NOT NULL, queue_deadline INTEGER, admitted_at INTEGER,
                last_activity_at INTEGER, closed_at INTEGER, instance_id TEXT, boot_id TEXT,
                cgroup_path TEXT, cgroup_ino INTEGER, job_dir TEXT,
                mutated INTEGER NOT NULL DEFAULT 0, launched INTEGER NOT NULL DEFAULT 0,
                commands INTEGER NOT NULL DEFAULT 0);
            CREATE INDEX IF NOT EXISTS sessions_state ON sessions(state);
            CREATE TABLE IF NOT EXISTS commands(
                id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT NOT NULL REFERENCES sessions(id),
                verb TEXT NOT NULL, class TEXT NOT NULL, state TEXT NOT NULL,
                started_at INTEGER NOT NULL, ended_at INTEGER, exit_code INTEGER,
                instance_id TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS transitions(
                id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT NOT NULL REFERENCES sessions(id),
                at INTEGER NOT NULL, from_state TEXT, to_state TEXT NOT NULL, reason TEXT);
            "#,
        )?;
        let v: Option<String> = conn
            .query_row(
                "SELECT value FROM meta WHERE key='schema_version'",
                [],
                |r| r.get(0),
            )
            .optional()?;
        match v {
            None => {
                conn.execute(
                    "INSERT INTO meta(key,value) VALUES('schema_version',?1)",
                    [SCHEMA_VERSION.to_string()],
                )?;
            }
            Some(v) if v == SCHEMA_VERSION.to_string() => {}
            Some(v) => anyhow::bail!("unsupported schema version {v}"),
        }
        Ok(Store { conn })
    }

    pub fn record_instance(&self, id: &str, pid: u32, boot_id: &str, root: &str) -> Result<()> {
        self.conn.execute(
            "INSERT INTO instances(id,pid,boot_id,cgroup_root,started_at) VALUES(?1,?2,?3,?4,?5)",
            params![id, pid, boot_id, root, now_ms()],
        )?;
        Ok(())
    }

    pub fn mark_instance_stopped(&self, id: &str) -> Result<()> {
        self.conn.execute(
            "UPDATE instances SET stopped_at=?2 WHERE id=?1",
            params![id, now_ms()],
        )?;
        Ok(())
    }

    /// Cgroup roots of earlier daemon instances on this boot.
    pub fn previous_roots(&self, boot_id: &str, current: &str) -> Result<Vec<String>> {
        let mut st = self
            .conn
            .prepare("SELECT cgroup_root FROM instances WHERE boot_id=?1 AND id<>?2")?;
        let rows = st.query_map(params![boot_id, current], |r| r.get(0))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    pub fn next_seq(&self) -> Result<i64> {
        Ok(self
            .conn
            .query_row("SELECT COALESCE(MAX(seq),0)+1 FROM sessions", [], |r| {
                r.get(0)
            })?)
    }

    #[allow(clippy::too_many_arguments)]
    pub fn insert_queued(
        &mut self,
        id: &str,
        seq: i64,
        uid: u32,
        agent: &str,
        label: Option<&str>,
        engine: Engine,
        detached: bool,
        fallback_of: Option<&str>,
        queue_deadline: i64,
    ) -> Result<()> {
        let tx = self.conn.transaction()?;
        let now = now_ms();
        tx.execute(
            "INSERT INTO sessions(id,seq,uid,agent,label,engine,state,detached,fallback_of,created_at,queue_deadline)
             VALUES(?1,?2,?3,?4,?5,?6,'queued',?7,?8,?9,?10)",
            params![id, seq, uid, agent, label, engine.as_str(), detached, fallback_of, now, queue_deadline],
        )?;
        tx.execute(
            "INSERT INTO transitions(session_id,at,from_state,to_state,reason) VALUES(?1,?2,NULL,'queued',NULL)",
            params![id, now],
        )?;
        tx.commit()?;
        Ok(())
    }

    /// Queued -> active, recording where this job's processes will live
    /// *before* the cgroup is created, so a crash in between is reconcilable.
    pub fn admit(
        &mut self,
        id: &str,
        instance: &str,
        boot_id: &str,
        cgroup_path: &str,
        job_dir: &str,
    ) -> Result<()> {
        let tx = self.conn.transaction()?;
        let now = now_ms();
        let n = tx.execute(
            "UPDATE sessions SET state='active', admitted_at=?2, last_activity_at=?2, instance_id=?3,
             boot_id=?4, cgroup_path=?5, job_dir=?6 WHERE id=?1 AND state='queued'",
            params![id, now, instance, boot_id, cgroup_path, job_dir],
        )?;
        anyhow::ensure!(n == 1, "session {id} not queued");
        tx.execute(
            "INSERT INTO transitions(session_id,at,from_state,to_state,reason) VALUES(?1,?2,'queued','active',NULL)",
            params![id, now],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn set_cgroup_ino(&self, id: &str, ino: u64) -> Result<()> {
        self.conn.execute(
            "UPDATE sessions SET cgroup_ino=?2 WHERE id=?1",
            params![id, ino as i64],
        )?;
        Ok(())
    }

    pub fn transition(
        &mut self,
        id: &str,
        from: &str,
        to: &str,
        reason: Option<&str>,
    ) -> Result<()> {
        let tx = self.conn.transaction()?;
        let now = now_ms();
        let terminal = to == "closed";
        let n = tx.execute(
            "UPDATE sessions SET state=?3, close_reason=COALESCE(?4, close_reason),
             closed_at=CASE WHEN ?5 THEN ?2 ELSE closed_at END WHERE id=?1 AND state=?6",
            params![id, now, to, reason, terminal, from],
        )?;
        anyhow::ensure!(n == 1, "session {id} not in state {from}");
        tx.execute(
            "INSERT INTO transitions(session_id,at,from_state,to_state,reason) VALUES(?1,?2,?3,?4,?5)",
            params![id, now, from, to, reason],
        )?;
        tx.commit()?;
        Ok(())
    }

    pub fn begin_command(
        &mut self,
        session: &str,
        verb: &str,
        class: &str,
        instance: &str,
        mutating: bool,
    ) -> Result<i64> {
        let tx = self.conn.transaction()?;
        let now = now_ms();
        tx.execute(
            "INSERT INTO commands(session_id,verb,class,state,started_at,instance_id) VALUES(?1,?2,?3,'running',?4,?5)",
            params![session, verb, class, now, instance],
        )?;
        let id = tx.last_insert_rowid();
        tx.execute(
            "UPDATE sessions SET last_activity_at=?2, launched=1, commands=commands+1,
             mutated=CASE WHEN ?3 THEN 1 ELSE mutated END WHERE id=?1",
            params![session, now, mutating],
        )?;
        tx.commit()?;
        Ok(id)
    }

    pub fn finish_command(
        &self,
        id: i64,
        session: &str,
        outcome: CommandOutcome,
        exit_code: Option<i32>,
    ) -> Result<()> {
        let now = now_ms();
        self.conn.execute(
            "UPDATE commands SET state=?2, ended_at=?3, exit_code=?4 WHERE id=?1 AND state='running'",
            params![id, outcome.as_str(), now, exit_code],
        )?;
        self.conn.execute(
            "UPDATE sessions SET last_activity_at=?2 WHERE id=?1",
            params![session, now],
        )?;
        Ok(())
    }

    /// Restart reconciliation: anything still `running` was interrupted and its
    /// browser-side effect is unknown. It is marked, never re-executed.
    pub fn mark_running_commands_unknown(&self) -> Result<usize> {
        Ok(self.conn.execute(
            "UPDATE commands SET state='outcome_unknown', ended_at=?1 WHERE state='running'",
            params![now_ms()],
        )?)
    }

    pub fn nonterminal_sessions(&self) -> Result<Vec<SessionRow>> {
        self.sessions_where("state <> 'closed' ORDER BY seq", params![])
    }

    pub fn session(&self, id: &str) -> Result<Option<SessionRow>> {
        Ok(self
            .sessions_where("id=?1", params![id])?
            .into_iter()
            .next())
    }

    fn sessions_where(&self, clause: &str, p: impl rusqlite::Params) -> Result<Vec<SessionRow>> {
        let sql = format!(
            "SELECT id,seq,uid,agent,label,engine,state,close_reason,detached,fallback_of,created_at,
             queue_deadline,admitted_at,last_activity_at,instance_id,boot_id,cgroup_path,cgroup_ino,
             job_dir,mutated,launched,commands FROM sessions WHERE {clause}"
        );
        let mut st = self.conn.prepare(&sql)?;
        let rows = st.query_map(p, |r| {
            let engine: String = r.get(5)?;
            Ok(SessionRow {
                id: r.get(0)?,
                seq: r.get(1)?,
                uid: r.get(2)?,
                agent: r.get(3)?,
                label: r.get(4)?,
                engine: Engine::parse(&engine).unwrap_or(Engine::Chrome),
                state: r.get(6)?,
                close_reason: r.get(7)?,
                detached: r.get(8)?,
                fallback_of: r.get(9)?,
                created_at: r.get(10)?,
                queue_deadline: r.get(11)?,
                admitted_at: r.get(12)?,
                last_activity_at: r.get(13)?,
                instance_id: r.get(14)?,
                boot_id: r.get(15)?,
                cgroup_path: r.get(16)?,
                cgroup_ino: r.get::<_, Option<i64>>(17)?.map(|v| v as u64),
                job_dir: r.get(18)?,
                mutated: r.get(19)?,
                launched: r.get(20)?,
                commands: r.get::<_, i64>(21)? as u64,
            })
        })?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    /// For tests and audits: (verb, state) of a session's commands in order.
    pub fn commands_of(&self, session: &str) -> Result<Vec<(String, String)>> {
        let mut st = self
            .conn
            .prepare("SELECT verb,state FROM commands WHERE session_id=?1 ORDER BY id")?;
        let rows = st.query_map([session], |r| Ok((r.get(0)?, r.get(1)?)))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }

    pub fn transitions_of(&self, session: &str) -> Result<Vec<Transition>> {
        let mut st = self.conn.prepare(
            "SELECT from_state,to_state,reason FROM transitions WHERE session_id=?1 ORDER BY id",
        )?;
        let rows = st.query_map([session], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?;
        Ok(rows.collect::<Result<_, _>>()?)
    }
}
