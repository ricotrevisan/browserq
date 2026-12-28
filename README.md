# browserq

A small local admission queue and supervisor for `agent-browser` sessions on
**lab**. Agents ask for a browser *session*, wait in a bounded FIFO queue
for one of a few shared leases, run `agent-browser` commands inside it, and
release it. Every process a session spawns lives in its own cgroup, so
cleanup is complete and verifiable even though `agent-browser` daemonizes.

Scope: a **local pilot** on one host, one OS user. Not a multi-host
scheduler, not a production service, not a security sandbox. Chrome stays
the default engine; Lightpanda is opt-in for validated read-only work.

- [Setup](#setup) · [Commands](#commands) · [Observed agent-browser behaviour](#observed-agent-browser-0381-behaviour)
- [Design](#design) · [Configuration rationale](#configuration-rationale) · [Limits](#limits-and-honest-scope)
- [Test evidence](#test-evidence) · [Rollback](#rollback) · [Enforcement roadmap](#how-a-managed-agent-entry-point-will-enforce-admission)
- Agent-facing skill and routing: [`skills/browserq/SKILL.md`](skills/browserq/SKILL.md) (installed copy: `~/skills/skills/browserq`, see [Agent routing](#agent-routing-lab))
- Lightpanda provenance: [`pilot-assets/lightpanda/LOCK.md`](pilot-assets/lightpanda/LOCK.md)

## Setup

Requirements (all verified present on lab): Linux with cgroup v2, a running
systemd **user** manager (`user@1000.service`, which delegates
`cpu memory pids`), `systemd-run`, Rust 1.88+ (edition 2024 with let-chains; built with 1.98.1),
`agent-browser` 0.38.1 at `~/.local/bin/agent-browser`, Debian Chromium at
`/usr/bin/chromium`.

```bash
cargo build --release                 # target/release/browserq
./scripts/fetch-lightpanda.sh         # optional: pinned Lightpanda 1.0.0 into pilot-assets/ (sha256-checked)
./target/release/browserq daemon --config config/pilot.toml
```

Run that way, the daemon stays in the foreground and logs to stderr
(`BROWSERQ_LOG=debug` for more). On start it re-execs itself under
`systemd-run --user --scope -p Delegate=yes --collect --unit browserq-<hex>`
so it owns a delegated cgroup; this transient scope disappears when the
daemon and its jobs are gone. The tests use this mode with their own
temporary state directories, so they never touch an installed daemon.

### Installed service (lab)

```bash
./scripts/install-lab.sh      # build, verify Lightpanda pin, install, enable, (re)start
journalctl --user -u browserq -f
systemctl --user status browserq
```

It installs a systemd **user** service ([`deploy/browserq.service`](deploy/browserq.service),
`Delegate=yes`, `Restart=on-failure`, started at boot through the existing
linger for `rico`) running `browserq daemon --no-scope`. Files:
`~/.local/bin/browserq`, `~/.config/browserq/config.toml` (copied from
`config/pilot.toml` on first install, then kept),
`~/.local/share/browserq/lightpanda/1.0.0/lightpanda`, state in
`~/.local/state/browserq/`. Nothing system-wide changes.

Where to install: on each **Linux** machine whose agents run
`agent-browser`. As of 2026-10-03 that is only lab: T3Code and its harnesses
run here and call `~/.local/bin/agent-browser` (132 agent-browser sessions in
the preceding 7 days). `office` is macOS (no cgroups, so unsupported) and
showed no agent-browser use in that week; `hetzner` has no agent-browser.
The openclaw fleet has its own install and is out of scope.

### Agent routing (lab)

The skill's canonical copy is `~/skills/skills/browserq/SKILL.md`
(committed locally in `~/skills`, not pushed), kept identical to
`skills/browserq/SKILL.md` here. It is symlinked into `~/.agents/skills`
(pi), `~/.claude/skills`, `~/.codex/skills` and `~/.prime/agent/skills`.
`~/.codex/AGENTS.md` (also included by `~/.claude/CLAUDE.md`),
`~/.pi/agent/AGENTS.md` and `~/.prime/agent/AGENTS.md` end with a
"Browser automation" section routing all browser automation through
browserq; each edit left a `*.bak-browserq-<timestamp>` backup.

Checked on 2026-10-03 with a neutral prompt ("open https://example.com/ in a
real browser, give the title and link text") in fresh headless Claude Code,
pi and Codex runs: each leased a browserq session, ran `open`, `get title`,
`get text`, closed it, and created no direct agent-browser session.

The `bubble-plugin-development` branch-deletion helper was ported from a
Playwright script to `scripts/delete-bubble-branch.sh`, which runs through
browserq (cookie import + `exec`); its `--dry-run` was verified against the
real `tiptap-plugin` editor. Remaining browser use outside browserq: a generic
Playwright mention in the third-party `diagnosing-bugs` skill, and the
Buildprint CLI: `buildprint login` installs cookies into agent-browser
sessions per its help text, and `buildprint screenshot`/`test` start their own
browser sessions (engine not checked).

Behaviour of the service on lab (checked after install): `systemctl --user
restart browserq` closes live sessions with verified cleanup
(`daemon_shutdown`); a SIGKILL of the main process makes systemd kill the
remaining job processes with the service cgroup, and the restarted daemon
records them as `daemon_restart_already_gone`.

Clients find the socket at `~/.local/state/browserq/run/browserq.sock`
(override with `--socket` or `BROWSERQ_SOCKET`).

## Commands

```bash
JOB=$(browserq --agent my-task start --engine chrome --wait 2m)   # queue; prints job id when admitted
browserq --agent my-task exec "$JOB" -- open https://example.com/
browserq --agent my-task exec "$JOB" -- snapshot -i
browserq --agent my-task exec "$JOB" --timeout 90s -- get text h1
browserq --agent my-task exec "$JOB" -- screenshot page.png           # lands in state_dir/artifacts/<job>/
browserq --agent my-task close "$JOB"                                 # verified release ("cancel" is an alias)

browserq start --detach --wait 10m      # print job id immediately; entry stays queued until its wait elapses
browserq wait "$JOB" --wait 2m          # block until a detached entry is admitted
browserq fallback "$JOB"                # read-only lightpanda session -> fresh chrome session
browserq cookies import "$JOB" cookies.txt --domain example.com   # or --url URL; "-" = stdin
browserq cookies clear "$JOB"
browserq status [--all] [--json]        # leases, queue, memory guard, your sessions (memory, tasks, idle, time left)
browserq route public-read              # engine guidance; see skills/browserq/SKILL.md
```

`--agent` (or `BROWSERQ_AGENT`, default `default`) names a namespace inside
your OS user. `exec` passes agent-browser's stdout/stderr through and exits
with its status; browserq's own outcomes use: `124` command deadline
(browser-side outcome unknown, never retried), `137` killed by
close/lifetime, `65` rejected request, `66` unknown or closed session, `69`
daemon/engine unavailable, `74` cleanup unverified, `75` queue full / queue
wait elapsed / busy / not yet admitted.

Allowed passthrough (everything else is rejected with a reason):
`open <http(s) url>`, `read [url]`, `snapshot [-i -c -d N -s sel]`,
`get text|html|value|attr|title|url|count|box|styles`,
`is visible|enabled|checked`, `wait [sel|ms] [--url --load --text --timeout]`,
`scroll`, `scrollintoview`, `back`, `forward`, `reload`, `console`,
`errors`, `diff snapshot`, `cookies clear`, `set viewport|device|media|geo|offline`,
`tab [list|close|new [url]|<n>]`, `screenshot [sel] [name.png] [--full]`,
`click [--new-tab]`, `dblclick`, `hover`, `focus`, `check`, `uncheck`,
`type [--clear --delay]`, `fill`, `press`, `keyboard type|inserttext`,
`select`, `drag`, `find`, `mouse move|down|up|wheel`, `eval [-b]`, and `--json` / `--observe`. The last group (from `reload` and `click` on) is
classified *mutating*.

## Observed agent-browser 0.38.1 behaviour

Everything below was checked against the installed binary on lab
(2026-10-03), inside throwaway `systemd-run --user --scope` units, and it
drives the design.

| Observation | Consequence in browserq |
|---|---|
| The CLI exits after each command; the first command spawns a per-session daemon that calls `setsid` and re-parents to PID 1. | The CLI PID or a dropped `tokio::process::Child` owns nothing. Every invocation is placed into the job cgroup before `exec`. |
| A Chrome session was 14–15 processes (`/usr/lib/chromium/chromium` plus zygote/renderer/GPU/utility helpers). Two `chrome_crashpad_handler` processes re-parent to PID 1 in **their own sessions and process groups**. | Process-group or session kill would leak them. Cleanup is `cgroup.kill`, verified by the kernel's `populated 0`. |
| A Lightpanda session was 2 processes (`agent-browser` daemon + `lightpanda serve --host 127.0.0.1 --port <random>`). | Same containment for both engines. |
| `agent-browser close` stopped everything for Chrome in these probes, but any later CLI call can (re)spawn a daemon. One probe call outside the scope did exactly that. | Graceful `close` is attempted, then the cgroup is always killed; no agent-browser call ever runs outside the job cgroup. |
| Global options are parsed **anywhere** in argv: `get url --session other` silently created and used session `other`. `--` is not an end-of-options marker (it was passed into an `eval` expression). | Passthrough is an allow-list of verbs and per-verb flags; any other token starting with `-` is rejected. |
| Changing a launch option between commands (e.g. adding `--idle-timeout`) relaunched the browser and lost page state. | browserq passes byte-identical global options on every call of a session. |
| Socket/state directory honours `AGENT_BROWSER_SOCKET_DIR`; `--config <file>` replaces both `~/.agent-browser/config.json` and `./agent-browser.json`; Chrome's profile goes to `$TMPDIR`; caches/crash reports to `$HOME`. | Each job gets private `HOME`, `TMPDIR`, socket dir and an empty config; environment is cleared. Other users' sessions under `~/.agent-browser/` are never touched. |
| Each new daemon opens a loopback WebSocket stream server; `stream disable` closes it. Chrome's CDP endpoint and Lightpanda's CDP port are loopback TCP ports. | browserq runs `stream disable` after the first successful command; the real-browser test asserts no agent-browser listener remains and all job listeners are on 127.0.0.1. The CDP ports themselves remain (see limits). |
| Job cgroup `memory.current` seen: Chrome on example.com 270–456 MiB (four sessions); Lightpanda 9–10 MiB on example.com and ~110 MiB after a Wikipedia article. Single observations, not capacity figures. | Shown live in `browserq status`; not used to derive limits. |

## Design

### Components

```
browserq CLI ──JSON lines over Unix socket (0600, dir 0700)──▶ server (SO_PEERCRED uid check)
                                                                  │ messages
                                                                  ▼
                                    scheduler task (single owner of all queue/lease state)
                                      │ persists every transition       │ asks
                                      ▼                                 ▼
                                SQLite (WAL, synchronous=FULL)    Supervisor trait
                                                                    ├─ CgroupSupervisor (real)
                                                                    └─ FakeSupervisor (tests)
```

- **Scheduler** (`src/scheduler.rs`): one Tokio task receives every request
  as a message. It is the only code that admits, expires, closes or
  releases a session, and it writes each transition (plus an audit row in
  `transitions`) to SQLite before acting on it. No locks, no second writer.
- **Supervisor** (`src/supervisor/`): runs commands and proves cleanup. The
  scheduler never sees PIDs.
- **Routing** (`src/routing.rs`): pure advice. The scheduler never picks an
  engine; it runs what the caller asked for.

### Session lifecycle and leases

```
queued ──admit──▶ active ──close/idle/lifetime/fallback/shutdown──▶ closing ──verified──▶ closed
   │                                                                   │
   └─ cancel / waiter left / queue wait elapsed / restart ─▶ closed    └─ unverified ─▶ quarantined ─retry verified─▶ closed
```

- **One lease per session**, held from admission until cleanup is verified:
  across `open`, `snapshot`, `click` … and the idle time between them. A
  subprocess command never takes or returns a permit.
- Leases count `active + closing + quarantined` against `max_sessions`
  (shared by all agents and both engines).
- **Ordering**: strict FIFO by a persisted enqueue sequence. The head
  blocks everyone behind it (no overtaking), including while the memory
  guard pauses admission.
- **Queue**: finite (`max_queue`, then `queue_full`). Each entry has a
  bounded wait (`--wait`, capped by `max_queue_wait`); on expiry it is
  removed (`queue_timeout`). A waiting client sees `queued at N/M` updates,
  including the memory-guard reason when paused. If a non-detached waiter's
  connection drops (Ctrl-C, killed agent), the entry is cancelled
  (`abandoned_by_waiter`); `--detach` keeps it until its own deadline.
  `close`/`cancel` removes a queued entry immediately.
- **Timers**: `idle_timeout` closes a session with no command running and
  none started for that long (this is also how abandoned sessions are
  reclaimed); `max_session_lifetime` closes it from admission even while a
  command runs (the command is killed with the job). Each command has a
  deadline (`--timeout`, default/max from config); on expiry the client
  process is killed, the command is recorded `timed_out`, and the session
  stays usable. One command at a time per session; a concurrent one gets
  `busy`.
- **Memory guard**: before each admission, `MemAvailable` from
  `/proc/meminfo` and `some avg10` from `/proc/pressure/memory` are compared
  with configured thresholds. Unset thresholds disable that check; an
  unreadable configured signal blocks admission (fails closed). It never
  kills running sessions.

### Supervision

- The daemon re-execs into a delegated transient user scope, moves itself
  into `<scope>/daemon`, and enables `memory`/`pids` for children.
- Admission persists the job's planned cgroup path and job directory, then
  creates `<scope>/job-<id>` and records the cgroup directory's inode.
- Every agent-browser invocation is spawned with `pre_exec` writing `0` to
  the job's `cgroup.procs` (an fd opened before fork), its own process
  group, `env_clear()`, private `HOME`/`TMPDIR`/socket dir, an empty
  `--config`, `LIGHTPANDA_DISABLE_TELEMETRY=true`, and fixed global options.
  Everything it forks, daemonizes or re-parents stays in that cgroup.
- **Cleanup**: optional `agent-browser close` (skipped if a command is still
  running), then always `cgroup.kill`, wait for `populated 0` within
  `cleanup_verify_timeout`, `rmdir`, delete the job directory. Only then is
  the lease released. If emptiness cannot be verified the session becomes
  **quarantined**: its lease stays counted and the reclaim is retried every
  `quarantine_retry_interval`.
- Nothing is ever signalled by PID or name except the direct, not yet
  reaped client child on a command deadline (no PID-reuse window). No
  "kill all chrome".
- Optional `job_memory_max_bytes` sets `memory.max` and `memory.oom.group=1`
  per job (unset in the pilot).

### Restart reconciliation

Before the socket accepts requests, a starting daemon (holding an exclusive
`flock` on `state_dir/daemon.lock`, so there is never a live previous owner):

1. Marks every command still `running` as `outcome_unknown`. Nothing is
   replayed, retried or re-executed.
2. Closes queued entries (`daemon_restart`); their waiters are gone.
3. For each `active`/`closing`/`quarantined` session: if the boot id
   changed, processes cannot have survived (`host_rebooted`). Otherwise the
   recorded cgroup path is checked: absent ⇒ gone; present with the
   recorded inode ⇒ `cgroup.kill` + verify + `rmdir`; present with a
   different inode ⇒ not ours, untouched. Unverifiable ⇒ quarantined with
   capacity retained.
4. Sweeps `job-*` cgroups under earlier instances' scopes that no session
   references (crash between `mkdir` and persistence) and reclaims them.

Live sessions are not re-adopted after a restart: their client-visible
state (in-flight command, page) cannot be trusted, so they are closed with
`daemon_restart_reclaimed` and callers start over explicitly.

### Identity, authorization and isolation

- Identity is the peer uid from `SO_PEERCRED`; the request never names a
  user. Peers whose uid differs from the daemon's are refused. The socket is
  `0600` inside a `0700` directory; the database, job and artifact
  directories are private (`umask 077` plus explicit modes).
- Within a uid, sessions belong to `(uid, agent)`. Another agent namespace
  gets the same `not_found` as a non-existent job. **The agent namespace is
  organisational, not a security boundary**: any process of the same OS
  user can pick any agent name, read the state directory, or run
  `agent-browser` directly. Multi-agent users on the pilot are expected to
  be one OS user (rico) with one namespace per task.
- `status --all` shows every namespace of your own uid (operator view).

### Persistence and secrets

SQLite stores session metadata, state transitions with reasons, and per
command: verb (and sub-verb), read-only/mutating class, timestamps, exit code
and outcome. It never stores arguments, URLs, selectors, typed text, page
output, cookies or credentials, and the daemon logs the same metadata only.
A test writes a URL with userinfo and a token plus a `fill` value and then
scans the database and WAL bytes for them.

**Cookies** enter only through `browserq cookies import <job> <file|-> (--url U | --domain D)`.
The CLI reads the file (JSON array, "Copy as cURL" dump, or bare `Cookie:`
header, up to 128 KiB) and sends the content over the 0600 socket. The
daemon writes it to `jobs/<job>/secrets/cookies-<random>` (created
exclusively, mode 0600, no symlink follow), runs
`agent-browser cookies set --curl <that file> --url|--domain …` inside the
job cgroup, and deletes the file after the command whatever its outcome
(the job directory is removed on close anyway). Values never appear in argv,
logs, the database or error messages (agent-browser does not echo them).
Cookies live only in the session's temporary browser profile: they vanish on
close, and a new session starts without them (verified for Chrome and
Lightpanda against a loopback server that echoes the Cookie header).
Reading cookies back (`cookies get`) and `cookies set` with inline values
stay rejected. A cookie import marks the session as mutating, so Lightpanda
→ Chrome fallback is refused afterwards. Scope is required: from
`about:blank`, agent-browser 0.38.1 refuses JSON and cURL imports without
`--url`/`--domain` ("Invalid cookie fields"). Command output goes only to the
calling client. Screenshot artifacts are kept in
`state_dir/artifacts/<job>/` (0700) after the session ends; delete them
when no longer needed.

### Fallback and routing

`browserq fallback <job>` is explicit and only allowed for an active,
idle **Lightpanda** session that has run no mutating command. It closes the
Lightpanda session (verified, lease released), then queues a fresh Chrome
session through the normal FIFO (`fallback_of` recorded). Nothing is
replayed into it. Routing guidance (`browserq route`) is separate from all
of this:

| workflow | engine |
|---|---|
| `public-read`: public pages, no login, read-only navigation + snapshot/text/DOM extraction | Lightpanda, opt-in, check output, fall back on doubt |
| `visual`: screenshots, layout | Chrome |
| `authenticated`: login, cookies, profiles | Chrome |
| `interactive`: clicks, typing, form submits | Chrome |
| `unknown` | Chrome |

Evidence behind the one Lightpanda row: on example.com and a Wikipedia
article, Lightpanda 1.0.0 handled `open`, `get title`, `get text`,
`snapshot`, `read` and `eval` through browserq. Its `screenshot` produced a
PNG that ignores the page's CSS layout and renders CJK text as boxes
([Lightpanda](docs/evidence/example-com-lightpanda-1.0.0.png) vs
[Chrome](docs/evidence/example-com-chrome.png)), hence `visual` stays on
Chrome. Two sites are not a compatibility claim; treat every new site as
unvalidated.

## Configuration rationale

`config/pilot.toml` is the pilot configuration; every key is documented in
`src/config.rs`. Values are operator choices, not measured limits:

- `max_sessions = 2`: conservative start. lab has 15 GiB RAM shared with
  T3Code (`MemoryMax=12G`) and swap was fully used when this was built.
- `max_queue = 8`, `default_queue_wait = 60s`, `max_queue_wait = 10m`.
- `idle_timeout = 5m`, `max_session_lifetime = 30m`,
  `default_command_timeout = 60s`, `max_command_timeout = 5m`.
- `cleanup_graceful_timeout = 10s`, `cleanup_verify_timeout = 10s`,
  `quarantine_retry_interval = 30s`.
- `memory_guard.min_mem_available_mib = 2048`,
  `memory_guard.max_psi_some_avg10 = 10.0`: starting points to revisit with
  `browserq status` samples, not derived from a benchmark.
- `job_memory_max_bytes` unset: no basis yet for a per-session ceiling.
- `lightpanda_sha256` pins the binary; on mismatch the daemon disables the
  engine (`engine_unavailable`). Hashing 188 MB at start-up takes a few
  seconds in a debug build; use the release build.

## Limits and honest scope

- **Bypassable by design of the pilot.** Any process running as the same OS
  user can still run `agent-browser`, Chrome or Lightpanda directly, use
  another `state_dir`, or read this one. browserq only governs callers that
  go through it. See the roadmap below for how admission gets enforced.
- The agent namespace is not a security boundary (see above). Peers of
  other uids are refused, but the pilot is single-user.
- Chrome's DevTools endpoint and Lightpanda's CDP port listen on
  `127.0.0.1` random ports (agent-browser's choice), reachable by any local
  user who finds them. browserq rejects `get cdp-url`, `connect`, `--cdp`,
  `stream enable` and `inspect` in passthrough, but does not network-isolate
  jobs.
- Not all agent-browser features are exposed (reading cookies, storage,
  state files, auth vault, profiles, uploads/downloads, PDF, HAR/trace/record, network
  routing, batch, plugins, dashboard). Text arguments that start with `-`
  cannot be passed (agent-browser would parse them as options).
- Requires cgroup v2 delegation via a systemd user manager. Without it the
  daemon refuses to start rather than run unsupervised.
- Live sessions are closed, not re-adopted, across a daemon restart.
- The memory guard only gates admission; it does not shed running sessions.
- Not built or tested: multi-host scheduling, priority classes, per-agent
  quotas, persistence of browser state between sessions.

## Test evidence

Run on lab, 2026-10-03, rustc 1.98.1. Full transcripts:
[`docs/evidence/`](docs/evidence/).

```bash
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo test                                         # unit + daemon + real-cgroup tests
BROWSERQ_REAL_BROWSER_TESTS=1 cargo test --test real_browsers -- --nocapture --test-threads=1
```

| Suite | What it proves |
|---|---|
| unit (`src/`) | passthrough allow-list incl. global flags anywhere / `--`-injection / non-http URLs / path confinement; memory-guard parsing and fail-closed; pilot config parses; job id format; routing table. |
| `tests/scheduler.rs` (real socket + scheduler + SQLite, fake supervisor) | shared cap + FIFO across agents/engines; full queue; bounded wait/timeout; waiter abandonment vs detached; explicit cancel; one lease across commands and idle gaps, then idle expiry; command deadline (no retry); busy; lifetime kill; failed cleanup → quarantine retains capacity until verified; owner isolation (other agent and other uid); unsafe passthrough rejected before running; no URLs/args/secrets in the DB; restart reconciliation incl. orphan sweep and `outcome_unknown` without replay; restart with unverifiable job keeps capacity; memory guard pause/resume; fallback allowed/refused; shutdown; cookie import staged then discarded, never in argv/DB, blocks fallback; cookie import scope/size/ownership validation. |
| `tests/cgroup_daemon.rs` (real binary + CLI + delegated scope + stand-in agent-browser that setsid-daemonizes and double-forks a helper) | descendants contained and killed on close, cgroup/job dir removed; env cleared; socket/dir/DB modes; CLI rejection and cross-agent exit codes; SIGKILL of the daemon then restart reclaims surviving processes, marks the in-flight command `outcome_unknown`, old scope collected, nothing re-run; SIGTERM shutdown releases everything; second daemon refused by lock; cookie import from file and stdin: staged file is 0600 under the job's `secrets/`, byte-identical, deleted after the call, value absent from daemon log and DB. |
| `tests/real_browsers.rs` (opt-in; real agent-browser, Chromium, Lightpanda 1.0.0, network) | Chrome and Lightpanda: open/title/snapshot/eval/read/`--json`; process counts; loopback-only listeners; stream server closed; Lightpanda telemetry opt-out present in its process env; screenshots; cleanup verified; two concurrent real sessions with a third timing out (exit 75); Lightpanda → Chrome fallback; Wikipedia extraction on Lightpanda; cookie import (`--domain` and `--url`) received by a loopback echo server on both engines, removed by `cookies clear`, absent in a new session, value absent from daemon log and DB. Pre-existing non-browserq agent-browser processes are logged before/after (still present in the recorded run; logged, not asserted, because other users' sessions may end on their own). |
| not exercised | the socket-level refusal of a peer with a different uid (`server.rs`) is implemented but untested: the host has one account. The scheduler-level owner check for a foreign uid is tested. |

## Rollback

browserq changes nothing global, so rollback is local:

1. Stop the daemon. Installed service:
   `systemctl --user disable --now browserq && rm ~/.config/systemd/user/browserq.service && systemctl --user daemon-reload`.
   Foreground daemon: Ctrl-C or `kill -TERM <daemon pid>` (from
   `browserq status`). Either way it cancels the queue and closes sessions
   with verified cleanup.
2. Undo agent routing: remove the four `browserq` skill symlinks and the
   "Browser automation" section from the three instruction files (or restore
   their `*.bak-browserq-*` backups); agents then call `agent-browser`
   directly again (the binary itself was never changed).
3. Optionally remove files: `~/.local/bin/browserq`,
   `~/.config/browserq/`, `~/.local/share/browserq/`,
   `~/.local/state/browserq/`, and the build outputs /
   `pilot-assets/lightpanda/` in this repository.

If the daemon was killed hard and will not be restarted, list leftovers
with `systemctl --user list-units 'browserq-*'` and stop only those units
(`systemctl --user stop browserq-<hex>.scope`), which kills exactly their
job cgroups.

## How a managed-agent entry point will enforce admission

Today admission is cooperative. The intended path, not built here and
needing separate approval:

1. The managed agent launcher (T3Code / pi harness) exposes browser access
   only as `browserq` (skill + tool definition), sets `BROWSERQ_AGENT` to
   the thread or worktree id, and stops putting `agent-browser` on the
   agent's `PATH`.
2. Agents run under a different OS user (or in a per-agent sandbox) from
   the daemon. browserq already authenticates peers by `SO_PEERCRED`; the
   daemon would grant per-uid access instead of same-uid only, and the
   agent namespace becomes the uid. Then a direct `agent-browser` call
   fails for lack of a browser binary/profile, not by convention.
3. Per-agent quotas and fairness can then be added in the scheduler,
   because identities are real.

Until then, every claim in this README is about callers that use browserq.
