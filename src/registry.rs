//! Durable registry. All mutations use short SQLite transactions; no IO to GitHub
//! or child processes is performed here. IDs are opaque; GitHub u64s use TEXT.
use std::cell::Cell;
use std::fs::{self, File, OpenOptions};
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};
use fs2::FileExt;
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};

use crate::{Decision, Run, validate_repo};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Registration {
    pub repo: String,
    pub run_id: u64,
    pub attempt: u64,
    pub command: String,
    pub cwd: PathBuf,
    pub interval: u64,
    pub timeout: u64,
}

impl Registration {
    pub fn validate(&self) -> Result<()> {
        validate_repo(&self.repo).map_err(anyhow::Error::msg)?;
        ensure!(
            self.run_id > 0 && self.attempt > 0,
            "run and attempt must be positive"
        );
        ensure!(
            self.interval > 0 && self.timeout > 0,
            "interval and timeout must be positive"
        );
        ensure!(
            self.interval <= i64::MAX as u64 && self.timeout <= i64::MAX as u64,
            "interval and timeout exceed supported duration"
        );
        ensure!(self.cwd.is_absolute(), "cwd must be absolute");
        ensure!(
            !self.command.trim().is_empty(),
            "handoff command must not be empty"
        );
        Ok(())
    }

    fn same_settings(&self, other: &Self) -> bool {
        self.command == other.command
            && self.cwd == other.cwd
            && self.interval == other.interval
            && self.timeout == other.timeout
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WatchState {
    Watching,
    Blocked,
    NoAction,
    Actionable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryState {
    Pending,
    DispatchIntent,
    NeedsReview,
    CommandSucceeded,
    ResolvedHandled,
}

/// Frozen runner input. Only the lock-owning coordinator may pass this to a
/// runner, AFTER committing intent. Payload includes exactly one final newline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeliveryInput {
    pub delivery_id: String,
    pub payload: String,
    pub command: String,
    pub cwd: PathBuf,
    pub timeout: u64,
}

/// Runner facts, not a retry authorization. Stage 2 will execute these inputs
/// outside the polling loop and transactionally record one of these outcomes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RunnerOutcome {
    CommandSucceeded,
    NotStarted,
    Nonzero { exit_code: i32 },
    Signal { signal: i32 },
    TimedOut,
    StdinError,
    WaitError,
    Interrupted,
    OutcomeUnknown,
}

/// Runner facts retain secondary observations (e.g. exit 0 after incomplete
/// stdin) without incorrectly classifying them as command success. Never carry
/// raw child output or unsanitized IO errors across this interface.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunnerResult {
    pub outcome: RunnerOutcome,
    pub stdin_complete: bool,
    pub exit_code: Option<i32>,
    pub signal: Option<i32>,
    pub timed_out: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Watch {
    pub id: String,
    pub registration: Registration,
    pub revision: i64,
    pub state: WatchState,
    pub head_sha: Option<String>,
    pub conclusion: Option<String>,
    pub last_poll: Option<i64>,
    pub next_poll: Option<i64>,
    pub polling_error: Option<String>,
    pub last_transition: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Delivery {
    pub input: DeliveryInput,
    pub watch_id: String,
    pub revision: i64,
    pub state: DeliveryState,
    pub dispatch_count: u64,
    pub execution: Option<RunnerResult>,
    pub error: Option<String>,
    pub last_transition: i64,
}

/// In-memory authorization returned only AFTER the intent transaction commits.
/// Fields cannot be forged or changed by the runner. It is fenced by registry,
/// lock instance, revision and local dispatch count; selection is not a ticket.
#[derive(Debug)]
pub struct DispatchTicket {
    input: DeliveryInput,
    revision: i64,
    dispatch_count: u64,
    dir: PathBuf,
    lock_session: u64,
    process: u32,
}
impl DispatchTicket {
    pub fn input(&self) -> &DeliveryInput {
        &self.input
    }
    pub fn revision(&self) -> i64 {
        self.revision
    }
    pub fn dispatch_count(&self) -> u64 {
        self.dispatch_count
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryEvent {
    Pending,
    MigratedSnapshot,
    DispatchIntent,
    Completed,
    CancelledNotStarted,
    StartupUnknown,
    RetryAuthorized,
    ResolvedHandled,
}

/// Private-store audit, intentionally not part of default status: reasons are
/// operator text, and prior outcomes must survive retry and resolution.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeliveryAudit {
    pub delivery_id: String,
    pub revision: i64,
    pub at: i64,
    pub event: DeliveryEvent,
    pub state: DeliveryState,
    pub dispatch_count: u64,
    pub execution: Option<RunnerResult>,
    pub reason: Option<String>,
    pub accepted_duplicate_risk: bool,
}

impl RunnerResult {
    /// Conservative pure policy. Zero exit alone does not prove stdin was
    /// delivered; inconsistent not-started facts never authorize risk-free retry.
    pub fn normalized(mut self) -> Self {
        self.outcome = match self.outcome {
            RunnerOutcome::CommandSucceeded if self.timed_out => RunnerOutcome::TimedOut,
            RunnerOutcome::CommandSucceeded if self.signal.is_some() => RunnerOutcome::Signal {
                signal: self.signal.unwrap(),
            },
            RunnerOutcome::CommandSucceeded if self.exit_code.is_some_and(|code| code != 0) => {
                RunnerOutcome::Nonzero {
                    exit_code: self.exit_code.unwrap(),
                }
            }
            RunnerOutcome::CommandSucceeded if !self.stdin_complete => RunnerOutcome::StdinError,
            RunnerOutcome::CommandSucceeded if self.exit_code != Some(0) => {
                RunnerOutcome::WaitError
            }
            RunnerOutcome::NotStarted
                if self.stdin_complete
                    || self.exit_code.is_some()
                    || self.signal.is_some()
                    || self.timed_out =>
            {
                RunnerOutcome::OutcomeUnknown
            }
            outcome => outcome,
        };
        self
    }
}

impl Delivery {
    pub fn validate_retry(&self, accept_duplicate_risk: bool, reason: Option<&str>) -> Result<()> {
        ensure!(
            self.state == DeliveryState::NeedsReview,
            "only needs_review deliveries can be retried; active, pending and terminal work is rejected"
        );
        let not_started = self.execution.as_ref().is_some_and(|r| {
            r.outcome == RunnerOutcome::NotStarted
                && !r.stdin_complete
                && r.exit_code.is_none()
                && r.signal.is_none()
                && !r.timed_out
        });
        if !not_started || accept_duplicate_risk {
            ensure!(
                accept_duplicate_risk,
                "retry requires --accept-duplicate-risk and --reason; a previous child may still be running or may already have acted"
            );
            ensure!(
                reason.is_some_and(|r| !r.trim().is_empty()),
                "retry requires a nonempty --reason with risk acceptance"
            );
        }
        if let Some(reason) = reason {
            ensure!(!reason.trim().is_empty(), "reason must not be blank");
        }
        Ok(())
    }
}

fn outcome_error(outcome: &RunnerOutcome) -> Option<&'static str> {
    match outcome {
        RunnerOutcome::CommandSucceeded => None,
        RunnerOutcome::NotStarted => Some("command definitively not started"),
        RunnerOutcome::Nonzero { .. } => Some("command exited nonzero; effects may have occurred"),
        RunnerOutcome::Signal { .. } => {
            Some("command terminated by signal; effects may have occurred")
        }
        RunnerOutcome::TimedOut => Some("handoff timed out; effects or descendants may survive"),
        RunnerOutcome::StdinError => Some("handoff stdin incomplete; effects may have occurred"),
        RunnerOutcome::WaitError => Some("handoff wait/result error; outcome uncertain"),
        RunnerOutcome::Interrupted => {
            Some("handoff interrupted; effects or descendants may survive")
        }
        RunnerOutcome::OutcomeUnknown => Some(
            "outcome unknown after restart; old child may still be running or may already have acted",
        ),
    }
}

fn insert_delivery_event(
    tx: &rusqlite::Transaction<'_>,
    delivery: &Delivery,
    event: DeliveryEvent,
    reason: Option<&str>,
    risk: bool,
) -> Result<()> {
    let audit = DeliveryAudit {
        delivery_id: delivery.input.delivery_id.clone(),
        revision: delivery.revision,
        at: delivery.last_transition,
        event,
        state: delivery.state,
        dispatch_count: delivery.dispatch_count,
        execution: delivery.execution.clone(),
        reason: reason.map(str::to_owned),
        accepted_duplicate_risk: risk,
    };
    tx.execute(
        "INSERT INTO delivery_events VALUES (?, ?, ?, ?)",
        params![
            audit.delivery_id,
            audit.revision,
            audit.at,
            serde_json::to_string(&audit)?
        ],
    )?;
    Ok(())
}

fn update_delivery(
    tx: &rusqlite::Transaction<'_>,
    old: &Delivery,
    mut new: Delivery,
    now: i64,
    event: DeliveryEvent,
    reason: Option<&str>,
    risk: bool,
) -> Result<Delivery> {
    ensure!(
        new.input == old.input && new.watch_id == old.watch_id,
        "immutable delivery inputs cannot change"
    );
    new.revision = old
        .revision
        .checked_add(1)
        .context("delivery revision exhausted")?;
    new.last_transition = now;
    let state = serde_json::to_value(new.state)?
        .as_str()
        .context("invalid delivery state")?
        .to_owned();
    let old_state = serde_json::to_value(old.state)?
        .as_str()
        .context("invalid delivery state")?
        .to_owned();
    let changed = tx.execute(
        "UPDATE deliveries SET revision=?, state=?, record=? WHERE id=? AND revision=? AND state=?",
        params![
            new.revision,
            state,
            serde_json::to_string(&new)?,
            old.input.delivery_id,
            old.revision,
            old_state
        ],
    )?;
    ensure!(changed == 1, "stale delivery transition rejected");
    insert_delivery_event(tx, &new, event, reason, risk)?;
    Ok(new)
}

fn read_delivery(
    tx: &rusqlite::Transaction<'_>,
    id: &str,
    expected_revision: i64,
) -> Result<Delivery> {
    let record: String = tx
        .query_row(
            "SELECT record FROM deliveries WHERE id=? AND revision=?",
            params![id, expected_revision],
            |r| r.get(0),
        )
        .optional()?
        .context("delivery missing or stale revision; reread status before a new request")?;
    Ok(serde_json::from_str(&record)?)
}

/// Default-safe projection: no command, payload, cwd, child output or token.
#[derive(Debug, Serialize)]
pub struct WatchStatus {
    pub watch_id: String,
    pub host: &'static str,
    pub repo: String,
    pub run_id: u64,
    pub run_attempt: u64,
    pub state: WatchState,
    pub revision: i64,
    pub head_sha: Option<String>,
    pub conclusion: Option<String>,
    pub last_poll: Option<i64>,
    pub next_poll: Option<i64>,
    pub polling_error: Option<String>,
    pub last_transition: i64,
    pub delivery: Option<DeliveryStatus>,
    pub recovery_action: &'static str,
}

#[derive(Debug, Serialize)]
pub struct DeliveryStatus {
    pub delivery_id: String,
    pub revision: i64,
    pub state: DeliveryState,
    pub dispatch_count: u64,
    pub execution: Option<RunnerResult>,
    pub error: Option<String>,
    pub last_transition: i64,
}

#[derive(Debug, Serialize)]
pub struct Status {
    pub schema_version: u32,
    pub worker_lock_held: bool,
    pub heartbeat_at: Option<i64>,
    pub heartbeat_age_seconds: Option<u64>,
    pub diagnostic_note: &'static str,
    pub watches: Vec<WatchStatus>,
}

pub fn state_dir(
    override_path: Option<PathBuf>,
    xdg: Option<PathBuf>,
    home: Option<PathBuf>,
) -> Result<PathBuf> {
    if let Some(path) = override_path {
        ensure!(path.is_absolute(), "--state-dir must be absolute");
        return Ok(path);
    }
    if let Some(path) = xdg.filter(|p| p.is_absolute()) {
        return Ok(path.join("ci-lookout"));
    }
    if let Some(path) = home.filter(|p| p.is_absolute()) {
        return Ok(path.join(".local/state/ci-lookout"));
    }
    bail!("no absolute XDG_STATE_HOME or HOME; supply --state-dir")
}

fn private_dir(path: &Path) -> Result<()> {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(path)?;
    let metadata = fs::symlink_metadata(path)?;
    ensure!(
        metadata.is_dir() && !metadata.file_type().is_symlink(),
        "unsafe state directory"
    );
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    Ok(())
}

fn check_file(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(m) => ensure!(
            m.is_file() && !m.file_type().is_symlink() && m.nlink() == 1,
            "unsafe nonregular, symlink or hardlinked state file: {}",
            path.display()
        ),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => (),
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

fn private_file(path: &Path) -> Result<File> {
    check_file(path)?;
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)?;
    let m = file.metadata()?;
    ensure!(m.is_file() && m.nlink() == 1, "unsafe state file");
    file.set_permissions(fs::Permissions::from_mode(0o600))?;
    Ok(file)
}

/// Stable inode lock. Drop releases it; never unlink it. O_CLOEXEC prevents
/// inherited descriptors from pinning the lock in a later handoff child.
pub struct WorkerLock {
    _file: File,
    dir: PathBuf,
    session: u64,
    recovered: Cell<bool>,
    dispatch_failed: Cell<bool>,
}
impl WorkerLock {
    pub fn acquire(dir: &Path) -> Result<Self> {
        private_dir(dir)?;
        let file = private_file(&dir.join("worker.lock"))?;
        file.try_lock_exclusive()
            .context("another daemon holds worker.lock (or lock unavailable)")?;
        Ok(Self {
            _file: file,
            dir: fs::canonicalize(dir)?,
            session: NEXT_LOCK_SESSION.fetch_add(1, Ordering::Relaxed),
            recovered: Cell::new(false),
            dispatch_failed: Cell::new(false),
        })
    }
}
static NEXT_LOCK_SESSION: AtomicU64 = AtomicU64::new(1);

pub struct Store {
    conn: Connection,
    dir: PathBuf,
}
impl Store {
    pub fn open(dir: &Path) -> Result<Self> {
        ensure!(dir.is_absolute(), "state directory must be absolute");
        private_dir(dir)?;
        for name in [
            "registry.sqlite3",
            "registry.sqlite3-journal",
            "registry.sqlite3-wal",
            "registry.sqlite3-shm",
        ] {
            let path = dir.join(name);
            check_file(&path)?;
            if path.exists() {
                fs::set_permissions(path, fs::Permissions::from_mode(0o600))?;
            }
        }
        let _file = private_file(&dir.join("registry.sqlite3"))?;
        let mut conn = Connection::open(dir.join("registry.sqlite3"))?;
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.execute_batch("PRAGMA foreign_keys=ON; PRAGMA synchronous=FULL;")?;
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .context("cannot begin registry initialization; database contention is retryable")?;
        let version: i64 = tx.query_row("PRAGMA user_version", [], |row| row.get(0))?;
        ensure!(
            (0..=2).contains(&version),
            "unsupported registry schema version {version}"
        );
        if version == 0 {
            let tables: i64 = tx.query_row("SELECT count(*) FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'", [], |r| r.get(0))?;
            ensure!(
                tables == 0,
                "unversioned nonempty registry; refusing migration"
            );
            tx.execute_batch("CREATE TABLE watches (
                id TEXT PRIMARY KEY, repo_key TEXT NOT NULL, run_id TEXT NOT NULL, attempt TEXT NOT NULL,
                revision INTEGER NOT NULL, state TEXT NOT NULL, next_poll INTEGER, record TEXT NOT NULL,
                UNIQUE(repo_key, run_id, attempt));
                CREATE TABLE deliveries (
                id TEXT PRIMARY KEY, watch_id TEXT NOT NULL UNIQUE REFERENCES watches(id),
                revision INTEGER NOT NULL, state TEXT NOT NULL, record TEXT NOT NULL);
                CREATE TABLE events (
                watch_id TEXT NOT NULL REFERENCES watches(id), revision INTEGER NOT NULL,
                at INTEGER NOT NULL, event TEXT NOT NULL, PRIMARY KEY(watch_id, revision));
                CREATE TABLE worker (id INTEGER PRIMARY KEY CHECK(id=1), heartbeat INTEGER NOT NULL);
                PRAGMA user_version=1;")?;
        }
        if version <= 1 {
            tx.execute_batch(
                "CREATE TABLE delivery_events (
                delivery_id TEXT NOT NULL REFERENCES deliveries(id), revision INTEGER NOT NULL,
                at INTEGER NOT NULL, record TEXT NOT NULL, PRIMARY KEY(delivery_id, revision));",
            )?;
            let deliveries = {
                let mut stmt = tx.prepare("SELECT record FROM deliveries")?;
                let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
                rows.map(|r| Ok(serde_json::from_str::<Delivery>(&r?)?))
                    .collect::<Result<Vec<_>>>()?
            };
            for delivery in deliveries {
                insert_delivery_event(
                    &tx,
                    &delivery,
                    DeliveryEvent::MigratedSnapshot,
                    None,
                    false,
                )?;
            }
            tx.execute_batch("PRAGMA user_version=2;")?;
        }
        tx.commit()
            .context("registry initialization commit failed; outcome may be uncertain")?;
        Ok(Self {
            conn,
            dir: fs::canonicalize(dir)?,
        })
    }

    pub fn register(&mut self, registration: Registration, now: i64) -> Result<Watch> {
        registration.validate()?;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .context("cannot begin registration; database contention is retryable")?;
        let existing: Option<String> = tx
            .query_row(
                "SELECT record FROM watches WHERE repo_key=? AND run_id=? AND attempt=?",
                params![
                    registration.repo.to_ascii_lowercase(),
                    registration.run_id.to_string(),
                    registration.attempt.to_string()
                ],
                |r| r.get(0),
            )
            .optional()?;
        if let Some(json) = existing {
            let watch: Watch = serde_json::from_str(&json)?;
            ensure!(
                watch.registration.same_settings(&registration),
                "identity already registered with conflicting immutable settings"
            );
            tx.commit()?;
            return Ok(watch);
        }
        let id: String = tx.query_row("SELECT lower(hex(randomblob(16)))", [], |r| r.get(0))?;
        let watch = Watch {
            id,
            registration,
            revision: 0,
            state: WatchState::Watching,
            head_sha: None,
            conclusion: None,
            last_poll: None,
            next_poll: Some(now),
            polling_error: None,
            last_transition: now,
        };
        tx.execute(
            "INSERT INTO watches VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            params![
                watch.id,
                watch.registration.repo.to_ascii_lowercase(),
                watch.registration.run_id.to_string(),
                watch.registration.attempt.to_string(),
                watch.revision,
                "watching",
                watch.next_poll,
                serde_json::to_string(&watch)?
            ],
        )?;
        tx.execute(
            "INSERT INTO events VALUES (?, 0, ?, 'registered')",
            params![watch.id, now],
        )?;
        tx.commit().context("registration commit failed; outcome may be uncertain; identical registration is safe to retry")?;
        Ok(watch)
    }

    pub fn due(&self, now: i64) -> Result<Vec<Watch>> {
        let mut statement = self.conn.prepare("SELECT record FROM watches WHERE state='watching' AND next_poll<=? ORDER BY next_poll, id")?;
        let rows = statement.query_map([now], |r| r.get::<_, String>(0))?;
        rows.map(|r| Ok(serde_json::from_str(&r?)?)).collect()
    }

    /// Resume only polling errors on explicit daemon startup, retaining the
    /// previous diagnostic until a fresh observation replaces it. Never touch deliveries.
    pub fn restart_polling(&mut self, lock: &WorkerLock, now: i64) -> Result<()> {
        ensure!(
            lock.dir == self.dir,
            "worker lock belongs to another registry"
        );
        let watches = {
            let mut stmt = self
                .conn
                .prepare("SELECT record FROM watches WHERE state='blocked'")?;
            let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
            rows.map(|r| Ok(serde_json::from_str::<Watch>(&r?)?))
                .collect::<Result<Vec<_>>>()?
        };
        for old in watches {
            let mut new = old.clone();
            new.state = WatchState::Watching;
            new.next_poll = Some(now);
            self.save_watch(&old, new, None, now, "polling_restart")?;
        }
        Ok(())
    }

    pub fn heartbeat(&self, lock: &WorkerLock, now: i64) -> Result<()> {
        ensure!(
            lock.dir == self.dir,
            "worker lock belongs to another registry"
        );
        self.conn.execute("INSERT INTO worker VALUES (1, ?) ON CONFLICT(id) DO UPDATE SET heartbeat=excluded.heartbeat", [now])?;
        Ok(())
    }

    pub fn poll_error(
        &mut self,
        old: &Watch,
        message: &str,
        permanent: bool,
        now: i64,
    ) -> Result<()> {
        let mut new = old.clone();
        new.last_poll = Some(now);
        new.polling_error = Some(message.to_owned());
        new.state = if permanent {
            WatchState::Blocked
        } else {
            WatchState::Watching
        };
        new.next_poll = if permanent {
            None
        } else {
            Some(next_poll(now, old.registration.interval))
        };
        self.save_watch(old, new, None, now, "poll_error")
    }

    pub fn observe(&mut self, old: &Watch, run: &Run, decision: Decision, now: i64) -> Result<()> {
        ensure!(
            run.id == old.registration.run_id && run.run_attempt == old.registration.attempt,
            "pinned run/attempt identity mismatch"
        );
        let mut new = old.clone();
        new.head_sha = Some(run.head_sha.clone());
        new.conclusion = run.conclusion.clone();
        new.last_poll = Some(now);
        new.polling_error = None;
        let mut delivery = None;
        let event = match decision {
            Decision::Running { .. } => {
                new.next_poll = Some(next_poll(now, old.registration.interval));
                "poll_running"
            }
            Decision::NoAction { .. } => {
                new.state = WatchState::NoAction;
                new.next_poll = None;
                "completed_no_action"
            }
            Decision::HandOff(payload) => {
                ensure!(
                    payload.run_id == run.id
                        && payload.run_attempt == run.run_attempt
                        && payload.repo == old.registration.repo
                        && payload.head_sha == run.head_sha,
                    "payload identity mismatch"
                );
                new.state = WatchState::Actionable;
                new.next_poll = None;
                let id: String =
                    self.conn
                        .query_row("SELECT lower(hex(randomblob(16)))", [], |r| r.get(0))?;
                delivery = Some(Delivery {
                    input: DeliveryInput {
                        delivery_id: id,
                        payload: payload.to_line(),
                        command: old.registration.command.clone(),
                        cwd: old.registration.cwd.clone(),
                        timeout: old.registration.timeout,
                    },
                    watch_id: old.id.clone(),
                    revision: 0,
                    state: DeliveryState::Pending,
                    dispatch_count: 0,
                    execution: None,
                    error: None,
                    last_transition: now,
                });
                "completed_pending"
            }
        };
        self.save_watch(old, new, delivery, now, event)
    }

    fn save_watch(
        &mut self,
        old: &Watch,
        mut new: Watch,
        delivery: Option<Delivery>,
        now: i64,
        event: &str,
    ) -> Result<()> {
        new.revision = old
            .revision
            .checked_add(1)
            .context("watch revision exhausted")?;
        new.last_transition = now;
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .context("cannot begin watch transition; database contention is retryable")?;
        let state = serde_json::to_value(new.state)?
            .as_str()
            .context("invalid state")?
            .to_owned();
        let changed = tx.execute("UPDATE watches SET revision=?, state=?, next_poll=?, record=? WHERE id=? AND revision=? AND state IN ('watching', 'blocked')",
            params![new.revision, state, new.next_poll, serde_json::to_string(&new)?, old.id, old.revision])?;
        ensure!(changed == 1, "stale watch transition rejected");
        if let Some(delivery) = delivery {
            tx.execute(
                "INSERT INTO deliveries VALUES (?, ?, 0, 'pending', ?)",
                params![
                    delivery.input.delivery_id,
                    old.id,
                    serde_json::to_string(&delivery)?
                ],
            )?;
            insert_delivery_event(&tx, &delivery, DeliveryEvent::Pending, None, false)?;
        }
        tx.execute(
            "INSERT INTO events VALUES (?, ?, ?, ?)",
            params![old.id, new.revision, now, event],
        )?;
        tx.commit()
            .context("watch transition commit failed; outcome may be uncertain; stop worker")?;
        Ok(())
    }

    /// Internal delivery read seam for the next stage; never printed by status.
    /// Selection alone is NOT dispatch authorization.
    pub fn delivery(&self, id: &str) -> Result<Delivery> {
        let record: String = self
            .conn
            .query_row("SELECT record FROM deliveries WHERE id=?", [id], |r| {
                r.get(0)
            })
            .optional()?
            .context("delivery not found")?;
        Ok(serde_json::from_str(&record)?)
    }

    fn check_dispatch_lock(&self, lock: &WorkerLock) -> Result<()> {
        ensure!(
            lock.dir == self.dir,
            "worker lock belongs to another registry"
        );
        ensure!(
            !lock.dispatch_failed.get(),
            "dispatch halted after an error; stop daemon and recover under a new lock"
        );
        Ok(())
    }

    /// Exactly once per acquired lock, before selecting/claiming any delivery.
    /// An intent is ambiguous even if the crash preceded spawn. Pending is untouched.
    pub fn recover_dispatches(&mut self, lock: &WorkerLock, now: i64) -> Result<usize> {
        self.check_dispatch_lock(lock)?;
        ensure!(
            !lock.recovered.get(),
            "dispatch startup recovery already ran for this lock"
        );
        let result = (|| {
            let tx = self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let intents = {
                let mut stmt =
                    tx.prepare("SELECT record FROM deliveries WHERE state='dispatch_intent'")?;
                let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
                rows.map(|r| Ok(serde_json::from_str::<Delivery>(&r?)?))
                    .collect::<Result<Vec<_>>>()?
            };
            let count = intents.len();
            for old in intents {
                let mut new = old.clone();
                new.state = DeliveryState::NeedsReview;
                new.execution = Some(RunnerResult {
                    outcome: RunnerOutcome::OutcomeUnknown,
                    stdin_complete: false,
                    exit_code: None,
                    signal: None,
                    timed_out: false,
                });
                new.error = outcome_error(&RunnerOutcome::OutcomeUnknown).map(str::to_owned);
                update_delivery(
                    &tx,
                    &old,
                    new,
                    now,
                    DeliveryEvent::StartupUnknown,
                    None,
                    false,
                )?;
            }
            tx.commit()
                .context("startup recovery commit failed; outcome may be uncertain; stop daemon")?;
            Ok(count)
        })();
        if result.is_ok() {
            lock.recovered.set(true);
        } else {
            lock.dispatch_failed.set(true);
        }
        result
    }

    /// One bounded selection for the execution lane. Still not authorization.
    pub fn next_pending_delivery(&self) -> Result<Option<Delivery>> {
        let record: Option<String> = self
            .conn
            .query_row(
                "SELECT record FROM deliveries WHERE state='pending' ORDER BY rowid LIMIT 1",
                [],
                |r| r.get(0),
            )
            .optional()?;
        record
            .map(|json| Ok(serde_json::from_str(&json)?))
            .transpose()
    }

    /// Snapshot selection only; does not authorize a spawn or increment count.
    pub fn pending_deliveries(&self) -> Result<Vec<Delivery>> {
        let mut stmt = self
            .conn
            .prepare("SELECT record FROM deliveries WHERE state='pending' ORDER BY rowid")?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
        rows.map(|r| Ok(serde_json::from_str(&r?)?)).collect()
    }

    /// A returned ticket proves intent and count committed. Any error means no
    /// spawn; transaction/ticket errors poison this lock's dispatch lane, even
    /// across Store reopen. Startup/lock preconditions must also be satisfied.
    pub fn claim_delivery(
        &mut self,
        lock: &WorkerLock,
        id: &str,
        expected_revision: i64,
        now: i64,
    ) -> Result<DispatchTicket> {
        self.check_dispatch_lock(lock)?;
        ensure!(
            lock.recovered.get(),
            "startup dispatch recovery must run before claiming"
        );
        let result = (|| {
            let tx = self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let old = read_delivery(&tx, id, expected_revision)?;
            ensure!(
                old.state == DeliveryState::Pending,
                "only pending delivery can be claimed"
            );
            let mut new = old.clone();
            new.state = DeliveryState::DispatchIntent;
            new.dispatch_count = old
                .dispatch_count
                .checked_add(1)
                .context("dispatch count exhausted")?;
            let new = update_delivery(
                &tx,
                &old,
                new,
                now,
                DeliveryEvent::DispatchIntent,
                None,
                false,
            )?;
            tx.commit().context("dispatch intent commit failed; outcome may be uncertain; do not spawn; stop daemon")?;
            Ok(DispatchTicket {
                input: new.input,
                revision: new.revision,
                dispatch_count: new.dispatch_count,
                dir: self.dir.clone(),
                lock_session: lock.session,
                process: std::process::id(),
            })
        })();
        if result.is_err() {
            lock.dispatch_failed.set(true);
        }
        result
    }

    /// Only after the runner has finished stdin/execution/reaping. Failed writes
    /// leave intent in place and poison dispatch; never infer or retry success.
    pub fn complete_dispatch(
        &mut self,
        lock: &WorkerLock,
        ticket: &DispatchTicket,
        result: RunnerResult,
        now: i64,
    ) -> Result<Delivery> {
        self.finish_dispatch(
            lock,
            ticket,
            result.normalized(),
            now,
            DeliveryEvent::Completed,
        )
    }

    /// Caller guarantees the input was NEVER submitted to a runner/spawn. Use
    /// complete_dispatch(Interrupted/OutcomeUnknown) if a child may have started.
    /// Cancellation does not requeue: even proven not-started requires explicit retry.
    pub fn cancel_unstarted_dispatch(
        &mut self,
        lock: &WorkerLock,
        ticket: &DispatchTicket,
        now: i64,
    ) -> Result<Delivery> {
        self.finish_dispatch(
            lock,
            ticket,
            RunnerResult {
                outcome: RunnerOutcome::NotStarted,
                stdin_complete: false,
                exit_code: None,
                signal: None,
                timed_out: false,
            },
            now,
            DeliveryEvent::CancelledNotStarted,
        )
    }

    fn finish_dispatch(
        &mut self,
        lock: &WorkerLock,
        ticket: &DispatchTicket,
        result: RunnerResult,
        now: i64,
        event: DeliveryEvent,
    ) -> Result<Delivery> {
        self.check_dispatch_lock(lock)?;
        ensure!(
            lock.recovered.get(),
            "startup dispatch recovery must run before completing"
        );
        let response = (|| {
            ensure!(
                ticket.dir == self.dir
                    && ticket.lock_session == lock.session
                    && ticket.process == std::process::id(),
                "dispatch ticket belongs to another registry or lock session"
            );
            let tx = self
                .conn
                .transaction_with_behavior(TransactionBehavior::Immediate)?;
            let old = read_delivery(&tx, &ticket.input.delivery_id, ticket.revision)?;
            ensure!(
                old.state == DeliveryState::DispatchIntent
                    && old.dispatch_count == ticket.dispatch_count
                    && old.input == ticket.input,
                "dispatch ticket no longer owns active intent"
            );
            let mut new = old.clone();
            new.state = if result.outcome == RunnerOutcome::CommandSucceeded {
                DeliveryState::CommandSucceeded
            } else {
                DeliveryState::NeedsReview
            };
            new.error = outcome_error(&result.outcome).map(str::to_owned);
            new.execution = Some(result);
            let new = update_delivery(&tx, &old, new, now, event, None, false)?;
            tx.commit().context("dispatch outcome commit failed; outcome may be uncertain; stop dispatch; leave intent for review")?;
            Ok(new)
        })();
        if response.is_err() {
            lock.dispatch_failed.set(true);
        }
        response
    }

    /// CLI-only transactional authorization: state/revision fencing rejects an
    /// active DispatchIntent even while daemon runs, without taking its OS lock.
    /// A later daemon claim can consume this single authorization exactly once.
    pub fn retry_delivery(
        &mut self,
        id: &str,
        expected_revision: i64,
        accept_duplicate_risk: bool,
        reason: Option<&str>,
        now: i64,
    ) -> Result<Delivery> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let old = read_delivery(&tx, id, expected_revision)?;
        old.validate_retry(accept_duplicate_risk, reason)?;
        let mut new = old.clone();
        new.state = DeliveryState::Pending;
        // Preserve prior result/error for status and audit until new facts exist.
        let new = update_delivery(
            &tx,
            &old,
            new,
            now,
            DeliveryEvent::RetryAuthorized,
            reason,
            accept_duplicate_risk,
        )?;
        tx.commit().context(
            "retry commit failed; outcome may be uncertain; reread status before another request",
        )?;
        Ok(new)
    }

    pub fn resolve_delivery(
        &mut self,
        id: &str,
        expected_revision: i64,
        handled: bool,
        reason: &str,
        now: i64,
    ) -> Result<Delivery> {
        ensure!(handled, "resolution requires --handled");
        ensure!(
            !reason.trim().is_empty(),
            "resolution requires a nonempty --reason"
        );
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let old = read_delivery(&tx, id, expected_revision)?;
        ensure!(
            old.state == DeliveryState::NeedsReview,
            "only needs_review can be resolved; active, pending and terminal work is rejected"
        );
        let mut new = old.clone();
        new.state = DeliveryState::ResolvedHandled;
        let new = update_delivery(
            &tx,
            &old,
            new,
            now,
            DeliveryEvent::ResolvedHandled,
            Some(reason),
            false,
        )?;
        tx.commit().context(
            "resolve commit failed; outcome may be uncertain; reread status before another request",
        )?;
        Ok(new)
    }

    pub fn delivery_history(&self, id: &str) -> Result<Vec<DeliveryAudit>> {
        self.delivery(id)?;
        let mut stmt = self
            .conn
            .prepare("SELECT record FROM delivery_events WHERE delivery_id=? ORDER BY revision")?;
        let rows = stmt.query_map([id], |r| r.get::<_, String>(0))?;
        rows.map(|r| Ok(serde_json::from_str(&r?)?)).collect()
    }

    pub fn status(&self, watch_id: Option<&str>, delivery_id: Option<&str>) -> Result<Status> {
        let mut stmt = self.conn.prepare(
            "SELECT w.record, d.record FROM watches w LEFT JOIN deliveries d ON d.watch_id=w.id
            WHERE (?1 IS NULL OR w.id=?1) AND (?2 IS NULL OR d.id=?2) ORDER BY w.id",
        )?;
        let rows = stmt.query_map(params![watch_id, delivery_id], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
        })?;
        let mut watches = Vec::new();
        for row in rows {
            let (watch, delivery) = row?;
            let w: Watch = serde_json::from_str(&watch)?;
            let d: Option<Delivery> = delivery
                .map(|json| serde_json::from_str(&json))
                .transpose()?;
            let recovery_action = match (&w.state, d.as_ref().map(|d| d.state)) {
                (_, Some(DeliveryState::Pending)) => {
                    "queued for an explicitly running daemon; do not retry while pending"
                }
                (_, Some(DeliveryState::DispatchIntent)) => {
                    "active intent; retry/resolve rejected; explicit daemon restart holds unresolved work for review"
                }
                (_, Some(DeliveryState::NeedsReview))
                    if d.as_ref()
                        .and_then(|d| d.execution.as_ref())
                        .is_some_and(|r| r.outcome == RunnerOutcome::NotStarted) =>
                {
                    "retry --delivery ID or resolve --delivery ID --handled --reason TEXT"
                }
                (_, Some(DeliveryState::NeedsReview)) => {
                    "inspect first; retry --delivery ID --accept-duplicate-risk --reason TEXT or resolve --delivery ID --handled --reason TEXT; previous child may still run"
                }
                (WatchState::Blocked, _) => {
                    "fix GitHub credentials/access and explicitly restart daemon"
                }
                _ => "none",
            };
            watches.push(WatchStatus {
                watch_id: w.id,
                host: "github.com",
                repo: w.registration.repo,
                run_id: w.registration.run_id,
                run_attempt: w.registration.attempt,
                state: w.state,
                revision: w.revision,
                head_sha: w.head_sha,
                conclusion: w.conclusion,
                last_poll: w.last_poll,
                next_poll: w.next_poll,
                polling_error: w.polling_error,
                last_transition: w.last_transition,
                delivery: d.map(|d| DeliveryStatus {
                    delivery_id: d.input.delivery_id,
                    revision: d.revision,
                    state: d.state,
                    dispatch_count: d.dispatch_count,
                    execution: d.execution,
                    error: d.error,
                    last_transition: d.last_transition,
                }),
                recovery_action,
            });
        }
        ensure!(
            (watch_id.is_none() && delivery_id.is_none()) || !watches.is_empty(),
            "requested watch/delivery not found"
        );
        let heartbeat_at: Option<i64> = self
            .conn
            .query_row("SELECT heartbeat FROM worker WHERE id=1", [], |r| r.get(0))
            .optional()?;
        Ok(Status {
            schema_version: 1,
            worker_lock_held: lock_held(&self.dir)?,
            heartbeat_at,
            heartbeat_age_seconds: heartbeat_at.map(|at| {
                let now = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs()
                    .min(i64::MAX as u64) as i64;
                now.saturating_sub(at).max(0) as u64
            }),
            diagnostic_note: "Lock and heartbeat are diagnostics, not proof of daemon health. Local command success is not recipient acknowledgement.",
            watches,
        })
    }
}

fn next_poll(now: i64, interval: u64) -> i64 {
    now.saturating_add(interval as i64)
}

pub fn empty_status() -> Status {
    Status {
        schema_version: 1,
        worker_lock_held: false,
        heartbeat_at: None,
        heartbeat_age_seconds: None,
        diagnostic_note: "No registry; registration does not start monitoring.",
        watches: Vec::new(),
    }
}

fn lock_held(dir: &Path) -> Result<bool> {
    let path = dir.join("worker.lock");
    check_file(&path)?;
    if !path.exists() {
        return Ok(false);
    }
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_CLOEXEC)
        .open(path)?;
    match file.try_lock_exclusive() {
        Ok(()) => {
            FileExt::unlock(&file)?;
            Ok(false)
        }
        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => Ok(true),
        Err(e) => Err(e.into()),
    }
}
