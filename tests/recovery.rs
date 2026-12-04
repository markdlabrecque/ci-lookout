//! Pure policy plus focused real-SQLite integration. No runner/child command
//! executes: the only subprocess is a pipe-barrier helper killed after intent.
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::{Arc, Barrier};

use ci_lookout::registry::*;
use ci_lookout::{Run, decide};
use tempfile::TempDir;

fn result(outcome: RunnerOutcome) -> RunnerResult {
    RunnerResult {
        stdin_complete: outcome == RunnerOutcome::CommandSucceeded,
        exit_code: if outcome == RunnerOutcome::CommandSucceeded {
            Some(0)
        } else {
            None
        },
        signal: None,
        timed_out: outcome == RunnerOutcome::TimedOut,
        outcome,
    }
}
fn pure_delivery(state: DeliveryState, outcome: RunnerOutcome) -> Delivery {
    Delivery {
        input: DeliveryInput {
            delivery_id: "id".into(),
            payload: "{}\n".into(),
            command: "inert-never-executed".into(),
            cwd: "/".into(),
            timeout: 60,
        },
        watch_id: "watch".into(),
        revision: 0,
        state,
        dispatch_count: 1,
        execution: Some(result(outcome)),
        error: None,
        last_transition: 0,
    }
}
struct Harness {
    dir: TempDir,
    store: Store,
    lock: WorkerLock,
}
impl Harness {
    fn new() -> Self {
        let dir = TempDir::new().unwrap();
        let lock = WorkerLock::acquire(dir.path()).unwrap();
        let mut store = Store::open(dir.path()).unwrap();
        store.recover_dispatches(&lock, 1).unwrap();
        Self { dir, store, lock }
    }
    fn queue(&mut self, run_id: u64) -> Delivery {
        queue(&mut self.store, run_id)
    }
}
fn queue(store: &mut Store, run_id: u64) -> Delivery {
    queue_attempt(store, run_id, 1)
}
fn queue_attempt(store: &mut Store, run_id: u64, attempt: u64) -> Delivery {
    let mut run: Run = serde_json::from_str(
        &fs::read_to_string(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/run_failure.json"),
        )
        .unwrap(),
    )
    .unwrap();
    run.id = run_id;
    run.run_attempt = attempt;
    let registration = Registration {
        repo: "markdlabrecque/ci-lookout".into(),
        run_id,
        attempt: run.run_attempt,
        command: "inert-never-executed".into(),
        cwd: "/".into(),
        interval: 30,
        timeout: 60,
    };
    let watch = store.register(registration, 1).unwrap();
    let decision =
        decide::<std::convert::Infallible>("markdlabrecque/ci-lookout", &run, || Ok(Vec::new()))
            .unwrap();
    store.observe(&watch, &run, decision, 2).unwrap();
    let status = store.status(Some(&watch.id), None).unwrap();
    store
        .delivery(&status.watches[0].delivery.as_ref().unwrap().delivery_id)
        .unwrap()
}
fn claim(h: &mut Harness, d: &Delivery) -> DispatchTicket {
    h.store
        .claim_delivery(&h.lock, &d.input.delivery_id, d.revision, 3)
        .unwrap()
}

#[test]
fn pure_result_and_manual_recovery_policy() {
    let mut incomplete = result(RunnerOutcome::CommandSucceeded);
    incomplete.stdin_complete = false;
    assert_eq!(incomplete.normalized().outcome, RunnerOutcome::StdinError);
    let mut unwaited = result(RunnerOutcome::CommandSucceeded);
    unwaited.exit_code = None;
    assert_eq!(unwaited.normalized().outcome, RunnerOutcome::WaitError);
    let mut impossible = result(RunnerOutcome::NotStarted);
    impossible.exit_code = Some(0);
    assert_eq!(
        impossible.normalized().outcome,
        RunnerOutcome::OutcomeUnknown
    );
    let mut timed = result(RunnerOutcome::CommandSucceeded);
    timed.timed_out = true;
    assert_eq!(timed.normalized().outcome, RunnerOutcome::TimedOut);
    for cause in [RunnerOutcome::Interrupted, RunnerOutcome::StdinError] {
        let mut facts = result(cause.clone());
        facts.signal = Some(libc::SIGTERM);
        assert_eq!(
            facts.normalized().outcome,
            cause,
            "cleanup signal must not replace primary cause"
        );
    }
    assert_eq!(
        result(RunnerOutcome::CommandSucceeded).normalized().outcome,
        RunnerOutcome::CommandSucceeded
    );
    for outcome in [
        RunnerOutcome::OutcomeUnknown,
        RunnerOutcome::TimedOut,
        RunnerOutcome::StdinError,
        RunnerOutcome::Nonzero { exit_code: 1 },
        RunnerOutcome::Interrupted,
        RunnerOutcome::WaitError,
    ] {
        let delivery = pure_delivery(DeliveryState::NeedsReview, outcome);
        assert!(delivery.validate_retry(false, None).is_err());
        assert!(delivery.validate_retry(true, None).is_err());
        assert!(delivery.validate_retry(true, Some("  ")).is_err());
        assert!(
            delivery
                .validate_retry(true, Some("inspected recipient"))
                .is_ok()
        );
    }
    let delivery = pure_delivery(DeliveryState::NeedsReview, RunnerOutcome::NotStarted);
    assert!(delivery.validate_retry(false, None).is_ok());
    assert!(delivery.validate_retry(true, None).is_err());
    for state in [
        DeliveryState::Pending,
        DeliveryState::DispatchIntent,
        DeliveryState::CommandSucceeded,
        DeliveryState::ResolvedHandled,
    ] {
        assert!(
            pure_delivery(state, RunnerOutcome::NotStarted)
                .validate_retry(true, Some("inspection"))
                .is_err()
        );
    }
}

#[test]
fn sqlite_claim_complete_retry_preserves_input_and_audit_then_suppresses_terminal() {
    let mut h = Harness::new();
    let pending = h.queue(101);
    assert_eq!(
        h.store
            .delivery_history(&pending.input.delivery_id)
            .unwrap()[0]
            .event,
        DeliveryEvent::Pending
    );
    let ticket = claim(&mut h, &pending);
    assert_eq!(ticket.input(), &pending.input);
    assert_eq!(ticket.dispatch_count(), 1);
    let mut incomplete = result(RunnerOutcome::CommandSucceeded);
    incomplete.stdin_complete = false;
    let review = h
        .store
        .complete_dispatch(&h.lock, &ticket, incomplete, 4)
        .unwrap();
    assert_eq!(review.state, DeliveryState::NeedsReview);
    assert_eq!(
        review.execution.as_ref().unwrap().outcome,
        RunnerOutcome::StdinError
    );
    let retried = h
        .store
        .retry_delivery(
            &review.input.delivery_id,
            review.revision,
            true,
            Some("checked effects; retry approved"),
            5,
        )
        .unwrap();
    assert_eq!(retried.input, pending.input);
    assert_eq!(retried.execution, review.execution);
    let next_ticket = claim(&mut h, &retried);
    assert_eq!(next_ticket.dispatch_count(), 2);
    let done = h
        .store
        .complete_dispatch(
            &h.lock,
            &next_ticket,
            result(RunnerOutcome::CommandSucceeded),
            6,
        )
        .unwrap();
    assert_eq!(done.state, DeliveryState::CommandSucceeded);
    assert!(
        h.store
            .retry_delivery(&done.input.delivery_id, done.revision, true, Some("no"), 7)
            .is_err()
    );
    assert!(
        h.store
            .resolve_delivery(&done.input.delivery_id, done.revision, true, "no", 7)
            .is_err()
    );
    assert!(h.store.pending_deliveries().unwrap().is_empty());
    let history = h.store.delivery_history(&done.input.delivery_id).unwrap();
    assert_eq!(history.len(), 6);
    assert_eq!(history[3].event, DeliveryEvent::RetryAuthorized);
    assert_eq!(
        history[3].reason.as_deref(),
        Some("checked effects; retry approved")
    );
    assert!(history[3].accepted_duplicate_risk);
    assert_eq!(
        history[2].execution.as_ref().unwrap().outcome,
        RunnerOutcome::StdinError
    );
    drop(h.store);
    let mut reopened = Store::open(h.dir.path()).unwrap();
    assert_eq!(
        reopened.delivery(&done.input.delivery_id).unwrap().input,
        pending.input
    );
    let watch = reopened.status(None, None).unwrap().watches.remove(0);
    let registered = reopened
        .register(
            Registration {
                repo: watch.repo,
                run_id: watch.run_id,
                attempt: watch.run_attempt,
                command: pending.input.command,
                cwd: pending.input.cwd,
                interval: 30,
                timeout: 60,
            },
            8,
        )
        .unwrap();
    assert_eq!(registered.id, pending.watch_id);
    assert_eq!(
        reopened.delivery(&done.input.delivery_id).unwrap().state,
        DeliveryState::CommandSucceeded
    );
}

#[test]
fn github_rerun_is_a_new_delivery_and_does_not_replace_saved_payload() {
    let mut h = Harness::new();
    let first = h.queue(111);
    let rerun = queue_attempt(&mut h.store, 111, 2);
    assert_ne!(first.input.delivery_id, rerun.input.delivery_id);
    assert_ne!(first.watch_id, rerun.watch_id);
    assert_eq!(
        h.store.delivery(&first.input.delivery_id).unwrap().input,
        first.input
    );
    let payload: serde_json::Value = serde_json::from_str(&rerun.input.payload).unwrap();
    assert_eq!(payload["run_attempt"], 2);
}

#[test]
fn active_intent_rejects_cli_requests_cancel_requires_manual_retry_and_handled_is_distinct() {
    let mut h = Harness::new();
    let d = h.queue(102);
    let ticket = claim(&mut h, &d);
    let id = &d.input.delivery_id;
    assert!(
        h.store
            .retry_delivery(id, ticket.revision(), true, Some("unsafe"), 4)
            .is_err()
    );
    assert!(
        h.store
            .resolve_delivery(id, ticket.revision(), true, "unsafe", 4)
            .is_err()
    );
    assert!(h.store.recover_dispatches(&h.lock, 4).is_err());
    let cancelled = h
        .store
        .cancel_unstarted_dispatch(&h.lock, &ticket, 5)
        .unwrap();
    assert_eq!(
        cancelled.execution.as_ref().unwrap().outcome,
        RunnerOutcome::NotStarted
    );
    assert!(h.store.pending_deliveries().unwrap().is_empty());
    let queued = h
        .store
        .retry_delivery(id, cancelled.revision, false, None, 6)
        .unwrap();
    let ticket = claim(&mut h, &queued);
    let review = h
        .store
        .complete_dispatch(&h.lock, &ticket, result(RunnerOutcome::TimedOut), 7)
        .unwrap();
    assert!(
        h.store
            .resolve_delivery(id, review.revision, false, "checked", 8)
            .is_err()
    );
    assert!(
        h.store
            .resolve_delivery(id, review.revision, true, "  ", 8)
            .is_err()
    );
    let resolved = h
        .store
        .resolve_delivery(
            id,
            review.revision,
            true,
            "recipient inspected and handled",
            9,
        )
        .unwrap();
    assert_eq!(resolved.state, DeliveryState::ResolvedHandled);
    assert_eq!(
        resolved.execution.as_ref().unwrap().outcome,
        RunnerOutcome::TimedOut
    );
    assert!(
        h.store
            .retry_delivery(id, resolved.revision, true, Some("no"), 10)
            .is_err()
    );
    let history = h.store.delivery_history(id).unwrap();
    assert_eq!(
        history.last().unwrap().event,
        DeliveryEvent::ResolvedHandled
    );
    assert_eq!(
        history.last().unwrap().reason.as_deref(),
        Some("recipient inspected and handled")
    );
    assert!(
        history
            .iter()
            .any(|e| e.event == DeliveryEvent::CancelledNotStarted)
    );
}

#[test]
fn concurrent_retry_connections_authorize_one_dispatch_without_stealing_live_work() {
    let mut h = Harness::new();
    let d = h.queue(103);
    let ticket = claim(&mut h, &d);
    let review = h
        .store
        .cancel_unstarted_dispatch(&h.lock, &ticket, 4)
        .unwrap();
    let barrier = Arc::new(Barrier::new(3));
    let threads: Vec<_> = (0..2)
        .map(|_| {
            let path = h.dir.path().to_owned();
            let barrier = barrier.clone();
            let id = d.input.delivery_id.clone();
            let revision = review.revision;
            std::thread::spawn(move || {
                let mut store = Store::open(&path).unwrap();
                barrier.wait();
                store.retry_delivery(&id, revision, false, None, 5).is_ok()
            })
        })
        .collect();
    barrier.wait();
    let accepted = threads
        .into_iter()
        .map(|t| t.join().unwrap())
        .filter(|accepted| *accepted)
        .count();
    assert_eq!(accepted, 1);
    let pending = h.store.delivery(&d.input.delivery_id).unwrap();
    assert_eq!(pending.dispatch_count, 1);
    assert_eq!(pending.state, DeliveryState::Pending);
    let ticket = claim(&mut h, &pending);
    assert_eq!(ticket.dispatch_count(), 2);
    assert!(
        h.store
            .retry_delivery(&d.input.delivery_id, review.revision, false, None, 6)
            .is_err()
    );
    assert_eq!(
        h.store
            .delivery_history(&d.input.delivery_id)
            .unwrap()
            .iter()
            .filter(|e| e.event == DeliveryEvent::RetryAuthorized)
            .count(),
        1
    );
}

fn inject_commit_failure(dir: &Path, event: &str) {
    let conn = rusqlite::Connection::open(dir.join("registry.sqlite3")).unwrap();
    conn.execute_batch(&format!("CREATE TABLE absent_parent(id INTEGER PRIMARY KEY);
        CREATE TABLE fail_commit(id INTEGER REFERENCES absent_parent(id) DEFERRABLE INITIALLY DEFERRED);
        CREATE TRIGGER fail_delivery_commit AFTER INSERT ON delivery_events
        WHEN json_extract(NEW.record, '$.event')='{event}' BEGIN INSERT INTO fail_commit VALUES (99); END;")).unwrap();
}
fn remove_commit_failure(dir: &Path) {
    rusqlite::Connection::open(dir.join("registry.sqlite3"))
        .unwrap()
        .execute_batch("DROP TRIGGER fail_delivery_commit;")
        .unwrap();
}

#[test]
fn failed_intent_commit_returns_no_ticket_and_halts_the_lock_session_across_store_reopen() {
    let mut h = Harness::new();
    let d = h.queue(104);
    inject_commit_failure(h.dir.path(), "dispatch_intent");
    assert!(
        h.store
            .claim_delivery(&h.lock, &d.input.delivery_id, d.revision, 3)
            .is_err()
    );
    let stored = h.store.delivery(&d.input.delivery_id).unwrap();
    assert_eq!(stored.state, DeliveryState::Pending);
    assert_eq!(stored.dispatch_count, 0);
    assert_eq!(
        h.store
            .delivery_history(&d.input.delivery_id)
            .unwrap()
            .len(),
        1
    );
    remove_commit_failure(h.dir.path());
    drop(h.store);
    h.store = Store::open(h.dir.path()).unwrap();
    assert!(
        h.store
            .claim_delivery(&h.lock, &d.input.delivery_id, d.revision, 4)
            .is_err()
    );
    drop(h.lock);
    h.lock = WorkerLock::acquire(h.dir.path()).unwrap();
    assert_eq!(h.store.recover_dispatches(&h.lock, 5).unwrap(), 0);
    let ticket = claim(&mut h, &d);
    assert_eq!(ticket.dispatch_count(), 1);
}

#[test]
fn failed_success_commit_leaves_ambiguous_intent_halts_new_dispatch_and_restart_never_retries() {
    let mut h = Harness::new();
    let d = h.queue(105);
    let other = h.queue(106);
    let ticket = claim(&mut h, &d);
    inject_commit_failure(h.dir.path(), "completed");
    assert!(
        h.store
            .complete_dispatch(&h.lock, &ticket, result(RunnerOutcome::CommandSucceeded), 4)
            .is_err()
    );
    assert_eq!(
        h.store.delivery(&d.input.delivery_id).unwrap().state,
        DeliveryState::DispatchIntent
    );
    assert_eq!(
        h.store
            .delivery_history(&d.input.delivery_id)
            .unwrap()
            .len(),
        2
    );
    assert!(
        h.store
            .claim_delivery(&h.lock, &other.input.delivery_id, other.revision, 5)
            .is_err()
    );
    remove_commit_failure(h.dir.path());
    drop(h.lock);
    h.lock = WorkerLock::acquire(h.dir.path()).unwrap();
    assert_eq!(h.store.recover_dispatches(&h.lock, 6).unwrap(), 1);
    let unknown = h.store.delivery(&d.input.delivery_id).unwrap();
    assert_eq!(unknown.state, DeliveryState::NeedsReview);
    assert_eq!(
        unknown.execution.as_ref().unwrap().outcome,
        RunnerOutcome::OutcomeUnknown
    );
    assert_eq!(unknown.dispatch_count, 1);
    assert_eq!(
        h.store.pending_deliveries().unwrap()[0].input.delivery_id,
        other.input.delivery_id
    );
    // The old in-memory ticket cannot complete under the new lock generation.
    assert!(
        h.store
            .complete_dispatch(&h.lock, &ticket, result(RunnerOutcome::CommandSucceeded), 7)
            .is_err()
    );
    assert_eq!(
        h.store.delivery(&d.input.delivery_id).unwrap().state,
        DeliveryState::NeedsReview
    );
}

#[test]
fn v1_registry_migration_retains_immutable_delivery_and_backfills_audit() {
    let mut h = Harness::new();
    let d = h.queue(107);
    drop(h.store);
    let conn = rusqlite::Connection::open(h.dir.path().join("registry.sqlite3")).unwrap();
    conn.execute_batch("DROP TABLE delivery_events; PRAGMA user_version=1;")
        .unwrap();
    drop(conn);
    let store = Store::open(h.dir.path()).unwrap();
    assert_eq!(store.delivery(&d.input.delivery_id).unwrap().input, d.input);
    let history = store.delivery_history(&d.input.delivery_id).unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].event, DeliveryEvent::MigratedSnapshot);
    let conn = rusqlite::Connection::open(h.dir.path().join("registry.sqlite3")).unwrap();
    assert_eq!(
        conn.query_row::<i64, _, _>("PRAGMA user_version", [], |r| r.get(0))
            .unwrap(),
        2
    );
}

#[test]
fn intent_death_helper() {
    let Some(dir) = std::env::var_os("LOOKOUT_INTENT_TEST_DIR") else {
        return;
    };
    let lock = WorkerLock::acquire(Path::new(&dir)).unwrap();
    let mut store = Store::open(Path::new(&dir)).unwrap();
    store.recover_dispatches(&lock, 10).unwrap();
    let id = std::env::var("LOOKOUT_INTENT_TEST_ID").unwrap();
    let d = store.delivery(&id).unwrap();
    let _ticket = store.claim_delivery(&lock, &id, d.revision, 11).unwrap();
    println!("INTENT_COMMITTED");
    std::io::stdout().flush().unwrap();
    let mut byte = [0];
    let _ = std::io::stdin().read_exact(&mut byte);
}

#[test]
fn actual_death_after_intent_is_unknown_and_pending_remains_eligible() {
    let mut h = Harness::new();
    let d = h.queue(108);
    let other = h.queue(109);
    drop(h.lock);
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "intent_death_helper", "--nocapture"])
        .env("LOOKOUT_INTENT_TEST_DIR", h.dir.path())
        .env("LOOKOUT_INTENT_TEST_ID", &d.input.delivery_id)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    assert!(lines.any(|line| line.unwrap().contains("INTENT_COMMITTED")));
    child.kill().unwrap();
    child.wait().unwrap();
    let lock = WorkerLock::acquire(h.dir.path()).unwrap();
    drop(h.store);
    let mut store = Store::open(h.dir.path()).unwrap();
    assert_eq!(store.recover_dispatches(&lock, 12).unwrap(), 1);
    let unknown = store.delivery(&d.input.delivery_id).unwrap();
    assert_eq!(unknown.state, DeliveryState::NeedsReview);
    assert_eq!(
        unknown.execution.as_ref().unwrap().outcome,
        RunnerOutcome::OutcomeUnknown
    );
    assert_eq!(unknown.input, d.input);
    assert_eq!(unknown.dispatch_count, 1);
    assert_eq!(store.pending_deliveries().unwrap()[0].input, other.input);
    assert!(
        store
            .retry_delivery(&d.input.delivery_id, unknown.revision, false, None, 13)
            .is_err()
    );
    let queued = store
        .retry_delivery(
            &d.input.delivery_id,
            unknown.revision,
            true,
            Some("manually checked old worker and recipient"),
            14,
        )
        .unwrap();
    let ticket = store
        .claim_delivery(&lock, &queued.input.delivery_id, queued.revision, 15)
        .unwrap();
    assert_eq!(ticket.input(), &d.input);
    assert_eq!(ticket.dispatch_count(), 2);
}

#[test]
fn recovery_cli_queues_offline_and_resolves_as_operator_not_command_success() {
    let mut h = Harness::new();
    let d = h.queue(110);
    let ticket = claim(&mut h, &d);
    let review = h
        .store
        .complete_dispatch(&h.lock, &ticket, result(RunnerOutcome::OutcomeUnknown), 4)
        .unwrap();
    let path = h.dir.path().to_owned();
    let cli = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_ci-lookout"))
            .arg("--state-dir")
            .arg(&path)
            .args(args)
            .env("PATH", "")
            .output()
            .unwrap()
    };
    let id = &d.input.delivery_id;
    assert_eq!(cli(&["retry", "--delivery", id]).status.code(), Some(2));
    assert_eq!(
        cli(&["retry", "--delivery", id, "--accept-duplicate-risk"])
            .status
            .code(),
        Some(2)
    );
    let accepted = cli(&[
        "retry",
        "--delivery",
        id,
        "--accept-duplicate-risk",
        "--reason",
        "checked-old-command",
    ]);
    assert!(accepted.status.success());
    assert!(
        String::from_utf8(accepted.stdout)
            .unwrap()
            .contains("not delivered")
    );
    assert!(
        String::from_utf8(accepted.stderr)
            .unwrap()
            .contains("may still be running")
    );
    let queued = h.store.delivery(id).unwrap();
    assert_eq!(queued.input, review.input);
    let ticket = claim(&mut h, &queued);
    h.store
        .complete_dispatch(&h.lock, &ticket, result(RunnerOutcome::TimedOut), 5)
        .unwrap();
    assert_eq!(
        cli(&["resolve", "--delivery", id, "--reason", "inspected"])
            .status
            .code(),
        Some(2)
    );
    assert_eq!(
        cli(&["resolve", "--delivery", id, "--handled", "--reason", " "])
            .status
            .code(),
        Some(2)
    );
    let resolved = cli(&[
        "resolve",
        "--delivery",
        id,
        "--handled",
        "--reason",
        "operator-secret-note",
    ]);
    assert!(resolved.status.success());
    assert!(
        String::from_utf8(resolved.stdout)
            .unwrap()
            .contains("resolved_handled")
    );
    let output = cli(&["status", "--delivery", id, "--json"]);
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(json["watches"][0]["delivery"]["state"], "resolved_handled");
    assert_eq!(
        json["watches"][0]["delivery"]["execution"]["outcome"]["kind"],
        "timed_out"
    );
    let text = String::from_utf8(output.stdout).unwrap();
    assert!(!text.contains("operator-secret-note"));
    assert!(!text.contains("inert-never-executed"));
}
