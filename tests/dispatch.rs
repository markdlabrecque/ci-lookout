//! Real SQLite/process wiring and crash windows. Only inert local children run.
//! Socket/stdio barriers select boundaries; watchdogs never assert elapsed time.
use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::{PermissionsExt, symlink};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use ci_lookout::daemon::Dispatcher;
use ci_lookout::polling::{PollError, PollSource, poll_once};
use ci_lookout::registry::*;
use ci_lookout::{Decision, Run, decide};

fn quote(text: &str) -> String {
    format!("'{}'", text.replace('\'', "'\\''"))
}
fn fixture() -> Run {
    serde_json::from_str(
        &fs::read_to_string(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/run_failure.json"),
        )
        .unwrap(),
    )
    .unwrap()
}
struct Harness {
    dir: tempfile::TempDir,
    listener: UnixListener,
}
impl Harness {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let listener = UnixListener::bind(dir.path().join("barrier")).unwrap();
        Self { dir, listener }
    }
    fn register(&self, mode: &str, complete: bool) -> Delivery {
        let mut store = Store::open(self.dir.path()).unwrap();
        let run = fixture();
        let watch = store
            .register(
                Registration {
                    repo: "markdlabrecque/ci-lookout".into(),
                    run_id: run.id,
                    attempt: run.run_attempt,
                    command: format!(
                        "LOOKOUT_HANDOFF_MODE={} exec {} --exact handoff_child --nocapture",
                        quote(mode),
                        quote(std::env::current_exe().unwrap().to_str().unwrap())
                    ),
                    cwd: self.dir.path().into(),
                    interval: 30,
                    timeout: if mode == "timeout" { 1 } else { 60 },
                },
                1,
            )
            .unwrap();
        if complete {
            store
                .observe(
                    &watch,
                    &run,
                    decide::<PollError>("markdlabrecque/ci-lookout", &run, || Ok(Vec::new()))
                        .unwrap(),
                    2,
                )
                .unwrap();
        }
        store.next_pending_delivery().unwrap().unwrap()
    }
    fn accept(&self) -> (UnixStream, serde_json::Value) {
        let mut event = libc::pollfd {
            fd: self.listener.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // Safety watchdog for a broken fixture, not synchronization by time.
        assert_eq!(unsafe { libc::poll(&mut event, 1, 10_000) }, 1);
        let (stream, _) = self.listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut line = String::new();
        BufReader::new(stream.try_clone().unwrap())
            .read_line(&mut line)
            .unwrap();
        (stream, serde_json::from_str(&line).unwrap())
    }
    fn start(&self, phase: &str, id: &str) -> Driver {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "dispatch_driver", "--nocapture"])
            .env("LOOKOUT_DRIVER_DIR", self.dir.path())
            .env("LOOKOUT_DRIVER_PHASE", phase)
            .env("LOOKOUT_DRIVER_ID", id)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        Driver { child, stdout }
    }
    fn daemon(&self) -> Child {
        let bin = self.dir.path().join("bin");
        fs::create_dir(&bin).unwrap();
        fs::write(bin.join("gh"), "#!/bin/sh\nexit 1\n").unwrap();
        fs::set_permissions(bin.join("gh"), fs::Permissions::from_mode(0o700)).unwrap();
        symlink("/bin/sh", bin.join("sh")).unwrap();
        Command::new(env!("CARGO_BIN_EXE_ci-lookout"))
            .arg("--state-dir")
            .arg(self.dir.path())
            .arg("daemon")
            .env("PATH", &bin)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap()
    }
    fn effects(&self) -> Vec<String> {
        fs::read_to_string(self.dir.path().join("side-effects"))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }
}
struct Driver {
    child: Child,
    stdout: BufReader<std::process::ChildStdout>,
}
impl Driver {
    fn boundary(&mut self) {
        let mut line = String::new();
        loop {
            line.clear();
            assert!(
                self.stdout.read_line(&mut line).unwrap() > 0,
                "driver exited before boundary"
            );
            if line.contains("DRIVER_BOUNDARY") {
                break;
            }
        }
    }
    fn kill(mut self) {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
    }
}
impl Drop for Driver {
    fn drop(&mut self) {
        if self.child.try_wait().unwrap().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}
fn driver_barrier() {
    println!("DRIVER_BOUNDARY");
    std::io::stdout().flush().unwrap();
    let mut byte = [0];
    let _ = std::io::stdin().read_exact(&mut byte);
}

#[test]
fn handoff_child() {
    let Ok(mode) = std::env::var("LOOKOUT_HANDOFF_MODE") else {
        return;
    };
    let mut bytes = Vec::new();
    std::io::stdin().read_to_end(&mut bytes).unwrap();
    let id = std::env::var("CI_LOOKOUT_DELIVERY_ID").unwrap();
    let observation = serde_json::json!({ "pid": std::process::id(), "delivery_id": id,
        "stdin": bytes, "cwd": std::env::current_dir().unwrap() });
    if mode == "before_effect" {
        let mut stream = UnixStream::connect("barrier").unwrap();
        writeln!(stream, "{observation}").unwrap();
        let mut byte = [0];
        let _ = stream.read_exact(&mut byte);
    }
    let mut effect = OpenOptions::new()
        .create(true)
        .append(true)
        .open("side-effects")
        .unwrap();
    writeln!(effect, "{id}").unwrap();
    effect.sync_all().unwrap();
    if mode != "before_effect" {
        let mut stream = UnixStream::connect("barrier").unwrap();
        writeln!(stream, "{observation}").unwrap();
        let mut byte = [0];
        let _ = stream.read_exact(&mut byte);
    }
    std::process::exit(if mode == "nonzero" { 19 } else { 0 });
}

#[test]
fn dispatch_driver() {
    let Some(dir) = std::env::var_os("LOOKOUT_DRIVER_DIR") else {
        return;
    };
    let phase = std::env::var("LOOKOUT_DRIVER_PHASE").unwrap();
    let id = std::env::var("LOOKOUT_DRIVER_ID").unwrap();
    let lock = WorkerLock::acquire(Path::new(&dir)).unwrap();
    let mut store = Store::open(Path::new(&dir)).unwrap();
    store.recover_dispatches(&lock, 10).unwrap();
    if phase == "before_intent" {
        driver_barrier();
        return;
    }
    if phase == "after_side_effect" || phase == "after_spawn" {
        let mut dispatcher = Dispatcher::new(&lock, Arc::new(AtomicBool::new(false)));
        dispatcher.step(&mut store, 11).unwrap();
        assert_eq!(dispatcher.active_delivery(), Some(id.as_str()));
        driver_barrier();
        return;
    }
    let d = store.delivery(&id).unwrap();
    let ticket = store.claim_delivery(&lock, &id, d.revision, 11).unwrap();
    if phase == "before_spawn" {
        driver_barrier();
        return;
    }
    let result = ci_lookout::runner::run(ticket.input(), &AtomicBool::new(false));
    if phase == "after_exit" {
        assert_eq!(result.outcome, RunnerOutcome::CommandSucceeded);
        driver_barrier();
        return;
    }
    let completed = store.complete_dispatch(&lock, &ticket, result, 12);
    if phase == "failed_success_commit" {
        assert!(completed.is_err());
        assert!(store.claim_delivery(&lock, &id, d.revision, 13).is_err());
    } else {
        completed.unwrap();
    }
    driver_barrier();
}

fn inject_failed_success_commit(path: &Path) {
    inject_failed_commit(path, "completed");
}
fn inject_failed_commit(path: &Path, event: &str) {
    rusqlite::Connection::open(path.join("registry.sqlite3")).unwrap().execute_batch(
        &format!("CREATE TABLE absent_parent(id INTEGER PRIMARY KEY);
        CREATE TABLE fail_commit(id INTEGER REFERENCES absent_parent(id) DEFERRABLE INITIALLY DEFERRED);
        CREATE TRIGGER reject_success AFTER INSERT ON delivery_events
        WHEN json_extract(NEW.record,'$.event')='{event}' BEGIN INSERT INTO fail_commit VALUES(99); END;")
    ).unwrap();
}
fn restart_status(h: &Harness, id: &str) -> Delivery {
    let lock = WorkerLock::acquire(h.dir.path()).unwrap();
    let mut store = Store::open(h.dir.path()).unwrap();
    store.recover_dispatches(&lock, 20).unwrap();
    let result = store.delivery(id).unwrap();
    if result.state != DeliveryState::Pending {
        assert!(store.next_pending_delivery().unwrap().is_none());
    }
    result
}

#[test]
fn real_crash_windows_never_redeliver_uncertain_results_and_explicit_retry_reuses_identity() {
    // Adopt/reap the one inert orphan after killing its daemon. This executable
    // has no other orphan-producing tests; no reliance on host init reaping.
    assert_eq!(unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1) }, 0);
    for phase in [
        "before_intent",
        "before_spawn",
        "after_spawn",
        "after_side_effect",
        "after_exit",
        "success",
        "failed_success_commit",
        "nonzero",
        "timeout",
    ] {
        let h = Harness::new();
        let mode = if phase == "after_spawn" {
            "before_effect"
        } else if phase == "nonzero" {
            "nonzero"
        } else if phase == "timeout" {
            "timeout"
        } else {
            "success"
        };
        let saved = h.register(mode, true);
        let id = &saved.input.delivery_id;
        if phase == "failed_success_commit" {
            inject_failed_success_commit(h.dir.path());
        }
        let mut driver = h.start(phase, id);
        let mut orphan = None;
        if phase == "before_intent" || phase == "before_spawn" {
            driver.boundary();
            driver.kill();
        } else if phase == "after_side_effect" || phase == "after_spawn" {
            driver.boundary();
            let (stream, observation) = h.accept();
            assert_eq!(observation["delivery_id"], id.as_str());
            assert_eq!(
                observation["stdin"],
                serde_json::json!(saved.input.payload.as_bytes())
            );
            assert_eq!(observation["cwd"], serde_json::json!(saved.input.cwd));
            driver.kill(); // Child remains at its explicit barrier across restart.
            orphan = Some((stream, observation["pid"].as_i64().unwrap() as i32));
        } else {
            let (mut stream, _) = h.accept();
            if phase != "timeout" {
                stream.write_all(b"G").unwrap();
            }
            driver.boundary();
            driver.kill();
        }
        let recovered = restart_status(&h, id);
        let expected = match phase {
            "before_intent" => DeliveryState::Pending,
            "success" => DeliveryState::CommandSucceeded,
            _ => DeliveryState::NeedsReview,
        };
        assert_eq!(recovered.state, expected, "{phase}");
        assert_eq!(recovered.input, saved.input);
        let second_restart = restart_status(&h, id);
        assert_eq!(
            second_restart.revision, recovered.revision,
            "restart must not repeat transition: {phase}"
        );
        if phase != "before_intent" && phase != "success" {
            let outcome = &recovered.execution.as_ref().unwrap().outcome;
            assert_eq!(
                outcome,
                &match phase {
                    "nonzero" => RunnerOutcome::Nonzero { exit_code: 19 },
                    "timeout" => RunnerOutcome::TimedOut,
                    _ => RunnerOutcome::OutcomeUnknown,
                },
                "{phase}"
            );
        }
        if let Some((mut stream, pid)) = orphan {
            if phase == "after_spawn" {
                assert!(h.effects().is_empty());
            }
            // A restarted worker does not establish child death: it is STILL
            // waiting here. Explicitly release/reap it before the risk-ack retry.
            stream.write_all(b"G").unwrap();
            drop(stream);
            let mut status = 0;
            assert_eq!(unsafe { libc::waitpid(pid, &mut status, 0) }, pid);
        }
        let effects = h.effects();
        assert_eq!(
            effects.len(),
            if phase == "before_intent" || phase == "before_spawn" {
                0
            } else {
                1
            },
            "{phase}"
        );
        if phase == "after_side_effect" || phase == "before_intent" {
            if phase == "after_side_effect" {
                let mut store = Store::open(h.dir.path()).unwrap();
                assert!(
                    store
                        .retry_delivery(id, recovered.revision, false, None, 21)
                        .is_err()
                );
                store
                    .retry_delivery(
                        id,
                        recovered.revision,
                        true,
                        Some("old child and recipient inspected"),
                        22,
                    )
                    .unwrap();
            }
            let mut driver = h.start("success", id);
            let (mut stream, observation) = h.accept();
            stream.write_all(b"G").unwrap();
            assert_eq!(observation["delivery_id"], id.as_str());
            assert_eq!(
                observation["stdin"],
                serde_json::json!(saved.input.payload.as_bytes())
            );
            driver.boundary();
            driver.kill();
            let final_result = restart_status(&h, id);
            assert_eq!(final_result.state, DeliveryState::CommandSucceeded);
            assert_eq!(
                final_result.dispatch_count,
                if phase == "after_side_effect" { 2 } else { 1 }
            );
            assert_eq!(
                h.effects(),
                vec![id.clone(); if phase == "after_side_effect" { 2 } else { 1 }]
            );
        }
    }
    assert_eq!(unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 0) }, 0);
}

#[test]
fn actual_daemon_cli_sigterm_cleans_lane_and_leaves_review_without_real_auth() {
    let h = Harness::new();
    let pending = h.register("success", true);
    let mut daemon = h.daemon();
    let (mut stream, observation) = h.accept();
    assert_eq!(observation["delivery_id"], pending.input.delivery_id);
    let status = Command::new(env!("CARGO_BIN_EXE_ci-lookout"))
        .arg("--state-dir")
        .arg(h.dir.path())
        .args(["status", "--json"])
        .env("PATH", "")
        .output()
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&status.stdout).unwrap();
    assert_eq!(json["watches"][0]["delivery"]["state"], "dispatch_intent");
    assert_eq!(unsafe { libc::kill(daemon.id() as i32, libc::SIGTERM) }, 0);
    assert!(daemon.wait().unwrap().success());
    let mut byte = [0];
    assert_eq!(stream.read(&mut byte).unwrap(), 0);
    let lock = WorkerLock::acquire(h.dir.path()).unwrap();
    let mut store = Store::open(h.dir.path()).unwrap();
    assert_eq!(store.recover_dispatches(&lock, 30).unwrap(), 0);
    let review = store.delivery(&pending.input.delivery_id).unwrap();
    assert_eq!(review.state, DeliveryState::NeedsReview);
    assert_eq!(
        review.execution.unwrap().outcome,
        RunnerOutcome::Interrupted
    );
    assert!(store.pending_deliveries().unwrap().is_empty());
}

#[test]
fn actual_daemon_failed_success_commit_exits_and_restart_does_not_repeat_side_effect() {
    let h = Harness::new();
    let pending = h.register("success", true);
    inject_failed_success_commit(h.dir.path());
    let mut daemon = h.daemon();
    let (mut stream, _) = h.accept();
    stream.write_all(b"G").unwrap();
    assert_eq!(daemon.wait().unwrap().code(), Some(2));
    let before = Store::open(h.dir.path())
        .unwrap()
        .delivery(&pending.input.delivery_id)
        .unwrap();
    assert_eq!(before.state, DeliveryState::DispatchIntent);
    let recovered = restart_status(&h, &pending.input.delivery_id);
    assert_eq!(
        recovered.execution.unwrap().outcome,
        RunnerOutcome::OutcomeUnknown
    );
    assert_eq!(
        restart_status(&h, &pending.input.delivery_id).state,
        DeliveryState::NeedsReview
    );
    assert_eq!(h.effects(), vec![pending.input.delivery_id]);
}

#[test]
fn actual_daemon_failed_intent_commit_never_spawns() {
    let h = Harness::new();
    let pending = h.register("success", true);
    inject_failed_commit(h.dir.path(), "dispatch_intent");
    let mut daemon = h.daemon();
    assert_eq!(daemon.wait().unwrap().code(), Some(2));
    let after = Store::open(h.dir.path())
        .unwrap()
        .delivery(&pending.input.delivery_id)
        .unwrap();
    assert_eq!(after.state, DeliveryState::Pending);
    assert_eq!(after.dispatch_count, 0);
    assert!(h.effects().is_empty());
    assert_eq!(
        restart_status(&h, &pending.input.delivery_id).state,
        DeliveryState::Pending
    );
}

struct SuccessSource;
impl PollSource for SuccessSource {
    fn poll(&self, registration: &Registration) -> Result<(Run, Decision), PollError> {
        let mut run = fixture();
        run.id = registration.run_id;
        run.run_attempt = registration.attempt;
        run.conclusion = Some("success".into());
        Ok((
            run,
            Decision::NoAction {
                conclusion: "success".into(),
            },
        ))
    }
}
#[test]
fn blocked_handoff_does_not_block_polling_registration_status_or_shutdown_cleanup() {
    let h = Harness::new();
    let pending = h.register("success", true);
    let lock = WorkerLock::acquire(h.dir.path()).unwrap();
    let mut store = Store::open(h.dir.path()).unwrap();
    store.recover_dispatches(&lock, 10).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let mut dispatcher = Dispatcher::new(&lock, stop.clone());
    dispatcher.step(&mut store, 11).unwrap();
    let (mut barrier, _) = h.accept(); // Child side effect committed, stays blocked.
    let registration = Registration {
        repo: "o/r".into(),
        run_id: 222,
        attempt: 2,
        command: "false".into(),
        cwd: h.dir.path().into(),
        interval: 30,
        timeout: 60,
    };
    let mut other_connection = Store::open(h.dir.path()).unwrap();
    let watch = other_connection.register(registration, 12).unwrap();
    assert!(
        other_connection
            .status(None, None)
            .unwrap()
            .worker_lock_held
    );
    assert_eq!(
        poll_once(&mut store, &lock, &SuccessSource, || 12).unwrap(),
        1
    );
    let status = other_connection.status(Some(&watch.id), None).unwrap();
    assert_eq!(status.watches[0].state, WatchState::NoAction);
    assert_eq!(
        dispatcher.active_delivery(),
        Some(pending.input.delivery_id.as_str())
    );
    assert!(
        other_connection
            .retry_delivery(&pending.input.delivery_id, 1, true, Some("not allowed"), 13)
            .is_err()
    );
    stop.store(true, Ordering::Release);
    dispatcher.shutdown(&mut store, 14).unwrap();
    let interrupted = store.delivery(&pending.input.delivery_id).unwrap();
    assert_eq!(interrupted.state, DeliveryState::NeedsReview);
    assert_eq!(
        interrupted.execution.as_ref().unwrap().outcome,
        RunnerOutcome::Interrupted
    );
    let mut byte = [0];
    assert_eq!(barrier.read(&mut byte).unwrap(), 0);
    assert_eq!(h.effects(), vec![pending.input.delivery_id.clone()]);
    assert!(WorkerLock::acquire(h.dir.path()).is_err());
    drop(dispatcher);
    drop(lock);
    let lock = WorkerLock::acquire(h.dir.path()).unwrap();
    assert_eq!(store.recover_dispatches(&lock, 15).unwrap(), 0);
    assert!(store.pending_deliveries().unwrap().is_empty());
}
