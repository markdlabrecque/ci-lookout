//! Focused real-process integration: Unix sockets are barriers, not a service.
//! Read/write timeouts are safety watchdogs only; no elapsed-time assertions.
use std::io::{Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::{UnixListener, UnixStream};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use ci_lookout::registry::{DeliveryInput, RunnerOutcome};
// Isolated ownership: integrator adds `pub mod runner;` to src/lib.rs later.
use ci_lookout::registry;
#[path = "../src/runner.rs"]
mod runner;

fn quote(value: &str) -> String {
    format!("'{}'", value.replace('\'', "'\\''"))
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

    fn input(&self, mode: &str) -> DeliveryInput {
        DeliveryInput {
            delivery_id: "stable-delivery-id".into(),
            payload: "{\"schema_version\":1}\n".into(),
            command: format!(
                "CI_LOOKOUT_HELPER={} exec {} --exact child_process --nocapture",
                quote(mode),
                quote(std::env::current_exe().unwrap().to_str().unwrap())
            ),
            cwd: self.dir.path().into(),
            timeout: 60,
        }
    }

    fn accept(&self) -> UnixStream {
        let mut event = libc::pollfd {
            fd: self.listener.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: a live listener descriptor and one initialized pollfd.
        // This watchdog only bounds a broken fixture, never asserts timing.
        assert_eq!(unsafe { libc::poll(&mut event, 1, 10_000) }, 1);
        let (stream, _) = self.listener.accept().unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        stream
    }
}

#[test]
fn child_process() {
    let Ok(mode) = std::env::var("CI_LOOKOUT_HELPER") else {
        return;
    };
    if mode != "descendant" {
        std::fs::write("leader-pid", std::process::id().to_string()).unwrap();
    }
    let mut barrier = UnixStream::connect("barrier").unwrap();
    if mode == "success" || mode == "nonzero" {
        let mut bytes = Vec::new();
        std::io::stdin().read_to_end(&mut bytes).unwrap();
        let observation = serde_json::json!({
            "stdin": bytes,
            "cwd": std::env::current_dir().unwrap(),
            "delivery_id": std::env::var("CI_LOOKOUT_DELIVERY_ID").unwrap(),
            "path": std::env::var_os("PATH"),
        });
        barrier
            .write_all(serde_json::to_string(&observation).unwrap().as_bytes())
            .unwrap();
        barrier.write_all(b"\n").unwrap();
        std::fs::write("side-effect", b"acted once\n").unwrap();
        // Attempted secret output is never propagated by the runner.
        println!("secret child stdout");
        eprintln!("secret child stderr");
        std::process::exit(if mode == "success" { 0 } else { 19 });
    }
    if mode == "closed-stdin" {
        // SAFETY: only the isolated helper process's fd is closed.
        unsafe {
            libc::close(libc::STDIN_FILENO);
        }
        barrier.write_all(b"R").unwrap();
        let mut byte = [0];
        let _ = barrier.read(&mut byte);
        std::process::exit(0);
    }
    if mode == "group" {
        // Keep the leader alive until KILL, but reap its same-group descendant
        // once TERM kills it. This makes descendant cleanup verifiable without
        // relying on the host init process to reap orphaned grandchildren.
        unsafe {
            libc::signal(libc::SIGTERM, libc::SIG_IGN);
        }
        let mut descendant = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "child_process", "--nocapture"])
            .env("CI_LOOKOUT_HELPER", "descendant")
            .spawn()
            .unwrap();
        barrier.write_all(b"P").unwrap();
        descendant.wait().unwrap();
        // A write proves wait/reap completed; the parent may be killed before
        // this write is observed, so the durable sentinel is checked instead.
        std::fs::write("descendant-reaped", b"yes").unwrap();
        let mut byte = [0];
        let _ = barrier.read(&mut byte);
        std::process::exit(0);
    }
    if mode == "descendant" {
        unsafe {
            libc::signal(libc::SIGTERM, libc::SIG_DFL);
        }
        barrier.write_all(b"D").unwrap();
    } else {
        assert_eq!(mode, "blocked");
        barrier.write_all(b"R").unwrap();
    }
    let mut byte = [0];
    // Never consume stdin: a payload larger than the pipe remains blocked.
    let _ = barrier.read(&mut byte);
    std::process::exit(0);
}

#[test]
fn stdin_environment_cwd_and_nonzero_after_side_effect() {
    for (mode, expected) in [
        ("success", RunnerOutcome::CommandSucceeded),
        ("nonzero", RunnerOutcome::Nonzero { exit_code: 19 }),
    ] {
        let h = Harness::new();
        let input = h.input(mode);
        let saved = input.clone();
        let worker = std::thread::spawn(move || runner::run(&input, &AtomicBool::new(false)));
        let mut stream = h.accept();
        let mut bytes = Vec::new();
        stream.read_to_end(&mut bytes).unwrap();
        let observation: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let result = worker.join().unwrap();
        assert_eq!(result.outcome, expected);
        assert!(result.stdin_complete);
        assert_eq!(
            observation["stdin"],
            serde_json::json!(saved.payload.as_bytes())
        );
        assert_eq!(observation["cwd"], serde_json::json!(saved.cwd));
        assert_eq!(observation["delivery_id"], saved.delivery_id);
        assert_eq!(
            observation["path"],
            serde_json::json!(std::env::var_os("PATH"))
        );
        assert_eq!(
            std::fs::read(h.dir.path().join("side-effect")).unwrap(),
            b"acted once\n"
        );
        assert!(!serde_json::to_string(&result).unwrap().contains("secret"));
    }
}

fn assert_direct_child_reaped(h: &Harness) {
    let pid: i32 = std::fs::read_to_string(h.dir.path().join("leader-pid"))
        .unwrap()
        .parse()
        .unwrap();
    let mut status = 0;
    // SAFETY: waitpid only queries this process's former direct child.
    assert_eq!(
        unsafe { libc::waitpid(pid, &mut status, libc::WNOHANG) },
        -1
    );
    assert_eq!(
        std::io::Error::last_os_error().raw_os_error(),
        Some(libc::ECHILD)
    );
}

#[test]
fn blocked_stdin_deadline_covers_write_and_reaps_child() {
    let h = Harness::new();
    let mut input = h.input("blocked");
    input.payload = "x".repeat(4 * 1024 * 1024);
    input.timeout = 1;
    let worker = std::thread::spawn(move || runner::run(&input, &AtomicBool::new(false)));
    let mut stream = h.accept();
    let mut ready = [0];
    stream.read_exact(&mut ready).unwrap();
    assert_eq!(ready, *b"R");
    let result = worker.join().unwrap();
    assert_eq!(result.outcome, RunnerOutcome::TimedOut);
    assert!(result.timed_out);
    assert!(!result.stdin_complete);
    assert_eq!(result.signal, Some(libc::SIGTERM));
    assert_eq!(stream.read(&mut ready).unwrap(), 0);
    assert_direct_child_reaped(&h);
}

#[test]
fn cancellation_terminates_group_and_reaps_direct_child() {
    let h = Harness::new();
    let input = h.input("group");
    let cancelled = Arc::new(AtomicBool::new(false));
    let flag = cancelled.clone();
    let worker = std::thread::spawn(move || runner::run(&input, &flag));
    let mut streams = vec![h.accept(), h.accept()];
    let mut roles = Vec::new();
    for stream in &mut streams {
        let mut role = [0];
        stream.read_exact(&mut role).unwrap();
        roles.push(role[0]);
    }
    roles.sort();
    assert_eq!(roles, b"DP");
    cancelled.store(true, Ordering::Release);
    let result = worker.join().unwrap();
    assert_eq!(result.outcome, RunnerOutcome::Interrupted);
    assert!(result.stdin_complete);
    assert!(!result.timed_out);
    assert_eq!(result.signal, Some(libc::SIGKILL));
    for stream in &mut streams {
        let mut byte = [0];
        assert_eq!(stream.read(&mut byte).unwrap(), 0);
    }
    assert!(h.dir.path().join("descendant-reaped").exists());
    assert_direct_child_reaped(&h);
}

#[test]
fn incomplete_stdin_never_counts_as_success() {
    let h = Harness::new();
    let mut input = h.input("closed-stdin");
    input.payload = "x".repeat(4 * 1024 * 1024);
    let worker = std::thread::spawn(move || runner::run(&input, &AtomicBool::new(false)));
    let mut stream = h.accept();
    let mut ready = [0];
    stream.read_exact(&mut ready).unwrap();
    let result = worker.join().unwrap();
    assert_eq!(result.outcome, RunnerOutcome::StdinError);
    assert!(!result.stdin_complete);
    assert_eq!(stream.read(&mut ready).unwrap(), 0);
}

#[test]
fn zero_exit_with_incomplete_stdin_is_preserved_but_not_success() {
    let h = Harness::new();
    let mut input = h.input("success");
    input.command = "exit 0".into();
    input.payload = "x".repeat(4 * 1024 * 1024);
    let result = runner::run(&input, &AtomicBool::new(false));
    assert_eq!(result.outcome, RunnerOutcome::StdinError);
    assert!(!result.stdin_complete);
    assert_eq!(result.exit_code, Some(0));
    assert_eq!(result.signal, None);
}

#[test]
fn not_started_signal_and_pre_cancel_are_distinct() {
    let h = Harness::new();
    let mut input = h.input("success");
    input.cwd = h.dir.path().join("missing");
    assert_eq!(
        runner::run(&input, &AtomicBool::new(false)).outcome,
        RunnerOutcome::NotStarted
    );
    input.cwd = h.dir.path().into();
    // Consume through EOF before terminating so this tests signal reporting,
    // not the race between an early child exit and the parent's stdin write.
    input.command = "cat >/dev/null; kill -TERM $$".into();
    let result = runner::run(&input, &AtomicBool::new(false));
    assert_eq!(
        result.outcome,
        RunnerOutcome::Signal {
            signal: libc::SIGTERM
        }
    );
    assert_eq!(result.signal, Some(libc::SIGTERM));
    assert!(result.stdin_complete);
    input.command = "touch should-not-exist".into();
    assert_eq!(
        runner::run(&input, &AtomicBool::new(true)).outcome,
        RunnerOutcome::Interrupted
    );
    assert!(!h.dir.path().join("should-not-exist").exists());
}
