//! Integration tier: one controlled HTTP boundary scenario, using the slice-1
//! fixtures and real SQLite. The subprocess harness exercises daemon engine
//! restart after actual process death; no real GitHub/gh or handoff is involved.
use std::collections::VecDeque;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::thread::JoinHandle;
use std::time::Duration;

use ci_lookout::polling::{AttemptGitHub, PollError, PollSource, poll_once};
use ci_lookout::registry::{DeliveryState, Registration, Store, WatchState, WorkerLock};
use ci_lookout::{Decision, Run, decide};
use tempfile::TempDir;

const REPO: &str = "markdlabrecque/ci-lookout";
const TOKEN: &str = "test-secret-token-never-persist";
fn fixture(name: &str) -> String {
    fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures")
            .join(name),
    )
    .unwrap()
}
fn run_fixture(name: &str) -> Run {
    serde_json::from_str(&fixture(name)).unwrap()
}
fn registration(run: &Run) -> Registration {
    Registration {
        repo: REPO.into(),
        run_id: run.id,
        attempt: run.run_attempt,
        command: "inert-not-executed".into(),
        cwd: std::env::current_dir().unwrap(),
        interval: 30,
        timeout: 60,
    }
}

struct Response {
    path: String,
    status: u16,
    body: String,
    next: Option<String>,
}
impl Response {
    fn run(run: &Run, body: String) -> Self {
        Self {
            path: format!(
                "/repos/{REPO}/actions/runs/{}/attempts/{}",
                run.id, run.run_attempt
            ),
            status: 200,
            body,
            next: None,
        }
    }
}
struct Server {
    address: SocketAddr,
    stop: Arc<AtomicBool>,
    observations: Arc<Mutex<Vec<(String, String)>>>,
    thread: Option<JoinHandle<()>>,
}
impl Server {
    fn new(mut responses: VecDeque<Response>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let observations = Arc::new(Mutex::new(Vec::new()));
        let thread_stop = stop.clone();
        let thread_observations = observations.clone();
        let thread = std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                if thread_stop.load(Ordering::SeqCst) {
                    break;
                }
                // Safety watchdog only, not a timing assertion or synchronization.
                stream
                    .set_read_timeout(Some(Duration::from_secs(10)))
                    .unwrap();
                let mut reader = BufReader::new(&stream);
                let mut request = String::new();
                reader.read_line(&mut request).unwrap();
                let path = request.split_whitespace().nth(1).unwrap().to_owned();
                let mut authorization = String::new();
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if line == "\r\n" || line.is_empty() {
                        break;
                    }
                    if line.to_ascii_lowercase().starts_with("authorization:") {
                        authorization = line;
                    }
                }
                drop(reader);
                let response = responses.pop_front().unwrap_or(Response {
                    path: "unexpected request".into(),
                    status: 500,
                    body: "unexpected request".into(),
                    next: None,
                });
                thread_observations
                    .lock()
                    .unwrap()
                    .push((path.clone(), response.path));
                assert!(authorization.contains(TOKEN));
                let link = response
                    .next
                    .map(|next| format!("Link: <http://{address}{next}>; rel=\"next\"\r\n"))
                    .unwrap_or_default();
                write!(stream, "HTTP/1.1 {} Test\r\nContent-Length: {}\r\nContent-Type: application/json\r\nConnection: close\r\n{}\r\n{}", response.status, response.body.len(), link, response.body).unwrap();
            }
        });
        Self {
            address,
            stop,
            observations,
            thread: Some(thread),
        }
    }
    fn finish(mut self) {
        self.shutdown();
        for (actual, expected) in self.observations.lock().unwrap().iter() {
            assert_eq!(actual, expected);
        }
    }
    fn shutdown(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        let _ = TcpStream::connect(self.address);
        if let Some(thread) = self.thread.take() {
            thread.join().unwrap();
        }
    }
}
impl Drop for Server {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[test]
fn pinned_http_pagination_identity_errors_and_sanitization() {
    let tmp = TempDir::new().unwrap();
    let mut store = Store::open(tmp.path()).unwrap();
    let run = run_fixture("run_pages.json");
    let registration = registration(&run);
    let watch = store.register(registration.clone(), 10).unwrap();
    let path = format!("/repos/{REPO}/actions/runs/{}/attempts/1/jobs", run.id);
    let mut mismatch: serde_json::Value = serde_json::from_str(&fixture("run_pages.json")).unwrap();
    mismatch["run_attempt"] = 2.into();
    let server = Server::new(VecDeque::from([
        Response::run(&run, fixture("run_pages.json")),
        Response {
            path: format!("{path}?per_page=100"),
            status: 200,
            body: fixture("jobs_pages_1.json"),
            next: Some(format!("{path}?per_page=100&page=2")),
        },
        Response {
            path: format!("{path}?per_page=100&page=2"),
            status: 200,
            body: fixture("jobs_pages_2.json"),
            next: None,
        },
        Response::run(&run, mismatch.to_string()),
        Response {
            status: 401,
            body: TOKEN.into(),
            ..Response::run(&run, String::new())
        },
        Response {
            status: 503,
            body: TOKEN.into(),
            ..Response::run(&run, String::new())
        },
        Response::run(&run, format!("{{malformed JSON {TOKEN}")),
    ]));
    let source = AttemptGitHub::loopback_for_test(TOKEN.into(), server.address);
    let lock = WorkerLock::acquire(tmp.path()).unwrap();
    assert_eq!(poll_once(&mut store, &lock, &source, || 10).unwrap(), 1);
    let status = store.status(None, None).unwrap();
    let delivery_status = status.watches[0].delivery.as_ref().unwrap();
    assert_eq!(delivery_status.state, DeliveryState::Pending);
    assert_eq!(delivery_status.dispatch_count, 0);
    let delivery = store.delivery(&delivery_status.delivery_id).unwrap();
    let payload: serde_json::Value = serde_json::from_str(&delivery.input.payload).unwrap();
    assert_eq!(payload["schema_version"], 1);
    assert_eq!(payload["run_attempt"], 1);
    assert_eq!(payload["failed_jobs"][0]["name"], "third-fails");
    assert!(delivery.input.payload.ends_with('\n'));
    assert_eq!(delivery.input.command, registration.command);
    assert_eq!(delivery.input.cwd, registration.cwd);
    assert_eq!(delivery.input.timeout, 60);
    assert!(
        store
            .observe(
                &watch,
                &run,
                Decision::NoAction {
                    conclusion: "success".into()
                },
                11
            )
            .is_err()
    );
    let error = source.poll(&registration).unwrap_err();
    assert!(error.permanent);
    assert!(error.message.contains("identity mismatch"));
    assert!(source.poll(&registration).unwrap_err().permanent);
    assert!(!source.poll(&registration).unwrap_err().permanent);
    let error = source.poll(&registration).unwrap_err();
    assert!(!error.message.contains(TOKEN));
    assert!(
        !serde_json::to_string(&status)
            .unwrap()
            .contains("inert-not-executed")
    );
    drop(store);
    let mut store = Store::open(tmp.path()).unwrap();
    store.restart_polling(&lock, 100).unwrap();
    assert_eq!(poll_once(&mut store, &lock, &source, || 100).unwrap(), 0);
    let original = store.register(registration, 101).unwrap();
    assert_eq!(original.id, watch.id);
    assert_eq!(original.state, WatchState::Actionable);
    assert_eq!(
        store.delivery(&delivery.input.delivery_id).unwrap().input,
        delivery.input
    );
    drop(store);
    assert!(
        !fs::read(tmp.path().join("registry.sqlite3"))
            .unwrap()
            .windows(TOKEN.len())
            .any(|w| w == TOKEN.as_bytes())
    );
    assert_eq!(server.observations.lock().unwrap().len(), 7);
    server.finish();
}

struct FakeSource {
    run: Run,
    error: Option<PollError>,
}
impl PollSource for FakeSource {
    fn poll(&self, registration: &Registration) -> Result<(Run, Decision), PollError> {
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        Ok((
            self.run.clone(),
            decide::<PollError>(&registration.repo, &self.run, || Ok(Vec::new()))?,
        ))
    }
}

#[test]
fn due_transient_and_blocked_restart_preserve_errors_then_complete() {
    let tmp = TempDir::new().unwrap();
    let mut store = Store::open(tmp.path()).unwrap();
    let run = run_fixture("run_success.json");
    let registration = registration(&run);
    let watch = store.register(registration.clone(), 10).unwrap();
    let lock = WorkerLock::acquire(tmp.path()).unwrap();
    let mut source = FakeSource {
        run: run.clone(),
        error: Some(PollError {
            permanent: false,
            message: "transient error",
        }),
    };
    assert_eq!(poll_once(&mut store, &lock, &source, || 10).unwrap(), 1);
    assert_eq!(store.due(39).unwrap().len(), 0);
    assert_eq!(store.due(40).unwrap().len(), 1);
    source.error = Some(PollError::authentication());
    poll_once(&mut store, &lock, &source, || 40).unwrap();
    assert!(store.due(1000).unwrap().is_empty());
    let status = store.status(Some(&watch.id), None).unwrap();
    assert_eq!(status.watches[0].state, WatchState::Blocked);
    drop(store);
    let mut store = Store::open(tmp.path()).unwrap();
    store.restart_polling(&lock, 50).unwrap();
    let status = store.status(None, None).unwrap();
    assert!(
        status.watches[0]
            .polling_error
            .as_deref()
            .unwrap()
            .contains("gh auth token")
    );
    source.error = None;
    poll_once(&mut store, &lock, &source, || 50).unwrap();
    let status = store.status(None, None).unwrap();
    assert_eq!(status.watches[0].state, WatchState::NoAction);
    assert_eq!(
        status.watches[0].head_sha.as_deref(),
        Some(run.head_sha.as_str())
    );
    assert!(status.watches[0].polling_error.is_none());
    assert!(status.watches[0].delivery.is_none());
    assert_eq!(store.register(registration, 60).unwrap().id, watch.id);
    store.restart_polling(&lock, 60).unwrap();
    assert_eq!(poll_once(&mut store, &lock, &source, || 60).unwrap(), 0);
}

#[test]
fn actionable_result_pending_and_event_rollback_as_one_transaction() {
    let tmp = TempDir::new().unwrap();
    let mut store = Store::open(tmp.path()).unwrap();
    let run = run_fixture("run_failure.json");
    let watch = store.register(registration(&run), 10).unwrap();
    let conn = rusqlite::Connection::open(tmp.path().join("registry.sqlite3")).unwrap();
    conn.execute_batch("CREATE TRIGGER reject_pending BEFORE INSERT ON deliveries BEGIN SELECT RAISE(ABORT, 'injected insert failure'); END;").unwrap();
    let decision = decide::<PollError>(REPO, &run, || Ok(Vec::new())).unwrap();
    assert!(store.observe(&watch, &run, decision.clone(), 20).is_err());
    let status = store.status(None, None).unwrap();
    assert_eq!(status.watches[0].state, WatchState::Watching);
    assert_eq!(status.watches[0].revision, 0);
    assert!(status.watches[0].delivery.is_none());
    assert_eq!(
        conn.query_row::<i64, _, _>("SELECT count(*) FROM events", [], |r| r.get(0))
            .unwrap(),
        1
    );
    conn.execute_batch("DROP TRIGGER reject_pending").unwrap();
    store.observe(&watch, &run, decision, 20).unwrap();
    assert_eq!(
        store.status(None, None).unwrap().watches[0]
            .delivery
            .as_ref()
            .unwrap()
            .state,
        DeliveryState::Pending
    );
    assert_eq!(
        conn.query_row::<i64, _, _>("SELECT count(*) FROM events", [], |r| r.get(0))
            .unwrap(),
        2
    );
}

// Child harness uses the exact production poll_once/restart operations; env
// overrides exist ONLY in this integration-test executable, not ci-lookout.
#[test]
fn polling_child_helper() {
    let Some(dir) = std::env::var_os("LOOKOUT_POLL_TEST_DIR") else {
        return;
    };
    let address: SocketAddr = std::env::var("LOOKOUT_POLL_TEST_ADDRESS")
        .unwrap()
        .parse()
        .unwrap();
    let lock = WorkerLock::acquire(Path::new(&dir)).unwrap();
    let mut store = Store::open(Path::new(&dir)).unwrap();
    let now = std::env::var("LOOKOUT_POLL_TEST_NOW")
        .unwrap()
        .parse::<i64>()
        .unwrap();
    store.restart_polling(&lock, now).unwrap();
    let source = AttemptGitHub::loopback_for_test(TOKEN.into(), address);
    poll_once(&mut store, &lock, &source, || now).unwrap();
    println!("POLL_COMMITTED");
    std::io::stdout().flush().unwrap();
    let mut byte = [0];
    let _ = std::io::stdin().read_exact(&mut byte);
}
fn kill_after_poll(dir: &Path, address: SocketAddr, now: i64) {
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "polling_child_helper", "--nocapture"])
        .env("LOOKOUT_POLL_TEST_DIR", dir)
        .env("LOOKOUT_POLL_TEST_ADDRESS", address.to_string())
        .env("LOOKOUT_POLL_TEST_NOW", now.to_string())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    assert!(lines.any(|l| l.unwrap().contains("POLL_COMMITTED")));
    child.kill().unwrap();
    child.wait().unwrap();
}

#[test]
fn offline_cli_registration_polling_process_death_resume_terminal_status() {
    let tmp = TempDir::new().unwrap();
    let run = run_fixture("run_success.json");
    let mut pending: serde_json::Value =
        serde_json::from_str(&fixture("run_success.json")).unwrap();
    pending["status"] = "in_progress".into();
    pending["conclusion"] = serde_json::Value::Null;
    let server = Server::new(VecDeque::from([
        Response::run(&run, pending.to_string()),
        Response::run(&run, fixture("run_success.json")),
    ]));
    let cli = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_ci-lookout"))
            .arg("--state-dir")
            .arg(tmp.path())
            .args(args)
            .env("PATH", "")
            .output()
            .unwrap()
    };
    let id = run.id.to_string();
    let registered = cli(&[
        "register",
        "--repo",
        REPO,
        "--run",
        &id,
        "--attempt",
        "1",
        "--handoff",
        "inert-not-executed",
        "--interval",
        "1",
    ]);
    assert!(registered.status.success());
    let initial: serde_json::Value =
        serde_json::from_slice(&cli(&["status", "--json"]).stdout).unwrap();
    let watch_id = initial["watches"][0]["watch_id"].as_str().unwrap();
    let registered_at = initial["watches"][0]["next_poll"].as_i64().unwrap();
    assert_eq!(initial["watches"][0]["state"], "watching");
    // A process dies after committing a still-pending observation.
    kill_after_poll(tmp.path(), server.address, registered_at);
    let pending: serde_json::Value =
        serde_json::from_slice(&cli(&["status", "--json"]).stdout).unwrap();
    assert_eq!(pending["watches"][0]["state"], "watching");
    // Move only the injected clock forward, without timing sleeps.
    kill_after_poll(tmp.path(), server.address, registered_at + 1);
    let terminal: serde_json::Value =
        serde_json::from_slice(&cli(&["status", "--json"]).stdout).unwrap();
    assert_eq!(terminal["watches"][0]["state"], "no_action");
    assert_eq!(terminal["watches"][0]["watch_id"], watch_id);
    kill_after_poll(tmp.path(), server.address, registered_at + 2);
    assert_eq!(server.observations.lock().unwrap().len(), 2);
    let lock = WorkerLock::acquire(tmp.path()).unwrap();
    let second_daemon = cli(&["daemon"]);
    assert_eq!(second_daemon.status.code(), Some(2));
    drop(lock);
    server.finish();
}
