//! Integration tier: real SQLite commits/concurrent writers and OS exclusion.
//! Barriers and pipe handshakes, never sleeps, synchronize concurrency.
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::{Arc, Barrier};

use ci_lookout::registry::{Registration, Store, WatchState, WorkerLock, state_dir};
use tempfile::TempDir;

fn registration() -> Registration {
    Registration {
        repo: "Owner/Repo".into(),
        run_id: u64::MAX,
        attempt: 2,
        command: "false".into(),
        cwd: std::env::current_dir().unwrap(),
        interval: 30,
        timeout: 60,
    }
}
fn cli(dir: &Path, args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_ci-lookout"))
        .arg("--state-dir")
        .arg(dir)
        .args(args)
        .env("PATH", "")
        .output()
        .unwrap()
}

#[test]
fn sqlite_offline_register_reopen_conflict_and_concurrent_registration() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path().join("state");
    let mut store = Store::open(&dir).unwrap();
    let first = store.register(registration(), 100).unwrap();
    drop(store);
    let mut store = Store::open(&dir).unwrap();
    let status = store.status(None, None).unwrap();
    assert_eq!(status.watches.len(), 1);
    assert_eq!(status.watches[0].run_id, u64::MAX);
    assert_eq!(status.watches[0].next_poll, Some(100));
    assert!(!status.worker_lock_held);
    let mut alias = registration();
    alias.repo = "owner/REPO".into();
    assert_eq!(store.register(alias.clone(), 101).unwrap().id, first.id);
    alias.command = "different".into();
    assert!(
        store
            .register(alias, 101)
            .unwrap_err()
            .to_string()
            .contains("conflicting")
    );
    assert_eq!(
        store.status(None, None).unwrap().watches[0].repo,
        "Owner/Repo"
    );
    drop(store);

    let barrier = Arc::new(Barrier::new(5));
    let handles: Vec<_> = (0..4)
        .map(|_| {
            let dir = dir.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                let mut store = Store::open(&dir).unwrap();
                barrier.wait();
                let mut r = registration();
                r.attempt = 3;
                store.register(r, 102).unwrap().id
            })
        })
        .collect();
    barrier.wait();
    let ids: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    assert!(ids.iter().all(|id| id == &ids[0]));
    let store = Store::open(&dir).unwrap();
    assert_eq!(store.status(None, None).unwrap().watches.len(), 2);
    assert_eq!(
        fs::metadata(&dir).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert_eq!(
        fs::metadata(dir.join("registry.sqlite3"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    let conn = rusqlite::Connection::open(dir.join("registry.sqlite3")).unwrap();
    conn.execute_batch("BEGIN IMMEDIATE; INSERT INTO worker VALUES (1, 100);")
        .unwrap();
    assert_eq!(
        fs::metadata(dir.join("registry.sqlite3-journal"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    conn.execute_batch("ROLLBACK").unwrap();
}

#[test]
fn cli_is_offline_status_is_safe_and_missing_store_does_not_create_it() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path().join("state");
    let output = cli(&dir, &["status", "--json"]);
    assert!(output.status.success());
    assert!(!dir.exists());
    assert_eq!(
        cli(&dir, &["status", "--watch", "missing"]).status.code(),
        Some(2)
    );
    let output = cli(
        &dir,
        &[
            "register",
            "--repo",
            "o/r",
            "--run",
            "42",
            "--attempt",
            "1",
            "--handoff",
            "secret-command",
        ],
    );
    assert!(output.status.success(), "{:?}", output);
    let output = cli(&dir, &["status", "--json"]);
    let status: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(status["schema_version"], 1);
    assert_eq!(status["watches"][0]["state"], "watching");
    assert!(
        !String::from_utf8(output.stdout)
            .unwrap()
            .contains("secret-command")
    );
    assert_eq!(
        cli(
            &dir,
            &[
                "register",
                "--repo",
                "o/r",
                "--run",
                "42",
                "--handoff",
                "false"
            ]
        )
        .status
        .code(),
        Some(2)
    );
}

#[test]
fn store_rejects_unsafe_targets_and_unknown_or_corrupt_schema() {
    let tmp = TempDir::new().unwrap();
    let dir = tmp.path();
    let target = dir.join("other");
    fs::write(&target, "untouched").unwrap();
    symlink(&target, dir.join("registry.sqlite3")).unwrap();
    assert!(Store::open(dir).is_err());
    assert_eq!(fs::read_to_string(&target).unwrap(), "untouched");
    fs::remove_file(dir.join("registry.sqlite3")).unwrap();
    let conn = rusqlite::Connection::open(dir.join("registry.sqlite3")).unwrap();
    conn.execute_batch("PRAGMA user_version=99;").unwrap();
    drop(conn);
    assert!(Store::open(dir).is_err());
    fs::write(dir.join("registry.sqlite3"), "not a SQLite database").unwrap();
    assert!(Store::open(dir).is_err());
    symlink(&target, dir.join("worker.lock")).unwrap();
    assert!(WorkerLock::acquire(dir).is_err());
}

#[test]
fn lock_child_helper() {
    let Some(dir) = std::env::var_os("LOOKOUT_LOCK_TEST_DIR") else {
        return;
    };
    let _lock = WorkerLock::acquire(Path::new(&dir)).unwrap();
    println!("LOCK_READY");
    std::io::stdout().flush().unwrap();
    let mut byte = [0];
    std::io::stdin().read_exact(&mut byte).unwrap();
}

#[test]
fn os_lock_excludes_another_process_releases_and_preserves_inode() {
    let tmp = TempDir::new().unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "lock_child_helper", "--nocapture"])
        .env("LOOKOUT_LOCK_TEST_DIR", tmp.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    assert!(lines.any(|l| l.unwrap().contains("LOCK_READY")));
    assert!(WorkerLock::acquire(tmp.path()).is_err());
    let inode = fs::metadata(tmp.path().join("worker.lock")).unwrap().ino();
    assert!(
        Store::open(tmp.path())
            .unwrap()
            .status(None, None)
            .unwrap()
            .worker_lock_held
    );
    child.stdin.take().unwrap().write_all(b"x").unwrap();
    assert!(child.wait().unwrap().success());
    let _lock = WorkerLock::acquire(tmp.path()).unwrap();
    assert_eq!(
        fs::metadata(tmp.path().join("worker.lock")).unwrap().ino(),
        inode
    );
    assert_eq!(
        fs::metadata(tmp.path().join("worker.lock"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
}

#[test]
fn default_path_and_validation_policy() {
    assert_eq!(
        state_dir(None, Some("relative".into()), Some("/home/u".into())).unwrap(),
        Path::new("/home/u/.local/state/ci-lookout")
    );
    assert_eq!(
        state_dir(None, Some("/state".into()), None).unwrap(),
        Path::new("/state/ci-lookout")
    );
    assert!(state_dir(Some("relative".into()), None, None).is_err());
    assert!(state_dir(None, None, None).is_err());
    let mut r = registration();
    r.attempt = 0;
    assert!(r.validate().is_err());
    r.attempt = 1;
    r.interval = 0;
    assert!(r.validate().is_err());
    let _ = WatchState::Watching;
}
