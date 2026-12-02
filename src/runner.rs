//! Local execution facts only: this module neither authorizes dispatch nor touches
//! the registry. The caller MUST durably commit intent before calling `run`.
//!
//! Run on a dedicated execution thread, not the polling/control thread. Set the
//! shared cancellation flag on shutdown, then collect the result before dropping
//! the worker lock. Cancellation is cooperative and does not install signal handlers.
use std::io::{self, Write};
use std::os::fd::AsRawFd;
use std::os::unix::process::{CommandExt, ExitStatusExt};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use crate::registry::{DeliveryInput, RunnerOutcome, RunnerResult};

const TICK: Duration = Duration::from_millis(10);
const TERM_GRACE: Duration = Duration::from_millis(200);
const REAP_GRACE: Duration = Duration::from_secs(1);

/// Execute the saved command with inherited daemon environment/PATH, saved cwd,
/// stable delivery ID and the exact saved stdin bytes (including final newline).
/// The saved timeout in seconds starts before spawn and covers nonblocking stdin
/// and execution. OS scheduling and a blocked spawn syscall are not hard-real-time
/// bounded; cleanup adds up to 200ms TERM grace plus 1s bounded reap attempts.
/// A pre-set cancellation flag prevents spawn. No child output or raw OS errors
/// escape this interface. Success proves local write/close + exit 0, NOT receipt.
///
/// Timeout/interruption attempts TERM then KILL of the new process group and a
/// bounded reap. Escaped descendants/remote effects can survive. If the direct
/// child cannot be reaped within the cleanup bound, report OutcomeUnknown and
/// attempt background reaping; no eventual-reap guarantee is possible. Do not
/// automatically retry. This component must exclusively own/reap its child.
pub fn run(input: &DeliveryInput, cancelled: &AtomicBool) -> RunnerResult {
    let mut result = RunnerResult {
        outcome: RunnerOutcome::NotStarted,
        stdin_complete: false,
        exit_code: None,
        signal: None,
        timed_out: false,
    };
    if cancelled.load(Ordering::Acquire) {
        result.outcome = RunnerOutcome::Interrupted;
        return result;
    }
    let Some(deadline) = Instant::now().checked_add(Duration::from_secs(input.timeout)) else {
        return result;
    };
    let mut child = match Command::new("sh")
        .arg("-c")
        .arg(&input.command)
        .current_dir(&input.cwd)
        .env("CI_LOOKOUT_DELIVERY_ID", &input.delivery_id)
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .process_group(0)
        .spawn()
    {
        Ok(child) => child,
        Err(_) => return result,
    };
    let mut stdin = child.stdin.take();
    let fd = stdin.as_ref().expect("piped child stdin").as_raw_fd();
    // SAFETY: fd is a live, owned pipe. Preserve its existing status flags.
    let nonblocking = unsafe {
        let flags = libc::fcntl(fd, libc::F_GETFL);
        flags >= 0 && libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) == 0
    };
    let mut written: usize = 0;
    let mut reason = (!nonblocking).then_some(RunnerOutcome::StdinError);
    let mut status = None;
    while reason.is_none() {
        if cancelled.load(Ordering::Acquire) {
            reason = Some(RunnerOutcome::Interrupted);
            break;
        }
        if Instant::now() >= deadline {
            result.timed_out = true;
            reason = Some(RunnerOutcome::TimedOut);
            break;
        }
        if let Some(pipe) = stdin.as_mut() {
            let end = input.payload.len().min(written.saturating_add(65536));
            if written < end {
                match pipe.write(&input.payload.as_bytes()[written..end]) {
                    Ok(0) => reason = Some(RunnerOutcome::StdinError),
                    Ok(n) => written += n,
                    Err(e)
                        if matches!(
                            e.kind(),
                            io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                        ) => {}
                    Err(_) => reason = Some(RunnerOutcome::StdinError),
                }
            }
            if written == input.payload.len() {
                drop(stdin.take());
                result.stdin_complete = true;
            }
        }
        match exited(&child) {
            Ok(true) if reason.is_none() && result.stdin_complete => match child.try_wait() {
                Ok(Some(exit)) => {
                    status = Some(exit);
                    reason = Some(classify(exit));
                }
                _ => reason = Some(RunnerOutcome::WaitError),
            },
            // Observe without reaping until group cleanup: this reserves the
            // group ID even when a descendant retains the pipe's read end.
            Ok(true) if reason.is_none() => reason = Some(RunnerOutcome::StdinError),
            Ok(_) => {}
            Err(_) => reason = Some(RunnerOutcome::WaitError),
        }
        if reason.is_none() {
            std::thread::sleep(TICK.min(deadline.saturating_duration_since(Instant::now())));
        }
    }
    drop(stdin);
    result.outcome = reason.expect("execution finished with a reason");
    if !matches!(
        result.outcome,
        RunnerOutcome::CommandSucceeded
            | RunnerOutcome::Nonzero { .. }
            | RunnerOutcome::Signal { .. }
    ) {
        // Also terminate same-group descendants when the leader exited with
        // incomplete stdin. This is best effort, not a detached-child guarantee.
        if !cleanup(child, &mut status) {
            result.outcome = RunnerOutcome::OutcomeUnknown;
        }
    }
    if let Some(exit) = status {
        result.exit_code = exit.code();
        result.signal = exit.signal();
    }
    result
}

fn classify(exit: ExitStatus) -> RunnerOutcome {
    if let Some(code) = exit.code() {
        if code == 0 {
            RunnerOutcome::CommandSucceeded
        } else {
            RunnerOutcome::Nonzero { exit_code: code }
        }
    } else if let Some(signal) = exit.signal() {
        RunnerOutcome::Signal { signal }
    } else {
        RunnerOutcome::OutcomeUnknown
    }
}

fn exited(child: &Child) -> io::Result<bool> {
    // SAFETY: siginfo is initialized, waitid writes it; WNOWAIT observes only
    // our direct child and deliberately retains the zombie/PID until cleanup.
    unsafe {
        let mut info: libc::siginfo_t = std::mem::zeroed();
        if libc::waitid(
            libc::P_PID,
            child.id(),
            &mut info,
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        ) < 0
        {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                return Ok(false);
            }
            return Err(error);
        }
        Ok(info.si_pid() != 0)
    }
}

fn signal_group(child: &Child, signal: i32) {
    // SAFETY: process_group(0) made this child's PID its process-group ID.
    // Signal errors are not evidence that any external effect was absent.
    unsafe {
        libc::kill(-(child.id() as i32), signal);
    }
}

fn cleanup(mut child: Child, status: &mut Option<ExitStatus>) -> bool {
    if status.is_some() {
        return true;
    }
    signal_group(&child, libc::SIGTERM);
    let term_until = Instant::now() + TERM_GRACE;
    // Do not reap the leader until after sending KILL: retaining its PID keeps
    // the process-group identifier from being reused during this grace period.
    while Instant::now() < term_until {
        std::thread::sleep(TICK);
    }
    signal_group(&child, libc::SIGKILL);
    let reap_until = Instant::now() + REAP_GRACE;
    loop {
        match child.try_wait() {
            Ok(Some(exit)) => {
                *status = Some(exit);
                return true;
            }
            Ok(None) if Instant::now() < reap_until => std::thread::sleep(TICK),
            _ => {
                // An uninterruptible OS task cannot be synchronously bounded
                // AND guaranteed reaped. Preserve uncertainty, reap eventually.
                let _ = std::thread::Builder::new()
                    .name("lookout-child-reaper".into())
                    .spawn(move || {
                        let _ = child.wait();
                    });
                return false;
            }
        }
    }
}
