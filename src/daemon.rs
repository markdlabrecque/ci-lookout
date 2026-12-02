//! One bounded execution lane coordinated by the lock-owning polling thread.
//! Durable tickets never enter the runner; it receives only immutable input.
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use anyhow::{Context, Result, ensure};

use crate::polling::{PollSource, poll_watch};
use crate::registry::{DispatchTicket, RunnerOutcome, RunnerResult, Store, WorkerLock};

struct Active {
    ticket: DispatchTicket,
    thread: JoinHandle<RunnerResult>,
}

/// Borrows the OS lock, so dropping it before lane cleanup is a compile error.
/// Drop is a fail-safe: cancel/join, leaving unresolved intent for startup review.
pub struct Dispatcher<'lock> {
    lock: &'lock WorkerLock,
    stop: Arc<AtomicBool>,
    active: Option<Active>,
    halted: bool,
}
impl<'lock> Dispatcher<'lock> {
    pub fn new(lock: &'lock WorkerLock, stop: Arc<AtomicBool>) -> Self {
        Self {
            lock,
            stop,
            active: None,
            halted: false,
        }
    }

    /// Nonblocking: collect only a finished lane; claim/spawn only when idle.
    /// Caller runs startup recovery before this. Store errors stop new dispatch.
    pub fn step(&mut self, store: &mut Store, now: i64) -> Result<()> {
        ensure!(!self.halted, "dispatcher halted after an error");
        if self.stop.load(Ordering::Acquire) {
            return Ok(());
        }
        let result = (|| {
            if self.active.as_ref().is_some_and(|a| a.thread.is_finished()) {
                let active = self.active.take().expect("finished lane exists");
                let result = joined(active.thread);
                store.complete_dispatch(self.lock, &active.ticket, result, now)?;
            }
            if self.active.is_none()
                && !self.stop.load(Ordering::Acquire)
                && let Some(pending) = store.next_pending_delivery()?
            {
                let ticket = store.claim_delivery(
                    self.lock,
                    &pending.input.delivery_id,
                    pending.revision,
                    now,
                )?;
                // Recheck shutdown after intent. Never submitted => proven not-started.
                if self.stop.load(Ordering::Acquire) {
                    store.cancel_unstarted_dispatch(self.lock, &ticket, now)?;
                    return Ok(());
                }
                let input = ticket.input().clone();
                let stop = self.stop.clone();
                match thread::Builder::new()
                    .name("lookout-handoff".into())
                    .spawn(move || crate::runner::run(&input, &stop))
                {
                    Ok(thread) => self.active = Some(Active { ticket, thread }),
                    Err(_) => {
                        store.cancel_unstarted_dispatch(self.lock, &ticket, now)?;
                    }
                }
            }
            Ok(())
        })();
        if result.is_err() {
            self.halt();
        }
        result
    }

    pub fn active_delivery(&self) -> Option<&str> {
        self.active
            .as_ref()
            .map(|a| a.ticket.input().delivery_id.as_str())
    }

    /// Stop claims immediately, cancel a live lane, and leave its intent ambiguous.
    /// Use on any store error, not just a failed outcome commit.
    pub fn halt(&mut self) {
        self.halted = true;
        self.stop.store(true, Ordering::Release);
    }

    /// Join bounded runner cleanup while retaining the borrowed worker lock.
    /// Healthy shutdown persists interruption/facts; store-failed shutdown does
    /// not attempt more writes and leaves intent for startup manual review.
    pub fn shutdown(&mut self, store: &mut Store, now: i64) -> Result<()> {
        self.stop.store(true, Ordering::Release);
        if let Some(active) = self.active.take() {
            let result = joined(active.thread);
            if !self.halted
                && let Err(error) = store.complete_dispatch(self.lock, &active.ticket, result, now)
            {
                self.halt();
                return Err(error);
            }
        }
        Ok(())
    }
}
impl Drop for Dispatcher<'_> {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(active) = self.active.take() {
            let _ = active.thread.join();
        }
    }
}
fn joined(thread: JoinHandle<RunnerResult>) -> RunnerResult {
    thread.join().unwrap_or(RunnerResult {
        outcome: RunnerOutcome::OutcomeUnknown,
        stdin_complete: false,
        exit_code: None,
        signal: None,
        timed_out: false,
    })
}

/// Production control loop. HTTP is finite/synchronous but never waits on a
/// child or transaction; runner deadlines/termination run independently. Service
/// the lane between watches so a slow scan does not postpone every completion.
pub fn run(
    store: &mut Store,
    lock: &WorkerLock,
    source: &impl PollSource,
    stop: Arc<AtomicBool>,
    mut clock: impl FnMut() -> i64,
) -> Result<()> {
    let mut dispatcher = Dispatcher::new(lock, stop.clone());
    let polling = (|| {
        while !stop.load(Ordering::Acquire) {
            dispatcher.step(store, clock())?;
            store.heartbeat(lock, clock())?;
            for watch in store.due(clock())? {
                if stop.load(Ordering::Acquire) {
                    break;
                }
                dispatcher.step(store, clock())?;
                let observation = source.poll(&watch.registration);
                if stop.load(Ordering::Acquire) {
                    break;
                }
                poll_watch(store, &watch, observation, clock())?;
                dispatcher.step(store, clock())?;
            }
            // Idle rescanning is bounded; signals directly cancel the active lane.
            if !stop.load(Ordering::Acquire) {
                thread::sleep(Duration::from_millis(100));
            }
        }
        Ok(())
    })();
    if polling.is_err() {
        dispatcher.halt();
    }
    let cleanup = dispatcher
        .shutdown(store, clock())
        .context("daemon cleanup/outcome persistence failed");
    polling.and(cleanup)
}
