//! A member's hold on its group: its membership and its partition locks,
//! given back by a watchdog thread when the application stops calling
//! `poll` for longer than `max_poll_interval`, like a Kafka consumer whose
//! `max.poll.interval.ms` elapsed.
//!
//! Another process cannot take a partition from a stuck member: ownership is
//! a `flock`, which the OS never lets another process steal. So the member
//! gives its partitions back itself, from a thread that keeps running while
//! the application's code is stuck. Kafka clients do the same with their
//! heartbeat thread. A frozen process (stopped, in a debugger) gives nothing
//! back.

use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use super::membership::Membership;
use crate::error::Result;
use crate::lock::FileLock;

/// A partition, as `(index of its topic in the subscription, partition)`.
pub(super) type PartitionKey = (usize, u32);

#[derive(Debug)]
struct State {
    /// The lock of each owned partition. Declared before `membership`:
    /// partitions are released before leaving the group.
    partitions: Vec<(PartitionKey, FileLock)>,
    /// `None` once the member left the group, until it joins again.
    membership: Option<Membership>,
    /// The consumer is in `poll` or `commit`: never leave meanwhile.
    busy: bool,
    /// When the last `poll` returned.
    last_poll: Instant,
    /// The consumer is dropped: the watchdog stops.
    stopping: bool,
}

#[derive(Debug)]
struct Shared {
    state: Mutex<State>,
    /// Wakes the watchdog: a call ended, or the consumer is dropped.
    wake: Condvar,
}

/// A poisoned lock (a panic while it was held) leaves a usable state: every
/// change to `State` is a single assignment or push.
fn lock(shared: &Shared) -> MutexGuard<'_, State> {
    shared.state.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The membership and partition locks of a consumer, watched by a thread
/// when `max_poll_interval` is set.
#[derive(Debug)]
pub(super) struct Session {
    shared: Arc<Shared>,
    watchdog: Option<JoinHandle<()>>,
}

impl Session {
    /// Starts holding `membership`, and watching the time between two
    /// `poll`s if `max_poll_interval` is set.
    pub(super) fn start(
        membership: Membership,
        max_poll_interval: Option<Duration>,
    ) -> Result<Self> {
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                partitions: Vec::new(),
                membership: Some(membership),
                busy: false,
                last_poll: Instant::now(),
                stopping: false,
            }),
            wake: Condvar::new(),
        });
        let watchdog = match max_poll_interval {
            Some(interval) => Some(
                thread::Builder::new()
                    .name("mojay-poll-watchdog".into())
                    .spawn({
                        let shared = Arc::clone(&shared);
                        move || watch(&shared, interval)
                    })?,
            ),
            None => None,
        };
        Ok(Self { shared, watchdog })
    }

    /// Marks the start of a `poll` (`resets_timer`) or a `commit`: the
    /// member never leaves its group until the returned guard is dropped.
    /// Only a `poll` restarts the time limit when it ends.
    ///
    /// Returns whether the member left its group since the last call.
    pub(super) fn begin(&self, resets_timer: bool) -> (Call, bool) {
        let mut state = lock(&self.shared);
        state.busy = true;
        let left = state.membership.is_none();
        let call = Call {
            shared: Arc::clone(&self.shared),
            resets_timer,
        };
        (call, left)
    }

    /// Joins the group again, after leaving it.
    pub(super) fn rejoin(&self, membership: Membership) {
        lock(&self.shared).membership = Some(membership);
    }

    /// The live members of the group, oldest first, and this member's
    /// identifier. `None` if it left the group.
    pub(super) fn members(&self) -> Result<Option<(Vec<String>, String)>> {
        let state = lock(&self.shared);
        let Some(membership) = &state.membership else {
            return Ok(None);
        };
        Ok(Some((
            membership.living_members()?,
            membership.id().to_string(),
        )))
    }

    /// Keeps the lock of a partition this member now owns.
    pub(super) fn hold(&self, key: PartitionKey, lock_file: FileLock) {
        lock(&self.shared).partitions.push((key, lock_file));
    }

    /// Releases the lock of a partition handed over to another member.
    pub(super) fn release(&self, key: PartitionKey) {
        lock(&self.shared)
            .partitions
            .retain(|(held, _)| *held != key);
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        lock(&self.shared).stopping = true;
        self.shared.wake.notify_all();
        if let Some(watchdog) = self.watchdog.take() {
            // The watchdog does not panic in normal operation; if it did,
            // there is nothing left to stop.
            let _ = watchdog.join();
        }
    }
}

/// A `poll` or `commit` in progress: the member stays in its group until it
/// ends.
#[derive(Debug)]
pub(super) struct Call {
    shared: Arc<Shared>,
    resets_timer: bool,
}

impl Drop for Call {
    fn drop(&mut self) {
        let mut state = lock(&self.shared);
        state.busy = false;
        if self.resets_timer {
            state.last_poll = Instant::now();
        }
        drop(state);
        self.shared.wake.notify_all();
    }
}

/// The watchdog: leaves the group once `interval` has passed since the last
/// `poll` returned, unless a call is in progress.
fn watch(shared: &Shared, interval: Duration) {
    let mut state = lock(shared);
    loop {
        if state.stopping {
            return;
        }
        if state.busy || state.membership.is_none() {
            state = shared
                .wake
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
            continue;
        }
        let deadline = state.last_poll + interval;
        let now = Instant::now();
        if now >= deadline {
            // No commit: the application may still be processing what the
            // last `poll` returned. The new owners resume from the last
            // commit (at-least-once).
            state.partitions.clear();
            state.membership = None;
            continue;
        }
        state = shared
            .wake
            .wait_timeout(state, deadline - now)
            .unwrap_or_else(PoisonError::into_inner)
            .0;
    }
}
