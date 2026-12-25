// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! How many encodes may run at once. Every running encode, HLS or progressive, holds a
//! permit against `transcoding.max_concurrent` and, for the [`Caller`] it is charged to, against
//! `transcoding.max_concurrent_per_user`. Anonymous callers together get at most half the global
//! pool, rounded down, so authenticated users always keep at least the other half, and at least
//! one encode.
//!
//! An encode well ahead of its listener marks its permit spare. One that needs a permit and
//! finds a limit reached takes a spare one counted against that limit, and the encode it was
//! taken from pauses at its next check, which it may never reach where it is stuck on its input:
//! at most [`MAX_TAKEN`] such encodes run beside those that count. With no spare permit, a
//! progressive encode is refused, and an HLS job waits a short while.

use std::{
    collections::HashMap,
    sync::{
        Arc,
        LazyLock,
        Mutex,
        atomic::{
            AtomicBool,
            Ordering,
        },
    },
    time::Duration,
};

use tokio::sync::Notify;

use crate::services::auth::caller::{
    Account,
    Caller,
};

/// How long a refused request is told to wait before retrying.
pub(crate) const SATURATED_RETRY_AFTER: Duration = Duration::from_secs(5);
/// How long a new HLS job waits for a permit before its request is refused.
const HLS_WAIT: Duration = Duration::from_secs(10);

/// How many permits may be taken from encodes that have yet to notice: as many as the limit is by
/// default, so that even all of its encodes give way at once.
const MAX_TAKEN: usize = 8;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Limits {
    /// `0` means unlimited.
    pub(crate) global: u32,
    /// `0` means unlimited.
    pub(crate) per_user: u32,
}

impl Limits {
    fn current() -> Self {
        let config = crate::services::STATE.config();
        Self {
            global: config.transcoding.max_concurrent,
            per_user: config.transcoding.max_concurrent_per_user,
        }
    }

    /// Whether `account`, running `active` encodes, may start another.
    fn allow(self, account: &Account, active: usize) -> bool {
        match account {
            Account::Caller(_) => below(self.per_user, active),
            // A pool of one leaves anonymous callers none.
            Account::Anonymous => self.global == 0 || active < (self.global / 2) as usize,
        }
    }
}

fn below(limit: u32, active: usize) -> bool {
    limit == 0 || active < limit as usize
}

/// What a permit counts against.
struct Claim {
    accounts: Vec<Account>,
    /// Whether another encode took the permit, which then no longer counts. Changed only under
    /// the capacity's lock.
    taken: AtomicBool,
}

#[derive(Default)]
struct Active {
    total: usize,
    by_account: HashMap<Account, usize>,
    /// The claims of the permits marked spare, the one marked longest ago first.
    spare: Vec<Arc<Claim>>,
    /// How many permits were taken from encodes that still hold them.
    taken: usize,
}

impl Active {
    fn count(&self, account: &Account) -> usize {
        self.by_account.get(account).copied().unwrap_or(0)
    }

    fn claim(&mut self, accounts: Vec<Account>) -> Arc<Claim> {
        for account in &accounts {
            *self.by_account.entry(account.clone()).or_default() += 1;
        }
        self.total += 1;
        Arc::new(Claim {
            accounts,
            taken: AtomicBool::new(false),
        })
    }

    fn unmark_spare(&mut self, claim: &Arc<Claim>) {
        self.spare.retain(|spare| !Arc::ptr_eq(spare, claim));
    }

    fn release(&mut self, claim: &Claim) {
        self.total -= 1;
        for account in &claim.accounts {
            if let Some(count) = self.by_account.get_mut(account) {
                *count -= 1;
                if *count == 0 {
                    self.by_account.remove(account);
                }
            }
        }
    }

    /// Counts an encode charged to `caller`, taking a spare permit where the global limit, the
    /// caller's, or the anonymous callers' together is reached, or refuses it when there is none
    /// to take.
    fn admit(&mut self, limits: Limits, caller: &Caller) -> Result<Arc<Claim>, Saturated> {
        let accounts = caller.accounts().collect::<Vec<_>>();
        for account in &accounts {
            if !limits.allow(account, self.count(account)) && !self.take_spare(Some(account)) {
                return Err(Saturated {
                    at_own_limit: matches!(account, Account::Caller(Caller::User(_)))
                        .then(|| caller.clone()),
                });
            }
        }
        if !below(limits.global, self.total) && !self.take_spare(None) {
            return Err(Saturated::default());
        }
        Ok(self.claim(accounts))
    }

    /// Takes a spare permit, one charged to `account` if given, and tells whether there was one
    /// to take.
    fn take_spare(&mut self, account: Option<&Account>) -> bool {
        if self.taken >= MAX_TAKEN {
            return false;
        }
        let found = self
            .spare
            .iter()
            .position(|claim| account.is_none_or(|account| claim.accounts.contains(account)));
        let Some(at) = found else {
            return false;
        };
        let claim = self.spare.remove(at);
        claim.taken.store(true, Ordering::Relaxed);
        self.taken += 1;
        self.release(&claim);
        true
    }
}

#[derive(Default)]
pub(crate) struct TranscodeCapacity {
    active: Mutex<Active>,
    changed: Notify,
}

/// A running encode's claim on capacity, released when dropped.
pub(crate) struct TranscodePermit {
    capacity: Arc<TranscodeCapacity>,
    claim: Arc<Claim>,
}

impl TranscodePermit {
    pub(crate) fn is_charged_to(&self, caller: &Caller) -> bool {
        self.claim
            .accounts
            .iter()
            .any(|account| matches!(account, Account::Caller(charged) if charged == caller))
    }

    /// Charges the permit to one of `callers` instead, the first with room for the encode, and
    /// returns it, no longer spare. Lets it go where none has, or where it was taken.
    pub(crate) fn charged_to_one_of(mut self, callers: &[Caller]) -> Option<Self> {
        let limits = Limits::current();
        let capacity = Arc::clone(&self.capacity);
        let mut active = capacity.lock();
        if self.claim.taken.load(Ordering::Relaxed) {
            return None;
        }
        active.unmark_spare(&self.claim);
        active.release(&self.claim);
        let charged = (callers.iter()).find_map(|caller| active.admit(limits, caller).ok());
        let found = charged.is_some();
        self.claim = charged.unwrap_or_else(|| active.claim(Vec::new()));
        drop(active);
        capacity.changed.notify_waiters();
        found.then_some(self)
    }

    /// Marks the permit as one another encode may take, or no longer so, and tells whether it is
    /// still held: its encode must pause once it was taken.
    pub(crate) fn set_spare(&self, spare: bool) -> bool {
        {
            let mut active = self.capacity.lock();
            if self.claim.taken.load(Ordering::Relaxed) {
                return false;
            }
            let at = (active.spare.iter()).position(|claim| Arc::ptr_eq(claim, &self.claim));
            match (at, spare) {
                (None, true) => active.spare.push(Arc::clone(&self.claim)),
                (Some(at), false) => {
                    active.spare.remove(at);
                    return true;
                }
                _ => return true,
            }
        }
        self.capacity.changed.notify_waiters();
        true
    }
}

impl Drop for TranscodePermit {
    fn drop(&mut self) {
        {
            let mut active = self.capacity.lock();
            if self.claim.taken.load(Ordering::Relaxed) {
                active.taken -= 1;
            } else {
                active.unmark_spare(&self.claim);
                active.release(&self.claim);
            }
        }
        self.capacity.changed.notify_waiters();
    }
}

/// No permit was free: the server, the caller, or anonymous callers together are at their limit.
#[derive(Debug, Default, thiserror::Error)]
#[error("too many transcodes are running; retry shortly")]
pub(crate) struct Saturated {
    /// The caller, when it is a user and its own limit refused it. Anonymous callers can share an
    /// address, so their encodes are never anyone's own.
    pub(crate) at_own_limit: Option<Caller>,
}

static CAPACITY: LazyLock<Arc<TranscodeCapacity>> =
    LazyLock::new(|| Arc::new(TranscodeCapacity::default()));

/// How many times an encode found no permit free and waited for one.
#[cfg(test)]
pub(crate) static PERMIT_WAITS: LazyLock<tokio::sync::watch::Sender<usize>> =
    LazyLock::new(|| tokio::sync::watch::Sender::new(0));

impl TranscodeCapacity {
    fn lock(&self) -> std::sync::MutexGuard<'_, Active> {
        self.active.lock().expect("transcode capacity poisoned")
    }

    /// Waits for a permit charged to one of `callers`, whichever has room first, rereading the
    /// limits whenever capacity changes: as [`Self::try_acquire`] gives it, or for a `spare` one
    /// only while no limit is reached.
    async fn acquire(
        self: &Arc<Self>,
        limits: impl Fn() -> Limits,
        callers: &[Caller],
        spare: bool,
    ) -> TranscodePermit {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let acquired = callers.iter().find_map(|caller| {
                if spare {
                    self.try_acquire_spare(limits(), caller)
                } else {
                    self.try_acquire(limits(), caller).ok()
                }
            });
            if let Some(permit) = acquired {
                return permit;
            }
            #[cfg(test)]
            PERMIT_WAITS.send_modify(|waits| *waits += 1);
            changed.await;
        }
    }

    fn permit(self: &Arc<Self>, claim: Arc<Claim>) -> TranscodePermit {
        TranscodePermit {
            capacity: Arc::clone(self),
            claim,
        }
    }

    /// A permit for an encode charged to `caller`, as [`Active::admit`] counts it.
    pub(crate) fn try_acquire(
        self: &Arc<Self>,
        limits: Limits,
        caller: &Caller,
    ) -> Result<TranscodePermit, Saturated> {
        let claim = self.lock().admit(limits, caller)?;
        Ok(self.permit(claim))
    }

    /// A permit marked spare from the start, which takes no one's.
    fn try_acquire_spare(
        self: &Arc<Self>,
        limits: Limits,
        caller: &Caller,
    ) -> Option<TranscodePermit> {
        let accounts = caller.accounts().collect::<Vec<_>>();
        let mut active = self.lock();
        let free = below(limits.global, active.total)
            && (accounts.iter()).all(|account| limits.allow(account, active.count(account)));
        free.then(|| {
            let claim = active.claim(accounts);
            active.spare.push(Arc::clone(&claim));
            self.permit(claim)
        })
    }
}

/// Wakes encodes waiting for a permit, after the limits change.
pub(crate) fn notify_changed() {
    CAPACITY.changed.notify_waiters();
}

/// Waits for a permit for a new HLS job charged to `caller`, refusing it when none comes free
/// within a short while from `asked_at`.
pub(crate) async fn acquire_for_new_job(
    caller: &Caller,
    asked_at: tokio::time::Instant,
) -> Result<TranscodePermit, Saturated> {
    tokio::time::timeout_at(
        asked_at + HLS_WAIT,
        CAPACITY.acquire(Limits::current, std::slice::from_ref(caller), false),
    )
    .await
    .map_err(|_| Saturated::default())
}

/// Waits for a permit for an HLS job's encode to go on, charged to one of `callers`, whichever has
/// room first: a `spare` one for an encode well ahead of its listeners.
pub(crate) async fn acquire_to_resume(callers: &[Caller], spare: bool) -> TranscodePermit {
    CAPACITY.acquire(Limits::current, callers, spare).await
}

/// A permit for a progressive encode charged to `caller`, without waiting.
pub(crate) fn try_acquire_for(caller: &Caller) -> Result<TranscodePermit, Saturated> {
    CAPACITY.try_acquire(Limits::current(), caller)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::auth::caller::ClientAddress;
    use std::sync::atomic::{
        AtomicU32,
        Ordering,
    };

    fn limits(global: u32, per_user: u32) -> Limits {
        Limits { global, per_user }
    }

    fn user(name: &str) -> Caller {
        Caller::User(name.to_string())
    }

    fn client(raw: &str) -> Caller {
        Caller::Client(ClientAddress::new(raw.parse().expect("valid ip")))
    }

    fn unknown() -> Caller {
        Caller::Client(ClientAddress::default())
    }

    #[tokio::test]
    async fn waiting_permits_track_jobs_across_limit_changes() {
        let capacity = Arc::new(TranscodeCapacity::default());
        let limit = AtomicU32::new(0);
        let current = || limits(limit.load(Ordering::Relaxed), 0);
        let amy = user("amy");
        let first = capacity
            .acquire(current, std::slice::from_ref(&amy), false)
            .await;
        let second = capacity
            .acquire(current, std::slice::from_ref(&amy), false)
            .await;
        limit.store(1, Ordering::Relaxed);
        let queued = capacity.acquire(current, std::slice::from_ref(&amy), false);
        tokio::pin!(queued);
        assert!(futures::poll!(queued.as_mut()).is_pending());
        drop(first);
        assert!(futures::poll!(queued.as_mut()).is_pending());
        drop(second);
        let third = queued.await;

        {
            let cancelled = capacity.acquire(current, std::slice::from_ref(&amy), false);
            tokio::pin!(cancelled);
            assert!(futures::poll!(cancelled.as_mut()).is_pending());
        }
        assert_eq!(capacity.lock().total, 1);
        let queued = capacity.acquire(current, std::slice::from_ref(&amy), false);
        tokio::pin!(queued);
        assert!(futures::poll!(queued.as_mut()).is_pending());
        limit.store(2, Ordering::Relaxed);
        capacity.changed.notify_waiters();
        let fourth = queued.await;
        let queued = capacity.acquire(current, std::slice::from_ref(&amy), false);
        tokio::pin!(queued);
        assert!(futures::poll!(queued.as_mut()).is_pending());
        limit.store(0, Ordering::Relaxed);
        capacity.changed.notify_waiters();
        let fifth = queued.await;
        assert_eq!(capacity.lock().total, 3);
        drop((third, fourth, fifth));
        assert_eq!(capacity.lock().total, 0);
    }

    #[test]
    fn refusals_apply_the_global_and_per_user_limits() {
        let capacity = Arc::new(TranscodeCapacity::default());
        let limits = limits(3, 2);

        let first = capacity.try_acquire(limits, &user("amy")).expect("free");
        let second = capacity.try_acquire(limits, &user("amy")).expect("free");
        assert!(
            capacity
                .try_acquire(limits, &user("amy"))
                .is_err_and(|refused| refused.at_own_limit == Some(user("amy")))
        );
        let other = capacity.try_acquire(limits, &user("bob")).expect("free");
        assert!(
            capacity
                .try_acquire(limits, &unknown())
                .is_err_and(|refused| refused.at_own_limit.is_none()),
            "the global limit binds anonymous encodes"
        );

        drop(first);
        let third = capacity.try_acquire(limits, &user("amy")).expect("freed");
        drop((second, third, other));
        let active = capacity.lock();
        assert_eq!(active.total, 0);
        assert!(active.by_account.is_empty());
    }

    #[test]
    fn anonymous_encodes_share_one_allowance() {
        let capacity = Arc::new(TranscodeCapacity::default());
        let limits = limits(10, 2);

        let held = [
            capacity.try_acquire(limits, &unknown()).expect("free"),
            capacity.try_acquire(limits, &unknown()).expect("free"),
        ];
        assert!(
            capacity
                .try_acquire(limits, &unknown())
                .is_err_and(|refused| refused.at_own_limit.is_none()),
            "anonymous encodes are limited like one user's"
        );
        let user = capacity
            .try_acquire(limits, &user("amy"))
            .expect("users are unaffected");
        drop((held, user));
        assert!(capacity.lock().by_account.is_empty());
    }

    #[tokio::test]
    async fn waiting_permits_share_the_global_limit_with_refusals() {
        let capacity = Arc::new(TranscodeCapacity::default());
        let limits = limits(1, 0);
        let amy = user("amy");

        let hls = capacity
            .acquire(|| limits, std::slice::from_ref(&amy), false)
            .await;
        assert!(capacity.try_acquire(limits, &user("amy")).is_err());
        drop(hls);
        let progressive = capacity.try_acquire(limits, &user("amy")).expect("freed");
        let queued = capacity.acquire(|| limits, std::slice::from_ref(&amy), false);
        tokio::pin!(queued);
        assert!(futures::poll!(queued.as_mut()).is_pending());
        drop(progressive);
        drop(queued.await);
    }

    #[test]
    fn anonymous_clients_together_get_half_the_pool() {
        let capacity = Arc::new(TranscodeCapacity::default());
        let limits = limits(4, 3);

        let rotating = [
            capacity
                .try_acquire(limits, &client("2001:db8::1"))
                .expect("free"),
            capacity
                .try_acquire(limits, &client("203.0.113.1"))
                .expect("free"),
        ];
        assert!(
            capacity
                .try_acquire(limits, &client("203.0.113.2"))
                .is_err_and(|refused| refused.at_own_limit.is_none()),
            "anonymous clients never take more than half of the pool"
        );
        let user = capacity
            .try_acquire(limits, &user("amy"))
            .expect("users keep the rest");
        drop((rotating, user));
        let active = capacity.lock();
        assert_eq!(active.total, 0);
        assert!(active.by_account.is_empty());
    }

    #[test]
    fn users_keep_an_encode_however_small_the_pool() {
        let capacity = Arc::new(TranscodeCapacity::default());

        assert!(
            capacity.try_acquire(limits(1, 0), &unknown()).is_err(),
            "a pool of one is the users'"
        );
        let anonymous = capacity
            .try_acquire(limits(3, 0), &unknown())
            .expect("a pool of three spares one");
        assert!(capacity.try_acquire(limits(3, 0), &unknown()).is_err());
        let users = [
            capacity
                .try_acquire(limits(3, 0), &user("amy"))
                .expect("free"),
            capacity
                .try_acquire(limits(3, 0), &user("bob"))
                .expect("free"),
        ];
        let unlimited = capacity
            .try_acquire(limits(0, 0), &unknown())
            .expect("an unlimited pool limits no one");
        drop((anonymous, users, unlimited));
    }

    #[test]
    fn a_spare_permit_is_taken_once_a_limit_is_reached() {
        let capacity = Arc::new(TranscodeCapacity::default());
        let limits = limits(2, 1);

        let amy = capacity.try_acquire(limits, &user("amy")).expect("free");
        assert!(amy.set_spare(true));
        let bob = capacity.try_acquire(limits, &user("bob")).expect("free");
        assert!(amy.set_spare(true), "nobody needed it yet");
        assert!(
            capacity.try_acquire(limits, &user("bob")).is_err(),
            "another user's spare permit doesn't lift one's own limit"
        );
        assert!(amy.set_spare(true));

        let carol = capacity.try_acquire(limits, &user("carol")).expect("taken");
        assert!(!amy.set_spare(false), "its encode finds it gone");
        assert!(capacity.try_acquire(limits, &user("dave")).is_err());
        drop(amy);
        assert_eq!(capacity.lock().total, 2, "a taken permit counts once");

        assert!(bob.set_spare(true));
        assert!(bob.set_spare(false), "its listener caught up");
        assert!(capacity.try_acquire(limits, &user("dave")).is_err());
        assert!(bob.set_spare(true));
        let next = capacity
            .try_acquire(limits, &user("bob"))
            .expect("one's own spare permit makes room for one's next encode");
        assert!(!bob.set_spare(true));
        drop((bob, carol, next));
        let active = capacity.lock();
        assert_eq!(active.total, 0);
        assert!(active.by_account.is_empty() && active.spare.is_empty());
    }

    /// An encode stuck where it never finds its permit taken doesn't make room for others without
    /// end.
    #[tokio::test]
    async fn encodes_whose_permits_were_taken_are_bounded_until_they_notice() {
        let capacity = Arc::new(TranscodeCapacity::default());
        let limits = limits(1, 0);
        let amy = user("amy");
        let mut stuck = std::iter::from_fn(|| capacity.try_acquire(limits, &amy).ok())
            .inspect(|permit| assert!(permit.set_spare(true)))
            .take(100)
            .collect::<Vec<_>>();
        assert_eq!(stuck.len(), 1 + MAX_TAKEN);

        let next = capacity.acquire(|| limits, std::slice::from_ref(&amy), false);
        tokio::pin!(next);
        assert!(futures::poll!(next.as_mut()).is_pending());
        stuck.remove(0);
        let next = next.await;
        drop((next, stuck));
        assert_eq!(capacity.lock().total, 0);
    }

    #[tokio::test]
    async fn an_encode_ahead_waits_for_a_free_permit_and_one_behind_takes_a_spare_one() {
        let capacity = Arc::new(TranscodeCapacity::default());
        let one = || limits(1, 0);
        let (amy, bob) = (user("amy"), user("bob"));

        let running = capacity
            .acquire(one, std::slice::from_ref(&amy), true)
            .await;
        let ahead = capacity.acquire(one, std::slice::from_ref(&bob), true);
        tokio::pin!(ahead);
        assert!(futures::poll!(ahead.as_mut()).is_pending());
        assert!(running.set_spare(false));
        let behind = capacity.acquire(one, std::slice::from_ref(&bob), false);
        tokio::pin!(behind);
        assert!(futures::poll!(behind.as_mut()).is_pending());
        // Marking the permit spare wakes the wait that may take it, and not the other.
        assert!(running.set_spare(true));
        assert!(futures::poll!(ahead.as_mut()).is_pending());
        let taken = behind.await;
        assert!(!running.set_spare(true));
        drop(taken);
        assert!(
            ahead.await.set_spare(false),
            "a freed permit is the waiting encode's"
        );
        assert_eq!(capacity.lock().total, 0);
    }
}
