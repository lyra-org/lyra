// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! How long a lyrics handler is left alone, about any track, once its service refuses lookups for
//! now.

use std::{
    sync::{
        Mutex,
        PoisonError,
    },
    time::Duration,
};

use futures::FutureExt;
use tokio::{
    sync::Notify,
    time::Instant,
};

/// The pause when the provider names none.
const DEFAULT_PAUSE: Duration = Duration::from_secs(60);
const MIN_PAUSE: Duration = Duration::from_secs(1);
const MAX_PAUSE: Duration = Duration::from_secs(30 * 24 * 60 * 60);

#[derive(Debug, Default)]
pub(crate) struct Pause {
    until: Mutex<Option<Instant>>,
    catch_up: Notify,
}

impl Pause {
    /// Pauses for as long as the provider named, within bounds, and returns for how long.
    pub(super) fn begin(&self, retry_after_ms: Option<u64>) -> Duration {
        let pause = retry_after_ms.map_or(DEFAULT_PAUSE, |ms| {
            Duration::from_millis(ms).clamp(MIN_PAUSE, MAX_PAUSE)
        });
        *self.until.lock().unwrap_or_else(PoisonError::into_inner) = Some(Instant::now() + pause);
        pause
    }

    fn until(&self) -> Option<Instant> {
        self.until
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .filter(|until| *until > Instant::now())
    }

    pub(super) fn is_on(&self) -> bool {
        self.until().is_some()
    }

    /// Waits until the handler may be called again.
    pub(super) async fn ended(&self) {
        while let Some(until) = self.until() {
            tokio::time::sleep_until(until).await;
        }
    }

    /// Asks for a rescan after the pause, for a lookup it left undone.
    pub(super) fn request_catch_up(&self) {
        self.catch_up.notify_one();
    }

    /// Waits until a rescan was asked for and the pause is over. One rescan serves every request
    /// made by then; a later one counts for the next wait.
    pub(super) async fn catch_up_due(&self) {
        self.catch_up.notified().await;
        self.ended().await;
        let _ = self.catch_up.notified().now_or_never();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_pause_lasts_as_long_as_named_within_bounds() {
        let pause = Pause::default();
        assert!(!pause.is_on());
        pause.ended().await;

        for (named, lasts) in [
            (None, DEFAULT_PAUSE),
            (Some(0), MIN_PAUSE),
            (Some(90_000), Duration::from_secs(90)),
            (Some(u64::MAX), MAX_PAUSE),
        ] {
            let started = Instant::now();
            assert_eq!(pause.begin(named), lasts);
            assert!(pause.is_on());
            pause.ended().await;
            assert!(!pause.is_on());
            let slept = started.elapsed();
            assert!(slept >= lasts && slept < lasts + MIN_PAUSE, "{slept:?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn one_catch_up_serves_every_request_made_during_a_pause() {
        let pause = Pause::default();
        pause.begin(Some(5_000));
        pause.request_catch_up();
        tokio::join!(pause.catch_up_due(), async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            pause.request_catch_up();
        });
        assert!(!pause.is_on());
        let next = tokio::time::timeout(DEFAULT_PAUSE, pause.catch_up_due()).await;
        assert!(next.is_err());

        pause.request_catch_up();
        pause.catch_up_due().await;
    }
}
