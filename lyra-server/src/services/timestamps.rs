// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! The time user state is stored by, and RFC 3339 rendering and parsing of Unix timestamps.

use std::{
    sync::atomic::{
        AtomicU64,
        Ordering,
    },
    time::{
        SystemTime,
        SystemTimeError,
        UNIX_EPOCH,
    },
};

use time::{
    OffsetDateTime,
    format_description::well_known::Rfc3339,
};

/// How far [`now_ms`] may run ahead of the system clock. Further behind, the clock was set back,
/// and is followed.
const MAX_LEAD_MS: u64 = 1_000;

/// The Unix milliseconds to store what users change by, such as playbacks and bookmarks. Each call
/// returns a later time than the one before, so changes made within a millisecond keep their order
/// where the latest is listed first. Not for scans and other bulk work, whose many calls would run
/// it ahead of the clock.
pub(crate) fn now_ms() -> Result<u64, SystemTimeError> {
    static LAST: AtomicU64 = AtomicU64::new(0);

    let clock = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as u64;
    let last = LAST.update(Ordering::Relaxed, Ordering::Relaxed, |last| {
        time_after(last, clock)
    });
    Ok(time_after(last, clock))
}

/// The time to return at `clock` after `last` was.
fn time_after(last: u64, clock: u64) -> u64 {
    let next = last + 1;
    if next <= clock.saturating_add(MAX_LEAD_MS) {
        next.max(clock)
    } else {
        clock
    }
}

pub(crate) fn unix_secs_to_rfc3339_i64(seconds: i64) -> String {
    OffsetDateTime::from_unix_timestamp(seconds)
        .expect("Unix timestamp seconds should be RFC3339-representable")
        .format(&Rfc3339)
        .expect("RFC3339 formatting should succeed")
}

pub(crate) fn unix_ms_to_rfc3339_u64(milliseconds: u64) -> String {
    unix_ms_to_rfc3339_i128(i128::from(milliseconds))
}

pub(crate) fn unix_ms_to_rfc3339_i64(milliseconds: i64) -> String {
    unix_ms_to_rfc3339_i128(i128::from(milliseconds))
}

/// Unix milliseconds of an RFC 3339 timestamp, or `None` when it doesn't parse. Times before the
/// Unix epoch saturate to 0, which every plausibility bound rejects anyway.
pub(crate) fn rfc3339_to_unix_ms_u64(value: &str) -> Option<u64> {
    let timestamp = OffsetDateTime::parse(value, &Rfc3339).ok()?;
    Some(u64::try_from(timestamp.unix_timestamp_nanos() / 1_000_000).unwrap_or(0))
}

fn unix_ms_to_rfc3339_i128(milliseconds: i128) -> String {
    let nanoseconds = milliseconds
        .checked_mul(1_000_000)
        .expect("Unix timestamp milliseconds should fit in nanoseconds");
    OffsetDateTime::from_unix_timestamp_nanos(nanoseconds)
        .expect("Unix timestamp milliseconds should be RFC3339-representable")
        .format(&Rfc3339)
        .expect("RFC3339 formatting should succeed")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn a_time_is_later_than_the_one_before_unless_the_clock_was_set_back() {
        assert_eq!(time_after(0, 5_000), 5_000);
        assert_eq!(time_after(4_999, 5_000), 5_000);
        assert_eq!(time_after(5_000, 5_000), 5_001);
        assert_eq!(time_after(5_001, 5_000), 5_002);
        assert_eq!(time_after(4_999 + MAX_LEAD_MS, 5_000), 5_000 + MAX_LEAD_MS);
        assert_eq!(time_after(5_000 + MAX_LEAD_MS, 5_000), 5_000);
    }

    #[test]
    fn no_two_calls_return_the_same_time() {
        let calls = || {
            (0..25)
                .map(|_| now_ms().expect("a clock"))
                .collect::<Vec<_>>()
        };
        let times = std::thread::scope(|scope| {
            let threads = [(); 4].map(|()| scope.spawn(calls));
            threads.map(|thread| thread.join().expect("the calls returned"))
        });
        for times in &times {
            assert!(times.is_sorted_by(|before, after| before < after));
        }
        assert_eq!(times.iter().flatten().collect::<HashSet<_>>().len(), 4 * 25);
    }
}
