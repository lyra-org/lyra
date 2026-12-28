// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! When a provider whose last lookup left nothing to store is asked about the track again.

use lyra_db::lyrics::lookups::{
    LookupAnswer,
    LyricsLookup,
};

const HOUR_MS: u64 = 60 * 60 * 1000;
/// The wait after a lookup that found nothing usable; each one in a row doubles it.
const NOTHING_USABLE_WAIT_MS: u64 = HOUR_MS;
const NOTHING_USABLE_MAX_WAIT_MS: u64 = 24 * HOUR_MS;
const INSTRUMENTAL_WAIT_MS: u64 = 7 * 24 * HOUR_MS;

/// The wait after `answer`, given `streak` times in a row, when the provider names none.
fn default_wait_ms(answer: LookupAnswer, streak: u64) -> u64 {
    match answer {
        LookupAnswer::NothingUsable => {
            let doublings = u32::try_from(streak.saturating_sub(1)).unwrap_or(u32::MAX);
            NOTHING_USABLE_WAIT_MS
                .saturating_mul(2_u64.saturating_pow(doublings))
                .min(NOTHING_USABLE_MAX_WAIT_MS)
        }
        LookupAnswer::Instrumental => INSTRUMENTAL_WAIT_MS,
    }
}

/// Whether the wait after `lookup` still runs, for a lookup with the same inputs. An answer from
/// the future, as after the clock went back, holds nothing up.
pub(super) fn is_waiting(lookup: &LyricsLookup, now_ms: u64) -> bool {
    now_ms
        .checked_sub(lookup.answered_at_ms)
        .is_some_and(|elapsed| elapsed < lookup.wait_ms)
}

/// The lookup to store for `answer`, over the provider's `previous` one for the track. The wait is
/// `retry_after_ms` when the provider named one.
pub(super) fn next_lookup(
    previous: Option<&LyricsLookup>,
    provider_id: &str,
    inputs: &str,
    answer: LookupAnswer,
    retry_after_ms: Option<u64>,
    now_ms: u64,
) -> LyricsLookup {
    let streak = previous
        .filter(|previous| previous.answer == answer && previous.inputs == inputs)
        .map_or(0, |previous| previous.streak)
        .saturating_add(1);
    LyricsLookup {
        db_id: None,
        provider_id: provider_id.to_string(),
        inputs: inputs.to_string(),
        answer,
        streak,
        answered_at_ms: now_ms,
        wait_ms: retry_after_ms.unwrap_or_else(|| default_wait_ms(answer, streak)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: u64 = 1_000_000;

    fn after(previous: Option<&LyricsLookup>, inputs: &str, answer: LookupAnswer) -> LyricsLookup {
        next_lookup(previous, "provider", inputs, answer, None, NOW)
    }

    #[test]
    fn waits_double_up_to_a_day_while_nothing_is_usable() {
        let mut previous = None;
        let mut hours = Vec::new();
        for _ in 0..7 {
            let lookup = after(previous.as_ref(), "song", LookupAnswer::NothingUsable);
            hours.push(lookup.wait_ms / HOUR_MS);
            previous = Some(lookup);
        }
        assert_eq!(hours, [1, 2, 4, 8, 16, 24, 24]);

        let long_streak = LyricsLookup {
            streak: u64::MAX - 1,
            ..previous.expect("lookup")
        };
        let next = after(Some(&long_streak), "song", LookupAnswer::NothingUsable);
        assert_eq!(next.wait_ms, NOTHING_USABLE_MAX_WAIT_MS);
    }

    #[test]
    fn a_streak_ends_with_another_answer_or_other_inputs() {
        let first = after(None, "song", LookupAnswer::NothingUsable);
        let second = after(Some(&first), "song", LookupAnswer::NothingUsable);
        assert_eq!(second.streak, 2);

        let renamed = after(Some(&second), "renamed", LookupAnswer::NothingUsable);
        assert_eq!(renamed.streak, 1);
        let instrumental = after(Some(&second), "song", LookupAnswer::Instrumental);
        assert_eq!(instrumental.streak, 1);
        assert_eq!(instrumental.wait_ms, 7 * 24 * HOUR_MS);
        let missed = after(Some(&instrumental), "song", LookupAnswer::NothingUsable);
        assert_eq!(missed.wait_ms, HOUR_MS);
    }

    #[test]
    fn a_wait_the_provider_names_replaces_the_default_for_that_answer() {
        let named = |previous, answer, wait| {
            next_lookup(previous, "provider", "song", answer, Some(wait), NOW)
        };
        let longer = named(None, LookupAnswer::NothingUsable, 30 * 24 * HOUR_MS);
        assert_eq!(longer.wait_ms, 30 * 24 * HOUR_MS);
        let none = named(Some(&longer), LookupAnswer::NothingUsable, 0);
        assert!(!is_waiting(&none, NOW));
        let shorter = named(None, LookupAnswer::Instrumental, 1);
        assert_eq!(shorter.wait_ms, 1);

        let unnamed = after(Some(&none), "song", LookupAnswer::NothingUsable);
        assert_eq!(unnamed.wait_ms, 4 * HOUR_MS, "the third miss in a row");
    }

    #[test]
    fn a_wait_ends_at_its_length_and_never_starts_in_the_future() {
        let lookup = after(None, "song", LookupAnswer::NothingUsable);
        assert!(is_waiting(&lookup, NOW));
        assert!(is_waiting(&lookup, NOW + HOUR_MS - 1));
        assert!(!is_waiting(&lookup, NOW + HOUR_MS));
        assert!(!is_waiting(&lookup, NOW - 1));
    }
}
