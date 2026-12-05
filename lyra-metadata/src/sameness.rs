// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Whether two copies at one disc and track position are the same track. A scan folds the copies
//! of one assembled release by it, and a merge the tracks of the releases it joins, so both
//! stages decide alike.

use std::collections::HashSet;

use crate::artists::normalize_unicode_nfkc;

/// How far apart two copies' lengths may be: encoders pad and trim a little at either end.
pub const DURATION_TOLERANCE_MS: u64 = 2_000;
/// How far apart a CUE segment's length may be from another copy's: a sheet's index points place
/// a pregap on either side of a cut.
pub const CUE_DURATION_TOLERANCE_MS: u64 = 4_000;

/// What sameness compares of one copy of a track.
#[derive(Clone, Copy, Debug)]
pub struct TrackFacts<'a> {
    pub title: Option<&'a str>,
    pub duration_ms: Option<u64>,
    pub artists: &'a [String],
    /// The copy is a CUE sheet's segment of a larger file.
    pub cue_segment: bool,
}

/// A title as copies compare it: compatibility forms folded, case ignored, and every run of
/// punctuation and spacing read as one space, so `Don’t Stop` and `don't stop` match while
/// `Song (Live)` and `Song` don't.
pub fn normalize_title(title: &str) -> String {
    let mut normalized = String::with_capacity(title.len());
    let mut pending_space = false;
    for ch in normalize_unicode_nfkc(title)
        .chars()
        .flat_map(char::to_lowercase)
    {
        if ch.is_alphanumeric() {
            if pending_space && !normalized.is_empty() {
                normalized.push(' ');
            }
            pending_space = false;
            normalized.push(ch);
        } else if ch.is_whitespace() || !matches!(ch, '\'' | '’' | '‘' | '`') {
            pending_space = true;
        }
    }
    normalized
}

/// Whether two lengths are close enough for copies of one track.
pub fn durations_close(left_ms: u64, right_ms: u64, cue_segment: bool) -> bool {
    let tolerance = if cue_segment {
        CUE_DURATION_TOLERANCE_MS
    } else {
        DURATION_TOLERANCE_MS
    };
    left_ms.abs_diff(right_ms) <= tolerance
}

/// Whether two credit lists can name the same track's artists: either lists none, or they share
/// one, as tags that credit a featured artist apart and tags that leave it in the title do.
pub fn artists_compatible(left: &[String], right: &[String]) -> bool {
    let names = |artists: &[String]| -> HashSet<String> {
        artists
            .iter()
            .map(|artist| normalize_title(artist))
            .filter(|artist| !artist.is_empty())
            .collect()
    };
    let (left, right) = (names(left), names(right));
    left.is_empty() || right.is_empty() || !left.is_disjoint(&right)
}

/// Whether two copies at one position are the same track: the same title, close lengths and
/// compatible artists. A copy without a title or a length is no evidence either way, so it is
/// never the same as another.
pub fn same_track(left: &TrackFacts<'_>, right: &TrackFacts<'_>) -> bool {
    let (Some(left_title), Some(right_title)) = (left.title, right.title) else {
        return false;
    };
    let (left_title, right_title) = (normalize_title(left_title), normalize_title(right_title));
    if left_title.is_empty() || left_title != right_title {
        return false;
    }
    let (Some(left_ms), Some(right_ms)) = (left.duration_ms, right.duration_ms) else {
        return false;
    };
    durations_close(left_ms, right_ms, left.cue_segment || right.cue_segment)
        && artists_compatible(left.artists, right.artists)
}

/// Whether two copies at one position are different tracks: both give their title and length,
/// and they aren't the same track. A copy missing either fact tells nothing.
pub fn different_tracks(left: &TrackFacts<'_>, right: &TrackFacts<'_>) -> bool {
    let known = |facts: &TrackFacts<'_>| {
        facts
            .title
            .is_some_and(|title| !normalize_title(title).is_empty())
            && facts.duration_ms.is_some()
    };
    known(left) && known(right) && !same_track(left, right)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn facts<'a>(title: &'a str, duration_ms: u64, artists: &'a [String]) -> TrackFacts<'a> {
        TrackFacts {
            title: Some(title),
            duration_ms: Some(duration_ms),
            artists,
            cue_segment: false,
        }
    }

    #[test]
    fn titles_compare_without_case_punctuation_or_compatibility_forms() {
        assert_eq!(normalize_title("  Don’t  Stop!! "), "dont stop");
        assert_eq!(normalize_title("don't stop"), "dont stop");
        assert_eq!(normalize_title("ＡＢＣ"), "abc");
        assert_ne!(normalize_title("Song (Live)"), normalize_title("Song"));
        assert_eq!(normalize_title("Rock-and-Roll"), "rock and roll");
    }

    #[test]
    fn only_copies_giving_their_titles_and_lengths_differ() {
        let artists = vec!["Artist".to_string()];
        let one = facts("One", 200_000, &artists);
        let two = facts("Two", 200_000, &artists);
        assert!(different_tracks(&one, &two));
        assert!(!different_tracks(&one, &one));
        let untitled = TrackFacts { title: None, ..two };
        let unprobed = TrackFacts {
            duration_ms: None,
            ..two
        };
        assert!(!different_tracks(&one, &untitled));
        assert!(!different_tracks(&unprobed, &one));
    }

    #[test]
    fn copies_are_the_same_track_within_the_tolerance() {
        let artists = vec!["Artist".to_string()];
        let flac = facts("Track", 200_000, &artists);
        assert!(same_track(&flac, &facts("TRACK", 201_900, &artists)));
        assert!(!same_track(&flac, &facts("Track", 202_100, &artists)));
        assert!(!same_track(
            &flac,
            &facts("Track (Instrumental)", 200_000, &artists)
        ));

        let segment = TrackFacts {
            cue_segment: true,
            ..facts("Track", 203_500, &artists)
        };
        assert!(
            same_track(&flac, &segment),
            "a CUE segment's cut moves by a pregap"
        );
    }

    #[test]
    fn artists_are_compatible_when_either_names_none_or_they_share_one() {
        let one = vec!["Artist".to_string()];
        let both = vec!["artist".to_string(), "Guest".to_string()];
        let other = vec!["Other".to_string()];
        assert!(artists_compatible(&one, &both));
        assert!(artists_compatible(&one, &[]));
        assert!(!artists_compatible(&one, &other));
        assert!(!same_track(
            &facts("Track", 1_000, &one),
            &facts("Track", 1_000, &other)
        ));
    }

    #[test]
    fn a_copy_without_a_title_or_length_is_no_evidence() {
        let artists = Vec::new();
        let titled = facts("Track", 1_000, &artists);
        let untitled = TrackFacts {
            title: None,
            ..titled
        };
        let unmeasured = TrackFacts {
            duration_ms: None,
            ..titled
        };
        assert!(!same_track(&titled, &untitled));
        assert!(!same_track(&titled, &unmeasured));
    }
}
