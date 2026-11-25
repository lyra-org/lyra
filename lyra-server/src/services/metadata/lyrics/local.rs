// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! The lyrics a library holds: those tagged in its audio files and the `.lrc` files beside them,
//! made into rows of their track sources. What a file holds is repaired into what a row may store
//! rather than refused, and what can't be read leaves the rows already stored as they are.

use std::collections::HashMap;

use agdb::DbId;
use lyra_db::{
    DbAccess,
    lyrics::{
        LineInput,
        LocalOrigin,
        LyricsInput,
        WordInput,
    },
};

use super::{
    lrc,
    now_ms,
};

/// A lyrics tag of an audio file.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct LyricsTag {
    /// The language the tag names, if any.
    pub(crate) language: Option<String>,
    pub(crate) content: TagContent,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum TagContent {
    /// LRC or plain text.
    Text(String),
    /// Timed text, as `(ms, text)` pairs, each a line or, where a pair starts with a line break,
    /// a syllable of the line that pair starts.
    Timed(Vec<(u64, String)>),
}

/// What a read of an audio file learned of its lyrics tags.
#[derive(Clone, Debug, Default)]
pub(crate) enum EmbeddedLyrics {
    /// Not read, which leaves the stored rows as they are.
    #[default]
    Unread,
    /// Not wanted, as for audio holding several cue tracks: no rows.
    Skipped,
    /// The tags read, none for a file with no tags. With `failed`, a tag couldn't be read, so no
    /// stored row goes for want of a tag in its language.
    Read { tags: Vec<LyricsTag>, failed: bool },
}

/// Makes `lyrics` the embedded rows of the track source `source_id`, whose track lasts
/// `duration_ms`, inside the caller's transaction.
pub(crate) fn apply_embedded(
    db: &mut impl DbAccess,
    source_id: DbId,
    lyrics: &EmbeddedLyrics,
    duration_ms: Option<u64>,
) -> anyhow::Result<()> {
    let (tags, failed) = match lyrics {
        EmbeddedLyrics::Unread => return Ok(()),
        EmbeddedLyrics::Skipped => (&[][..], false),
        EmbeddedLyrics::Read { tags, failed } => (tags.as_slice(), *failed),
    };
    let (rows, complete) = embedded_rows(tags, duration_ms, now_ms()?);
    store(
        db,
        source_id,
        LocalOrigin::Embedded,
        rows,
        complete && !failed,
        duration_ms,
    )
}

/// Makes the `.lrc` file's `text` the sidecar row of the track source `source_id`, whose track
/// lasts `duration_ms`, or, without a file, removes it, inside the caller's transaction.
pub(crate) fn apply_sidecar(
    db: &mut impl DbAccess,
    source_id: DbId,
    text: Option<&str>,
    duration_ms: Option<u64>,
) -> anyhow::Result<()> {
    let rows = match text {
        None => None,
        Some(text) => match text_input(text, "und".to_string(), now_ms()?) {
            Ok(input) => input.map(|input| repair(input, duration_ms)),
            Err(err) => {
                tracing::warn!(
                    source_id = source_id.0,
                    error = %err,
                    "skipping a lyrics file; keeping what was stored"
                );
                return Ok(());
            }
        },
    };
    store(
        db,
        source_id,
        LocalOrigin::Sidecar,
        rows.into_iter().collect(),
        true,
        duration_ms,
    )
}

fn store(
    db: &mut impl DbAccess,
    source_id: DbId,
    origin: LocalOrigin,
    rows: Vec<LyricsInput>,
    prune_missing: bool,
    duration_ms: Option<u64>,
) -> anyhow::Result<()> {
    // The track's duration, which repairs clamp to, bounds the times; one without bounds none.
    let max_ts_ms = Some(duration_ms.unwrap_or(u64::MAX));
    let rejected =
        lyra_db::lyrics::sync_local(db, source_id, origin, rows, prune_missing, max_ts_ms)?;
    for row in rejected {
        tracing::warn!(
            source_id = source_id.0,
            language = row.language,
            error = %row.error,
            "skipping local lyrics; keeping what was stored"
        );
    }
    Ok(())
}

/// One row per language, a tag with synced lines over one without, then the first, and whether
/// every tag made it into the rows; one too large to read doesn't.
fn embedded_rows(
    tags: &[LyricsTag],
    duration_ms: Option<u64>,
    now_ms: u64,
) -> (Vec<LyricsInput>, bool) {
    let mut rows: Vec<LyricsInput> = Vec::new();
    let mut by_language = HashMap::new();
    let mut complete = true;
    for tag in tags {
        let language = tag_language(tag.language.as_deref());
        let input = match &tag.content {
            TagContent::Text(text) => match text_input(text, language, now_ms) {
                Ok(input) => input,
                Err(err) => {
                    tracing::warn!(error = %err, "skipping a lyrics tag");
                    complete = false;
                    continue;
                }
            },
            TagContent::Timed(pairs) => timed_input(pairs, language, now_ms),
        };
        let Some(input) = input.map(|input| repair(input, duration_ms)) else {
            continue;
        };
        match by_language.get(&input.language) {
            None => {
                by_language.insert(input.language.clone(), rows.len());
                rows.push(input);
            }
            Some(&index) => {
                if rows[index].lines.is_empty() && !input.lines.is_empty() {
                    rows[index] = input;
                }
            }
        }
    }
    (rows, complete)
}

/// The tag's language as a row stores it: `und` for none, `XXX` or anything not a language.
fn tag_language(raw: Option<&str>) -> String {
    raw.and_then(|raw| lyra_db::lyrics::normalize_language(&raw.to_ascii_lowercase()).ok())
        .filter(|language| language != "xxx")
        .unwrap_or_else(|| "und".to_string())
}

/// LRC as its synced lines, anything else as plain text; nothing for blank text.
fn text_input(
    text: &str,
    language: String,
    now_ms: u64,
) -> Result<Option<LyricsInput>, lrc::TooLarge> {
    let text = text.trim_start_matches('\u{feff}');
    if text.trim().is_empty() {
        return Ok(None);
    }
    let (plain_text, lines) = match lrc::parse_lenient(text)? {
        Some(lines) => (lrc::plain_text(&lines), lines),
        None => (text.trim().to_string(), Vec::new()),
    };
    Ok(Some(LyricsInput {
        language,
        plain_text,
        lines,
        last_checked_at_ms: now_ms,
    }))
}

fn timed_input(pairs: &[(u64, String)], language: String, now_ms: u64) -> Option<LyricsInput> {
    let syllables = pairs.iter().any(|(_, text)| text.starts_with(['\n', '\r']));
    let mut lines: Vec<LineInput> = Vec::new();
    for (ts_ms, text) in pairs {
        if !syllables {
            lines.push(LineInput {
                ts_ms: *ts_ms,
                text: text.trim().to_string(),
                words: Vec::new(),
            });
            continue;
        }
        let syllable = text.trim_start_matches(['\n', '\r']);
        if text.len() != syllable.len() || lines.is_empty() {
            lines.push(LineInput {
                ts_ms: *ts_ms,
                text: String::new(),
                words: Vec::new(),
            });
        }
        let line = lines.last_mut().expect("a line was just pushed");
        let char_start = line.text.chars().count() as u32;
        line.text.push_str(syllable);
        let char_end = line.text.chars().count() as u32;
        if char_end > char_start {
            line.words.push(WordInput {
                ts_ms: *ts_ms,
                char_start,
                char_end,
            });
        }
    }
    if lines.iter().all(|line| line.text.trim().is_empty()) {
        return None;
    }
    lines.sort_by_key(|line| line.ts_ms);
    Some(LyricsInput {
        language,
        plain_text: lrc::plain_text(&lines),
        lines,
        last_checked_at_ms: now_ms,
    })
}

/// What a row may store: no control characters in a line and no time past the track's end.
/// Replacing a character with a space keeps word cues' spans. Synced lines' plain text is their
/// repaired text.
fn repair(mut input: LyricsInput, duration_ms: Option<u64>) -> LyricsInput {
    let clamp = |ts_ms: u64| duration_ms.map_or(ts_ms, |duration| ts_ms.min(duration));
    input.plain_text = input
        .plain_text
        .replace("\r\n", "\n")
        .chars()
        .map(|c| match c {
            '\n' | '\t' => c,
            '\r' => '\n',
            c if c.is_control() => ' ',
            c => c,
        })
        .collect();
    for line in &mut input.lines {
        line.text = line
            .text
            .chars()
            .map(|c| if c.is_control() { ' ' } else { c })
            .collect();
        line.ts_ms = clamp(line.ts_ms);
        for word in &mut line.words {
            word.ts_ms = clamp(word.ts_ms);
        }
    }
    if !input.lines.is_empty() {
        input.plain_text = lrc::plain_text(&input.lines);
    }
    input
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text_tag(language: Option<&str>, text: &str) -> LyricsTag {
        LyricsTag {
            language: language.map(str::to_string),
            content: TagContent::Text(text.to_string()),
        }
    }

    #[test]
    fn lrc_text_becomes_synced_lines_and_other_text_plain() {
        let (rows, complete) = embedded_rows(
            &[
                text_tag(Some("eng"), "[00:01.00]One\n[00:02.00]Two"),
                text_tag(Some("fra"), "Un\r\nDeux\n"),
            ],
            Some(60_000),
            0,
        );
        assert!(complete);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].language, "eng");
        assert_eq!(rows[0].lines.len(), 2);
        assert_eq!(rows[0].plain_text, "One\nTwo");
        assert_eq!(rows[1].language, "fra");
        assert!(rows[1].lines.is_empty());
        assert_eq!(rows[1].plain_text, "Un\nDeux");
    }

    #[test]
    fn one_row_per_language_prefers_synced_tags() {
        let (rows, _) = embedded_rows(
            &[
                text_tag(Some("eng"), "Plain"),
                text_tag(Some("ENG"), "[00:01.00]Synced\n[00:02.00]Lines"),
                text_tag(Some("eng"), "[00:01.00]Later\n[00:02.00]Synced"),
                text_tag(None, "  "),
            ],
            None,
            0,
        );
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].plain_text, "Synced\nLines");
    }

    #[test]
    fn a_tag_too_large_to_read_leaves_the_rows_incomplete() {
        let huge = format!("{}x", "[00:01.00]".repeat(20_000));
        let (rows, complete) = embedded_rows(
            &[text_tag(Some("eng"), &huge), text_tag(Some("fra"), "Mots")],
            None,
            0,
        );
        assert!(!complete);
        assert_eq!(rows.len(), 1, "the other tags still count");
    }

    #[test]
    fn unknown_languages_read_as_und() {
        for raw in [None, Some("XXX"), Some("zz9"), Some("")] {
            assert_eq!(tag_language(raw), "und", "{raw:?}");
        }
        assert_eq!(tag_language(Some("JPN")), "jpn");
    }

    #[test]
    fn repair_replaces_control_characters_and_clamps_times() {
        let input = LyricsInput {
            language: "eng".to_string(),
            plain_text: "a\u{0}b\r\nc".to_string(),
            lines: vec![
                LineInput {
                    ts_ms: 90_000,
                    text: "tab\there".to_string(),
                    words: vec![WordInput {
                        ts_ms: 95_000,
                        char_start: 0,
                        char_end: 3,
                    }],
                },
                LineInput {
                    ts_ms: 1_000,
                    text: "fine".to_string(),
                    words: Vec::new(),
                },
            ],
            last_checked_at_ms: 0,
        };
        let repaired = repair(input, Some(60_000));
        assert_eq!(repaired.plain_text, "tab here\nfine", "the repaired lines");
        assert_eq!(repaired.lines[0].text, "tab here");
        assert_eq!(repaired.lines[0].ts_ms, 60_000);
        assert_eq!(repaired.lines[0].words[0].ts_ms, 60_000);
        assert_eq!(repaired.lines[1].ts_ms, 1_000);

        let plain = repair(
            LyricsInput {
                language: "eng".to_string(),
                plain_text: "a\u{0}b\r\nc\rd\te".to_string(),
                lines: Vec::new(),
                last_checked_at_ms: 0,
            },
            None,
        );
        assert_eq!(plain.plain_text, "a b\nc\nd\te");
    }

    #[test]
    fn timed_pairs_are_lines_or_syllables() {
        let lines = timed_input(
            &[(1_000, "One".to_string()), (2_000, "Two".to_string())],
            "und".to_string(),
            0,
        )
        .expect("lines");
        assert_eq!(lines.plain_text, "One\nTwo");
        assert!(lines.lines.iter().all(|line| line.words.is_empty()));

        let syllables = timed_input(
            &[
                (1_000, "Hel".to_string()),
                (1_200, "lo".to_string()),
                (1_300, String::new()),
                (2_000, "\nWorld".to_string()),
            ],
            "und".to_string(),
            0,
        )
        .expect("syllables");
        assert_eq!(syllables.plain_text, "Hello\nWorld");
        assert_eq!(syllables.lines[0].ts_ms, 1_000);
        assert_eq!(
            syllables.lines[0].words.len(),
            2,
            "an empty syllable makes no cue"
        );
        assert_eq!(syllables.lines[0].words[1].char_start, 3);
        assert_eq!(syllables.lines[0].words[1].char_end, 5);
        assert_eq!(syllables.lines[1].ts_ms, 2_000);
    }
}
