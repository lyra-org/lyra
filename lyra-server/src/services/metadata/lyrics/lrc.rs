// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! LRC parsing, for uploads and for the lyrics a library holds. Handles the standard
//! `[mm:ss.xx]` line timestamps plus Enhanced-LRC `<mm:ss.xx>` word cues, with per-`WordInput`
//! offsets keyed to character positions in the cleaned line.

use lyra_db::lyrics::{
    LineInput,
    MAX_LINE_TEXT_BYTES,
    MAX_LINES_PER_LYRIC,
    MAX_PLAIN_TEXT_BYTES,
    MAX_WORDS_PER_LINE,
    WordInput,
};

/// The lines of an LRC payload, sorted by time and shifted by its `[offset:]`, or why it is not
/// one: a line that doesn't parse, more than a stored row holds, or no timestamped line at all.
pub(crate) fn parse(contents: &str) -> Result<Vec<LineInput>, String> {
    let mut lines = Lines::default();
    for (line_no, raw_line) in content_lines(contents) {
        let (timestamps, text) = parse_lrc_line(raw_line)
            .map_err(|message| format!("invalid LRC at line {line_no}: {message}"))?;
        if timestamps.is_empty() {
            lines.read_metadata(raw_line);
            continue;
        }
        let (cleaned_text, words) = parse_enhanced_lrc_words(text)
            .map_err(|message| format!("invalid LRC word cue at line {line_no}: {message}"))?;
        lines
            .push(&timestamps, cleaned_text, words)
            .map_err(|message| format!("LRC too large at line {line_no}: {message}"))?;
    }
    lines
        .finish()
        .ok_or_else(|| "LRC contains no timestamped lyric lines".to_string())
}

/// An LRC payload holding more than a stored row may.
#[derive(Debug, thiserror::Error)]
#[error("LRC too large: {0}")]
pub(crate) struct TooLarge(&'static str);

/// The lines of an LRC payload a library holds, as [`parse`] reads them but leaving out the lines
/// that don't parse and keeping the text of a line whose word cues don't. `None` unless its
/// timestamped lines outnumber the lines left out, as plain text with a stray timestamp isn't LRC.
pub(crate) fn parse_lenient(contents: &str) -> Result<Option<Vec<LineInput>>, TooLarge> {
    let mut lines = Lines::default();
    let (mut timed, mut left_out) = (0_usize, 0_usize);
    for (_, raw_line) in content_lines(contents) {
        let Ok((timestamps, text)) = parse_lrc_line(raw_line) else {
            left_out += 1;
            continue;
        };
        if timestamps.is_empty() {
            lines.read_metadata(raw_line);
            continue;
        }
        timed += 1;
        let (cleaned_text, words) =
            parse_enhanced_lrc_words(text).unwrap_or_else(|_| (text.to_string(), Vec::new()));
        lines
            .push(&timestamps, cleaned_text, words)
            .map_err(TooLarge)?;
    }
    if timed <= left_out {
        return Ok(None);
    }
    Ok(lines.finish())
}

/// The lines' text, one per line.
pub(crate) fn plain_text(lines: &[LineInput]) -> String {
    lines
        .iter()
        .map(|line| line.text.as_str())
        .collect::<Vec<_>>()
        .join("\n")
}

/// The non-blank lines, numbered from 1.
fn content_lines(contents: &str) -> impl Iterator<Item = (usize, &str)> {
    contents
        .lines()
        .enumerate()
        .map(|(index, line)| (index + 1, line.trim_end_matches('\r')))
        .filter(|(_, line)| !line.trim().is_empty())
}

/// The lines parsed so far, held within what a stored row may hold as they are made: a line
/// repeated under several timestamps counts once per timestamp, so a small payload can't expand
/// past those limits.
#[derive(Default)]
struct Lines {
    lines: Vec<LineInput>,
    /// The bytes of plain text the lines make, joined by line breaks.
    text_bytes: usize,
    /// `[offset:]`, in milliseconds; a positive one plays the lyrics earlier.
    offset_ms: i64,
}

impl Lines {
    fn push(
        &mut self,
        timestamps: &[u64],
        text: String,
        words: Vec<WordInput>,
    ) -> Result<(), &'static str> {
        if text.len() > MAX_LINE_TEXT_BYTES {
            return Err("a line's text is over the limit");
        }
        if words.len() > MAX_WORDS_PER_LINE {
            return Err("a line has more word cues than the limit");
        }
        if self.lines.len() + timestamps.len() > MAX_LINES_PER_LYRIC {
            return Err("more lines than the limit");
        }
        let text_bytes = timestamps
            .len()
            .saturating_mul(text.len() + 1)
            .saturating_add(self.text_bytes);
        if text_bytes > MAX_PLAIN_TEXT_BYTES + 1 {
            return Err("more text than the limit");
        }
        self.text_bytes = text_bytes;
        for &ts_ms in timestamps {
            self.lines.push(LineInput {
                ts_ms,
                text: text.clone(),
                words: words.clone(),
            });
        }
        Ok(())
    }

    /// Takes in a metadata tag line the lines depend on: `[offset:+/-ms]`.
    fn read_metadata(&mut self, raw_line: &str) {
        let tag = raw_line.trim();
        let Some((key, value)) = tag
            .strip_prefix('[')
            .and_then(|tag| tag.strip_suffix(']'))
            .and_then(|tag| tag.split_once(':'))
        else {
            return;
        };
        if key.trim().eq_ignore_ascii_case("offset")
            && let Ok(offset_ms) = value.trim().trim_start_matches('+').parse()
        {
            self.offset_ms = offset_ms;
        }
    }

    /// The lines sorted by time and shifted by the offset, none earlier than the start; `None`
    /// when there are none.
    fn finish(self) -> Option<Vec<LineInput>> {
        let Self {
            mut lines,
            offset_ms,
            ..
        } = self;
        if lines.is_empty() {
            return None;
        }
        let shift = |ts_ms: u64| ts_ms.saturating_add_signed(offset_ms.saturating_neg());
        if offset_ms != 0 {
            for line in &mut lines {
                line.ts_ms = shift(line.ts_ms);
                for word in &mut line.words {
                    word.ts_ms = shift(word.ts_ms);
                }
            }
        }
        lines.sort_by_key(|line| line.ts_ms);
        Some(lines)
    }
}

fn parse_lrc_line(raw_line: &str) -> Result<(Vec<u64>, &str), &'static str> {
    let mut rest = raw_line;
    let mut timestamps = Vec::new();

    while let Some(tag) = rest.strip_prefix('[') {
        let Some(close_idx) = tag.find(']') else {
            return Err("missing closing bracket");
        };
        let value = &tag[..close_idx];
        rest = &tag[close_idx + 1..];

        if let Some(ts_ms) = parse_lrc_timestamp(value)? {
            timestamps.push(ts_ms);
        } else if !timestamps.is_empty() {
            return Err("metadata tag cannot appear after timestamp tags");
        }
    }

    if timestamps.is_empty() && !looks_like_lrc_metadata(raw_line) {
        return Err("expected one or more timestamp tags");
    }

    Ok((timestamps, rest))
}

fn parse_lrc_timestamp(value: &str) -> Result<Option<u64>, &'static str> {
    let Some((minutes, rest)) = value.split_once(':') else {
        return Ok(None);
    };
    if minutes.is_empty() || !minutes.chars().all(|c| c.is_ascii_digit()) {
        return Ok(None);
    }

    let (seconds, fraction) = rest.split_once('.').unwrap_or((rest, ""));
    if seconds.len() != 2 || !seconds.chars().all(|c| c.is_ascii_digit()) {
        return Ok(None);
    }

    let minutes: u64 = minutes.parse().map_err(|_| "timestamp minutes overflow")?;
    let seconds: u64 = seconds.parse().map_err(|_| "timestamp seconds overflow")?;
    if seconds >= 60 {
        return Err("timestamp seconds must be less than 60");
    }

    let millis = match fraction.len() {
        0 => 0,
        2 if fraction.chars().all(|c| c.is_ascii_digit()) => {
            fraction
                .parse::<u64>()
                .map_err(|_| "timestamp fraction overflow")?
                * 10
        }
        3 if fraction.chars().all(|c| c.is_ascii_digit()) => fraction
            .parse::<u64>()
            .map_err(|_| "timestamp fraction overflow")?,
        _ => return Err("timestamp fraction must be centiseconds or milliseconds"),
    };

    minutes
        .checked_mul(60_000)
        .and_then(|ms| ms.checked_add(seconds * 1000 + millis))
        .map(Some)
        .ok_or("timestamp overflow")
}

/// Strip Enhanced-LRC `<mm:ss.xx>` word cues and emit the corresponding
/// [`WordInput`]s. Each cue marks the start time of the segment that follows, and one followed
/// by no text, such as a line's last, which only ends the word before, emits none;
/// `char_start`/`char_end` are character offsets (not bytes) into the cleaned
/// line text.
fn parse_enhanced_lrc_words(text: &str) -> Result<(String, Vec<WordInput>), &'static str> {
    let mut cleaned = String::new();
    let mut words: Vec<WordInput> = Vec::new();
    let mut rest = text;
    let mut pending_ts: Option<u64> = None;

    loop {
        let (segment, last) = match rest.find('<') {
            Some(open_idx) => (&rest[..open_idx], false),
            None => (rest, true),
        };
        let char_start = cleaned.chars().count() as u32;
        cleaned.push_str(segment);
        let char_end = cleaned.chars().count() as u32;
        if let Some(ts_ms) = pending_ts.take()
            && char_end > char_start
        {
            words.push(WordInput {
                ts_ms,
                char_start,
                char_end,
            });
        }
        if last {
            break;
        }

        rest = &rest[segment.len() + 1..];
        let Some(close_idx) = rest.find('>') else {
            return Err("missing closing '>' for word cue");
        };
        let cue_value = &rest[..close_idx];
        rest = &rest[close_idx + 1..];

        match parse_lrc_timestamp(cue_value)? {
            Some(ts_ms) => pending_ts = Some(ts_ms),
            None => return Err("word cue must be a valid timestamp"),
        }
    }

    Ok((cleaned, words))
}

fn looks_like_lrc_metadata(raw_line: &str) -> bool {
    let Some(stripped) = raw_line.strip_prefix('[') else {
        return false;
    };
    let Some(tag) = stripped.strip_suffix(']') else {
        return false;
    };
    let Some((key, _value)) = tag.split_once(':') else {
        return false;
    };
    !key.is_empty()
        && key
            .chars()
            .all(|c| c.is_ascii_alphabetic() || c.is_ascii_digit() || c == '_')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_lrc_timestamp_accepts_centiseconds_and_milliseconds() {
        assert_eq!(parse_lrc_timestamp("01:02.34").unwrap(), Some(62_340));
        assert_eq!(parse_lrc_timestamp("01:02.345").unwrap(), Some(62_345));
        assert_eq!(parse_lrc_timestamp("01:02").unwrap(), Some(62_000));
    }

    #[test]
    fn parse_lrc_timestamp_rejects_overflowing_minutes() {
        assert!(parse_lrc_timestamp("307445734561825860:00").is_err());
        assert!(parse_enhanced_lrc_words("<10018446737095615:00>").is_err());
    }

    #[test]
    fn parse_lrc_line_accepts_repeated_timestamps() {
        let (timestamps, text) = parse_lrc_line("[00:01.00][00:02.50]hello").unwrap();

        assert_eq!(timestamps, vec![1_000, 2_500]);
        assert_eq!(text, "hello");
    }

    #[test]
    fn parse_enhanced_lrc_words_passes_through_text_without_cues() {
        let (cleaned, words) = parse_enhanced_lrc_words("hello world").unwrap();
        assert_eq!(cleaned, "hello world");
        assert!(words.is_empty());
    }

    #[test]
    fn parse_enhanced_lrc_words_emits_words_for_each_cue() {
        let (cleaned, words) =
            parse_enhanced_lrc_words("<00:01.00>Hello <00:01.50>world<00:02.00>").unwrap();
        assert_eq!(cleaned, "Hello world");
        assert_eq!(words.len(), 2, "the last cue only ends the word before");
        assert_eq!(words[0].ts_ms, 1_000);
        assert_eq!(words[0].char_start, 0);
        assert_eq!(words[0].char_end, 6);
        assert_eq!(words[1].ts_ms, 1_500);
        assert_eq!(words[1].char_start, 6);
        assert_eq!(words[1].char_end, 11);
    }

    #[test]
    fn parse_enhanced_lrc_words_uses_character_positions_not_bytes() {
        // "héllo" is 5 chars / 6 bytes — assertions catch a byte-counting regression.
        let (cleaned, words) = parse_enhanced_lrc_words("<00:01.00>héllo<00:02.00>").unwrap();
        assert_eq!(cleaned, "héllo");
        assert_eq!(words.len(), 1);
        assert_eq!(words[0].char_start, 0);
        assert_eq!(words[0].char_end, 5);
    }

    #[test]
    fn parse_enhanced_lrc_words_rejects_unclosed_cue() {
        let err = parse_enhanced_lrc_words("<00:01.00 hello").unwrap_err();
        assert!(err.contains("closing"));
    }

    #[test]
    fn parse_enhanced_lrc_words_rejects_invalid_timestamp() {
        // `<i>`-style markup must not be silently swallowed as a cue.
        let err = parse_enhanced_lrc_words("<i>hello<00:01.00>world").unwrap_err();
        assert!(err.contains("valid timestamp"));
    }

    #[test]
    fn parse_ignores_metadata_and_sorts_lines() {
        let lines =
            parse("[ar:artist]\n[00:03.00]third\n[00:01.00]first\n[00:02.00]second").unwrap();
        assert_eq!(plain_text(&lines), "first\nsecond\nthird");
        assert_eq!(
            lines.iter().map(|line| line.ts_ms).collect::<Vec<_>>(),
            vec![1_000, 2_000, 3_000]
        );
    }

    #[test]
    fn parse_rejects_a_line_without_timestamps() {
        assert!(parse("[00:01.00]one\nplain line").is_err());
        assert!(parse("[ar:artist]").is_err(), "no timestamped line");
    }

    #[test]
    fn parse_lenient_leaves_out_lines_that_do_not_parse() {
        let lines = parse_lenient(
            "[ar:artist]\n[00:01.00]one\nCredits: someone\n[00:02.00]<i>two\n[00:03.00]three",
        )
        .unwrap()
        .expect("mostly LRC");
        assert_eq!(plain_text(&lines), "one\n<i>two\nthree");
        assert!(lines.iter().all(|line| line.words.is_empty()));
    }

    #[test]
    fn parse_lenient_refuses_plain_text_with_a_stray_timestamp() {
        assert!(
            parse_lenient("Verse one\n[00:30.00]Chorus\nVerse two")
                .unwrap()
                .is_none()
        );
        assert!(parse_lenient("[Chorus]\nWords").unwrap().is_none());
        assert!(parse_lenient("").unwrap().is_none());
    }

    #[test]
    fn repeated_timestamps_stop_at_the_limits_before_expanding() {
        let stamps = "[00:01.00]".repeat(3_200);
        let text = "x".repeat(MAX_LINE_TEXT_BYTES);
        let payload = format!("{stamps}{text}");
        let err = parse(&payload).unwrap_err();
        assert!(err.contains("too large"), "{err}");
        assert!(parse_lenient(&payload).is_err());

        let many = "[00:01.00]".repeat(MAX_LINES_PER_LYRIC + 1) + "x";
        assert!(parse(&many).unwrap_err().contains("more lines"));
        let long_line = format!("[00:01.00]{}", "x".repeat(MAX_LINE_TEXT_BYTES + 1));
        assert!(parse(&long_line).unwrap_err().contains("text"));
    }

    #[test]
    fn an_offset_shifts_every_time() {
        let lines = parse("[offset:+500]\n[00:01.00]<00:01.20>One\n[00:00.20]Zero").unwrap();
        assert_eq!(
            lines.iter().map(|line| line.ts_ms).collect::<Vec<_>>(),
            [0, 500],
            "earlier, none before the start"
        );
        assert_eq!(lines[1].words[0].ts_ms, 700);
        let later = parse("[00:01.00]One\n[offset:-250]").unwrap();
        assert_eq!(later[0].ts_ms, 1_250);
        let lenient = parse_lenient("[offset:1000]\n[00:03.00]Three")
            .unwrap()
            .unwrap();
        assert_eq!(lenient[0].ts_ms, 2_000);
    }
}
