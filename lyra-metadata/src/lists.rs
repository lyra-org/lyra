// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Lists written inside one tag value: the parts between separators outside brackets.

use unicode_normalization::char::is_combining_mark;

const BRACKETS: [(char, char); 4] = [
    ('(', ')'),
    ('\u{ff08}', '\u{ff09}'),
    ('[', ']'),
    ('\u{3010}', '\u{3011}'),
];

const FEATURE_MARKERS: [&str; 3] = ["featuring", "feat.", "ft."];

const NAME_LIST: [char; 7] = [
    ';', '\u{ff1b}', ',', '\u{ff0c}', '\u{3001}', '&', '\u{ff06}',
];

/// Where a separator separates, by the kind of list it splits.
#[derive(Clone, Copy)]
enum Separators {
    /// One value of an artist tag: credits joined by `;` or a feature marker.
    TagValue,
    /// Names joined in prose: the guests after a feature marker in a title, or either side of a
    /// `(CV: ...)` credit.
    Names,
    /// One value of a genre tag.
    GenreValue,
}

impl Separators {
    /// The byte length of the separator starting at `index`, a char boundary of `s`, in the part
    /// that starts at `start`.
    fn at(self, s: &str, start: usize, index: usize) -> Option<usize> {
        let rest = &s[index..];
        let list_char = |chars: &[char]| {
            rest.chars()
                .next()
                .filter(|ch| chars.contains(ch))
                .map(char::len_utf8)
        };
        // A marker opening a part names that part, as in `A; Ft. Island`.
        let feature_marker = || {
            (!s[start..index].trim().is_empty())
                .then(|| feature_marker_at(s, index))
                .flatten()
        };
        match self {
            Self::TagValue => list_char(&[';', '\u{ff1b}']).or_else(feature_marker),
            Self::Names => list_char(&NAME_LIST)
                .or_else(|| word_at(rest, " and "))
                .or_else(feature_marker),
            Self::GenreValue => list_char(&[',', '\u{ff0c}', '\u{3001}']),
        }
    }
}

/// `word`'s length when `rest` starts with it, ignoring ASCII case.
fn word_at(rest: &str, word: &str) -> Option<usize> {
    rest.as_bytes()
        .get(..word.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(word.as_bytes()))
        .then_some(word.len())
}

/// The length of a feature marker starting at `index`, with a colon following it: one that
/// doesn't continue a word, and, for `featuring`, is followed by whitespace or the colon.
pub(crate) fn feature_marker_at(s: &str, index: usize) -> Option<usize> {
    let before = s[..index].chars().next_back()?;
    if before.is_alphanumeric() || is_combining_mark(before) {
        return None;
    }
    let rest = &s[index..];
    FEATURE_MARKERS.iter().find_map(|marker| {
        let len = word_at(rest, marker)?;
        let after = &rest[len..];
        if let Some(colon) = after
            .chars()
            .next()
            .filter(|ch| matches!(ch, ':' | '\u{ff1a}'))
        {
            return Some(len + colon.len_utf8());
        }
        (marker.ends_with('.') || after.starts_with(char::is_whitespace)).then_some(len)
    })
}

/// The byte offsets of each matched bracket pair's opener and closer, by opener. A closer that
/// doesn't match the innermost open bracket is plain text, as is an opener never closed.
pub(crate) fn bracket_pairs(s: &str) -> Vec<(usize, usize)> {
    let mut open: Vec<(usize, char)> = Vec::new();
    let mut pairs = Vec::new();
    for (index, ch) in s.char_indices() {
        if let Some(&(_, closer)) = BRACKETS.iter().find(|(opener, _)| *opener == ch) {
            open.push((index, closer));
        } else if open.last().is_some_and(|&(_, closer)| closer == ch)
            && let Some((opener, _)) = open.pop()
        {
            pairs.push((opener, index));
        }
    }
    pairs.sort_unstable();
    pairs
}

pub(crate) fn char_len_at(s: &str, index: usize) -> usize {
    s[index..].chars().next().map_or(1, char::len_utf8)
}

/// The trimmed parts of `s` between the separators outside brackets, empty ones included.
fn parts(s: &str, separators: Separators) -> Vec<&str> {
    let pairs = bracket_pairs(s);
    let mut pairs = pairs.iter().peekable();
    let mut parts = Vec::new();
    let (mut start, mut index) = (0, 0);
    while index < s.len() {
        while pairs.next_if(|&&(opener, _)| opener < index).is_some() {}
        if let Some(&&(_, closer)) = pairs.peek().filter(|&&&(opener, _)| opener == index) {
            index = closer + char_len_at(s, closer);
        } else if let Some(len) = separators.at(s, start, index) {
            parts.push(s[start..index].trim());
            index += len;
            start = index;
        } else {
            index += char_len_at(s, index);
        }
    }
    parts.push(s[start..].trim());
    parts
}

fn non_empty_parts(s: &str, separators: Separators) -> Vec<&str> {
    let mut parts = parts(s, separators);
    parts.retain(|part| !part.is_empty());
    parts
}

/// The credits one value of an artist tag names.
pub(crate) fn split_tag_value(value: &str) -> Vec<&str> {
    non_empty_parts(value, Separators::TagValue)
}

/// [`split_tag_value`], keeping the empty slots between separators.
pub(crate) fn tag_value_slots(value: &str) -> Vec<&str> {
    parts(value, Separators::TagValue)
}

/// The names a prose list joins, such as a title's guests or a voice credit's characters.
pub(crate) fn split_names(value: &str) -> Vec<&str> {
    non_empty_parts(value, Separators::Names)
}

/// The genres a genre value names, split on commas outside brackets.
pub(crate) fn split_genre_value(value: &str) -> Vec<&str> {
    non_empty_parts(value, Separators::GenreValue)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn genre_values_split_on_commas_outside_brackets() {
        assert_eq!(
            split_genre_value("Rock, Pop [Live, Remastered]、Jazz; Blues，Folk"),
            ["Rock", "Pop [Live, Remastered]", "Jazz; Blues", "Folk"]
        );
    }

    #[test]
    fn tag_value_slots_keep_empty_slots() {
        assert_eq!(tag_value_slots("A; ; C"), ["A", "", "C"]);
        assert_eq!(tag_value_slots("; B"), ["", "B"]);
        assert_eq!(tag_value_slots(""), [""]);
    }
}
