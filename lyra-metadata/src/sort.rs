// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use serde::{
    Deserialize,
    Serialize,
};

use crate::{
    artists::credited_name,
    lists::tag_value_slots,
    normalize_unicode_nfc,
};

/// A sort value a track's tags give the name it sorts.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SortName {
    pub name: String,
    pub sort_name: String,
}

/// The sort values a track's tags give, by the kind of name they sort. Each
/// applies only to a name equal to its own.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SortNames {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub titles: Vec<SortName>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub albums: Vec<SortName>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub artists: Vec<SortName>,
}

impl SortNames {
    pub fn is_empty(&self) -> bool {
        self.titles.is_empty() && self.albums.is_empty() && self.artists.is_empty()
    }

    pub fn title(&self, title: &str) -> Option<&str> {
        sort_name_for(&self.titles, title)
    }

    pub fn album(&self, album: &str) -> Option<&str> {
        sort_name_for(&self.albums, album)
    }

    pub fn artist(&self, artist: &str) -> Option<&str> {
        sort_name_for(&self.artists, artist)
    }

    /// Applies `f` to every name and sort value.
    pub fn map(self, f: impl Fn(&str) -> String) -> Self {
        self.map_pairs(|pair| {
            Some(SortName {
                name: f(&pair.name),
                sort_name: f(&pair.sort_name),
            })
        })
    }

    /// Keeps the pairs [`SortName::new`] keeps, trimmed.
    pub fn cleaned(self) -> Self {
        self.map_pairs(|pair| SortName::new(&pair.name, &pair.sort_name))
    }

    fn map_pairs(self, f: impl Fn(SortName) -> Option<SortName>) -> Self {
        let map = |pairs: Vec<SortName>| pairs.into_iter().filter_map(&f).collect();
        Self {
            titles: map(self.titles),
            albums: map(self.albums),
            artists: map(self.artists),
        }
    }
}

impl SortName {
    /// The pair, trimmed; none when either is blank or the sort value is the
    /// name itself, which says nothing about how to sort it.
    pub fn new(name: &str, sort_name: &str) -> Option<Self> {
        let (name, sort_name) = (name.trim(), sort_name.trim());
        if name.is_empty()
            || sort_name.is_empty()
            || normalize_unicode_nfc(name) == normalize_unicode_nfc(sort_name)
        {
            return None;
        }
        Some(Self {
            name: name.to_string(),
            sort_name: sort_name.to_string(),
        })
    }
}

/// Pairs a name key's values with its sort key's values by position; keys
/// with different counts of values pair none.
pub fn pair_sort_names<'a>(
    names: impl IntoIterator<Item = &'a str>,
    sort_names: impl IntoIterator<Item = &'a str>,
) -> Vec<SortName> {
    let names: Vec<&str> = names.into_iter().collect();
    let sort_names: Vec<&str> = sort_names.into_iter().collect();
    if names.len() != sort_names.len() {
        return Vec::new();
    }
    names
        .into_iter()
        .zip(sort_names)
        .filter_map(|(name, sort_name)| SortName::new(name, sort_name))
        .collect()
}

/// [`pair_sort_names`] for an artist key's credits: every value is split as
/// [`parse_artist_credits`](crate::parse_artist_credits) splits it, keeping
/// empty slots, and a credit naming one voiced character pairs by its name.
pub fn pair_artist_sort_names<'a>(
    names: impl IntoIterator<Item = &'a str>,
    sort_names: impl IntoIterator<Item = &'a str>,
) -> Vec<SortName> {
    let credits = |values: Vec<&str>| -> Vec<String> {
        values
            .into_iter()
            .flat_map(tag_value_slots)
            .map(credited_name)
            .collect()
    };
    let names = credits(names.into_iter().collect());
    let sort_names = credits(sort_names.into_iter().collect());
    pair_sort_names(
        names.iter().map(String::as_str),
        sort_names.iter().map(String::as_str),
    )
}

/// The sort value the tags give `name`, compared trimmed; a name given two
/// different ones has none.
fn sort_name_for<'a>(pairs: &'a [SortName], name: &str) -> Option<&'a str> {
    let name = name.trim();
    let mut found: Option<&str> = None;
    for pair in pairs.iter().filter(|pair| pair.name == name) {
        match found {
            Some(sort_name) if sort_name != pair.sort_name => return None,
            _ => found = Some(&pair.sort_name),
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pair(name: &str, sort_name: &str) -> SortName {
        SortName {
            name: name.to_string(),
            sort_name: sort_name.to_string(),
        }
    }

    #[test]
    fn values_pair_by_position_only_when_their_counts_match() {
        assert_eq!(
            pair_sort_names(
                ["宇多田ヒカル", " 目黒将司 "],
                ["Utada, Hikaru", "Meguro, Shōji"]
            ),
            vec![
                pair("宇多田ヒカル", "Utada, Hikaru"),
                pair("目黒将司", "Meguro, Shōji")
            ]
        );
        assert!(pair_sort_names(["A", "B"], ["a"]).is_empty());
        assert!(pair_sort_names(["A"], [] as [&str; 0]).is_empty());
    }

    #[test]
    fn split_artist_values_pair_their_split_sort_values() {
        assert_eq!(
            pair_artist_sort_names(["nameless; とあ", "Iri"], ["nameless; とあ-sort", "イリ"]),
            vec![pair("とあ", "とあ-sort"), pair("Iri", "イリ")]
        );
        assert_eq!(
            pair_artist_sort_names(["A feat. B", "C"], ["a; b", "c"]),
            vec![pair("A", "a"), pair("B", "b"), pair("C", "c")]
        );
        assert_eq!(
            pair_artist_sort_names(["A; B"], ["a", "b"]),
            vec![pair("A", "a"), pair("B", "b")]
        );
        assert!(pair_artist_sort_names(["A; B", "C"], ["a", "c"]).is_empty());
        assert!(pair_artist_sort_names(["A; B"], ["a; b", "c"]).is_empty());
        assert_eq!(
            pair_sort_names(["A; B"], ["a; b"]),
            vec![pair("A; B", "a; b")]
        );
    }

    #[test]
    fn empty_artist_slots_keep_their_positions() {
        assert_eq!(
            pair_artist_sort_names(["A; ; C"], ["; B-sort; C-sort"]),
            vec![pair("C", "C-sort")]
        );
        assert_eq!(
            pair_artist_sort_names(["A", "", "C"], ["a", "b", " "]),
            vec![pair("A", "a")]
        );
    }

    #[test]
    fn a_lone_voiced_character_pairs_by_its_name() {
        assert_eq!(
            pair_artist_sort_names(["Character (CV: Actor)"], ["Character-sort"]),
            vec![pair("Character", "Character-sort")]
        );
        assert_eq!(
            pair_artist_sort_names(["A (CV: B)"], ["a (CV: b)"]),
            vec![pair("A", "a")]
        );
        assert_eq!(
            pair_artist_sort_names(["A、B (CV: X)"], ["ab"]),
            vec![pair("A、B (CV: X)", "ab")]
        );
    }

    #[test]
    fn blank_values_keep_their_positions() {
        assert_eq!(
            pair_sort_names(["A", "", "C"], ["a", "b", " "]),
            vec![pair("A", "a")]
        );
        assert!(pair_sort_names([" ", "Night"], ["Night reading"]).is_empty());
    }

    #[test]
    fn a_sort_value_equal_to_its_name_is_dropped() {
        assert_eq!(
            pair_sort_names(
                ["YOASOBI", "Iri", "Cafe\u{301}"],
                ["YOASOBI ", "イリ", "Caf\u{e9}"]
            ),
            vec![pair("Iri", "イリ")]
        );
        let scenario = SortNames {
            artists: vec![
                pair(" 鹿乃 ", " シカダイ "),
                pair("Iri", "Iri"),
                pair(" ", "x"),
            ],
            ..SortNames::default()
        };
        assert_eq!(scenario.cleaned().artists, vec![pair("鹿乃", "シカダイ")]);
    }

    #[test]
    fn a_sort_value_applies_only_to_an_equal_name() {
        let sort_names = SortNames {
            artists: vec![
                pair("陣内一真 & RADWIMPS", "RADWIMPS & 陣内一真"),
                pair("YOASOBI", "ＹＯＡＳＯＢＩ"),
            ],
            ..SortNames::default()
        };
        assert_eq!(sort_names.artist("YOASOBI "), Some("ＹＯＡＳＯＢＩ"));
        assert_eq!(sort_names.artist("RADWIMPS"), None);
        assert_eq!(sort_names.title("YOASOBI"), None);
    }

    #[test]
    fn a_name_given_two_sort_values_has_none() {
        let sort_names = SortNames {
            artists: vec![
                pair("Iri", "イリ"),
                pair("Iri", "いり"),
                pair("鹿乃", "シカダイ"),
                pair("鹿乃", "シカダイ"),
            ],
            ..SortNames::default()
        };
        assert_eq!(sort_names.artist("Iri"), None);
        assert_eq!(sort_names.artist("鹿乃"), Some("シカダイ"));
    }
}
