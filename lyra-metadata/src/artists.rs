// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use unicode_normalization::UnicodeNormalization;

use crate::lists::{
    bracket_pairs,
    char_len_at,
    feature_marker_at,
    split_names,
    split_tag_value,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtistRelationKind {
    VoiceActor,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ParsedArtistType {
    Person,
    Character,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct ArtistRelationMetadata {
    pub source_artist: String,
    pub target_artist: String,
    pub relation_type: ArtistRelationKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source_artist_type: Option<ParsedArtistType>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_artist_type: Option<ParsedArtistType>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ParsedArtistCredits {
    pub artists: Vec<String>,
    pub relations: Vec<ArtistRelationMetadata>,
}

pub fn normalize_unicode_nfc(value: &str) -> String {
    value.nfc().collect()
}

pub fn normalize_unicode_nfkc(value: &str) -> String {
    value.nfkc().collect()
}

/// The artists and voice relations a credit tag's values name, with the guests `title` features
/// when they name one artist.
pub fn parse_artist_credits<S: AsRef<str>>(
    values: impl IntoIterator<Item = S>,
    title: Option<&str>,
) -> ParsedArtistCredits {
    let mut credits = ParsedArtistCredits::default();
    for value in values {
        for credit in split_tag_value(value.as_ref()) {
            credits.add_credit(credit);
        }
    }
    if let Some(title) = title {
        credits.add_title_guests(title);
    }
    credits
}

impl ParsedArtistCredits {
    /// Adds the guests a title features to a lone artist.
    pub(crate) fn add_title_guests(&mut self, title: &str) {
        if self.artists.len() != 1 {
            return;
        }
        let mut guests = ParsedArtistCredits::default();
        for guest in title_guests(title) {
            guests.add_credit(guest);
        }
        for guest in guests.artists {
            if !contains_artist_case_insensitive(&self.artists, &guest) {
                self.artists.push(guest);
            }
        }
        self.add_relations(guests.relations);
    }

    fn add_credit(&mut self, credit: &str) {
        let names = split_names(credit);
        if let [characters @ .., _] = names.as_slice()
            && characters
                .iter()
                .any(|name| parse_voice_credit(name).is_some())
        {
            for name in names {
                self.add_voice_credit(name);
            }
        } else {
            self.add_voice_credit(credit);
        }
    }

    /// Adds a credit whose trailing `(CV: ...)` group, if any, voices every character before it.
    fn add_voice_credit(&mut self, credit: &str) {
        let Some((characters, voice_actors)) = parse_voice_credit(credit) else {
            self.add_artist(credit.trim());
            return;
        };
        for character in &characters {
            self.add_artist(character);
        }
        let relation = |source: &str, target: &str, target_type| ArtistRelationMetadata {
            source_artist: source.to_string(),
            target_artist: target.to_string(),
            relation_type: ArtistRelationKind::VoiceActor,
            source_artist_type: Some(ParsedArtistType::Person),
            target_artist_type: target_type,
        };
        let character = Some(ParsedArtistType::Character);
        if characters.len() == voice_actors.len() {
            for (target, source) in characters.iter().zip(&voice_actors) {
                self.add_relation(relation(source, target, character));
            }
        } else if let [source] = voice_actors.as_slice() {
            for target in &characters {
                self.add_relation(relation(source, target, character));
            }
        } else if let [target] = characters.as_slice() {
            for source in &voice_actors {
                self.add_relation(relation(source, target, None));
            }
        }
    }

    fn add_artist(&mut self, name: &str) {
        if !self.artists.iter().any(|artist| artist == name) {
            self.artists.push(name.to_string());
        }
    }

    fn add_relation(&mut self, relation: ArtistRelationMetadata) {
        if !self.relations.contains(&relation) {
            self.relations.push(relation);
        }
    }

    /// Adds the relations another credit list names that this one doesn't.
    pub fn add_relations(&mut self, relations: impl IntoIterator<Item = ArtistRelationMetadata>) {
        for relation in relations {
            self.add_relation(relation);
        }
    }
}

/// The characters and voice actors of a credit ending in a `(CV: ...)` group.
fn parse_voice_credit(credit: &str) -> Option<(Vec<&str>, Vec<&str>)> {
    let credit = credit.trim();
    let (last, _) = credit.char_indices().next_back()?;
    let &(opener, _) = bracket_pairs(credit)
        .iter()
        .find(|&&(_, closer)| closer == last)?;
    let voice_actors = strip_cv_marker(&credit[opener + char_len_at(credit, opener)..last])?;
    let characters = split_names(&credit[..opener]);
    let voice_actors = split_names(voice_actors);
    (!characters.is_empty() && !voice_actors.is_empty()).then_some((characters, voice_actors))
}

/// What follows a `CV` marker and its delimiter.
fn strip_cv_marker(value: &str) -> Option<&str> {
    let value = value.trim_start();
    let rest = value
        .get(..2)
        .filter(|marker| marker.eq_ignore_ascii_case("cv"))
        .map(|_| &value[2..])?;
    let delimited = rest.starts_with(|ch: char| {
        ch.is_whitespace() || matches!(ch, ':' | '\u{ff1a}' | '.' | '\u{ff0e}')
    });
    let rest = rest
        .trim_start()
        .trim_start_matches([':', '\u{ff1a}', '.', '\u{ff0e}'])
        .trim();
    (delimited && !rest.is_empty()).then_some(rest)
}

/// The guests the title's first feature marker that names any introduces: up to the closer of
/// the brackets the marker sits in, or to the end of a title it doesn't.
fn title_guests(title: &str) -> Vec<&str> {
    let pairs = bracket_pairs(title);
    title
        .char_indices()
        .filter_map(|(index, _)| Some((index, feature_marker_at(title, index)?)))
        .map(|(marker, marker_len)| {
            let end = pairs
                .iter()
                .filter(|&&(opener, closer)| opener < marker && marker < closer)
                .map(|&(_, closer)| closer)
                .min()
                .unwrap_or(title.len());
            let guests = title[marker + marker_len..end].trim_start_matches(|ch: char| {
                ch.is_whitespace() || matches!(ch, ':' | '-' | '\u{2013}' | '\u{2014}')
            });
            split_names(guests)
        })
        .find(|guests| !guests.is_empty())
        .unwrap_or_default()
}

/// The name a credit gives its one artist, or the credit itself when it names several.
pub(crate) fn credited_name(credit: &str) -> String {
    let mut parsed = ParsedArtistCredits::default();
    if !credit.trim().is_empty() {
        parsed.add_credit(credit);
    }
    match <[String; 1]>::try_from(parsed.artists) {
        Ok([name]) => name,
        Err(_) => credit.trim().to_string(),
    }
}

fn contains_artist_case_insensitive(artists: &[String], candidate: &str) -> bool {
    let candidate_lower = candidate.to_lowercase();
    artists
        .iter()
        .any(|artist| artist == candidate || artist.to_lowercase() == candidate_lower)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn artists(values: &[&str], title: Option<&str>) -> Vec<String> {
        parse_artist_credits(values, title).artists
    }

    fn voiced(
        source: &str,
        target: &str,
        target_type: Option<ParsedArtistType>,
    ) -> ArtistRelationMetadata {
        ArtistRelationMetadata {
            source_artist: source.to_string(),
            target_artist: target.to_string(),
            relation_type: ArtistRelationKind::VoiceActor,
            source_artist_type: Some(ParsedArtistType::Person),
            target_artist_type: target_type,
        }
    }

    const CHARACTER: Option<ParsedArtistType> = Some(ParsedArtistType::Character);

    #[test]
    fn tag_values_split_on_semicolons_and_feature_markers() {
        assert_eq!(artists(&["nameless; とあ"], None), ["nameless", "とあ"]);
        assert_eq!(
            artists(&["Andora;Wami；梓川"], None),
            ["Andora", "Wami", "梓川"]
        );
        assert_eq!(artists(&["LiSA feat. PABLO"], None), ["LiSA", "PABLO"]);
        assert_eq!(artists(&["A FT. B featuring C"], None), ["A", "B", "C"]);
        assert_eq!(
            artists(&["Loos feat.Meramipop"], None),
            ["Loos", "Meramipop"]
        );
        assert_eq!(
            artists(&["D.watt(IOSYS)feat.Asana"], None),
            ["D.watt(IOSYS)", "Asana"]
        );
        assert_eq!(
            artists(&["A featuring: B", "C feat.: D", "E featuring：F"], None),
            ["A", "B", "C", "D", "E", "F"]
        );
    }

    #[test]
    fn tag_values_keep_lists_and_conjunctions_whole() {
        assert_eq!(
            artists(&["Fear, And Loathing In Las Vegas"], None),
            ["Fear, And Loathing In Las Vegas"]
        );
        assert_eq!(artists(&["imase & なとり"], None), ["imase & なとり"]);
        assert_eq!(artists(&["AC/DC"], None), ["AC/DC"]);
        assert_eq!(
            artists(&["Mitchie M feat. 松下, ゆいこんぬ"], None),
            ["Mitchie M", "松下, ゆいこんぬ"]
        );
    }

    #[test]
    fn feature_markers_must_stand_apart_from_words() {
        for name in [
            "Little Feat",
            "Daft Punk",
            "FT Island",
            "A ft B",
            "6 ft Under",
            "Defeat. Featherweight",
            "まだ仔feat. 松下",
            "Featuring",
            "Cafe\u{301}feat. B",
            "Caf\u{e9}feat. B",
        ] {
            assert_eq!(artists(&[name], None), [name]);
        }
    }

    #[test]
    fn feature_markers_opening_a_credit_belong_to_it() {
        assert_eq!(artists(&[" FT. Island"], None), ["FT. Island"]);
        assert_eq!(artists(&["A;FT Island"], None), ["A", "FT Island"]);
        assert_eq!(artists(&["A; Ft. Island"], None), ["A", "Ft. Island"]);
        assert_eq!(
            artists(&["X"], Some("Song (feat. B & Ft. Island)")),
            ["X", "B", "Ft. Island"]
        );
    }

    #[test]
    fn separators_inside_brackets_do_not_split() {
        assert_eq!(
            artists(&["Aliesrite* (Ym1024 feat. lamie*)"], None),
            ["Aliesrite* (Ym1024 feat. lamie*)"]
        );
        assert_eq!(artists(&["A [B; C]; D"], None), ["A [B; C]", "D"]);
        assert_eq!(artists(&["A【B; C】; D"], None), ["A【B; C】", "D"]);
        assert_eq!(artists(&["A（B；C）；D"], None), ["A（B；C）", "D"]);
        assert_eq!(artists(&["A (B [C; D]); E"], None), ["A (B [C; D])", "E"]);
    }

    #[test]
    fn unmatched_brackets_are_plain_text() {
        assert_eq!(artists(&["A) ; B"], None), ["A)", "B"]);
        assert_eq!(artists(&["A (B; C"], None), ["A (B", "C"]);
        assert_eq!(artists(&["A (B]; C)"], None), ["A (B]; C)"]);
        assert_eq!(artists(&["A [B); C"], None), ["A [B)", "C"]);
    }

    #[test]
    fn every_tag_value_splits() {
        assert_eq!(artists(&["A; B", "C", " ", "B"], None), ["A", "B", "C"]);
        assert!(artists(&[" ", ";"], None).is_empty());
    }

    #[test]
    fn title_guests_join_a_lone_artist() {
        assert_eq!(
            artists(
                &["MIMiNARI"],
                Some("厭わない (feat. 富田美憂 & 市ノ瀬加那)")
            ),
            ["MIMiNARI", "富田美憂", "市ノ瀬加那"]
        );
        assert_eq!(
            artists(&["A"], Some("Song [feat. B, C、D; E and F feat. G，H＆I]")),
            ["A", "B", "C", "D", "E", "F", "G", "H", "I"]
        );
        assert_eq!(artists(&["A"], Some("Song 【ft. B】 (Live)")), ["A", "B"]);
        assert_eq!(
            artists(&["A"], Some("Song (Remix feat. B) [Live]")),
            ["A", "B"]
        );
        assert_eq!(artists(&["A", "B"], Some("Song (feat. C)")), ["A", "B"]);
        assert_eq!(artists(&["A"], Some("Song (feat. a)")), ["A"]);
        assert_eq!(artists(&["A"], Some("Song (featuring: B)")), ["A", "B"]);
    }

    #[test]
    fn title_guests_keep_their_own_brackets() {
        assert_eq!(
            artists(&["X"], Some("Song (feat. Foo (Bar))")),
            ["X", "Foo (Bar)"]
        );
        assert_eq!(
            artists(&["X"], Some("Song feat. Foo (Bar)")),
            ["X", "Foo (Bar)"]
        );
        assert_eq!(
            artists(&["X"], Some("Song feat. Foo (Bar) & Baz [Qux]")),
            ["X", "Foo (Bar)", "Baz [Qux]"]
        );
    }

    #[test]
    fn title_guests_keep_trailing_punctuation() {
        assert_eq!(
            artists(&["矢鴇つかさ"], Some("Song feat. kalon.")),
            ["矢鴇つかさ", "kalon."]
        );
        assert_eq!(artists(&["X"], Some("Song (feat. Wham!)")), ["X", "Wham!"]);
    }

    #[test]
    fn title_guests_read_case_changing_titles() {
        assert_eq!(artists(&["X"], Some("İ feat. 富田美憂")), ["X", "富田美憂"]);
        assert_eq!(artists(&["X"], Some("ẞİ (FEAT. Ǆ)")), ["X", "Ǆ"]);
    }

    #[test]
    fn title_feature_markers_must_stand_apart_from_words() {
        for title in [
            "Defeat",
            "Ft. Lauderdale",
            "Little Feat",
            "Song (feat.)",
            "Song ft Guest",
            "Little Feat (feat B)",
            "6 ft Under",
        ] {
            assert_eq!(artists(&["X"], Some(title)), ["X"], "{title}");
        }
    }

    #[test]
    fn an_empty_feature_clause_leaves_the_next_one() {
        assert_eq!(artists(&["X"], Some("Song (feat.) feat. B")), ["X", "B"]);
        assert_eq!(artists(&["X"], Some("Song (feat.) (feat. B)")), ["X", "B"]);
    }

    #[test]
    fn voice_credits_relate_characters_to_their_actors() {
        let parsed = parse_artist_credits(["井ノ華六花（CV.瀬戸桃子）"], None);
        assert_eq!(parsed.artists, ["井ノ華六花"]);
        assert_eq!(
            parsed.relations,
            [voiced("瀬戸桃子", "井ノ華六花", CHARACTER)]
        );

        let parsed = parse_artist_credits(["A【CV: B】", "C [cv C1 & C2]"], None);
        assert_eq!(parsed.artists, ["A", "C"]);
        assert_eq!(
            parsed.relations,
            [
                voiced("B", "A", CHARACTER),
                voiced("C1", "C", None),
                voiced("C2", "C", None),
            ]
        );
    }

    #[test]
    fn voice_credits_split_on_semicolons() {
        let parsed = parse_artist_credits(
            ["B小町; ルビー（CV：伊駒ゆりえ）; 有馬かな（CV：潘めぐみ）"],
            None,
        );
        assert_eq!(parsed.artists, ["B小町", "ルビー", "有馬かな"]);
        assert_eq!(parsed.relations.len(), 2);

        let parsed = parse_artist_credits(["A；B (CV: C; D)"], None);
        assert_eq!(parsed.artists, ["A", "B"]);
        assert_eq!(
            parsed.relations,
            [voiced("C", "B", None), voiced("D", "B", None)]
        );

        let parsed = parse_artist_credits(["A、B and C (CV: D，E ＆ F)"], None);
        assert_eq!(parsed.artists, ["A", "B", "C"]);
        assert_eq!(
            parsed.relations,
            [
                voiced("D", "A", CHARACTER),
                voiced("E", "B", CHARACTER),
                voiced("F", "C", CHARACTER),
            ]
        );
    }

    #[test]
    fn voice_actors_split_on_feature_markers() {
        let parsed = parse_artist_credits(["A (CV: B feat. C)"], None);
        assert_eq!(parsed.artists, ["A"]);
        assert_eq!(
            parsed.relations,
            [voiced("B", "A", None), voiced("C", "A", None)]
        );

        let parsed = parse_artist_credits(["A (CV: Ft. Island)"], None);
        assert_eq!(parsed.relations, [voiced("Ft. Island", "A", CHARACTER)]);
    }

    #[test]
    fn each_character_takes_its_own_voice_credit() {
        let parsed =
            parse_artist_credits(["ルビー（CV：伊駒ゆりえ）、有馬かな（CV：潘めぐみ）"], None);
        assert_eq!(parsed.artists, ["ルビー", "有馬かな"]);
        assert_eq!(
            parsed.relations,
            [
                voiced("伊駒ゆりえ", "ルビー", CHARACTER),
                voiced("潘めぐみ", "有馬かな", CHARACTER),
            ]
        );

        let parsed = parse_artist_credits(["A (CV: B), C (CV: D)"], None);
        assert_eq!(parsed.artists, ["A", "C"]);
        assert_eq!(
            parsed.relations,
            [voiced("B", "A", CHARACTER), voiced("D", "C", CHARACTER)]
        );

        let parsed = parse_artist_credits(["Group, A (CV: B) & C (CV: D, E)"], None);
        assert_eq!(parsed.artists, ["Group", "A", "C"]);
        assert_eq!(
            parsed.relations,
            [
                voiced("B", "A", CHARACTER),
                voiced("D", "C", None),
                voiced("E", "C", None),
            ]
        );
    }

    #[test]
    fn characters_before_a_shared_voice_credit_share_it() {
        let parsed = parse_artist_credits(["桜島麻衣、古賀朋絵(CV:瀬戸麻沙美、東山奈央)"], None);
        assert_eq!(parsed.artists, ["桜島麻衣", "古賀朋絵"]);
        assert_eq!(
            parsed.relations,
            [
                voiced("瀬戸麻沙美", "桜島麻衣", CHARACTER),
                voiced("東山奈央", "古賀朋絵", CHARACTER),
            ]
        );
    }

    #[test]
    fn voice_markers_need_a_delimiter() {
        let parsed = parse_artist_credits(["Artist (CVR)"], None);
        assert_eq!(parsed.artists, ["Artist (CVR)"]);
        assert!(parsed.relations.is_empty());
        for credit in ["Artist (CV)", "Artist (CV: )", "(CV: A)", "Artist (CVS: A)"] {
            let parsed = parse_artist_credits([credit], None);
            assert_eq!(parsed.artists, [credit]);
            assert!(parsed.relations.is_empty());
        }
    }

    #[test]
    fn title_guests_take_voice_credits() {
        let parsed = parse_artist_credits(["A"], Some("Song (feat. B (CV: C))"));
        assert_eq!(parsed.artists, ["A", "B"]);
        assert_eq!(parsed.relations, [voiced("C", "B", CHARACTER)]);
    }

    #[test]
    fn title_guests_follow_voice_parsing_of_the_lone_artist() {
        let parsed = parse_artist_credits(["A (CV: B)"], Some("Song (feat. C)"));
        assert_eq!(parsed.artists, ["A", "C"]);
    }
}
