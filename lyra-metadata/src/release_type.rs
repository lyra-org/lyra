// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! MusicBrainz release group types, as files tag them.

use serde::{
    Deserialize,
    Serialize,
};

/// A primary release group type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ReleaseType {
    Album,
    Single,
    #[serde(rename = "ep")]
    EP,
    Broadcast,
    Other,
}

impl ReleaseType {
    fn from_tag(token: &str) -> Option<Self> {
        Some(match token {
            "album" => Self::Album,
            "single" => Self::Single,
            "ep" => Self::EP,
            "broadcast" => Self::Broadcast,
            "other" => Self::Other,
            _ => return None,
        })
    }
}

/// A secondary release group type, which qualifies the primary one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SecondaryReleaseType {
    Compilation,
    Soundtrack,
    Spokenword,
    Interview,
    Audiobook,
    AudioDrama,
    Live,
    Remix,
    DjMix,
    Mixtape,
    Demo,
    FieldRecording,
}

impl SecondaryReleaseType {
    fn from_tag(token: &str) -> Option<Self> {
        Some(match token {
            "compilation" => Self::Compilation,
            "soundtrack" => Self::Soundtrack,
            "spokenword" => Self::Spokenword,
            "interview" => Self::Interview,
            "audiobook" => Self::Audiobook,
            "audio drama" => Self::AudioDrama,
            "live" => Self::Live,
            "remix" => Self::Remix,
            "dj-mix" => Self::DjMix,
            "mixtape/street" => Self::Mixtape,
            "demo" => Self::Demo,
            "field recording" => Self::FieldRecording,
            _ => return None,
        })
    }
}

/// The release group types a track's tags name, the secondary ones in declaration order.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReleaseTypes {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub primary: Option<ReleaseType>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secondary: Vec<SecondaryReleaseType>,
}

impl ReleaseTypes {
    pub fn is_empty(&self) -> bool {
        self.primary.is_none() && self.secondary.is_empty()
    }
}

/// Parses a release type tag's values, written as MusicBrainz names them in lowercase: the
/// primary type and then the secondary ones, as separate values or joined with `/`. The first
/// primary type found is the primary, and the secondary ones are kept in declaration order, not
/// as tagged; unrecognized names are ignored.
pub fn parse_release_types<S: AsRef<str>>(values: impl IntoIterator<Item = S>) -> ReleaseTypes {
    let mut types = ReleaseTypes::default();
    for value in values {
        let value = value.as_ref().trim().to_lowercase();
        let mut parts = value.split('/').map(str::trim).peekable();
        while let Some(part) = parts.next() {
            // `mixtape/street` is one name that holds the separator.
            let token = if part == "mixtape" && parts.peek() == Some(&"street") {
                parts.next();
                "mixtape/street"
            } else {
                part
            };
            if let Some(primary) = ReleaseType::from_tag(token) {
                types.primary.get_or_insert(primary);
            } else if let Some(secondary) = SecondaryReleaseType::from_tag(token)
                && !types.secondary.contains(&secondary)
            {
                types.secondary.push(secondary);
            }
        }
    }
    types.secondary.sort_unstable();
    types
}

/// The release types a release's tracks agree on. Tracks without one are ignored; conflicting
/// types yield none.
pub fn release_types<'a>(per_track: impl IntoIterator<Item = &'a ReleaseTypes>) -> ReleaseTypes {
    let mut tagged = per_track.into_iter().filter(|types| !types.is_empty());
    let Some(first) = tagged.next() else {
        return ReleaseTypes::default();
    };
    if tagged.all(|types| types == first) {
        first.clone()
    } else {
        ReleaseTypes::default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(values: &[&str]) -> ReleaseTypes {
        parse_release_types(values)
    }

    #[test]
    fn separate_values_name_the_primary_then_the_secondary_types() {
        assert_eq!(
            parse(&["album", "compilation", "live"]),
            ReleaseTypes {
                primary: Some(ReleaseType::Album),
                secondary: vec![
                    SecondaryReleaseType::Compilation,
                    SecondaryReleaseType::Live
                ],
            }
        );
    }

    #[test]
    fn joined_values_split_without_breaking_mixtape_street() {
        assert_eq!(
            parse(&[" Album/Mixtape/Street/DJ-mix "]),
            ReleaseTypes {
                primary: Some(ReleaseType::Album),
                secondary: vec![SecondaryReleaseType::DjMix, SecondaryReleaseType::Mixtape],
            }
        );
        assert_eq!(
            parse(&["mixtape/street"]).secondary,
            [SecondaryReleaseType::Mixtape]
        );
    }

    #[test]
    fn multi_word_names_and_repeats() {
        assert_eq!(
            parse(&["ep/audio drama", "field recording", "audio drama", "single"]),
            ReleaseTypes {
                primary: Some(ReleaseType::EP),
                secondary: vec![
                    SecondaryReleaseType::AudioDrama,
                    SecondaryReleaseType::FieldRecording,
                ],
            }
        );
    }

    #[test]
    fn unknown_names_are_ignored() {
        assert!(parse(&["", "street", "bootleg", "1"]).is_empty());
        assert_eq!(
            parse(&["soundtrack", "unknown"]),
            ReleaseTypes {
                primary: None,
                secondary: vec![SecondaryReleaseType::Soundtrack],
            }
        );
    }

    #[test]
    fn a_release_takes_the_types_its_tagged_tracks_agree_on() {
        let live_album = parse(&["album", "live"]);
        let album = parse(&["album"]);
        let untagged = ReleaseTypes::default();
        assert_eq!(
            release_types([&live_album, &untagged, &live_album]),
            live_album
        );
        assert!(release_types([&live_album, &album]).is_empty());
        assert_eq!(
            release_types([
                &parse(&["album/live/compilation"]),
                &parse(&["album", "compilation", "live"]),
            ]),
            ReleaseTypes {
                primary: Some(ReleaseType::Album),
                secondary: vec![
                    SecondaryReleaseType::Compilation,
                    SecondaryReleaseType::Live
                ],
            }
        );
        assert!(release_types([&untagged]).is_empty());
    }
}
