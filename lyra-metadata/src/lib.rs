// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

mod artists;
mod coalesce;
mod edition;
mod filename;
mod lists;
pub mod locale;
mod loudness;
mod path;
mod release_type;
mod sort;
mod year;

pub use artists::{
    ArtistRelationKind,
    ArtistRelationMetadata,
    ParsedArtistCredits,
    ParsedArtistType,
    normalize_unicode_nfc,
    normalize_unicode_nfkc,
    parse_artist_credits,
};
pub use coalesce::{
    coalesce_release_groups,
    disc_number_from_folder_name,
};
pub use edition::{
    MediaFormat,
    barcodes_match,
    collect_media_formats,
    media_formats_match,
    normalize_barcode,
    parse_media_formats,
    release_barcode,
    release_media_formats,
};
pub use filename::fill_from_filename;
pub use loudness::RawGainTags;
pub use path::{
    extract_lookup_hints_from_file_path,
    extract_lookup_hints_from_file_path_with_library_root,
    extract_year_from_file_path_for_canonical,
    infer_lookup_hints_from_tracks,
};
pub use release_type::{
    ReleaseType,
    ReleaseTypes,
    SecondaryReleaseType,
    parse_release_types,
    release_types,
};
pub use sort::{
    SortName,
    SortNames,
    pair_artist_sort_names,
    pair_sort_names,
};
pub use year::{
    extract_year,
    find_year_in,
    normalize_release_date,
};

use std::{
    cmp::Ordering,
    collections::HashSet,
    path::PathBuf,
};

use serde::{
    Deserialize,
    Serialize,
};

/// Raw tag values read directly from audio files, before any processing.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RawTrackTags {
    pub file_path: String,
    pub album: Option<String>,
    #[serde(default)]
    pub album_artists: Vec<String>,
    #[serde(default)]
    pub artists: Vec<String>,
    pub title: Option<String>,
    pub date: Option<String>,
    pub copyright: Option<String>,
    #[serde(default)]
    pub genres: Vec<String>,
    pub label: Option<String>,
    pub catalog_number: Option<String>,
    #[serde(default, skip_serializing_if = "SortNames::is_empty")]
    pub sort_names: SortNames,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub media: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub barcode: Option<String>,
    /// The release type tag's values, as written.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub release_types: Vec<String>,
    pub disc: Option<u32>,
    pub disc_total: Option<u32>,
    pub track: Option<u32>,
    pub track_total: Option<u32>,
    pub duration_ms: u64,
    #[serde(flatten)]
    pub gain: RawGainTags,
    /// The file name doesn't name this track, so its title, and any artist
    /// named with it, come from tags alone.
    #[serde(skip)]
    pub title_from_tags_only: bool,
    /// Whatever else dates this track falls back to its path's year itself,
    /// so its year here comes from tags alone.
    #[serde(skip)]
    pub year_from_tags_only: bool,
}

/// Processed track metadata (pure, no database IDs).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrackMetadata {
    #[serde(skip)]
    pub id: i64,
    pub file_path: Option<String>,
    pub album: Option<String>,
    pub album_artists: Option<Vec<String>>,
    pub date: Option<String>,
    pub year: Option<u32>,
    pub title: Option<String>,
    pub artists: Option<Vec<String>>,
    #[serde(default)]
    pub artist_relations: Vec<ArtistRelationMetadata>,
    pub disc: Option<u32>,
    pub disc_total: Option<u32>,
    pub track: Option<u32>,
    pub track_total: Option<u32>,
    pub duration_ms: Option<u64>,
    pub genres: Option<Vec<String>>,
    pub label: Option<String>,
    pub catalog_number: Option<String>,
    #[serde(default)]
    pub sort_names: SortNames,
    #[serde(default)]
    pub media_formats: Vec<MediaFormat>,
    #[serde(default)]
    pub barcode: Option<String>,
    #[serde(default)]
    pub release_types: ReleaseTypes,
    /// Gain in dB relative to the ReplayGain 2.0 reference (-18 LUFS).
    #[serde(default)]
    pub track_gain_db: Option<f64>,
    #[serde(default)]
    pub album_gain_db: Option<f64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct LookupHints {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub artist_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub album_title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub year: Option<u32>,
}

pub trait ReleaseCoalesceTrack: Clone {
    fn album(&self) -> Option<&str>;
    fn set_album(&mut self, album: Option<String>);
    fn album_artists(&self) -> Option<&[String]>;
    fn artists(&self) -> Option<&[String]>;
    fn year(&self) -> Option<u32>;
    fn disc(&self) -> Option<u32>;
    fn track(&self) -> Option<u32>;
    fn barcode(&self) -> Option<&str>;
}

impl ReleaseCoalesceTrack for TrackMetadata {
    fn album(&self) -> Option<&str> {
        self.album.as_deref()
    }

    fn set_album(&mut self, album: Option<String>) {
        self.album = album;
    }

    fn album_artists(&self) -> Option<&[String]> {
        self.album_artists.as_deref()
    }

    fn artists(&self) -> Option<&[String]> {
        self.artists.as_deref()
    }

    fn year(&self) -> Option<u32> {
        self.year
    }

    fn disc(&self) -> Option<u32> {
        self.disc
    }

    fn track(&self) -> Option<u32> {
        self.track
    }

    fn barcode(&self) -> Option<&str> {
        self.barcode.as_deref()
    }
}

#[derive(Debug, Clone)]
pub struct ParsedReleaseGroup<T> {
    pub coalesce_group_key: usize,
    pub source_dir: String,
    pub tracks: Vec<T>,
}

/// The genres a track's genre values name, each value split on its commas, without repeats.
pub fn split_genres<S: AsRef<str>>(values: impl IntoIterator<Item = S>) -> Option<Vec<String>> {
    let mut seen = HashSet::new();
    let mut genres = Vec::new();
    for value in values {
        for genre in lists::split_genre_value(value.as_ref()) {
            // `Folk, World, & Country` lists its last genre after a conjunction.
            let genre = genre.strip_prefix('&').map_or(genre, str::trim_start);
            if !genre.is_empty() && seen.insert(genre.to_string()) {
                genres.push(genre.to_string());
            }
        }
    }
    (!genres.is_empty()).then_some(genres)
}

fn non_empty(values: Vec<String>) -> Option<Vec<String>> {
    (!values.is_empty()).then_some(values)
}

/// Process raw tags into sorted, processed `TrackMetadata`.
/// Replicates the pure logic from `parse_metadata` without file I/O.
pub fn process_raw_tags(raw_tags: Vec<RawTrackTags>) -> Vec<TrackMetadata> {
    let mut paths: Vec<(PathBuf, bool)> = Vec::new();
    let mut processed: Vec<TrackMetadata> = Vec::new();

    for raw in raw_tags {
        let album_credits = parse_artist_credits(&raw.album_artists, None);
        let mut credits = parse_artist_credits(&raw.artists, None);
        credits.add_relations(album_credits.relations);

        let date = raw.date.as_deref().and_then(year::normalize_release_date);
        let year = extract_year(raw.date.as_deref(), raw.copyright.as_deref()).or_else(|| {
            if raw.year_from_tags_only {
                None
            } else {
                path::extract_year_from_file_path_for_canonical(&raw.file_path)
            }
        });
        let genres = split_genres(&raw.genres);

        let meta = TrackMetadata {
            id: 0,
            file_path: Some(raw.file_path.clone()),
            album: raw.album,
            album_artists: non_empty(album_credits.artists),
            date,
            year,
            title: raw.title,
            artists: non_empty(credits.artists),
            artist_relations: credits.relations,
            disc: raw.disc,
            disc_total: raw.disc_total,
            track: raw.track,
            track_total: raw.track_total,
            duration_ms: Some(raw.duration_ms),
            genres,
            label: raw.label.and_then(|s| {
                let t = s.trim();
                if t.is_empty() {
                    None
                } else {
                    Some(t.to_string())
                }
            }),
            catalog_number: raw.catalog_number.and_then(|s| {
                let t = s.trim();
                if t.is_empty() {
                    None
                } else {
                    Some(t.to_string())
                }
            }),
            sort_names: raw.sort_names.cleaned(),
            media_formats: raw
                .media
                .as_deref()
                .map(parse_media_formats)
                .unwrap_or_default(),
            barcode: raw.barcode.as_deref().and_then(normalize_barcode),
            release_types: parse_release_types(&raw.release_types),
            track_gain_db: raw.gain.track_gain_db(),
            album_gain_db: raw.gain.album_gain_db(),
        };

        paths.push((PathBuf::from(raw.file_path), !raw.title_from_tags_only));
        processed.push(meta);
    }

    // Fill missing fields from filenames
    let known_artists: Vec<String> = processed
        .iter()
        .flat_map(|m| {
            m.artists
                .iter()
                .chain(m.album_artists.iter())
                .flat_map(|v| v.iter().cloned())
        })
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    for (meta, (path, stem_names_track)) in processed.iter_mut().zip(paths.iter()) {
        if meta.title.is_none()
            || meta.album.is_none()
            || meta.track.is_none()
            || meta.disc.is_none()
            || meta.artists.is_none()
        {
            fill_from_filename(meta, path, &known_artists, *stem_names_track);
        }

        if let Some(title) = meta.title.as_deref() {
            let mut credits = ParsedArtistCredits {
                artists: meta.artists.take().unwrap_or_default(),
                relations: std::mem::take(&mut meta.artist_relations),
            };
            credits.add_title_guests(title);
            meta.artists = non_empty(credits.artists);
            meta.artist_relations = credits.relations;
        }
    }

    // Sort by album_artists, year, album, disc, track, title
    processed.sort_by(|a, b| {
        let a_artist = a
            .album_artists
            .as_ref()
            .map(|v| v.join(", "))
            .unwrap_or_default()
            .to_ascii_lowercase();
        let b_artist = b
            .album_artists
            .as_ref()
            .map(|v| v.join(", "))
            .unwrap_or_default()
            .to_ascii_lowercase();
        let ord_artist = a_artist.cmp(&b_artist);
        if ord_artist != Ordering::Equal {
            return ord_artist;
        }

        let a_year = a.year.unwrap_or(0);
        let b_year = b.year.unwrap_or(0);
        let ord_year = a_year.cmp(&b_year);
        if ord_year != Ordering::Equal {
            return ord_year;
        }

        let a_album = a.album.as_deref().unwrap_or("").to_ascii_lowercase();
        let b_album = b.album.as_deref().unwrap_or("").to_ascii_lowercase();
        let ord_album = a_album.cmp(&b_album);
        if ord_album != Ordering::Equal {
            return ord_album;
        }

        let a_disc = a.disc.unwrap_or(1);
        let b_disc = b.disc.unwrap_or(1);
        let ord_disc = a_disc.cmp(&b_disc);
        if ord_disc != Ordering::Equal {
            return ord_disc;
        }

        let a_track = a.track.unwrap_or(0);
        let b_track = b.track.unwrap_or(0);
        let ord_track = a_track.cmp(&b_track);
        if ord_track != Ordering::Equal {
            return ord_track;
        }

        let a_title = a.title.as_deref().unwrap_or("").to_ascii_lowercase();
        let b_title = b.title.as_deref().unwrap_or("").to_ascii_lowercase();
        a_title.cmp(&b_title)
    });

    processed
}

#[cfg(test)]
mod tests {
    use super::{
        ArtistRelationKind,
        LookupHints,
        ParsedArtistType,
        ParsedReleaseGroup,
        RawTrackTags,
        TrackMetadata,
        coalesce_release_groups,
        extract_lookup_hints_from_file_path,
        extract_lookup_hints_from_file_path_with_library_root,
        infer_lookup_hints_from_tracks,
        process_raw_tags,
    };

    #[test]
    fn genres_split_only_on_supported_delimiters_and_trim_values() {
        assert_eq!(
            crate::split_genres(Some(
                "R&B/Soul, Stage & Screen, Drum & Bass, Rhythm and Blues, Electronic, Pop, Stage & Screen, J-Pop, Future Bass、Rap/Hip Hop (Live, Remastered)".to_string()
            )),
            Some(vec![
                "R&B/Soul",
                "Stage & Screen",
                "Drum & Bass",
                "Rhythm and Blues",
                "Electronic",
                "Pop",
                "J-Pop",
                "Future Bass",
                "Rap/Hip Hop (Live, Remastered)"
            ].into_iter().map(str::to_string).collect())
        );
        assert_eq!(
            crate::split_genres(Some("J-Pop ".to_string())),
            Some(vec!["J-Pop".to_string()])
        );
        assert_eq!(crate::split_genres(Some("  ".to_string())), None);
        assert_eq!(
            crate::split_genres(Some("Pop, Pop, Pop".to_string())),
            Some(vec!["Pop".to_string()])
        );
        assert_eq!(crate::split_genres(Some(" , 、 ".to_string())), None);
        assert_eq!(
            crate::split_genres(Some("Folk, World, & Country".to_string())),
            Some(vec![
                "Folk".to_string(),
                "World".to_string(),
                "Country".to_string()
            ])
        );
        assert_eq!(
            crate::split_genres(Some("Pop, &".to_string())),
            Some(vec!["Pop".to_string()])
        );
        assert_eq!(
            crate::split_genres(Some("Stage & Screen".to_string())),
            Some(vec!["Stage & Screen".to_string()])
        );
        assert_eq!(
            crate::split_genres(["J-POP/General", "Rap/Hip Hop"]),
            Some(vec!["J-POP/General".to_string(), "Rap/Hip Hop".to_string()])
        );
        assert_eq!(
            crate::split_genres(["J-pop", " ", "Dance, Rock", "J-pop"]),
            Some(vec![
                "J-pop".to_string(),
                "Dance".to_string(),
                "Rock".to_string()
            ])
        );
    }

    #[test]
    fn process_raw_tags_enriches_single_artist_with_title_features() {
        let raw = RawTrackTags {
            file_path: "/tmp/test.flac".to_string(),
            album: Some("厭わない".to_string()),
            album_artists: vec!["MIMiNARI".to_string()],
            artists: vec!["MIMiNARI".to_string()],
            title: Some("厭わない (feat. 富田美憂 & 市ノ瀬加那)".to_string()),
            date: Some("2023-01-17".to_string()),
            copyright: None,
            genres: Vec::new(),
            label: None,
            catalog_number: None,
            sort_names: Default::default(),
            media: None,
            barcode: None,
            release_types: Default::default(),
            disc: Some(1),
            disc_total: Some(1),
            track: Some(1),
            track_total: Some(1),
            duration_ms: 213_672,
            gain: Default::default(),
            title_from_tags_only: false,
            year_from_tags_only: false,
        };

        let processed = process_raw_tags(vec![raw]);
        assert_eq!(processed.len(), 1);

        let artists = processed[0].artists.as_ref().expect("artists should exist");
        assert_eq!(
            artists,
            &vec![
                "MIMiNARI".to_string(),
                "富田美憂".to_string(),
                "市ノ瀬加那".to_string()
            ]
        );
    }

    fn tagged(file_path: &str, artists: &[&str], title: Option<&str>) -> RawTrackTags {
        RawTrackTags {
            file_path: file_path.to_string(),
            album: Some("Album".to_string()),
            album_artists: Vec::new(),
            artists: artists.iter().map(|artist| artist.to_string()).collect(),
            title: title.map(str::to_string),
            date: None,
            copyright: None,
            genres: Vec::new(),
            label: None,
            catalog_number: None,
            sort_names: Default::default(),
            media: None,
            barcode: None,
            release_types: Default::default(),
            disc: Some(1),
            disc_total: None,
            track: None,
            track_total: None,
            duration_ms: 1_000,
            gain: Default::default(),
            title_from_tags_only: false,
            year_from_tags_only: false,
        }
    }

    #[test]
    fn process_raw_tags_splits_every_artist_value() {
        let processed = process_raw_tags(vec![tagged(
            "/music/Album/01 Song.flac",
            &["nameless; とあ", "C"],
            Some("Song"),
        )]);
        assert_eq!(
            processed[0].artists,
            Some(vec![
                "nameless".to_string(),
                "とあ".to_string(),
                "C".to_string()
            ])
        );
    }

    #[test]
    fn process_raw_tags_matches_file_names_against_voiced_names() {
        let processed = process_raw_tags(vec![
            tagged("/music/Album/01 Song.flac", &["A (CV: B)"], Some("Song")),
            tagged("/music/Album/02 A - Other (feat. C).flac", &[" "], None),
        ]);
        assert_eq!(processed[0].artists, Some(vec!["A".to_string()]));
        assert_eq!(processed[0].artist_relations.len(), 1);
        assert_eq!(processed[1].title.as_deref(), Some("Other (feat. C)"));
        assert_eq!(
            processed[1].artists,
            Some(vec!["A".to_string(), "C".to_string()])
        );
    }

    #[test]
    fn process_raw_tags_takes_no_features_from_an_untrusted_file_name() {
        let raw = RawTrackTags {
            file_path: "/tmp/Album/Container (feat. Guest).flac".to_string(),
            album: Some("Album".to_string()),
            album_artists: Vec::new(),
            artists: vec!["Container".to_string()],
            title: None,
            date: None,
            copyright: None,
            genres: Vec::new(),
            label: None,
            catalog_number: None,
            sort_names: Default::default(),
            media: None,
            barcode: None,
            release_types: Default::default(),
            disc: None,
            disc_total: None,
            track: None,
            track_total: None,
            duration_ms: 1_000,
            gain: Default::default(),
            title_from_tags_only: true,
            year_from_tags_only: false,
        };

        let processed = process_raw_tags(vec![raw]);
        assert_eq!(processed[0].title, None);
        assert_eq!(processed[0].artists, Some(vec!["Container".to_string()]));
    }

    #[test]
    fn process_raw_tags_takes_years_from_tags_alone_when_asked() {
        let raw = |date: Option<&str>, copyright: Option<&str>| RawTrackTags {
            file_path: "/tmp/Album (1990)/01 - One.flac".to_string(),
            album: Some("Album".to_string()),
            album_artists: Vec::new(),
            artists: vec!["Artist".to_string()],
            title: Some("One".to_string()),
            date: date.map(str::to_string),
            copyright: copyright.map(str::to_string),
            genres: Vec::new(),
            label: None,
            catalog_number: None,
            sort_names: Default::default(),
            media: None,
            barcode: None,
            release_types: Default::default(),
            disc: None,
            disc_total: None,
            track: None,
            track_total: None,
            duration_ms: 1_000,
            gain: Default::default(),
            title_from_tags_only: false,
            year_from_tags_only: true,
        };

        let years: Vec<_> = process_raw_tags(vec![
            raw(None, None),
            raw(Some("2001"), None),
            raw(None, Some("℗ 2003 Label")),
        ])
        .into_iter()
        .map(|track| track.year)
        .collect();
        assert_eq!(years, [None, Some(2001), Some(2003)]);
    }

    #[test]
    fn process_raw_tags_does_not_append_when_multiple_artists_already_tagged() {
        let raw = RawTrackTags {
            file_path: "/tmp/test2.flac".to_string(),
            album: Some("厭わない".to_string()),
            album_artists: vec!["MIMiNARI".to_string()],
            artists: vec!["MIMiNARI".to_string(), "富田美憂".to_string()],
            title: Some("厭わない (feat. 富田美憂 & 市ノ瀬加那)".to_string()),
            date: Some("2023-01-17".to_string()),
            copyright: None,
            genres: Vec::new(),
            label: None,
            catalog_number: None,
            sort_names: Default::default(),
            media: None,
            barcode: None,
            release_types: Default::default(),
            disc: Some(1),
            disc_total: Some(1),
            track: Some(1),
            track_total: Some(1),
            duration_ms: 213_672,
            gain: Default::default(),
            title_from_tags_only: false,
            year_from_tags_only: false,
        };

        let processed = process_raw_tags(vec![raw]);
        assert_eq!(processed.len(), 1);

        let artists = processed[0].artists.as_ref().expect("artists should exist");
        assert_eq!(
            artists,
            &vec!["MIMiNARI".to_string(), "富田美憂".to_string()]
        );
    }

    #[test]
    fn process_raw_tags_parses_single_cv_artist_credit() {
        let raw = RawTrackTags {
            file_path: "/tmp/rikka.flac".to_string(),
            album: Some("瞬く日々へ".to_string()),
            album_artists: vec!["井ノ華六花（CV.瀬戸桃子）".to_string()],
            artists: vec!["井ノ華六花（CV.瀬戸桃子）".to_string()],
            title: Some("瞬く日々へ".to_string()),
            date: Some("2026-01-01".to_string()),
            copyright: None,
            genres: Vec::new(),
            label: None,
            catalog_number: None,
            sort_names: Default::default(),
            media: None,
            barcode: None,
            release_types: Default::default(),
            disc: Some(1),
            disc_total: Some(1),
            track: Some(1),
            track_total: Some(1),
            duration_ms: 180_000,
            gain: Default::default(),
            title_from_tags_only: false,
            year_from_tags_only: false,
        };

        let processed = process_raw_tags(vec![raw]);
        let track = &processed[0];
        assert_eq!(
            track.album_artists.as_deref(),
            Some(&["井ノ華六花".to_string()][..])
        );
        assert_eq!(
            track.artists.as_deref(),
            Some(&["井ノ華六花".to_string()][..])
        );
        assert_eq!(track.artist_relations.len(), 1);
        let relation = &track.artist_relations[0];
        assert_eq!(relation.source_artist, "瀬戸桃子");
        assert_eq!(relation.target_artist, "井ノ華六花");
        assert_eq!(relation.relation_type, ArtistRelationKind::VoiceActor);
        assert_eq!(relation.source_artist_type, Some(ParsedArtistType::Person));
        assert_eq!(
            relation.target_artist_type,
            Some(ParsedArtistType::Character)
        );
    }

    #[test]
    fn process_raw_tags_parses_equal_cv_artist_lists() {
        let raw = RawTrackTags {
            file_path: "/tmp/fukashigi.flac".to_string(),
            album: Some("不可思議のカルテ".to_string()),
            album_artists: Vec::new(),
            artists: vec![
                "桜島麻衣、古賀朋絵、双葉理央(CV:瀬戸麻沙美、東山奈央、種﨑敦美)".to_string(),
            ],
            title: Some("不可思議のカルテ".to_string()),
            date: Some("2018-10-03".to_string()),
            copyright: None,
            genres: Vec::new(),
            label: None,
            catalog_number: None,
            sort_names: Default::default(),
            media: None,
            barcode: None,
            release_types: Default::default(),
            disc: Some(1),
            disc_total: Some(1),
            track: Some(1),
            track_total: Some(1),
            duration_ms: 240_000,
            gain: Default::default(),
            title_from_tags_only: false,
            year_from_tags_only: false,
        };

        let processed = process_raw_tags(vec![raw]);
        let track = &processed[0];
        assert_eq!(
            track.artists.as_deref(),
            Some(
                &[
                    "桜島麻衣".to_string(),
                    "古賀朋絵".to_string(),
                    "双葉理央".to_string()
                ][..]
            )
        );
        let pairs: Vec<(&str, &str)> = track
            .artist_relations
            .iter()
            .map(|relation| {
                (
                    relation.source_artist.as_str(),
                    relation.target_artist.as_str(),
                )
            })
            .collect();
        assert_eq!(
            pairs,
            vec![
                ("瀬戸麻沙美", "桜島麻衣"),
                ("東山奈央", "古賀朋絵"),
                ("種﨑敦美", "双葉理央")
            ]
        );
        assert!(
            track
                .artist_relations
                .iter()
                .all(|relation| relation.target_artist_type == Some(ParsedArtistType::Character))
        );
    }

    #[test]
    fn process_raw_tags_parses_one_cv_for_multiple_characters() {
        let raw = RawTrackTags {
            file_path: "/tmp/shared-cv.flac".to_string(),
            album: Some("Shared CV".to_string()),
            album_artists: Vec::new(),
            artists: vec!["朝比奈姉妹、朝比奈母(CV:佐藤花子)".to_string()],
            title: Some("Shared CV".to_string()),
            date: Some("2024-01-01".to_string()),
            copyright: None,
            genres: Vec::new(),
            label: None,
            catalog_number: None,
            sort_names: Default::default(),
            media: None,
            barcode: None,
            release_types: Default::default(),
            disc: Some(1),
            disc_total: Some(1),
            track: Some(1),
            track_total: Some(1),
            duration_ms: 180_000,
            gain: Default::default(),
            title_from_tags_only: false,
            year_from_tags_only: false,
        };

        let processed = process_raw_tags(vec![raw]);
        let track = &processed[0];
        assert_eq!(
            track.artists.as_deref(),
            Some(&["朝比奈姉妹".to_string(), "朝比奈母".to_string()][..])
        );
        let pairs: Vec<(&str, &str)> = track
            .artist_relations
            .iter()
            .map(|relation| {
                (
                    relation.source_artist.as_str(),
                    relation.target_artist.as_str(),
                )
            })
            .collect();
        assert_eq!(
            pairs,
            vec![("佐藤花子", "朝比奈姉妹"), ("佐藤花子", "朝比奈母")]
        );
        assert!(
            track
                .artist_relations
                .iter()
                .all(|relation| relation.target_artist_type == Some(ParsedArtistType::Character))
        );
    }

    #[test]
    fn process_raw_tags_keeps_group_cv_credit_as_single_primary_artist() {
        let raw = RawTrackTags {
            file_path: "/tmp/sweet-bullet.flac".to_string(),
            album: Some("不可思議のカルテ".to_string()),
            album_artists: Vec::new(),
            artists: vec![
                "スイートバレット(CV：内田真礼、雨宮 天、うらのねこ、こまりまこ、いちいちご)"
                    .to_string(),
            ],
            title: Some("BABY!".to_string()),
            date: Some("2018-10-03".to_string()),
            copyright: None,
            genres: Vec::new(),
            label: None,
            catalog_number: None,
            sort_names: Default::default(),
            media: None,
            barcode: None,
            release_types: Default::default(),
            disc: Some(1),
            disc_total: Some(1),
            track: Some(2),
            track_total: Some(4),
            duration_ms: 220_000,
            gain: Default::default(),
            title_from_tags_only: false,
            year_from_tags_only: false,
        };

        let processed = process_raw_tags(vec![raw]);
        let track = &processed[0];
        assert_eq!(
            track.artists.as_deref(),
            Some(&["スイートバレット".to_string()][..])
        );
        assert_eq!(track.artist_relations.len(), 5);
        assert!(
            track
                .artist_relations
                .iter()
                .all(|relation| relation.target_artist == "スイートバレット"
                    && relation.target_artist_type.is_none())
        );
    }

    #[test]
    fn process_raw_tags_uses_file_path_year_when_tags_missing() {
        let raw = RawTrackTags {
            file_path: "/music/Aimer - Daydream (2016) [FLAC]/01 - Insane Dream.flac".to_string(),
            album: Some("Daydream".to_string()),
            album_artists: vec!["Aimer".to_string()],
            artists: vec!["Aimer".to_string()],
            title: Some("Insane Dream".to_string()),
            date: None,
            copyright: None,
            genres: Vec::new(),
            label: None,
            catalog_number: None,
            sort_names: Default::default(),
            media: None,
            barcode: None,
            release_types: Default::default(),
            disc: Some(1),
            disc_total: Some(1),
            track: Some(1),
            track_total: Some(10),
            duration_ms: 240_000,
            gain: Default::default(),
            title_from_tags_only: false,
            year_from_tags_only: false,
        };

        let processed = process_raw_tags(vec![raw]);
        assert_eq!(processed.len(), 1);
        assert_eq!(processed[0].year, Some(2016));
    }

    #[test]
    fn process_raw_tags_prefers_tag_year_over_file_path_year() {
        let raw = RawTrackTags {
            file_path: "/music/Aimer - Daydream (2016) [FLAC]/01 - Insane Dream.flac".to_string(),
            album: Some("Daydream".to_string()),
            album_artists: vec!["Aimer".to_string()],
            artists: vec!["Aimer".to_string()],
            title: Some("Insane Dream".to_string()),
            date: Some("2020-01-01".to_string()),
            copyright: None,
            genres: Vec::new(),
            label: None,
            catalog_number: None,
            sort_names: Default::default(),
            media: None,
            barcode: None,
            release_types: Default::default(),
            disc: Some(1),
            disc_total: Some(1),
            track: Some(1),
            track_total: Some(10),
            duration_ms: 240_000,
            gain: Default::default(),
            title_from_tags_only: false,
            year_from_tags_only: false,
        };

        let processed = process_raw_tags(vec![raw]);
        assert_eq!(processed.len(), 1);
        assert_eq!(processed[0].date.as_deref(), Some("2020-01-01"));
        assert_eq!(processed[0].year, Some(2020));
    }

    #[test]
    fn process_raw_tags_does_not_use_weak_file_path_year_pattern_for_canonical_year() {
        let raw = RawTrackTags {
            file_path: "/music/CAT2016 Edition/01 - Track.flac".to_string(),
            album: Some("Edition".to_string()),
            album_artists: vec!["Aimer".to_string()],
            artists: vec!["Aimer".to_string()],
            title: Some("Track".to_string()),
            date: None,
            copyright: None,
            genres: Vec::new(),
            label: None,
            catalog_number: None,
            sort_names: Default::default(),
            media: None,
            barcode: None,
            release_types: Default::default(),
            disc: Some(1),
            disc_total: Some(1),
            track: Some(1),
            track_total: Some(10),
            duration_ms: 240_000,
            gain: Default::default(),
            title_from_tags_only: false,
            year_from_tags_only: false,
        };

        let processed = process_raw_tags(vec![raw]);
        assert_eq!(processed.len(), 1);
        assert_eq!(processed[0].year, None);
    }

    #[test]
    fn extract_lookup_hints_from_file_path_extracts_artist_album_and_year() {
        let hints = extract_lookup_hints_from_file_path(
            "/music/Aimer - Daydream (2016) [FLAC]/01 - Insane Dream.flac",
        );
        assert_eq!(
            hints,
            LookupHints {
                artist_name: Some("Aimer".to_string()),
                album_title: Some("Daydream".to_string()),
                year: Some(2016),
            }
        );
    }

    #[test]
    fn extract_lookup_hints_from_file_path_returns_year_only_when_no_dash_title() {
        let hints = extract_lookup_hints_from_file_path(
            "/music/[2017] 青春のエキサイトメント/01 track.flac",
        );
        assert_eq!(
            hints,
            LookupHints {
                artist_name: None,
                album_title: None,
                year: Some(2017),
            }
        );
    }

    #[test]
    fn extract_lookup_hints_from_windows_file_path_extracts_artist_album_and_year() {
        let hints = extract_lookup_hints_from_file_path(
            r"C:\music\Aimer - Daydream (2016) [FLAC]\01 - Insane Dream.flac",
        );
        assert_eq!(
            hints,
            LookupHints {
                artist_name: Some("Aimer".to_string()),
                album_title: Some("Daydream".to_string()),
                year: Some(2016),
            }
        );
    }

    #[test]
    fn extract_lookup_hints_from_file_path_extracts_artist_album_from_hierarchy() {
        let hints = extract_lookup_hints_from_file_path_with_library_root(
            "/music/Green Apelsin/Северный ветер [2021]/01 - Северный ветер.flac",
            Some("/music"),
        );
        assert_eq!(
            hints,
            LookupHints {
                artist_name: Some("Green Apelsin".to_string()),
                album_title: Some("Северный ветер".to_string()),
                year: Some(2021),
            }
        );
    }

    #[test]
    fn extract_lookup_hints_from_windows_file_path_extracts_artist_album_from_hierarchy() {
        let hints = extract_lookup_hints_from_file_path_with_library_root(
            r"C:\Users\User\moosic\Green Apelsin\Северный ветер [2021]\01 - Северный ветер.flac",
            Some(r"C:\Users\User\moosic"),
        );
        assert_eq!(
            hints,
            LookupHints {
                artist_name: Some("Green Apelsin".to_string()),
                album_title: Some("Северный ветер".to_string()),
                year: Some(2021),
            }
        );
    }

    #[test]
    fn extract_lookup_hints_with_nonmatching_root_handles_unicode_path() {
        let hints = extract_lookup_hints_from_file_path_with_library_root(
            "鈴木雅之 - ALL TIME ROCK 'N' ROLL [FLAC]/ESCL-5394/01.flac",
            Some("."),
        );
        assert_eq!(
            hints,
            LookupHints {
                artist_name: Some("鈴木雅之".to_string()),
                album_title: Some("ALL TIME ROCK 'N' ROLL".to_string()),
                year: None,
            }
        );
    }

    #[test]
    fn extract_lookup_hints_from_file_path_does_not_use_hierarchy_without_library_root() {
        let hints = extract_lookup_hints_from_file_path(
            "/music/Green Apelsin/Северный ветер [2021]/01 - Северный ветер.flac",
        );
        assert_eq!(
            hints,
            LookupHints {
                artist_name: None,
                album_title: None,
                year: Some(2021),
            }
        );
    }

    #[test]
    fn infer_lookup_hints_from_tracks_uses_first_artist_album_and_first_year() {
        let hints = infer_lookup_hints_from_tracks(&[
            LookupHints {
                artist_name: None,
                album_title: None,
                year: Some(2019),
            },
            LookupHints {
                artist_name: Some("Aimer".to_string()),
                album_title: Some("Daydream".to_string()),
                year: Some(2016),
            },
            LookupHints {
                artist_name: Some("Other".to_string()),
                album_title: Some("Other Album".to_string()),
                year: Some(2014),
            },
        ]);
        assert_eq!(
            hints,
            LookupHints {
                artist_name: Some("Aimer".to_string()),
                album_title: Some("Daydream".to_string()),
                year: Some(2019),
            }
        );
    }

    fn coalesce_track(
        file_path: &str,
        album: &str,
        artist: &str,
        year: Option<u32>,
        disc: Option<u32>,
        track: u32,
    ) -> TrackMetadata {
        TrackMetadata {
            id: 0,
            file_path: Some(file_path.to_string()),
            album: Some(album.to_string()),
            album_artists: Some(vec![artist.to_string()]),
            date: None,
            year,
            title: Some(format!("Track {track}")),
            artists: Some(vec![artist.to_string()]),
            artist_relations: Vec::new(),
            disc,
            disc_total: None,
            track: Some(track),
            track_total: None,
            duration_ms: None,
            genres: None,
            label: None,
            catalog_number: None,
            sort_names: Default::default(),
            media_formats: Vec::new(),
            barcode: None,
            release_types: Default::default(),
            track_gain_db: None,
            album_gain_db: None,
        }
    }

    fn parsed_group(
        coalesce_group_key: usize,
        source_dir: &str,
        tracks: Vec<TrackMetadata>,
    ) -> ParsedReleaseGroup<TrackMetadata> {
        ParsedReleaseGroup {
            coalesce_group_key,
            source_dir: source_dir.to_string(),
            tracks,
        }
    }

    #[test]
    fn coalesce_release_groups_merges_non_overlapping_discs_and_rewrites_album_title() {
        let groups = vec![
            parsed_group(
                0,
                "/music/release/DISC1",
                vec![coalesce_track(
                    "/music/release/DISC1/01.flac",
                    "Release Title",
                    "Artist",
                    Some(2024),
                    Some(1),
                    1,
                )],
            ),
            parsed_group(
                0,
                "/music/release/DISC2",
                vec![coalesce_track(
                    "/music/release/DISC2/01.flac",
                    "Bonus Disc Title",
                    "Artist",
                    Some(2024),
                    Some(2),
                    1,
                )],
            ),
        ];

        let coalesced = coalesce_release_groups(groups);
        assert_eq!(coalesced.len(), 1);
        assert_eq!(coalesced[0].len(), 2);
        assert!(
            coalesced[0]
                .iter()
                .all(|track| track.album.as_deref() == Some("Release Title"))
        );
    }

    #[test]
    fn coalesce_release_groups_keeps_differently_titled_nested_folders_apart() {
        let group = |dir: &str, album: &str, track: u32| {
            parsed_group(
                0,
                dir,
                vec![coalesce_track(
                    &format!("{dir}/{track:02}.flac"),
                    album,
                    "Artist",
                    Some(2024),
                    None,
                    track,
                )],
            )
        };
        let coalesced = coalesce_release_groups(vec![
            group("/music/Artist", "Loose", 1),
            group("/music/Artist/One", "One", 2),
            group("/music/Artist/Two", "Two", 3),
        ]);

        let mut albums = coalesced
            .iter()
            .map(|batch| {
                assert_eq!(batch.len(), 1);
                batch[0].album.clone().unwrap_or_default()
            })
            .collect::<Vec<_>>();
        albums.sort();
        assert_eq!(albums, ["Loose", "One", "Two"]);
    }

    #[test]
    fn coalesce_release_groups_merges_a_disc_folder_into_its_album_folder() {
        let coalesced = coalesce_release_groups(vec![
            parsed_group(
                0,
                "/music/Album",
                vec![coalesce_track(
                    "/music/Album/01.flac",
                    "Album",
                    "Artist",
                    Some(2024),
                    Some(1),
                    1,
                )],
            ),
            parsed_group(
                0,
                "/music/Album/Disc 2",
                vec![coalesce_track(
                    "/music/Album/Disc 2/01.flac",
                    "Album (Bonus)",
                    "Artist",
                    Some(2024),
                    Some(2),
                    1,
                )],
            ),
        ]);

        assert_eq!(coalesced.len(), 1);
        assert_eq!(coalesced[0].len(), 2);
    }

    #[test]
    fn coalesce_release_groups_merges_multi_artist_discs_without_consensus_artist() {
        let mut disc1_track1 = coalesce_track(
            "/music/release/DISC1/01.flac",
            "Compilation Title",
            "Artist A",
            Some(2024),
            Some(1),
            1,
        );
        disc1_track1.album_artists = None;
        let mut disc1_track2 = coalesce_track(
            "/music/release/DISC1/02.flac",
            "Compilation Title",
            "Artist B",
            Some(2024),
            Some(1),
            2,
        );
        disc1_track2.album_artists = None;

        let mut disc2_track1 = coalesce_track(
            "/music/release/DISC2/01.flac",
            "Compilation Bonus",
            "Artist C",
            Some(2024),
            Some(2),
            1,
        );
        disc2_track1.album_artists = None;
        let mut disc2_track2 = coalesce_track(
            "/music/release/DISC2/02.flac",
            "Compilation Bonus",
            "Artist D",
            Some(2024),
            Some(2),
            2,
        );
        disc2_track2.album_artists = None;

        let groups = vec![
            parsed_group(0, "/music/release/DISC1", vec![disc1_track1, disc1_track2]),
            parsed_group(0, "/music/release/DISC2", vec![disc2_track1, disc2_track2]),
        ];

        let coalesced = coalesce_release_groups(groups);
        assert_eq!(coalesced.len(), 1);
        assert_eq!(coalesced[0].len(), 4);
        assert!(
            coalesced[0]
                .iter()
                .all(|track| track.album.as_deref() == Some("Compilation Title"))
        );
    }

    #[test]
    fn coalesce_release_groups_vetoes_resolved_disc_track_overlap() {
        let groups = vec![
            parsed_group(
                0,
                "/music/release/DISC1",
                vec![coalesce_track(
                    "/music/release/DISC1/01.flac",
                    "Disc One",
                    "Artist",
                    Some(2024),
                    Some(1),
                    1,
                )],
            ),
            parsed_group(
                0,
                "/music/release/DISC2",
                vec![coalesce_track(
                    "/music/release/DISC2/01.flac",
                    "Disc Two",
                    "Artist",
                    Some(2024),
                    Some(1),
                    1,
                )],
            ),
        ];

        let coalesced = coalesce_release_groups(groups);
        assert_eq!(coalesced.len(), 2);
        assert!(coalesced.iter().all(|batch| batch.len() == 1));
    }

    #[test]
    fn coalesce_release_groups_uses_folder_fallback_for_missing_disc_overlap() {
        let groups = vec![
            parsed_group(
                0,
                "/music/release/DISC1",
                vec![coalesce_track(
                    "/music/release/DISC1/01.flac",
                    "Release Title",
                    "Artist",
                    Some(2024),
                    None,
                    1,
                )],
            ),
            parsed_group(
                0,
                "/music/release/DISC2",
                vec![coalesce_track(
                    "/music/release/DISC2/01.flac",
                    "Disc Two Title",
                    "Artist",
                    Some(2024),
                    None,
                    1,
                )],
            ),
        ];

        let coalesced = coalesce_release_groups(groups);
        assert_eq!(coalesced.len(), 1);
        assert_eq!(coalesced[0].len(), 2);
        assert!(
            coalesced[0]
                .iter()
                .all(|track| track.album.as_deref() == Some("Release Title"))
        );
    }

    #[test]
    fn coalesce_release_groups_splits_mixed_folder_titles_and_merges_matching_main_title() {
        let groups = vec![
            parsed_group(
                0,
                "/music/212",
                vec![
                    coalesce_track(
                        "/music/212/01.flac",
                        "212",
                        "nameless; とあ",
                        Some(2015),
                        None,
                        1,
                    ),
                    coalesce_track(
                        "/music/212/02.flac",
                        "212",
                        "nameless; とあ",
                        Some(2015),
                        None,
                        2,
                    ),
                ],
            ),
            parsed_group(
                0,
                "/music/212/Bonus",
                vec![
                    coalesce_track(
                        "/music/212/Bonus/01.flac",
                        "212 ボカロver.CD",
                        "nameless; とあ",
                        Some(2015),
                        None,
                        1,
                    ),
                    coalesce_track(
                        "/music/212/Bonus/02.flac",
                        "212 ボカロver.CD",
                        "nameless; とあ",
                        Some(2015),
                        None,
                        2,
                    ),
                    coalesce_track(
                        "/music/212/Bonus/13.flac",
                        "212",
                        "nameless; とあ",
                        Some(2015),
                        None,
                        13,
                    ),
                ],
            ),
        ];

        let coalesced = coalesce_release_groups(groups);
        assert_eq!(coalesced.len(), 2);

        let merged_main = coalesced
            .iter()
            .find(|batch| batch.iter().any(|track| track.track == Some(13)))
            .expect("expected main-release batch with track 13");
        let mut main_tracks: Vec<u32> =
            merged_main.iter().filter_map(|track| track.track).collect();
        main_tracks.sort_unstable();
        assert_eq!(main_tracks, vec![1, 2, 13]);
        assert!(
            merged_main
                .iter()
                .all(|track| track.album.as_deref() == Some("212"))
        );

        let bonus_only = coalesced
            .iter()
            .find(|batch| {
                batch
                    .iter()
                    .all(|track| track.album.as_deref() == Some("212 ボカロver.CD"))
            })
            .expect("expected separate bonus-release batch");
        let mut bonus_tracks: Vec<u32> =
            bonus_only.iter().filter_map(|track| track.track).collect();
        bonus_tracks.sort_unstable();
        assert_eq!(bonus_tracks, vec![1, 2]);
    }
}
