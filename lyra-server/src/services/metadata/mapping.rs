// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::{
    collections::{
        BTreeMap,
        HashSet,
    },
    path::PathBuf,
};

use lofty::{
    properties::FileProperties,
    tag::{
        Accessor,
        ItemKey,
        Tag,
    },
};
use lyra_metadata::{
    RawGainTags,
    RawTrackTags,
    SortName,
    SortNames,
};

use lyra_db::metadata::mapping_config::{
    self,
    FieldName,
    MappingRule,
    MetadataMappingConfig,
};

/// Source keys a [`MappingRule`] may name: those that can populate a [`FieldName`].
pub(crate) const SOURCE_KEYS: &[(&str, ItemKey)] = &[
    ("AlbumTitle", ItemKey::AlbumTitle),
    ("OriginalAlbumTitle", ItemKey::OriginalAlbumTitle),
    ("SetSubtitle", ItemKey::SetSubtitle),
    ("ShowName", ItemKey::ShowName),
    ("ContentGroup", ItemKey::ContentGroup),
    ("Work", ItemKey::Work),
    ("TrackTitle", ItemKey::TrackTitle),
    ("TrackSubtitle", ItemKey::TrackSubtitle),
    ("Movement", ItemKey::Movement),
    ("AlbumArtist", ItemKey::AlbumArtist),
    ("AlbumArtists", ItemKey::AlbumArtists),
    ("TrackArtist", ItemKey::TrackArtist),
    ("TrackArtists", ItemKey::TrackArtists),
    ("OriginalArtist", ItemKey::OriginalArtist),
    ("Composer", ItemKey::Composer),
    ("Conductor", ItemKey::Conductor),
    ("Performer", ItemKey::Performer),
    ("Producer", ItemKey::Producer),
    ("Lyricist", ItemKey::Lyricist),
    ("Arranger", ItemKey::Arranger),
    ("Remixer", ItemKey::Remixer),
    ("Engineer", ItemKey::Engineer),
    ("Writer", ItemKey::Writer),
    ("Director", ItemKey::Director),
    ("RecordingDate", ItemKey::RecordingDate),
    ("ReleaseDate", ItemKey::ReleaseDate),
    ("OriginalReleaseDate", ItemKey::OriginalReleaseDate),
    ("Year", ItemKey::Year),
    ("CopyrightMessage", ItemKey::CopyrightMessage),
    ("Genre", ItemKey::Genre),
    ("Label", ItemKey::Label),
    ("CatalogNumber", ItemKey::CatalogNumber),
];

// Every name key lofty gives a sort key, paired with it, by the kind of name it holds.
const TITLE_SORT_KEYS: &[(ItemKey, ItemKey)] =
    &[(ItemKey::TrackTitle, ItemKey::TrackTitleSortOrder)];
const ALBUM_SORT_KEYS: &[(ItemKey, ItemKey)] = &[
    (ItemKey::AlbumTitle, ItemKey::AlbumTitleSortOrder),
    (ItemKey::ShowName, ItemKey::ShowNameSortOrder),
];
const ARTIST_SORT_KEYS: &[(ItemKey, ItemKey)] = &[
    (ItemKey::TrackArtist, ItemKey::TrackArtistSortOrder),
    (ItemKey::TrackArtists, ItemKey::TrackArtistSortOrder),
    (ItemKey::AlbumArtist, ItemKey::AlbumArtistSortOrder),
    (ItemKey::AlbumArtists, ItemKey::AlbumArtistSortOrder),
    (ItemKey::Composer, ItemKey::ComposerSortOrder),
];

pub(crate) fn resolve_item_key(name: &str) -> Option<ItemKey> {
    SOURCE_KEYS
        .iter()
        .find(|(key_name, _)| *key_name == name)
        .map(|&(_, key)| key)
}

/// The stored rules, seeding [`default_config`] when none exist yet.
pub(crate) fn ensure_config(db: &mut agdb::DbAny) -> anyhow::Result<MetadataMappingConfig> {
    mapping_config::ensure(db, default_config)
}

/// Replaces the stored rules. Unknown `source_key`s are rejected here so
/// no caller can bypass validation.
pub(crate) fn update_config(
    db: &mut agdb::DbAny,
    config: &MetadataMappingConfig,
) -> anyhow::Result<()> {
    for rule in &config.rules {
        if resolve_item_key(&rule.source_key).is_none() {
            anyhow::bail!(
                "unsupported source_key '{}': not a recognised ItemKey variant",
                rule.source_key
            );
        }
    }
    mapping_config::update(db, config)
}

/// Fields without a [`FieldName`] (numbering, audio properties, edition
/// and gain tags) are read directly.
pub(crate) fn apply_mapping(
    tag: &Tag,
    properties: &FileProperties,
    file_path: &str,
    config: &MetadataMappingConfig,
) -> RawTrackTags {
    let mut album: Option<String> = None;
    let mut title: Option<String> = None;
    let mut album_artists: Vec<String> = Vec::new();
    let mut artists: Vec<String> = Vec::new();
    let mut date: Option<String> = None;
    let mut copyright: Option<String> = None;
    let mut genres: Vec<String> = Vec::new();
    let mut label: Option<String> = None;
    let mut catalog_number: Option<String> = None;

    for rule in &config.rules {
        let Some(key) = resolve_item_key(&rule.source_key) else {
            continue;
        };
        match rule.destination {
            FieldName::Album => fill_scalar(&mut album, tag, key),
            FieldName::Title => fill_scalar(&mut title, tag, key),
            FieldName::Date => fill_scalar(&mut date, tag, key),
            FieldName::Copyright => fill_scalar(&mut copyright, tag, key),
            FieldName::Genre => fill_genres(&mut genres, tag, key),
            FieldName::Label => fill_scalar(&mut label, tag, key),
            FieldName::CatalogNumber => fill_scalar(&mut catalog_number, tag, key),
            FieldName::AlbumArtists => fill_multi(&mut album_artists, tag, key),
            FieldName::Artists => fill_multi(&mut artists, tag, key),
        }
    }

    RawTrackTags {
        file_path: file_path.to_string(),
        album,
        album_artists,
        artists,
        title,
        date,
        copyright,
        genres,
        label,
        catalog_number,
        sort_names: SortNames {
            titles: sort_names(tag, TITLE_SORT_KEYS, lyra_metadata::pair_sort_names),
            albums: sort_names(tag, ALBUM_SORT_KEYS, lyra_metadata::pair_sort_names),
            artists: sort_names(tag, ARTIST_SORT_KEYS, lyra_metadata::pair_artist_sort_names),
        },
        media: non_empty_string(tag, ItemKey::OriginalMediaType),
        barcode: non_empty_string(tag, ItemKey::Barcode),
        release_types: tag
            .get_strings(ItemKey::MusicBrainzReleaseType)
            .map(str::to_string)
            .collect(),
        disc: tag.disk(),
        disc_total: tag.disk_total(),
        track: tag.track(),
        track_total: tag.track_total(),
        duration_ms: properties.duration().as_millis() as u64,
        gain: RawGainTags {
            replaygain_track_gain: non_empty_string(tag, ItemKey::ReplayGainTrackGain),
            replaygain_album_gain: non_empty_string(tag, ItemKey::ReplayGainAlbumGain),
            r128_track_gain: non_empty_string(tag, ItemKey::R128TrackGain),
            r128_album_gain: non_empty_string(tag, ItemKey::R128AlbumGain),
        },
        title_from_tags_only: false,
        year_from_tags_only: false,
    }
}

// The three `coalesce.rs` poison points: release grouping collapses
// without title/album, and unrelated releases merge on title alone
// without an artist key. Disc/track numbers are excluded — singles,
// podcasts, and loose files are valid with those missing.
/// A field a track needs from its file: a title, an album, or an artist or album artist
/// (`artist_key`).
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum MissingRequiredField {
    Title,
    Album,
    ArtistKey,
}

impl MissingRequiredField {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Title => "title",
            Self::Album => "album",
            Self::ArtistKey => "artist_key",
        }
    }

    pub(crate) fn from_str(value: &str) -> anyhow::Result<Self> {
        match value {
            "title" => Ok(Self::Title),
            "album" => Ok(Self::Album),
            "artist_key" => Ok(Self::ArtistKey),
            _ => anyhow::bail!("unknown required field: {value}"),
        }
    }
}

/// The album and artist key a track's mapped tags lack. Local inference
/// may still supply its title, and [`name_albums_by_folder`] its album, but
/// file names are not safe release keys.
pub(crate) fn missing_required_tags(raw: &RawTrackTags) -> Vec<MissingRequiredField> {
    let mut missing = Vec::new();
    if is_blank(raw.album.as_deref()) {
        missing.push(MissingRequiredField::Album);
    }
    if raw
        .artists
        .iter()
        .chain(&raw.album_artists)
        .all(|value| value.trim().is_empty())
    {
        missing.push(MissingRequiredField::ArtistKey);
    }
    missing
}

pub(crate) fn missing_title(title: Option<&str>) -> Option<MissingRequiredField> {
    is_blank(title).then_some(MissingRequiredField::Title)
}

#[derive(Debug)]
pub(crate) struct ProcessedTags {
    pub(crate) tracks: Vec<lyra_metadata::TrackMetadata>,
    pub(crate) rejected: Vec<RejectedTags>,
}

#[derive(Debug)]
pub(crate) struct RejectedTags {
    pub(crate) file_path: String,
    pub(crate) missing: Vec<MissingRequiredField>,
}

/// Processes a directory group's tags together, so filename artist matching
/// spans the group. Each file comes with the album folder that may name its
/// album, as [`name_albums_by_folder`] names it, then tracks missing a required
/// tag are rejected, and tracks whose title may be inferred but wasn't.
pub(crate) fn process_tags(files: Vec<(RawTrackTags, Option<PathBuf>)>) -> ProcessedTags {
    let raw_tags = name_albums_by_folder(files);
    let mut rejected = Vec::new();
    let mut accepted = Vec::with_capacity(raw_tags.len());
    for raw in raw_tags {
        let missing = missing_required_tags(&raw);
        if missing.is_empty() {
            accepted.push(raw);
        } else {
            rejected.push(RejectedTags {
                file_path: raw.file_path,
                missing,
            });
        }
    }
    let titles_from_tags_only: HashSet<String> = accepted
        .iter()
        .filter(|raw| raw.title_from_tags_only)
        .map(|raw| raw.file_path.clone())
        .collect();

    let mut tracks = Vec::with_capacity(accepted.len());
    for track in lyra_metadata::process_raw_tags(accepted) {
        let file_path = track.file_path.clone().unwrap_or_default();
        match missing_title(track.title.as_deref()) {
            Some(missing) if !titles_from_tags_only.contains(&file_path) => {
                rejected.push(RejectedTags {
                    file_path,
                    missing: vec![missing],
                });
            }
            _ => tracks.push(track),
        }
    }
    ProcessedTags { tracks, rejected }
}

/// Gives the files of each album folder the folder's name for their album when none of them has
/// an album tag and every one credits an artist they all share, by the names their artist and
/// album-artist tags split into. Files without a folder keep their tags.
fn name_albums_by_folder(files: Vec<(RawTrackTags, Option<PathBuf>)>) -> Vec<RawTrackTags> {
    let mut folders: BTreeMap<PathBuf, Vec<usize>> = BTreeMap::new();
    let mut raw_tags = Vec::with_capacity(files.len());
    for (index, (raw, folder)) in files.into_iter().enumerate() {
        if let Some(folder) = folder {
            folders.entry(folder).or_default().push(index);
        }
        raw_tags.push(raw);
    }
    for (folder, files) in folders {
        let Some(name) = folder.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if files
            .iter()
            .any(|&index| !is_blank(raw_tags[index].album.as_deref()))
        {
            continue;
        }
        let mut credited = files.iter().map(|&index| artist_names(&raw_tags[index]));
        let shared = credited.next().map(|first| {
            credited.fold(first, |shared, names| {
                shared.intersection(&names).cloned().collect()
            })
        });
        if shared.is_none_or(|shared| shared.is_empty()) {
            continue;
        }
        for index in files {
            raw_tags[index].album = Some(name.to_string());
        }
    }
    raw_tags
}

/// Every artist name a file's artist and album-artist tags credit, parsed as scanning parses
/// them, and compared without case.
fn artist_names(raw: &RawTrackTags) -> HashSet<String> {
    [&raw.artists, &raw.album_artists]
        .into_iter()
        .flat_map(|values| lyra_metadata::parse_artist_credits(values, None).artists)
        .map(|name| {
            lyra_metadata::normalize_unicode_nfc(&name)
                .trim()
                .to_lowercase()
        })
        .filter(|name| !name.is_empty())
        .collect()
}

fn is_blank(value: Option<&str>) -> bool {
    value.unwrap_or("").trim().is_empty()
}

fn non_empty_string(tag: &Tag, key: ItemKey) -> Option<String> {
    tag.get_string(key)
        .filter(|value| !value.is_empty())
        .map(str::to_string)
}

/// Sort values are read whatever the mapping does with their names: they
/// apply only to names equal to the ones they sort.
fn sort_names<'a>(
    tag: &'a Tag,
    keys: &[(ItemKey, ItemKey)],
    pair: fn(Vec<&'a str>, Vec<&'a str>) -> Vec<SortName>,
) -> Vec<SortName> {
    keys.iter()
        .flat_map(|&(name_key, sort_key)| {
            pair(
                tag.get_strings(name_key).collect(),
                tag.get_strings(sort_key).collect(),
            )
        })
        .collect()
}

/// Blank values leave the slot to a later rule.
fn fill_scalar(slot: &mut Option<String>, tag: &Tag, key: ItemKey) {
    if slot.is_some() {
        return;
    }
    if let Some(value) = tag.get_string(key)
        && !value.trim().is_empty()
    {
        *slot = Some(value.to_string());
    }
}

/// Values naming no genre leave the slot to a later rule.
fn fill_genres(slot: &mut Vec<String>, tag: &Tag, key: ItemKey) {
    if slot.is_empty() && lyra_metadata::split_genres(tag.get_strings(key)).is_some() {
        *slot = tag.get_strings(key).map(str::to_string).collect();
    }
}

/// Values naming no artist leave the slot to a later rule.
fn fill_multi(slot: &mut Vec<String>, tag: &Tag, key: ItemKey) {
    if !slot.is_empty() {
        return;
    }
    let values: Vec<String> = tag
        .get_strings(key)
        .filter(|value| {
            !lyra_metadata::parse_artist_credits([value], None)
                .artists
                .is_empty()
        })
        .map(|s| s.to_string())
        .collect();
    if !values.is_empty() {
        *slot = values;
    }
}

/// Seeded on first boot. Must extract byte-identically to the
/// fixture round-trip test or default behaviour drifts on upgrade.
pub(crate) fn default_config() -> MetadataMappingConfig {
    MetadataMappingConfig {
        rules: vec![
            MappingRule {
                source_key: "AlbumTitle".to_string(),
                destination: FieldName::Album,
            },
            MappingRule {
                source_key: "TrackTitle".to_string(),
                destination: FieldName::Title,
            },
            MappingRule {
                source_key: "AlbumArtists".to_string(),
                destination: FieldName::AlbumArtists,
            },
            MappingRule {
                source_key: "AlbumArtist".to_string(),
                destination: FieldName::AlbumArtists,
            },
            MappingRule {
                source_key: "TrackArtists".to_string(),
                destination: FieldName::Artists,
            },
            MappingRule {
                source_key: "TrackArtist".to_string(),
                destination: FieldName::Artists,
            },
            MappingRule {
                source_key: "ReleaseDate".to_string(),
                destination: FieldName::Date,
            },
            MappingRule {
                source_key: "RecordingDate".to_string(),
                destination: FieldName::Date,
            },
            MappingRule {
                source_key: "Year".to_string(),
                destination: FieldName::Date,
            },
            MappingRule {
                source_key: "CopyrightMessage".to_string(),
                destination: FieldName::Copyright,
            },
            MappingRule {
                source_key: "Genre".to_string(),
                destination: FieldName::Genre,
            },
            MappingRule {
                source_key: "Label".to_string(),
                destination: FieldName::Label,
            },
            MappingRule {
                source_key: "CatalogNumber".to_string(),
                destination: FieldName::CatalogNumber,
            },
        ],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_key_returns_none() {
        assert!(resolve_item_key("NotARealKey").is_none());
        assert!(resolve_item_key("").is_none());
        assert!(resolve_item_key("album_title").is_none());
    }

    #[test]
    fn update_config_rejects_unknown_source_key() -> anyhow::Result<()> {
        let mut db = lyra_db::test_db::new_test_db()?;
        ensure_config(&mut db)?;
        let bogus = MetadataMappingConfig {
            rules: vec![MappingRule {
                source_key: "NotARealKey".to_string(),
                destination: FieldName::Album,
            }],
        };
        let err = update_config(&mut db, &bogus).unwrap_err();
        assert!(format!("{err}").contains("unsupported source_key"));
        Ok(())
    }

    fn genre_rules(source_keys: &[&str]) -> MetadataMappingConfig {
        MetadataMappingConfig {
            rules: source_keys
                .iter()
                .map(|source_key| MappingRule {
                    source_key: (*source_key).to_string(),
                    destination: FieldName::Genre,
                })
                .collect(),
        }
    }

    #[test]
    fn genre_mapping_keeps_every_value() {
        let mut tag = Tag::new(lofty::tag::TagType::VorbisComments);
        for value in ["J-pop", "Dance", "Rock"] {
            tag.push(lofty::tag::TagItem::new(
                ItemKey::Genre,
                lofty::tag::ItemValue::Text(value.to_string()),
            ));
        }
        let raw = apply_mapping(
            &tag,
            &FileProperties::default(),
            "test.flac",
            &default_config(),
        );
        assert_eq!(raw.genres, vec!["J-pop", "Dance", "Rock"]);
    }

    #[test]
    fn blank_genre_values_do_not_stop_a_later_rule() {
        for blank in [" ", ", 、"] {
            let mut tag = Tag::new(lofty::tag::TagType::VorbisComments);
            tag.insert_text(ItemKey::Genre, blank.to_string());
            tag.insert_text(ItemKey::Label, "Stage & Screen".to_string());
            let raw = apply_mapping(
                &tag,
                &FileProperties::default(),
                "test.flac",
                &genre_rules(&["Genre", "Label"]),
            );
            assert_eq!(raw.genres, vec!["Stage & Screen"], "blank value {blank:?}");
        }
    }

    fn sort_name(name: &str, sort_name: &str) -> SortName {
        SortName {
            name: name.to_string(),
            sort_name: sort_name.to_string(),
        }
    }

    /// A tag read from `fields` as a file of `tag_type` stores them: each
    /// Vorbis field, ID3v2 frame or MP4 atom by its own name, holding `values`.
    fn format_tag(tag_type: lofty::tag::TagType, fields: &[(&str, &[&str])]) -> Tag {
        use lofty::{
            id3::v2::{
                Frame,
                FrameId,
                Id3v2Tag,
                TextInformationFrame,
            },
            mp4::{
                Atom,
                AtomData,
                AtomIdent,
                Ilst,
            },
            ogg::tag::VorbisComments,
            tag::TagType,
        };

        match tag_type {
            TagType::VorbisComments => {
                let mut comments = VorbisComments::new();
                for &(key, values) in fields {
                    for value in values {
                        comments.push(key.to_string(), value.to_string());
                    }
                }
                comments.into()
            }
            TagType::Id3v2 => {
                let mut id3 = Id3v2Tag::new();
                for &(id, values) in fields {
                    id3.insert(Frame::Text(TextInformationFrame::new(
                        FrameId::new(id.to_string()).expect("frame id"),
                        lofty::TextEncoding::UTF8,
                        values.join("\0"),
                    )));
                }
                id3.into()
            }
            TagType::Mp4Ilst => {
                let mut ilst = Ilst::new();
                for &(fourcc, values) in fields {
                    let fourcc: [u8; 4] = fourcc
                        .chars()
                        .map(|ch| ch as u8)
                        .collect::<Vec<_>>()
                        .try_into()
                        .expect("fourcc");
                    ilst.insert(
                        Atom::from_collection(
                            AtomIdent::Fourcc(fourcc),
                            values
                                .iter()
                                .map(|value| AtomData::UTF8(value.to_string()))
                                .collect(),
                        )
                        .expect("atom"),
                    );
                }
                ilst.into()
            }
            other => unreachable!("no fields for {other:?}"),
        }
    }

    #[test]
    fn sort_tags_pair_with_the_names_they_sort_in_each_format() {
        use lofty::tag::TagType;

        let artists: &[&str] = &["鹿乃", "目黒将司"];
        let artist_sorts: &[&str] = &["シカダイ", "Meguro, Shōji"];
        /// A format's title, album, artist and album-artist keys, each followed by
        /// its sort key, and its composer and composer sort keys.
        type FormatKeys = (TagType, [&'static str; 8], Option<[&'static str; 2]>);
        // lofty knows no composer sort key in Vorbis comments.
        let formats: [FormatKeys; 3] = [
            (
                TagType::VorbisComments,
                [
                    "TITLE",
                    "TITLESORT",
                    "ALBUM",
                    "ALBUMSORT",
                    "ARTIST",
                    "ARTISTSORT",
                    "ALBUMARTIST",
                    "ALBUMARTISTSORT",
                ],
                None,
            ),
            (
                TagType::Id3v2,
                [
                    "TIT2", "TSOT", "TALB", "TSOA", "TPE1", "TSOP", "TPE2", "TSO2",
                ],
                Some(["TCOM", "TSOC"]),
            ),
            (
                TagType::Mp4Ilst,
                [
                    "\u{a9}nam",
                    "sonm",
                    "\u{a9}alb",
                    "soal",
                    "\u{a9}ART",
                    "soar",
                    "aART",
                    "soaa",
                ],
                Some(["\u{a9}wrt", "soco"]),
            ),
        ];
        for (
            tag_type,
            [
                title,
                title_sort,
                album,
                album_sort,
                artist,
                artist_sort,
                album_artist,
                album_artist_sort,
            ],
            composer_keys,
        ) in formats
        {
            let mut fields: Vec<(&str, &[&str])> = vec![
                (title, &["夜に駆ける"]),
                (title_sort, &["ヨルニカケル"]),
                (album, &["THE BOOK"]),
                (album_sort, &["BOOK, THE"]),
                (artist, artists),
                (artist_sort, artist_sorts),
                (album_artist, &["YOASOBI"]),
                (album_artist_sort, &["ＹＯＡＳＯＢＩ"]),
            ];
            let mut expected_artists = vec![
                sort_name("鹿乃", "シカダイ"),
                sort_name("目黒将司", "Meguro, Shōji"),
                sort_name("YOASOBI", "ＹＯＡＳＯＢＩ"),
            ];
            if let Some([composer, composer_sort]) = composer_keys {
                fields.push((composer, &["Ayase", "Iri"]));
                fields.push((composer_sort, &["アヤセ", "イリ"]));
                expected_artists.extend([sort_name("Ayase", "アヤセ"), sort_name("Iri", "イリ")]);
            }
            let tag = format_tag(tag_type, &fields);
            let raw = apply_mapping(&tag, &FileProperties::default(), "test", &default_config());
            assert_eq!(raw.artists, artists, "{tag_type:?}");
            assert_eq!(
                raw.sort_names.titles,
                vec![sort_name("夜に駆ける", "ヨルニカケル")],
                "{tag_type:?}"
            );
            assert_eq!(
                raw.sort_names.albums,
                vec![sort_name("THE BOOK", "BOOK, THE")],
                "{tag_type:?}"
            );
            assert_eq!(raw.sort_names.artists, expected_artists, "{tag_type:?}");
        }
    }

    #[test]
    fn multi_valued_artist_keys_come_first_and_blank_values_fall_through() {
        use lofty::tag::TagType;

        let tag = format_tag(
            TagType::VorbisComments,
            &[
                ("ALBUMARTISTS", &["A", "B"]),
                ("ALBUMARTIST", &["A & B"]),
                ("ARTISTS", &[" ", "；"]),
                ("ARTIST", &["C"]),
            ],
        );
        let raw = apply_mapping(&tag, &FileProperties::default(), "test", &default_config());
        assert_eq!(raw.album_artists, ["A", "B"]);
        assert_eq!(raw.artists, ["C"]);
    }

    #[test]
    fn split_artist_values_pair_with_their_split_sort_values() {
        let tag = format_tag(
            lofty::tag::TagType::VorbisComments,
            &[
                ("TITLE", &["Song; Other"]),
                ("TITLESORT", &["Song; Other-sort"]),
                ("ARTIST", &["nameless; とあ"]),
                ("ARTISTSORT", &["nameless; とあ-sort"]),
                ("ALBUMARTIST", &["A; B"]),
                ("ALBUMARTISTSORT", &["a"]),
            ],
        );
        let raw = apply_mapping(&tag, &FileProperties::default(), "test", &default_config());
        assert_eq!(raw.sort_names.artists, vec![sort_name("とあ", "とあ-sort")]);
        assert_eq!(
            raw.sort_names.titles,
            vec![sort_name("Song; Other", "Song; Other-sort")]
        );
        let track = lyra_metadata::process_raw_tags(vec![raw]).remove(0);
        assert_eq!(
            track.artists,
            Some(vec!["nameless".to_string(), "とあ".to_string()])
        );
        assert_eq!(track.sort_names.artist("とあ"), Some("とあ-sort"));
        assert_eq!(track.sort_names.artist("nameless"), None);
    }

    #[test]
    fn blank_scalar_values_fall_through() {
        let tag = format_tag(
            lofty::tag::TagType::VorbisComments,
            &[
                ("TITLE", &[" "]),
                ("DATE", &[" "]),
                ("ORIGINALDATE", &["2001"]),
            ],
        );
        let config = MetadataMappingConfig {
            rules: vec![
                MappingRule {
                    source_key: "TrackTitle".to_string(),
                    destination: FieldName::Title,
                },
                MappingRule {
                    source_key: "RecordingDate".to_string(),
                    destination: FieldName::Date,
                },
                MappingRule {
                    source_key: "OriginalReleaseDate".to_string(),
                    destination: FieldName::Date,
                },
            ],
        };
        let raw = apply_mapping(&tag, &FileProperties::default(), "test", &config);
        assert_eq!(raw.title, None);
        assert_eq!(raw.date.as_deref(), Some("2001"));
    }

    #[test]
    fn plural_artist_keys_pair_with_the_sort_values() {
        use lofty::tag::TagType;

        let sort_names = |fields: &[(&str, &[&str])]| {
            let tag = format_tag(TagType::VorbisComments, fields);
            apply_mapping(&tag, &FileProperties::default(), "test", &default_config()).sort_names
        };

        let plural = sort_names(&[("ARTISTS", &["A", "B"]), ("ARTISTSORT", &["a", "b"])]);
        assert_eq!(
            (plural.artist("A"), plural.artist("B")),
            (Some("a"), Some("b"))
        );

        let both = sort_names(&[
            ("ARTIST", &["A feat. B"]),
            ("ARTISTS", &["A", "B"]),
            ("ARTISTSORT", &["a feat. b"]),
            ("ALBUMARTISTS", &["C", "D"]),
            ("ALBUMARTISTSORT", &["c", "d"]),
        ]);
        assert_eq!((both.artist("A"), both.artist("B")), (Some("a"), Some("b")));
        assert_eq!((both.artist("C"), both.artist("D")), (Some("c"), Some("d")));

        let disagreeing = sort_names(&[
            ("ARTIST", &["B; A"]),
            ("ARTISTS", &["A", "B"]),
            ("ARTISTSORT", &["b; a"]),
        ]);
        assert_eq!(
            (disagreeing.artist("A"), disagreeing.artist("B")),
            (None, None)
        );
    }

    #[test]
    fn release_type_values_are_read_as_tagged() {
        let tag = format_tag(
            lofty::tag::TagType::VorbisComments,
            &[("RELEASETYPE", &["album", "compilation"])],
        );
        let raw = apply_mapping(&tag, &FileProperties::default(), "test", &default_config());
        assert_eq!(raw.release_types, ["album", "compilation"]);
    }

    #[test]
    fn a_blank_title_value_keeps_the_sort_values_unpaired() {
        let tag = format_tag(
            lofty::tag::TagType::VorbisComments,
            &[
                ("TITLE", &[" ", "Night"]),
                ("TITLESORT", &["Night reading"]),
            ],
        );
        let raw = apply_mapping(&tag, &FileProperties::default(), "test", &default_config());
        assert!(raw.sort_names.titles.is_empty());
    }

    /// Only FLAC fixtures exist, so other tag formats go unchecked here.
    #[test]
    fn apply_mapping_round_trips_flac_fixture() -> anyhow::Result<()> {
        use std::path::PathBuf;

        use lofty::{
            file::{
                AudioFile,
                TaggedFileExt,
            },
            probe::Probe,
        };

        let fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/assets/metadata/integration_track.flac");
        let tagged_file = Probe::open(&fixture)?.read()?;
        let tag = tagged_file
            .primary_tag()
            .or_else(|| tagged_file.first_tag())
            .cloned()
            .expect("fixture should have tags");

        let expected_album = tag.album().map(|s| s.to_string());
        let expected_title = tag.title().map(|s| s.to_string());
        let expected_genres: Vec<String> = tag
            .get_strings(ItemKey::Genre)
            .map(|s| s.to_string())
            .collect();
        let expected_date = [ItemKey::ReleaseDate, ItemKey::RecordingDate, ItemKey::Year]
            .into_iter()
            .find_map(|key| tag.get_string(key))
            .map(|s| s.to_string());
        let expected_copyright = tag
            .get_string(ItemKey::CopyrightMessage)
            .map(|s| s.to_string());
        let expected_album_artists: Vec<String> = tag
            .get_strings(ItemKey::AlbumArtist)
            .map(|s| s.to_string())
            .collect();
        let mut expected_artists: Vec<String> = tag
            .get_strings(ItemKey::TrackArtists)
            .map(|s| s.to_string())
            .collect();
        if expected_artists.is_empty()
            && let Some(art) = tag.artist()
        {
            expected_artists.push(art.as_ref().to_string());
        }
        let expected_disc = tag.disk();
        let expected_disc_total = tag.disk_total();
        let expected_track = tag.track();
        let expected_track_total = tag.track_total();

        let config = default_config();
        let raw = apply_mapping(
            &tag,
            tagged_file.properties(),
            &fixture.to_string_lossy(),
            &config,
        );

        assert_eq!(
            raw.album, expected_album,
            "album drifted from pre-mapping extraction"
        );
        assert_eq!(raw.title, expected_title, "title drifted");
        assert_eq!(raw.genres, expected_genres, "genres drifted");
        assert_eq!(raw.date, expected_date, "date drifted");
        assert_eq!(raw.copyright, expected_copyright, "copyright drifted");
        assert_eq!(
            raw.album_artists, expected_album_artists,
            "album_artists drifted"
        );
        assert_eq!(raw.artists, expected_artists, "artists drifted");
        assert_eq!(raw.disc, expected_disc);
        assert_eq!(raw.disc_total, expected_disc_total);
        assert_eq!(raw.track, expected_track);
        assert_eq!(raw.track_total, expected_track_total);
        assert_eq!(missing_title(raw.title.as_deref()), None);
        assert!(missing_required_tags(&raw).is_empty());
        Ok(())
    }

    #[test]
    fn default_config_rules_all_resolve() {
        let cfg = default_config();
        for rule in &cfg.rules {
            assert!(
                resolve_item_key(&rule.source_key).is_some(),
                "default rule source '{}' failed to resolve",
                rule.source_key,
            );
        }
    }

    #[test]
    fn source_key_names_are_unique() {
        let mut names: Vec<&str> = SOURCE_KEYS.iter().map(|&(name, _)| name).collect();
        names.sort_unstable();
        names.dedup();
        assert_eq!(
            names.len(),
            SOURCE_KEYS.len(),
            "SOURCE_KEYS contains duplicates"
        );
    }
}
