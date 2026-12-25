// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

pub(crate) mod changes;
pub(crate) mod cleanup;
mod cue;
pub(crate) mod editing;
pub(crate) mod folding;
mod format;
pub(crate) mod id_links;
pub(crate) mod ingestion;
pub(crate) mod layers;
pub(crate) mod lyrics;
pub(crate) mod mapping;
pub(crate) mod mapping_admin;
pub(crate) mod merge_journal;
pub(crate) mod merging;
mod model;
pub(crate) mod remap;

use std::collections::{
    HashMap,
    HashSet,
    VecDeque,
};
use std::sync::Arc;

use crate::services::libraries::MediaRoots;
use agdb::DbId;
use anyhow::{
    Context,
    anyhow,
};
use lofty::{
    aac::AacFile,
    ape::ApeFile,
    config::ParseOptions,
    file::{
        AudioFile,
        FileType,
        TaggedFile,
        TaggedFileExt,
    },
    flac::FlacFile,
    id3::v2::{
        Frame,
        Id3v2Tag,
        SyncTextContentType,
        SynchronizedTextFrame,
        TimestampFormat,
    },
    iff::{
        aiff::AiffFile,
        wav::WavFile,
    },
    mp4::Mp4File,
    mpeg::MpegFile,
    musepack::MpcFile,
    ogg::{
        OggFlacFile,
        OpusFile,
        VorbisFile,
        tag::VorbisComments,
    },
    probe::Probe,
    properties::FileProperties,
    tag::{
        ItemKey,
        Tag,
        TagType,
    },
};
use lyra_metadata::normalize_unicode_nfc;
use lyrics::local::{
    EmbeddedLyrics,
    LyricsTag,
    TagContent,
};

use cue::{
    AudioStates,
    Claims,
    SheetRead,
    build_audio_lookup,
    build_embedded_source_key,
    has_album,
    merge_embedded_into_cue_metadata,
    parse_cue_metadata_for_entry,
};
pub(crate) use cue::{
    Components,
    sort_track_metadata,
};
use lyra_db::Entry;
use lyra_db::metadata::mapping_config::MetadataMappingConfig;
use lyra_db::track_sources::SourceFormat;
pub(crate) use model::TrackMetadata;

const SOURCE_KIND_EMBEDDED_TAGS: &str = "embedded_tags";

pub(crate) fn classify_entry_file_kind(entry: &Entry) -> Option<String> {
    if entry.kind != lyra_db::entries::EntryKind::File {
        return None;
    }

    entry
        .file_kind
        .clone()
        .or_else(|| lyra_db::entries::classify_file_kind(&entry.full_path).map(str::to_string))
}

/// An audio file that reads as audio but carries no tags.
#[derive(Debug, thiserror::Error)]
#[error("no tags found in {0}")]
pub(crate) struct NoTags(String);

/// The tags of an audio file, with the lyrics among them, its properties and its format.
pub(crate) fn read_audio_tags(
    path: std::path::PathBuf,
) -> anyhow::Result<(Tag, FileProperties, SourceFormat, EmbeddedLyrics)> {
    let ReadFile {
        file: mut tagged_file,
        fallbacks,
        format,
        id3v2_lyrics,
    } = read_tagged_file(&path, true)
        .with_context(|| format!("failed to read file: {}", path.display()))?;

    let tag_type = tagged_file
        .primary_tag()
        .or_else(|| tagged_file.first_tag())
        .map(Tag::tag_type);
    let mut tag = tag_type
        .and_then(|tag_type| tagged_file.remove(tag_type))
        .ok_or_else(|| NoTags(path.display().to_string()))?;
    let lyrics = match id3v2_lyrics {
        Some((tags, failed)) if tag.tag_type() == TagType::Id3v2 => {
            EmbeddedLyrics::Read { tags, failed }
        }
        _ => EmbeddedLyrics::Read {
            tags: tag_lyrics(&tag),
            failed: false,
        },
    };

    for (key, value) in [
        (ItemKey::Barcode, fallbacks.barcode),
        (ItemKey::OriginalMediaType, fallbacks.media),
    ] {
        if let Some(value) = value
            && tag.get_string(key).is_none()
        {
            tag.insert_text(key, value);
        }
    }

    Ok((tag, tagged_file.properties().clone(), format, lyrics))
}

/// The lyrics of a tag lofty maps to its generic keys: `LYRICS` before `UNSYNCEDLYRICS`, as only
/// the first may be LRC.
fn tag_lyrics(tag: &Tag) -> Vec<LyricsTag> {
    [ItemKey::Lyrics, ItemKey::UnsyncLyrics]
        .into_iter()
        .flat_map(|key| tag.get_items(key))
        .filter_map(|item| {
            Some(LyricsTag {
                language: std::str::from_utf8(item.lang()).ok().map(str::to_string),
                content: TagContent::Text(item.value().text()?.to_string()),
            })
        })
        .collect()
}

/// The lyrics frames of an ID3v2 tag: each `USLT`, and each `SYLT` of lyrics timed in
/// milliseconds. `true` with them when a `SYLT` couldn't be read.
fn id3v2_lyrics(tag: &Id3v2Tag) -> (Vec<LyricsTag>, bool) {
    let language = |lang: &[u8; 3]| std::str::from_utf8(lang).ok().map(str::to_string);
    let mut tags = Vec::new();
    let mut failed = false;
    for frame in tag {
        match frame {
            Frame::UnsynchronizedText(text) => tags.push(LyricsTag {
                language: language(&text.language),
                content: TagContent::Text(text.content.to_string()),
            }),
            Frame::Binary(binary) if frame.id_str() == "SYLT" => {
                match SynchronizedTextFrame::parse(
                    &binary.data,
                    ParseOptions::DEFAULT_PARSING_MODE,
                    frame.flags(),
                ) {
                    Ok(timed)
                        if timed.content_type == SyncTextContentType::Lyrics
                            && timed.timestamp_format == TimestampFormat::MS =>
                    {
                        tags.push(LyricsTag {
                            language: language(&timed.language),
                            content: TagContent::Timed(
                                timed
                                    .content
                                    .into_iter()
                                    .map(|(ts_ms, text)| (u64::from(ts_ms), text))
                                    .collect(),
                            ),
                        });
                    }
                    Ok(_) => {}
                    Err(_) => failed = true,
                }
            }
            _ => {}
        }
    }
    (tags, failed)
}

/// A file's container, codec and audio properties, read the way a scan reads them.
#[cfg(any(test, feature = "testing"))]
pub(crate) fn read_source_format(path: &std::path::Path) -> anyhow::Result<SourceFormat> {
    let read = read_tagged_file(path, false)
        .with_context(|| format!("failed to read file: {}", path.display()))?;
    Ok(read.format)
}

/// A file as [`read_tagged_file`] reads it, with the lyrics of its ID3v2 tag, if it has one,
/// read before the tag becomes a generic one, which keeps a single `USLT` and no `SYLT`.
struct ReadFile {
    file: TaggedFile,
    fallbacks: VorbisFallbacks,
    format: SourceFormat,
    id3v2_lyrics: Option<(Vec<LyricsTag>, bool)>,
}

/// Vorbis comments lofty has no `ItemKey` for, so its generic `Tag` discards them.
#[derive(Default)]
struct VorbisFallbacks {
    /// `UPC`, where lofty only maps `BARCODE`.
    barcode: Option<String>,
    /// `MEDIATYPE` (Mp3tag, One Tagger) or `SOURCEMEDIA`, where lofty only maps `MEDIA`.
    media: Option<String>,
}

impl VorbisFallbacks {
    fn read(comments: Option<&VorbisComments>) -> Self {
        let Some(comments) = comments else {
            return Self::default();
        };
        let first = |keys: &[&str]| {
            keys.iter()
                .filter_map(|key| comments.get(key))
                .map(str::trim)
                .find(|value| !value.is_empty())
                .map(str::to_string)
        };
        Self {
            barcode: first(&["UPC"]),
            media: first(&["MEDIATYPE", "SOURCEMEDIA"]),
        }
    }
}

/// Reads Vorbis comment files through their concrete types to keep [`VorbisFallbacks`], files
/// whose type holds several codecs through theirs to learn the codec, and files with ID3v2 tags
/// through theirs to keep every lyrics frame. Without `read_tags`, malformed tags can't fail the
/// read.
fn read_tagged_file(path: &std::path::Path, read_tags: bool) -> anyhow::Result<ReadFile> {
    // The contents decide the type; the extension counts only when they don't.
    let probe = Probe::open(path)
        .with_context(|| format!("bad path: {}", path.display()))?
        .guess_file_type()?;

    let options = ParseOptions::new()
        .read_tags(read_tags)
        .read_cover_art(false);
    let Some(file_type) = probe.file_type() else {
        let file = probe.options(options).read()?;
        let format = format::with_properties(SourceFormat::default(), file.properties());
        return Ok(ReadFile {
            file,
            fallbacks: VorbisFallbacks::default(),
            format,
            id3v2_lyrics: None,
        });
    };
    let by_type = format::of_file_type(file_type);
    let mut id3v2 = None;
    let (file, fallbacks, format): (TaggedFile, _, _) = match file_type {
        FileType::Flac => {
            let file = FlacFile::read_from(&mut probe.into_inner(), options)?;
            let fallbacks = VorbisFallbacks::read(file.vorbis_comments());
            (file.into(), fallbacks, by_type)
        }
        FileType::OggFlac => {
            let file = OggFlacFile::read_from(&mut probe.into_inner(), options)?;
            let fallbacks = VorbisFallbacks::read(Some(file.vorbis_comments()));
            (file.into(), fallbacks, by_type)
        }
        FileType::Opus => {
            let file = OpusFile::read_from(&mut probe.into_inner(), options)?;
            let fallbacks = VorbisFallbacks::read(Some(file.vorbis_comments()));
            (file.into(), fallbacks, by_type)
        }
        FileType::Vorbis => {
            let file = VorbisFile::read_from(&mut probe.into_inner(), options)?;
            let fallbacks = VorbisFallbacks::read(Some(file.vorbis_comments()));
            (file.into(), fallbacks, by_type)
        }
        FileType::Mp4 => {
            let file = Mp4File::read_from(&mut probe.into_inner(), options)?;
            let format = format::of_mp4(file.properties());
            (file.into(), VorbisFallbacks::default(), format)
        }
        FileType::Mpeg => {
            let file = MpegFile::read_from(&mut probe.into_inner(), options)?;
            id3v2 = file.id3v2().map(id3v2_lyrics);
            let format = format::of_mpeg(file.properties());
            (file.into(), VorbisFallbacks::default(), format)
        }
        FileType::Ape => {
            let file = ApeFile::read_from(&mut probe.into_inner(), options)?;
            id3v2 = file.id3v2().map(id3v2_lyrics);
            let format = format::of_ape(file.properties());
            (file.into(), VorbisFallbacks::default(), format)
        }
        FileType::Mpc => {
            let file = MpcFile::read_from(&mut probe.into_inner(), options)?;
            let format = format::of_mpc(file.properties());
            (file.into(), VorbisFallbacks::default(), format)
        }
        FileType::Wav => {
            let file = WavFile::read_from(&mut probe.into_inner(), options)?;
            id3v2 = file.id3v2().map(id3v2_lyrics);
            let format = format::of_wav(file.properties());
            (file.into(), VorbisFallbacks::default(), format)
        }
        FileType::Aiff => {
            let file = AiffFile::read_from(&mut probe.into_inner(), options)?;
            id3v2 = file.id3v2().map(id3v2_lyrics);
            let format = format::of_aiff(file.properties());
            (file.into(), VorbisFallbacks::default(), format)
        }
        FileType::Aac => {
            let file = AacFile::read_from(&mut probe.into_inner(), options)?;
            id3v2 = file.id3v2().map(id3v2_lyrics);
            (file.into(), VorbisFallbacks::default(), by_type)
        }
        _ => (
            probe.options(options).read()?,
            VorbisFallbacks::default(),
            by_type,
        ),
    };
    let format =
        format::with_decoded_codec(format::with_properties(format, file.properties()), path)?;
    Ok(ReadFile {
        file,
        fallbacks,
        format,
        id3v2_lyrics: id3v2,
    })
}

#[derive(Debug, Clone)]
pub(crate) enum SkipReason {
    ReadFailed(ReadError),
    TaskFailed(String),
    /// Prevents silent coalesce corruption downstream.
    RequiredFieldEmpty(Vec<mapping::MissingRequiredField>),
    /// Audio entries were claimed by an earlier cue in the batch.
    CueAlreadyClaimed,
    CueParseFailed(ReadError),
    /// The audio's cue sheet couldn't be read or parsed, so its segments can't be told apart from
    /// it.
    CueUnreadable,
}

impl SkipReason {
    /// Whether reading the file again, unchanged, may succeed.
    pub(crate) fn is_transient(&self) -> bool {
        match self {
            Self::ReadFailed(error) | Self::CueParseFailed(error) => error.transient,
            Self::TaskFailed(_) => true,
            Self::RequiredFieldEmpty(_) | Self::CueAlreadyClaimed | Self::CueUnreadable => false,
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ReadError {
    pub(crate) message: String,
    /// The file couldn't be read at all, rather than holding contents that can't be parsed.
    pub(crate) transient: bool,
}

impl From<&anyhow::Error> for ReadError {
    fn from(err: &anyhow::Error) -> Self {
        let transient = err
            .chain()
            .find_map(|cause| cause.downcast_ref::<std::io::Error>())
            .is_some_and(transient);
        Self {
            message: format!("{err:#}"),
            transient,
        }
    }
}

/// Whether the failure to read a file passes, rather than telling of its contents.
pub(super) fn transient(error: &std::io::Error) -> bool {
    !matches!(
        error.kind(),
        std::io::ErrorKind::InvalidData | std::io::ErrorKind::UnexpectedEof
    )
}

impl std::fmt::Display for ReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

#[derive(Debug, Clone)]
pub(crate) struct SkipRecord {
    pub(crate) path: std::path::PathBuf,
    pub(crate) reason: SkipReason,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct ParseMetadataOutput {
    pub(crate) metadata: Vec<TrackMetadata>,
    pub(crate) skipped: Vec<SkipRecord>,
    /// The audio files that read as no audio at all, whose cue segments the read withholds.
    pub(crate) unplayable: HashSet<DbId>,
    /// The cue sheets another one outbid for their audio, with the segments each names, as
    /// `(audio, source key)`.
    pub(crate) outbid: HashMap<DbId, Vec<(DbId, String)>>,
    /// The cue sheets that claimed their audio, with the segments each names, as
    /// `(audio, source key)`, whether or not they yield.
    pub(crate) references: HashMap<DbId, Vec<(DbId, String)>>,
    /// The cue sheets and audio whose claims wait on a full read, as something linked to them
    /// couldn't be read for now, and the audio without an album whose folder's name waits on one:
    /// the read yields nothing of them.
    pub(crate) deferred: HashSet<DbId>,
}

pub(crate) fn log_skip_summary(skipped: &[SkipRecord]) {
    if skipped.is_empty() {
        return;
    }
    let total = skipped.len();
    let sample: Vec<String> = skipped
        .iter()
        .take(10)
        .map(|record| {
            format!(
                "{} ({})",
                record.path.display(),
                skip_reason_summary(&record.reason),
            )
        })
        .collect();
    tracing::warn!(
        skipped_total = total,
        sample = ?sample,
        "parse_metadata skipped files",
    );
}

pub(crate) fn skip_reason_summary(reason: &SkipReason) -> String {
    match reason {
        SkipReason::ReadFailed(error) => format!("read_failed: {error}"),
        SkipReason::TaskFailed(error) => format!("task_failed: {error}"),
        SkipReason::RequiredFieldEmpty(missing) => {
            format!("required_field_empty: {} missing fields", missing.len())
        }
        SkipReason::CueAlreadyClaimed => "cue_already_claimed".to_string(),
        SkipReason::CueParseFailed(error) => format!("cue_parse_failed: {error}"),
        SkipReason::CueUnreadable => "cue_unreadable".to_string(),
    }
}

pub(crate) async fn load_mapping_config(
    db: &lyra_db::DbAsync,
) -> anyhow::Result<MetadataMappingConfig> {
    if let Some(cfg) = db.read(|db| lyra_db::metadata::mapping_config::get(db))? {
        return Ok(cfg);
    }
    db.write(|db| mapping::ensure_config(db)).await
}

/// The audio entry each stored cue track plays, by cue entry and track number, as
/// `lyra_db::cue::audio_links` reads them.
pub(crate) type CueLinks = HashMap<DbId, HashMap<u32, DbId>>;

/// Reads the metadata of `entries`. An audio file whose cue sheet, as `cue_links` remembers it,
/// fails to read or parse, or yields nothing, is skipped as unreadable too, unless another sheet
/// takes it, so its segments aren't replaced by the whole file. The sheets in `unread_sheets`,
/// which the grouping couldn't read for now and grouped without the audio they name, read as
/// sheets that can't be read for now. Albums are named by album folder under `library_root` as
/// [`mapping::process_tags`] names them, except in folders holding a cue sheet, audio a sheet
/// plays or audio without tags; in a folder with a file the read missed for now, the files
/// without an album wait for a full read.
pub(crate) async fn parse_metadata(
    mapping_config: &MetadataMappingConfig,
    library_root: &std::path::Path,
    entries: Vec<Entry>,
    cue_links: &CueLinks,
    unread_sheets: &HashSet<DbId>,
    roots: &Arc<MediaRoots>,
) -> anyhow::Result<ParseMetadataOutput> {
    let mut audio_entries = Vec::new();
    let mut cue_entries = Vec::new();

    for entry in entries {
        if entry.kind != lyra_db::entries::EntryKind::File {
            continue;
        }

        match classify_entry_file_kind(&entry).as_deref() {
            Some("audio") => audio_entries.push(entry),
            Some("cue") => cue_entries.push(entry),
            _ => {}
        }
    }

    // Sheets naming the same audio compete in the byte order of their paths.
    cue_entries.sort_by(|a, b| {
        a.full_path
            .as_os_str()
            .as_encoded_bytes()
            .cmp(b.full_path.as_os_str().as_encoded_bytes())
    });

    let audio_lookup = build_audio_lookup(&audio_entries);
    // The album folder of each audio file outside the library root.
    let album_folder = |path: &std::path::Path| {
        Some(ingestion::source_dir_of(library_root, path)).filter(|folder| folder != library_root)
    };
    let audio_folders = audio_entries
        .iter()
        .filter_map(|entry| Some((entry.db_id?, album_folder(&entry.full_path)?)))
        .collect::<HashMap<_, _>>();

    let mut skipped: Vec<SkipRecord> = Vec::new();
    let mut sheets = Vec::new();
    for cue_entry in &cue_entries {
        if cue_entry
            .db_id
            .is_some_and(|id| unread_sheets.contains(&id))
        {
            skipped.push(SkipRecord {
                path: cue_entry.full_path.clone(),
                reason: SkipReason::CueParseFailed(ReadError {
                    message: "unreadable when grouped".to_string(),
                    transient: true,
                }),
            });
            sheets.push((cue_entry, SheetRead::Failed { transient: true }));
            continue;
        }
        let links = cue_entry.db_id.and_then(|id| cue_links.get(&id));
        let read = match parse_cue_metadata_for_entry(cue_entry, &audio_lookup, links, roots).await
        {
            Ok(sheet) => SheetRead::Parsed(sheet),
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    path = %cue_entry.full_path.display(),
                    "skipping cue metadata for file"
                );
                let reason = ReadError::from(&err);
                let read = SheetRead::Failed {
                    transient: reason.transient,
                };
                skipped.push(SkipRecord {
                    path: cue_entry.full_path.clone(),
                    reason: SkipReason::CueParseFailed(reason),
                });
                read
            }
        };
        sheets.push((cue_entry, read));
    }

    let mut reads = Vec::new();
    let mut failed = Vec::new();
    let mut unplayable = HashSet::new();
    let mut unread = HashSet::new();
    let mut tagless = HashSet::new();

    for entry in audio_entries {
        let Some(entry_db_id) = entry.db_id else {
            continue;
        };
        let path = entry.full_path.clone();
        let (path_for_task, roots) = (path.clone(), Arc::clone(roots));
        let task_result =
            tokio::task::spawn_blocking(move || read_audio_tags(roots.resolve(&path_for_task)?))
                .await;
        let (tag, properties, format, lyrics) = match task_result {
            Ok(Ok(result)) => result,
            Ok(Err(err)) => {
                tracing::warn!(
                    error = %err,
                    path = %path.display(),
                    "skipping metadata for file"
                );
                let error = ReadError::from(&err);
                if error.transient {
                    unread.insert(entry_db_id);
                } else if err.downcast_ref::<NoTags>().is_none() {
                    unplayable.insert(entry_db_id);
                } else {
                    tagless.insert(entry_db_id);
                }
                failed.push((entry_db_id, path, SkipReason::ReadFailed(error)));
                continue;
            }
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    path = %path.display(),
                    "metadata task failed"
                );
                unread.insert(entry_db_id);
                failed.push((entry_db_id, path, SkipReason::TaskFailed(err.to_string())));
                continue;
            }
        };
        let file_path = path.to_string_lossy().to_string();
        let raw = mapping::apply_mapping(&tag, &properties, &file_path, mapping_config);
        reads.push((entry_db_id, path, entry.id, format, lyrics, raw));
    }

    // A claimed file's tags, once accepted, give its cue tracks their album.
    let tagged = reads
        .iter()
        .filter(|(.., raw)| mapping::missing_required_tags(raw).is_empty())
        .map(|(entry_db_id, ..)| *entry_db_id)
        .collect::<HashSet<_>>();
    let states = AudioStates {
        tagged: &tagged,
        unplayable: &unplayable,
    };
    let mut deferred = cue::deferred(&sheets, cue_links, &audio_lookup, &unread);
    let claims = Claims::settle(
        sheets
            .into_iter()
            .filter(|(cue_entry, _)| !cue_entry.db_id.is_some_and(|id| deferred.contains(&id))),
        cue_links,
        &states,
        &mut skipped,
    );
    // A claimed file is read for its sheet, whatever its own tags lack.
    for (entry_db_id, path, reason) in failed {
        if claims.claimed.contains(&entry_db_id) {
            continue;
        }
        let reason = if claims.unreadable.contains(&entry_db_id) {
            SkipReason::CueUnreadable
        } else {
            reason
        };
        skipped.push(SkipRecord { path, reason });
    }

    let folders_of = |entries: &mut dyn Iterator<Item = &DbId>| {
        entries
            .filter_map(|entry_db_id| audio_folders.get(entry_db_id).cloned())
            .collect::<HashSet<_>>()
    };
    let mut kept_folders = folders_of(
        &mut claims
            .claimed
            .iter()
            .chain(&claims.unreadable)
            .chain(&tagless),
    );
    kept_folders.extend(
        cue_entries
            .iter()
            .filter_map(|cue_entry| album_folder(&cue_entry.full_path)),
    );
    let mut undecided_folders = folders_of(&mut unread.iter().chain(&deferred));
    undecided_folders.retain(|folder| !kept_folders.contains(folder));

    let mut entry_ids_by_path: HashMap<
        String,
        VecDeque<(DbId, String, SourceFormat, EmbeddedLyrics)>,
    > = HashMap::new();
    let mut raw_tags = Vec::with_capacity(reads.len());
    for (entry_db_id, path, entry_public_id, format, lyrics, mut raw) in reads {
        let undecided = raw
            .album
            .as_deref()
            .is_none_or(|album| album.trim().is_empty())
            && audio_folders
                .get(&entry_db_id)
                .is_some_and(|folder| undecided_folders.contains(folder));
        if undecided {
            deferred.insert(entry_db_id);
        }
        if deferred.contains(&entry_db_id) {
            continue;
        }
        if claims.unreadable.contains(&entry_db_id) {
            skipped.push(SkipRecord {
                path,
                reason: SkipReason::CueUnreadable,
            });
            continue;
        }
        // Embedded tags override a cue's own, so an untitled cue-backed file's
        // name must not supply the title or the artists derived from it, nor
        // its path a year over the cue's.
        let cue_claimed = claims.claimed.contains(&entry_db_id);
        raw.title_from_tags_only =
            cue_claimed && mapping::missing_title(raw.title.as_deref()).is_some();
        raw.year_from_tags_only = cue_claimed;
        entry_ids_by_path
            .entry(raw.file_path.clone())
            .or_default()
            .push_back((entry_db_id, entry_public_id, format, lyrics));
        let folder = audio_folders
            .get(&entry_db_id)
            .filter(|folder| !kept_folders.contains(*folder))
            .cloned();
        raw_tags.push((raw, folder));
    }

    let processed = mapping::process_tags(raw_tags);
    for rejected in processed.rejected {
        let claimed = entry_ids_by_path
            .get(&rejected.file_path)
            .is_some_and(|ids| ids.iter().any(|(id, ..)| claims.claimed.contains(id)));
        if claimed {
            continue;
        }
        skip_required_field_empty(
            &mut skipped,
            std::path::Path::new(&rejected.file_path),
            rejected.missing,
        );
    }
    let mut metadata = Vec::with_capacity(processed.tracks.len() + claims.tracks.len());
    let mut embedded_by_entry_id: HashMap<DbId, TrackMetadata> = HashMap::new();

    for track in processed.tracks {
        let path = track
            .file_path
            .clone()
            .ok_or_else(|| anyhow!("processed metadata missing file_path"))?;
        let (entry_db_id, entry_public_id, format, lyrics) = entry_ids_by_path
            .get_mut(&path)
            .and_then(|ids| ids.pop_front())
            .ok_or_else(|| anyhow!("missing entry id mapping for processed track: {path}"))?;

        let mut embedded = embedded_track_metadata(entry_db_id, &entry_public_id, format, track);
        embedded.embedded_lyrics = lyrics;

        if claims.claimed.contains(&entry_db_id) {
            embedded_by_entry_id.entry(entry_db_id).or_insert(embedded);
        } else {
            metadata.push(embedded);
        }
    }

    // A file that reads as no audio at all, while it stays so, plays no segment of its sheet.
    let Claims {
        tracks: mut cue_metadata,
        outbid,
        references,
        mut untitled,
        ..
    } = claims;
    cue_metadata.retain(|track| !unplayable.contains(&track.entry_db_id));

    // A single embedded tag set on one audio container should not replace
    // per-track cue titles/artists when that container is split into many tracks.
    let mut cue_tracks_per_entry: HashMap<DbId, usize> = HashMap::new();
    for cue_track in &cue_metadata {
        *cue_tracks_per_entry
            .entry(cue_track.entry_db_id)
            .or_default() += 1;
    }

    for cue_track in &mut cue_metadata {
        let preserve_cue_track_identity = cue_tracks_per_entry
            .get(&cue_track.entry_db_id)
            .copied()
            .unwrap_or_default()
            > 1;
        // Lyrics tagged in audio holding several cue tracks belong to none of them.
        if preserve_cue_track_identity {
            cue_track.embedded_lyrics = EmbeddedLyrics::Skipped;
        }
        if let Some(embedded) = embedded_by_entry_id.get(&cue_track.entry_db_id) {
            merge_embedded_into_cue_metadata(cue_track, embedded, preserve_cue_track_identity);
            if !preserve_cue_track_identity {
                cue_track.embedded_lyrics = embedded.embedded_lyrics.clone();
            }
        } else if !preserve_cue_track_identity && tagless.contains(&cue_track.entry_db_id) {
            cue_track.embedded_lyrics = EmbeddedLyrics::Read {
                tags: Vec::new(),
                failed: false,
            };
        }
    }

    let (cue_metadata, untitled_tracks): (Vec<_>, Vec<_>) =
        cue_metadata.into_iter().partition(has_album);
    untitled.extend(
        untitled_tracks
            .iter()
            .filter_map(|track| track.cue_sheet_entry_id),
    );
    for cue_entry in &cue_entries {
        if cue_entry
            .db_id
            .is_some_and(|entry_id| untitled.contains(&entry_id))
        {
            skip_required_field_empty(
                &mut skipped,
                &cue_entry.full_path,
                vec![mapping::MissingRequiredField::Album],
            );
        }
    }

    metadata.extend(cue_metadata);
    sort_track_metadata(&mut metadata);
    Ok(ParseMetadataOutput {
        metadata,
        skipped,
        unplayable,
        outbid,
        references,
        deferred,
    })
}

fn skip_required_field_empty(
    skipped: &mut Vec<SkipRecord>,
    path: &std::path::Path,
    missing: Vec<mapping::MissingRequiredField>,
) {
    tracing::warn!(
        path = %path.display(),
        missing = ?missing,
        "skipping track: required fields empty"
    );
    skipped.push(SkipRecord {
        path: path.to_path_buf(),
        reason: SkipReason::RequiredFieldEmpty(missing),
    });
}

/// A track's embedded tags as the scanner ingests them, its text NFC-normalized.
pub(crate) fn embedded_track_metadata(
    entry_db_id: DbId,
    entry_public_id: &str,
    format: SourceFormat,
    track: lyra_metadata::TrackMetadata,
) -> TrackMetadata {
    TrackMetadata {
        entry_db_id,
        format,
        album: track.album.map(|value| normalize_unicode_nfc(&value)),
        album_artists: track.album_artists.map(|artists| {
            artists
                .into_iter()
                .map(|value| normalize_unicode_nfc(&value))
                .collect()
        }),
        date: track.date,
        year: track.year,
        title: track.title.map(|value| normalize_unicode_nfc(&value)),
        artists: track.artists.map(|artists| {
            artists
                .into_iter()
                .map(|value| normalize_unicode_nfc(&value))
                .collect()
        }),
        artist_relations: track
            .artist_relations
            .into_iter()
            .map(|relation| lyra_metadata::ArtistRelationMetadata {
                source_artist: normalize_unicode_nfc(&relation.source_artist),
                target_artist: normalize_unicode_nfc(&relation.target_artist),
                relation_type: relation.relation_type,
                source_artist_type: relation.source_artist_type,
                target_artist_type: relation.target_artist_type,
            })
            .collect(),
        disc: track.disc,
        disc_total: track.disc_total,
        track: track.track,
        track_total: track.track_total,
        duration_ms: track.duration_ms,
        genres: track.genres.map(|genres| {
            genres
                .into_iter()
                .map(|value| normalize_unicode_nfc(&value))
                .collect()
        }),
        label: track.label.map(|value| normalize_unicode_nfc(&value)),
        catalog_number: track
            .catalog_number
            .map(|value| normalize_unicode_nfc(&value)),
        sort_names: track.sort_names.map(normalize_unicode_nfc),
        media_formats: track.media_formats,
        barcode: track.barcode,
        release_types: track.release_types,
        source_kind: Some(SOURCE_KIND_EMBEDDED_TAGS.to_string()),
        source_key: build_embedded_source_key(entry_public_id),
        segment_start_ms: None,
        segment_end_ms: None,
        cue_sheet_entry_id: None,
        cue_sheet_hash: None,
        cue_track_no: None,
        cue_audio_entry_id: None,
        cue_index00_frames: None,
        cue_index01_frames: None,
        track_gain_db: track.track_gain_db,
        album_gain_db: track.album_gain_db,
        embedded_lyrics: Default::default(),
    }
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        path::PathBuf,
    };

    use lofty::{
        config::WriteOptions,
        tag::{
            Accessor,
            TagExt,
        },
    };
    use lyra_db::track_sources::{
        SourceCodec,
        SourceContainer,
    };

    use super::*;

    /// [`parse_metadata`] with a library at each file's folder.
    async fn parse_beside(
        mapping_config: &MetadataMappingConfig,
        entries: Vec<Entry>,
        cue_links: &CueLinks,
    ) -> anyhow::Result<ParseMetadataOutput> {
        let roots = Arc::new(MediaRoots::around(entries.iter().filter_map(|entry| {
            entry.full_path.parent().map(std::path::Path::to_path_buf)
        })));
        let library_root = entries
            .first()
            .and_then(|entry| entry.full_path.parent())
            .map(std::path::Path::to_path_buf)
            .unwrap_or_default();
        parse_metadata(
            mapping_config,
            &library_root,
            entries,
            cue_links,
            &HashSet::new(),
            &roots,
        )
        .await
    }

    /// Copies `fixture` to `path`, dropping the vorbis comments in `removed` and adding `added`.
    pub(super) fn fixture_with_comments(
        path: &std::path::Path,
        fixture: &str,
        removed: &[&str],
        added: &[(&str, &str)],
    ) -> anyhow::Result<()> {
        let source = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/assets/metadata")
            .join(fixture);
        std::fs::create_dir_all(path.parent().expect("fixture parent"))?;
        std::fs::copy(&source, path)?;
        let mut file = std::fs::File::open(path)?;
        let mut vorbis = if fixture.ends_with(".opus") {
            OpusFile::read_from(&mut file, ParseOptions::new())?
                .vorbis_comments()
                .clone()
        } else {
            FlacFile::read_from(&mut file, ParseOptions::new())?
                .vorbis_comments()
                .cloned()
                .unwrap_or_default()
        };
        for key in removed {
            vorbis.remove(key).for_each(drop);
        }
        for (key, value) in added {
            vorbis.push((*key).to_string(), (*value).to_string());
        }
        vorbis.save_to_path(path, WriteOptions::default())?;
        Ok(())
    }

    pub(super) fn file_entry(db_id: i64, path: &std::path::Path) -> Entry {
        Entry {
            db_id: Some(DbId(db_id)),
            id: format!("entry-{db_id}"),
            full_path: path.to_path_buf(),
            kind: lyra_db::entries::EntryKind::File,
            file_kind: None,
            name: path
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_default(),
            hash: None,
            size: 0,
            file_modified_at_ms: 0,
            file_created_at_ms: 0,
            synced_at_ms: None,
            missing_at_ms: None,
            rejected_at_ms: None,
            lrc_size: None,
            lrc_modified_at_ms: None,
        }
    }

    fn skipped_for(
        output: &ParseMetadataOutput,
    ) -> Vec<(PathBuf, Vec<mapping::MissingRequiredField>)> {
        output
            .skipped
            .iter()
            .map(|record| match &record.reason {
                SkipReason::RequiredFieldEmpty(missing) => (record.path.clone(), missing.clone()),
                reason => panic!("unexpected skip: {reason:?}"),
            })
            .collect()
    }

    #[tokio::test]
    async fn parse_metadata_infers_a_title_missing_from_tags() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("Folder Album/01 - Path Title.flac");
        fixture_with_comments(&path, "integration_track.flac", &["TITLE"], &[])?;

        let output = parse_beside(
            &mapping::default_config(),
            vec![file_entry(1, &path)],
            &CueLinks::default(),
        )
        .await?;

        assert!(output.skipped.is_empty());
        assert_eq!(output.metadata.len(), 1);
        let track = &output.metadata[0];
        assert_eq!(track.title.as_deref(), Some("Path Title"));
        assert_eq!(track.album.as_deref(), Some("Integration Album"));
        assert_eq!(track.track, Some(1));
        Ok(())
    }

    /// [`parse_metadata`] of `files`, numbered from 1, in a library at `root`.
    async fn parse_in(
        root: &std::path::Path,
        files: &[&std::path::Path],
    ) -> anyhow::Result<ParseMetadataOutput> {
        let roots = Arc::new(MediaRoots::around([root.to_path_buf()]));
        let entries = files
            .iter()
            .enumerate()
            .map(|(index, path)| file_entry(index as i64 + 1, path))
            .collect();
        parse_metadata(
            &mapping::default_config(),
            root,
            entries,
            &CueLinks::default(),
            &HashSet::new(),
            &roots,
        )
        .await
    }

    /// Copies the fixture to `path` without an album, credited to `artist`.
    fn albumless(path: &std::path::Path, artist: &str) -> anyhow::Result<()> {
        fixture_with_comments(
            path,
            "integration_track.flac",
            &["ALBUM", "ARTIST"],
            &[("ARTIST", artist)],
        )
    }

    /// Each read track's album, by the number of its file.
    fn albums_of(output: &ParseMetadataOutput) -> BTreeMap<i64, Option<String>> {
        output
            .metadata
            .iter()
            .map(|track| (track.entry_db_id.0, track.album.clone()))
            .collect()
    }

    #[tokio::test]
    async fn parse_metadata_names_an_untagged_album_after_its_folder() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let one = dir.path().join("Ado Covers/01.flac");
        let two = dir.path().join("Ado Covers/02.flac");
        albumless(&one, "Ado")?;
        albumless(&two, "Ado")?;

        let output = parse_in(dir.path(), &[&one, &two]).await?;

        assert!(output.skipped.is_empty(), "{:?}", output.skipped);
        assert_eq!(
            albums_of(&output),
            BTreeMap::from([
                (1, Some("Ado Covers".to_string())),
                (2, Some("Ado Covers".to_string())),
            ])
        );
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_names_disc_folders_after_the_folder_holding_them() -> anyhow::Result<()>
    {
        let dir = tempfile::tempdir()?;
        let one = dir.path().join("Live Set/Disc 1/01.flac");
        let two = dir.path().join("Live Set/CD2/01.flac");
        albumless(&one, "Ado")?;
        albumless(&two, "Ado")?;

        let output = parse_in(dir.path(), &[&one, &two]).await?;

        assert_eq!(
            albums_of(&output),
            BTreeMap::from([
                (1, Some("Live Set".to_string())),
                (2, Some("Live Set".to_string())),
            ])
        );
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_names_a_folder_whose_files_share_a_featured_artist()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let one = dir.path().join("Covers/01.flac");
        let two = dir.path().join("Covers/02.flac");
        let three = dir.path().join("Covers/03.flac");
        albumless(&one, "Ado")?;
        albumless(&two, "Eve feat. Ado")?;
        fixture_with_comments(
            &three,
            "integration_track.flac",
            &["ALBUM", "ARTIST"],
            &[("ARTIST", "Eve"), ("ALBUMARTIST", "ado")],
        )?;

        let output = parse_in(dir.path(), &[&one, &two, &three]).await?;

        assert!(output.skipped.is_empty(), "{:?}", output.skipped);
        assert!(
            albums_of(&output)
                .values()
                .all(|album| album.as_deref() == Some("Covers"))
        );
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_skips_untagged_files_in_the_library_root() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let paths = [
            dir.path().join("01 - One.flac"),
            dir.path().join("Disc 2/02 - Two.flac"),
        ];
        for path in &paths {
            albumless(path, "Ado")?;
        }

        let output = parse_in(dir.path(), &[&paths[0], &paths[1]]).await?;

        assert!(output.metadata.is_empty());
        assert_eq!(
            skipped_for(&output),
            paths.map(|path| (path, vec![mapping::MissingRequiredField::Album])),
        );
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_skips_an_untagged_file_beside_a_tagged_one() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let tagged = dir.path().join("Album/Disc 1/01.flac");
        let untagged = dir.path().join("Album/Disc 2/01.flac");
        fixture_with_comments(&tagged, "integration_track.flac", &[], &[])?;
        fixture_with_comments(&untagged, "integration_track.flac", &["ALBUM"], &[])?;

        let output = parse_in(dir.path(), &[&tagged, &untagged]).await?;

        assert_eq!(
            albums_of(&output),
            BTreeMap::from([(1, Some("Integration Album".to_string()))])
        );
        assert_eq!(
            skipped_for(&output),
            [(untagged, vec![mapping::MissingRequiredField::Album])],
        );
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_skips_a_folder_whose_files_share_no_artist() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let ado = dir.path().join("Singles/01.flac");
        let eve = dir.path().join("Singles/02.flac");
        let nobody = dir.path().join("Unknown/01.flac");
        let named = dir.path().join("Unknown/02.flac");
        albumless(&ado, "Ado")?;
        albumless(&eve, "Eve")?;
        fixture_with_comments(&nobody, "integration_track.flac", &["ALBUM", "ARTIST"], &[])?;
        albumless(&named, "Ado")?;

        let output = parse_in(dir.path(), &[&ado, &eve, &nobody, &named]).await?;

        assert!(output.metadata.is_empty());
        let album = mapping::MissingRequiredField::Album;
        assert_eq!(
            skipped_for(&output),
            [
                (ado, vec![album]),
                (eve, vec![album]),
                (
                    nobody,
                    vec![album, mapping::MissingRequiredField::ArtistKey]
                ),
                (named, vec![album]),
            ],
        );
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_leaves_a_cue_sheet_s_folder_to_its_tags() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let sheet_audio = dir.path().join("Live/live.flac");
        let loose = dir.path().join("Live/encore.flac");
        let sheet = dir.path().join("Live/live.cue");
        albumless(&sheet_audio, "Ado")?;
        albumless(&loose, "Ado")?;
        std::fs::write(
            &sheet,
            "TITLE \"Live\"\nFILE \"live.flac\" WAVE\n  TRACK 01 AUDIO\n    TITLE \"One\"\n    INDEX 01 00:00:00\n",
        )?;

        let output = parse_in(dir.path(), &[&sheet_audio, &loose, &sheet]).await?;

        assert_eq!(
            albums_of(&output),
            BTreeMap::from([(1, Some("Live".to_string()))]),
            "the sheet's track has its album, and the loose file none"
        );
        assert_eq!(
            skipped_for(&output),
            [(loose, vec![mapping::MissingRequiredField::Album])],
            "the claimed audio is no skipped file"
        );
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_leaves_a_folder_with_audio_without_tags_to_its_tags()
    -> anyhow::Result<()> {
        use lofty::prelude::*;

        let dir = tempfile::tempdir()?;
        let credited = dir.path().join("Covers/01.flac");
        let tagless = dir.path().join("Covers/02.flac");
        albumless(&credited, "Ado")?;
        albumless(&tagless, "Ado")?;
        for tag in lofty::read_from_path(&tagless)?.tags() {
            tag.tag_type()
                .remove_from_path(&tagless, lofty::config::WriteOptions::default())?;
        }

        let output = parse_in(dir.path(), &[&credited, &tagless]).await?;

        assert!(output.metadata.is_empty());
        let reasons = output
            .skipped
            .iter()
            .map(|record| (record.path.clone(), skip_reason_summary(&record.reason)))
            .collect::<Vec<_>>();
        assert_eq!(reasons.len(), 2, "{reasons:?}");
        assert!(reasons.contains(&(credited, "required_field_empty: 1 missing fields".into())));
        assert!(
            reasons
                .iter()
                .any(|(path, reason)| *path == tagless && reason.starts_with("read_failed")),
            "{reasons:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_splits_each_artist_value_to_find_a_shared_artist() -> anyhow::Result<()>
    {
        let dir = tempfile::tempdir()?;
        let listed = dir.path().join("Covers/01.flac");
        let single = dir.path().join("Covers/02.flac");
        fixture_with_comments(
            &listed,
            "integration_track.flac",
            &["ALBUM", "ARTIST"],
            &[("ARTIST", "Eve feat. Ado"), ("ARTIST", "Kaf")],
        )?;
        albumless(&single, "Ado")?;

        let output = parse_in(dir.path(), &[&listed, &single]).await?;

        assert!(output.skipped.is_empty(), "{:?}", output.skipped);
        assert!(
            albums_of(&output)
                .values()
                .all(|album| album.as_deref() == Some("Covers"))
        );
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_defers_an_untagged_folder_with_a_file_it_missed() -> anyhow::Result<()>
    {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir()?;
        let missed = dir.path().join("Covers/01.flac");
        let untagged = dir.path().join("Covers/02.flac");
        let missed_loose = dir.path().join("missed.flac");
        let loose = dir.path().join("loose.flac");
        for path in [&missed, &untagged, &missed_loose, &loose] {
            albumless(path, "Ado")?;
        }
        for path in [&missed, &missed_loose] {
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o000))?;
        }
        if std::fs::read(&missed).is_ok() {
            return Ok(());
        }

        let output = parse_in(dir.path(), &[&missed, &untagged, &missed_loose, &loose]).await?;

        assert!(output.metadata.is_empty());
        assert_eq!(output.deferred, HashSet::from([DbId(2)]));
        assert_eq!(
            output
                .skipped
                .iter()
                .filter(|record| !record.reason.is_transient())
                .map(|record| record.path.clone())
                .collect::<Vec<_>>(),
            [loose],
            "a missed file in the library root leaves the other files there to their tags"
        );
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_skips_a_track_whose_artist_is_only_in_its_file_name()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let tagged = dir.path().join("Folder Album/01 - One.flac");
        let untagged = dir
            .path()
            .join("Folder Album/02 - Integration Artist - Two.flac");
        fixture_with_comments(&tagged, "integration_track.flac", &[], &[])?;
        fixture_with_comments(&untagged, "integration_track.flac", &["ARTIST"], &[])?;

        let output = parse_beside(
            &mapping::default_config(),
            vec![file_entry(1, &tagged), file_entry(2, &untagged)],
            &CueLinks::default(),
        )
        .await?;

        assert_eq!(output.metadata.len(), 1);
        assert_eq!(output.metadata[0].entry_db_id, DbId(1));
        assert_eq!(
            skipped_for(&output),
            [(untagged, vec![mapping::MissingRequiredField::ArtistKey])],
        );
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_keeps_inferred_titles_out_of_cue_tracks_out_of_order()
    -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let album = dir.path().join("Folder Album");
        let titled = album.join("titled.flac");
        let untitled = album.join("untitled.flac");
        fixture_with_comments(
            &titled,
            "integration_track.flac",
            &[],
            &[("TRACKNUMBER", "2")],
        )?;
        fixture_with_comments(
            &untitled,
            "integration_track.flac",
            &["TITLE"],
            &[("TRACKNUMBER", "1")],
        )?;
        for (name, title) in [("titled", "Cue Titled"), ("untitled", "Cue Untitled")] {
            std::fs::write(
                album.join(format!("{name}.cue")),
                format!(
                    "FILE \"{name}.flac\" WAVE\n  TRACK 01 AUDIO\n    TITLE \"{title}\"\n    INDEX 01 00:00:00\n"
                ),
            )?;
        }

        let output = parse_beside(
            &mapping::default_config(),
            vec![
                file_entry(1, &titled),
                file_entry(2, &untitled),
                file_entry(3, &album.join("titled.cue")),
                file_entry(4, &album.join("untitled.cue")),
            ],
            &CueLinks::default(),
        )
        .await?;

        assert!(output.skipped.is_empty());
        let title_of = |entry: i64| {
            output
                .metadata
                .iter()
                .find(|track| track.entry_db_id == DbId(entry))
                .and_then(|track| track.title.as_deref())
        };
        assert_eq!(title_of(1), Some("Integration Track"));
        assert_eq!(title_of(2), Some("Cue Untitled"));
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_keeps_filename_features_out_of_cue_tracks() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let audio_path = dir.path().join("Folder Album/Container (feat. Guest).flac");
        fixture_with_comments(
            &audio_path,
            "integration_track.flac",
            &["TITLE", "ARTIST"],
            &[("ARTIST", "Container")],
        )?;
        std::fs::write(
            dir.path().join("Folder Album/album.cue"),
            "PERFORMER \"Container\"\nFILE \"Container (feat. Guest).flac\" WAVE\n  TRACK 01 AUDIO\n    TITLE \"One\"\n    INDEX 01 00:00:00\n",
        )?;

        let output = parse_beside(
            &mapping::default_config(),
            vec![
                file_entry(1, &audio_path),
                file_entry(2, &dir.path().join("Folder Album/album.cue")),
            ],
            &CueLinks::default(),
        )
        .await?;

        assert!(output.skipped.is_empty());
        assert_eq!(output.metadata.len(), 1);
        let track = &output.metadata[0];
        assert_eq!(track.title.as_deref(), Some("One"));
        assert_eq!(track.artists, Some(vec!["Container".to_string()]));
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_matches_file_name_artists_tagged_on_cue_audio() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let album = dir.path().join("Folder Album");
        let image = album.join("image.flac");
        let song = album.join("Known Artist - Song.flac");
        fixture_with_comments(
            &image,
            "integration_track.flac",
            &["ARTIST"],
            &[("ARTIST", "Known Artist")],
        )?;
        fixture_with_comments(
            &song,
            "integration_track.flac",
            &["TITLE", "ARTIST"],
            &[("ALBUMARTIST", "Various Artists")],
        )?;
        std::fs::write(
            album.join("image.cue"),
            "FILE \"image.flac\" WAVE\n  TRACK 01 AUDIO\n    TITLE \"One\"\n    INDEX 01 00:00:00\n",
        )?;

        let output = parse_beside(
            &mapping::default_config(),
            vec![
                file_entry(1, &image),
                file_entry(2, &song),
                file_entry(3, &album.join("image.cue")),
            ],
            &CueLinks::default(),
        )
        .await?;

        assert!(output.skipped.is_empty());
        let song = output
            .metadata
            .iter()
            .find(|track| track.entry_db_id == DbId(2))
            .expect("standalone track");
        assert_eq!(song.title.as_deref(), Some("Song"));
        assert_eq!(song.artists, Some(vec!["Known Artist".to_string()]));
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_ingests_a_multi_track_cue_over_untitled_audio() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let audio_path = dir.path().join("Folder Album/album.flac");
        fixture_with_comments(&audio_path, "integration_track.flac", &["TITLE"], &[])?;
        let cue_path = dir.path().join("Folder Album/album.cue");
        std::fs::write(
            &cue_path,
            "FILE \"album.flac\" WAVE\n  TRACK 01 AUDIO\n    TITLE \"One\"\n    INDEX 01 00:00:00\n  TRACK 02 AUDIO\n    TITLE \"Two\"\n    INDEX 01 00:00:50\n",
        )?;

        let output = parse_beside(
            &mapping::default_config(),
            vec![file_entry(1, &audio_path), file_entry(2, &cue_path)],
            &CueLinks::default(),
        )
        .await?;

        assert!(output.skipped.is_empty());
        let titles: Vec<_> = output
            .metadata
            .iter()
            .map(|track| track.title.as_deref())
            .collect();
        assert_eq!(titles, [Some("One"), Some("Two")]);
        Ok(())
    }

    /// The one track a cue sheet of `comments` makes of a file in `folder` tagged with `added`.
    async fn cue_track_with(
        folder: &str,
        added: &[(&str, &str)],
        comments: &str,
    ) -> anyhow::Result<TrackMetadata> {
        let dir = tempfile::tempdir()?;
        let audio_path = dir.path().join(folder).join("album.flac");
        fixture_with_comments(&audio_path, "integration_track.flac", &[], added)?;
        let cue_path = dir.path().join(folder).join("album.cue");
        std::fs::write(
            &cue_path,
            format!(
                "{comments}FILE \"album.flac\" WAVE\n  TRACK 01 AUDIO\n    TITLE \"One\"\n    INDEX 01 00:00:00\n"
            ),
        )?;

        let mut output = parse_beside(
            &mapping::default_config(),
            vec![file_entry(1, &audio_path), file_entry(2, &cue_path)],
            &CueLinks::default(),
        )
        .await?;

        assert!(output.skipped.is_empty());
        assert_eq!(output.metadata.len(), 1);
        Ok(output.metadata.remove(0))
    }

    fn dated(track: &TrackMetadata) -> (Option<&str>, Option<u32>) {
        (track.date.as_deref(), track.year)
    }

    #[tokio::test]
    async fn parse_metadata_dates_cue_tracks_by_tag_over_cue() -> anyhow::Result<()> {
        let track =
            cue_track_with("Album (1990)", &[("DATE", "2001-02-03")], "REM DATE 1994\n").await?;
        assert_eq!(dated(&track), (Some("2001-02-03"), Some(2001)));
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_dates_cue_tracks_by_cue_over_path() -> anyhow::Result<()> {
        let track = cue_track_with("Album (1990)", &[], "REM DATE \"1994-05-03\"\n").await?;
        assert_eq!(dated(&track), (Some("1994-05-03"), Some(1994)));
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_dates_cue_tracks_by_cue_alone() -> anyhow::Result<()> {
        let track = cue_track_with("Album", &[], "rem date 1994\n").await?;
        assert_eq!(dated(&track), (Some("1994"), Some(1994)));
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_dates_cue_tracks_by_copyright_year_over_cue() -> anyhow::Result<()> {
        let track = cue_track_with(
            "Album (1990)",
            &[("COPYRIGHT", "℗ 2003 Label")],
            "REM DATE 1994\n",
        )
        .await?;
        assert_eq!(dated(&track), (None, Some(2003)));
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_dates_each_cue_track_by_path_without_its_own_date() -> anyhow::Result<()>
    {
        let dir = tempfile::tempdir()?;
        let audio_path = dir.path().join("Album (1990)/album.flac");
        fixture_with_comments(&audio_path, "integration_track.flac", &[], &[])?;
        let cue_path = dir.path().join("Album (1990)/album.cue");
        std::fs::write(
            &cue_path,
            "FILE \"album.flac\" WAVE\n  TRACK 01 AUDIO\n    TITLE \"One\"\n    REM DATE 1994\n    INDEX 01 00:00:00\n  TRACK 02 AUDIO\n    TITLE \"Two\"\n    INDEX 01 00:00:50\n",
        )?;

        let output = parse_beside(
            &mapping::default_config(),
            vec![file_entry(1, &audio_path), file_entry(2, &cue_path)],
            &CueLinks::default(),
        )
        .await?;

        let date_of = |title: &str| {
            output
                .metadata
                .iter()
                .find(|track| track.title.as_deref() == Some(title))
                .map(dated)
        };
        assert_eq!(date_of("One"), Some((Some("1994"), Some(1994))));
        assert_eq!(date_of("Two"), Some((None, Some(1990))));
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_takes_cue_track_genres_from_tags_over_cue() -> anyhow::Result<()> {
        let tagged = cue_track_with("Album", &[("GENRE", "Jazz")], "REM GENRE Rock\n").await?;
        assert_eq!(tagged.genres, Some(vec!["Jazz".to_string()]));

        let untagged = cue_track_with("Album", &[], "REM GENRE \"Rock\"\n").await?;
        assert_eq!(untagged.genres, Some(vec!["Rock".to_string()]));
        Ok(())
    }

    #[tokio::test]
    async fn a_blank_genre_tag_leaves_a_cue_tracks_genre_to_the_cue() -> anyhow::Result<()> {
        let track = cue_track_with(
            "Album",
            &[("GENRE", " ")],
            "REM GENRE \"Stage & Screen, R&B/Soul\"\n",
        )
        .await?;
        assert_eq!(
            track.genres,
            Some(vec!["Stage & Screen".to_string(), "R&B/Soul".to_string()])
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_blank_cue_track_genre_leaves_it_to_the_sheet() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let audio_path = dir.path().join("Album/album.flac");
        fixture_with_comments(&audio_path, "integration_track.flac", &[], &[])?;
        let cue_path = dir.path().join("Album/album.cue");
        std::fs::write(
            &cue_path,
            "REM GENRE \"Drum & Bass\"\nFILE \"album.flac\" WAVE\n  TRACK 01 AUDIO\n    TITLE \"One\"\n    REM GENRE \" \"\n    INDEX 01 00:00:00\n",
        )?;
        let output = parse_beside(
            &mapping::default_config(),
            vec![file_entry(1, &audio_path), file_entry(2, &cue_path)],
            &CueLinks::default(),
        )
        .await?;
        assert_eq!(
            output.metadata[0].genres,
            Some(vec!["Drum & Bass".to_string()])
        );
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_keeps_every_value_of_a_multi_value_genre_tag() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("Album/01 - One.flac");
        fixture_with_comments(
            &path,
            "integration_track.flac",
            &[],
            &[
                ("GENRE", "J-pop"),
                ("GENRE", "Dance"),
                ("GENRE", " "),
                ("GENRE", "Rock"),
                ("GENRE", "J-pop"),
            ],
        )?;
        let output = parse_beside(
            &mapping::default_config(),
            vec![file_entry(1, &path)],
            &CueLinks::default(),
        )
        .await?;
        assert_eq!(
            output.metadata[0].genres,
            Some(vec![
                "J-pop".to_string(),
                "Dance".to_string(),
                "Rock".to_string()
            ])
        );
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_reads_cue_comments_as_it_reads_tags() -> anyhow::Result<()> {
        let (date, genre) = ("1994-05-03T12:00", "Rock, Pop");
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("Album/01 - One.flac");
        fixture_with_comments(
            &path,
            "integration_track.flac",
            &[],
            &[("DATE", date), ("GENRE", genre)],
        )?;
        let tagged = parse_beside(
            &mapping::default_config(),
            vec![file_entry(1, &path)],
            &CueLinks::default(),
        )
        .await?
        .metadata
        .remove(0);

        let cued = cue_track_with(
            "Album",
            &[],
            &format!("REM DATE \"{date}\"\nREM GENRE \"{genre}\"\n"),
        )
        .await?;
        assert_eq!(dated(&cued), dated(&tagged));
        assert_eq!(cued.genres, tagged.genres);
        assert_eq!(
            tagged.genres,
            Some(vec!["Rock".to_string(), "Pop".to_string()])
        );
        Ok(())
    }

    /// The releases a scan of `CD1` and `CD2` folders in `Album (1990)` coalesces into, each
    /// disc an untagged-date image under a cue sheet holding the matching `comments`.
    async fn releases_of_cued_discs(comments: [&str; 2]) -> anyhow::Result<Vec<Vec<Option<u32>>>> {
        let dir = tempfile::tempdir()?;
        let mut entries = Vec::new();
        for (index, comments) in comments.into_iter().enumerate() {
            let disc = dir.path().join(format!("Album (1990)/CD{}", index + 1));
            let audio_path = disc.join("album.flac");
            fixture_with_comments(&audio_path, "integration_track.flac", &[], &[])?;
            let cue_path = disc.join("album.cue");
            std::fs::write(
                &cue_path,
                format!(
                    "{comments}FILE \"album.flac\" WAVE\n  TRACK 01 AUDIO\n    TITLE \"One\"\n    INDEX 01 00:00:00\n"
                ),
            )?;
            let id = 2 * index as i64;
            entries.extend([
                file_entry(id + 1, &audio_path),
                file_entry(id + 2, &cue_path),
            ]);
        }

        let output =
            parse_beside(&mapping::default_config(), entries, &CueLinks::default()).await?;
        assert!(output.skipped.is_empty());
        let groups = output
            .metadata
            .into_iter()
            .map(|track| ingestion::ParsedMetadataGroup {
                coalesce_group_key: 0,
                source_dir: PathBuf::from(format!("CD{}", track.disc.unwrap_or_default())),
                metadata: vec![track],
            })
            .collect();
        Ok(ingestion::coalesce_disc_groups(groups, || false)
            .expect("not cancelled")
            .into_iter()
            .map(|release| release.iter().map(|track| track.year).collect())
            .collect())
    }

    #[tokio::test]
    async fn cued_discs_coalesce_by_their_shared_folder_year() -> anyhow::Result<()> {
        let releases = releases_of_cued_discs(["", ""]).await?;
        assert_eq!(releases, [vec![Some(1990), Some(1990)]]);
        Ok(())
    }

    #[tokio::test]
    async fn cued_discs_dated_by_one_cue_alone_split() -> anyhow::Result<()> {
        let releases = releases_of_cued_discs(["REM DATE 1994\n", ""]).await?;
        assert_eq!(releases, [vec![Some(1994)], vec![Some(1990)]]);
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_skips_cue_tracks_left_without_an_album() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let audio = dir.path().join("album.flac");
        fixture_with_comments(&audio, "integration_track.flac", &["ALBUM"], &[])?;
        let cue = dir.path().join(" .cue");
        std::fs::write(
            &cue,
            "FILE \"album.flac\" WAVE\n  TRACK 01 AUDIO\n    INDEX 01 00:00:00\n",
        )?;

        let output = parse_beside(
            &mapping::default_config(),
            vec![file_entry(1, &audio), file_entry(2, &cue)],
            &CueLinks::default(),
        )
        .await?;

        assert!(output.metadata.is_empty());
        assert_eq!(
            skipped_for(&output),
            [
                (audio, vec![mapping::MissingRequiredField::Album]),
                (cue, vec![mapping::MissingRequiredField::Album]),
            ],
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_cue_sheet_left_without_an_album_claims_none_of_its_audio() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let audio = dir.path().join("album.flac");
        fixture_with_comments(&audio, "integration_track.flac", &["ALBUM"], &[])?;
        let untitled = dir.path().join(" .cue");
        std::fs::write(
            &untitled,
            "FILE \"album.flac\" WAVE\n  TRACK 01 AUDIO\n    INDEX 01 00:00:00\n",
        )?;
        let titled = dir.path().join("titled.cue");
        std::fs::write(
            &titled,
            "TITLE \"Cue Album\"\nPERFORMER \"Cue Artist\"\nFILE \"album.flac\" WAVE\n  TRACK 01 AUDIO\n    TITLE \"One\"\n    INDEX 01 00:00:00\n",
        )?;

        let entries = [
            file_entry(1, &audio),
            file_entry(2, &untitled),
            file_entry(3, &titled),
        ];
        for order in [[0, 1, 2], [0, 2, 1]] {
            let output = parse_beside(
                &mapping::default_config(),
                order.map(|index| entries[index].clone()).to_vec(),
                &CueLinks::default(),
            )
            .await?;

            assert!(output.outbid.is_empty(), "{order:?}: a sheet was outbid");
            let tracks = output
                .metadata
                .iter()
                .map(|track| (track.entry_db_id, track.cue_sheet_entry_id))
                .collect::<Vec<_>>();
            assert_eq!(tracks, [(DbId(1), Some(DbId(3)))], "{order:?}");
            assert_eq!(
                skipped_for(&output),
                [(untitled.clone(), vec![mapping::MissingRequiredField::Album])],
                "{order:?}: the claimed audio is no skipped file"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_cue_sheet_over_unplayable_audio_alone_claims_none_of_its_audio() -> anyhow::Result<()>
    {
        let dir = tempfile::tempdir()?;
        let (a, b) = (dir.path().join("a.flac"), dir.path().join("b.flac"));
        fixture_with_comments(&a, "integration_track.flac", &[], &[])?;
        std::fs::write(&b, b"fLaC not really")?;
        let sheet = |files: &[&str]| {
            let mut text = "TITLE \"Cue Album\"\nPERFORMER \"Cue Artist\"\n".to_string();
            for (track, file) in (1..).zip(files) {
                text.push_str(&format!(
                    "FILE \"{file}\" WAVE\n  TRACK {track:02} AUDIO\n    TITLE \"Track {track}\"\n    INDEX 01 00:00:00\n"
                ));
            }
            text
        };
        // Titled, the earlier sheet yields nothing only as its one file can't play.
        let earlier = dir.path().join("0.cue");
        std::fs::write(&earlier, sheet(&["b.flac"]))?;
        let later = dir.path().join("1.cue");
        std::fs::write(&later, sheet(&["b.flac", "a.flac"]))?;

        let output = parse_beside(
            &mapping::default_config(),
            vec![
                file_entry(1, &a),
                file_entry(2, &b),
                file_entry(3, &earlier),
                file_entry(4, &later),
            ],
            &CueLinks::default(),
        )
        .await?;

        assert!(output.outbid.is_empty(), "a sheet was outbid");
        let tracks = output
            .metadata
            .iter()
            .map(|track| (track.entry_db_id, track.cue_sheet_entry_id))
            .collect::<Vec<_>>();
        assert_eq!(tracks, [(DbId(1), Some(DbId(4)))]);
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_tells_unreadable_files_from_unparseable_ones() -> anyhow::Result<()> {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir()?;
        let audio = dir.path().join("Album/01.flac");
        fixture_with_comments(&audio, "integration_track.flac", &[], &[])?;
        let corrupt = dir.path().join("Album/02.flac");
        std::fs::write(&corrupt, b"fLaC not really")?;
        let cue = dir.path().join("Album/album.cue");
        std::fs::write(&cue, [0xff, 0xfe, 0x00, b'F'])?;
        std::fs::set_permissions(&audio, std::fs::Permissions::from_mode(0o000))?;
        let readable_anyway = std::fs::read(&audio).is_ok();

        let output = parse_beside(
            &mapping::default_config(),
            vec![
                file_entry(1, &audio),
                file_entry(2, &corrupt),
                file_entry(3, &cue),
            ],
            &CueLinks::default(),
        )
        .await?;

        let transient = |path: &std::path::Path| {
            output
                .skipped
                .iter()
                .find(|record| record.path == path)
                .map(|record| record.reason.is_transient())
        };
        if !readable_anyway {
            assert_eq!(transient(&audio), Some(true));
        }
        assert_eq!(transient(&corrupt), Some(false));
        assert_eq!(transient(&cue), Some(false));
        Ok(())
    }

    #[tokio::test]
    async fn sheets_over_one_file_compete_in_the_byte_order_of_their_paths() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let audio = dir.path().join("album.flac");
        fixture_with_comments(&audio, "integration_track.flac", &[], &[])?;
        let sheet = |file: &str| {
            format!(
                "TITLE \"Cue Album\"\nPERFORMER \"Cue Artist\"\nFILE \"{file}\" WAVE\n  TRACK 01 AUDIO\n    TITLE \"One\"\n    INDEX 01 00:00:00\n"
            )
        };
        // By component `a/x.cue` comes first; by byte, `-` sorts before `/`.
        let nested = dir.path().join("a/x.cue");
        std::fs::create_dir_all(dir.path().join("a"))?;
        std::fs::write(&nested, sheet("../album.flac"))?;
        let beside = dir.path().join("a-x.cue");
        std::fs::write(&beside, sheet("album.flac"))?;

        let output = parse_beside(
            &mapping::default_config(),
            vec![
                file_entry(1, &audio),
                file_entry(2, &nested),
                file_entry(3, &beside),
            ],
            &CueLinks::default(),
        )
        .await?;

        let owners = output
            .metadata
            .iter()
            .map(|track| track.cue_sheet_entry_id)
            .collect::<Vec<_>>();
        assert_eq!(owners, [Some(DbId(3))]);
        assert_eq!(output.outbid.keys().collect::<Vec<_>>(), [&DbId(2)]);
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_infers_a_blank_title_tag() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("Folder Album/01 - Path Title.flac");
        fixture_with_comments(
            &path,
            "integration_track.flac",
            &["TITLE"],
            &[("TITLE", " ")],
        )?;

        let output = parse_beside(
            &mapping::default_config(),
            vec![file_entry(1, &path)],
            &CueLinks::default(),
        )
        .await?;

        assert!(output.skipped.is_empty());
        assert_eq!(output.metadata[0].title.as_deref(), Some("Path Title"));
        Ok(())
    }

    #[tokio::test]
    async fn parse_metadata_skips_an_untitled_track_named_by_number_alone() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("Folder Album/01.flac");
        fixture_with_comments(&path, "integration_track.flac", &["TITLE"], &[])?;

        let output = parse_beside(
            &mapping::default_config(),
            vec![file_entry(1, &path)],
            &CueLinks::default(),
        )
        .await?;

        assert!(output.metadata.is_empty());
        assert_eq!(
            skipped_for(&output),
            [(path, vec![mapping::MissingRequiredField::Title])],
        );
        Ok(())
    }

    #[test]
    fn read_audio_tags_falls_back_to_unmapped_vorbis_comments() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("integration_track.flac");
        fixture_with_comments(
            &path,
            "integration_track.flac",
            &[],
            &[
                ("SOURCEMEDIA", "CD"),
                ("MEDIATYPE", "File"),
                ("UPC", "0199957588430"),
            ],
        )?;
        let (tag, _, _, _) = read_audio_tags(path.clone())?;

        assert_eq!(tag.get_string(ItemKey::OriginalMediaType), Some("File"));
        assert_eq!(tag.get_string(ItemKey::Barcode), Some("0199957588430"));
        Ok(())
    }

    #[test]
    fn read_audio_tags_reads_every_id3v2_lyrics_frame() -> anyhow::Result<()> {
        use crate::services::testing::{
            id3v2_wav,
            sylt,
            uslt,
        };
        use lofty::id3::v2::TimestampFormat;

        let dir = tempfile::tempdir()?;
        let path = dir.path().join("song.wav");
        id3v2_wav(
            &path,
            ("Song", "Artist", "Album"),
            vec![
                uslt(b"eng", "English words"),
                uslt(b"jpn", "[00:01.00]一\n[00:02.00]二"),
                sylt(
                    b"deu",
                    TimestampFormat::MS,
                    &[(1_000, "Eins"), (2_000, "Zwei")],
                )?,
            ],
        )?;

        let (.., lyrics) = read_audio_tags(path)?;

        let EmbeddedLyrics::Read { mut tags, failed } = lyrics else {
            panic!("lyrics read: {lyrics:?}");
        };
        assert!(!failed);
        tags.sort_by(|a, b| a.language.cmp(&b.language));
        assert_eq!(
            tags,
            vec![
                LyricsTag {
                    language: Some("deu".to_string()),
                    content: TagContent::Timed(vec![
                        (1_000, "Eins".to_string()),
                        (2_000, "Zwei".to_string())
                    ]),
                },
                LyricsTag {
                    language: Some("eng".to_string()),
                    content: TagContent::Text("English words".to_string()),
                },
                LyricsTag {
                    language: Some("jpn".to_string()),
                    content: TagContent::Text("[00:01.00]一\n[00:02.00]二".to_string()),
                },
            ]
        );
        Ok(())
    }

    #[test]
    fn read_audio_tags_leaves_out_sylt_timed_in_mpeg_frames() -> anyhow::Result<()> {
        use crate::services::testing::{
            id3v2_wav,
            sylt,
        };
        use lofty::id3::v2::TimestampFormat;

        let dir = tempfile::tempdir()?;
        let path = dir.path().join("song.wav");
        id3v2_wav(
            &path,
            ("Song", "Artist", "Album"),
            vec![sylt(b"eng", TimestampFormat::MPEG, &[(10, "Frames")])?],
        )?;

        let (.., lyrics) = read_audio_tags(path)?;

        assert!(
            matches!(&lyrics, EmbeddedLyrics::Read { tags, failed: false } if tags.is_empty()),
            "{lyrics:?}"
        );
        Ok(())
    }

    #[test]
    fn read_audio_tags_reads_vorbis_lyrics_comments() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("integration_track.flac");
        fixture_with_comments(
            &path,
            "integration_track.flac",
            &[],
            &[
                ("UNSYNCEDLYRICS", "Plain words"),
                ("LYRICS", "[00:01.00]One"),
            ],
        )?;

        let (.., lyrics) = read_audio_tags(path)?;

        let EmbeddedLyrics::Read { tags, failed } = lyrics else {
            panic!("lyrics read: {lyrics:?}");
        };
        assert!(!failed);
        let texts = tags
            .into_iter()
            .map(|tag| match tag.content {
                TagContent::Text(text) => text,
                TagContent::Timed(_) => panic!("vorbis has no timed lyrics"),
            })
            .collect::<Vec<_>>();
        assert_eq!(texts, ["[00:01.00]One", "Plain words"], "LYRICS first");
        Ok(())
    }

    #[test]
    fn read_audio_tags_prefers_mapped_vorbis_comments() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("integration_track.flac");
        fixture_with_comments(
            &path,
            "integration_track.flac",
            &[],
            &[
                ("MEDIA", "CD"),
                ("MEDIATYPE", "File"),
                ("BARCODE", "4988031554531"),
                ("UPC", "0199957588430"),
            ],
        )?;
        let (tag, _, _, _) = read_audio_tags(path.clone())?;

        assert_eq!(tag.get_string(ItemKey::OriginalMediaType), Some("CD"));
        assert_eq!(tag.get_string(ItemKey::Barcode), Some("4988031554531"));
        Ok(())
    }

    fn processed_date(comments: &[(&str, &str)]) -> anyhow::Result<(Option<String>, Option<u32>)> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("integration_track.flac");
        fixture_with_comments(&path, "integration_track.flac", &[], comments)?;
        let (tag, properties, _, _) = read_audio_tags(path.clone())?;

        let raw = mapping::apply_mapping(
            &tag,
            &properties,
            &path.to_string_lossy(),
            &mapping::default_config(),
        );
        let track = lyra_metadata::process_raw_tags(vec![raw]).remove(0);
        Ok((track.date, track.year))
    }

    #[test]
    fn date_tags_fall_back_from_release_to_recording_date_and_year() -> anyhow::Result<()> {
        assert_eq!(
            processed_date(&[("YEAR", "2017")])?,
            (Some("2017".to_string()), Some(2017))
        );
        assert_eq!(
            processed_date(&[("YEAR", "2017"), ("DATE", "2019-05-03T12:00")])?,
            (Some("2019-05-03".to_string()), Some(2019))
        );
        assert_eq!(
            processed_date(&[
                ("YEAR", "2017"),
                ("DATE", "2019-05-03"),
                ("RELEASEDATE", "2020-01-10"),
            ])?,
            (Some("2020-01-10".to_string()), Some(2020))
        );
        Ok(())
    }

    #[test]
    fn gain_tags_resolve_to_replaygain_reference() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("integration_track.flac");
        fixture_with_comments(
            &path,
            "integration_track.flac",
            &[],
            &[
                ("REPLAYGAIN_TRACK_GAIN", "-6.54 dB"),
                ("R128_TRACK_GAIN", "-512"),
                ("R128_ALBUM_GAIN", "-512"),
            ],
        )?;
        let (tag, properties, _, _) = read_audio_tags(path.clone())?;

        let raw = mapping::apply_mapping(
            &tag,
            &properties,
            &path.to_string_lossy(),
            &mapping::default_config(),
        );
        let track = lyra_metadata::process_raw_tags(vec![raw]).remove(0);
        assert_eq!(track.track_gain_db, Some(-6.54));
        assert_eq!(track.album_gain_db, Some(3.0));
        Ok(())
    }

    #[test]
    fn read_audio_tags_reads_opus_comments() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("integration_track.opus");
        fixture_with_comments(
            &path,
            "integration_track.opus",
            &[],
            &[("UPC", "0199957588430"), ("R128_TRACK_GAIN", "-512")],
        )?;
        let (tag, properties, _, _) = read_audio_tags(path.clone())?;

        assert_eq!(tag.get_string(ItemKey::Barcode), Some("0199957588430"));
        let raw = mapping::apply_mapping(
            &tag,
            &properties,
            &path.to_string_lossy(),
            &mapping::default_config(),
        );
        assert!(raw.duration_ms > 0);
        let track = lyra_metadata::process_raw_tags(vec![raw]).remove(0);
        assert_eq!(track.track_gain_db, Some(3.0));
        Ok(())
    }

    /// Ogg FLAC, whose comments are read as FLAC's are, whatever its extension.
    #[test]
    fn read_audio_tags_reads_ogg_flac_comments() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("track.oga");
        std::fs::copy(
            crate::services::transcoding::testing::assets().join("flac.ogg"),
            &path,
        )?;
        let mut vorbis =
            OggFlacFile::read_from(&mut std::fs::File::open(&path)?, ParseOptions::new())?
                .vorbis_comments()
                .clone();
        vorbis.push("UPC".to_string(), "0199957588430".to_string());
        vorbis.save_to_path(&path, WriteOptions::default())?;
        let (tag, properties, format, _) = read_audio_tags(path.clone())?;

        assert_eq!(tag.title().as_deref(), Some("flac-ogg"));
        assert_eq!(tag.artist().as_deref(), Some("Artist"));
        assert_eq!(tag.get_string(ItemKey::Barcode), Some("0199957588430"));
        assert_eq!(
            (format.container, format.codec, format.sample_rate_hz),
            (
                Some(SourceContainer::Ogg),
                Some(SourceCodec::Flac),
                Some(44_100)
            )
        );
        assert_eq!(properties.duration().as_millis(), 1_000);
        Ok(())
    }
}
