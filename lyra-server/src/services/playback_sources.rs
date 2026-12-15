// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_db::DbAccess;

use agdb::DbId;
use lyra_transcode::{
    AudioCodec,
    AudioFormat,
    Container,
};
use std::{
    path::{
        Path,
        PathBuf,
    },
    time::UNIX_EPOCH,
};

use crate::services::{
    entries::PlacedEntry,
    libraries::MediaRoots,
};
use lyra_db::track_sources::{
    SourceCodec,
    SourceContainer,
    SourceFormat,
    TrackSource,
};
use lyra_db::{
    Entry,
    Track,
    entries::EntryKind,
};

pub(crate) struct PlaybackSource {
    pub(crate) source_db_id: DbId,
    pub(crate) source_id: String,
    /// The entry of the file the source plays.
    pub(crate) entry_db_id: DbId,
    /// The file to open: as stored among [`candidates`], and as the roots found it from
    /// [`first_allowed`] on.
    pub(crate) input_path: String,
    /// [`Self::input_path`] as a path.
    pub(crate) full_path: PathBuf,
    pub(crate) format: SourceFormat,
    /// The ReplayGain adjustments the file's tags give.
    pub(crate) gain: lyra_db::track_sources::SourceGain,
    pub(crate) start_ms: Option<u64>,
    pub(crate) end_ms: Option<u64>,
    pub(crate) entry: Option<PlacedEntry>,
}

/// The sources `track` can play from, its primary one first. This only reads the database, for
/// [`first_allowed`] to look at the disk once the read is over.
pub(crate) fn candidates(
    db: &impl DbAccess,
    track: &Track,
    include_entry: bool,
) -> anyhow::Result<Vec<PlaybackSource>> {
    let Some(track_db_id) = track.db_id.clone().map(DbId::from) else {
        return Ok(Vec::new());
    };

    let mut candidates = Vec::new();
    for file in source_files(db, track_db_id)? {
        if !file.playable {
            continue;
        }
        let SourceFile {
            source,
            source_db_id,
            entry,
            ..
        } = file;
        let entry_db_id = entry
            .db_id
            .ok_or_else(|| anyhow::anyhow!("entry missing db id"))?;
        let input_path = entry.full_path.to_string_lossy().into_owned();
        let full_path = entry.full_path.clone();
        let entry = include_entry
            .then(|| PlacedEntry::locate(db, entry))
            .transpose()?;

        candidates.push(PlaybackSource {
            source_db_id,
            format: source.format(),
            gain: source.gain(),
            source_id: source.id,
            entry_db_id,
            input_path,
            full_path,
            start_ms: source.start_ms,
            end_ms: source.end_ms,
            entry,
        });
    }

    Ok(candidates)
}

/// A track source and the entry of the file it plays.
pub(crate) struct SourceFile {
    pub(crate) source: TrackSource,
    pub(crate) source_db_id: DbId,
    pub(crate) entry: Entry,
    /// Whether playback can read the source: its entry is an audio file, and the source is
    /// available as [`lyra_db::track_sources::is_available`] tells.
    pub(crate) playable: bool,
}

/// The sources of the track `track_db_id` that have a file, each with it, in the order playback
/// tries them: its primary one first, then the rest as they rank for primary.
pub(crate) fn source_files(
    db: &impl DbAccess,
    track_db_id: DbId,
) -> anyhow::Result<Vec<SourceFile>> {
    use lyra_db::track_sources::primary::{
        PrimaryCandidate,
        compare,
    };
    let mut sources = lyra_db::track_sources::get_by_track(db, track_db_id)?;
    sources.sort_by(|left, right| {
        right.is_primary.cmp(&left.is_primary).then_with(|| {
            compare(
                &PrimaryCandidate::from(left),
                &PrimaryCandidate::from(right),
            )
        })
    });

    let mut files = Vec::with_capacity(sources.len());
    for source in sources {
        let Some(source_db_id) = source.db_id else {
            continue;
        };
        let Some(entry) = lyra_db::track_sources::get_entry(db, source_db_id)? else {
            continue;
        };
        let playable = entry.kind == EntryKind::File
            && entry.file_kind.as_deref() == Some("audio")
            && lyra_db::track_sources::is_available_from(db, &source, &entry)?;
        files.push(SourceFile {
            source,
            source_db_id,
            entry,
            playable,
        });
    }
    Ok(files)
}

/// A source file's format, read from its contents when it was scanned; a field is absent when the
/// scan couldn't tell.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct SourceDescription {
    /// The file format holding the audio.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) container: Option<SourceContainer>,
    /// The audio's encoding inside its container.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) codec: Option<SourceCodec>,
    /// The bitrate of the file's audio, without its tags and artwork, except that an Ogg Vorbis or
    /// Speex file gives the nominal rate its encoder states, and a Vorbis file that states none gives
    /// the whole file's. A CUE segment's is its file's.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) bitrate_bps: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) sample_rate_hz: Option<u32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) channels: Option<u32>,
    /// The audio's bits per sample; absent for lossy codecs.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) bit_depth: Option<u32>,
    /// The length of the whole file, however much of it the source plays.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) file_duration_ms: Option<u64>,
    /// Whether Lyra decodes the audio. Audio it can't is only ever sent whole, as it is: never
    /// converted, segmented for HLS, or cut.
    pub(crate) decodable: bool,
}

impl From<&SourceFormat> for SourceDescription {
    fn from(format: &SourceFormat) -> Self {
        Self {
            container: format.container,
            codec: format.codec,
            bitrate_bps: format.bitrate_bps,
            sample_rate_hz: format.sample_rate_hz,
            channels: format.channel_count,
            bit_depth: format.bit_depth,
            file_duration_ms: format.file_duration_ms,
            decodable: format.decodable(),
        }
    }
}

/// A track source as a listing of its track shows it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ListedSource {
    pub(crate) id: String,
    /// The public id of the entry of the file the source plays.
    pub(crate) entry_id: String,
    /// Whether playback can read the source, as [`SourceFile::playable`] tells.
    pub(crate) available: bool,
    /// Whether a user chose it as the track's primary source.
    pub(crate) pinned: bool,
    pub(crate) start_ms: Option<u64>,
    pub(crate) end_ms: Option<u64>,
    pub(crate) format: SourceDescription,
}

impl From<SourceFile> for ListedSource {
    fn from(file: SourceFile) -> Self {
        Self {
            format: SourceDescription::from(&file.source.format()),
            pinned: file.source.is_pinned(),
            id: file.source.id,
            entry_id: file.entry.id,
            available: file.playable,
            start_ms: file.source.start_ms,
            end_ms: file.source.end_ms,
        }
    }
}

/// The first of `candidates` whose file `roots` allow, pointed at that file. Blocks on the disk.
pub(crate) fn first_allowed(
    candidates: Vec<PlaybackSource>,
    roots: &MediaRoots,
) -> Option<PlaybackSource> {
    candidates.into_iter().find_map(|mut source| {
        source.full_path = roots.admits_file(&source.full_path)?;
        source.input_path = source.full_path.to_string_lossy().into_owned();
        Some(source)
    })
}

/// The exact file content a playback source resolved to. Anything derived from a source, such as
/// a media token, a cached transcode or an ETag, compares it to tell when the file was replaced or
/// rewritten.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct SourceVersion {
    pub(crate) source_public_id: String,
    pub(crate) size: u64,
    pub(crate) modified_ns: u128,
    /// What tells the file apart from another put in its place, or from itself rewritten keeping
    /// its size and modification time, as far as the platform tells; `None` where it tells
    /// nothing, and the file's bytes can't be named.
    pub(crate) identity: Option<FileIdentity>,
}

/// On Unix, a file's inode and when the inode last changed, which any write sets, as does a change
/// of owner or permissions. Elsewhere, its creation time as `changed_ns` and no inode, which tells
/// a replacement apart but not a rewrite in place.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct FileIdentity {
    pub(crate) inode: u64,
    pub(crate) changed_ns: i128,
}

impl SourceVersion {
    /// Reads the version of the file at `path`, failing when it is not a regular file.
    pub(crate) fn read(source_public_id: String, path: &Path) -> std::io::Result<Self> {
        Self::of(source_public_id, &std::fs::metadata(path)?)
    }

    /// The version of the file `metadata` describes, failing when it is not a regular file.
    pub(crate) fn of(
        source_public_id: String,
        metadata: &std::fs::Metadata,
    ) -> std::io::Result<Self> {
        if !metadata.is_file() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "track source is not a regular file",
            ));
        }
        let modified_ns = metadata
            .modified()?
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| duration.as_nanos());
        Ok(Self {
            source_public_id,
            size: metadata.len(),
            modified_ns,
            identity: identity(metadata),
        })
    }

    #[cfg(test)]
    pub(crate) fn fixed(source_public_id: &str) -> Self {
        Self {
            source_public_id: source_public_id.to_string(),
            size: 1,
            modified_ns: 1,
            identity: Some(FileIdentity {
                inode: 1,
                changed_ns: 1,
            }),
        }
    }
}

#[cfg(unix)]
fn identity(metadata: &std::fs::Metadata) -> Option<FileIdentity> {
    use std::os::unix::fs::MetadataExt;

    Some(FileIdentity {
        inode: metadata.ino(),
        changed_ns: i128::from(metadata.ctime()) * 1_000_000_000
            + i128::from(metadata.ctime_nsec()),
    })
}

#[cfg(not(unix))]
fn identity(metadata: &std::fs::Metadata) -> Option<FileIdentity> {
    let created = metadata.created().ok()?.duration_since(UNIX_EPOCH).ok()?;
    Some(FileIdentity {
        inode: 0,
        changed_ns: i128::try_from(created.as_nanos()).ok()?,
    })
}

/// The transcoder's format for a source's container, when it can copy from it.
pub(crate) fn transcoder_format(format: SourceFormat) -> Option<AudioFormat> {
    match (format.container?, format.codec) {
        (SourceContainer::Aac, _) => Some(AudioFormat::Aac),
        (SourceContainer::Aiff, _) => Some(AudioFormat::Aiff),
        (SourceContainer::Flac, _) => Some(AudioFormat::Flac),
        (SourceContainer::M4a, _) => Some(AudioFormat::M4a),
        (SourceContainer::Mp3, None | Some(SourceCodec::Mp3)) => Some(AudioFormat::Mp3),
        (SourceContainer::Ogg, Some(SourceCodec::Opus)) => Some(AudioFormat::Opus),
        (SourceContainer::Ogg, _) => Some(AudioFormat::Ogg),
        (SourceContainer::Wav, _) => Some(AudioFormat::Wav),
        _ => None,
    }
}

/// The transcoder's container of a source's container, where it writes that container.
pub(crate) fn transcoder_container(container: SourceContainer) -> Option<Container> {
    match container {
        SourceContainer::Aac => Some(Container::Adts),
        SourceContainer::Aiff => Some(Container::Aiff),
        SourceContainer::Flac => Some(Container::Flac),
        SourceContainer::M4a => Some(Container::Mp4),
        SourceContainer::Mp3 => Some(Container::Mp3),
        SourceContainer::Ogg => Some(Container::Ogg),
        SourceContainer::Wav => Some(Container::Wave),
        SourceContainer::Ape | SourceContainer::Mpc | SourceContainer::WavPack => None,
    }
}

/// The transcoder's codec for a source's codec, when it knows it.
pub(crate) fn transcoder_codec(codec: SourceCodec) -> Option<AudioCodec> {
    match codec {
        SourceCodec::Aac => Some(AudioCodec::Aac),
        SourceCodec::HeAac => Some(AudioCodec::HeAac),
        SourceCodec::Alac => Some(AudioCodec::Alac),
        SourceCodec::Flac => Some(AudioCodec::Flac),
        SourceCodec::Mp3 => Some(AudioCodec::Mp3),
        SourceCodec::Opus => Some(AudioCodec::Opus),
        SourceCodec::Vorbis => Some(AudioCodec::Vorbis),
        SourceCodec::PcmS16Le => Some(AudioCodec::PcmS16Le),
        SourceCodec::PcmS16Be => Some(AudioCodec::PcmS16Be),
        SourceCodec::PcmS24Le => Some(AudioCodec::PcmS24Le),
        SourceCodec::PcmS24Be => Some(AudioCodec::PcmS24Be),
        _ => None,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn a_cut_of_audio_lyra_cant_decode_gives_way_to_another_source() -> anyhow::Result<()> {
        let mut db = lyra_db::test_db::new_test_db()?;
        let track_db_id = lyra_db::fixtures::insert_track(&mut db, "Track")?;
        let folder = db
            .exec_mut(agdb::QueryBuilder::insert().nodes().count(1).query())?
            .ids()[0];
        let image = lyra_db::fixtures::insert_file_entry(&mut db, folder, "image.wv")?;
        let flac = lyra_db::fixtures::insert_file_entry(&mut db, folder, "track.flac")?;
        for (entry, codec, cut) in [
            (image, SourceCodec::WavPack, true),
            (flac, SourceCodec::Flac, false),
        ] {
            db.transaction_mut(|t| {
                lyra_db::track_sources::upsert(
                    t,
                    track_db_id,
                    entry,
                    lyra_db::track_sources::TrackSourceUpsert {
                        source_kind: if cut { "cue" } else { "embedded_tags" }.to_string(),
                        source_key: entry.0.to_string(),
                        is_primary: cut,
                        start_ms: cut.then_some(0),
                        end_ms: cut.then_some(60_000),
                        format: SourceFormat {
                            codec: Some(codec),
                            ..Default::default()
                        },
                        gain: Default::default(),
                    },
                    None,
                )
            })?;
        }
        let track = lyra_db::tracks::get_by_id(&db, track_db_id)?.expect("track");

        let candidates = candidates(&db, &track, false)?;

        assert_eq!(
            candidates
                .iter()
                .map(|candidate| candidate.entry_db_id)
                .collect::<Vec<_>>(),
            vec![flac]
        );
        Ok(())
    }

    #[cfg(unix)]
    pub(crate) fn changed_ns(version: &SourceVersion) -> i128 {
        version
            .identity
            .expect("Unix tells a file's identity")
            .changed_ns
    }

    /// Waits until the filesystem holding `dir` stamps a new file with a later change time than
    /// `after`, so a write from here on can't share its change time.
    #[cfg(unix)]
    pub(crate) fn past_change_time(dir: &Path, after: i128) -> anyhow::Result<()> {
        let probe = dir.join("probe");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            std::fs::write(&probe, b"")?;
            if changed_ns(&SourceVersion::read(String::new(), &probe)?) > after {
                return Ok(());
            }
            anyhow::ensure!(
                std::time::Instant::now() < deadline,
                "the change time never advanced"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    #[cfg(unix)]
    #[test]
    fn a_version_changes_with_any_rewrite_of_the_file() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("song.flac");
        std::fs::write(&path, b"first")?;
        let first = SourceVersion::read("source".to_string(), &path)?;
        assert_eq!(
            SourceVersion::read("source".to_string(), &path)?,
            first,
            "an untouched file keeps its version"
        );
        let modified = std::fs::metadata(&path)?.modified()?;

        past_change_time(dir.path(), changed_ns(&first))?;
        std::fs::write(&path, b"other")?;
        std::fs::File::options()
            .write(true)
            .open(&path)?
            .set_modified(modified)?;
        let rewritten = SourceVersion::read("source".to_string(), &path)?;
        let inode = |version: &SourceVersion| version.identity.map(|identity| identity.inode);
        assert_eq!(
            (rewritten.size, rewritten.modified_ns, inode(&rewritten)),
            (first.size, first.modified_ns, inode(&first)),
            "the rewrite keeps the size and modification time"
        );
        assert_ne!(rewritten, first, "the change time tells the rewrite apart");

        let replacement = dir.path().join("replacement");
        std::fs::write(&replacement, b"third")?;
        std::fs::File::options()
            .write(true)
            .open(&replacement)?
            .set_modified(modified)?;
        std::fs::rename(&replacement, &path)?;
        let replaced = SourceVersion::read("source".to_string(), &path)?;
        assert_eq!(
            (replaced.size, replaced.modified_ns),
            (first.size, first.modified_ns)
        );
        assert_ne!(
            inode(&replaced),
            inode(&rewritten),
            "another file took its place"
        );
        Ok(())
    }
}
