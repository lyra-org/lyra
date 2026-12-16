// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use agdb::DbId;
use lyra_transcode::{
    AudioCodec,
    AudioFormat,
    HlsSegmentType,
};
use std::path::PathBuf;

use super::{
    DeliveryError,
    DownloadMetadata,
    TrackAccess,
    access::require_live_principal,
    authorize_track_purpose,
    tags::DownloadTags,
};
use crate::services::{
    STATE,
    libraries::MediaRoots,
    playback_sources::{
        self as playback_source_service,
        PlaybackSource,
        SourceVersion,
    },
};

#[derive(Debug, Clone)]
pub(crate) struct ValidatedTrackSource {
    pub(crate) source_id: DbId,
    pub(crate) version: SourceVersion,
    pub(crate) track_public_id: String,
    pub(crate) input_path: String,
    pub(crate) entry_format: Option<AudioFormat>,
    pub(crate) source_codec: Option<AudioCodec>,
    pub(crate) full_path: PathBuf,
    pub(crate) start_ms: Option<u64>,
    pub(crate) end_ms: Option<u64>,
    /// The source file's format, audio properties and length, as scanned.
    pub(crate) format: lyra_db::track_sources::SourceFormat,
}

impl ValidatedTrackSource {
    /// Whether only part of the file is delivered: a CUE segment or a request's start offset. A
    /// trimmed source is never copied, since copying cuts at packet boundaries rather than at the
    /// exact sample, so it is always re-encoded.
    pub(crate) fn is_trimmed(&self) -> bool {
        self.start_ms.is_some() || self.end_ms.is_some()
    }

    /// Where in its file the source stops: its end, or the end of its file if that comes first,
    /// as for a cue sheet's track whose next one starts past the end of the file.
    fn stop_ms(&self) -> Option<u64> {
        match (self.end_ms, self.format.file_duration_ms) {
            (Some(end_ms), Some(file_ms)) => Some(end_ms.min(file_ms)),
            (end_ms, file_ms) => end_ms.or(file_ms),
        }
    }

    /// How long the source plays, from its start, or its file's, to where it stops; `None` when
    /// that is unknown or the source plays nothing.
    pub(crate) fn duration_ms(&self) -> Option<u64> {
        let start_ms = self.start_ms.unwrap_or(0);
        self.stop_ms()
            .filter(|stop_ms| *stop_ms > start_ms)
            .map(|stop_ms| stop_ms - start_ms)
    }
}

pub(crate) fn apply_request_start_offset(
    mut source: ValidatedTrackSource,
    start_offset_ms: Option<u64>,
) -> Result<ValidatedTrackSource, DeliveryError> {
    let Some(start_offset_ms) = start_offset_ms else {
        return Ok(source);
    };

    if start_offset_ms == 0 {
        return Ok(source);
    }

    let next_start_ms = source
        .start_ms
        .unwrap_or(0)
        .checked_add(start_offset_ms)
        .ok_or_else(|| DeliveryError::bad_request("start_offset_ms is too large"))?;
    if source
        .stop_ms()
        .is_some_and(|stop_ms| next_start_ms >= stop_ms)
    {
        return Err(DeliveryError::bad_request(
            "start_offset_ms exceeds the available source duration",
        ));
    }

    source.start_ms = Some(next_start_ms);
    Ok(source)
}

/// What a track's source is looked up from once the database read is over.
struct SourceLookup {
    track_public_id: String,
    tags: Option<DownloadTags>,
    /// Whether the track has any source, available or not.
    has_sources: bool,
    candidates: Vec<PlaybackSource>,
    roots: MediaRoots,
}

/// Reads the track's sources, checking `access` in the same read. The caller and their purpose
/// are checked before the track is looked up, so a refusal says nothing about whether it exists.
async fn read_source_lookup(
    track_id: &str,
    access: &TrackAccess,
    metadata: Option<DownloadMetadata>,
) -> Result<SourceLookup, DeliveryError> {
    STATE.db.read(|db| {
        let principal = match access.held() {
            Some((holder, purpose)) => {
                let principal = require_live_principal(db, holder)?;
                authorize_track_purpose(&principal, purpose)?;
                Some(principal)
            }
            None => None,
        };
        let not_found = || DeliveryError::not_found(format!("Track not found: {track_id}"));
        let track_db_id =
            lyra_db::lookup::find_node_id_by_id(db, track_id)?.ok_or_else(not_found)?;
        if let Some(principal) = &principal {
            crate::services::auth::access::require_entity_accessible(
                db,
                principal,
                track_db_id,
                not_found,
            )?;
        }
        let track = lyra_db::tracks::get_by_id(db, track_db_id)?.ok_or_else(not_found)?;

        Ok(SourceLookup {
            has_sources: !lyra_db::track_sources::get_by_track(db, track_db_id)?.is_empty(),
            candidates: playback_source_service::candidates(db, track_db_id, false)?,
            roots: MediaRoots::for_principal(db, principal.as_ref())?,
            track_public_id: track.id.clone(),
            tags: match metadata {
                None => None,
                Some(DownloadMetadata::File) => Some(DownloadTags::File),
                Some(DownloadMetadata::Track) => {
                    let viewer = crate::services::catalog::Viewer::of(db, principal)?;
                    Some(DownloadTags::track(db, &viewer, track_db_id, track)?)
                }
            },
        })
    })
}

/// The first source `roots` allow and its version; off the async threads and outside any database read,
/// since either can wait on a slow disk. A primary file nothing else stood in for is resolved
/// again to log its refusal.
async fn pick_source(
    candidates: Vec<PlaybackSource>,
    roots: MediaRoots,
) -> Result<Option<(PlaybackSource, std::io::Result<SourceVersion>)>, DeliveryError> {
    let primary = candidates.first().map(|source| source.full_path.clone());
    tokio::task::spawn_blocking(move || {
        let Some(source) = playback_source_service::first_allowed(candidates, &roots) else {
            if let Some(primary) = primary {
                let _ = roots.resolve(&primary);
            }
            return None;
        };
        let version = SourceVersion::read(source.source_id.clone(), &source.full_path);
        Some((source, version))
    })
    .await
    .map_err(|err| anyhow::anyhow!("track source task panicked: {err}").into())
}

/// Whether `source`'s packets copy into a file of `format`, read as it is written where
/// `streaming`, as [`lyra_transcode::file_copy_fits`] reads them.
pub(super) async fn file_copy_fits(
    source: &ValidatedTrackSource,
    format: AudioFormat,
    streaming: bool,
) -> Result<bool, DeliveryError> {
    read_packets(source, move |path| {
        lyra_transcode::file_copy_fits(path, format, streaming)
    })
    .await
}

/// Whether `source`'s packets copy into HLS segments of `segment_type`, as
/// [`lyra_transcode::hls_copy_fits`] reads them.
pub(super) async fn hls_copy_fits(
    source: &ValidatedTrackSource,
    segment_type: HlsSegmentType,
) -> Result<bool, DeliveryError> {
    read_packets(source, move |path| {
        lyra_transcode::hls_copy_fits(path, segment_type)
    })
    .await
}

/// What `read` tells of `source`'s file; off the async threads, since reading it can wait on a
/// slow disk. The file is to be the one `source`'s version was read from: one that can't be
/// read, or that changed before it was, is refused as delivery refuses it at the start.
async fn read_packets(
    source: &ValidatedTrackSource,
    read: impl FnOnce(&std::path::Path) -> lyra_transcode::Result<bool> + Send + 'static,
) -> Result<bool, DeliveryError> {
    let (id, path) = (
        source.version.source_public_id.clone(),
        source.full_path.clone(),
    );
    let (fits, version) = tokio::task::spawn_blocking(move || {
        let fits = read(&path);
        (fits, SourceVersion::read(id, &path))
    })
    .await
    .map_err(|err| anyhow::anyhow!("track source task panicked: {err}"))?;
    let track_id = &source.track_public_id;
    match version {
        Ok(version) if version == source.version => {}
        Ok(_) => {
            return Err(DeliveryError::gone(format!(
                "the track's file changed while it was read: {track_id}"
            )));
        }
        Err(err) => return Err(unreadable_file(track_id, &source.full_path, &err)),
    }
    match fits {
        Err(lyra_transcode::Error::ReadInput(err)) => {
            Err(unreadable_file(track_id, &source.full_path, &err))
        }
        fits => Ok(fits.map_err(|err| {
            anyhow::Error::new(err).context(format!(
                "failed to read the packets of the file of track {track_id}"
            ))
        })?),
    }
}

/// The refusal of the file of `track_id` at `path`, which `err` kept from being read, logged.
fn unreadable_file(track_id: &str, path: &std::path::Path, err: &std::io::Error) -> DeliveryError {
    tracing::warn!(
        track_id,
        path = %path.display(),
        error = %err,
        "track source file is unreadable"
    );
    file_missing(track_id)
}

fn file_missing(track_id: &str) -> DeliveryError {
    DeliveryError::gone(format!("the track's file is missing: {track_id}"))
}

/// Resolves the track's playable source, checking `access` first.
pub(crate) async fn validate_and_get_track_source(
    track_id: &str,
    access: &TrackAccess,
) -> Result<ValidatedTrackSource, DeliveryError> {
    Ok(source_with_tags(track_id, access, None).await?.0)
}

pub(super) async fn source_with_tags(
    track_id: &str,
    access: &TrackAccess,
    metadata: Option<DownloadMetadata>,
) -> Result<(ValidatedTrackSource, Option<DownloadTags>), DeliveryError> {
    let SourceLookup {
        track_public_id,
        tags,
        has_sources,
        candidates,
        roots,
    } = read_source_lookup(track_id, access, metadata).await?;

    let Some((source, version)) = pick_source(candidates, roots).await? else {
        return Err(if has_sources {
            file_missing(track_id)
        } else {
            DeliveryError::not_found(format!("Playable source not found for track: {track_id}"))
        });
    };
    let version = version.map_err(|err| unreadable_file(track_id, &source.full_path, &err))?;
    if let TrackAccess::MediaToken(token) = access
        && token.source != version
    {
        return Err(DeliveryError::gone(
            "the track's source changed since this media token was issued",
        ));
    }

    Ok((
        ValidatedTrackSource {
            source_id: source.source_db_id,
            version,
            track_public_id,
            input_path: source.input_path,
            entry_format: playback_source_service::transcoder_format(source.format),
            source_codec: source
                .format
                .codec
                .and_then(playback_source_service::transcoder_codec),
            full_path: source.full_path,
            start_ms: source.start_ms,
            end_ms: source.end_ms,
            format: source.format,
        },
        tags,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A source playing `start_ms..end_ms` of a file `file_duration_ms` long.
    fn source(
        start_ms: Option<u64>,
        end_ms: Option<u64>,
        file_duration_ms: Option<u64>,
    ) -> ValidatedTrackSource {
        ValidatedTrackSource {
            source_id: DbId(2),
            version: SourceVersion::fixed("source"),
            track_public_id: "track".to_string(),
            input_path: "track.flac".to_string(),
            entry_format: Some(AudioFormat::Flac),
            source_codec: Some(AudioCodec::Flac),
            full_path: PathBuf::from("track.flac"),
            start_ms,
            end_ms,
            format: lyra_db::track_sources::SourceFormat {
                file_duration_ms,
                ..Default::default()
            },
        }
    }

    /// The packets of a file that can't be read, or that changed since its version was read,
    /// whether or not it can be read as audio, refuse its delivery as gone, as a file that
    /// can't be read to start with does; one that is the file read but not audio fails.
    #[tokio::test]
    async fn packets_of_a_file_gone_or_changed_refuse_it_as_gone() {
        let dir = tempfile::tempdir().expect("a directory");
        let path = dir.path().join("track.flac");
        std::fs::copy(
            crate::services::transcoding::testing::assets().join("flac-16.flac"),
            &path,
        )
        .expect("a FLAC file");
        let mut read = source(None, None, None);
        read.full_path = path.clone();
        read.version =
            SourceVersion::read(read.version.source_public_id.clone(), &path).expect("its version");
        assert!(
            hls_copy_fits(&read, HlsSegmentType::FragmentedMp4)
                .await
                .expect("reads")
        );

        let mut rewritten = std::fs::read(&path).expect("the file");
        rewritten.extend([0; 16]);
        std::fs::write(&path, rewritten).expect("rewritten");
        let changed = hls_copy_fits(&read, HlsSegmentType::FragmentedMp4)
            .await
            .expect_err("the file changed");
        assert!(matches!(&changed, DeliveryError::Gone(message) if message.contains("changed")));

        // A file that isn't audio, which a version read before it was put there tells apart
        // from the one read, and one read after it doesn't.
        std::fs::write(&path, b"not audio").expect("rewritten");
        let changed = hls_copy_fits(&read, HlsSegmentType::FragmentedMp4)
            .await
            .expect_err("the file changed");
        assert!(matches!(&changed, DeliveryError::Gone(message) if message.contains("changed")));
        read.version =
            SourceVersion::read(read.version.source_public_id.clone(), &path).expect("its version");
        let unreadable = hls_copy_fits(&read, HlsSegmentType::FragmentedMp4)
            .await
            .expect_err("the file isn't audio");
        assert!(
            matches!(&unreadable, DeliveryError::Internal(error)
                if !format!("{error:#}").contains(&*dir.path().to_string_lossy())),
            "{unreadable:?}"
        );

        std::fs::remove_file(&path).expect("removed");
        let missing = hls_copy_fits(&read, HlsSegmentType::FragmentedMp4)
            .await
            .expect_err("the file is gone");
        assert!(matches!(&missing, DeliveryError::Gone(message) if message.contains("missing")));
    }

    #[test]
    fn a_source_ending_before_its_file_without_a_start_runs_from_its_start() {
        let cut = source(None, Some(20_000), Some(60_000));
        assert_eq!(cut.duration_ms(), Some(20_000));

        let offset = apply_request_start_offset(cut.clone(), Some(5_000))
            .expect("the offset is within the source");
        assert_eq!(
            (offset.start_ms, offset.end_ms),
            (Some(5_000), Some(20_000))
        );
        assert_eq!(offset.duration_ms(), Some(15_000));
        assert!(apply_request_start_offset(cut, Some(20_000)).is_err());
    }

    #[test]
    fn a_source_starting_into_its_file_without_an_end_runs_to_the_end_of_its_file() {
        let last = source(Some(40_000), None, Some(60_000));
        assert_eq!(last.duration_ms(), Some(20_000));

        let offset = apply_request_start_offset(last.clone(), Some(5_000))
            .expect("the offset is within the file");
        assert_eq!((offset.start_ms, offset.end_ms), (Some(45_000), None));
        assert_eq!(offset.duration_ms(), Some(15_000));
        assert!(apply_request_start_offset(last, Some(20_000)).is_err());
    }

    #[test]
    fn a_whole_file_runs_for_the_file() {
        let whole = source(None, None, Some(60_000));
        assert_eq!(whole.duration_ms(), Some(60_000));

        let offset = apply_request_start_offset(whole.clone(), Some(59_000))
            .expect("the offset is within the file");
        assert_eq!(offset.duration_ms(), Some(1_000));
        assert!(apply_request_start_offset(whole, Some(60_000)).is_err());
    }

    #[test]
    fn a_source_ending_past_its_file_stops_with_the_file() {
        let overlong = source(Some(1_000), Some(30_000), Some(12_000));
        assert_eq!(overlong.duration_ms(), Some(11_000));

        let offset = apply_request_start_offset(overlong.clone(), Some(10_000))
            .expect("the offset is within the file");
        assert_eq!(offset.duration_ms(), Some(1_000));
        assert!(apply_request_start_offset(overlong, Some(17_000)).is_err());

        let unprobed = source(Some(1_000), Some(30_000), None);
        assert_eq!(unprobed.duration_ms(), Some(29_000));
    }

    #[test]
    fn a_source_of_a_file_of_unknown_length_has_no_length_and_no_bound() {
        assert_eq!(source(None, None, None).duration_ms(), None);
        assert_eq!(source(Some(40_000), None, None).duration_ms(), None);

        let offset = apply_request_start_offset(source(Some(40_000), None, None), Some(5_000))
            .expect("nothing bounds the offset");
        assert_eq!(offset.start_ms, Some(45_000));
        assert_eq!(offset.duration_ms(), None);
    }
}
