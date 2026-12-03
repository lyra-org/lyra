// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use agdb::DbId;
use lyra_ffmpeg::{
    AudioCodec,
    AudioFormat,
};
use std::path::PathBuf;

use super::{
    DeliveryError,
    TrackAccess,
    access::require_live_principal,
    authorize_track_purpose,
    probe::{
        OwnEncodeProbes,
        probe_own_encodes,
    },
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
    pub(crate) source_public_id: String,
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
    /// What the encoder takes of the source's own-codec encodes, once [`deliverable_source`]
    /// probed them; until then, none, and a delivery doesn't re-encode the source in its own lossy
    /// codec.
    pub(crate) own_encodes: OwnEncodeProbes,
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

/// `source` as a delivery reads it: with the request's start offset applied, and its own-codec
/// encodes probed.
pub(crate) async fn deliverable_source(
    source: ValidatedTrackSource,
    start_offset_ms: Option<u64>,
) -> Result<ValidatedTrackSource, DeliveryError> {
    probe_own_encodes(apply_request_start_offset(source, start_offset_ms)?).await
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
    track: lyra_db::Track,
    /// Whether the track has any source, available or not.
    has_sources: bool,
    candidates: Vec<PlaybackSource>,
    roots: MediaRoots,
}

/// Reads the track's sources, checking `access` under the same guard. The caller and their purpose
/// are checked before the track is looked up, so a refusal says nothing about whether it exists.
async fn read_source_lookup(
    track_id: &str,
    access: &TrackAccess,
) -> Result<SourceLookup, DeliveryError> {
    let db = &*STATE.db.read().await;
    let principal = match access.held() {
        Some((holder, purpose)) => {
            let principal = require_live_principal(db, holder)?;
            authorize_track_purpose(&principal, purpose)?;
            Some(principal)
        }
        None => None,
    };
    let not_found = || DeliveryError::not_found(format!("Track not found: {track_id}"));
    let track_db_id = lyra_db::lookup::find_node_id_by_id(db, track_id)?.ok_or_else(not_found)?;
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
        candidates: playback_source_service::candidates(db, &track, false)?,
        roots: MediaRoots::for_principal(db, principal.as_ref())?,
        track,
    })
}

/// The first source `roots` allow and its version; off the async threads and the database guard,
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

/// Resolves the track's playable source, checking `access` first.
pub(crate) async fn validate_and_get_track_source(
    track_id: &str,
    access: &TrackAccess,
) -> Result<ValidatedTrackSource, DeliveryError> {
    let SourceLookup {
        track,
        has_sources,
        candidates,
        roots,
    } = read_source_lookup(track_id, access).await?;

    let file_missing = || DeliveryError::gone(format!("the track's file is missing: {track_id}"));
    let Some((source, version)) = pick_source(candidates, roots).await? else {
        return Err(if has_sources {
            file_missing()
        } else {
            DeliveryError::not_found(format!("Playable source not found for track: {track_id}"))
        });
    };
    let source_public_id = source.source_id;
    let version = version.map_err(|err| {
        tracing::warn!(
            track_id,
            path = %source.full_path.display(),
            error = %err,
            "track source file is unreadable"
        );
        file_missing()
    })?;
    if let TrackAccess::MediaToken(token) = access
        && token.source != version
    {
        return Err(DeliveryError::gone(
            "the track's source changed since this media token was issued",
        ));
    }

    Ok(ValidatedTrackSource {
        source_id: source.source_db_id,
        source_public_id,
        version,
        track_public_id: track.id.clone(),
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
        own_encodes: OwnEncodeProbes::default(),
    })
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
            source_public_id: "source".to_string(),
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
            own_encodes: Default::default(),
        }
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

    #[test]
    fn an_end_bounds_a_source_before_its_file_length_does() {
        let cut = source(Some(1_000), Some(5_000), Some(60_000));
        assert_eq!(cut.duration_ms(), Some(4_000));
        assert!(apply_request_start_offset(cut, Some(4_000)).is_err());
    }
}
