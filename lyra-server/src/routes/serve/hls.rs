// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use crate::services::auth::access::TrackPurpose;
#[cfg(feature = "docgen")]
use aide::transform::TransformOperation;
use axum::{
    Router,
    routing::get,
};
use axum::{
    body::Body,
    extract::{
        Path,
        Query,
    },
    http::{
        HeaderMap,
        Method,
        Response,
        header,
    },
};
use lyra_transcode::{
    HlsFile,
    HlsSegments,
};
use serde::Deserialize;
use std::{
    fmt::Write as _,
    io::ErrorKind,
    time::Instant,
};

use crate::{
    routes::AppError,
    services::delivery::{
        HlsPlaylistOptions,
        HlsRendition,
        TrackAccess,
        require_session_access,
        resolve_hls,
    },
    services::hls::{
        codec::{
            HlsCodecProfile,
            hls_media_content_type,
            hls_segments,
        },
        progress::EncodeState,
        state::{
            HLS_JOBS,
            HLS_SESSIONS,
            HlsJobKey,
            NewHlsSession,
            generate_hls_session_id,
            hls_registry_counts,
            open_hls_session,
        },
    },
};

const HLS_PLAYLIST_VERSION_MPEGTS: u32 = 6;
const HLS_PLAYLIST_VERSION_FMP4: u32 = 7;

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct HlsQuery {
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Scoped media token returned by `POST /api/tracks/{id}/playback-url`. It fixes the codec and transcode settings, so a request with one passes none of them; only `start_offset_ms` may vary."
        )
    )]
    media_token: Option<String>,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = format!(
            "Optional ordered HLS audio codec preferences, comma-separated (for example: copy,aac or aac,flac), from: {}. {} Other codecs `/api/stream/{{track_id}}` takes are skipped; an unrecognised name or an entry naming a format, as `m4a/opus` does, fails with 400, as does a list naming no codec HLS can use for the source.",
            super::query_docs::hls_codec_names(),
            super::query_docs::HE_AAC
        ))
    )]
    codec: Option<String>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Target bitrate cap in bits per second. Applied for lossy outputs when below the source bitrate; ignored for lossless codecs or when above source."
        )
    )]
    bitrate_bps: Option<u32>,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = super::query_docs::sample_rate_hz())
    )]
    sample_rate_hz: Option<u32>,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Channel count cap; ignored when the source has no more channels.")
    )]
    channels: Option<u32>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Bit depth cap for lossless output: 16 or 24. A deeper source is re-encoded, in its own lossless codec where its audio would otherwise be segmented as it is; ignored for lossy output and when the source is no deeper."
        )
    )]
    bit_depth: Option<u32>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Prefer VBR for lossy HLS transcodes when the selected encoder supports it."
        )
    )]
    prefer_vbr: Option<bool>,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Per-request playback start offset in milliseconds.")
    )]
    start_offset_ms: Option<u64>,
}

fn sanitize_segment_name(segment: &str) -> Result<&str, AppError> {
    if segment.is_empty()
        || segment.len() > 128
        || segment.contains('/')
        || segment.contains('\\')
        || segment.contains("..")
    {
        return Err(AppError::bad_request("invalid HLS segment path"));
    }

    if !segment
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '.' | '-' | '_'))
    {
        return Err(AppError::bad_request("invalid HLS segment path"));
    }

    Ok(segment)
}

/// How many segment requests found their segment not yet ready and began waiting for it.
#[cfg(test)]
pub(crate) static SEGMENT_WAITS: std::sync::LazyLock<tokio::sync::watch::Sender<usize>> =
    std::sync::LazyLock::new(|| tokio::sync::watch::Sender::new(0));

fn hls_playlist_version(profile: HlsCodecProfile) -> u32 {
    if profile.init_segment().is_some() {
        HLS_PLAYLIST_VERSION_FMP4
    } else {
        HLS_PLAYLIST_VERSION_MPEGTS
    }
}

fn parse_hls_segment_index(segment: &str) -> Option<u64> {
    let stem = segment.strip_prefix("segment-")?;
    let digits = stem.split_once('.')?.0;
    digits.parse().ok()
}

/// The file `name` is in the session's playlist: its init segment or one of its
/// `segment_count` media segments.
fn listed_hls_segment(profile: HlsCodecProfile, name: &str, segment_count: u64) -> Option<HlsFile> {
    if profile.init_segment() == Some(name) {
        return Some(HlsFile::Init);
    }
    parse_hls_segment_index(name)
        .filter(|&index| index < segment_count && profile.segment_name(index) == name)
        .map(HlsFile::Segment)
}

fn build_hls_segment_uri(session_id: &str, segment_name: &str) -> String {
    format!("/api/stream/hls/{session_id}/{segment_name}")
}

/// The media playlist of a session's `segments`.
fn build_hls_media_playlist(
    session_id: &str,
    segments: &HlsSegments,
    profile: HlsCodecProfile,
) -> String {
    let mut playlist = String::with_capacity(256 + (segments.seconds.len() * 128));

    let _ = writeln!(playlist, "#EXTM3U");
    let _ = writeln!(playlist, "#EXT-X-VERSION:{}", hls_playlist_version(profile));
    let _ = writeln!(
        playlist,
        "#EXT-X-TARGETDURATION:{}",
        segments.target_seconds()
    );
    let _ = writeln!(playlist, "#EXT-X-MEDIA-SEQUENCE:0");
    let _ = writeln!(playlist, "#EXT-X-PLAYLIST-TYPE:VOD");
    if profile.independent_segments() {
        let _ = writeln!(playlist, "#EXT-X-INDEPENDENT-SEGMENTS");
    }

    if let Some(init_segment) = profile.init_segment() {
        let init_uri = build_hls_segment_uri(session_id, init_segment);
        let _ = writeln!(playlist, "#EXT-X-MAP:URI=\"{init_uri}\"");
    }

    for (segment_index, seconds) in segments.seconds.iter().enumerate() {
        let segment_index = segment_index as u64;
        let segment_uri = build_hls_segment_uri(session_id, &profile.segment_name(segment_index));
        let _ = writeln!(playlist, "#EXTINF:{seconds:.6},");
        let _ = writeln!(playlist, "{segment_uri}");
    }

    let _ = writeln!(playlist, "#EXT-X-ENDLIST");

    playlist
}

async fn get_hls_playlist(
    method: Method,
    headers: HeaderMap,
    Path(track_id): Path<String>,
    Query(query): Query<HlsQuery>,
) -> Result<Response<Body>, AppError> {
    let access = super::require_track_access(
        &headers,
        query.media_token.as_deref(),
        TrackPurpose::HlsPlaylist,
        &track_id,
    )
    .await?;
    let options = HlsPlaylistOptions {
        codec: query.codec,
        bitrate_bps: query.bitrate_bps,
        sample_rate_hz: query.sample_rate_hz,
        channels: query.channels,
        bit_depth: query.bit_depth,
        prefer_vbr: query.prefer_vbr,
        start_offset_ms: query.start_offset_ms,
    }
    .bound_to(&access)?;
    serve_hls_playlist_for_track(&method, &track_id, &access, options).await
}

/// Serves a track's media playlist as `GET` would. A `HEAD` request gets the same decision and
/// headers without starting a transcode or a session.
pub(crate) async fn serve_hls_playlist_for_track(
    method: &Method,
    track_id: &str,
    access: &TrackAccess,
    options: HlsPlaylistOptions,
) -> Result<Response<Body>, AppError> {
    let request_started = Instant::now();
    let HlsRendition {
        source,
        duration_ms,
        output,
    } = resolve_hls(track_id, access, options).await?;
    let profile = output.profile;
    let segments = hls_segments(output, &source, duration_ms)?;

    let session_id = generate_hls_session_id();
    if method == Method::HEAD {
        return hls_playlist_response(build_hls_media_playlist(&session_id, &segments, profile));
    }
    // The rendition ends where its playlist does, whatever length the file turns out to have.
    let job_key = HlsJobKey::new(
        source.track_public_id.clone(),
        source.version.clone(),
        source.start_ms,
        Some(source.start_ms.unwrap_or(0) + duration_ms),
        output,
    );

    let playlist_segment_count = segments.seconds.len() as u64;
    let reused_job = open_hls_session(
        &job_key,
        &source.input_path,
        NewHlsSession {
            id: session_id.clone(),
            playlist_segment_count,
            holder: access.session_holder(),
            caller: access.caller(),
        },
    )
    .await?;
    let response =
        hls_playlist_response(build_hls_media_playlist(&session_id, &segments, profile))?;

    let startup_latency_ms = request_started.elapsed().as_millis() as u64;
    let (active_jobs, active_sessions) = hls_registry_counts().await;
    tracing::info!(
        track_id,
        source_db_id = source.source_id.0,
        %session_id,
        codec = ?profile.codec,
        copy = profile.is_copy,
        rate_control = ?output.encoder.rate_control,
        sample_rate_hz = output.encoder.sample_rate_hz,
        channels = output.encoder.channels,
        bit_depth = output.encoder.bit_depth,
        duration_ms,
        playlist_segment_count,
        startup_latency_ms,
        active_jobs,
        active_sessions,
        shared_job_reused = reused_job,
        "served HLS playlist"
    );

    Ok(response)
}

fn hls_playlist_response(playlist: String) -> Result<Response<Body>, AppError> {
    Ok(Response::builder()
        .header(header::CONTENT_TYPE, "application/x-mpegurl")
        .header(header::CACHE_CONTROL, "no-cache, no-store, must-revalidate")
        .header(header::PRAGMA, "no-cache")
        .header(header::EXPIRES, "0")
        .body(Body::from(playlist))?)
}

async fn get_hls_segment(
    headers: HeaderMap,
    Path((session_id, segment_name)): Path<(String, String)>,
) -> Result<Response<Body>, AppError> {
    let segment_name = sanitize_segment_name(&segment_name)?;
    let session_gone = || AppError::not_found("HLS session not found");
    let (job_key, playlist_segment_count, holder, caller) = {
        let sessions = HLS_SESSIONS.read().await;
        let session = sessions.get(&session_id).ok_or_else(session_gone)?;
        (
            session.job_key.clone(),
            session.playlist_segment_count,
            session.holder.clone(),
            session.caller.clone(),
        )
    };
    require_session_access(&holder, job_key.track_public_id()).await?;
    let segment = listed_hls_segment(job_key.profile(), segment_name, playlist_segment_count)
        .ok_or_else(|| AppError::not_found("HLS segment not found"))?;
    let _in_use = HLS_SESSIONS
        .read()
        .await
        .get(&session_id)
        .ok_or_else(session_gone)?
        .activity
        .begin_use();

    let shutdown = crate::services::shutdown::token();
    let wait_started = Instant::now();
    let (segment_path, file) = loop {
        let (segment_dir, mut progress, request) = {
            let jobs = HLS_JOBS.read().await;
            let job = jobs.get(&job_key).ok_or_else(session_gone)?;
            (
                job.dir_path.clone(),
                job.progress.subscribe(),
                job.demand.ask(segment, &caller),
            )
        };
        #[cfg(test)]
        if !progress.borrow().ready.contains(segment) {
            SEGMENT_WAITS.send_modify(|waits| *waits += 1);
        }
        let (ready, state, source_changed) = tokio::select! {
            reached = progress.wait_for(|progress| {
                progress.ready.contains(segment) || progress.state != EncodeState::Running
            }) => {
                let reached = reached.map_err(|_| session_gone())?;
                (
                    reached.ready.contains(segment),
                    reached.state,
                    reached.source_changed,
                )
            }
            () = shutdown.cancelled() => {
                return Err(AppError::service_unavailable("server is shutting down"));
            }
        };
        // A job being torn down serves nothing, whatever it had ready: its files are going away.
        // The session waits on the job that replaced it, if one did.
        if state == EncodeState::TornDown {
            match session_job_dir(&session_id).await {
                Some(dir) if dir != segment_dir => continue,
                _ => return Err(session_gone()),
            }
        }
        if !ready {
            // The job may have been replaced, or the session ended, since the wait saw it end.
            match session_job_dir(&session_id).await {
                None => return Err(session_gone()),
                Some(dir) if dir != segment_dir => continue,
                Some(_) => {}
            }
            if source_changed {
                return Err(AppError::gone(
                    "the track's file changed during playback; request its playlist again",
                ));
            }
            tracing::warn!(
                track_public_id = %job_key.track_public_id(),
                %session_id,
                segment = segment_name,
                state = ?state,
                segment_wait_ms = wait_started.elapsed().as_millis() as u64,
                playlist_segment_count,
                "HLS transcode stopped without generating a listed segment"
            );
            return Err(
                anyhow::anyhow!("HLS transcode stopped without generating the segment").into(),
            );
        }

        // The session's credential may have been revoked during the wait.
        require_session_access(&holder, job_key.track_public_id()).await?;
        let segment_path = segment_dir.join(segment_name);
        let opened = match tokio::fs::File::open(&segment_path).await {
            Ok(file) => Some(file),
            Err(err) if err.kind() == ErrorKind::NotFound => None,
            Err(err) => return Err(err.into()),
        };
        // The job may have been torn down since the segment was ready, its directory removed or
        // still going, and the session ended or moved to the job that replaced it. Checked once
        // the file is open, so a file that opened is served only from the session's own job.
        match (session_job_dir(&session_id).await, opened) {
            (Some(dir), Some(file)) if dir == segment_dir => {
                request.served();
                break (segment_path, file);
            }
            (Some(dir), _) if dir != segment_dir => continue,
            _ => return Err(session_gone()),
        }
    };
    let segment_wait_ms = wait_started.elapsed().as_millis() as u64;
    if segment_wait_ms > 0 {
        tracing::debug!(
            track_public_id = %job_key.track_public_id(),
            %session_id,
            segment = segment_name,
            segment_wait_ms,
            "segment for HLS required wait before serving"
        );
    }
    let size = file.metadata().await?.len();
    super::open_file_response_with_cache_control(
        file,
        size,
        hls_media_content_type(&segment_path),
        &headers,
        super::NO_STORE,
    )
    .await
}

/// The directory of the job session `session_id` is on, while the session and its job are both
/// registered.
async fn session_job_dir(session_id: &str) -> Option<std::path::PathBuf> {
    let job_key = HLS_SESSIONS.read().await.get(session_id)?.job_key.clone();
    HLS_JOBS
        .read()
        .await
        .get(&job_key)
        .map(|job| job.dir_path.clone())
}

#[cfg(feature = "docgen")]
fn hls_playlist_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Create HLS playlist")
        .description(&format!(
            "Generates an HLS VOD media playlist for a finite track and returns M3U8 with segment URLs under `/api/stream/hls/{{session_id}}/...`. Requires either bearer authentication with access to the track or a scoped `media_token` from `POST /api/tracks/{{track_id}}/playback-url`. The optional `codec` query parameter takes ordered preferences among {}, defaulting to `aac`. `copy`, or the source's own codec, takes the source's audio when the source is in one of those codecs and it comes before any other of them. The source is segmented as it is only when the request names no other of those codecs and requires no audio changes; otherwise the other codec named encodes it. A CUE segment or a `start_offset_ms` is never copied, which wouldn't be sample-accurate, nor is an `he_aac` source, whose segments wouldn't each decode on their own, nor `flac` or `alac` whose file doesn't declare its packets last under a third of a second, which would be cut too far from where the playlist lists its segments, or whose first packet starts before its track does: it is re-encoded in the source's own codec, a lossy one at the source's bitrate, unless that encode would change the audio further or the encoder can't take the source's audio; the next codec named after the one taking it then encodes it, and `copy` alone fails with 400. `mp3` segments are MPEG-TS, and the others fragmented MP4, whose init segment's edit list leaves out an `aac` encoder's delay, or that of an `aac` source in MP4 segmented as it is from its start.",
            super::query_docs::hls_codec_names()
        ))
}

#[cfg(feature = "docgen")]
fn hls_segment_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Get HLS segment").description(
        "Serves a public HLS segment generated from `/api/stream/{track_id}/hls.m3u8`: the init segment or a media segment its playlist lists. The transcode pauses about five minutes past the furthest segment requested, and goes on as later ones are. A segment it has yet to complete is answered once it does: one it wouldn't reach soon, as after a seek, is transcoded next, and the transcode goes on from there, except in `he_aac` or a copy, which run up to it. The answer is 503 if the server begins shutting down first. Any other name is not found, as is every segment once the session or its transcode has been cleaned up. A listed segment the transcode stopped without completing fails with 500: one it finished without, or one past where it failed, as a transcode that completes no segment for 15 seconds, or nothing for 30 seconds as it starts, does. It fails with 410 where the track's file changed after the playlist was made and the transcode had to open it again, as after a seek; a new playlist is of the new file. The next playlist request for the track replaces a failed transcode with a new one, which the earlier sessions on it then use too.",
    )
}

pub(crate) fn hls_routes() -> Router {
    Router::new()
        .route("/{track_id}/hls.m3u8", get(get_hls_playlist))
        .route("/hls/{session_id}/{segment}", get(get_hls_segment))
}

#[cfg(feature = "docgen")]
pub(crate) fn hls_openapi_routes() -> aide::axum::ApiRouter {
    use aide::axum::routing::get_with;

    aide::axum::ApiRouter::new()
        .api_route(
            "/{track_id}/hls.m3u8",
            get_with(get_hls_playlist, hls_playlist_docs),
        )
        .api_route(
            "/hls/{session_id}/{segment}",
            get_with(get_hls_segment, hls_segment_docs),
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::delivery::decision::EncoderSettings;
    use crate::services::hls::{
        codec::{
            HLS_SEGMENT_TIME_SECONDS,
            HlsOutputConfig,
        },
        driver::test_encode::test_encode,
        progress::HlsProgress,
        state::{
            HlsJob,
            HlsJobKey,
            test_helpers::*,
        },
    };
    use axum::{
        body::to_bytes,
        extract::Path,
        http::{
            HeaderMap,
            StatusCode,
        },
        response::IntoResponse,
    };
    use lyra_transcode::AudioCodec;
    use std::time::Duration;
    use tokio::sync::watch;

    #[test]
    fn sanitize_segment_rejects_path_traversal() {
        assert!(sanitize_segment_name("../segment.ts").is_err());
        assert!(sanitize_segment_name("foo/bar.ts").is_err());
    }

    /// The segments of a rendition `duration_ms` long, each its share of the length.
    fn shares(duration_ms: u64) -> HlsSegments {
        lyra_transcode::Output::hls(
            "",
            lyra_transcode::HlsSegmentType::MpegTs,
            HLS_SEGMENT_TIME_SECONDS,
        )
        .codec(AudioCodec::Mp3)
        .hls_segments(None, None, duration_ms)
        .expect("segments")
    }

    #[test]
    fn build_hls_media_playlist_uses_vod_markers_and_public_segment_urls() {
        let profile = HlsCodecProfile::from_requested(Some(AudioCodec::Mp3)).expect("mp3 profile");
        let playlist = build_hls_media_playlist("sess", &shares(21_452), profile);

        assert!(playlist.contains("#EXT-X-VERSION:6"));
        assert!(playlist.contains("#EXT-X-PLAYLIST-TYPE:VOD"));
        assert!(playlist.contains("#EXT-X-INDEPENDENT-SEGMENTS"));
        assert!(playlist.contains("#EXT-X-ENDLIST"));
        assert!(playlist.contains("#EXTINF:3.452000,"));
        assert!(playlist.contains("/api/stream/hls/sess/segment-00000.ts"));
        assert!(!playlist.contains("?exp="));
    }

    #[test]
    fn a_tail_of_half_a_second_or_less_lengthens_the_last_segment() {
        let profile =
            HlsCodecProfile::from_requested(Some(AudioCodec::Flac)).expect("flac profile");
        let durations = |duration_ms| {
            build_hls_media_playlist("sess", &shares(duration_ms), profile)
                .lines()
                .filter_map(|line| line.strip_prefix("#EXTINF:"))
                .map(str::to_string)
                .collect::<Vec<_>>()
        };
        assert_eq!(durations(6_001), ["6.001000,"]);
        assert_eq!(durations(12_500), ["6.000000,", "6.500000,"]);
        assert_eq!(durations(12_501), ["6.000000,", "6.000000,", "0.501000,"]);
        let target = |duration_ms| {
            build_hls_media_playlist("sess", &shares(duration_ms), profile)
                .lines()
                .find_map(|line| line.strip_prefix("#EXT-X-TARGETDURATION:"))
                .map(str::to_string)
        };
        assert_eq!(target(6_000).as_deref(), Some("6"));
        // Nominal durations are rounded up.
        assert_eq!(target(6_001).as_deref(), Some("7"));
        assert_eq!(target(12_500).as_deref(), Some("7"));
    }

    #[test]
    fn a_playlist_of_copied_mp3_does_not_claim_independent_segments() {
        let copied = HlsCodecProfile::for_copy_source(AudioCodec::Mp3).expect("mp3 copy profile");
        assert!(!build_hls_media_playlist("sess", &shares(21_452), copied).contains("INDEPENDENT"));
        let encoded = HlsCodecProfile::from_requested(Some(AudioCodec::Mp3)).expect("mp3 profile");
        assert!(build_hls_media_playlist("sess", &shares(21_452), encoded).contains("INDEPENDENT"));
    }

    #[test]
    fn build_hls_media_playlist_uses_init_map_for_fmp4_profiles() {
        for codec in [AudioCodec::Aac, AudioCodec::Alac] {
            let profile = HlsCodecProfile::from_requested(Some(codec)).expect("profile");
            let playlist = build_hls_media_playlist("sess", &shares(21_452), profile);

            assert!(playlist.contains("#EXT-X-VERSION:7"), "{codec:?}");
            assert!(
                playlist.contains("#EXT-X-MAP:URI=\"/api/stream/hls/sess/init.mp4\""),
                "{codec:?}"
            );
            assert!(
                playlist.contains("/api/stream/hls/sess/segment-00000.m4s"),
                "{codec:?}"
            );
            assert!(!playlist.contains("?exp="), "{codec:?}");
        }
    }

    #[test]
    fn only_the_playlists_segment_names_are_listed() {
        let flac = HlsCodecProfile::from_requested(Some(AudioCodec::Flac)).expect("flac profile");
        assert_eq!(listed_hls_segment(flac, "init.mp4", 2), Some(HlsFile::Init));
        assert_eq!(
            listed_hls_segment(flac, "segment-00000.m4s", 2),
            Some(HlsFile::Segment(0))
        );
        assert_eq!(
            listed_hls_segment(flac, "segment-00001.m4s", 2),
            Some(HlsFile::Segment(1))
        );
        for unlisted in [
            "segment-00002.m4s",
            "segment-00000.m4s.tmp",
            "segment-0.m4s",
            "segment-00000.ts",
            "index.m3u8",
        ] {
            assert_eq!(listed_hls_segment(flac, unlisted, 2), None, "{unlisted}");
        }

        let mp3 = HlsCodecProfile::from_requested(Some(AudioCodec::Mp3)).expect("mp3 profile");
        assert_eq!(
            listed_hls_segment(mp3, "segment-00000.ts", 1),
            Some(HlsFile::Segment(0))
        );
        assert_eq!(listed_hls_segment(mp3, "init.mp4", 1), None);
    }

    fn flac_job_key(session_id: &str) -> HlsJobKey {
        let profile =
            HlsCodecProfile::from_requested(Some(AudioCodec::Flac)).expect("flac profile");
        HlsJobKey::new(
            format!("track-{session_id}"),
            crate::services::playback_sources::SourceVersion::fixed("source-pub-9993"),
            None,
            None,
            HlsOutputConfig {
                profile,
                encoder: EncoderSettings::default(),
            },
        )
    }

    /// A fresh directory for a test job, holding `files`.
    async fn job_dir(prefix: &str, files: &[(&str, &[u8])]) -> std::path::PathBuf {
        let dir = unique_test_dir(prefix);
        tokio::fs::create_dir_all(&dir)
            .await
            .expect("test dir created");
        for (name, bytes) in files {
            tokio::fs::write(dir.join(name), bytes)
                .await
                .expect("file written");
        }
        dir
    }

    /// Registers `job` under a public session `session_id` with `segment_count` FLAC segments,
    /// returning the job's progress.
    async fn insert_flac_session(
        session_id: &str,
        mut job: HlsJob,
        segment_count: u64,
    ) -> watch::Sender<HlsProgress> {
        let job_key = flac_job_key(session_id);
        job.session_ids.insert(session_id.to_string());
        let progress = job.progress.clone();
        HLS_JOBS.write().await.insert(job_key.clone(), job);
        HLS_SESSIONS
            .write()
            .await
            .insert(session_id.to_string(), test_session(job_key, segment_count));
        progress
    }

    async fn request_segment(session_id: &str, segment: &str) -> Result<Response<Body>, AppError> {
        get_hls_segment(
            HeaderMap::new(),
            Path((session_id.to_string(), segment.to_string())),
        )
        .await
    }

    async fn status_of(response: Result<Response<Body>, AppError>) -> StatusCode {
        match response {
            Ok(response) => response.status(),
            Err(err) => err.into_response().status(),
        }
    }

    async fn body_of(response: Result<Response<Body>, AppError>) -> Vec<u8> {
        let Ok(response) = response else {
            panic!("the segment was not served");
        };
        assert_eq!(response.status(), StatusCode::OK);
        to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body read")
            .to_vec()
    }

    /// Requests `segment` of `session_id` in a task of its own, returning once the request is
    /// waiting for the segment.
    async fn waiting_request(
        session_id: &str,
        segment: &str,
    ) -> tokio::task::JoinHandle<Result<Response<Body>, AppError>> {
        let mut waits = SEGMENT_WAITS.subscribe();
        let seen = *waits.borrow_and_update();
        let request = tokio::spawn(request_segment_owned(
            session_id.to_string(),
            segment.to_string(),
        ));
        tokio::time::timeout(
            Duration::from_secs(60),
            waits.wait_for(|waits| *waits > seen),
        )
        .await
        .expect("the request waited for the segment")
        .expect("the waits are counted");
        request
    }

    async fn request_segment_owned(
        session_id: String,
        segment: String,
    ) -> Result<Response<Body>, AppError> {
        request_segment(&session_id, &segment).await
    }

    async fn reset() -> crate::services::testing::RuntimeTestGuard {
        let guard = crate::services::testing::runtime_test_lock().await;
        crate::services::shutdown::reset();
        reset_hls_state_for_test().await;
        guard
    }

    #[tokio::test]
    async fn get_hls_segment_allows_public_session_without_auth_header() {
        let _guard = reset().await;
        let dir = job_dir(
            "lyra-hls-public-segment-test",
            &[("segment-00001.m4s", b"public-bytes")],
        )
        .await;
        let progress = insert_flac_session("public-session", build_test_job(dir), 2).await;
        progress.send_modify(|progress| progress.ready.mark_ready(HlsFile::Segment(1)));

        let body = body_of(request_segment("public-session", "segment-00001.m4s").await).await;
        assert_eq!(&body[..], b"public-bytes");

        reset_hls_state_for_test().await;
    }

    /// A segment far ahead of the encode, as a seek asks for, waits for the encode to reach it
    /// rather than failing, and the session it waits on is kept in use meanwhile.
    #[tokio::test]
    async fn a_segment_ahead_of_the_encode_is_served_once_ready() {
        let _guard = reset().await;
        let dir = job_dir("lyra-hls-ahead-segment-test", &[]).await;
        let progress = insert_flac_session("ahead-session", build_test_job(dir.clone()), 40).await;
        progress.send_modify(|progress| progress.ready.mark_ready(HlsFile::Segment(0)));

        let request = waiting_request("ahead-session", "segment-00030.m4s").await;
        let far_future = std::time::Instant::now() + Duration::from_secs(24 * 60 * 60);
        crate::services::hls::state::detach_stale_hls_sessions(far_future, Duration::ZERO).await;
        assert!(
            HLS_SESSIONS.read().await.contains_key("ahead-session"),
            "a session with a waiting request was cleaned up"
        );

        for index in 1..30 {
            progress.send_modify(|progress| progress.ready.mark_ready(HlsFile::Segment(index)));
        }
        assert!(
            !request.is_finished(),
            "served before the segment was ready"
        );
        tokio::fs::write(dir.join("segment-00030.m4s"), b"thirtieth")
            .await
            .expect("segment written");
        progress.send_modify(|progress| progress.ready.mark_ready(HlsFile::Segment(30)));

        let body = body_of(request.await.expect("request ended")).await;
        assert_eq!(&body[..], b"thirtieth");

        reset_hls_state_for_test().await;
    }

    /// A waiting request has no time limit of its own: it waits as long as the encode, which its
    /// driver stops once it stalls, takes to reach the segment.
    #[tokio::test(start_paused = true)]
    async fn a_waiting_request_outlasts_any_fixed_timeout() {
        let _guard = reset().await;
        let dir = job_dir("lyra-hls-long-wait-test", &[]).await;
        let progress = insert_flac_session("long-wait", build_test_job(dir.clone()), 2).await;
        let waits = *SEGMENT_WAITS.borrow();

        let mut request = Box::pin(request_segment_owned(
            "long-wait".to_string(),
            "segment-00001.m4s".to_string(),
        ));
        assert!(futures::poll!(&mut request).is_pending());
        assert_eq!(*SEGMENT_WAITS.borrow(), waits + 1, "the request waits");
        for waited in [2, 10, 60] {
            tokio::time::advance(Duration::from_secs(waited)).await;
            assert!(
                futures::poll!(&mut request).is_pending(),
                "after {waited} s"
            );
        }

        tokio::fs::write(dir.join("segment-00001.m4s"), b"second")
            .await
            .expect("segment written");
        progress.send_modify(|progress| progress.ready.mark_ready(HlsFile::Segment(1)));
        let body = body_of(request.await).await;
        assert_eq!(&body[..], b"second");

        reset_hls_state_for_test().await;
    }

    /// A request waiting when the server begins shutting down is answered at once, rather than
    /// holding its connection through the drain.
    #[tokio::test]
    async fn a_waiting_request_is_answered_when_the_server_shuts_down() {
        let _guard = reset().await;
        let dir = job_dir("lyra-hls-shutdown-wait-test", &[]).await;
        insert_flac_session("shutdown-wait", build_test_job(dir), 2).await;

        let request = waiting_request("shutdown-wait", "segment-00001.m4s").await;
        crate::services::shutdown::cancel();
        assert_eq!(
            status_of(request.await.expect("request ended")).await,
            StatusCode::SERVICE_UNAVAILABLE
        );

        crate::services::shutdown::reset();
        reset_hls_state_for_test().await;
    }

    #[tokio::test]
    async fn an_init_segment_is_served_once_ready() {
        let _guard = reset().await;
        let dir = job_dir("lyra-hls-init-segment-test", &[("init.mp4", b"")]).await;
        let progress = insert_flac_session("init-session", build_test_job(dir.clone()), 1).await;

        let request = waiting_request("init-session", "init.mp4").await;
        tokio::fs::write(dir.join("init.mp4"), b"init-bytes")
            .await
            .expect("init segment written");
        progress.send_modify(|progress| progress.ready.mark_ready(HlsFile::Init));

        let body = body_of(request.await.expect("request ended")).await;
        assert_eq!(&body[..], b"init-bytes");

        reset_hls_state_for_test().await;
    }

    /// A request whose client goes away stops using the session.
    #[tokio::test]
    async fn a_dropped_request_releases_its_session() {
        let _guard = reset().await;
        let dir = job_dir("lyra-hls-dropped-request-test", &[]).await;
        insert_flac_session("dropped-session", build_test_job(dir), 2).await;

        let request = waiting_request("dropped-session", "segment-00001.m4s").await;
        request.abort();
        assert!(request.await.expect_err("aborted").is_cancelled());
        let far_future = std::time::Instant::now() + Duration::from_secs(24 * 60 * 60);
        crate::services::hls::state::detach_stale_hls_sessions(far_future, Duration::ZERO).await;
        assert!(!HLS_SESSIONS.read().await.contains_key("dropped-session"));

        reset_hls_state_for_test().await;
    }

    #[tokio::test]
    async fn get_hls_segment_refuses_names_the_playlist_does_not_list() {
        let _guard = reset().await;
        let names = ["segment-00000.m4s.tmp", "segment-00001.m4s", "index.m3u8"];
        let files = names.map(|name| (name, b"bytes".as_slice()));
        let dir = job_dir("lyra-hls-unlisted-segment-test", &files).await;
        let progress = insert_flac_session("unlisted-session", build_test_job(dir), 1).await;
        progress.send_modify(|progress| progress.ready.mark_ready(HlsFile::Segment(1)));

        for name in names {
            assert_eq!(
                status_of(request_segment("unlisted-session", name).await).await,
                StatusCode::NOT_FOUND,
                "{name}"
            );
        }

        reset_hls_state_for_test().await;
    }

    /// A listed segment an ended encode never completed fails, while those it did complete are
    /// still served.
    #[tokio::test]
    async fn a_segment_the_encode_ended_without_fails() {
        for end in [EncodeState::Finished, EncodeState::Failed] {
            let _guard = reset().await;
            let dir = job_dir(
                "lyra-hls-ended-encode-test",
                &[("segment-00000.m4s", b"first")],
            )
            .await;
            let progress = insert_flac_session("ended-session", build_test_job(dir), 2).await;
            progress.send_modify(|progress| progress.ready.mark_ready(HlsFile::Segment(0)));

            let request = waiting_request("ended-session", "segment-00001.m4s").await;
            progress.send_modify(|progress| progress.state = end);
            assert_eq!(
                status_of(request.await.expect("request ended")).await,
                StatusCode::INTERNAL_SERVER_ERROR,
                "{end:?}"
            );
            let body = body_of(request_segment("ended-session", "segment-00000.m4s").await).await;
            assert_eq!(&body[..], b"first", "{end:?}");

            reset_hls_state_for_test().await;
        }
    }

    /// A request waiting on an encode that fails learns of it from the job's driver.
    #[tokio::test]
    async fn a_failing_encode_fails_the_requests_waiting_on_it() {
        let _guard = reset().await;
        let dir = job_dir("lyra-hls-failing-encode-test", &[]).await;
        let (encode, control) = test_encode();
        let (permit, mut released) = tokio::sync::oneshot::channel::<()>();
        control.hold_until_exit(permit);
        insert_flac_session("failing-session", build_driven_test_job(dir, encode), 2).await;

        let request = waiting_request("failing-session", "segment-00000.m4s").await;
        control.finish(Err("broken input".to_string()));
        assert_eq!(
            status_of(request.await.expect("request ended")).await,
            StatusCode::INTERNAL_SERVER_ERROR
        );
        assert!(matches!(
            released.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Closed)
        ));

        reset_hls_state_for_test().await;
    }

    /// A request waiting on a job that is torn down, as a removed track's is, isn't found.
    #[tokio::test]
    async fn a_torn_down_job_leaves_its_waiting_requests_not_found() {
        let _guard = reset().await;
        crate::services::testing::init_default_test_state().expect("init test state");
        let dir = job_dir("lyra-hls-torn-down-test", &[]).await;
        let (encode, control) = test_encode();
        insert_flac_session(
            "torn-down-session",
            build_driven_test_job(dir.clone(), encode),
            2,
        )
        .await;

        let request = waiting_request("torn-down-session", "segment-00000.m4s").await;
        crate::services::STATE
            .db
            .read(|db| crate::services::hls::state::teardown_hls_jobs_of_removed_tracks(db));
        assert_eq!(
            status_of(request.await.expect("request ended")).await,
            StatusCode::NOT_FOUND
        );
        // Waits for the teardown's task to stop the job.
        reset_hls_state_for_test().await;
        assert!(*control.aborted().borrow(), "the encode was stopped");
        assert!(!dir.exists());
    }

    /// A job being torn down serves nothing, even a segment it had ready whose file is still
    /// there.
    #[tokio::test]
    async fn a_torn_down_job_serves_nothing_it_had_ready() {
        let _guard = reset().await;
        let dir = job_dir(
            "lyra-hls-torn-down-ready-test",
            &[("segment-00000.m4s", b"first")],
        )
        .await;
        let progress = insert_flac_session("torn-down-ready", build_test_job(dir), 2).await;
        progress.send_modify(|progress| {
            progress.ready.mark_ready(HlsFile::Segment(0));
            progress.state = EncodeState::TornDown;
        });

        assert_eq!(
            status_of(request_segment("torn-down-ready", "segment-00000.m4s").await).await,
            StatusCode::NOT_FOUND
        );

        reset_hls_state_for_test().await;
    }

    /// A segment marked ready whose file is gone by the time it is opened, as a teardown
    /// removing it under the request leaves it, isn't found.
    #[tokio::test]
    async fn a_ready_segment_removed_before_it_opens_is_not_found() {
        let _guard = reset().await;
        let dir = job_dir("lyra-hls-removed-segment-test", &[]).await;
        let progress = insert_flac_session("removed-session", build_test_job(dir), 2).await;
        progress.send_modify(|progress| progress.ready.mark_ready(HlsFile::Segment(0)));

        assert_eq!(
            status_of(request_segment("removed-session", "segment-00000.m4s").await).await,
            StatusCode::NOT_FOUND
        );

        reset_hls_state_for_test().await;
    }

    /// A waiting request that sees its job fail fails, and one that sees the failed job already
    /// torn down isn't found, whichever came first.
    #[tokio::test]
    async fn a_waiting_request_answers_by_whether_it_saw_the_failure_or_the_teardown() {
        let _guard = reset().await;
        let dir = job_dir("lyra-hls-failure-order-test", &[]).await;
        let progress = insert_flac_session("failure-order", build_test_job(dir), 2).await;

        let saw_failure = waiting_request("failure-order", "segment-00001.m4s").await;
        progress.send_modify(|progress| progress.state = EncodeState::Failed);
        assert_eq!(
            status_of(saw_failure.await.expect("request ended")).await,
            StatusCode::INTERNAL_SERVER_ERROR
        );

        progress.send_modify(|progress| progress.state = EncodeState::Running);
        let saw_teardown = waiting_request("failure-order", "segment-00001.m4s").await;
        progress.send_modify(|progress| progress.state = EncodeState::Failed);
        progress.send_modify(|progress| progress.state = EncodeState::TornDown);
        assert_eq!(
            status_of(saw_teardown.await.expect("request ended")).await,
            StatusCode::NOT_FOUND
        );

        reset_hls_state_for_test().await;
    }

    /// A request in flight on a failed job fails; once a new playlist replaces the job, the
    /// session's next request waits on the new one and is served.
    #[tokio::test]
    async fn a_session_on_a_replaced_job_is_served_by_its_replacement() {
        let _guard = reset().await;
        crate::services::testing::init_default_test_state().expect("init test state");
        let old_dir = job_dir("lyra-hls-replaced-old-test", &[]).await;
        let new_dir = job_dir("lyra-hls-replaced-new-test", &[]).await;
        let job_key = flac_job_key("replaced-session");
        insert_test_source(&job_key).await;
        let old = insert_flac_session("replaced-session", build_test_job(old_dir.clone()), 2).await;

        let in_flight = waiting_request("replaced-session", "segment-00001.m4s").await;
        old.send_modify(|progress| progress.state = EncodeState::Failed);
        assert_eq!(
            status_of(in_flight.await.expect("request ended")).await,
            StatusCode::INTERNAL_SERVER_ERROR
        );

        let replacement = build_test_job(new_dir.clone());
        let new = replacement.progress.clone();
        replace_with_test_job(&job_key, replacement, "new-playlist").await;
        assert_eq!(old.borrow().state, EncodeState::TornDown);
        assert!(!old_dir.exists());

        let next = waiting_request("replaced-session", "segment-00001.m4s").await;
        tokio::fs::write(new_dir.join("segment-00001.m4s"), b"second")
            .await
            .expect("segment written");
        new.send_modify(|progress| progress.ready.mark_ready(HlsFile::Segment(1)));
        let body = body_of(next.await.expect("request ended")).await;
        assert_eq!(&body[..], b"second");

        reset_hls_state_for_test().await;
    }

    /// A request waiting on a job that fails and is replaced before the request sees it fail
    /// waits on the replacement its session moved to.
    #[tokio::test]
    async fn a_request_waiting_on_a_replaced_job_waits_on_its_replacement() {
        let _guard = reset().await;
        crate::services::testing::init_default_test_state().expect("init test state");
        let old_dir = job_dir("lyra-hls-moved-old-test", &[]).await;
        let new_dir = job_dir("lyra-hls-moved-new-test", &[]).await;
        let job_key = flac_job_key("moved-session");
        insert_test_source(&job_key).await;
        let old = insert_flac_session("moved-session", build_test_job(old_dir), 2).await;

        let mut request = Box::pin(request_segment_owned(
            "moved-session".to_string(),
            "segment-00001.m4s".to_string(),
        ));
        assert!(futures::poll!(&mut request).is_pending());
        old.send_modify(|progress| progress.state = EncodeState::Failed);
        let replacement = build_test_job(new_dir.clone());
        let new = replacement.progress.clone();
        replace_with_test_job(&job_key, replacement, "new-playlist").await;
        assert_eq!(old.borrow().state, EncodeState::TornDown);

        tokio::fs::write(new_dir.join("segment-00001.m4s"), b"second")
            .await
            .expect("segment written");
        new.send_modify(|progress| progress.ready.mark_ready(HlsFile::Segment(1)));
        let body = body_of(request.await).await;
        assert_eq!(&body[..], b"second");

        reset_hls_state_for_test().await;
    }

    /// A request that found its segment ready on a job replaced before it opened the file, which
    /// the replacement's teardown of the job removed, is served by the replacement its session
    /// moved to.
    #[tokio::test]
    async fn a_ready_segment_whose_job_was_replaced_before_it_opened_is_served_by_the_replacement()
    {
        use crate::services::hls::state::teardown_hls_jobs;

        let _guard = reset().await;
        let old_dir = job_dir("lyra-hls-replaced-ready-old-test", &[]).await;
        let new_dir = job_dir("lyra-hls-replaced-ready-new-test", &[]).await;
        let job_key = flac_job_key("replaced-ready");
        let old = insert_flac_session("replaced-ready", build_test_job(old_dir.clone()), 2).await;

        let mut request = Box::pin(request_segment_owned(
            "replaced-ready".to_string(),
            "segment-00001.m4s".to_string(),
        ));
        assert!(futures::poll!(&mut request).is_pending());
        // Held so the request, past the wait, can't see where its session is until the job has
        // been replaced.
        let sessions = HLS_SESSIONS.write().await;
        old.send_modify(|progress| progress.ready.mark_ready(HlsFile::Segment(1)));
        assert!(futures::poll!(&mut request).is_pending());

        old.send_modify(|progress| progress.state = EncodeState::Failed);
        let replacement = build_test_job(new_dir.clone());
        let new = replacement.progress.clone();
        let replaced = HLS_JOBS
            .write()
            .await
            .insert(job_key, replacement)
            .expect("the old job");
        teardown_hls_jobs([replaced]).await;
        assert!(!old_dir.exists());
        drop(sessions);

        tokio::fs::write(new_dir.join("segment-00001.m4s"), b"second")
            .await
            .expect("segment written");
        new.send_modify(|progress| progress.ready.mark_ready(HlsFile::Segment(1)));
        let body = body_of(request.await).await;
        assert_eq!(&body[..], b"second");

        reset_hls_state_for_test().await;
    }

    /// A request on a job replaced after the request saw `old` reach `reached`, whose file of
    /// the segment, if it had one, is still there, is served by the replacement its session moved
    /// to, never by the replaced job.
    async fn assert_served_by_replacement(session_id: &str, reached: fn(&mut HlsProgress)) {
        let old_dir = job_dir(
            "lyra-hls-superseded-old-test",
            &[("segment-00001.m4s", b"stale")],
        )
        .await;
        let new_dir = job_dir("lyra-hls-superseded-new-test", &[]).await;
        let job_key = flac_job_key(session_id);
        let old = insert_flac_session(session_id, build_test_job(old_dir.clone()), 2).await;

        let mut request = Box::pin(request_segment_owned(
            session_id.to_string(),
            "segment-00001.m4s".to_string(),
        ));
        assert!(futures::poll!(&mut request).is_pending());
        // Held so the request, past the wait, can't see where its session is until the job has
        // been replaced.
        let sessions = HLS_SESSIONS.write().await;
        old.send_modify(reached);
        assert!(futures::poll!(&mut request).is_pending());

        let mut replacement = build_test_job(new_dir.clone());
        replacement.session_ids.insert(session_id.to_string());
        let new = replacement.progress.clone();
        let replaced = HLS_JOBS
            .write()
            .await
            .insert(job_key, replacement)
            .expect("the old job");
        drop(sessions);

        tokio::fs::write(new_dir.join("segment-00001.m4s"), b"second")
            .await
            .expect("segment written");
        new.send_modify(|progress| progress.ready.mark_ready(HlsFile::Segment(1)));
        let body = body_of(request.await).await;
        assert_eq!(&body[..], b"second");
        assert!(old_dir.exists(), "the replaced job's file stayed");

        drop(replaced);
        let _ = tokio::fs::remove_dir_all(old_dir).await;
        reset_hls_state_for_test().await;
    }

    /// A request that opened its segment's file on a job replaced meanwhile serves the
    /// replacement's.
    #[tokio::test]
    async fn a_ready_segment_of_a_replaced_job_is_not_served_from_it() {
        let _guard = reset().await;
        assert_served_by_replacement("superseded-ready", |progress| {
            progress.ready.mark_ready(HlsFile::Segment(1));
            progress.state = EncodeState::Failed;
        })
        .await;
    }

    /// A request that saw its job fail without the segment waits on the job that replaced it
    /// rather than failing.
    #[tokio::test]
    async fn a_request_that_saw_its_job_fail_waits_on_its_replacement() {
        let _guard = reset().await;
        assert_served_by_replacement("superseded-failed", |progress| {
            progress.state = EncodeState::Failed;
        })
        .await;
    }
}
