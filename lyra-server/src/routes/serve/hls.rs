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
use lyra_transcode::HlsSegments;
use serde::Deserialize;
use std::{
    fmt::Write as _,
    io::ErrorKind,
    path::Path as FsPath,
    sync::atomic::{
        AtomicBool,
        Ordering,
    },
    time::{
        Duration,
        Instant,
    },
};
use tokio::time::sleep;

use crate::{
    routes::AppError,
    services::STATE,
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
        state::{
            HLS_JOBS,
            HLS_SESSIONS,
            HlsJobKey,
            attach_session_to_job,
            generate_hls_session_id,
            get_or_create_hls_job,
            hls_registry_counts,
        },
    },
};

use super::file_response;

const HLS_SEGMENT_WAIT_TIMEOUT: Duration = Duration::from_secs(2);
const HLS_INITIAL_SEGMENT_WAIT_TIMEOUT: Duration = Duration::from_secs(10);
const HLS_FILE_POLL_INTERVAL: Duration = Duration::from_millis(50);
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
            "Optional ordered HLS audio codec preferences, comma-separated (for example: copy,aac or aac,flac), from: {}. {} Other codec names `/api/stream/{{track_id}}` takes are skipped; an unrecognised name fails with 400, as does a list naming no codec HLS can use for the source.",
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

#[derive(Debug, PartialEq, Eq)]
enum SegmentWait {
    Ready,
    /// The transcode stopped without writing the file.
    TranscodeStopped,
    TimedOut,
}

/// How many times a wait for a segment found it missing.
#[cfg(test)]
static SEGMENT_MISSES: std::sync::LazyLock<tokio::sync::watch::Sender<usize>> =
    std::sync::LazyLock::new(|| tokio::sync::watch::Sender::new(0));

async fn wait_for_generated_segment(
    segment_path: &FsPath,
    timeout: Duration,
    transcode_stopped: &AtomicBool,
) -> Result<SegmentWait, std::io::Error> {
    let deadline = Instant::now() + timeout;
    loop {
        let stopped = transcode_stopped.load(Ordering::Acquire);
        match tokio::fs::metadata(segment_path).await {
            Ok(metadata) if metadata.is_file() => return Ok(SegmentWait::Ready),
            Ok(_) => {}
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => return Err(err),
        }

        if stopped {
            return Ok(SegmentWait::TranscodeStopped);
        }
        if Instant::now() >= deadline {
            return Ok(SegmentWait::TimedOut);
        }

        #[cfg(test)]
        SEGMENT_MISSES.send_modify(|misses| *misses += 1);
        sleep(HLS_FILE_POLL_INTERVAL).await;
    }
}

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

/// Whether `segment` is a name the session's playlist lists: its init segment or one of its
/// `segment_count` media segments.
fn is_listed_hls_segment(profile: HlsCodecProfile, segment: &str, segment_count: u64) -> bool {
    profile.init_segment() == Some(segment)
        || parse_hls_segment_index(segment)
            .is_some_and(|index| index < segment_count && profile.segment_name(index) == segment)
}

fn is_initial_hls_segment(segment: &str) -> bool {
    segment == "init.mp4" || matches!(parse_hls_segment_index(segment), Some(0))
}

fn hls_segment_wait_timeout(segment: &str) -> Duration {
    if is_initial_hls_segment(segment) {
        HLS_INITIAL_SEGMENT_WAIT_TIMEOUT
    } else {
        HLS_SEGMENT_WAIT_TIMEOUT
    }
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

    let reused_job = get_or_create_hls_job(&job_key, &source.input_path).await?;
    let playlist_segment_count = segments.seconds.len() as u64;
    {
        let db = STATE.db.read().await;
        if lyra_db::lookup::find_node_id_by_id(&*db, &source.track_public_id)?.is_none()
            || lyra_db::lookup::find_node_id_by_id(&*db, &source.source_public_id)?.is_none()
        {
            return Err(AppError::not_found("track source no longer exists"));
        }
        attach_session_to_job(
            &session_id,
            playlist_segment_count,
            job_key,
            access.session_holder(),
        )
        .await?;
    }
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
        rate_control = ?output.rate_control,
        sample_rate_hz = output.sample_rate_hz,
        channels = output.channels,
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
    Path((session_id, segment)): Path<(String, String)>,
) -> Result<Response<Body>, AppError> {
    let segment = sanitize_segment_name(&segment)?;
    let (job_key, playlist_segment_count, holder) = {
        let sessions = HLS_SESSIONS.read().await;
        let session = sessions
            .get(&session_id)
            .ok_or_else(|| AppError::not_found("HLS session not found"))?;
        (
            session.job_key.clone(),
            session.playlist_segment_count,
            session.holder.clone(),
        )
    };
    require_session_access(&holder, job_key.track_public_id()).await?;
    if !is_listed_hls_segment(job_key.profile(), segment, playlist_segment_count) {
        return Err(AppError::not_found("HLS segment not found"));
    }
    HLS_SESSIONS
        .write()
        .await
        .get_mut(&session_id)
        .ok_or_else(|| AppError::not_found("HLS session not found"))?
        .last_access = Instant::now();

    let (segment_dir, transcode_stopped) = {
        let jobs = HLS_JOBS.read().await;
        let job = jobs
            .get(&job_key)
            .ok_or_else(|| AppError::not_found("HLS session not found"))?;
        (job.dir_path.clone(), job.transcode_stopped.clone())
    };

    let segment_path = segment_dir.join(segment);
    let segment_wait_started = Instant::now();
    let segment_wait = wait_for_generated_segment(
        &segment_path,
        hls_segment_wait_timeout(segment),
        &transcode_stopped,
    )
    .await?;
    let segment_wait_ms = segment_wait_started.elapsed().as_millis() as u64;
    if segment_wait == SegmentWait::TranscodeStopped {
        let job_replaced = HLS_JOBS
            .read()
            .await
            .get(&job_key)
            .is_none_or(|job| job.dir_path != segment_dir);
        if job_replaced {
            return Err(AppError::not_found("HLS session not found"));
        }
        tracing::warn!(
            track_public_id = %job_key.track_public_id(),
            %session_id,
            segment,
            playlist_segment_count,
            "HLS transcode stopped without generating a listed segment"
        );
        return Err(anyhow::anyhow!("HLS transcode stopped without generating the segment").into());
    }
    if segment_wait == SegmentWait::TimedOut {
        let requested_segment_index = parse_hls_segment_index(segment);
        let final_advertised_segment_missing = requested_segment_index
            .map(|segment_index| segment_index + 1 == playlist_segment_count)
            .unwrap_or(false);

        tracing::warn!(
            track_public_id = %job_key.track_public_id(),
            %session_id,
            segment,
            segment_wait_ms,
            playlist_segment_count,
            requested_segment_index,
            "segment request for HLS did not resolve to a generated segment"
        );
        if final_advertised_segment_missing {
            tracing::warn!(
                track_public_id = %job_key.track_public_id(),
                %session_id,
                segment,
                playlist_segment_count,
                "final advertised HLS segment was not generated; possible playlist/segment drift"
            );
        }
        if is_initial_hls_segment(segment) {
            return Err(AppError::service_unavailable(
                "HLS segment is still being generated",
            ));
        }
        return Err(AppError::not_found("HLS segment not found"));
    }

    if segment_wait_ms > HLS_FILE_POLL_INTERVAL.as_millis() as u64 {
        tracing::debug!(
            track_public_id = %job_key.track_public_id(),
            %session_id,
            segment,
            segment_wait_ms,
            "segment for HLS required wait before serving"
        );
    }

    file_response(
        &segment_path,
        hls_media_content_type(&segment_path),
        &headers,
    )
    .await
}

#[cfg(feature = "docgen")]
fn hls_playlist_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Create HLS playlist")
        .description(&format!(
            "Generates an HLS VOD media playlist for a finite track and returns M3U8 with segment URLs under `/api/stream/hls/{{session_id}}/...`. Requires either bearer authentication with access to the track or a scoped `media_token` from `POST /api/tracks/{{track_id}}/playback-url`. The optional `codec` query parameter takes ordered preferences among {}, defaulting to `aac`. `copy`, or the source's own codec, takes the source's audio when the source is in one of those codecs and it comes before any other of them. The source is segmented as it is only when the request names no other of those codecs and requires no audio changes; otherwise the other codec named encodes it. A CUE segment or a `start_offset_ms` is never copied, which wouldn't be sample-accurate, nor is an `he_aac` source, whose segments wouldn't each decode on their own, nor `flac` or `alac` whose file doesn't declare its packets last under a third of a second, which would be cut too far from where the playlist lists its segments: it is re-encoded in the source's own codec, a lossy one at the source's bitrate, unless that encode would change the audio further or the encoder can't take the source's audio; the next codec named after the one taking it then encodes it, and `copy` alone fails with 400. `mp3` segments are MPEG-TS, and the others fragmented MP4, whose init segment's edit list leaves out an `aac` encoder's delay, or that of an `aac` source in MP4 segmented as it is from its start.",
            super::query_docs::hls_codec_names()
        ))
}

#[cfg(feature = "docgen")]
fn hls_segment_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Get HLS segment").description(
        "Serves a public HLS segment generated from `/api/stream/{track_id}/hls.m3u8`: the init segment or a media segment its playlist lists, waiting while the transcode is still writing it. Any other name is not found. The init segment and the first media segment answer 503 when the transcode has yet to write them after a while, and a listed segment the transcode stopped without writing fails with 500.",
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
    use crate::services::delivery::decision::RateControl;

    use crate::services::hls::codec::{
        HLS_SEGMENT_TIME_SECONDS,
        HlsOutputConfig,
    };
    use crate::services::hls::state::{
        HlsJobKey,
        HlsSession,
        test_helpers::*,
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
    use std::time::{
        Duration,
        Instant,
    };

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

    #[tokio::test]
    async fn get_hls_segment_allows_public_session_without_auth_header() {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::shutdown::reset();
        reset_hls_state_for_test().await;

        let track_public_id = "track-pub-812".to_string();
        let session_id = "public-session".to_string();
        let segment_name = "segment-00001.ts";
        let test_dir = unique_test_dir("lyra-hls-public-segment-test");
        tokio::fs::create_dir_all(&test_dir)
            .await
            .expect("test dir created");
        tokio::fs::write(test_dir.join(segment_name), b"public-bytes")
            .await
            .expect("segment created");

        let profile = HlsCodecProfile::from_requested(Some(AudioCodec::Mp3)).expect("mp3 profile");
        let job_key = HlsJobKey::new(
            track_public_id.clone(),
            crate::services::playback_sources::SourceVersion::fixed("source-pub-9991"),
            None,
            None,
            HlsOutputConfig::new(
                profile,
                Some(RateControl::TargetBitrate { bitrate_kbps: 192 }),
                None,
                None,
            ),
        );
        let mut job = build_test_job(test_dir.clone());
        job.session_ids.insert(session_id.clone());
        {
            let mut jobs = HLS_JOBS.write().await;
            jobs.insert(job_key.clone(), job);
        }
        {
            let mut sessions = HLS_SESSIONS.write().await;
            sessions.insert(
                session_id.clone(),
                HlsSession {
                    playlist_segment_count: 2,
                    job_key,
                    last_access: Instant::now(),
                    holder: crate::services::hls::state::HlsSessionHolder::Public,
                },
            );
        }

        let response = match get_hls_segment(
            HeaderMap::new(),
            Path((session_id.clone(), segment_name.to_string())),
        )
        .await
        {
            Ok(response) => response,
            Err(_) => panic!("public segment request should succeed"),
        };

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("segment body read");
        assert_eq!(&body[..], b"public-bytes");

        reset_hls_state_for_test().await;
    }

    /// The count of [`SEGMENT_MISSES`] so far, for [`missed_twice`].
    fn segment_misses() -> usize {
        *SEGMENT_MISSES.borrow()
    }

    /// Waits until segment waits have looked twice more than `seen` and found nothing.
    async fn missed_twice(seen: usize) {
        let mut misses = SEGMENT_MISSES.subscribe();
        tokio::time::timeout(
            Duration::from_secs(10),
            misses.wait_for(|misses| *misses >= seen + 2),
        )
        .await
        .expect("the segment was waited for")
        .expect("the misses are counted");
    }

    #[tokio::test]
    async fn get_hls_segment_waits_for_the_init_segment() {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::shutdown::reset();
        reset_hls_state_for_test().await;

        let session_id = "init-session".to_string();
        let test_dir = unique_test_dir("lyra-hls-init-segment-test");
        tokio::fs::create_dir_all(&test_dir)
            .await
            .expect("test dir created");

        let profile =
            HlsCodecProfile::from_requested(Some(AudioCodec::Flac)).expect("flac profile");
        let job_key = HlsJobKey::new(
            "track-pub-813".to_string(),
            crate::services::playback_sources::SourceVersion::fixed("source-pub-9992"),
            None,
            None,
            HlsOutputConfig::new(profile, None, None, None),
        );
        let mut job = build_test_job(test_dir.clone());
        job.session_ids.insert(session_id.clone());
        HLS_JOBS.write().await.insert(job_key.clone(), job);
        HLS_SESSIONS.write().await.insert(
            session_id.clone(),
            HlsSession {
                playlist_segment_count: 1,
                job_key,
                last_access: Instant::now(),
                holder: crate::services::hls::state::HlsSessionHolder::Public,
            },
        );

        let misses = segment_misses();
        let request = tokio::spawn(get_hls_segment(
            HeaderMap::new(),
            Path((session_id, "init.mp4".to_string())),
        ));
        missed_twice(misses).await;
        assert!(
            !request.is_finished(),
            "the init segment was answered before it was written"
        );

        tokio::fs::write(test_dir.join("init.mp4"), b"init-bytes")
            .await
            .expect("init segment written");
        let response = match request.await.expect("request task finished") {
            Ok(response) => response,
            Err(_) => panic!("init segment request should succeed"),
        };

        assert_eq!(response.status(), StatusCode::OK);
        let body = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("init body read");
        assert_eq!(&body[..], b"init-bytes");

        reset_hls_state_for_test().await;
    }
    #[test]
    fn only_the_playlists_segment_names_are_listed() {
        let flac = HlsCodecProfile::from_requested(Some(AudioCodec::Flac)).expect("flac profile");
        assert!(is_listed_hls_segment(flac, "init.mp4", 2));
        assert!(is_listed_hls_segment(flac, "segment-00000.m4s", 2));
        assert!(is_listed_hls_segment(flac, "segment-00001.m4s", 2));
        assert!(!is_listed_hls_segment(flac, "segment-00002.m4s", 2));
        assert!(!is_listed_hls_segment(flac, "segment-00000.m4s.tmp", 2));
        assert!(!is_listed_hls_segment(flac, "segment-0.m4s", 2));
        assert!(!is_listed_hls_segment(flac, "segment-00000.ts", 2));
        assert!(!is_listed_hls_segment(flac, "index.m3u8", 2));

        let mp3 = HlsCodecProfile::from_requested(Some(AudioCodec::Mp3)).expect("mp3 profile");
        assert!(is_listed_hls_segment(mp3, "segment-00000.ts", 1));
        assert!(!is_listed_hls_segment(mp3, "init.mp4", 1));
    }

    /// Registers a public session `session_id` on a job over `dir` with `segment_count` FLAC
    /// segments, returning the job's transcode-stopped flag.
    async fn insert_flac_session(
        session_id: &str,
        dir: &std::path::Path,
        segment_count: u64,
    ) -> std::sync::Arc<AtomicBool> {
        let profile =
            HlsCodecProfile::from_requested(Some(AudioCodec::Flac)).expect("flac profile");
        let job_key = HlsJobKey::new(
            format!("track-{session_id}"),
            crate::services::playback_sources::SourceVersion::fixed("source-pub-9993"),
            None,
            None,
            HlsOutputConfig::new(profile, None, None, None),
        );
        let mut job = build_test_job(dir.to_path_buf());
        job.session_ids.insert(session_id.to_string());
        let stopped = job.transcode_stopped.clone();
        HLS_JOBS.write().await.insert(job_key.clone(), job);
        HLS_SESSIONS.write().await.insert(
            session_id.to_string(),
            HlsSession {
                playlist_segment_count: segment_count,
                job_key,
                last_access: Instant::now(),
                holder: crate::services::hls::state::HlsSessionHolder::Public,
            },
        );
        stopped
    }

    async fn request_segment(session_id: &str, segment: &str) -> Result<Response<Body>, AppError> {
        get_hls_segment(
            HeaderMap::new(),
            Path((session_id.to_string(), segment.to_string())),
        )
        .await
    }

    #[tokio::test]
    async fn get_hls_segment_refuses_names_the_playlist_does_not_list() {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::shutdown::reset();
        reset_hls_state_for_test().await;

        let test_dir = unique_test_dir("lyra-hls-unlisted-segment-test");
        tokio::fs::create_dir_all(&test_dir)
            .await
            .expect("test dir created");
        for name in ["segment-00000.m4s.tmp", "segment-00001.m4s", "index.m3u8"] {
            tokio::fs::write(test_dir.join(name), b"bytes")
                .await
                .expect("file created");
        }
        insert_flac_session("unlisted-session", &test_dir, 1).await;

        for name in ["segment-00000.m4s.tmp", "segment-00001.m4s", "index.m3u8"] {
            let started = Instant::now();
            match request_segment("unlisted-session", name).await {
                Ok(_) => panic!("{name} was served"),
                Err(err) => assert_eq!(
                    err.into_response().status(),
                    StatusCode::NOT_FOUND,
                    "{name}"
                ),
            }
            assert!(
                started.elapsed() < HLS_SEGMENT_WAIT_TIMEOUT,
                "{name} waited"
            );
        }

        reset_hls_state_for_test().await;
    }

    #[tokio::test]
    async fn get_hls_segment_fails_once_the_transcode_stops_without_the_segment() {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::shutdown::reset();
        reset_hls_state_for_test().await;

        let test_dir = unique_test_dir("lyra-hls-stopped-transcode-test");
        tokio::fs::create_dir_all(&test_dir)
            .await
            .expect("test dir created");
        tokio::fs::write(test_dir.join("segment-00000.m4s"), b"first")
            .await
            .expect("first segment published");
        let stopped = insert_flac_session("stopped-session", &test_dir, 2).await;

        let misses = segment_misses();
        let request = tokio::spawn(request_segment("stopped-session", "segment-00001.m4s"));
        missed_twice(misses).await;
        assert!(
            !request.is_finished(),
            "a running transcode's segment is waited for"
        );
        stopped.store(true, Ordering::Release);
        let started = Instant::now();
        match request.await.expect("request task finished") {
            Ok(_) => panic!("a segment the transcode never wrote was served"),
            Err(err) => assert_eq!(
                err.into_response().status(),
                StatusCode::INTERNAL_SERVER_ERROR
            ),
        }
        assert!(started.elapsed() < HLS_SEGMENT_WAIT_TIMEOUT);

        let response = request_segment("stopped-session", "segment-00000.m4s")
            .await
            .expect("a written segment is served after the transcode stops");
        assert_eq!(response.status(), StatusCode::OK);

        reset_hls_state_for_test().await;
    }
}
