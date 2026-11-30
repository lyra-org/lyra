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
use serde::Deserialize;
use std::{
    fmt::Write as _,
    io::ErrorKind,
    path::Path as FsPath,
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
            HLS_SEGMENT_TIME_SECONDS,
            HlsCodecProfile,
            hls_media_content_type,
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
        schemars(
            description = "Optional ordered HLS audio codec preferences (for example: copy,aac or aac,flac)."
        )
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
        schemars(
            description = "Target sample rate in Hz, from 1000 to 768000. Triggers transcoding when supplied."
        )
    )]
    sample_rate_hz: Option<u32>,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Target channel count. Triggers transcoding when supplied.")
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

async fn wait_for_generated_segment(
    segment_path: &FsPath,
    timeout: Duration,
) -> Result<bool, std::io::Error> {
    let deadline = Instant::now() + timeout;
    loop {
        match tokio::fs::metadata(segment_path).await {
            Ok(metadata) if metadata.is_file() => return Ok(true),
            Ok(_) => {}
            Err(err) if err.kind() == ErrorKind::NotFound => {}
            Err(err) => return Err(err),
        }

        if Instant::now() >= deadline {
            return Ok(false);
        }

        sleep(HLS_FILE_POLL_INTERVAL).await;
    }
}

fn hls_playlist_version(profile: HlsCodecProfile) -> u32 {
    if profile.init_filename.is_some() {
        HLS_PLAYLIST_VERSION_FMP4
    } else {
        HLS_PLAYLIST_VERSION_MPEGTS
    }
}

fn hls_target_duration_seconds(duration_ms: u64) -> u64 {
    let max_segment_ms = duration_ms.min(u64::from(HLS_SEGMENT_TIME_SECONDS) * 1000);
    max_segment_ms.max(1).div_ceil(1000)
}

fn hls_segment_count(duration_ms: u64) -> u64 {
    duration_ms.div_ceil(u64::from(HLS_SEGMENT_TIME_SECONDS) * 1000)
}

fn parse_hls_segment_index(segment: &str) -> Option<u64> {
    let stem = segment.strip_prefix("segment-")?;
    let digits = stem.split_once('.')?.0;
    digits.parse().ok()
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

fn build_hls_media_playlist(
    session_id: &str,
    duration_ms: u64,
    profile: HlsCodecProfile,
) -> String {
    let segment_ms = u64::from(HLS_SEGMENT_TIME_SECONDS) * 1000;
    let segment_count = hls_segment_count(duration_ms);
    let mut playlist = String::with_capacity(256 + (segment_count as usize * 128));

    let _ = writeln!(playlist, "#EXTM3U");
    let _ = writeln!(playlist, "#EXT-X-VERSION:{}", hls_playlist_version(profile));
    let _ = writeln!(
        playlist,
        "#EXT-X-TARGETDURATION:{}",
        hls_target_duration_seconds(duration_ms)
    );
    let _ = writeln!(playlist, "#EXT-X-MEDIA-SEQUENCE:0");
    let _ = writeln!(playlist, "#EXT-X-PLAYLIST-TYPE:VOD");
    let _ = writeln!(playlist, "#EXT-X-INDEPENDENT-SEGMENTS");

    if let Some(init_filename) = profile.init_filename {
        let init_uri = build_hls_segment_uri(session_id, init_filename);
        let _ = writeln!(playlist, "#EXT-X-MAP:URI=\"{init_uri}\"");
    }

    for segment_index in 0..segment_count {
        let segment_start_ms = segment_index * segment_ms;
        let segment_duration_ms = duration_ms.saturating_sub(segment_start_ms).min(segment_ms);
        let segment_uri = build_hls_segment_uri(session_id, &profile.segment_name(segment_index));
        let _ = writeln!(
            playlist,
            "#EXTINF:{:.6},",
            segment_duration_ms as f64 / 1000.0
        );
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

    let session_id = generate_hls_session_id();
    if method == Method::HEAD {
        return hls_playlist_response(build_hls_media_playlist(&session_id, duration_ms, profile));
    }
    let job_key = HlsJobKey::new(
        source.track_public_id.clone(),
        source.version.clone(),
        source.start_ms,
        source.end_ms,
        output,
    );

    let reused_job = get_or_create_hls_job(&job_key, &source.input_path).await?;
    let playlist_segment_count = hls_segment_count(duration_ms);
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
        hls_playlist_response(build_hls_media_playlist(&session_id, duration_ms, profile))?;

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
    HLS_SESSIONS
        .write()
        .await
        .get_mut(&session_id)
        .ok_or_else(|| AppError::not_found("HLS session not found"))?
        .last_access = Instant::now();

    let segment_dir = {
        let jobs = HLS_JOBS.read().await;
        jobs.get(&job_key)
            .ok_or_else(|| AppError::not_found("HLS session not found"))?
            .dir_path
            .clone()
    };

    let segment_path = segment_dir.join(segment);
    let segment_wait_started = Instant::now();
    let ready_marker = job_key.ready_marker(segment);
    let segment_ready = wait_for_generated_segment(
        &segment_dir.join(ready_marker.as_ref()),
        hls_segment_wait_timeout(segment),
    )
    .await?;
    let segment_wait_ms = segment_wait_started.elapsed().as_millis() as u64;
    if !segment_ready {
        let requested_segment_index = parse_hls_segment_index(segment);
        let final_advertised_segment_missing = requested_segment_index
            .map(|segment_index| segment_index + 1 == playlist_segment_count)
            .unwrap_or(false);

        tracing::warn!(
            track_public_id = %job_key.track_public_id(),
            %session_id,
            segment,
            %ready_marker,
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
        .description(
            "Generates an HLS VOD media playlist for a finite track and returns M3U8 with segment URLs under `/api/stream/hls/{session_id}/...`. Requires either bearer authentication with access to the track or a scoped `media_token` from `POST /api/tracks/{track_id}/playback-url`. The optional `codec` query parameter takes ordered preferences among `aac` (default), `alac`, `flac`, `mp3`, `opus`, and `copy`. `copy`, or the source's own codec, takes the source's audio when the source is in one of those codecs and it comes before any other of them. The source is segmented as it is only when the request names no other of those codecs and requires no audio changes; otherwise the other codec named encodes it. A CUE segment or a `start_offset_ms` is never copied, which wouldn't be sample-accurate: it is re-encoded in the source's own codec, a lossy one at the source's bitrate, unless that encode would change the audio further or the encoder can't take the source's audio; the next codec named after the one taking it then encodes it, and `copy` alone fails with 400.",
        )
}

#[cfg(feature = "docgen")]
fn hls_segment_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Get HLS segment").description(
        "Serves a public HLS segment generated from `/api/stream/{track_id}/hls.m3u8`.",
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

    use crate::services::hls::codec::HlsOutputConfig;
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
    };
    use lyra_ffmpeg::AudioCodec;
    use std::time::{
        Duration,
        Instant,
    };

    #[test]
    fn sanitize_segment_accepts_safe_names() {
        assert!(matches!(
            sanitize_segment_name("segment-00001.ts"),
            Ok("segment-00001.ts")
        ));
    }

    #[test]
    fn sanitize_segment_rejects_path_traversal() {
        assert!(sanitize_segment_name("../segment.ts").is_err());
        assert!(sanitize_segment_name("foo/bar.ts").is_err());
    }

    #[tokio::test]
    async fn wait_for_generated_segment_succeeds_when_segment_appears() {
        let test_dir = unique_test_dir("lyra-hls-segment-wait-test");
        tokio::fs::create_dir_all(&test_dir)
            .await
            .expect("test dir created");
        let segment_path = test_dir.join("segment-00001.ts");
        let writer_path = segment_path.clone();

        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            tokio::fs::write(writer_path, b"segment-data")
                .await
                .expect("segment written");
        });

        let ready = wait_for_generated_segment(&segment_path, Duration::from_secs(2))
            .await
            .expect("segment wait succeeded");
        assert!(ready, "segment should become available");

        let _ = tokio::fs::remove_dir_all(&test_dir).await;
    }

    #[test]
    fn build_hls_media_playlist_uses_vod_markers_and_public_segment_urls() {
        let profile = HlsCodecProfile::from_requested(Some(AudioCodec::Aac)).expect("aac profile");
        let playlist = build_hls_media_playlist("sess", 21_452, profile);

        assert!(playlist.contains("#EXT-X-VERSION:6"));
        assert!(playlist.contains("#EXT-X-PLAYLIST-TYPE:VOD"));
        assert!(playlist.contains("#EXT-X-INDEPENDENT-SEGMENTS"));
        assert!(playlist.contains("#EXT-X-ENDLIST"));
        assert!(playlist.contains("#EXTINF:3.452000,"));
        assert!(playlist.contains("/api/stream/hls/sess/segment-00000.ts"));
        assert!(!playlist.contains("?exp="));
    }

    #[test]
    fn build_hls_media_playlist_uses_init_map_for_fmp4_profiles() {
        let profile =
            HlsCodecProfile::from_requested(Some(AudioCodec::Alac)).expect("alac profile");
        let playlist = build_hls_media_playlist("sess", 21_452, profile);

        assert!(playlist.contains("#EXT-X-VERSION:7"));
        assert!(playlist.contains("#EXT-X-MAP:URI=\"/api/stream/hls/sess/init.mp4\""));
        assert!(playlist.contains("/api/stream/hls/sess/segment-00000.m4s"));
        assert!(!playlist.contains("?exp="));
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

        let profile = HlsCodecProfile::from_requested(Some(AudioCodec::Aac)).expect("aac profile");
        let job_key = HlsJobKey::new(
            track_public_id.clone(),
            crate::services::playback_sources::SourceVersion::fixed("source-pub-9991"),
            None,
            None,
            HlsOutputConfig::new(
                profile,
                Some(RateControl::TargetBitrate {
                    bitrate_kbps: crate::services::hls::codec::HLS_AUDIO_BITRATE_KBPS,
                }),
                None,
                None,
            ),
        );
        let mut job = build_test_job(test_dir.clone(), test_dir.join("index.m3u8"));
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
                    playlist_segment_count: 1,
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

    #[tokio::test]
    async fn get_hls_segment_holds_an_init_segment_until_the_first_media_segment() {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::shutdown::reset();
        reset_hls_state_for_test().await;

        let session_id = "init-session".to_string();
        let test_dir = unique_test_dir("lyra-hls-init-segment-test");
        tokio::fs::create_dir_all(&test_dir)
            .await
            .expect("test dir created");
        tokio::fs::write(test_dir.join("init.mp4"), b"")
            .await
            .expect("empty init segment created");

        let profile =
            HlsCodecProfile::from_requested(Some(AudioCodec::Flac)).expect("flac profile");
        let job_key = HlsJobKey::new(
            "track-pub-813".to_string(),
            crate::services::playback_sources::SourceVersion::fixed("source-pub-9992"),
            None,
            None,
            HlsOutputConfig::new(profile, None, None, None),
        );
        let mut job = build_test_job(test_dir.clone(), test_dir.join("index.m3u8"));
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

        let request = tokio::spawn(get_hls_segment(
            HeaderMap::new(),
            Path((session_id, "init.mp4".to_string())),
        ));
        tokio::time::sleep(HLS_FILE_POLL_INTERVAL * 4).await;
        assert!(
            !request.is_finished(),
            "the init segment was served before the first media segment"
        );

        tokio::fs::write(test_dir.join("init.mp4"), b"init-bytes")
            .await
            .expect("init segment written");
        tokio::fs::write(test_dir.join("segment-00000.m4s"), b"segment-bytes")
            .await
            .expect("first media segment published");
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
}
