// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! HLS renditions: the playlist the route writes lists exactly the segments the transcode
//! produces, each as long as the playlist says, and the segments together decode to the track.

use std::{
    path::PathBuf,
    sync::atomic::Ordering,
    time::{
        Duration,
        Instant,
    },
};

use axum::http::StatusCode;
use tower::ServiceExt;

use super::*;
use crate::services::{
    delivery::HlsPlaylistOptions,
    hls::{
        codec::HLS_SEGMENT_TIME_SECONDS,
        state::{
            HLS_JOBS,
            HLS_SESSIONS,
            test_helpers::reset_hls_state_for_test,
        },
    },
};

/// A media segment or init segment as the segment route serves it.
struct Served {
    content_type: String,
    body: Vec<u8>,
}

/// A rendition's playlist and the media it lists, as a client fetches them.
struct Rendition {
    playlist: String,
    /// The `#EXT-X-MAP` init segment's path, for fMP4 segments.
    init_uri: Option<String>,
    /// Each media segment, with the duration its `#EXTINF` gives.
    segments: Vec<(Served, f64)>,
    /// The path of the segment after the last listed one.
    unlisted: String,
}

/// Fetches `uri`, a segment's path under `/api/stream`, waiting while the transcode has yet to
/// write it.
async fn fetch_segment(uri: &str) -> anyhow::Result<Served> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let (status, served) = get_segment(uri).await?;
        if status == StatusCode::OK {
            return Ok(served);
        }
        anyhow::ensure!(
            matches!(
                status,
                StatusCode::NOT_FOUND | StatusCode::SERVICE_UNAVAILABLE
            ) && Instant::now() < deadline,
            "{uri}: {status}"
        );
    }
}

/// The directory of the job behind the session `uri` is a segment of, and whether its transcode
/// has stopped.
async fn session_job(uri: &str) -> anyhow::Result<(PathBuf, bool)> {
    let session_id = uri
        .strip_prefix("/api/stream/hls/")
        .and_then(|rest| rest.split('/').next())
        .ok_or_else(|| anyhow::anyhow!("{uri} is not an HLS segment path"))?;
    let job_key = HLS_SESSIONS
        .read()
        .await
        .get(session_id)
        .map(|session| session.job_key.clone())
        .ok_or_else(|| anyhow::anyhow!("{uri}: no session"))?;
    let jobs = HLS_JOBS.read().await;
    let job = jobs
        .get(&job_key)
        .ok_or_else(|| anyhow::anyhow!("{uri}: no job"))?;
    Ok((
        job.dir_path.clone(),
        job.transcode_stopped.load(Ordering::Acquire),
    ))
}

/// The directory of the job behind the session `uri` is a segment of, once its transcode has
/// stopped.
async fn stopped_job_dir(uri: &str) -> anyhow::Result<PathBuf> {
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let (dir, stopped) = session_job(uri).await?;
        if stopped {
            return Ok(dir);
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "{uri}: the transcode never stopped"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn get_segment(uri: &str) -> anyhow::Result<(StatusCode, Served)> {
    let path = uri
        .strip_prefix("/api/stream")
        .ok_or_else(|| anyhow::anyhow!("{uri} is not under /api/stream"))?;
    let response = super::super::stream_routes()
        .oneshot(
            axum::http::Request::builder()
                .uri(path)
                .body(axum::body::Body::empty())?,
        )
        .await?;
    let status = response.status();
    let content_type = response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX).await?;
    Ok((
        status,
        Served {
            content_type,
            body: body.to_vec(),
        },
    ))
}

impl Library {
    /// The playlist of `track` in `codec`, checked for what every media playlist holds.
    async fn hls_playlist(&self, track: Track, codec: &str) -> anyhow::Result<String> {
        let response = super::super::hls::serve_hls_playlist_for_track(
            &Method::GET,
            self.id(track),
            &TrackAccess::PublicPluginRoute(Caller::User("listener".to_string())),
            HlsPlaylistOptions {
                codec: Some(codec.to_string()),
                ..HlsPlaylistOptions::default()
            },
        )
        .await
        .map_err(|error| anyhow::anyhow!("{codec}: {error:?}"))?;
        assert_eq!(
            response
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|value| value.to_str().ok()),
            Some("application/x-mpegurl")
        );
        let playlist = String::from_utf8(
            axum::body::to_bytes(response.into_body(), usize::MAX)
                .await?
                .to_vec(),
        )?;
        let lines: Vec<&str> = playlist.lines().collect();
        assert_eq!(lines.first(), Some(&"#EXTM3U"), "{playlist}");
        assert!(lines.contains(&"#EXT-X-PLAYLIST-TYPE:VOD"), "{playlist}");
        assert_eq!(lines.last(), Some(&"#EXT-X-ENDLIST"), "{playlist}");
        Ok(playlist)
    }

    /// The rendition of `track` in `codec`.
    async fn hls(&self, track: Track, codec: &str) -> anyhow::Result<Rendition> {
        let playlist = self.hls_playlist(track, codec).await?;
        let mut init_uri = None;
        let mut segments = Vec::new();
        let mut lines = playlist.lines();
        let mut last_uri = None;
        while let Some(line) = lines.next() {
            if let Some(map) = line.strip_prefix("#EXT-X-MAP:URI=\"") {
                init_uri = Some(map.trim_end_matches('"').to_string());
            } else if let Some(duration) = line.strip_prefix("#EXTINF:") {
                let duration: f64 = duration.trim_end_matches(',').parse()?;
                let uri = lines.next().expect("a segment follows its #EXTINF");
                segments.push((fetch_segment(uri).await?, duration));
                last_uri = Some(uri);
            }
        }
        let last_uri = last_uri.expect("the playlist lists a segment");
        let (base, name) = last_uri.rsplit_once('/').expect("a segment path");
        let (stem, extension) = name.split_once('.').expect("a segment extension");
        let index: u64 = stem.trim_start_matches("segment-").parse()?;
        let unlisted = format!("{base}/segment-{:05}.{extension}", index + 1);
        Ok(Rendition {
            playlist,
            init_uri,
            segments,
            unlisted,
        })
    }
}

impl Rendition {
    fn target_duration(&self) -> u64 {
        self.playlist
            .lines()
            .find_map(|line| line.strip_prefix("#EXT-X-TARGETDURATION:"))
            .expect("the playlist has a target duration")
            .parse()
            .expect("the target duration is a whole number")
    }
}

/// What a rendition's segments are and decode to.
struct Expected {
    codec: &'static str,
    /// `mpegts`, or the MP4 demuxer's names for fMP4 segments.
    container: &'static str,
    probed_codec: &'static str,
    sample_rate: u32,
    length: Length,
    fidelity: Fidelity,
}

const MPEG_TS: &str = "mpegts";
/// The most frames a codec frame of the segments tested here holds: FLAC's and ALAC's.
const LONGEST_CODEC_FRAME: u32 = 4_096;
const FMP4: &str = "mov,mp4,m4a,3gp,3g2,mj2";

/// The input for encoded renditions: a 7-second 22.05 kHz mono sweep, which two segments hold.
const LONG: Track = whole("sweep-long.flac");

async fn check_rendition(track: Track, expected: Expected) -> anyhow::Result<()> {
    let library = Library::of(&[track]).await?;
    let checked = check_rendition_in(&library, track, &expected).await;
    reset_hls_state_for_test().await;
    checked
}

async fn check_rendition_in(
    library: &Library,
    track: Track,
    expected: &Expected,
) -> anyhow::Result<()> {
    let codec = expected.codec;
    let rendition = library.hls(track, codec).await?;
    let (_, frames) = track.frames();
    let seconds = frames as f64 / f64::from(track.input().clip.rate);
    let segment_seconds = f64::from(HLS_SEGMENT_TIME_SECONDS);
    assert_eq!(
        rendition.segments.len(),
        (seconds / segment_seconds).ceil() as usize,
        "{codec}: one segment for each {segment_seconds} seconds"
    );
    let fmp4 = expected.container == FMP4;
    assert_eq!(
        rendition.init_uri.is_some(),
        fmp4,
        "{codec}: an init segment"
    );
    let init = match &rendition.init_uri {
        Some(uri) => {
            let init = fetch_segment(uri).await?;
            assert_eq!(init.content_type, "audio/mp4", "{codec}: init segment");
            init.body
        }
        None => Vec::new(),
    };

    let target_duration = rendition.target_duration();
    for (index, (segment, listed)) in rendition.segments.iter().enumerate() {
        let media_type = if fmp4 {
            "video/iso.segment"
        } else {
            "video/mp2t"
        };
        assert_eq!(segment.content_type, media_type, "{codec}: segment {index}");
        let decoded = library
            .delivered(
                format!("{codec} segment {index}"),
                segment.content_type.clone(),
                [init.as_slice(), &segment.body].concat(),
            )
            .decoded;
        let actual = decoded.frames() as f64 / f64::from(decoded.rate);
        // A segment ends at the first codec frame past its share of the track.
        let longest_frame = LONGEST_CODEC_FRAME as f64 / f64::from(decoded.rate);
        assert!(
            (actual - listed).abs() <= longest_frame,
            "{codec}: segment {index} holds {actual} s, listed as {listed} s"
        );
        assert!(
            actual.round() as u64 <= target_duration,
            "{codec}: segment {index} holds {actual} s, past the target duration of \
             {target_duration} s"
        );
    }
    let (_, unlisted_name) = rendition.unlisted.rsplit_once('/').expect("a segment path");
    assert!(
        !stopped_job_dir(&rendition.unlisted)
            .await?
            .join(unlisted_name)
            .exists(),
        "{codec}: the transcode writes no segment past the playlist"
    );
    let (status, _) = get_segment(&rendition.unlisted).await?;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "{codec}: a segment past the playlist isn't served"
    );

    let joined = rendition
        .segments
        .iter()
        .fold(init, |mut joined, (segment, _)| {
            joined.extend_from_slice(&segment.body);
            joined
        });
    let delivered = library.delivered(format!("{codec} segments"), String::new(), joined);
    delivered.assert_stream(
        expected.container,
        expected.probed_codec,
        expected.sample_rate,
        track.input().clip.channels,
    );
    delivered.assert_audio(track, expected.length, expected.fidelity);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn aac_segments_in_mpeg_ts_decode_as_the_track() -> anyhow::Result<()> {
    check_rendition(
        LONG,
        Expected {
            codec: "aac",
            container: MPEG_TS,
            probed_codec: "aac",
            sample_rate: 22_050,
            length: Length::Padded(MAX_PRIMING),
            fidelity: Fidelity::Lossy(30.0),
        },
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn mp3_segments_in_mpeg_ts_decode_as_the_track() -> anyhow::Result<()> {
    check_rendition(
        LONG,
        Expected {
            codec: "mp3",
            container: MPEG_TS,
            probed_codec: "mp3",
            sample_rate: 22_050,
            length: Length::Padded(MAX_PRIMING),
            fidelity: Fidelity::Lossy(22.0),
        },
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn opus_segments_in_fragmented_mp4_decode_as_the_track() -> anyhow::Result<()> {
    check_rendition(
        LONG,
        Expected {
            codec: "opus",
            container: FMP4,
            probed_codec: "opus",
            sample_rate: 48_000,
            length: Length::Padded(0),
            fidelity: Fidelity::Lossy(30.0),
        },
    )
    .await
}

const FLAC: Expected = Expected {
    codec: "flac",
    container: FMP4,
    probed_codec: "flac",
    sample_rate: 22_050,
    length: Length::Exact,
    fidelity: Fidelity::Exact(16),
};

#[tokio::test(flavor = "multi_thread")]
async fn flac_segments_in_fragmented_mp4_decode_as_the_track() -> anyhow::Result<()> {
    check_rendition(LONG, FLAC).await
}

#[tokio::test(flavor = "multi_thread")]
async fn alac_segments_in_fragmented_mp4_decode_as_the_track() -> anyhow::Result<()> {
    check_rendition(
        LONG,
        Expected {
            codec: "alac",
            probed_codec: "alac",
            ..FLAC
        },
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn segments_of_the_start_of_a_file_decode_as_the_track() -> anyhow::Result<()> {
    check_rendition(part("sweep-long.flac", 0, 6_500), FLAC).await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a trimmed delivery drops whole packets that start before start_ms, so it starts late or loses its first samples"]
async fn segments_of_a_cue_track_decode_as_the_track() -> anyhow::Result<()> {
    check_rendition(part("sweep-long.flac", 500, 7_000), FLAC).await
}

/// Copying an Opus source into segments keeps its packets, so they decode to what the source
/// does, with at most a packet's padding after it, which segments carry no end trimming for.
#[tokio::test(flavor = "multi_thread")]
async fn copied_opus_segments_decode_as_the_source() -> anyhow::Result<()> {
    let track = whole("melody.opus");
    let library = Library::of(&[track]).await?;
    let checked = async {
        let rendition = library.hls(track, "copy").await?;
        let init = fetch_segment(
            rendition
                .init_uri
                .as_deref()
                .expect("Opus segments are fMP4"),
        )
        .await?;
        let joined = rendition
            .segments
            .iter()
            .fold(init.body, |mut joined, (segment, _)| {
                joined.extend_from_slice(&segment.body);
                joined
            });
        let segmented = library.delivered("copied segments".to_string(), String::new(), joined);
        segmented.assert_stream(FMP4, "opus", 48_000, 2);
        let source = library
            .serve(
                track,
                request("opus", Some("copy")),
                DeliveryTarget::Download,
            )
            .await?
            .decoded;
        let (segmented, source) = (&segmented.decoded.samples, &source.samples);
        assert!(
            (source.len()..=source.len() + MAX_FRAME * 2).contains(&segmented.len()),
            "{} samples for {}",
            segmented.len(),
            source.len()
        );
        assert!(
            segmented[..source.len()] == source[..],
            "the samples differ"
        );
        anyhow::Ok(())
    }
    .await;
    reset_hls_state_for_test().await;
    checked
}

/// A listed segment the stopped transcode left no file for fails at once rather than after the
/// wait for a running transcode.
#[tokio::test(flavor = "multi_thread")]
async fn a_segment_missing_after_the_transcode_stops_fails() -> anyhow::Result<()> {
    let library = Library::of(&[LONG]).await?;
    let checked = async {
        let rendition = library.hls(LONG, "flac").await?;
        let (base, _) = rendition.unlisted.rsplit_once('/').expect("a segment path");
        let first = format!("{base}/segment-00000.m4s");
        let dir = stopped_job_dir(&first).await?;
        std::fs::remove_file(dir.join("segment-00000.m4s"))?;
        let started = Instant::now();
        let (status, _) = get_segment(&first).await?;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "the request waited {:?}",
            started.elapsed()
        );
        anyhow::Ok(())
    }
    .await;
    reset_hls_state_for_test().await;
    checked
}

/// A client fetches the init segment as soon as it exists; the transcode creates it when it
/// starts and fills it once the first media segment is done.
#[tokio::test(flavor = "multi_thread")]
async fn an_init_segment_is_served_only_once_written() -> anyhow::Result<()> {
    let library = Library::of(&[LONG]).await?;
    let checked = async {
        let playlist = library.hls_playlist(LONG, "opus").await?;
        let uri = playlist
            .lines()
            .find_map(|line| line.strip_prefix("#EXT-X-MAP:URI=\""))
            .expect("an init segment")
            .trim_end_matches('"');
        let (dir, _) = session_job(uri).await?;
        let deadline = Instant::now() + Duration::from_secs(10);
        while !dir.join("init.mp4").exists() {
            anyhow::ensure!(
                Instant::now() < deadline,
                "the transcode made no init segment"
            );
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        let init = fetch_segment(uri).await?;
        assert!(
            init.body.windows(4).any(|window| window == b"moov"),
            "the init segment holds {} bytes and no moov",
            init.body.len()
        );
        anyhow::Ok(())
    }
    .await;
    reset_hls_state_for_test().await;
    checked
}
