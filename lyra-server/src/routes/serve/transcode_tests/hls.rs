// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! HLS renditions: the playlist the route writes lists exactly the segments the transcode
//! produces, each as long as the playlist says, and the segments together decode to the track.

use std::{
    path::{
        Path,
        PathBuf,
    },
    time::Duration,
};

use axum::http::StatusCode;
use tower::ServiceExt;

use super::*;
use crate::services::{
    delivery::HlsPlaylistOptions,
    hls::{
        codec::HLS_SEGMENT_TIME_SECONDS,
        progress::{
            EncodeState,
            HlsProgress,
        },
        state::{
            HLS_JOBS,
            HLS_SESSIONS,
            test_helpers::reset_hls_state_for_test,
        },
    },
    testing::CapturedLogs,
};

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

/// Fetches `uri`, a segment's path under `/api/stream`, which the route answers once the
/// transcode has written it.
async fn fetch_segment(uri: &str) -> anyhow::Result<Served> {
    let (status, served) = get_segment(uri).await?;
    anyhow::ensure!(status == StatusCode::OK, "{uri}: {status}");
    Ok(served)
}

/// The session `uri` is a segment of.
fn session_id(uri: &str) -> anyhow::Result<&str> {
    uri.strip_prefix("/api/stream/hls/")
        .and_then(|rest| rest.split('/').next())
        .ok_or_else(|| anyhow::anyhow!("{uri} is not an HLS segment path"))
}

/// The progress of the job behind the session `uri` is a segment of, to publish to.
async fn session_job_progress(
    uri: &str,
) -> anyhow::Result<tokio::sync::watch::Sender<HlsProgress>> {
    let job_key = HLS_SESSIONS
        .read()
        .await
        .get(session_id(uri)?)
        .map(|session| session.job_key.clone())
        .ok_or_else(|| anyhow::anyhow!("{uri}: no session"))?;
    let jobs = HLS_JOBS.read().await;
    let job = jobs
        .get(&job_key)
        .ok_or_else(|| anyhow::anyhow!("{uri}: no job"))?;
    Ok(job.progress.clone())
}

/// The job behind the session `uri` is a segment of: its directory and its progress.
async fn session_job(
    uri: &str,
) -> anyhow::Result<(PathBuf, tokio::sync::watch::Receiver<HlsProgress>)> {
    let progress = session_job_progress(uri).await?;
    let job_key = HLS_SESSIONS
        .read()
        .await
        .get(session_id(uri)?)
        .map(|session| session.job_key.clone())
        .ok_or_else(|| anyhow::anyhow!("{uri}: no session"))?;
    let dir = HLS_JOBS
        .read()
        .await
        .get(&job_key)
        .map(|job| job.dir_path.clone())
        .ok_or_else(|| anyhow::anyhow!("{uri}: no job"))?;
    Ok((dir, progress.subscribe()))
}

/// What the requests for the job behind the session `uri` is a segment of ask through.
async fn session_demand(uri: &str) -> anyhow::Result<crate::services::hls::pace::Demand> {
    let sessions = HLS_SESSIONS.read().await;
    let session =
        (sessions.get(session_id(uri)?)).ok_or_else(|| anyhow::anyhow!("{uri}: no session"))?;
    let jobs = HLS_JOBS.read().await;
    let job = (jobs.get(&session.job_key)).ok_or_else(|| anyhow::anyhow!("{uri}: no job"))?;
    Ok(job.demand.clone())
}

/// The directory of the job behind the session `uri` is a segment of, once its transcode has
/// ended, and how it ended.
async fn ended_job(uri: &str) -> anyhow::Result<(PathBuf, EncodeState)> {
    let (dir, mut progress) = session_job(uri).await?;
    let state = tokio::time::timeout(
        Duration::from_secs(60),
        progress.wait_for(|progress| progress.state != EncodeState::Running),
    )
    .await
    .map_err(|_| anyhow::anyhow!("{uri}: the transcode never ended"))??
    .state;
    Ok((dir, state))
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

/// A request for a rendition in `codec`.
fn in_codec(codec: &str) -> HlsPlaylistOptions {
    HlsPlaylistOptions {
        codec: Some(codec.to_string()),
        ..HlsPlaylistOptions::default()
    }
}

impl Library {
    /// The playlist of `track` in `codec`, checked for what every media playlist holds.
    async fn hls_playlist(&self, track: Track, codec: &str) -> anyhow::Result<String> {
        self.playlist_of(self.id(track), in_codec(codec)).await
    }

    /// The playlist of the track `id` as `options` ask for it, checked for what every media
    /// playlist holds.
    async fn playlist_of(&self, id: &str, options: HlsPlaylistOptions) -> anyhow::Result<String> {
        let label = format!("{options:?}");
        let response = super::super::hls::serve_hls_playlist_for_track(
            &Method::GET,
            id,
            &TrackAccess::PublicPluginRoute(Caller::User("listener".to_string())),
            options,
        )
        .await
        .map_err(|error| anyhow::anyhow!("{label}: {error:?}"))?;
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
        self.rendition_of(self.id(track), in_codec(codec)).await
    }

    /// The rendition of the track `id` as `options` ask for it.
    async fn rendition_of(
        &self,
        id: &str,
        options: HlsPlaylistOptions,
    ) -> anyhow::Result<Rendition> {
        let playlist = self.playlist_of(id, options).await?;
        let mut init_uri = None;
        let mut listed = Vec::new();
        let mut lines = playlist.lines();
        while let Some(line) = lines.next() {
            if let Some(map) = line.strip_prefix("#EXT-X-MAP:URI=\"") {
                init_uri = Some(map.trim_end_matches('"').to_string());
            } else if let Some(duration) = line.strip_prefix("#EXTINF:") {
                let duration: f64 = duration.trim_end_matches(',').parse()?;
                let uri = lines.next().expect("a segment follows its #EXTINF");
                listed.push((uri, duration));
            }
        }
        let (last_uri, _) = *listed.last().expect("the playlist lists a segment");
        // The last segment first, ahead of the transcode, as a seek to the end asks for it.
        let last = fetch_segment(last_uri).await?;
        let mut segments = Vec::with_capacity(listed.len());
        for (uri, duration) in &listed[..listed.len() - 1] {
            segments.push((fetch_segment(uri).await?, *duration));
        }
        segments.push((last, listed[listed.len() - 1].1));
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
    /// The init segment, or nothing for MPEG-TS segments.
    async fn init(&self) -> anyhow::Result<Vec<u8>> {
        let Some(uri) = &self.init_uri else {
            return Ok(Vec::new());
        };
        let init = fetch_segment(uri).await?;
        assert_eq!(init.content_type, "audio/mp4", "init segment");
        Ok(init.body)
    }

    /// `init` followed by every segment, as one stream.
    fn joined(&self, init: Vec<u8>) -> Vec<u8> {
        self.segments.iter().fold(init, |mut joined, (segment, _)| {
            joined.extend_from_slice(&segment.body);
            joined
        })
    }

    /// The content type its segments are served as.
    fn media_type(&self) -> String {
        let (first, _) = self.segments.first().expect("a segment");
        first.content_type.clone()
    }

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
    /// MPEG-TS, or MP4 for fMP4 segments.
    container: Container,
    probed_codec: Codec,
    profile: Option<Profile>,
    sample_rate: u32,
    length: Length,
    fidelity: Fidelity,
    /// The frames the track's edit starts after, which a reader leaves out of the start of a
    /// segment it decodes after the init segment alone, as out of whatever it decodes first.
    edit: usize,
}

/// The most frames a codec frame of the segments tested here holds: FLAC's and ALAC's.
const LONGEST_CODEC_FRAME: u32 = 4_096;

/// The input for encoded renditions: a 7-second 22.05 kHz mono sweep, which two segments hold.
const LONG: Track = whole("sweep-long.flac");

async fn check_rendition(track: Track, expected: Expected) -> anyhow::Result<()> {
    check_rendition_at(track, expected, None).await
}

/// Checks the rendition of `track` at `bitrate_bps`, or at its codec's default.
async fn check_rendition_at(
    track: Track,
    expected: Expected,
    bitrate_bps: Option<u32>,
) -> anyhow::Result<()> {
    let library = Library::of(&[track]).await?;
    let checked = check_rendition_in(&library, track, &expected, bitrate_bps).await;
    reset_hls_state_for_test().await;
    checked
}

async fn check_rendition_in(
    library: &Library,
    track: Track,
    expected: &Expected,
    bitrate_bps: Option<u32>,
) -> anyhow::Result<()> {
    let codec = expected.codec;
    let options = HlsPlaylistOptions {
        bitrate_bps,
        ..in_codec(codec)
    };
    let rendition = library.rendition_of(library.id(track), options).await?;
    let (_, frames) = track.frames();
    let length_ms = frames as u64 * 1000 / u64::from(track.input().clip.rate);
    assert_eq!(
        rendition.segments.len() as u64,
        lyra_transcode::hls_segment_count(length_ms, HLS_SEGMENT_TIME_SECONDS),
        "{codec}: one segment for each {HLS_SEGMENT_TIME_SECONDS} seconds"
    );
    let fmp4 = expected.container == Container::Mp4;
    assert_eq!(
        rendition.init_uri.is_some(),
        fmp4,
        "{codec}: an init segment"
    );
    let init = rendition.init().await?;

    check_segments(library, &rendition, &init, codec, fmp4, expected.edit);
    let (_, unlisted_name) = rendition.unlisted.rsplit_once('/').expect("a segment path");
    let (dir, end) = ended_job(&rendition.unlisted).await?;
    assert_eq!(
        end,
        EncodeState::Finished,
        "{codec}: the transcode finished"
    );
    assert!(
        !dir.join(unlisted_name).exists(),
        "{codec}: the transcode writes no segment past the playlist"
    );
    let (status, _) = get_segment(&rendition.unlisted).await?;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "{codec}: a segment past the playlist isn't served"
    );

    let delivered = library.delivered(
        format!("{codec} segments"),
        rendition.media_type(),
        rendition.joined(init),
    );
    delivered.assert_stream(
        expected.container,
        expected.probed_codec,
        expected.sample_rate,
        track.input().clip.channels,
    );
    if let Some(profile) = expected.profile {
        delivered.assert_profile(profile);
    }
    delivered.assert_audio(track, expected.length, expected.fidelity);
    Ok(())
}

/// Checks that each of `rendition`'s segments is `fmp4` or MPEG-TS and decodes, after `init`,
/// to the duration its playlist lists, give or take the `edit` frames a reader leaves out of
/// its start. `label` names the rendition in failures.
fn check_segments(
    library: &Library,
    rendition: &Rendition,
    init: &[u8],
    label: &str,
    fmp4: bool,
    edit: usize,
) {
    let target_duration = rendition.target_duration();
    for (index, (segment, listed)) in rendition.segments.iter().enumerate() {
        let media_type = if fmp4 {
            "video/iso.segment"
        } else {
            "video/mp2t"
        };
        assert_eq!(segment.content_type, media_type, "{label}: segment {index}");
        let decoded = library
            .delivered(
                format!("{label} segment {index}"),
                segment.content_type.clone(),
                [init, &segment.body].concat(),
            )
            .decoded;
        let actual = decoded.frames() as f64 / f64::from(decoded.rate);
        // A segment ends at the first codec frame past its share of the track. Its media runs
        // `edit` frames past what it presents, and the last segment's past the end of the
        // track, which no edit takes out of it alone.
        let slack = (LONGEST_CODEC_FRAME as usize + edit) as f64 / f64::from(decoded.rate);
        assert!(
            (actual - listed).abs() <= slack,
            "{label}: segment {index} holds {actual} s, listed as {listed} s"
        );
        assert!(
            actual.round() as u64 <= target_duration,
            "{label}: segment {index} holds {actual} s, past the target duration of \
             {target_duration} s"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn aac_segments_in_fragmented_mp4_decode_as_the_track() -> anyhow::Result<()> {
    check_rendition(
        LONG,
        Expected {
            codec: "aac",
            container: Container::Mp4,
            probed_codec: Codec::Aac,
            profile: Some(Profile::AacLc),
            sample_rate: 22_050,
            length: Length::Padded(0),
            fidelity: Fidelity::Lossy(30.0),
            edit: AAC_EDIT,
        },
    )
    .await
}

/// The frames AAC-LC's edit starts after: its encoder's delay.
const AAC_EDIT: usize = 1_024;

/// A later AAC-LC segment decodes alone, after the init segment, to what the whole rendition
/// decodes to from where its timeline places it: [`decode`] leaves out the edit's frames from its
/// start, the first of which lacks the frame before it to overlap.
#[tokio::test(flavor = "multi_thread")]
async fn aac_segments_decode_on_their_own_from_their_start() -> anyhow::Result<()> {
    let library = Library::of(&[LONG]).await?;
    let checked = async {
        let rendition = library.hls(LONG, "aac").await?;
        let init = rendition.init().await?;
        let whole = library
            .delivered(
                "AAC segments".to_string(),
                String::new(),
                rendition.joined(init.clone()),
            )
            .decoded;
        assert!(rendition.segments.len() > 1, "{}", rendition.playlist);
        for (index, (segment, _)) in rendition.segments.iter().enumerate().skip(1) {
            let label = format!("AAC segment {index}");
            let time = decode_time(&segment.body) as usize;
            let listed: f64 = rendition.segments[..index]
                .iter()
                .map(|(_, seconds)| seconds)
                .sum();
            let placed = (time - AAC_EDIT) as f64 / 22_050.0;
            assert!(
                (listed - placed).abs() < 1e-5,
                "{label}: listed from {listed} s, placed at {placed} s"
            );
            let alone = library
                .delivered(
                    label.clone(),
                    segment.content_type.clone(),
                    [init.as_slice(), &segment.body].concat(),
                )
                .decoded;
            let end = whole.samples.len().min(time + alone.samples.len());
            assert!(
                alone.samples[..end - time] == whole.samples[time..end],
                "{label}: the samples differ from the rendition's"
            );
        }
        anyhow::Ok(())
    }
    .await;
    reset_hls_state_for_test().await;
    checked
}

#[tokio::test(flavor = "multi_thread")]
async fn mp3_segments_in_mpeg_ts_decode_as_the_track() -> anyhow::Result<()> {
    check_rendition(
        LONG,
        Expected {
            codec: "mp3",
            container: Container::MpegTs,
            probed_codec: Codec::Mp3,
            profile: None,
            sample_rate: 22_050,
            length: Length::Padded(MAX_PRIMING),
            fidelity: Fidelity::Lossy(22.0),
            edit: 0,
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
            container: Container::Mp4,
            probed_codec: Codec::Opus,
            profile: None,
            sample_rate: 48_000,
            length: Length::Padded(0),
            fidelity: Fidelity::Lossy(30.0),
            edit: 0,
        },
    )
    .await
}

/// The input for HE-AAC renditions: a tune that is the same on both channels, which parametric
/// stereo keeps the waveform of. A steady note matches itself a whole number of periods later,
/// so the input ends where the middle the priming is measured at falls between two notes.
/// Decoders decode mono HE-AAC to two channels, as parametric stereo may follow.
const TUNE: Track = part("melody.opus", 0, 12_800);

const HE_AAC: Expected = Expected {
    codec: "he_aac",
    container: Container::Mp4,
    probed_codec: Codec::Aac,
    profile: Some(Profile::HeAac),
    sample_rate: 48_000,
    length: Length::Padded(0),
    fidelity: Fidelity::Lossy(20.0),
    edit: HE_AAC_EDIT,
};

/// The frames HE-AAC's edit starts after: its encoder's delay.
const HE_AAC_EDIT: usize = 3_587;

#[tokio::test(flavor = "multi_thread")]
async fn he_aac_segments_in_fragmented_mp4_decode_as_the_track() -> anyhow::Result<()> {
    check_rendition(TUNE, HE_AAC).await
}

/// HE-AAC v2, at the highest bitrate it is chosen for.
#[tokio::test(flavor = "multi_thread")]
async fn he_aac_v2_segments_in_fragmented_mp4_decode_as_the_track() -> anyhow::Result<()> {
    check_rendition_at(
        TUNE,
        Expected {
            profile: Some(Profile::HeAacV2),
            fidelity: Fidelity::Lossy(20.0),
            ..HE_AAC
        },
        Some(32_000),
    )
    .await
}

/// Writes 14 seconds of 44.1 kHz stereo noise to `path` as 16-bit WAV, the right channel the
/// left at half its level, and gives its length in milliseconds.
fn write_stereo_noise(path: &Path) -> anyhow::Result<u64> {
    const RATE: u32 = 44_100;
    const SECONDS: u32 = 14;
    let frames = RATE * SECONDS;
    let mut state: u32 = 0x2545_f491;
    let mut data = Vec::with_capacity(frames as usize * 4);
    for _ in 0..frames {
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        let left = (state >> 16) as u16 as i16 >> 2;
        data.extend_from_slice(&left.to_le_bytes());
        data.extend_from_slice(&(left / 2).to_le_bytes());
    }
    let mut wav = Vec::with_capacity(44 + data.len());
    wav.extend_from_slice(b"RIFF");
    wav.extend_from_slice(&(36 + data.len() as u32).to_le_bytes());
    wav.extend_from_slice(b"WAVEfmt ");
    wav.extend_from_slice(&16_u32.to_le_bytes());
    wav.extend_from_slice(&1_u16.to_le_bytes());
    wav.extend_from_slice(&2_u16.to_le_bytes());
    wav.extend_from_slice(&RATE.to_le_bytes());
    wav.extend_from_slice(&(RATE * 4).to_le_bytes());
    wav.extend_from_slice(&4_u16.to_le_bytes());
    wav.extend_from_slice(&16_u16.to_le_bytes());
    wav.extend_from_slice(b"data");
    wav.extend_from_slice(&(data.len() as u32).to_le_bytes());
    wav.extend_from_slice(&data);
    std::fs::write(path, wav)?;
    Ok(u64::from(SECONDS) * 1000)
}

/// The window the bands of decoded audio are compared over, in frames.
const BAND_WINDOW: usize = 1_024;
/// The windows from a segment's start compared: past the 10 frames of 2048 that chelys lets
/// pass between headers where none is asked for.
const HEADER_WINDOWS: usize = 24;

/// The power of `samples`, a [`BAND_WINDOW`] of audio at `rate`, between `low` and `high` Hz,
/// under a Hann window.
fn band_power(samples: &[f64], rate: u32, low: f64, high: f64) -> f64 {
    use std::f64::consts::TAU;
    let n = BAND_WINDOW as f64;
    let windowed: Vec<f64> = samples[..BAND_WINDOW]
        .iter()
        .enumerate()
        .map(|(i, sample)| sample * (0.5 - 0.5 * (TAU * i as f64 / n).cos()))
        .collect();
    let bin = |hz: f64| (hz * n / f64::from(rate)).round() as usize;
    (bin(low)..=bin(high))
        .map(|k| {
            let (re, im) = windowed
                .iter()
                .enumerate()
                .fold((0.0, 0.0), |(re, im), (i, sample)| {
                    let (sin, cos) = (TAU * (k * i) as f64 / n).sin_cos();
                    (re + sample * cos, im - sample * sin)
                });
            re * re + im * im
        })
        .sum()
}

/// Where `part`'s audio starts in `whole`'s, searched for from `from` to `to`.
fn locate(part: &[f64], whole: &[f64], from: usize, to: usize) -> usize {
    const SKIP: usize = 8_192;
    const WINDOW: usize = 4_096;
    best_match(&whole[SKIP..], &part[SKIP..SKIP + WINDOW], from..=to)
}

/// Each HE-AAC segment after the first decodes on its own with its high band, which spectral
/// band replication codes, and under HE-AAC v2 the balance of its channels, which parametric
/// stereo codes, from its start as the whole rendition decodes them there: the segment starts
/// at a frame that carries the headers a decoder needs, and codes nothing from the frames
/// before it. A reader decodes a segment alone from where the track's edit starts, under two
/// frames in.
#[tokio::test(flavor = "multi_thread")]
async fn he_aac_segments_decode_on_their_own_from_their_start() -> anyhow::Result<()> {
    let source = tempfile::tempdir()?;
    let duration_ms = write_stereo_noise(&source.path().join("noise.wav"))?;
    let library = Library::of_file(source.path(), "noise", "noise.wav", duration_ms).await?;
    let checked = async {
        for (bitrate_bps, profile) in [(None, Profile::HeAac), (Some(32_000), Profile::HeAacV2)] {
            let rendition = library
                .rendition_of(
                    library.id_of("noise"),
                    HlsPlaylistOptions {
                        bitrate_bps,
                        ..in_codec("he_aac")
                    },
                )
                .await?;
            let init = rendition.init().await?;
            let whole = library.delivered(
                format!("{profile:?} segments"),
                rendition.media_type(),
                rendition.joined(init.clone()),
            );
            whole.assert_stream(Container::Mp4, Codec::Aac, 44_100, 2);
            whole.assert_profile(profile);
            let whole = whole.decoded;
            let period = HLS_SEGMENT_TIME_SECONDS as usize * 44_100;
            for (index, (segment, _)) in rendition.segments.iter().enumerate().skip(1) {
                let label = format!("{profile:?} segment {index}");
                let alone = library
                    .delivered(
                        label.clone(),
                        segment.content_type.clone(),
                        [init.as_slice(), &segment.body].concat(),
                    )
                    .decoded;
                let start = index * period;
                let offset = locate(
                    &alone.channel(0),
                    &whole.channel(0),
                    start - 2 * MAX_PRIMING,
                    start + MAX_PRIMING,
                );
                // The segment's audio starts where its packets do, and the edit presents them
                // that much earlier, which its playlist lists the segments before it as lasting.
                let listed: f64 = rendition.segments[..index]
                    .iter()
                    .map(|(_, seconds)| seconds)
                    .sum();
                let presented = (offset - HE_AAC_EDIT) as f64 / 44_100.0;
                assert!(
                    (listed - presented).abs() < 1e-5,
                    "{label}: listed from {listed} s, presented from {presented} s"
                );
                let (alone_left, alone_right) = (alone.channel(0), alone.channel(1));
                let (whole_left, whole_right) = (whole.channel(0), whole.channel(1));
                // Past the 11.025 kHz the core codes at half the rate, only SBR fills the band.
                let high = |samples: &[f64]| band_power(samples, 44_100, 11_500.0, 15_000.0);
                let all = |samples: &[f64]| band_power(samples, 44_100, 100.0, 15_000.0);
                let db = |ratio: f64| 10.0 * ratio.log10();
                for window in 0..HEADER_WINDOWS {
                    let (alone_at, whole_at) =
                        (window * BAND_WINDOW, offset + window * BAND_WINDOW);
                    let whole_high = high(&whole_left[whole_at..]);
                    assert!(
                        db(whole_high / all(&whole_left[whole_at..])) > -12.0,
                        "{label}: the rendition has no high band at window {window}"
                    );
                    let high_db = db(high(&alone_left[alone_at..]) / whole_high);
                    assert!(
                        high_db.abs() <= 3.0,
                        "{label}: window {window}'s high band is {high_db:.1} dB off the \
                         rendition's"
                    );
                    let balance = |left: &[f64], right: &[f64]| db(all(left) / all(right));
                    let (alone_balance, whole_balance) = (
                        balance(&alone_left[alone_at..], &alone_right[alone_at..]),
                        balance(&whole_left[whole_at..], &whole_right[whole_at..]),
                    );
                    assert!(
                        (alone_balance - whole_balance).abs() <= 1.0,
                        "{label}: window {window}'s channels are {alone_balance:.1} dB apart, \
                         not {whole_balance:.1}"
                    );
                }
            }
            reset_hls_state_for_test().await;
        }
        anyhow::Ok(())
    }
    .await;
    reset_hls_state_for_test().await;
    checked
}

const FLAC: Expected = Expected {
    codec: "flac",
    container: Container::Mp4,
    probed_codec: Codec::Flac,
    profile: None,
    sample_rate: 22_050,
    length: Length::Exact,
    fidelity: Fidelity::Exact(16),
    edit: 0,
};

#[tokio::test(flavor = "multi_thread")]
async fn flac_segments_in_fragmented_mp4_decode_as_the_track() -> anyhow::Result<()> {
    check_rendition(LONG, FLAC).await
}

/// Renditions of one 24-bit source that differ only in their depth cap are encoded apart.
#[tokio::test(flavor = "multi_thread")]
async fn lossless_segments_keep_the_source_depth_or_its_cap() -> anyhow::Result<()> {
    let track = whole("flac-24-96k.flac");
    let library = Library::of(&[track]).await?;
    let checked = async {
        for (codec, bit_depth, bits, fidelity) in [
            ("alac", None, 24, Fidelity::Exact(24)),
            ("alac", Some(16), 16, Fidelity::Rounded(16)),
            ("flac", Some(16), 16, Fidelity::Rounded(16)),
        ] {
            let options = HlsPlaylistOptions {
                bit_depth,
                ..in_codec(codec)
            };
            let rendition = library.rendition_of(library.id(track), options).await?;
            let delivered = library.delivered(
                format!("{codec} capped to {bit_depth:?}"),
                rendition.media_type(),
                rendition.joined(rendition.init().await?),
            );
            delivered.assert_bits(bits);
            delivered.assert_audio(track, Length::Exact, fidelity);
        }
        Ok(())
    }
    .await;
    reset_hls_state_for_test().await;
    checked
}

#[tokio::test(flavor = "multi_thread")]
async fn segments_of_an_ape_decode_as_the_track() -> anyhow::Result<()> {
    check_rendition(whole("ape-long.ape"), FLAC).await
}

#[tokio::test(flavor = "multi_thread")]
async fn segments_of_the_start_of_a_file_decode_as_the_track() -> anyhow::Result<()> {
    check_rendition(part("sweep-long.flac", 0, 6_500), FLAC).await
}

/// HE-AAC segments as FLAC, whose decode is the source's: SBR doubles the
/// rate its container times it at, which the segments' lengths follow. The scan reads the file's
/// length with its priming and padding, which silence fills out.
#[tokio::test(flavor = "multi_thread")]
async fn he_aac_segments_decode_as_the_source() -> anyhow::Result<()> {
    let track = whole("he-aac-v2.m4a");
    let library = Library::of(&[track]).await?;
    let checked = async {
        let rendition = library.hls(track, "flac").await?;
        let length_ms = (track.input().clip.seconds() * 1000.0) as u64;
        assert_eq!(
            rendition.segments.len() as u64,
            lyra_transcode::hls_segment_count(length_ms, HLS_SEGMENT_TIME_SECONDS),
            "{}",
            rendition.playlist
        );
        let init = rendition.init().await?;
        check_segments(&library, &rendition, &init, "HE-AAC", true, 0);
        let segmented = library.delivered(
            "HE-AAC segments".to_string(),
            rendition.media_type(),
            rendition.joined(init),
        );
        segmented.assert_stream(Container::Mp4, Codec::Flac, 44_100, 2);
        let source = decode(&track.input().path(), None);
        let segmented = &segmented.decoded;
        let frames = source.frames();
        assert!(
            (frames..frames + 44_100 / 4).contains(&segmented.frames()),
            "{} frames for the source's {frames}",
            segmented.frames()
        );
        for channel in 0..2 {
            let (segmented, source) = (segmented.channel(channel), source.channel(channel));
            let snr = snr_db(&segmented[..frames], &source);
            assert!(
                snr >= DECODERS_AGREE_DB,
                "channel {channel} is {snr:.1} dB above its difference"
            );
            assert!(segmented[frames..].iter().all(|sample| *sample == 0.0));
        }
        anyhow::Ok(())
    }
    .await;
    reset_hls_state_for_test().await;
    checked
}

/// Copying an Opus source into segments keeps its packets, so they decode to what the source
/// does, with at most a packet's padding after it, which segments carry no end trimming for.
#[tokio::test(flavor = "multi_thread")]
async fn copied_opus_segments_decode_as_the_source() -> anyhow::Result<()> {
    let track = whole("melody.opus");
    let library = Library::of(&[track]).await?;
    let checked = async {
        let rendition = library.hls(track, "copy").await?;
        let init = rendition.init().await?;
        let segmented = library.delivered(
            "copied segments".to_string(),
            rendition.media_type(),
            rendition.joined(init),
        );
        segmented.assert_stream(Container::Mp4, Codec::Opus, 48_000, 2);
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

/// Copying Ogg FLAC into segments keeps its packets, which decode to what the source does.
#[tokio::test(flavor = "multi_thread")]
async fn copied_ogg_flac_segments_decode_as_the_source() -> anyhow::Result<()> {
    let track = whole("flac.ogg");
    let library = Library::of(&[track]).await?;
    let checked = async {
        let rendition = library.hls(track, "copy").await?;
        let init = rendition.init().await?;
        let joined = rendition.joined(init);
        let segmented = library.delivered(
            "copied segments".to_string(),
            rendition.media_type(),
            joined.clone(),
        );
        segmented.assert_stream(Container::Mp4, Codec::Flac, 44_100, 2);
        let path = library.scratch("copied-ogg-flac");
        std::fs::write(&path, &joined)?;
        let source = track.input().path();
        assert!(packets(&path) == packets(&source), "the source's packets");
        assert!(
            segmented.decoded.samples == decode(&source, None).samples,
            "the samples differ"
        );
        anyhow::Ok(())
    }
    .await;
    reset_hls_state_for_test().await;
    checked
}

/// Where `segment`, an fMP4 media segment, starts on its track's media timeline: its tfdt.
fn decode_time(segment: &[u8]) -> u64 {
    let at = segment
        .windows(4)
        .position(|window| window == b"tfdt")
        .expect("a tfdt box");
    let time = &segment[at + 8..];
    if segment[at + 4] == 1 {
        u64::from_be_bytes(time[..8].try_into().expect("8 bytes"))
    } else {
        u64::from(u32::from_be_bytes(time[..4].try_into().expect("4 bytes")))
    }
}

/// The AAC-LC frame, whose samples a frame decoded alone, without the one before it to overlap,
/// gets wrong.
const AAC_FRAME: usize = 1_024;

/// Checks that each of `rendition`'s segments after its first, whose track's edit presents its
/// media from `edit` frames in, decodes alone after `init` to the samples `joined`, the whole
/// rendition decoded, has over the interval the edit presents it at, from its decode time to the
/// next segment's, but for its first `edit` frames: [`decode`] leaves those out of the first packet
/// it reads, whatever its time, as it does at the start of a file. No layout of a single
/// timeline presents them alone: they are the output of the segment's first frame, which needs
/// the frame before it, in the segment before, to overlap. Players that apply the edit to every
/// fragment, as Chromium and AVPlayer do, present the whole interval, that frame wrongly. Without
/// an edit, [`decode`] presents that frame too, and the comparison starts after it. `label` names
/// the rendition in failures.
fn check_lone_aac_segments(
    library: &Library,
    rendition: &Rendition,
    init: &[u8],
    joined: &Decoded,
    edit: usize,
    label: &str,
) {
    let channels = joined.channels;
    let times: Vec<usize> = rendition
        .segments
        .iter()
        .map(|(segment, _)| decode_time(&segment.body) as usize)
        .collect();
    for (index, (segment, _)) in rendition.segments.iter().enumerate().skip(1) {
        let label = format!("{label} segment {index}");
        let start = times[index] - edit;
        let end = times
            .get(index + 1)
            .map_or(joined.frames(), |&next| next - edit);
        let alone = library
            .delivered(
                label.clone(),
                segment.content_type.clone(),
                [init, &segment.body].concat(),
            )
            .decoded;
        assert_eq!(
            alone.frames(),
            end - start - edit,
            "{label}: presents {start}..{end} but for its first {edit} frames"
        );
        let skipped = if edit == 0 { AAC_FRAME } else { 0 };
        let from = (start + edit + skipped) * channels;
        assert!(
            alone.samples[skipped * channels..] == joined.samples[from..end * channels],
            "{label}: the samples differ from the rendition's over {start}..{end}"
        );
    }
}

/// Copying AAC-LC into fMP4 keeps its packets: the segments decode to what the source does,
/// with the M4A's priming left out by the edit its own edit list gives, and at most a frame's
/// padding after it, which the segments carry no end trimming for. ADTS has neither priming
/// nor an edit. A segment starts at the packet nearest the time its playlist lists it from,
/// and a later one decodes alone as [`check_lone_aac_segments`] checks, as does one of AAC-LC
/// encoded from the source.
#[tokio::test(flavor = "multi_thread")]
async fn copied_aac_segments_decode_as_the_source() -> anyhow::Result<()> {
    const FRAME: usize = AAC_FRAME;
    let assets = crate::services::transcoding::testing::assets();
    // The long ones, of 6.5 s, fill two segments.
    let inputs = [
        (assets.join("aac.m4a"), FRAME),
        (assets.join("aac-51.m4a"), FRAME),
        (assets.join("aac.aac"), 0),
        (assets.join("aac-pce.aac"), 0),
        (assets.join("aac-51-pce.aac"), 0),
        (assets.join("aac-long.m4a"), FRAME),
        (assets.join("aac-long.aac"), 0),
    ];
    for (path, edit) in inputs {
        let name = path
            .file_name()
            .expect("a name")
            .to_string_lossy()
            .to_string();
        let source = decode(&path, None);
        let channels = source.channels;
        let length_ms = source.frames() as u64 * 1000 / u64::from(source.rate);
        let dir = path.parent().expect("a directory");
        let library = Library::of_file(dir, &name, &name, length_ms).await?;
        let checked = async {
            let rendition = library
                .rendition_of(library.id_of(&name), in_codec("copy"))
                .await?;
            let init = rendition.init().await?;
            let joined = library.delivered(
                format!("{name} segments"),
                String::new(),
                rendition.joined(init.clone()),
            );
            joined.assert_stream(Container::Mp4, Codec::Aac, source.rate, channels);
            joined.assert_profile(Profile::AacLc);
            let (copied, original) = (&joined.decoded.samples, &source.samples);
            assert!(
                copied.len() >= original.len(),
                "{name}: {} samples for {}",
                copied.len(),
                original.len()
            );
            // Past the padding of the last frame and the frame of silence that overlaps it, the
            // silence that fills out the file's stored length decodes to zeros.
            let silence = (original.len() + 2 * FRAME * channels).min(copied.len());
            assert!(
                copied[silence..].iter().all(|&sample| sample == 0),
                "{name}: the filled tail isn't silent"
            );
            assert!(
                copied[..original.len()] == original[..],
                "{name}: the samples differ"
            );

            for (index, (segment, _)) in rendition.segments.iter().enumerate().skip(1) {
                let start = decode_time(&segment.body) as usize - edit;
                let listed: f64 = rendition.segments[..index]
                    .iter()
                    .map(|(_, seconds)| seconds)
                    .sum();
                let placed = start as f64 / f64::from(source.rate);
                assert!(
                    (listed - placed).abs() <= FRAME as f64 / f64::from(source.rate),
                    "{name} segment {index}: listed from {listed} s, placed at {placed} s"
                );
            }
            check_lone_aac_segments(&library, &rendition, &init, &joined.decoded, edit, &name);

            // A bitrate below the source's has it encoded again rather than copied.
            let encoded = library
                .rendition_of(
                    library.id_of(&name),
                    HlsPlaylistOptions {
                        bitrate_bps: Some(32_000),
                        ..in_codec("aac")
                    },
                )
                .await?;
            assert!(
                encoded.segments[0].0.body != rendition.segments[0].0.body,
                "{name}: encoded again"
            );
            let init = encoded.init().await?;
            let joined = library.delivered(
                format!("{name} encoded"),
                String::new(),
                encoded.joined(init.clone()),
            );
            let label = format!("{name} encoded");
            check_lone_aac_segments(&library, &encoded, &init, &joined.decoded, AAC_EDIT, &label);
            anyhow::Ok(())
        }
        .await;
        reset_hls_state_for_test().await;
        checked?;
    }
    Ok(())
}

/// Gives `track`'s source a stored length of `file_duration_ms`, as a file replaced since its
/// last scan leaves it.
async fn store_file_length(
    library: &Library,
    track: Track,
    file_duration_ms: u64,
) -> anyhow::Result<()> {
    use lyra_db::{
        DbAccess,
        DbAccessMut,
    };

    STATE
        .db
        .write(|db| -> anyhow::Result<()> {
            let track_db_id = lyra_db::lookup::find_node_id_by_id(db, library.id(track))?
                .ok_or_else(|| anyhow::anyhow!("no track"))?;
            let sources = db
                .exec(
                    agdb::QueryBuilder::search()
                        .from(track_db_id)
                        .where_()
                        .neighbor()
                        .and()
                        .key("db_element_id")
                        .value("TrackSource")
                        .query(),
                )?
                .ids();
            db.exec_mut(
                agdb::QueryBuilder::insert()
                    .values_uniform([("file_duration_ms", file_duration_ms).into()])
                    .ids(sources)
                    .query(),
            )?;
            Ok(())
        })
        .await
}

/// A file found shorter than its stored length is encoded filled out to it, so each segment its
/// playlist lists is served, unless more is missing than silence fills: 60 seconds at its end.
#[tokio::test(flavor = "multi_thread")]
async fn a_rendition_runs_to_the_stored_length_of_its_file() -> anyhow::Result<()> {
    let library = Library::of(&[LONG]).await?;
    let checked = async {
        // 15 seconds past the 7 the file holds.
        store_file_length(&library, LONG, 22_000).await?;
        let rendition = library.hls(LONG, "aac").await?;
        assert_eq!(rendition.segments.len(), 4, "{}", rendition.playlist);
        let init = rendition.init().await?;
        let delivered = library.delivered(
            "filled segments".to_string(),
            String::new(),
            rendition.joined(init),
        );
        let frames = delivered.decoded.frames();
        assert!(
            (22 * 22_050..22 * 22_050 + MAX_FRAME).contains(&frames),
            "{frames} frames for 22 seconds"
        );
        reset_hls_state_for_test().await;

        // 65 seconds past it.
        store_file_length(&library, LONG, 72_000).await?;
        let playlist = library.hls_playlist(LONG, "aac").await?;
        let last = playlist
            .lines()
            .rfind(|line| line.starts_with("/api/stream/hls/"))
            .expect("a segment");
        let (status, _) = get_segment(last).await?;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        anyhow::Ok(())
    }
    .await;
    reset_hls_state_for_test().await;
    checked
}

/// A transcode that fails is logged with its error as it fails, as one that stops cleanly
/// isn't. The current-thread runtime keeps the job's watcher under the test's log subscriber.
#[tokio::test]
async fn a_failed_transcode_is_logged_with_its_error() -> anyhow::Result<()> {
    let logs = CapturedLogs::default();
    let _logs = logs.capture();
    let library = Library::of(&[LONG]).await?;
    let checked = async {
        store_file_length(&library, LONG, 72_000).await?;
        let playlist = library.hls_playlist(LONG, "aac").await?;
        let first = playlist
            .lines()
            .find(|line| line.starts_with("/api/stream/hls/"))
            .expect("a segment");
        let (_, end) = ended_job(first).await?;
        assert_eq!(end, EncodeState::Failed);
        anyhow::Ok(())
    }
    .await;
    reset_hls_state_for_test().await;
    checked?;
    let logs = logs.text();
    let failures: Vec<&str> = logs
        .lines()
        .filter(|line| line.contains("HLS transcode"))
        .collect();
    assert_eq!(failures.len(), 1, "{logs}");
    assert!(
        failures[0].contains("HLS transcode failed")
            && failures[0].contains("error=failed to decode input: the audio ends"),
        "{logs}"
    );
    Ok(())
}

/// A copy found shorter than its file's stored length is filled out to it with silence in the
/// source's own codec, so each listed segment holds the media its playlist lists. The silence
/// written frame by frame, FLAC's, ALAC's and AAC-LC's, decodes to exact zeros, after the frame
/// of a lossy codec that overlaps the audio before it; the encoders' MP3 and Opus silence to
/// near them.
#[tokio::test(flavor = "multi_thread")]
async fn a_copy_runs_to_the_stored_length_of_its_file() -> anyhow::Result<()> {
    for (input, container, codec, fidelity) in [
        (
            "mp3-cbr.mp3",
            Container::MpegTs,
            Codec::Mp3,
            Fidelity::Lossy(18.0),
        ),
        (
            "mp3-vbr.mp3",
            Container::MpegTs,
            Codec::Mp3,
            Fidelity::Lossy(18.0),
        ),
        ("aac.m4a", Container::Mp4, Codec::Aac, Fidelity::Lossy(18.0)),
        ("aac.aac", Container::Mp4, Codec::Aac, Fidelity::Lossy(18.0)),
        (
            "aac-51.m4a",
            Container::Mp4,
            Codec::Aac,
            Fidelity::Lossy(15.0),
        ),
        (
            "aac-pce.aac",
            Container::Mp4,
            Codec::Aac,
            Fidelity::Lossy(15.0),
        ),
        (
            "aac-51-pce.aac",
            Container::Mp4,
            Codec::Aac,
            Fidelity::Lossy(15.0),
        ),
        (
            "flac-16.flac",
            Container::Mp4,
            Codec::Flac,
            Fidelity::Exact(16),
        ),
        (
            "flac-24-96k.flac",
            Container::Mp4,
            Codec::Flac,
            Fidelity::Exact(24),
        ),
        (
            "flac-32.flac",
            Container::Mp4,
            Codec::Flac,
            Fidelity::Exact(32),
        ),
        (
            "flac-51.flac",
            Container::Mp4,
            Codec::Flac,
            Fidelity::Exact(16),
        ),
        (
            "flac-variable.flac",
            Container::Mp4,
            Codec::Flac,
            Fidelity::Exact(16),
        ),
        (
            "alac-16.m4a",
            Container::Mp4,
            Codec::Alac,
            Fidelity::Exact(16),
        ),
        (
            "alac-24.m4a",
            Container::Mp4,
            Codec::Alac,
            Fidelity::Exact(24),
        ),
        (
            "alac-mono.m4a",
            Container::Mp4,
            Codec::Alac,
            Fidelity::Exact(16),
        ),
        (
            "alac-51.m4a",
            Container::Mp4,
            Codec::Alac,
            Fidelity::Exact(16),
        ),
        (
            "opus-stereo.opus",
            Container::Mp4,
            Codec::Opus,
            Fidelity::Lossy(18.0),
        ),
        (
            "opus-51.opus",
            Container::Mp4,
            Codec::Opus,
            Fidelity::Lossy(15.0),
        ),
    ] {
        let track = whole(input);
        let library = Library::of(&[track]).await?;
        let checked = async {
            let clip = track.input().clip;
            let stored_ms = (clip.seconds() * 1000.0).round() as u64 + 5_900;
            store_file_length(&library, track, stored_ms).await?;
            let rendition = library.hls(track, "copy").await?;
            assert_eq!(
                rendition.segments.len() as u64,
                lyra_transcode::hls_segment_count(stored_ms, HLS_SEGMENT_TIME_SECONDS),
                "{input}: {}",
                rendition.playlist
            );
            let init = rendition.init().await?;
            check_segments(
                &library,
                &rendition,
                &init,
                input,
                container == Container::Mp4,
                0,
            );

            let delivered = library.delivered(
                format!("{input} segments"),
                rendition.media_type(),
                rendition.joined(init),
            );
            let decoded = &delivered.decoded;
            delivered.assert_stream(container, codec, decoded.rate, clip.channels);
            let stored_frames = (stored_ms * u64::from(decoded.rate) / 1000) as usize;
            assert!(
                (stored_frames..=stored_frames + MAX_PRIMING + MAX_FRAME)
                    .contains(&decoded.frames()),
                "{input}: {} frames for the {stored_frames} stored",
                decoded.frames()
            );

            let lossless = matches!(fidelity, Fidelity::Exact(_));
            let (length, padding) = if lossless {
                (Length::Exact, 0)
            } else {
                (Length::Padded(MAX_FRAME), MAX_FRAME)
            };
            let source_frames = track.frames().1 * decoded.rate as usize / clip.rate as usize;
            let head = Decoded {
                samples: decoded.samples[..(source_frames + padding) * clip.channels].to_vec(),
                ..decoded.clone()
            };
            assert_audio(
                &delivered.label,
                &head,
                track.input(),
                track.frames(),
                length,
                fidelity,
            );
            // Past the source's frames, its priming, the padding of its last frame and the
            // frame of silence that overlaps it.
            let (silence, peak) = match codec {
                Codec::Flac | Codec::Alac => (source_frames, 0),
                Codec::Aac => (source_frames + 3 * 1_024, 0),
                _ => (source_frames + MAX_PRIMING + 2 * MAX_FRAME, 1 << 16),
            };
            let loudest = decoded.samples[silence * clip.channels..]
                .iter()
                .map(|sample| sample.unsigned_abs())
                .max();
            assert!(
                loudest.is_some_and(|loudest| loudest <= peak),
                "{input}: the filled tail peaks at {loudest:?}"
            );
            anyhow::Ok(())
        }
        .await;
        reset_hls_state_for_test().await;
        checked?;
    }
    Ok(())
}

/// FLAC whose blocks last a third of a second or longer, here 32,768 samples at 8 kHz, would be cut
/// seconds from where a copy's playlist lists its segments, so a request for a copy encodes it
/// in FLAC again, listed as it is cut.
#[tokio::test(flavor = "multi_thread")]
async fn flac_of_long_blocks_is_encoded_again_as_listed() -> anyhow::Result<()> {
    let assets = crate::services::transcoding::testing::assets();
    let library = Library::of_file(&assets, "blocks", "flac-long-blocks.flac", 7_000).await?;
    let checked = async {
        let rendition = library
            .rendition_of(library.id_of("blocks"), in_codec("copy"))
            .await?;
        let init = rendition.init().await?;
        // A copy's init segment declares the source's blocks; an encode, its own.
        let at = init
            .windows(4)
            .position(|window| window == b"dfLa")
            .expect("a dfLa box");
        let max_block = u16::from_be_bytes([init[at + 14], init[at + 15]]);
        assert!(u32::from(max_block) <= LONGEST_CODEC_FRAME, "{max_block}");
        let listed: Vec<f64> = rendition
            .segments
            .iter()
            .map(|(_, listed)| *listed)
            .collect();
        assert_eq!(listed.len(), 2, "{}", rendition.playlist);
        check_segments(
            &library,
            &rendition,
            &init,
            "flac-long-blocks.flac",
            true,
            0,
        );
        anyhow::Ok(())
    }
    .await;
    reset_hls_state_for_test().await;
    checked
}

/// FLAC whose first packet starts before its track does can't be copied into segments that
/// present only the track, so a request for a copy encodes it in FLAC again.
#[tokio::test(flavor = "multi_thread")]
async fn flac_starting_before_its_track_is_encoded_again() -> anyhow::Result<()> {
    let assets = crate::services::transcoding::testing::assets();
    let library = Library::of_file(&assets, "edited", "flac-edited.m4a", 1_671).await?;
    let checked = async {
        let rendition = library
            .rendition_of(library.id_of("edited"), in_codec("copy"))
            .await?;
        let init = rendition.init().await?;
        // The source's blocks hold 2,640 samples; an encode's, others.
        let at = init
            .windows(4)
            .position(|window| window == b"dfLa")
            .expect("a dfLa box");
        let max_block = u16::from_be_bytes([init[at + 14], init[at + 15]]);
        assert_ne!(max_block, 2_640);
        check_segments(&library, &rendition, &init, "flac-edited.m4a", true, 0);
        anyhow::Ok(())
    }
    .await;
    reset_hls_state_for_test().await;
    checked
}

/// The packets of `path`, a native FLAC file: where each starts and how many bytes it holds.
fn packet_spans(path: &Path) -> Vec<(usize, usize)> {
    let bytes = std::fs::read(path).expect("the file");
    let mut at = 0;
    packets(path)
        .iter()
        .map(|packet| {
            at += bytes[at..]
                .windows(packet.len())
                .position(|window| window == packet.as_slice())
                .expect("the packet in the file");
            let span = (at, packet.len());
            at += packet.len();
            span
        })
        .collect()
}

/// A copy of a FLAC file that lost frames from its middle fills the gap with silence of exactly
/// its length, in frames numbered as the file numbers its own, and leaves the audio around it
/// as it was: of fixed blocks, of 32-bit samples, and of variable blocks.
#[tokio::test(flavor = "multi_thread")]
async fn a_gap_in_a_copied_file_is_filled_with_silence() -> anyhow::Result<()> {
    for (input, dropped) in [
        ("flac-16.flac", 3..5),
        ("flac-32.flac", 0..1),
        ("flac-variable.flac", 1..2),
    ] {
        let original = find_input(input).path();
        let source = decode(&original, None);
        let bytes = std::fs::read(&original)?;
        let spans = packet_spans(&original);
        let start = |packet: usize| spans.get(packet).map_or(bytes.len(), |&(pos, _)| pos);
        // The frames the file holds before its packet `packet`.
        let frames_before = |packet: usize| -> anyhow::Result<usize> {
            let dir = tempfile::tempdir()?;
            let path = dir.path().join("head.flac");
            std::fs::write(&path, &bytes[..start(packet)])?;
            Ok(if packet == 0 {
                0
            } else {
                decode(&path, None).frames()
            })
        };
        let gap_start = frames_before(dropped.start)?;
        let gap = frames_before(dropped.end)? - gap_start;
        let dir = tempfile::tempdir()?;
        let mut gapped = bytes[..start(dropped.start)].to_vec();
        gapped.extend_from_slice(&bytes[start(dropped.end)..]);
        std::fs::write(dir.path().join(input), &gapped)?;

        let length_ms = source.frames() as u64 * 1000 / u64::from(source.rate);
        let library = Library::of_file(dir.path(), "gapped", input, length_ms).await?;
        let checked = async {
            let rendition = library
                .rendition_of(library.id_of("gapped"), in_codec("copy"))
                .await?;
            let init = rendition.init().await?;
            let delivered = library.delivered(
                format!("{input} gapped"),
                String::new(),
                rendition.joined(init),
            );
            let channels = source.channels;
            let (copied, source) = (&delivered.decoded.samples, &source.samples);
            let (from, to) = (gap_start * channels, (gap_start + gap) * channels);
            assert!(gap > 0, "{input}: frames were dropped");
            assert_eq!(copied.len(), source.len(), "{input}: length");
            assert!(
                copied[..from] == source[..from],
                "{input}: the audio before the gap"
            );
            assert!(
                copied[from..to].iter().all(|&sample| sample == 0),
                "{input}: the gap"
            );
            assert!(
                copied[to..] == source[to..],
                "{input}: the audio after the gap"
            );
            anyhow::Ok(())
        }
        .await;
        reset_hls_state_for_test().await;
        checked?;
    }
    Ok(())
}

/// Playlists requested together for a track with no job yet share the one job the first starts,
/// and each session is served from it.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_first_playlists_share_one_job() -> anyhow::Result<()> {
    let library = Library::of(&[LONG]).await?;
    reset_hls_state_for_test().await;
    let checked = async {
        let (first, second) = tokio::join!(
            library.hls_playlist(LONG, "flac"),
            library.hls_playlist(LONG, "flac")
        );
        let uri = |playlist: &str| {
            playlist
                .lines()
                .find(|line| line.starts_with("/api/stream/hls/"))
                .expect("a segment")
                .to_string()
        };
        let (first, second) = (uri(&first?), uri(&second?));
        assert_ne!(first, second, "each playlist has a session of its own");
        let (first_dir, _) = session_job(&first).await?;
        let (second_dir, _) = session_job(&second).await?;
        assert_eq!(first_dir, second_dir, "both sessions are on one job");
        assert_eq!(HLS_JOBS.read().await.len(), 1);
        assert_eq!(
            fetch_segment(&first).await?.body,
            fetch_segment(&second).await?.body
        );
        anyhow::Ok(())
    }
    .await;
    reset_hls_state_for_test().await;
    checked
}

/// A job whose transcode failed is replaced by a new one for the next playlist, which its
/// earlier sessions move to as well.
#[tokio::test(flavor = "multi_thread")]
async fn a_failed_job_is_replaced_for_new_playback() -> anyhow::Result<()> {
    let library = Library::of(&[LONG]).await?;
    reset_hls_state_for_test().await;
    let checked = async {
        let first = library.hls_playlist(LONG, "flac").await?;
        let first_uri = first
            .lines()
            .find(|line| line.starts_with("/api/stream/hls/"))
            .expect("a segment")
            .to_string();
        let (failed_dir, _) = ended_job(&first_uri).await?;
        let failed = session_job_progress(&first_uri).await?;
        failed.send_modify(|progress| progress.state = EncodeState::Failed);

        let rendition = library.hls(LONG, "flac").await?;
        let (dir, end) = ended_job(&rendition.unlisted).await?;
        assert_eq!(end, EncodeState::Finished);
        assert_ne!(dir, failed_dir, "a new job encodes the new playlist");
        assert_eq!(failed.borrow().state, EncodeState::TornDown);
        assert!(!failed_dir.exists(), "the failed job's files were removed");

        let (served_dir, _) = session_job(&first_uri).await?;
        assert_eq!(served_dir, dir, "the earlier session moved to the new job");
        fetch_segment(&first_uri).await?;
        anyhow::Ok(())
    }
    .await;
    reset_hls_state_for_test().await;
    checked
}

/// A segment ahead of the transcode, as a seek asks for, is answered once the transcode reaches
/// it, however long its input holds it back.
#[tokio::test(flavor = "multi_thread")]
async fn a_segment_ahead_of_the_transcode_is_served_once_reached() -> anyhow::Result<()> {
    use crate::services::transcoding::testing::{
        feed_next_encode,
        gated_input,
        held_from,
        sweep_wav,
    };

    let library = Library::of(&[LONG]).await?;
    reset_hls_state_for_test().await;
    let checked = async {
        let (_, wav) = sweep_wav(10);
        let mut input = gated_input(&library.scratch("held.wav"), wav, held_from(1));
        feed_next_encode(&assets().join(LONG.input), &input);
        // Opus, which encodes the fed input whatever the source's codec.
        let playlist = library.hls_playlist(LONG, "opus").await?;
        input.opened().await;
        let last = playlist
            .lines()
            .rfind(|line| line.starts_with("/api/stream/hls/"))
            .expect("a segment")
            .to_string();
        assert!(last.ends_with("segment-00001.m4s"), "{playlist}");

        let mut waits = super::super::hls::SEGMENT_WAITS.subscribe();
        let seen = *waits.borrow_and_update();
        let request = tokio::spawn({
            let last = last.clone();
            async move { fetch_segment(&last).await }
        });
        tokio::time::timeout(
            Duration::from_secs(60),
            waits.wait_for(|waits| *waits > seen),
        )
        .await
        .map_err(|_| anyhow::anyhow!("the request never waited"))??;
        let (_, progress) = session_job(&last).await?;
        assert!(
            !progress
                .borrow()
                .ready
                .contains(lyra_transcode::HlsFile::Segment(0)),
            "the held transcode completed a segment"
        );
        assert!(
            !request.is_finished(),
            "answered before the segment was written"
        );

        input.release();
        let served = request.await??;
        assert!(
            served.body.windows(4).any(|window| window == b"moof"),
            "the segment holds {} bytes and no fragment",
            served.body.len()
        );
        anyhow::Ok(())
    }
    .await;
    reset_hls_state_for_test().await;
    checked
}

/// `seconds` of quiet noise at 8 kHz, as a mono WAV file.
fn write_long_wav(path: &Path, seconds: u32) -> std::io::Result<()> {
    const RATE: u32 = 8_000;
    let mut noise = 1_u32;
    let data = (0..RATE * seconds)
        .flat_map(|_| {
            noise = noise.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            ((noise >> 26) as i16).to_le_bytes()
        })
        .collect::<Vec<_>>();
    let mut wav = b"RIFF".to_vec();
    wav.extend((36 + data.len() as u32).to_le_bytes());
    wav.extend(b"WAVEfmt ");
    wav.extend(16_u32.to_le_bytes());
    for field in [1_u16, 1] {
        wav.extend(field.to_le_bytes());
    }
    wav.extend(RATE.to_le_bytes());
    wav.extend((RATE * 2).to_le_bytes());
    for field in [2_u16, 16] {
        wav.extend(field.to_le_bytes());
    }
    wav.extend(b"data");
    wav.extend((data.len() as u32).to_le_bytes());
    wav.extend(data);
    std::fs::write(path, wav)
}

/// The transcode of a listener who left after the first segment stops a bounded way ahead,
/// letting its permit go, and goes on to the end once the listener is back.
#[tokio::test(flavor = "multi_thread")]
async fn an_abandoned_transcode_pauses_until_its_listener_is_back() -> anyhow::Result<()> {
    use crate::services::transcoding::capacity::try_acquire_for;
    use lyra_transcode::HlsFile;

    let dir = tempfile::tempdir()?;
    // 60 segments, of which the first request lets 51 be encoded.
    write_long_wav(&dir.path().join("long.wav"), 360)?;
    let library = Library::of_file(dir.path(), "long", "long.wav", 360_000).await?;
    let checked = async {
        let playlist = library
            .playlist_of(library.id_of("long"), in_codec("flac"))
            .await?;
        let uris: Vec<&str> = playlist
            .lines()
            .filter(|line| line.starts_with("/api/stream/hls/"))
            .collect();
        assert_eq!(uris.len(), 60);
        fetch_segment(uris[0]).await?;
        let (_, mut progress) = session_job(uris[0]).await?;
        let paused = tokio::time::timeout(
            Duration::from_secs(60),
            progress.wait_for(|progress| progress.paused || progress.state != EncodeState::Running),
        )
        .await??
        .clone();
        assert_eq!(paused.state, EncodeState::Running);
        assert!(paused.ready.contains(HlsFile::Segment(50)));
        assert!(!paused.ready.contains(HlsFile::Segment(51)));
        let permits = (0..STATE.config().transcoding.max_concurrent)
            .map_while(|user| try_acquire_for(&Caller::User(format!("holder-{user}"))).ok())
            .count();
        assert_eq!(
            permits,
            STATE.config().transcoding.max_concurrent as usize,
            "the paused transcode holds a permit"
        );

        // Within what the transcode reaches soon, which goes on to the end.
        fetch_segment(uris[53]).await?;
        assert_eq!(ended_job(uris[0]).await?.1, EncodeState::Finished);
        anyhow::Ok(())
    }
    .await;
    reset_hls_state_for_test().await;
    checked
}

/// A seek far ahead starts a transcode there, whose segments join those of the first: the same,
/// of a lossless codec, as one transcode of the whole makes. Those between are completed only
/// once asked for.
#[tokio::test(flavor = "multi_thread")]
async fn a_seek_is_transcoded_from_where_it_goes() -> anyhow::Result<()> {
    use lyra_transcode::HlsFile;

    let dir = tempfile::tempdir()?;
    // 200 segments, of which the first request lets 51 be encoded.
    write_long_wav(&dir.path().join("long.wav"), 1_200)?;
    let library = Library::of_file(dir.path(), "long", "long.wav", 1_200_000).await?;
    let checked = async {
        let playlist = library
            .playlist_of(library.id_of("long"), in_codec("flac"))
            .await?;
        let uris: Vec<&str> = playlist
            .lines()
            .filter(|line| line.starts_with("/api/stream/hls/"))
            .collect();
        assert_eq!(uris.len(), 200);
        let init = playlist
            .lines()
            .find_map(|line| line.strip_prefix("#EXT-X-MAP:URI=\""))
            .expect("an init segment")
            .trim_end_matches('"');
        let first_init = fetch_segment(init).await?.body;
        let (_, progress) = session_job(uris[0]).await?;
        let ready = |index: u64| progress.borrow().ready.contains(HlsFile::Segment(index));

        let mut fetched = std::collections::BTreeMap::new();
        for index in [180, 199, 120, 121, 0, 119] {
            let body = fetch_segment(uris[index]).await?.body;
            fetched.insert(index, body);
        }
        for index in [60, 90, 110] {
            assert!(!ready(index), "segment {index} was completed unasked");
        }
        assert_eq!(fetch_segment(init).await?.body, first_init);

        let whole = tempfile::tempdir()?;
        let output = lyra_transcode::Output::hls(
            whole.path(),
            lyra_transcode::HlsSegmentType::FragmentedMp4,
            6,
        )
        .codec(lyra_transcode::AudioCodec::Flac);
        lyra_transcode::Transcode::new(dir.path().join("long.wav"), output)
            .end_ms(Some(1_200_000))
            .start()?
            .wait()?;
        for (index, body) in &fetched {
            let linear = std::fs::read(whole.path().join(format!("segment-{index:05}.m4s")))?;
            assert!(*body == linear, "segment {index} is not the linear one");
        }

        // Asked for all, the job ends once the last gap is closed.
        for uri in &uris {
            fetch_segment(uri).await?;
        }
        assert_eq!(ended_job(uris[0]).await?.1, EncodeState::Finished);
        anyhow::Ok(())
    }
    .await;
    reset_hls_state_for_test().await;
    checked
}

/// A codec whose encoder can't start within a rendition is encoded from its start to a seek.
#[tokio::test(flavor = "multi_thread")]
async fn a_seek_in_he_aac_is_transcoded_to_from_the_start() -> anyhow::Result<()> {
    use lyra_transcode::HlsFile;

    let dir = tempfile::tempdir()?;
    write_long_wav(&dir.path().join("long.wav"), 60)?;
    let library = Library::of_file(dir.path(), "long", "long.wav", 60_000).await?;
    let checked = async {
        let playlist = library
            .playlist_of(library.id_of("long"), in_codec("he_aac"))
            .await?;
        let last = playlist
            .lines()
            .rfind(|line| line.starts_with("/api/stream/hls/"))
            .expect("a segment");
        fetch_segment(last).await?;
        let (_, progress) = session_job(last).await?;
        assert!((0..10).all(|index| progress.borrow().ready.contains(HlsFile::Segment(index))));
        anyhow::Ok(())
    }
    .await;
    reset_hls_state_for_test().await;
    checked
}

/// A client fetches the init segment as soon as it has the playlist, which may be before the
/// transcode has written it, and gets it whole.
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

/// The files this process has open at `path`.
#[cfg(target_os = "linux")]
fn open_at(path: &Path) -> usize {
    std::fs::read_dir("/proc/self/fd")
        .expect("the open files")
        .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
        .filter(|target| target == path)
        .count()
}

/// The path of the first segment of a rendition of `library`'s only track from `start_ms` on,
/// and the job's progress once its transcode has paused.
#[cfg(target_os = "linux")]
async fn paused_rendition(
    library: &Library,
    start_ms: u64,
) -> anyhow::Result<(String, tokio::sync::watch::Receiver<HlsProgress>)> {
    let options = HlsPlaylistOptions {
        start_offset_ms: Some(start_ms),
        ..in_codec("flac")
    };
    let playlist = library.playlist_of(library.id_of("long"), options).await?;
    let first = (playlist.lines())
        .find(|line| line.starts_with("/api/stream/hls/"))
        .expect("a segment")
        .to_string();
    fetch_segment(&first).await?;
    let (_, mut progress) = session_job(&first).await?;
    tokio::time::timeout(
        Duration::from_secs(60),
        progress.wait_for(|progress| progress.paused),
    )
    .await??;
    Ok((first, progress))
}

/// Playing one long track after another leaves only so many transcodes alive, and a listener
/// back at one that was retired gets the rest of it, as one transcode of the whole makes it.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn paused_transcodes_are_bounded_and_go_on_once_retired() -> anyhow::Result<()> {
    use futures::{
        StreamExt,
        TryStreamExt,
    };

    use crate::services::hls::pace::MAX_PAUSED;

    let dir = tempfile::tempdir()?;
    let path = dir.path().canonicalize()?.join("long.wav");
    write_long_wav(&path, 330)?;
    let library = Library::of_file(dir.path(), "long", "long.wav", 330_000).await?;
    let checked = async {
        let (first, _) = paused_rendition(&library, 0).await?;
        assert_eq!(open_at(&path), 1);
        futures::stream::iter(1..=MAX_PAUSED as u64 + 3)
            .map(|start_ms| paused_rendition(&library, start_ms))
            .buffer_unordered(4)
            .try_collect::<Vec<_>>()
            .await?;
        tokio::time::timeout(Duration::from_secs(60), async {
            while open_at(&path) > MAX_PAUSED {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .map_err(|_| anyhow::anyhow!("{} transcodes are alive", open_at(&path)))?;
        assert_eq!(open_at(&path), MAX_PAUSED);

        let last = first.replace("segment-00000", "segment-00054");
        let served = fetch_segment(&last).await?.body;
        let whole = tempfile::tempdir()?;
        let output = lyra_transcode::Output::hls(
            whole.path(),
            lyra_transcode::HlsSegmentType::FragmentedMp4,
            6,
        )
        .codec(lyra_transcode::AudioCodec::Flac);
        lyra_transcode::Transcode::new(&path, output)
            .end_ms(Some(330_000))
            .start()?
            .wait()?;
        let linear = std::fs::read(whole.path().join("segment-00054.m4s"))?;
        assert!(served == linear, "the segment is not the linear one");
        anyhow::Ok(())
    }
    .await;
    reset_hls_state_for_test().await;
    checked
}

/// A track's file replaced during playback, as a tag editor does, is never joined to what was
/// transcoded of the one before it: what was is still served, the rest is gone, and a new
/// playlist is of the new file.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread")]
async fn a_transcode_never_goes_on_with_a_file_put_in_place_of_its_own() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("long.wav");
    write_long_wav(&path, 330)?;
    let library = Library::of_file(dir.path(), "long", "long.wav", 330_000).await?;
    let checked = async {
        let (first, _) = paused_rendition(&library, 0).await?;
        let before = fetch_segment(&first).await?.body;
        let retagged = dir.path().join("retagged.wav");
        std::fs::copy(&path, &retagged)?;
        std::fs::rename(&retagged, &path)?;

        // The file is opened again only by another transcode.
        session_demand(&first).await?.retire();
        let last = first.replace("segment-00000", "segment-00054");
        assert_eq!(get_segment(&last).await?.0, StatusCode::GONE);
        assert!(fetch_segment(&first).await?.body == before);

        let (again, _) = paused_rendition(&library, 0).await?;
        assert_ne!(session_job(&again).await?.0, session_job(&first).await?.0);
        fetch_segment(&again.replace("segment-00000", "segment-00054")).await?;
        anyhow::Ok(())
    }
    .await;
    reset_hls_state_for_test().await;
    checked
}

/// A seek after the track's file was replaced isn't answered from the new file.
#[tokio::test(flavor = "multi_thread")]
async fn a_seek_never_reads_a_file_put_in_place_of_the_tracks() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("long.wav");
    // 100 segments, of which the first request lets 51 be encoded.
    write_long_wav(&path, 600)?;
    let library = Library::of_file(dir.path(), "long", "long.wav", 600_000).await?;
    let checked = async {
        let playlist = library
            .playlist_of(library.id_of("long"), in_codec("flac"))
            .await?;
        let uris: Vec<&str> = (playlist.lines())
            .filter(|line| line.starts_with("/api/stream/hls/"))
            .collect();
        fetch_segment(uris[0]).await?;
        let retagged = dir.path().join("retagged.wav");
        std::fs::copy(&path, &retagged)?;
        std::fs::rename(&retagged, &path)?;

        assert_eq!(get_segment(uris[99]).await?.0, StatusCode::GONE);
        fetch_segment(uris[0]).await?;
        anyhow::Ok(())
    }
    .await;
    reset_hls_state_for_test().await;
    checked
}
