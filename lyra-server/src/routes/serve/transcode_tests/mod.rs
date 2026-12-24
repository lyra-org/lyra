// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! What the stream, download and HLS routes deliver for each input and request, read back and
//! checked against the signals the inputs were made from.

mod hls;
mod inputs;
mod knobs;
mod outputs;
mod ranges;
mod remux;
mod routers;
mod unfinished;

use std::path::{
    Path,
    PathBuf,
};

use axum::http::{
    HeaderMap,
    Method,
    StatusCode,
    header::CONTENT_TYPE,
};

use crate::{
    services::{
        STATE,
        auth::caller::Caller,
        delivery::{
            DeliveryTarget,
            ServeTrackOptions,
            TrackAccess,
        },
        testing::{
            RuntimeTestGuard,
            runtime_test_lock,
        },
        transcoding::testing::{
            Codec,
            Container,
            DECODERS_AGREE_DB,
            Decoded,
            Fidelity,
            Input,
            Length,
            MAX_FRAME,
            MAX_PADDING,
            MAX_PRIMING,
            Probed,
            Profile,
            assert_audio,
            assets,
            best_match,
            decode,
            find_input,
            packets,
            read,
            snr_db,
        },
    },
    testing::Fixture,
};

/// A track of the library a test serves from: `input`, or the part of it between two offsets in
/// milliseconds, as a cue sheet places a track.
#[derive(Debug, Clone, Copy)]
pub(super) struct Track {
    pub(super) input: &'static str,
    pub(super) range_ms: Option<(u64, u64)>,
}

pub(super) const fn whole(input: &'static str) -> Track {
    Track {
        input,
        range_ms: None,
    }
}

pub(super) const fn part(input: &'static str, start_ms: u64, end_ms: u64) -> Track {
    Track {
        input,
        range_ms: Some((start_ms, end_ms)),
    }
}

impl Track {
    pub(super) fn input(&self) -> &'static Input {
        find_input(self.input)
    }

    /// The first frame and frame count of the track's audio in its input.
    pub(super) fn frames(&self) -> (usize, usize) {
        let clip = self.input().clip;
        match self.range_ms {
            None => (0, clip.frames),
            Some((start_ms, end_ms)) => {
                let frame = |ms: u64| (ms * u64::from(clip.rate)).div_ceil(1000) as usize;
                (frame(start_ms), frame(end_ms) - frame(start_ms))
            }
        }
    }

    fn key(&self) -> String {
        match self.range_ms {
            None => self.input.to_string(),
            Some((start_ms, end_ms)) => format!("{}@{start_ms}-{end_ms}", self.input),
        }
    }
}

/// The services runtime over a library holding `tracks`, for one test.
pub(super) struct Library {
    _guard: RuntimeTestGuard,
    dir: PathBuf,
    ids: Vec<(String, String)>,
}

impl Library {
    pub(super) async fn of(tracks: &[Track]) -> anyhow::Result<Self> {
        let entries = tracks
            .iter()
            .map(|track| {
                let clip = track.input().clip;
                let mut entry = serde_json::json!({
                    "key": track.key(),
                    "title": track.key(),
                    "release": "release",
                    "file": track.input,
                    "duration_ms": (clip.seconds() * 1000.0).round() as u64,
                });
                if let Some((start_ms, end_ms)) = track.range_ms {
                    entry["start_ms"] = start_ms.into();
                    entry["end_ms"] = end_ms.into();
                    entry["duration_ms"] = (end_ms - start_ms).into();
                }
                entry
            })
            .collect();
        Self::seeded(&assets(), entries).await
    }

    /// The library in `dir` holding one track, `key`, of the file `name` there, which lasts
    /// `duration_ms`.
    pub(super) async fn of_file(
        dir: &Path,
        key: &str,
        name: &str,
        duration_ms: u64,
    ) -> anyhow::Result<Self> {
        Self::seeded(
            dir,
            vec![serde_json::json!({
                "key": key,
                "title": key,
                "release": "release",
                "file": name,
                "duration_ms": duration_ms,
            })],
        )
        .await
    }

    /// The library in `dir` holding `tracks`, as a fixture gives them.
    async fn seeded(dir: &Path, tracks: Vec<serde_json::Value>) -> anyhow::Result<Self> {
        let guard = runtime_test_lock().await;
        let scratch = super::tests::initialize_test_runtime().await?;
        let keys: Vec<String> = tracks
            .iter()
            .map(|track| track["key"].as_str().expect("a key").to_string())
            .collect();
        let fixture: Fixture = serde_json::from_value(serde_json::json!({
            "libraries": [{ "key": "music", "name": "Music" }],
            "releases": [{ "key": "release", "title": "Release", "library": "music" }],
            "tracks": tracks,
        }))?;
        let fixture = fixture.in_directory(dir);
        let (seeded, _) = STATE.db.write(|db| fixture.seed(db)).await?;
        let ids = keys
            .into_iter()
            .map(|key| {
                let id = seeded.id(&key).expect("the track is seeded");
                (key, id.to_string())
            })
            .collect();
        Ok(Self {
            _guard: guard,
            dir: scratch,
            ids,
        })
    }

    pub(super) fn id(&self, track: Track) -> &str {
        self.id_of(&track.key())
    }

    /// The id of the track seeded as `key`.
    pub(super) fn id_of(&self, key: &str) -> &str {
        &self
            .ids
            .iter()
            .find(|(seeded, _)| seeded == key)
            .unwrap_or_else(|| panic!("{key} is not in the library"))
            .1
    }

    /// Where a test keeps what it was served.
    pub(super) fn scratch(&self, name: &str) -> PathBuf {
        let dir = self.dir.join("served");
        std::fs::create_dir_all(&dir).expect("the scratch directory is made");
        dir.join(name)
    }

    /// `track` served to `target` with `options`, as a public plugin route serves it, and read
    /// back.
    pub(super) async fn serve(
        &self,
        track: Track,
        options: ServeTrackOptions,
        target: DeliveryTarget,
    ) -> anyhow::Result<Delivered> {
        let label = format!("{} {options:?} {target:?}", track.key());
        let (_, headers, body) = self
            .answer(Method::GET, track, options, target, &HeaderMap::new())
            .await?;
        let content_type = headers
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_string();
        Ok(self.delivered(label, content_type, body))
    }

    /// The status, headers and body a `method` request for `track` with `request` headers is
    /// answered with, served to `target` with `options` as a public plugin route serves it.
    pub(super) async fn answer(
        &self,
        method: Method,
        track: Track,
        options: ServeTrackOptions,
        target: DeliveryTarget,
        request: &HeaderMap,
    ) -> anyhow::Result<(StatusCode, HeaderMap, Vec<u8>)> {
        let response = self
            .respond(method, track, options, target, request)
            .await?;
        let (parts, body) = response.into_parts();
        let body = axum::body::to_bytes(body, usize::MAX).await?;
        Ok((parts.status, parts.headers, body.to_vec()))
    }

    /// The response to a `method` request for `track` with `request` headers, served to `target`
    /// with `options` as a public plugin route serves it, before its body is read.
    pub(super) async fn respond(
        &self,
        method: Method,
        track: Track,
        options: ServeTrackOptions,
        target: DeliveryTarget,
        request: &HeaderMap,
    ) -> anyhow::Result<axum::http::Response<axum::body::Body>> {
        let label = format!("{} {options:?} {target:?}", track.key());
        super::track_response(
            &method,
            request,
            self.id(track),
            &TrackAccess::PublicPluginRoute(Caller::User("listener".to_string())),
            options,
            target,
            false,
        )
        .await
        .map_err(|error| anyhow::anyhow!("{label}: {error:?}"))
    }

    /// Drops every finished transcode, so the next request for one starts its encode afresh.
    pub(super) fn evict_transcodes(&self) {
        for entry in std::fs::read_dir(&STATE.boot.get().transcode_cache_dir)
            .expect("the transcode cache is listed")
        {
            std::fs::remove_file(entry.expect("a cache entry").path())
                .expect("a finished transcode is removed");
        }
    }

    /// `body`, read back.
    pub(super) fn delivered(
        &self,
        label: String,
        content_type: String,
        body: Vec<u8>,
    ) -> Delivered {
        let path = self.scratch(&format!(
            "served-{}",
            SERVED.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::write(&path, &body).expect("the delivery is written");
        let hint = (content_type == "video/mp2t").then_some(Container::MpegTs);
        let (probed, decoded) = read(&path, hint);
        Delivered {
            label,
            content_type,
            probed,
            decoded,
        }
    }
}

/// What a route served.
pub(super) struct Served {
    pub(super) content_type: String,
    pub(super) body: Vec<u8>,
}

static SERVED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

impl Drop for Library {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

/// What a request was served, read back.
pub(super) struct Delivered {
    pub(super) label: String,
    pub(super) content_type: String,
    pub(super) probed: Probed,
    pub(super) decoded: Decoded,
}

pub(super) fn request(format: &str, codec: Option<&str>) -> ServeTrackOptions {
    ServeTrackOptions {
        format: Some(format.to_string()),
        codec: codec.map(str::to_string),
        ..ServeTrackOptions::default()
    }
}

impl Delivered {
    /// Checks the container, codec, sample rate and channel count.
    pub(super) fn assert_stream(
        &self,
        container: Container,
        codec: Codec,
        sample_rate: u32,
        channels: usize,
    ) {
        let probed = &self.probed;
        assert_eq!(
            (
                probed.container,
                probed.codec,
                probed.sample_rate,
                probed.channels
            ),
            (container, codec, sample_rate, channels),
            "{}",
            self.label
        );
    }

    /// Checks the codec profile the stream records.
    pub(super) fn assert_profile(&self, profile: Profile) {
        assert_eq!(self.probed.profile, Some(profile), "{}", self.label);
    }

    /// Checks the bits per sample the stream records.
    pub(super) fn assert_bits(&self, bits: u32) {
        assert_eq!(self.probed.bits, Some(bits), "{}", self.label);
    }

    pub(super) fn assert_content_type(&self, content_type: &str) {
        assert_eq!(self.content_type, content_type, "{}", self.label);
    }

    /// Checks the decoded audio against `track`'s, resampled to the delivery's rate.
    pub(super) fn assert_audio(&self, track: Track, length: Length, fidelity: Fidelity) {
        assert_audio(
            &self.label,
            &self.decoded,
            track.input(),
            track.frames(),
            length,
            fidelity,
        );
    }
}
