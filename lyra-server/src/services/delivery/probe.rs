// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Probes of the encoder that re-encodes a trimmed lossy source in its own codec. Some encoders
//! refuse, or lower, a bitrate depending on the sample rate and channels, which only opening them
//! tells. A probe opens one off the async threads, a few at once, and its answer is kept for every
//! later delivery of an encode configured alike.

use std::{
    collections::HashMap,
    sync::{
        Arc,
        LazyLock,
        Mutex,
    },
};

use lyra_ffmpeg::{
    AudioCodec,
    EncoderProbe,
    Output,
};
use tokio::sync::Semaphore;

use super::{
    DeliveryError,
    ValidatedTrackSource,
    decision::{
        RateControl,
        own_encodes,
    },
};

/// How many probes run at once across the server.
const PROBE_WIDTH: usize = 2;
/// How many answers are kept; past it, one is forgotten for each new one.
const PROBE_CAPACITY: usize = 256;

static PROBE_SLOTS: LazyLock<Arc<Semaphore>> =
    LazyLock::new(|| Arc::new(Semaphore::new(PROBE_WIDTH)));
static PROBED: LazyLock<ProbeMemo> = LazyLock::new(|| ProbeMemo::with_capacity(PROBE_CAPACITY));

/// An encode of a source in its own codec, as its encoder sees it: what a probe opens.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct OwnEncode {
    pub(crate) codec: AudioCodec,
    pub(crate) sample_rate_hz: u32,
    pub(crate) channels: u32,
    pub(crate) rate_control: Option<RateControl>,
}

impl OwnEncode {
    /// Opens this encode's encoder, as a delivery configures it. A missing encoder, or one that
    /// fails to probe, takes nothing.
    fn probe(self) -> Option<EncoderProbe> {
        let format = self.codec.preferred_format()?;
        let mut output = Output::with_callback(|_| 0)
            .audio_format(format)
            .codec(self.codec);
        if let Some(rate_control) = self.rate_control {
            output = rate_control.apply(output);
        }
        output
            .probe_encoder(self.sample_rate_hz, self.channels)
            .unwrap_or_else(|error| {
                tracing::warn!(encode = ?self, %error, "encoder probe failed");
                None
            })
    }
}

/// What the encoder takes of each of a source's own-codec encodes, as probed for it.
#[derive(Debug, Clone, Default)]
pub(crate) struct OwnEncodeProbes(Vec<(OwnEncode, Option<EncoderProbe>)>);

impl OwnEncodeProbes {
    /// What the encoder takes of `encode`; `None` when it refused it or it wasn't probed.
    pub(crate) fn probe(&self, encode: &OwnEncode) -> Option<EncoderProbe> {
        self.0
            .iter()
            .find(|(probed, _)| probed == encode)
            .and_then(|(_, probe)| *probe)
    }
}

/// Probe answers by encode, up to a capacity.
struct ProbeMemo {
    probed: Mutex<HashMap<OwnEncode, Option<EncoderProbe>>>,
    capacity: usize,
}

impl ProbeMemo {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            probed: Mutex::new(HashMap::new()),
            capacity,
        }
    }

    fn get(&self, encode: &OwnEncode) -> Option<Option<EncoderProbe>> {
        self.probed
            .lock()
            .expect("the probe memo is never poisoned")
            .get(encode)
            .copied()
    }

    fn insert(&self, encode: OwnEncode, probe: Option<EncoderProbe>) {
        let mut probed = self
            .probed
            .lock()
            .expect("the probe memo is never poisoned");
        if probed.len() >= self.capacity
            && !probed.contains_key(&encode)
            && let Some(forgotten) = probed.keys().next().copied()
        {
            probed.remove(&forgotten);
        }
        probed.insert(encode, probe);
    }
}

/// `source` with its own-codec encodes probed, for a delivery decision to read: remembered
/// answers, and new probes on a bounded number of blocking threads.
pub(crate) async fn probe_own_encodes(
    mut source: ValidatedTrackSource,
) -> Result<ValidatedTrackSource, DeliveryError> {
    let mut probes = Vec::new();
    for encode in own_encodes(&source)? {
        let probe = match PROBED.get(&encode) {
            Some(probe) => probe,
            None => {
                let slot = Arc::clone(&PROBE_SLOTS)
                    .acquire_owned()
                    .await
                    .expect("the probe semaphore is never closed");
                let probe = tokio::task::spawn_blocking(move || {
                    let _slot = slot;
                    encode.probe()
                })
                .await
                .map_err(|err| anyhow::anyhow!("encoder probe task panicked: {err}"))?;
                PROBED.insert(encode, probe);
                probe
            }
        };
        probes.push((encode, probe));
    }
    source.own_encodes = OwnEncodeProbes(probes);
    Ok(source)
}

/// [`probe_own_encodes`] on the calling thread, for tests outside a runtime.
#[cfg(test)]
pub(crate) fn probe_own_encodes_now(mut source: ValidatedTrackSource) -> ValidatedTrackSource {
    let encodes = own_encodes(&source).expect("the source's own encodes resolve");
    source.own_encodes = OwnEncodeProbes(
        encodes
            .into_iter()
            .map(|encode| (encode, encode.probe()))
            .collect(),
    );
    source
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::playback_sources::SourceVersion;

    fn trimmed_mp3() -> ValidatedTrackSource {
        ValidatedTrackSource {
            source_id: agdb::DbId(2),
            source_public_id: "source-pub-2".to_string(),
            version: SourceVersion::fixed("source-pub-2"),
            track_public_id: "track-pub-test".to_string(),
            input_path: "track.mp3".to_string(),
            entry_format: Some(lyra_ffmpeg::AudioFormat::Mp3),
            source_codec: Some(AudioCodec::Mp3),
            full_path: std::path::PathBuf::from("track.mp3"),
            start_ms: Some(1_000),
            end_ms: Some(5_000),
            format: lyra_db::track_sources::SourceFormat {
                sample_rate_hz: Some(44_100),
                channel_count: Some(2),
                bitrate_bps: Some(257_000),
                file_duration_ms: Some(20_000),
                ..Default::default()
            },
            own_encodes: OwnEncodeProbes::default(),
        }
    }

    #[tokio::test]
    async fn probes_are_remembered_by_encode() {
        let source = probe_own_encodes(trimmed_mp3()).await.expect("probes");
        let encodes = own_encodes(&source).expect("encodes");
        assert!(!encodes.is_empty());
        for encode in &encodes {
            assert!(source.own_encodes.probe(encode).is_some(), "{encode:?}");
            assert_eq!(PROBED.get(encode), Some(source.own_encodes.probe(encode)));
        }

        let untrimmed = ValidatedTrackSource {
            start_ms: None,
            end_ms: None,
            ..trimmed_mp3()
        };
        assert!(own_encodes(&untrimmed).expect("encodes").is_empty());
    }

    #[test]
    #[cfg_attr(miri, ignore = "requires FFmpeg C APIs")]
    fn own_codec_encodes_are_taken_at_common_rates() {
        for codec in [
            AudioCodec::Mp3,
            AudioCodec::Aac,
            AudioCodec::Vorbis,
            AudioCodec::Opus,
        ] {
            for (source_hz, channels) in [(44_100, 1), (44_100, 2), (48_000, 1), (48_000, 2)] {
                let sample_rate_hz = codec
                    .encoded_sample_rate_hz(source_hz, None)
                    .expect("the codec encodes the rate");
                for rate_control in [
                    RateControl::TargetBitrate { bitrate_kbps: 192 },
                    RateControl::TargetBitrate { bitrate_kbps: 96 },
                    RateControl::resolve(codec, 128, Some(channels), true),
                ] {
                    let encode = OwnEncode {
                        codec,
                        sample_rate_hz,
                        channels,
                        rate_control: Some(rate_control),
                    };
                    let probe = encode
                        .probe()
                        .unwrap_or_else(|| panic!("{encode:?} is refused"));
                    match rate_control {
                        RateControl::TargetBitrate { bitrate_kbps } => assert!(
                            probe
                                .bitrate_bps
                                .is_some_and(|bps| bps > 0 && bps <= bitrate_kbps * 1000),
                            "{encode:?}: {probe:?}"
                        ),
                        RateControl::Quality(_) => {
                            assert_eq!(probe.bitrate_bps, None, "{encode:?}")
                        }
                        RateControl::Abr { .. } => {}
                    }
                }
            }
        }
    }

    #[test]
    fn the_memo_forgets_past_its_capacity() {
        let encode = |sample_rate_hz| OwnEncode {
            codec: AudioCodec::Mp3,
            sample_rate_hz,
            channels: 2,
            rate_control: None,
        };
        let memo = ProbeMemo::with_capacity(4);
        for rate in 0..8 {
            memo.insert(encode(rate), None);
        }
        assert_eq!(memo.probed.lock().expect("memo").len(), 4);
        assert_eq!(memo.get(&encode(7)), Some(None));
    }
}
