// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_transcode::{
    AudioCodec,
    HlsSegmentType,
    HlsSegments,
    Output,
};
use std::path::Path as FsPath;

use super::HlsError;
use crate::services::delivery::{
    ValidatedTrackSource,
    decision::EncoderSettings,
};

pub(crate) const HLS_SEGMENT_TIME_SECONDS: u32 = 6;
/// The codecs HLS encodes, which [`HlsCodecProfile::from_requested`] takes.
pub(crate) const HLS_CODECS: &[AudioCodec] = &[
    AudioCodec::Aac,
    AudioCodec::HeAac,
    AudioCodec::Alac,
    AudioCodec::Flac,
    AudioCodec::Mp3,
    AudioCodec::Opus,
];

/// [`HLS_CODECS`] by name, comma-separated.
pub(crate) fn hls_codec_names() -> String {
    HLS_CODECS
        .iter()
        .map(AudioCodec::as_str)
        .collect::<Vec<_>>()
        .join(", ")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct HlsCodecProfile {
    pub(crate) codec: AudioCodec,
    pub(crate) is_copy: bool,
    pub(crate) segment_type: HlsSegmentType,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct HlsOutputConfig {
    pub(crate) profile: HlsCodecProfile,
    /// What the encoder is given; nothing for a copy.
    pub(crate) encoder: EncoderSettings,
}

impl HlsOutputConfig {
    /// The output of a copy with `profile`, one of [`HlsCodecProfile::for_copy_source`].
    pub(crate) fn copy(profile: HlsCodecProfile) -> Self {
        Self {
            profile,
            encoder: EncoderSettings::default(),
        }
    }
}

impl HlsCodecProfile {
    pub(crate) fn segment_name(&self, index: u64) -> String {
        self.segment_type.segment_name(index)
    }

    pub(crate) fn init_segment(&self) -> Option<&'static str> {
        self.segment_type.init_segment()
    }

    /// Whether each segment decodes without the one before it. A copied MP3 frame may begin
    /// its data in the frames before it, which an encode starts each segment without.
    pub(crate) fn independent_segments(&self) -> bool {
        !(self.is_copy && self.codec == AudioCodec::Mp3)
    }

    /// About how many segments an encode completes in the time another takes to start at one of
    /// the rendition's. MP3's encoder, at the 44.1 kHz most sources have, starts only every 16
    /// segments, and encodes from there.
    pub(crate) fn segments_to_start(&self) -> u64 {
        match self.codec {
            AudioCodec::Mp3 => 16,
            _ => 3,
        }
    }

    pub(crate) fn from_requested(codec: Option<AudioCodec>) -> Result<Self, HlsError> {
        match codec.unwrap_or(AudioCodec::Aac) {
            // The init segment's edit leaves out the encoder's delay, or a copied source's.
            AudioCodec::Aac => Ok(Self {
                codec: AudioCodec::Aac,
                is_copy: false,
                segment_type: HlsSegmentType::FragmentedMp4,
            }),
            // The init segment's configuration signals its spectral band replication and
            // parametric stereo, which a decoder would otherwise find in the frames.
            AudioCodec::HeAac => Ok(Self {
                codec: AudioCodec::HeAac,
                is_copy: false,
                segment_type: HlsSegmentType::FragmentedMp4,
            }),
            AudioCodec::Alac => Ok(Self {
                codec: AudioCodec::Alac,
                is_copy: false,
                segment_type: HlsSegmentType::FragmentedMp4,
            }),
            AudioCodec::Flac => Ok(Self {
                codec: AudioCodec::Flac,
                is_copy: false,
                segment_type: HlsSegmentType::FragmentedMp4,
            }),
            AudioCodec::Opus => Ok(Self {
                codec: AudioCodec::Opus,
                is_copy: false,
                segment_type: HlsSegmentType::FragmentedMp4,
            }),
            AudioCodec::Mp3 => Ok(Self {
                codec: AudioCodec::Mp3,
                is_copy: false,
                segment_type: HlsSegmentType::MpegTs,
            }),
            _ => Err(HlsError::UnsupportedCodec),
        }
    }

    /// The profile of a copy of a source in `codec`. HE-AAC isn't copied: its headers of spectral
    /// band replication and parametric stereo fall where its encoder put them, not on segment
    /// boundaries, so its segments wouldn't each decode alone.
    pub(crate) fn for_copy_source(codec: AudioCodec) -> Result<Self, HlsError> {
        if codec == AudioCodec::HeAac {
            return Err(HlsError::UnsupportedCodec);
        }
        Ok(Self {
            is_copy: true,
            ..Self::from_requested(Some(codec))?
        })
    }

    pub(crate) fn from_requested_codecs(preferred_codecs: &[AudioCodec]) -> Result<Self, HlsError> {
        if preferred_codecs.is_empty() {
            return Self::from_requested(None);
        }

        for codec in preferred_codecs {
            if matches!(codec, AudioCodec::Copy) {
                continue;
            }
            if let Ok(profile) = Self::from_requested(Some(*codec)) {
                return Ok(profile);
            }
        }

        Err(HlsError::UnsupportedCodec)
    }
}

/// The output of an HLS job whose segments go in `dir`.
pub(crate) fn build_hls_output(dir: &FsPath, config: HlsOutputConfig) -> Output {
    let output_codec = if config.profile.is_copy {
        AudioCodec::Copy
    } else {
        config.profile.codec
    };
    config.encoder.apply(
        Output::hls(dir, config.profile.segment_type, HLS_SEGMENT_TIME_SECONDS).codec(output_codec),
    )
}

/// The segments of an HLS rendition of `source` encoded as `config` asks, as its playlist lists
/// them: of the `duration_ms` from its start.
pub(crate) fn hls_segments(
    config: HlsOutputConfig,
    source: &ValidatedTrackSource,
    duration_ms: u64,
) -> Result<HlsSegments, HlsError> {
    let audio = source
        .format
        .sample_rate_hz
        .zip(source.format.channel_count);
    let start_ms = source.start_ms;
    build_hls_output(FsPath::new(""), config)
        .hls_segments(audio, start_ms, start_ms.unwrap_or(0) + duration_ms)
        .map_err(|error| {
            anyhow::Error::new(error)
                .context("failed to time the HLS segments")
                .into()
        })
}

pub(crate) fn hls_media_content_type(segment_path: &FsPath) -> &'static str {
    match segment_path.extension().and_then(|ext| ext.to_str()) {
        Some(ext) if ext.eq_ignore_ascii_case("ts") => "video/mp2t",
        Some(ext) if ext.eq_ignore_ascii_case("m4s") => "video/iso.segment",
        Some(ext) if ext.eq_ignore_ascii_case("mp4") => "audio/mp4",
        _ => "application/octet-stream",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::delivery::decision::RateControl;
    use lyra_transcode::AudioCodec;

    #[test]
    fn codec_profile_defaults_to_aac() {
        let profile = HlsCodecProfile::from_requested_codecs(&[]).expect("default codec profile");
        assert!(matches!(profile.codec, AudioCodec::Aac));
        assert!(!profile.is_copy);
        assert_eq!(profile.segment_type, HlsSegmentType::FragmentedMp4);
        assert_eq!(profile.segment_type.extension(), "m4s");
        assert_eq!(profile.init_segment(), Some("init.mp4"));
    }

    #[test]
    fn codec_profile_supports_fmp4_codecs() {
        let alac =
            HlsCodecProfile::from_requested_codecs(&[AudioCodec::Alac]).expect("alac profile");
        assert_eq!(alac.segment_type, HlsSegmentType::FragmentedMp4);
        assert_eq!(alac.segment_type.extension(), "m4s");
        assert_eq!(alac.init_segment(), Some("init.mp4"));

        let flac =
            HlsCodecProfile::from_requested_codecs(&[AudioCodec::Flac]).expect("flac profile");
        assert_eq!(flac.segment_type, HlsSegmentType::FragmentedMp4);
        assert_eq!(flac.segment_type.extension(), "m4s");
        assert_eq!(flac.init_segment(), Some("init.mp4"));

        let opus =
            HlsCodecProfile::from_requested_codecs(&[AudioCodec::Opus]).expect("opus profile");
        assert_eq!(opus.segment_type, HlsSegmentType::FragmentedMp4);
        assert_eq!(opus.segment_type.extension(), "m4s");
        assert_eq!(opus.init_segment(), Some("init.mp4"));
    }

    #[test]
    fn hls_codecs_are_the_codecs_hls_takes() {
        for name in lyra_transcode::SUPPORTED_CODECS {
            let codec = AudioCodec::parse(name).expect("supported codecs parse");
            assert_eq!(
                HlsCodecProfile::from_requested(Some(codec)).is_ok(),
                HLS_CODECS.contains(&codec),
                "{name}"
            );
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "encodes audio, too slow under Miri")]
    fn hls_output_encodes_every_codec_profile() {
        let input = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/assets/metadata/integration_track.flac"
        );
        for &codec in HLS_CODECS {
            let dir = tempfile::tempdir().expect("tempdir");
            let profile = HlsCodecProfile::from_requested(Some(codec)).expect("hls profile");
            let output = build_hls_output(
                dir.path(),
                HlsOutputConfig {
                    profile,
                    encoder: EncoderSettings {
                        rate_control: Some(RateControl::TargetBitrate { bitrate_kbps: 128 }),
                        ..EncoderSettings::default()
                    },
                },
            );
            lyra_transcode::Transcode::new(input, output)
                .start()
                .expect("hls encode should start")
                .wait()
                .unwrap_or_else(|err| panic!("{codec:?} hls encode failed: {err}"));

            assert!(
                dir.path().join(profile.segment_name(0)).is_file(),
                "{codec:?}"
            );
        }
    }

    #[test]
    fn codec_profile_chooses_first_supported_codec_from_preferences() {
        let profile = HlsCodecProfile::from_requested_codecs(&[
            AudioCodec::Vorbis,
            AudioCodec::Copy,
            AudioCodec::Aac,
            AudioCodec::Flac,
        ])
        .expect("first supported codec should be selected");
        assert!(matches!(profile.codec, AudioCodec::Aac));
    }

    #[test]
    fn hls_media_content_type_uses_segment_extension() {
        assert_eq!(
            hls_media_content_type(std::path::Path::new("segment-00001.ts")),
            "video/mp2t"
        );
        assert_eq!(
            hls_media_content_type(std::path::Path::new("segment-00001.m4s")),
            "video/iso.segment"
        );
        assert_eq!(
            hls_media_content_type(std::path::Path::new("init.mp4")),
            "audio/mp4"
        );
    }

    #[test]
    fn hls_output_applies_requested_bitrate_sample_rate_and_channels() {
        let profile =
            HlsCodecProfile::from_requested_codecs(&[AudioCodec::Aac]).expect("aac profile");
        let output = build_hls_output(
            std::path::Path::new("hls"),
            HlsOutputConfig {
                profile,
                encoder: EncoderSettings {
                    rate_control: Some(RateControl::TargetBitrate { bitrate_kbps: 96 }),
                    sample_rate_hz: Some(44_100),
                    channels: Some(2),
                    ..EncoderSettings::default()
                },
            },
        );

        assert_eq!(output.configured_audio_bitrate_kbps(), Some(96));
        assert_eq!(output.configured_sample_rate_hz(), Some(44_100));
        assert_eq!(output.configured_channels(), Some(2));
    }

    #[test]
    fn codec_profile_supports_copy_for_hls_compatible_sources() {
        let aac = HlsCodecProfile::for_copy_source(AudioCodec::Aac).expect("aac copy profile");
        assert!(aac.is_copy);
        assert_eq!(aac.segment_type.extension(), "m4s");
        assert_eq!(aac.init_segment(), Some("init.mp4"));

        let mp3 = HlsCodecProfile::for_copy_source(AudioCodec::Mp3).expect("mp3 copy profile");
        assert_eq!(mp3.segment_type.extension(), "ts");

        let flac = HlsCodecProfile::for_copy_source(AudioCodec::Flac).expect("flac copy profile");
        assert!(flac.is_copy);
        assert_eq!(flac.segment_type.extension(), "m4s");
        assert_eq!(flac.init_segment(), Some("init.mp4"));
    }

    #[test]
    fn hls_output_uses_vbr_quality_when_requested() {
        let profile =
            HlsCodecProfile::from_requested_codecs(&[AudioCodec::Aac]).expect("aac profile");
        let output = build_hls_output(
            std::path::Path::new("hls"),
            HlsOutputConfig {
                profile,
                encoder: EncoderSettings {
                    rate_control: Some(RateControl::resolve(AudioCodec::Aac, 128, Some(2), true)),
                    channels: Some(2),
                    ..EncoderSettings::default()
                },
            },
        );

        assert_eq!(output.configured_audio_quality(), Some(50));
        assert_eq!(output.configured_audio_bitrate_kbps(), None);
    }
}
