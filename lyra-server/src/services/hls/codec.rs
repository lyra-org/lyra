// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_ffmpeg::{
    AudioCodec,
    HlsSegmentType,
    Output,
};
use std::path::Path as FsPath;

use super::HlsError;
use crate::services::delivery::decision::RateControl;

pub(crate) const HLS_SEGMENT_TIME_SECONDS: u32 = 6;
pub(crate) const HLS_AUDIO_BITRATE_KBPS: u32 = 192;
pub(crate) const HLS_START_NUMBER: u32 = 0;
/// The codecs HLS encodes, which [`HlsCodecProfile::from_requested`] takes.
pub(crate) const HLS_CODECS: &[AudioCodec] = &[
    AudioCodec::Aac,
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
    pub(crate) segment_extension: &'static str,
    pub(crate) init_filename: Option<&'static str>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) struct HlsOutputConfig {
    pub(crate) profile: HlsCodecProfile,
    /// `None` for a copy and for lossless codecs.
    pub(crate) rate_control: Option<RateControl>,
    pub(crate) sample_rate_hz: Option<u32>,
    pub(crate) channels: Option<u32>,
}

impl HlsOutputConfig {
    pub(crate) fn new(
        profile: HlsCodecProfile,
        rate_control: Option<RateControl>,
        sample_rate_hz: Option<u32>,
        channels: Option<u32>,
    ) -> Self {
        Self {
            profile,
            rate_control,
            sample_rate_hz,
            channels,
        }
    }
}

impl HlsCodecProfile {
    pub(crate) fn segment_name(&self, index: u64) -> String {
        format!("segment-{index:05}.{}", self.segment_extension)
    }

    pub(crate) fn from_requested(codec: Option<AudioCodec>) -> Result<Self, HlsError> {
        match codec.unwrap_or(AudioCodec::Aac) {
            AudioCodec::Aac => Ok(Self {
                codec: AudioCodec::Aac,
                is_copy: false,
                segment_type: HlsSegmentType::MpegTs,
                segment_extension: "ts",
                init_filename: None,
            }),
            AudioCodec::Alac => Ok(Self {
                codec: AudioCodec::Alac,
                is_copy: false,
                segment_type: HlsSegmentType::FragmentedMp4,
                segment_extension: "m4s",
                init_filename: Some("init.mp4"),
            }),
            AudioCodec::Flac => Ok(Self {
                codec: AudioCodec::Flac,
                is_copy: false,
                segment_type: HlsSegmentType::FragmentedMp4,
                segment_extension: "m4s",
                init_filename: Some("init.mp4"),
            }),
            AudioCodec::Opus => Ok(Self {
                codec: AudioCodec::Opus,
                is_copy: false,
                segment_type: HlsSegmentType::FragmentedMp4,
                segment_extension: "m4s",
                init_filename: Some("init.mp4"),
            }),
            AudioCodec::Mp3 => Ok(Self {
                codec: AudioCodec::Mp3,
                is_copy: false,
                segment_type: HlsSegmentType::MpegTs,
                segment_extension: "ts",
                init_filename: None,
            }),
            _ => Err(HlsError::UnsupportedCodec),
        }
    }

    pub(crate) fn for_copy_source(codec: AudioCodec) -> Result<Self, HlsError> {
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

pub(crate) fn build_hls_output(
    playlist_path: &FsPath,
    segment_pattern: &FsPath,
    config: HlsOutputConfig,
) -> Output {
    let output_codec = if config.profile.is_copy {
        AudioCodec::Copy
    } else {
        config.profile.codec
    };
    let mut output = Output::hls_vod(
        playlist_path,
        segment_pattern,
        config.profile.segment_type,
        HLS_SEGMENT_TIME_SECONDS,
        HLS_START_NUMBER,
    )
    .codec(output_codec);

    if !config.profile.is_copy
        && let Some(rate_control) = config.rate_control
    {
        output = rate_control.apply(output);
    }

    if let Some(sample_rate_hz) = config.sample_rate_hz {
        output = output.sample_rate_hz(sample_rate_hz);
    }

    if let Some(channels) = config.channels {
        output = output.channels(channels);
    }

    if let Some(init_filename) = config.profile.init_filename {
        output = output.hls_fmp4_init_filename(init_filename);
    }

    output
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
    use lyra_ffmpeg::AudioCodec;

    #[test]
    fn codec_profile_defaults_to_aac() {
        let profile = HlsCodecProfile::from_requested_codecs(&[]).expect("default codec profile");
        assert!(matches!(profile.codec, AudioCodec::Aac));
        assert!(!profile.is_copy);
        assert_eq!(profile.segment_type, HlsSegmentType::MpegTs);
        assert_eq!(profile.segment_extension, "ts");
        assert!(profile.init_filename.is_none());
    }

    #[test]
    fn codec_profile_supports_fmp4_codecs() {
        let alac =
            HlsCodecProfile::from_requested_codecs(&[AudioCodec::Alac]).expect("alac profile");
        assert_eq!(alac.segment_type, HlsSegmentType::FragmentedMp4);
        assert_eq!(alac.segment_extension, "m4s");
        assert_eq!(alac.init_filename, Some("init.mp4"));

        let flac =
            HlsCodecProfile::from_requested_codecs(&[AudioCodec::Flac]).expect("flac profile");
        assert_eq!(flac.segment_type, HlsSegmentType::FragmentedMp4);
        assert_eq!(flac.segment_extension, "m4s");
        assert_eq!(flac.init_filename, Some("init.mp4"));

        let opus =
            HlsCodecProfile::from_requested_codecs(&[AudioCodec::Opus]).expect("opus profile");
        assert_eq!(opus.segment_type, HlsSegmentType::FragmentedMp4);
        assert_eq!(opus.segment_extension, "m4s");
        assert_eq!(opus.init_filename, Some("init.mp4"));
    }

    #[test]
    fn hls_codecs_are_the_codecs_hls_takes() {
        for name in lyra_ffmpeg::SUPPORTED_CODECS {
            let codec = AudioCodec::parse(name).expect("supported codecs parse");
            assert_eq!(
                HlsCodecProfile::from_requested(Some(codec)).is_ok(),
                HLS_CODECS.contains(&codec),
                "{name}"
            );
        }
    }

    #[test]
    fn codec_profile_segments_mp3_as_mpeg_ts() {
        let mp3 = HlsCodecProfile::from_requested_codecs(&[AudioCodec::Mp3]).expect("mp3 profile");
        assert_eq!(mp3.segment_type, HlsSegmentType::MpegTs);
        assert_eq!(mp3.segment_extension, "ts");
        assert!(mp3.init_filename.is_none());
    }

    #[test]
    #[cfg_attr(miri, ignore = "requires FFmpeg C APIs")]
    fn hls_output_encodes_every_codec_profile() {
        let input = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/assets/metadata/integration_track.flac"
        );
        for &codec in HLS_CODECS {
            let dir = tempfile::tempdir().expect("tempdir");
            let profile = HlsCodecProfile::from_requested(Some(codec)).expect("hls profile");
            let playlist = dir.path().join("index.m3u8");
            let segments = dir
                .path()
                .join(format!("segment-%05d.{}", profile.segment_extension));
            let output = build_hls_output(
                &playlist,
                &segments,
                HlsOutputConfig::new(
                    profile,
                    Some(RateControl::TargetBitrate { bitrate_kbps: 128 }),
                    None,
                    None,
                ),
            );
            lyra_ffmpeg::FfmpegContext::builder()
                .input(input)
                .output(output)
                .build()
                .expect("hls output should build")
                .start()
                .expect("hls encode should start")
                .wait()
                .unwrap_or_else(|err| panic!("{codec:?} hls encode failed: {err}"));

            let playlist = std::fs::read_to_string(&playlist).expect("playlist");
            assert!(
                playlist.contains(&format!("segment-00000.{}", profile.segment_extension)),
                "{codec:?}: {playlist}"
            );
        }
    }

    #[test]
    fn codec_profile_rejects_unsupported_codecs() {
        assert!(HlsCodecProfile::from_requested_codecs(&[AudioCodec::Vorbis]).is_err());
        assert!(HlsCodecProfile::from_requested_codecs(&[AudioCodec::Copy]).is_err());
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
    fn hls_output_applies_default_bitrate_for_stored_audio() {
        let profile =
            HlsCodecProfile::from_requested_codecs(&[AudioCodec::Aac]).expect("aac profile");
        let output = build_hls_output(
            std::path::Path::new("index.m3u8"),
            std::path::Path::new("segment-%05d.ts"),
            HlsOutputConfig::new(
                profile,
                Some(RateControl::TargetBitrate {
                    bitrate_kbps: HLS_AUDIO_BITRATE_KBPS,
                }),
                None,
                None,
            ),
        );

        assert_eq!(output.configured_audio_bitrate_kbps(), Some(192));
    }

    #[test]
    fn hls_output_applies_requested_bitrate_sample_rate_and_channels() {
        let profile =
            HlsCodecProfile::from_requested_codecs(&[AudioCodec::Aac]).expect("aac profile");
        let output = build_hls_output(
            std::path::Path::new("index.m3u8"),
            std::path::Path::new("segment-%05d.ts"),
            HlsOutputConfig::new(
                profile,
                Some(RateControl::TargetBitrate { bitrate_kbps: 96 }),
                Some(44_100),
                Some(2),
            ),
        );

        assert_eq!(output.configured_audio_bitrate_kbps(), Some(96));
        assert_eq!(output.configured_sample_rate_hz(), Some(44_100));
        assert_eq!(output.configured_channels(), Some(2));
    }

    #[test]
    fn codec_profile_supports_copy_for_hls_compatible_sources() {
        let aac = HlsCodecProfile::for_copy_source(AudioCodec::Aac).expect("aac copy profile");
        assert!(aac.is_copy);
        assert_eq!(aac.segment_extension, "ts");

        let flac = HlsCodecProfile::for_copy_source(AudioCodec::Flac).expect("flac copy profile");
        assert!(flac.is_copy);
        assert_eq!(flac.segment_extension, "m4s");
        assert_eq!(flac.init_filename, Some("init.mp4"));
    }

    #[test]
    fn hls_output_uses_vbr_quality_when_requested() {
        let profile =
            HlsCodecProfile::from_requested_codecs(&[AudioCodec::Aac]).expect("aac profile");
        let output = build_hls_output(
            std::path::Path::new("index.m3u8"),
            std::path::Path::new("segment-%05d.ts"),
            HlsOutputConfig::new(
                profile,
                Some(RateControl::resolve(AudioCodec::Aac, 128, Some(2), true)),
                None,
                Some(2),
            ),
        );

        assert_eq!(output.configured_audio_global_quality(), Some(4));
        assert_eq!(output.configured_audio_bitrate_kbps(), None);
    }
}
