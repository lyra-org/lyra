// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::ops::RangeInclusive;

/// The sample rates the transcoder reads and writes.
pub const SUPPORTED_SAMPLE_RATES_HZ: RangeInclusive<u32> = 1_000..=768_000;

const OPUS_SAMPLE_RATES: [u32; 5] = [8_000, 12_000, 16_000, 24_000, 48_000];

/// The rates HE-AAC is decoded at that chelys encodes it at: those of AAC from 16 to 48 kHz, as
/// its `Profile::He` documents, each twice the rate of the AAC-LC beneath it.
const HE_AAC_SAMPLE_RATES: [u32; 6] = [48_000, 44_100, 32_000, 24_000, 22_050, 16_000];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AudioFormat {
    Mp3,
    Flac,
    Wav,
    Ogg,
    Aac,
    M4a,
    Opus,
    Aiff,
    Alac,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AudioCodec {
    Copy,
    Mp3,
    Flac,
    Aac,
    /// HE-AAC, or HE-AAC v2 where it codes better: AAC-LC at half the rate with spectral band
    /// replication, and parametric stereo under v2.
    HeAac,
    Alac,
    Opus,
    Vorbis,
    PcmS16Le,
    PcmS16Be,
    PcmS24Le,
    PcmS24Be,
}

/// The container a file is written in, which tells which codecs' packets it holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Container {
    Mp3,
    /// AAC in ADTS frames.
    Adts,
    /// Native FLAC.
    Flac,
    Ogg,
    Mp4,
    Wave,
    Aiff,
}

/// How a lossy codec encodes at a variable bitrate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AudioVbrMode {
    /// A level of chelys's quality scale, 0 to 100, higher for better quality.
    Quality(u8),
    /// A mean bitrate.
    Abr,
}

impl AudioFormat {
    /// The name [`AudioFormat::parse`] accepts for this format.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Mp3 => "mp3",
            Self::Flac => "flac",
            Self::Wav => "wav",
            Self::Ogg => "ogg",
            Self::Aac => "aac",
            Self::M4a => "m4a",
            Self::Opus => "opus",
            Self::Aiff => "aiff",
            Self::Alac => "alac",
        }
    }

    /// Also reads the other names of MP4 and Ogg audio files as those formats.
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_lowercase().as_str() {
            "mp3" => Some(Self::Mp3),
            "flac" => Some(Self::Flac),
            "wav" => Some(Self::Wav),
            "ogg" | "oga" => Some(Self::Ogg),
            "aac" => Some(Self::Aac),
            "m4a" | "mp4" | "m4b" | "m4p" | "m4r" => Some(Self::M4a),
            "opus" => Some(Self::Opus),
            "aiff" => Some(Self::Aiff),
            "alac" => Some(Self::Alac),
            _ => None,
        }
    }

    pub fn default_codec(&self) -> AudioCodec {
        match self {
            Self::Mp3 => AudioCodec::Mp3,
            Self::Flac => AudioCodec::Flac,
            Self::Wav => AudioCodec::PcmS16Le,
            Self::Ogg => AudioCodec::Vorbis,
            Self::Aac | Self::M4a => AudioCodec::Aac,
            Self::Opus => AudioCodec::Opus,
            Self::Aiff => AudioCodec::PcmS16Be,
            Self::Alac => AudioCodec::Alac,
        }
    }

    pub fn mime_type(&self, streaming: bool) -> &'static str {
        match self {
            Self::Mp3 => "audio/mpeg",
            Self::Flac => "audio/flac",
            Self::Wav => "audio/wav",
            Self::Ogg | Self::Opus => "audio/ogg",
            Self::M4a | Self::Alac => "audio/mp4",
            Self::Aac => {
                if streaming {
                    "audio/aac"
                } else {
                    "audio/mp4"
                }
            }
            Self::Aiff => "audio/aiff",
        }
    }

    pub fn extension(&self) -> &'static str {
        match self {
            Self::Mp3 => "mp3",
            Self::Flac => "flac",
            Self::Wav => "wav",
            Self::Ogg => "ogg",
            Self::Aac | Self::M4a | Self::Alac => "m4a",
            Self::Opus => "opus",
            Self::Aiff => "aiff",
        }
    }

    pub fn compatible_codecs(&self) -> &'static [AudioCodec] {
        match self {
            Self::Mp3 => &[AudioCodec::Mp3],
            Self::Flac => &[AudioCodec::Flac],
            Self::Wav => &[AudioCodec::PcmS16Le, AudioCodec::PcmS24Le],
            Self::Ogg => &[AudioCodec::Vorbis, AudioCodec::Opus, AudioCodec::Flac],
            Self::Aac => &[AudioCodec::Aac, AudioCodec::HeAac],
            Self::M4a => &[
                AudioCodec::Aac,
                AudioCodec::Alac,
                AudioCodec::HeAac,
                AudioCodec::Opus,
            ],
            Self::Opus => &[AudioCodec::Opus],
            Self::Aiff => &[AudioCodec::PcmS16Be, AudioCodec::PcmS24Be],
            Self::Alac => &[AudioCodec::Alac],
        }
    }

    pub fn supports_codec(&self, codec: AudioCodec) -> bool {
        self.compatible_codecs().contains(&codec)
    }

    /// The container an output of this format is written in, read as it is written where
    /// `streaming`: AAC is in ADTS frames as a stream and in MP4 as a file.
    pub fn container(self, streaming: bool) -> Container {
        match self {
            Self::Mp3 => Container::Mp3,
            Self::Aac if streaming => Container::Adts,
            Self::Aac | Self::M4a | Self::Alac => Container::Mp4,
            Self::Flac => Container::Flac,
            Self::Ogg | Self::Opus => Container::Ogg,
            Self::Wav => Container::Wave,
            Self::Aiff => Container::Aiff,
        }
    }

    /// Whether an output of this format, streamed or not, holds a copy of a source's packets of
    /// `codec` as they are, from whatever container the source has them in.
    pub fn copies(self, codec: AudioCodec, streaming: bool) -> bool {
        use AudioCodec as C;
        self.supports_codec(codec)
            && matches!(
                (self.container(streaming), codec),
                (Container::Mp4, C::Aac | C::HeAac | C::Alac | C::Opus)
                    | (Container::Adts, C::Aac | C::HeAac)
                    | (Container::Flac, C::Flac)
                    | (Container::Mp3, C::Mp3)
                    | (Container::Ogg, C::Opus | C::Flac)
            )
    }
}

impl AudioCodec {
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_lowercase().as_str() {
            "copy" => Some(Self::Copy),
            "mp3" => Some(Self::Mp3),
            "flac" => Some(Self::Flac),
            "aac" => Some(Self::Aac),
            "he_aac" => Some(Self::HeAac),
            "alac" => Some(Self::Alac),
            "opus" => Some(Self::Opus),
            "vorbis" => Some(Self::Vorbis),
            "pcm_s16le" => Some(Self::PcmS16Le),
            "pcm_s16be" => Some(Self::PcmS16Be),
            "pcm_s24le" => Some(Self::PcmS24Le),
            "pcm_s24be" => Some(Self::PcmS24Be),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Copy => "copy",
            Self::Mp3 => "mp3",
            Self::Flac => "flac",
            Self::Aac => "aac",
            Self::HeAac => "he_aac",
            Self::Alac => "alac",
            Self::Opus => "opus",
            Self::Vorbis => "vorbis",
            Self::PcmS16Le => "pcm_s16le",
            Self::PcmS16Be => "pcm_s16be",
            Self::PcmS24Le => "pcm_s24le",
            Self::PcmS24Be => "pcm_s24be",
        }
    }

    /// Whether this codec encodes audio, as every codec but `Copy` does.
    pub fn encodes(&self) -> bool {
        !matches!(self, Self::Copy)
    }

    pub fn preferred_format(&self) -> Option<AudioFormat> {
        match self {
            Self::Copy => None,
            Self::Mp3 => Some(AudioFormat::Mp3),
            Self::Flac => Some(AudioFormat::Flac),
            Self::Aac | Self::HeAac | Self::Alac => Some(AudioFormat::M4a),
            Self::Opus => Some(AudioFormat::Opus),
            Self::Vorbis => Some(AudioFormat::Ogg),
            Self::PcmS16Le | Self::PcmS24Le => Some(AudioFormat::Wav),
            Self::PcmS16Be | Self::PcmS24Be => Some(AudioFormat::Aiff),
        }
    }

    pub fn is_lossless(&self) -> bool {
        matches!(
            self,
            Self::Flac
                | Self::Alac
                | Self::PcmS16Le
                | Self::PcmS16Be
                | Self::PcmS24Le
                | Self::PcmS24Be
        )
    }

    /// The bit depth this codec stores `source_bits`-deep audio at: FLAC and ALAC keep 16 bits
    /// up to 16 and 24 above, PCM codecs have their own, and lossy codecs and copy have none.
    pub fn encoded_bit_depth(&self, source_bits: u32) -> Option<u32> {
        match self {
            Self::Flac | Self::Alac => Some(if source_bits <= 16 { 16 } else { 24 }),
            Self::PcmS16Le | Self::PcmS16Be => Some(16),
            Self::PcmS24Le | Self::PcmS24Be => Some(24),
            Self::Copy | Self::Mp3 | Self::Aac | Self::HeAac | Self::Opus | Self::Vorbis => None,
        }
    }

    /// This codec storing samples of at most `bits`: a 24-bit PCM codec becomes its 16-bit
    /// counterpart below 24 bits; every other codec stays as it is.
    pub fn capped_to_bit_depth(self, bits: u32) -> Self {
        match self {
            Self::PcmS24Le if bits < 24 => Self::PcmS16Le,
            Self::PcmS24Be if bits < 24 => Self::PcmS16Be,
            codec => codec,
        }
    }

    /// A floor below which a bitrate is raised before it reaches the encoder, where the codec
    /// has one. HE-AAC has none: its encoder raises a bitrate below what the audio allows.
    pub fn min_bitrate_bps(&self) -> Option<u32> {
        match self {
            Self::Mp3 | Self::Aac => Some(32_000),
            Self::Opus => Some(6_000),
            Self::Vorbis => Some(45_000),
            Self::HeAac
            | Self::Flac
            | Self::Alac
            | Self::PcmS16Le
            | Self::PcmS16Be
            | Self::PcmS24Le
            | Self::PcmS24Be
            | Self::Copy => None,
        }
    }

    /// A hard encoder bitrate ceiling, where the codec has one.
    pub fn max_bitrate_bps(&self, channels: u32) -> Option<u32> {
        match self {
            Self::Opus => Some(256_000_u32.saturating_mul(channels.max(1))),
            _ => None,
        }
    }

    /// The sample rates this codec's encoder takes; `None` for any rate.
    pub(crate) fn sample_rates(&self) -> Option<&'static [u32]> {
        match self {
            Self::Mp3 => Some(&chelys::mp3::SAMPLE_RATES),
            Self::Aac => Some(&chelys::aac::SAMPLE_RATES),
            Self::HeAac => Some(&HE_AAC_SAMPLE_RATES),
            Self::Opus => Some(&OPUS_SAMPLE_RATES),
            _ => None,
        }
    }

    /// The sample rate this codec's encoder produces from audio at `source_hz`, capped at
    /// `cap_hz`: with a cap, the highest rate it supports at or below the cap; without one, the
    /// lowest at or above the source. When no supported rate qualifies, the closest one it has.
    /// A codec that takes any rate, and `Copy`, take the cap or the source's rate.
    pub fn encoded_sample_rate_hz(&self, source_hz: u32, cap_hz: Option<u32>) -> u32 {
        if !self.encodes() {
            return source_hz;
        }
        let Some(rates) = self.sample_rates() else {
            return cap_hz.unwrap_or(source_hz);
        };
        let rates = rates.iter().copied();
        match cap_hz {
            Some(cap) => rates
                .clone()
                .filter(|&rate| rate <= cap)
                .max()
                .or_else(|| rates.min()),
            None => rates
                .clone()
                .filter(|&rate| rate >= source_hz)
                .min()
                .or_else(|| rates.max()),
        }
        .unwrap_or(source_hz)
    }

    pub fn native_sample_rate_hz(&self) -> Option<u32> {
        match self {
            Self::Opus => Some(48_000),
            _ => None,
        }
    }

    /// The VBR mode of an encode of `channels` channels aiming at about `bitrate_bps`: a
    /// quality level whose streams average about that much, or for MP3 outside the range its
    /// levels cover, and for HE-AAC, which has no quality scale, a mean bitrate.
    pub fn vbr_mode(&self, bitrate_bps: u32, channels: u32) -> Option<AudioVbrMode> {
        let per_channel = bitrate_bps / channels.max(1);
        match self {
            Self::Aac => Some(AudioVbrMode::Quality(match per_channel {
                0..=31_999 => 0,
                32_000..=47_999 => 15,
                48_000..=63_999 => 30,
                64_000..=95_999 => 50,
                _ => 85,
            })),
            Self::HeAac => Some(AudioVbrMode::Abr),
            Self::Mp3 => {
                if (48_001..122_500).contains(&per_channel) {
                    Some(AudioVbrMode::Quality(match per_channel {
                        0..=63_999 => 30,
                        64_000..=87_999 => 55,
                        88_000..=111_999 => 75,
                        _ => 90,
                    }))
                } else {
                    Some(AudioVbrMode::Abr)
                }
            }
            Self::Vorbis => Some(AudioVbrMode::Quality(match per_channel {
                0..=39_999 => 15,
                40_000..=55_999 => 35,
                56_000..=79_999 => 50,
                80_000..=111_999 => 75,
                _ => 95,
            })),
            _ => None,
        }
    }
}

pub const SUPPORTED_FORMATS: &[&str] = &[
    "mp3", "flac", "wav", "ogg", "aac", "m4a", "opus", "aiff", "alac",
];

pub const SUPPORTED_CODECS: &[&str] = &[
    "copy",
    "mp3",
    "flac",
    "aac",
    "he_aac",
    "alac",
    "opus",
    "vorbis",
    "pcm_s16le",
    "pcm_s16be",
    "pcm_s24le",
    "pcm_s24be",
];

#[cfg(test)]
mod tests {
    use super::{
        AudioCodec,
        AudioFormat,
        AudioVbrMode,
    };

    #[test]
    fn encoded_sample_rate_stays_under_a_cap_and_above_an_uncapped_source() {
        let rate = |codec: AudioCodec, hz, cap| codec.encoded_sample_rate_hz(hz, cap);
        assert_eq!(rate(AudioCodec::Mp3, 96_000, None), 48_000);
        assert_eq!(rate(AudioCodec::Mp3, 45_000, None), 48_000);
        assert_eq!(rate(AudioCodec::Mp3, 96_000, Some(23_000)), 22_050);
        assert_eq!(rate(AudioCodec::Mp3, 96_000, Some(4_000)), 8_000);
        assert_eq!(rate(AudioCodec::Opus, 44_100, None), 48_000);
        assert_eq!(rate(AudioCodec::Aac, 192_000, None), 96_000);
        assert_eq!(rate(AudioCodec::Flac, 96_000, None), 96_000);
        assert_eq!(rate(AudioCodec::Flac, 96_000, Some(50_000)), 50_000);
        assert_eq!(rate(AudioCodec::Copy, 22_050, None), 22_050);
    }

    #[test]
    fn he_aac_takes_the_rates_chelys_encodes_it_at() {
        use chelys::aac::{
            Config,
            Profile,
            Rate,
        };
        let rates = AudioCodec::HeAac.sample_rates().expect("HE-AAC's rates");
        for &rate in &chelys::aac::SAMPLE_RATES {
            let config = Config::new(
                rate,
                2,
                Rate::Constant {
                    bits_per_second: 48_000,
                },
            )
            .profile(Profile::He);
            let takes = !matches!(
                config.check(),
                Err(chelys::aac::ConfigError::ProfileSampleRate { .. })
            );
            assert_eq!(rates.contains(&rate), takes, "{rate}");
        }
        let rate = |hz, cap| AudioCodec::HeAac.encoded_sample_rate_hz(hz, cap);
        assert_eq!(rate(96_000, None), 48_000);
        assert_eq!(rate(8_000, None), 16_000);
        assert_eq!(rate(44_100, Some(30_000)), 24_000);
    }

    #[test]
    fn format_names_parse_back() {
        for name in super::SUPPORTED_FORMATS {
            let format = AudioFormat::parse(name).expect("supported formats parse");
            assert_eq!(format.as_str(), *name);
        }
    }

    #[test]
    fn codec_names_parse_back() {
        for name in super::SUPPORTED_CODECS {
            let codec = AudioCodec::parse(name).expect("supported codecs parse");
            assert_eq!(codec.as_str(), *name);
        }
    }

    #[test]
    fn container_aliases_parse_as_their_format() {
        for (name, format) in [
            ("mp4", AudioFormat::M4a),
            ("M4B", AudioFormat::M4a),
            ("m4p", AudioFormat::M4a),
            ("m4r", AudioFormat::M4a),
            ("oga", AudioFormat::Ogg),
        ] {
            assert_eq!(AudioFormat::parse(name), Some(format), "{name}");
        }
        for dropped in ["webm", "wma", "caf"] {
            assert_eq!(AudioFormat::parse(dropped), None, "{dropped}");
        }
    }

    #[test]
    fn wav_and_aiff_support_24_bit_pcm() {
        assert!(AudioFormat::Wav.supports_codec(AudioCodec::PcmS24Le));
        assert!(AudioFormat::Aiff.supports_codec(AudioCodec::PcmS24Be));
        assert_eq!(
            AudioCodec::PcmS24Le.preferred_format(),
            Some(AudioFormat::Wav)
        );
        assert_eq!(
            AudioCodec::PcmS24Be.preferred_format(),
            Some(AudioFormat::Aiff)
        );
    }

    #[test]
    fn opus_maximum_bitrate_scales_with_channel_count() {
        assert_eq!(AudioCodec::Opus.max_bitrate_bps(0), Some(256_000));
        assert_eq!(AudioCodec::Opus.max_bitrate_bps(2), Some(512_000));
        assert_eq!(AudioCodec::Mp3.max_bitrate_bps(2), None);
    }

    #[test]
    fn ogg_supports_flac() {
        assert!(AudioFormat::Ogg.supports_codec(AudioCodec::Flac));
    }

    #[test]
    fn vbr_mode_uses_codec_specific_mapping() {
        assert_eq!(
            AudioCodec::Aac.vbr_mode(128_000, 2),
            Some(AudioVbrMode::Quality(50))
        );
        assert_eq!(
            AudioCodec::Mp3.vbr_mode(320_000, 2),
            Some(AudioVbrMode::Abr)
        );
        assert_eq!(
            AudioCodec::Vorbis.vbr_mode(160_000, 2),
            Some(AudioVbrMode::Quality(75))
        );
        assert_eq!(AudioCodec::Flac.vbr_mode(160_000, 2), None);
        assert_eq!(
            AudioCodec::HeAac.vbr_mode(64_000, 2),
            Some(AudioVbrMode::Abr)
        );
    }
}
