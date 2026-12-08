// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! The encoders, each fed interleaved samples in the channel order it takes.

pub(crate) mod aac;
pub(crate) mod alac;
pub(crate) mod flac;
pub(crate) mod mp3;
pub(crate) mod opus;
pub(crate) mod pcm;
pub(crate) mod vorbis;

use symphonia::core::audio::Position;

use crate::{
    Error,
    Result,
    format::AudioCodec,
    layout::{
        Layout,
        vorbis_layout,
    },
    output::{
        EncoderProbe,
        Output,
        RateSetting,
    },
};

/// A packet an encoder made: a frame of the codec, lasting `samples` of each channel in the
/// codec's timescale.
pub(crate) struct EncodedPacket {
    pub(crate) data: Vec<u8>,
    pub(crate) samples: u32,
}

/// An encoder of packets, which a container frames.
pub(crate) trait PacketEncoder: Send {
    fn encode(&mut self, pcm: &[f32], out: &mut Vec<EncodedPacket>) -> Result<()>;
    fn finish(&mut self, out: &mut Vec<EncodedPacket>) -> Result<()>;
}

/// The channels `codec` encodes when asked for `requested`: as many where it can, else the
/// most it can below that.
pub(crate) fn channels(codec: AudioCodec, requested: usize) -> usize {
    let requested = requested.max(1);
    match codec {
        AudioCodec::Mp3 => requested.min(2),
        AudioCodec::Aac | AudioCodec::HeAac => match requested {
            7 => 6,
            n => n.min(8),
        },
        AudioCodec::Vorbis | AudioCodec::Flac | AudioCodec::Alac => requested.min(8),
        AudioCodec::Opus => requested.min(255),
        _ => requested.min(usize::from(u16::MAX)),
    }
}

/// The positions of `count` channels in the order `codec`'s encoder takes them.
pub(crate) fn layout(codec: AudioCodec, count: usize) -> Layout {
    use Position as P;
    match (codec, count) {
        (AudioCodec::Vorbis | AudioCodec::Opus, _) => vorbis_layout(count),
        (AudioCodec::Aac | AudioCodec::HeAac, 4) => Layout::Positioned(vec![
            P::FRONT_LEFT,
            P::FRONT_RIGHT,
            P::FRONT_CENTER,
            P::REAR_CENTER,
        ]),
        (AudioCodec::Alac, 3..=8) => Layout::Positioned(match count {
            3 => vec![P::FRONT_CENTER, P::FRONT_LEFT, P::FRONT_RIGHT],
            4 => vec![
                P::FRONT_CENTER,
                P::FRONT_LEFT,
                P::FRONT_RIGHT,
                P::REAR_CENTER,
            ],
            5 => vec![
                P::FRONT_CENTER,
                P::FRONT_LEFT,
                P::FRONT_RIGHT,
                P::REAR_LEFT,
                P::REAR_RIGHT,
            ],
            6 => vec![
                P::FRONT_CENTER,
                P::FRONT_LEFT,
                P::FRONT_RIGHT,
                P::REAR_LEFT,
                P::REAR_RIGHT,
                P::LFE1,
            ],
            7 => vec![
                P::FRONT_CENTER,
                P::FRONT_LEFT,
                P::FRONT_RIGHT,
                P::SIDE_LEFT,
                P::SIDE_RIGHT,
                P::REAR_CENTER,
                P::LFE1,
            ],
            _ => vec![
                P::FRONT_CENTER,
                P::FRONT_LEFT_CENTER,
                P::FRONT_RIGHT_CENTER,
                P::FRONT_LEFT,
                P::FRONT_RIGHT,
                P::REAR_LEFT,
                P::REAR_RIGHT,
                P::LFE1,
            ],
        }),
        _ => Layout::default_for(count),
    }
}

/// Converts a sample at full scale 1.0 to a signed integer of `bits`, right-justified.
pub(crate) fn to_int(sample: f32, bits: u32) -> i32 {
    let scale = (1u32 << (bits - 1)) as f32;
    (sample * scale).round().clamp(-scale, scale - 1.0) as i32
}

/// The settings of an encode, resolved from an output and the audio it takes.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Settings {
    pub(crate) codec: AudioCodec,
    pub(crate) sample_rate: u32,
    pub(crate) channels: usize,
    /// The bits a lossless codec stores.
    pub(crate) bits: u32,
    pub(crate) rate: Option<RateSetting>,
}

impl Settings {
    pub(crate) fn resolve(
        output: &Output,
        source_rate: u32,
        source_channels: usize,
        source_bits: Option<u32>,
    ) -> Self {
        let codec = output.resolved_codec();
        let sample_rate = match output.sample_rate_hz {
            Some(hz) => codec.encoded_sample_rate_hz(source_rate, Some(hz)),
            None => codec.encoded_sample_rate_hz(source_rate, None),
        };
        let requested = output
            .channels
            .map_or(source_channels, |channels| channels as usize);
        let source_bits = output.bit_depth.or(source_bits).unwrap_or(16);
        let bits = codec.encoded_bit_depth(source_bits).unwrap_or(16);
        Self {
            codec,
            sample_rate,
            channels: channels(codec, requested),
            bits,
            rate: output.rate,
        }
    }
}

/// What the encoder of `output` takes for audio of `sample_rate_hz` and `channels`, as
/// [`Output::probe_encoder`] gives it.
pub(crate) fn probe(output: &Output, sample_rate_hz: u32, channels: u32) -> Option<EncoderProbe> {
    let settings = Settings::resolve(output, sample_rate_hz, channels as usize, None);
    let bitrate_bps = match settings.codec {
        AudioCodec::Mp3 => mp3::config(&settings, false, None).ok()?.1,
        AudioCodec::Aac | AudioCodec::HeAac => {
            aac::config(&settings, chelys::aac::Framing::Raw, None)
                .ok()?
                .1
        }
        AudioCodec::Vorbis => vorbis::vorbis_config(&settings).ok()?.1,
        AudioCodec::Opus => Some(opus::bitrate_bps(&settings)),
        _ => None,
    };
    let targets_bitrate = !matches!(settings.rate, Some(RateSetting::Quality(_)) | None);
    Some(EncoderProbe {
        bitrate_bps: bitrate_bps.filter(|_| targets_bitrate),
    })
}

pub(crate) fn refused(what: &str, error: impl std::fmt::Display) -> Error {
    Error::OpenEncoder(format!("{what}: {error}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::AudioFormat;

    fn output(format: AudioFormat, codec: AudioCodec) -> Output {
        Output::stream(std::io::sink())
            .audio_format(format)
            .codec(codec)
    }

    fn probe(output: Output, rate: u32, channels: u32) -> Option<EncoderProbe> {
        output.probe_encoder(rate, channels)
    }

    #[test]
    fn probe_reports_what_the_encoder_takes() {
        let mp3 = output(AudioFormat::Mp3, AudioCodec::Mp3).audio_bitrate_kbps(190);
        assert_eq!(
            probe(mp3, 44_100, 2),
            Some(EncoderProbe {
                bitrate_bps: Some(192_000)
            }),
            "MP3 takes the nearest bitrate of its table"
        );
        let aac = output(AudioFormat::M4a, AudioCodec::Aac).audio_bitrate_kbps(512);
        let probed = probe(aac, 8_000, 1).and_then(|probe| probe.bitrate_bps);
        assert!(
            probed.is_some_and(|bps| bps < 512_000),
            "AAC lowers what an 8 kHz mono frame can't hold: {probed:?}"
        );
        let he_aac = output(AudioFormat::M4a, AudioCodec::HeAac);
        assert_eq!(
            probe(he_aac, 44_100, 2),
            Some(EncoderProbe { bitrate_bps: None }),
            "HE-AAC has a default but no target asked for"
        );
        let he_aac = output(AudioFormat::M4a, AudioCodec::HeAac).audio_abr_bitrate_kbps(1);
        let probed = probe(he_aac, 44_100, 2).and_then(|probe| probe.bitrate_bps);
        assert!(
            probed.is_some_and(|bps| bps > 1_000 && bps < 24_000),
            "HE-AAC v2 raises a mean below its floor: {probed:?}"
        );
        let opus = output(AudioFormat::Opus, AudioCodec::Opus).audio_bitrate_kbps(256);
        assert_eq!(
            probe(opus, 48_000, 2),
            Some(EncoderProbe {
                bitrate_bps: Some(256_000)
            })
        );
        let vorbis = output(AudioFormat::Ogg, AudioCodec::Vorbis).audio_bitrate_kbps(900);
        assert_eq!(probe(vorbis, 8_000, 1), None, "past Vorbis's range");
        let quality = output(AudioFormat::Mp3, AudioCodec::Mp3).audio_quality(60);
        assert_eq!(
            probe(quality, 44_100, 2),
            Some(EncoderProbe { bitrate_bps: None })
        );
        let flac = output(AudioFormat::Flac, AudioCodec::Flac);
        assert_eq!(
            probe(flac, 96_000, 6),
            Some(EncoderProbe { bitrate_bps: None })
        );
    }

    #[test]
    fn codecs_take_the_channels_they_can() {
        assert_eq!(channels(AudioCodec::Mp3, 6), 2);
        assert_eq!(channels(AudioCodec::Aac, 7), 6);
        assert_eq!(channels(AudioCodec::Aac, 10), 8);
        assert_eq!(channels(AudioCodec::HeAac, 7), 6);
        assert_eq!(channels(AudioCodec::HeAac, 1), 1);
        assert_eq!(channels(AudioCodec::Opus, 10), 10);
        assert_eq!(channels(AudioCodec::PcmS16Le, 10), 10);
    }

    #[test]
    fn integer_conversion_clamps_at_full_scale() {
        assert_eq!(to_int(1.0, 16), 32_767);
        assert_eq!(to_int(-1.0, 16), -32_768);
        assert_eq!(to_int(0.5, 24), 4_194_304);
        assert_eq!(to_int(-2.0, 24), -8_388_608);
    }
}
