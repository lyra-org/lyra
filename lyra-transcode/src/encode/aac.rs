// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::num::NonZeroU32;

use chelys::{
    aac::{
        Config,
        ConfigError,
        Encoder,
        Framing,
        Profile,
        Rate,
    },
    mp4,
};

use super::{
    EncodedPacket,
    PacketEncoder,
    Settings,
    refused,
};
use crate::{
    Error,
    Result,
    format::AudioCodec,
    output::RateSetting,
};

const DEFAULT_BITS_PER_SECOND: u32 = 128_000;
const HE_DEFAULT_BITS_PER_SECOND: u32 = 64_000;

/// The highest bitrate at which stereo HE-AAC is coded as HE-AAC v2: chelys's `Profile::HeV2`
/// documents v2 ahead of HE-AAC at 24 and 32 kbit/s, and `Profile::He` ahead of AAC-LC from 32
/// kbit/s, at 44.1 and 48 kHz.
const HE_V2_MAX_BITS_PER_SECOND: u32 = 32_000;

/// The profile `settings` encode in, chosen from the bitrate asked for, before the encoder moves
/// it into its range: under `he_aac`, HE-AAC v2 for stereo where it codes better than HE-AAC.
fn profile(settings: &Settings, bits_per_second: u32) -> Profile {
    match settings.codec {
        AudioCodec::HeAac
            if settings.channels == 2 && bits_per_second <= HE_V2_MAX_BITS_PER_SECOND =>
        {
            Profile::HeV2
        }
        AudioCodec::HeAac => Profile::He,
        _ => Profile::Lc,
    }
}

/// The encoder's configuration for `settings`, and the bitrate it targets where it targets
/// one: a bitrate outside the range the sample rate and channels allow is moved into it. Under
/// HE-AAC, `independent_every` has a frame carry the headers a decoder starts from about that
/// often, in samples.
pub(crate) fn config(
    settings: &Settings,
    framing: Framing,
    independent_every: Option<NonZeroU32>,
) -> Result<(Config, Option<u32>)> {
    let default_bits_per_second = match settings.codec {
        AudioCodec::HeAac => HE_DEFAULT_BITS_PER_SECOND,
        _ => DEFAULT_BITS_PER_SECOND,
    };
    let (rate, bitrate_bps) = match settings.rate {
        Some(RateSetting::Quality(level)) => (Rate::Quality { level }, None),
        Some(RateSetting::Abr { kbps }) => {
            let bits_per_second = kbps * 1000;
            (Rate::Mean { bits_per_second }, Some(bits_per_second))
        }
        Some(RateSetting::Bitrate { kbps }) => {
            let bits_per_second = kbps * 1000;
            (Rate::Constant { bits_per_second }, Some(bits_per_second))
        }
        None => (
            Rate::Constant {
                bits_per_second: default_bits_per_second,
            },
            Some(default_bits_per_second),
        ),
    };
    let profile = profile(settings, bitrate_bps.unwrap_or(default_bits_per_second));
    let make = |rate| {
        Config::new(settings.sample_rate, settings.channels, rate)
            .profile(profile)
            .framing(framing)
            .independent_frames_every(independent_every)
    };
    let config = make(rate);
    match config.check() {
        Ok(()) => Ok((config, bitrate_bps)),
        Err(ConfigError::UnsupportedBitrate {
            bits_per_second,
            min,
            max,
            ..
        }) => {
            let bits_per_second = bits_per_second.clamp(min, max);
            let rate = match rate {
                Rate::Mean { .. } => Rate::Mean { bits_per_second },
                _ => Rate::Constant { bits_per_second },
            };
            let config = make(rate);
            config.check().map_err(|error| refused("AAC", error))?;
            Ok((config, Some(bits_per_second)))
        }
        Err(error) => Err(refused("AAC", error)),
    }
}

pub(crate) struct Aac {
    encoder: Option<Encoder>,
    audio_specific_config: Vec<u8>,
    frame_samples: u32,
    delay: u32,
    pre_roll: u16,
}

impl Aac {
    pub(crate) fn new(
        settings: &Settings,
        framing: Framing,
        independent_every: Option<NonZeroU32>,
    ) -> Result<Self> {
        let (config, _) = config(settings, framing, independent_every)?;
        let encoder = Encoder::new(config).map_err(|error| refused("AAC", error))?;
        Ok(Self {
            audio_specific_config: encoder.audio_specific_config(),
            frame_samples: encoder.samples_per_frame() as u32,
            delay: encoder.delay() as u32,
            pre_roll: encoder.pre_roll() as u16,
            encoder: Some(encoder),
        })
    }

    /// The samples each frame decodes to.
    pub(crate) fn frame_samples(&self) -> u32 {
        self.frame_samples
    }

    /// The samples a decoder's output starts with before the input.
    pub(crate) fn delay(&self) -> u32 {
        self.delay
    }

    /// Whether the stream is coded with spectral band replication, as HE-AAC and HE-AAC v2
    /// are.
    pub(crate) fn sbr(&self) -> bool {
        self.frame_samples > 1024
    }

    /// The MP4 track of the stream's raw frames: its edit leaves out the encoder's delay, and its
    /// pre-roll is the encoder's.
    pub(crate) fn track(&self) -> Result<mp4::Track> {
        mp4::aac::Config::from_audio_specific_config(&self.audio_specific_config, Some(self.delay))
            .map(|config| config.pre_roll(self.pre_roll).into())
            .map_err(|error| Error::Encode(format!("MP4 AAC: {error}")))
    }
}

impl PacketEncoder for Aac {
    fn encode(&mut self, pcm: &[f32], out: &mut Vec<EncodedPacket>) -> Result<()> {
        let samples = self.frame_samples;
        let encoder = self
            .encoder
            .as_mut()
            .ok_or_else(|| Error::Encode("AAC encoder already finished".to_string()))?;
        let mut sink = |frame: &[u8]| {
            out.push(EncodedPacket {
                data: frame.to_vec(),
                samples,
            });
        };
        encoder
            .encode_interleaved(pcm, &mut sink)
            .map_err(|error| Error::Encode(format!("AAC: {error:?}")))
    }

    fn finish(&mut self, out: &mut Vec<EncodedPacket>) -> Result<()> {
        let samples = self.frame_samples;
        let Some(encoder) = self.encoder.take() else {
            return Ok(());
        };
        let mut sink = |frame: &[u8]| {
            out.push(EncodedPacket {
                data: frame.to_vec(),
                samples,
            });
        };
        encoder.finish(&mut sink);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn settings(codec: AudioCodec, channels: usize, rate: Option<RateSetting>) -> Settings {
        Settings {
            codec,
            sample_rate: 44_100,
            channels,
            bits: 16,
            rate,
        }
    }

    fn profile_of(codec: AudioCodec, channels: usize, rate: Option<RateSetting>) -> Profile {
        let settings = settings(codec, channels, rate);
        let (config, _) = config(&settings, Framing::Raw, None).expect("a configuration");
        let encoder = Encoder::new(config).expect("an encoder");
        match (
            encoder.samples_per_frame(),
            encoder.audio_specific_config()[0] >> 3,
        ) {
            (1024, _) => Profile::Lc,
            (_, 29) => Profile::HeV2,
            _ => Profile::He,
        }
    }

    #[test]
    fn he_aac_codes_stereo_as_v2_up_to_32_kbits() {
        let constant = |kbps| Some(RateSetting::Bitrate { kbps });
        let mean = |kbps| Some(RateSetting::Abr { kbps });
        for (codec, channels, rate, expected) in [
            (AudioCodec::HeAac, 2, constant(32), Profile::HeV2),
            (AudioCodec::HeAac, 2, mean(24), Profile::HeV2),
            (AudioCodec::HeAac, 2, constant(1), Profile::HeV2),
            (AudioCodec::HeAac, 2, constant(33), Profile::He),
            (AudioCodec::HeAac, 2, None, Profile::He),
            (AudioCodec::HeAac, 1, constant(24), Profile::He),
            (AudioCodec::HeAac, 6, constant(24), Profile::He),
            (AudioCodec::Aac, 2, constant(24), Profile::Lc),
        ] {
            assert_eq!(
                profile_of(codec, channels, rate),
                expected,
                "{codec:?} {channels} {rate:?}"
            );
        }
    }

    #[test]
    fn he_aac_moves_a_bitrate_into_its_range() {
        let bitrate = |codec, channels, kbps| {
            config(
                &settings(codec, channels, Some(RateSetting::Bitrate { kbps })),
                Framing::Raw,
                None,
            )
            .expect("a configuration")
            .1
            .expect("a bitrate")
        };
        let lowest = bitrate(AudioCodec::HeAac, 2, 1);
        assert!(
            (1_000..24_000).contains(&lowest),
            "v2's floor, {lowest}, is chelys's"
        );
        let highest = bitrate(AudioCodec::HeAac, 2, 1_000);
        assert!(
            (64_000..1_000_000).contains(&highest),
            "a ceiling of {highest}"
        );
        assert_eq!(bitrate(AudioCodec::HeAac, 2, 64), 64_000);
        assert_eq!(
            config(&settings(AudioCodec::HeAac, 2, None), Framing::Raw, None)
                .expect("a configuration")
                .1,
            Some(64_000)
        );
    }

    #[test]
    fn he_aac_frames_last_twice_an_aac_lc_frame() {
        let packets = |codec| {
            let mut aac = Aac::new(&settings(codec, 2, None), Framing::Raw, None).expect("AAC");
            let mut packets = Vec::new();
            aac.encode(&vec![0.0; 2 * 44_100], &mut packets)
                .expect("encodes");
            aac.finish(&mut packets).expect("finishes");
            (aac.sbr(), aac.delay, packets)
        };
        let (sbr, delay, he) = packets(AudioCodec::HeAac);
        assert!(sbr);
        assert_eq!(delay, 3587);
        assert!(he.iter().all(|packet| packet.samples == 2048));
        let (sbr, delay, lc) = packets(AudioCodec::Aac);
        assert!(!sbr);
        assert_eq!(delay, 1024);
        assert!(lc.iter().all(|packet| packet.samples == 1024));
    }
}
