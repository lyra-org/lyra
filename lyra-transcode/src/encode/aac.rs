// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use chelys::aac::{
    Config,
    ConfigError,
    Encoder,
    Framing,
    Rate,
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
    output::RateSetting,
};

const DEFAULT_BITS_PER_SECOND: u32 = 128_000;

/// The samples a decoder's output starts with before the input.
pub(crate) const DELAY: u32 = chelys::aac::DELAY as u32;

/// The samples each frame codes.
pub(crate) const FRAME_SAMPLES: u32 = 1024;

/// The encoder's configuration for `settings`, and the bitrate it targets where it targets
/// one: a bitrate outside the range the sample rate and channels allow is moved into it.
pub(crate) fn config(settings: &Settings, framing: Framing) -> Result<(Config, Option<u32>)> {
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
                bits_per_second: DEFAULT_BITS_PER_SECOND,
            },
            Some(DEFAULT_BITS_PER_SECOND),
        ),
    };
    let make = |rate| Config::new(settings.sample_rate, settings.channels, rate).framing(framing);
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
}

impl Aac {
    pub(crate) fn new(settings: &Settings, framing: Framing) -> Result<Self> {
        let (config, _) = config(settings, framing)?;
        let encoder = Encoder::new(config).map_err(|error| refused("AAC", error))?;
        Ok(Self {
            audio_specific_config: encoder.audio_specific_config(),
            encoder: Some(encoder),
        })
    }

    pub(crate) fn audio_specific_config(&self) -> &[u8] {
        &self.audio_specific_config
    }
}

impl PacketEncoder for Aac {
    fn encode(&mut self, pcm: &[f32], out: &mut Vec<EncodedPacket>) -> Result<()> {
        let encoder = self
            .encoder
            .as_mut()
            .ok_or_else(|| Error::Encode("AAC encoder already finished".to_string()))?;
        let mut sink = |frame: &[u8]| {
            out.push(EncodedPacket {
                data: frame.to_vec(),
                samples: FRAME_SAMPLES,
            });
        };
        encoder
            .encode_interleaved(pcm, &mut sink)
            .map_err(|error| Error::Encode(format!("AAC: {error:?}")))
    }

    fn finish(&mut self, out: &mut Vec<EncodedPacket>) -> Result<()> {
        let Some(encoder) = self.encoder.take() else {
            return Ok(());
        };
        let mut sink = |frame: &[u8]| {
            out.push(EncodedPacket {
                data: frame.to_vec(),
                samples: FRAME_SAMPLES,
            });
        };
        encoder.finish(&mut sink);
        Ok(())
    }
}
