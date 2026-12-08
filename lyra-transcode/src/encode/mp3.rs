// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::num::NonZeroU32;

use chelys::mp3::{
    ChannelMode,
    Config,
    Encoder,
    Rate,
    bitrates,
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

const DEFAULT_KBPS: u32 = 128;

/// The encoder's configuration for `settings`, and the bitrate it targets where it targets one.
/// An `info_tag` takes the first frame's place until the stream ends; `independent_every`
/// starts a frame free of the bytes before it about that often, in samples.
pub(crate) fn config(
    settings: &Settings,
    info_tag: bool,
    independent_every: Option<NonZeroU32>,
) -> Result<(Config, Option<u32>)> {
    let table = bitrates(settings.sample_rate).ok_or_else(|| {
        Error::OpenEncoder(format!("MP3 can't encode at {} Hz", settings.sample_rate))
    })?;
    let nearest = |kbps: u32| {
        table
            .iter()
            .copied()
            .min_by_key(|&rate| (rate.abs_diff(kbps), u32::MAX - rate))
            .unwrap_or(kbps)
    };
    let (rate, bitrate_bps) = match settings.rate {
        Some(RateSetting::Quality(level)) => (
            Rate::Quality {
                level,
                min_kbps: None,
                max_kbps: None,
            },
            None,
        ),
        Some(RateSetting::Abr { kbps }) => {
            let lowest = table.first().copied().unwrap_or(kbps);
            let highest = table.last().copied().unwrap_or(kbps);
            let bits_per_second = kbps.clamp(lowest, highest) * 1000;
            (Rate::Mean { bits_per_second }, Some(bits_per_second))
        }
        Some(RateSetting::Bitrate { kbps }) => {
            let kbps = nearest(kbps);
            (Rate::Constant { kbps }, Some(kbps * 1000))
        }
        None => {
            let kbps = nearest(DEFAULT_KBPS);
            (Rate::Constant { kbps }, Some(kbps * 1000))
        }
    };
    let mode = match settings.channels {
        1 => ChannelMode::Mono,
        _ => ChannelMode::JointStereo {
            ms_stereo: true,
            intensity_stereo: false,
        },
    };
    let config = Config::new(settings.sample_rate, mode, rate)
        .info_tag(info_tag)
        .independent_frames_every(independent_every);
    config.check().map_err(|error| refused("MP3", error))?;
    Ok((config, bitrate_bps))
}

pub(crate) struct Mp3 {
    encoder: Option<Encoder>,
    frame_samples: u32,
    info_tag: Option<Vec<u8>>,
}

impl Mp3 {
    pub(crate) fn new(
        settings: &Settings,
        info_tag: bool,
        independent_every: Option<NonZeroU32>,
    ) -> Result<Self> {
        let (config, _) = config(settings, info_tag, independent_every)?;
        let encoder = Encoder::new(config).map_err(|error| refused("MP3", error))?;
        Ok(Self {
            frame_samples: encoder.samples_per_frame() as u32,
            encoder: Some(encoder),
            info_tag: None,
        })
    }

    /// The samples each frame holds.
    pub(crate) fn frame_samples(&self) -> u32 {
        self.frame_samples
    }

    /// The Xing/Info tag to write over the stream's first frame, once it has ended.
    pub(crate) fn take_info_tag(&mut self) -> Option<Vec<u8>> {
        self.info_tag.take()
    }
}

impl PacketEncoder for Mp3 {
    fn encode(&mut self, pcm: &[f32], out: &mut Vec<EncodedPacket>) -> Result<()> {
        let samples = self.frame_samples;
        let encoder = self
            .encoder
            .as_mut()
            .ok_or_else(|| Error::Encode("MP3 encoder already finished".to_string()))?;
        let mut sink = |frame: &[u8]| {
            out.push(EncodedPacket {
                data: frame.to_vec(),
                samples,
            });
        };
        encoder
            .encode_interleaved(pcm, &mut sink)
            .map_err(|error| Error::Encode(format!("MP3: {error:?}")))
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
        let finished = encoder.finish(&mut sink);
        self.info_tag = finished.info_tag;
        Ok(())
    }
}
