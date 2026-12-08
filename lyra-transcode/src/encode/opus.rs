// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Opus encoded with ropus: one or two channels in a single stream, and more through its
//! surround encoder, which codes the LFE as such and masks each channel by the others, as
//! opusenc does.

use ropus::{
    OPUS_APPLICATION_AUDIO,
    OpusMSEncoder,
};

use super::{
    EncodedPacket,
    PacketEncoder,
    Settings,
    to_int,
};
use crate::{
    Error,
    Result,
    output::RateSetting,
};

/// The rate Opus timestamps count at, whatever it encodes at.
pub(crate) const TIMESCALE: u32 = 48_000;

const DEFAULT_BITS_PER_SECOND_PER_CHANNEL: u32 = 64_000;
const MIN_BITS_PER_SECOND: u32 = 6_000;

/// The bitrate an encode of `settings` targets.
pub(crate) fn bitrate_bps(settings: &Settings) -> u32 {
    let channels = settings.channels as u32;
    let requested = match settings.rate {
        Some(RateSetting::Bitrate { kbps } | RateSetting::Abr { kbps }) => kbps * 1000,
        Some(RateSetting::Quality(_)) | None => DEFAULT_BITS_PER_SECOND_PER_CHANNEL * channels,
    };
    requested.clamp(MIN_BITS_PER_SECOND, 256_000 * channels.max(1))
}

pub(crate) struct Opus {
    encoder: OpusMSEncoder,
    channels: usize,
    /// The samples of each channel a packet codes: 20 ms.
    frame: usize,
    /// The encoder's rate over 48 kHz's.
    scale: u32,
    lookahead: u64,
    pending: Vec<i16>,
    frames_in: u64,
    frames_encoded: u64,
    buffer: Vec<u8>,
    head: Vec<u8>,
}

impl Opus {
    pub(crate) fn new(settings: &Settings, source_rate: u32) -> Result<Self> {
        let rate = settings.sample_rate;
        let channels = settings.channels;
        let refused = |what: &str, code: i32| Error::OpenEncoder(format!("Opus {what} ({code})"));
        let family = match channels {
            1 | 2 => 0,
            3..=8 => 1,
            _ => 255,
        };
        let (mut encoder, streams, coupled, mapping) = OpusMSEncoder::new_surround(
            rate as i32,
            channels as i32,
            family,
            OPUS_APPLICATION_AUDIO,
        )
        .map_err(|code| refused("encoder", code))?;
        let bitrate = bitrate_bps(settings) as i32;
        for (what, code) in [
            ("bitrate", encoder.set_bitrate(bitrate)),
            ("VBR", encoder.set_vbr(1)),
            ("VBR constraint", encoder.set_vbr_constraint(0)),
            ("complexity", encoder.set_complexity(10)),
        ] {
            if code != ropus::OPUS_OK {
                return Err(refused(what, code));
            }
        }
        // `OpusMSEncoder::get_lookahead` gives 192 where libopus gives 312 at 48 kHz; its first
        // stream's encoder gives libopus's.
        let lookahead = encoder
            .get_encoder(0)
            .map(|stream| stream.get_lookahead())
            .ok_or_else(|| Error::OpenEncoder("Opus encoder has no stream".to_string()))?;
        let scale = TIMESCALE / rate;
        let pre_skip = u16::try_from(lookahead as u32 * scale)
            .map_err(|_| Error::OpenEncoder("Opus lookahead too long".to_string()))?;
        let head = id_header(
            channels as u8,
            pre_skip,
            source_rate,
            family as u8,
            streams as u8,
            coupled as u8,
            &mapping,
        );
        Ok(Self {
            encoder,
            channels,
            frame: rate as usize / 50,
            scale,
            lookahead: u64::from(lookahead as u32),
            pending: Vec::new(),
            frames_in: 0,
            frames_encoded: 0,
            buffer: vec![0; 1_275 * 3 * streams as usize + 7],
            head,
        })
    }

    /// The identification header, "OpusHead" (RFC 7845, clause 5.1).
    pub(crate) fn id_header(&self) -> &[u8] {
        &self.head
    }

    /// The samples at 48 kHz each packet lasts.
    pub(crate) fn packet_samples(&self) -> u64 {
        self.frame as u64 * u64::from(self.scale)
    }

    /// The input's samples at 48 kHz, after the pre-skip.
    pub(crate) fn length(&self) -> u64 {
        self.frames_in * u64::from(self.scale)
    }

    fn encode_frame(&mut self, from: usize, out: &mut Vec<EncodedPacket>) -> Result<()> {
        let samples = self.frame * self.channels;
        let pcm = &self.pending[from..from + samples];
        let max = self.buffer.len() as i32;
        let len = self
            .encoder
            .encode(pcm, self.frame as i32, &mut self.buffer, max)
            .map_err(|code| Error::Encode(format!("Opus encoder error {code}")))?;
        out.push(EncodedPacket {
            data: self.buffer[..len as usize].to_vec(),
            samples: self.frame as u32 * self.scale,
        });
        self.frames_encoded += self.frame as u64;
        Ok(())
    }

    fn drain(&mut self, out: &mut Vec<EncodedPacket>) -> Result<()> {
        let samples = self.frame * self.channels;
        let mut from = 0;
        while self.pending.len() - from >= samples {
            self.encode_frame(from, out)?;
            from += samples;
        }
        self.pending.drain(..from);
        Ok(())
    }
}

impl PacketEncoder for Opus {
    fn encode(&mut self, pcm: &[f32], out: &mut Vec<EncodedPacket>) -> Result<()> {
        self.frames_in += (pcm.len() / self.channels) as u64;
        self.pending
            .extend(pcm.iter().map(|&sample| to_int(sample, 16) as i16));
        self.drain(out)
    }

    /// Pads the input with silence until the packets hold all of it past the lookahead.
    fn finish(&mut self, out: &mut Vec<EncodedPacket>) -> Result<()> {
        let end = self.frames_in + self.lookahead;
        let samples = self.frame * self.channels;
        while self.frames_encoded < end {
            let missing = samples - self.pending.len() % samples;
            self.pending.resize(self.pending.len() + missing, 0);
            self.drain(out)?;
        }
        Ok(())
    }
}

fn id_header(
    channels: u8,
    pre_skip: u16,
    input_rate: u32,
    family: u8,
    streams: u8,
    coupled: u8,
    mapping: &[u8],
) -> Vec<u8> {
    let mut head = Vec::with_capacity(21 + mapping.len());
    head.extend_from_slice(b"OpusHead");
    head.push(1);
    head.push(channels);
    head.extend_from_slice(&pre_skip.to_le_bytes());
    head.extend_from_slice(&input_rate.to_le_bytes());
    head.extend_from_slice(&0i16.to_le_bytes());
    head.push(family);
    if family != 0 {
        head.push(streams);
        head.push(coupled);
        head.extend_from_slice(mapping);
    }
    head
}
