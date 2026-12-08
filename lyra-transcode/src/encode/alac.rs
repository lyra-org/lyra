// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use alac_encoder::{
    AlacEncoder,
    DEFAULT_FRAMES_PER_PACKET,
    FormatDescription,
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
};

pub(crate) struct Alac {
    encoder: AlacEncoder,
    channels: usize,
    bits: u32,
    pending: Vec<i32>,
    buffer: Vec<u8>,
}

/// The frames each packet holds, but the last.
pub(crate) const FRAMES_PER_PACKET: u32 = DEFAULT_FRAMES_PER_PACKET;

impl Alac {
    pub(crate) fn new(settings: &Settings) -> Result<Self> {
        if !(1..=8).contains(&settings.channels) || !matches!(settings.bits, 16 | 24) {
            return Err(Error::OpenEncoder(format!(
                "ALAC can't encode {} channels of {} bits",
                settings.channels, settings.bits
            )));
        }
        let format = FormatDescription::alac(
            f64::from(settings.sample_rate),
            DEFAULT_FRAMES_PER_PACKET,
            settings.channels as u32,
            settings.bits,
        );
        Ok(Self {
            encoder: AlacEncoder::new(&format),
            channels: settings.channels,
            bits: settings.bits,
            pending: Vec::new(),
            buffer: vec![0; format.max_packet_size()],
        })
    }

    /// The `ALACSpecificConfig` and, above two channels, the channel layout that a container
    /// gives a decoder.
    pub(crate) fn magic_cookie(&self) -> Vec<u8> {
        self.encoder.magic_cookie()
    }

    fn encode_packet(&mut self, from: usize, len: usize, out: &mut Vec<EncodedPacket>) {
        let written = self
            .encoder
            .encode(&self.pending[from..from + len], &mut self.buffer);
        out.push(EncodedPacket {
            data: self.buffer[..written].to_vec(),
            samples: (len / self.channels) as u32,
        });
    }
}

impl PacketEncoder for Alac {
    fn encode(&mut self, pcm: &[f32], out: &mut Vec<EncodedPacket>) -> Result<()> {
        let bits = self.bits;
        self.pending
            .extend(pcm.iter().map(|&sample| to_int(sample, bits)));
        let packet = DEFAULT_FRAMES_PER_PACKET as usize * self.channels;
        let mut from = 0;
        while self.pending.len() - from >= packet {
            self.encode_packet(from, packet, out);
            from += packet;
        }
        self.pending.drain(..from);
        Ok(())
    }

    fn finish(&mut self, out: &mut Vec<EncodedPacket>) -> Result<()> {
        if !self.pending.is_empty() {
            let len = self.pending.len();
            self.encode_packet(0, len, out);
            self.pending.clear();
        }
        Ok(())
    }
}
