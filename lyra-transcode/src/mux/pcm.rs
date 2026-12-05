// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! WAVE and AIFF files of PCM.

use super::AudioWriter;
use crate::{
    Result,
    encode::pcm::{
        Endian,
        write,
    },
    layout::Layout,
    sink::ByteSink,
};

/// A length a header gives while the data's length is unknown, as for a file read as it is
/// written: the largest the field holds, which readers take as "to the end".
const UNKNOWN_LEN: u32 = u32::MAX;

const WAVE_FORMAT_PCM: u16 = 1;
const WAVE_FORMAT_EXTENSIBLE: u16 = 0xfffe;
/// KSDATAFORMAT_SUBTYPE_PCM, after its first two bytes, the format tag.
const PCM_SUBFORMAT_GUID_TAIL: [u8; 14] = [
    0x00, 0x00, 0x00, 0x00, 0x10, 0x00, 0x80, 0x00, 0x00, 0xaa, 0x00, 0x38, 0x9b, 0x71,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Container {
    Wave,
    Aiff,
}

pub(crate) struct PcmWriter {
    sink: ByteSink,
    container: Container,
    sample_rate: u32,
    channels: usize,
    bits: u32,
    mask: u32,
    header_len: usize,
    data_len: u64,
    buffer: Vec<u8>,
}

impl PcmWriter {
    pub(crate) fn new(
        sink: ByteSink,
        container: Container,
        sample_rate: u32,
        layout: &Layout,
        bits: u32,
    ) -> Result<Self> {
        let channels = layout.count();
        let mask = layout.mask().map_or(0, |mask| mask.bits() as u32);
        let mut writer = Self {
            sink,
            container,
            sample_rate,
            channels,
            bits,
            mask,
            header_len: 0,
            data_len: 0,
            buffer: Vec::new(),
        };
        let header = writer.header(None);
        writer.header_len = header.len();
        writer.sink.write_all(&header)?;
        Ok(writer)
    }

    fn endian(&self) -> Endian {
        match self.container {
            Container::Aiff => Endian::Big,
            Container::Wave => Endian::Little,
        }
    }

    /// The header for `data_len` bytes of samples, or an unknown length.
    fn header(&self, data_len: Option<u64>) -> Vec<u8> {
        match self.container {
            Container::Wave => self.wave_header(data_len),
            Container::Aiff => self.aiff_header(data_len),
        }
    }

    fn wave_header(&self, data_len: Option<u64>) -> Vec<u8> {
        let block_align = self.channels as u16 * (self.bits / 8) as u16;
        let extensible = self.channels > 2 || self.bits > 16;
        let fmt_len: u32 = if extensible { 40 } else { 16 };
        let data_len = data_len.and_then(|len| u32::try_from(len).ok());
        let riff_len = data_len
            .and_then(|len| len.checked_add(4 + 8 + fmt_len + 8))
            .unwrap_or(UNKNOWN_LEN);
        let mut header = Vec::with_capacity(68);
        header.extend_from_slice(b"RIFF");
        header.extend_from_slice(&riff_len.to_le_bytes());
        header.extend_from_slice(b"WAVEfmt ");
        header.extend_from_slice(&fmt_len.to_le_bytes());
        let tag = if extensible {
            WAVE_FORMAT_EXTENSIBLE
        } else {
            WAVE_FORMAT_PCM
        };
        header.extend_from_slice(&tag.to_le_bytes());
        header.extend_from_slice(&(self.channels as u16).to_le_bytes());
        header.extend_from_slice(&self.sample_rate.to_le_bytes());
        let byte_rate = self.sample_rate * u32::from(block_align);
        header.extend_from_slice(&byte_rate.to_le_bytes());
        header.extend_from_slice(&block_align.to_le_bytes());
        header.extend_from_slice(&(self.bits as u16).to_le_bytes());
        if extensible {
            header.extend_from_slice(&22u16.to_le_bytes());
            header.extend_from_slice(&(self.bits as u16).to_le_bytes());
            header.extend_from_slice(&self.mask.to_le_bytes());
            header.extend_from_slice(&WAVE_FORMAT_PCM.to_le_bytes());
            header.extend_from_slice(&PCM_SUBFORMAT_GUID_TAIL);
        }
        header.extend_from_slice(b"data");
        header.extend_from_slice(&data_len.unwrap_or(UNKNOWN_LEN).to_le_bytes());
        header
    }

    fn aiff_header(&self, data_len: Option<u64>) -> Vec<u8> {
        let frame_len = self.channels as u64 * u64::from(self.bits / 8);
        let data_len = data_len.and_then(|len| u32::try_from(len).ok());
        let frames = data_len.map_or(0, |len| (u64::from(len) / frame_len) as u32);
        let ssnd_len = data_len
            .and_then(|len| len.checked_add(8))
            .unwrap_or(UNKNOWN_LEN);
        let form_len = data_len
            .and_then(|len| len.checked_add(4 + 8 + 18 + 8 + 8))
            .unwrap_or(UNKNOWN_LEN);
        let mut header = Vec::with_capacity(54);
        header.extend_from_slice(b"FORM");
        header.extend_from_slice(&form_len.to_be_bytes());
        header.extend_from_slice(b"AIFFCOMM");
        header.extend_from_slice(&18u32.to_be_bytes());
        header.extend_from_slice(&(self.channels as u16).to_be_bytes());
        header.extend_from_slice(&frames.to_be_bytes());
        header.extend_from_slice(&(self.bits as u16).to_be_bytes());
        header.extend_from_slice(&extended(self.sample_rate));
        header.extend_from_slice(b"SSND");
        header.extend_from_slice(&ssnd_len.to_be_bytes());
        header.extend_from_slice(&0u32.to_be_bytes());
        header.extend_from_slice(&0u32.to_be_bytes());
        header
    }
}

impl AudioWriter for PcmWriter {
    fn write(&mut self, pcm: &[f32]) -> Result<()> {
        self.buffer.clear();
        write(pcm, self.bits, self.endian(), &mut self.buffer);
        self.data_len += self.buffer.len() as u64;
        self.sink.write_all(&self.buffer)
    }

    fn finish(mut self: Box<Self>) -> Result<()> {
        let header = self.header(Some(self.data_len));
        if header.len() == self.header_len {
            self.sink.rewrite_at(0, &header)?;
        }
        self.sink.finish()
    }
}

/// `value` as an IEEE 754 80-bit extended number, as AIFF gives its sample rate.
fn extended(value: u32) -> [u8; 10] {
    let mut bytes = [0u8; 10];
    if value == 0 {
        return bytes;
    }
    let shift = value.leading_zeros();
    let exponent = 16_383 + 31 - shift as u16;
    let mantissa = u64::from(value) << (32 + shift);
    bytes[..2].copy_from_slice(&exponent.to_be_bytes());
    bytes[2..].copy_from_slice(&mantissa.to_be_bytes());
    bytes
}

#[cfg(test)]
mod tests {
    use super::extended;

    #[test]
    fn sample_rates_encode_as_extended_numbers() {
        assert_eq!(extended(44_100), [0x40, 0x0e, 0xac, 0x44, 0, 0, 0, 0, 0, 0]);
        assert_eq!(extended(48_000), [0x40, 0x0e, 0xbb, 0x80, 0, 0, 0, 0, 0, 0]);
    }
}
