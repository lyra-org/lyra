// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! FLAC frames (RFC 9639, section 9) written bit by bit, of silence or of samples given: a frame
//! header that takes its sample rate and sample size from STREAMINFO, which describes any
//! stream of 1 to 8 channels of 4 to 32 bits at any rate, and a CONSTANT subframe of 0, or a
//! VERBATIM one, for each channel.

use super::{
    Fit,
    Refused,
};
use crate::{
    bits::BitWriter,
    input::flac::{
        crc8,
        crc16,
    },
};

/// The fewest samples a frame other than a stream's last may hold (RFC 9639, section 9.1.6).
pub(crate) const MIN_BLOCK: u32 = 16;

pub(crate) struct FlacSilence {
    /// The stream's largest block, the length of each of its frames but the last.
    block: u32,
    /// Whether the stream numbers its frames by their first sample, as one of variable blocks
    /// does, rather than by their index.
    variable: bool,
    channels: u8,
    bits: u8,
}

impl FlacSilence {
    /// For the stream of `stream_info`, STREAMINFO's 34 bytes, numbered as `first_frame`, a
    /// frame of the stream, numbers its frames, or as STREAMINFO's block sizes tell without
    /// one.
    pub(crate) fn new(
        stream_info: &[u8],
        first_frame: Option<&[u8]>,
    ) -> std::result::Result<Self, Refused> {
        let info = stream_info
            .get(..18)
            .ok_or_else(|| "FLAC without its STREAMINFO".to_string())?;
        let max_block = u16::from_be_bytes([info[2], info[3]]);
        let channels = ((info[12] >> 1) & 0x07) + 1;
        let bits = (((info[12] & 0x01) << 4) | (info[13] >> 4)) + 1;
        if max_block < 16 || bits < 4 {
            return Err(format!(
                "FLAC of {bits} bits in blocks of {max_block}, which STREAMINFO forbids"
            ));
        }
        let variable = variable_blocking(stream_info, first_frame);
        Ok(Self {
            block: u32::from(max_block),
            variable,
            channels,
            bits,
        })
    }

    /// The samples of each frame but the last of a stream of fixed blocks, and the most of any
    /// frame of one of variable blocks.
    pub(crate) fn block(&self) -> u32 {
        self.block
    }

    /// The bits of each sample.
    pub(crate) fn bits(&self) -> u32 {
        u32::from(self.bits)
    }

    /// Whether the stream numbers its frames by sample, as one of variable blocks does.
    pub(crate) fn variable(&self) -> bool {
        self.variable
    }

    /// The lengths of the frames that stand for `frames` of silence, fit as `fit` has them. A
    /// stream of variable blocks takes them exactly, in frames as near one length as can be,
    /// but for a gap too short for any frame but a last. One of fixed blocks takes whole
    /// blocks from a block's start, and at its end a last frame cut short.
    pub(crate) fn runs(&self, frames: u64, fit: Fit) -> Vec<u32> {
        let block = u64::from(self.block);
        if self.variable {
            if frames < u64::from(MIN_BLOCK) && fit == Fit::Nearest {
                return Vec::new();
            }
            let count = frames.div_ceil(block);
            return (0..count)
                .map(|index| (frames / count + u64::from(index < frames % count)) as u32)
                .collect();
        }
        let (whole, rest) = (frames / block, frames % block);
        let mut runs = vec![self.block; whole as usize];
        match fit {
            Fit::End if rest > 0 => runs.push(rest as u32),
            Fit::Nearest if 2 * rest >= block => runs.push(self.block),
            _ => {}
        }
        runs
    }

    /// A frame of `len` silent samples, 1 to 65,536, from the stream's sample `position`.
    pub(crate) fn frame(&self, position: u64, len: u32) -> Vec<u8> {
        let mut frame = self.header(position, len);
        for _ in 0..self.channels {
            // A zero bit, the CONSTANT type, no wasted bits, and the value 0 in the subframe's
            // bit depth, the stream's for independent channels.
            frame.put(0, 1);
            frame.put(0b00_0000, 6);
            frame.put(0, 1);
            frame.put(0, u32::from(self.bits));
        }
        Self::footer(frame)
    }

    /// A frame of `len` samples from the stream's sample `position`: `samples`, interleaved
    /// and at the stream's bits, and silence after them.
    pub(crate) fn verbatim(&self, position: u64, len: u32, samples: &[i32]) -> Vec<u8> {
        let channels = usize::from(self.channels);
        let bits = u32::from(self.bits);
        let mut frame = self.header(position, len);
        for channel in 0..channels {
            // A zero bit, the VERBATIM type and no wasted bits.
            frame.put(0, 1);
            frame.put(0b00_0001, 6);
            frame.put(0, 1);
            for index in 0..len as usize {
                let sample = samples
                    .get(index * channels + channel)
                    .copied()
                    .unwrap_or(0);
                frame.put(u64::from(sample as u32), bits);
            }
        }
        Self::footer(frame)
    }

    /// The header of a frame of `len` samples, 1 to 65,536, from the stream's sample
    /// `position`.
    fn header(&self, position: u64, len: u32) -> BitWriter {
        debug_assert!((1..=1 << 16).contains(&len));
        let mut header = BitWriter::new();
        header.put(0b11_1111_1111_1110, 14);
        header.put(0, 1);
        header.put(u64::from(self.variable), 1);
        // The block size, uncommon: its value less one follows the coded number, in 8 bits or
        // in 16.
        let wide = len > 256;
        header.put(if wide { 0b0111 } else { 0b0110 }, 4);
        // The sample rate, from STREAMINFO.
        header.put(0b0000, 4);
        // Independent channels, as many as STREAMINFO's.
        header.put(u64::from(self.channels - 1), 4);
        // The sample size, from STREAMINFO, then a reserved bit.
        header.put(0b000, 3);
        header.put(0, 1);
        let number = if self.variable {
            position
        } else {
            position / u64::from(self.block)
        };
        coded_number(number, &mut header);
        header.put(u64::from(len - 1), if wide { 16 } else { 8 });
        let crc = crc8(header.bytes());
        header.put(u64::from(crc), 8);
        header
    }

    /// `frame`, its subframes written, padded to a byte and closed with its CRC.
    fn footer(mut frame: BitWriter) -> Vec<u8> {
        frame.align();
        let crc = crc16(frame.bytes());
        frame.put(u64::from(crc), 16);
        frame.into_bytes()
    }
}

/// Whether the stream of `stream_info`, STREAMINFO's 34 bytes, numbers its frames by sample, as
/// `first_frame`, a frame of the stream, tells by its blocking strategy bit, or as STREAMINFO's
/// block sizes tell without one.
pub(crate) fn variable_blocking(stream_info: &[u8], first_frame: Option<&[u8]>) -> bool {
    match first_frame {
        // The bit after the 15 of the sync code and a reserved one.
        Some(&[0xff, second, ..]) => second & 0x01 == 1,
        _ => stream_info
            .get(..4)
            .is_some_and(|sizes| sizes[..2] != sizes[2..]),
    }
}

/// A frame or sample number in the coding UTF-8 gives characters, extended to 36 bits (RFC 9639,
/// section 9.1.5).
fn coded_number(number: u64, out: &mut BitWriter) {
    if number < 0x80 {
        out.put(number, 8);
        return;
    }
    // The continuation bytes, of 6 bits each, after a first byte that leaves one bit fewer
    // for each: 5n + 6 bits in all with n of them, and 36 with 6.
    let continuations = (1..6).find(|&n| number < 1 << (5 * n + 6)).unwrap_or(6);
    let lead_ones = continuations + 1;
    let lead = (0xff00u64 >> lead_ones) & 0xff;
    out.put(lead | (number >> (6 * continuations)), 8);
    for index in (0..continuations).rev() {
        out.put(0x80 | ((number >> (6 * index)) & 0x3f), 8);
    }
}

#[cfg(test)]
mod tests {
    use symphonia::core::codecs::audio::AudioDecoderOptions;

    use super::*;
    use crate::job::tests::{
        scratch,
        symphonia_packets,
    };

    fn coded(number: u64) -> Vec<u8> {
        let mut out = BitWriter::new();
        coded_number(number, &mut out);
        out.into_bytes()
    }

    #[test]
    fn numbers_are_coded_as_utf_8_codes_characters() {
        assert_eq!(coded(0x7f), [0x7f]);
        assert_eq!(coded(0x80), [0xc2, 0x80]);
        assert_eq!(coded(0x7ff), [0xdf, 0xbf]);
        assert_eq!(coded(0x800), [0xe0, 0xa0, 0x80]);
        assert_eq!(coded(0x10_ffff), [0xf4, 0x8f, 0xbf, 0xbf]);
        assert_eq!(coded(0x7fff_ffff), [0xfd, 0xbf, 0xbf, 0xbf, 0xbf, 0xbf]);
        assert_eq!(
            coded((1 << 36) - 1),
            [0xfe, 0xbf, 0xbf, 0xbf, 0xbf, 0xbf, 0xbf]
        );
    }

    /// STREAMINFO of `block`-sample blocks at `rate` of `channels` of `bits`.
    fn stream_info(block: u16, rate: u32, channels: u8, bits: u8) -> Vec<u8> {
        let mut info = BitWriter::new();
        info.put(u64::from(block), 16);
        info.put(u64::from(block), 16);
        info.put(0, 48);
        info.put(u64::from(rate), 20);
        info.put(u64::from(channels - 1), 3);
        info.put(u64::from(bits - 1), 5);
        info.put(0, 36);
        info.put(0, 64);
        info.put(0, 64);
        info.into_bytes()
    }

    /// `frames` after `stream_info` as a FLAC file, as Symphonia decodes it to 32-bit samples,
    /// every frame decoding.
    fn decodes(test: &str, stream_info: &[u8], frames: &[Vec<u8>]) -> Vec<i32> {
        let mut file = b"fLaC\x80\x00\x00\x22".to_vec();
        file.extend_from_slice(stream_info);
        for frame in frames {
            file.extend_from_slice(frame);
        }
        let path = scratch(test).join("frames.flac");
        std::fs::write(&path, file).expect("FLAC file");
        let (params, packets) = symphonia_packets(&path);
        let mut decoder = symphonia::default::get_codecs()
            .make_audio_decoder(&params, &AudioDecoderOptions::default())
            .expect("a FLAC decoder");
        let mut samples = Vec::new();
        for (index, packet) in packets.iter().enumerate() {
            let buffer = decoder
                .decode(packet)
                .unwrap_or_else(|error| panic!("frame {index} decodes: {error}"));
            let mut decoded = Vec::new();
            buffer.copy_to_vec_interleaved::<i32>(&mut decoded);
            samples.extend(decoded);
        }
        let _ = std::fs::remove_dir_all(path.parent().expect("its directory"));
        samples
    }

    /// The header codes the rate and the sample size as STREAMINFO's, so that silence and the
    /// frames that carry samples decode at a rate no header code names.
    #[test]
    fn frames_decode_at_any_rate_and_sample_size() {
        for (rate, channels, bits) in [(65_535, 3, 24), (44_100, 1, 32), (8_000, 8, 4)] {
            let info = stream_info(1_024, rate, channels, bits);
            let flac = FlacSilence::new(&info, Some(&[0xff, 0xf8])).expect("FLAC silence");
            let channels = usize::from(channels);
            let peak = (1i64 << (bits - 1)) - 1;
            let samples: Vec<i32> = (0..300 * channels)
                .map(|index| ((index as i64 * 7_919) % (2 * peak) - peak) as i32)
                .collect();
            let frames = [
                flac.frame(0, 1_024),
                flac.verbatim(1_024, 1_024, &samples),
                flac.frame(2_048, 100),
            ];
            for frame in &frames {
                // The rate code, the low 4 bits of byte 2, and the sample size code, bits 3 to
                // 1 of byte 3: 0, "from STREAMINFO", each.
                assert_eq!(frame[2] & 0x0f, 0, "{rate} Hz: the rate code");
                assert_eq!(
                    (frame[3] >> 1) & 0x07,
                    0,
                    "{bits} bits: the sample size code"
                );
            }
            let decoded = decodes("flac-frames", &info, &frames);
            let label = format!("{rate} Hz, {bits} bits");
            assert_eq!(decoded.len(), (2_048 + 100) * channels, "{label}");
            let scaled: Vec<i32> = samples
                .iter()
                .map(|sample| sample << (32 - u32::from(bits)))
                .collect();
            let carried = &decoded[1_024 * channels..];
            assert_eq!(carried[..scaled.len()], scaled[..], "{label}");
            assert!(
                decoded[..1_024 * channels]
                    .iter()
                    .chain(&carried[scaled.len()..])
                    .all(|&sample| sample == 0),
                "{label}"
            );
        }
    }
}
