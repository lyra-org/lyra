// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! FLAC frames encoded with flac-codec, of a fixed block size, and the STREAMINFO that
//! describes them, which is written here so that it can be given before the stream ends.

use std::{
    io::Write,
    sync::{
        Arc,
        Mutex,
        PoisonError,
    },
};

use flac_codec::encode::{
    FlacStreamWriter,
    Options,
};

use super::{
    EncodedPacket,
    PacketEncoder,
    Settings,
    refused,
    to_int,
};
use crate::{
    Error,
    Result,
};

/// The samples of each channel a frame codes, as the reference encoder's default.
pub(crate) const BLOCK_SIZE: usize = 4_096;
const MIN_STREAMINFO_BLOCK: u16 = 16;

/// The STREAMINFO metadata block's data (RFC 9639, clause 8.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StreamInfoBlock {
    pub(crate) min_block: u16,
    pub(crate) max_block: u16,
    pub(crate) min_frame: u32,
    pub(crate) max_frame: u32,
    pub(crate) sample_rate: u32,
    pub(crate) channels: u8,
    pub(crate) bits: u8,
    pub(crate) total_samples: u64,
    /// The MD5 checksum of the audio, all zero where it is unknown.
    pub(crate) md5: [u8; 16],
}

impl StreamInfoBlock {
    pub(crate) const LEN: usize = 34;

    pub(crate) fn to_bytes(self) -> [u8; Self::LEN] {
        let mut block = [0u8; Self::LEN];
        block[0..2].copy_from_slice(&self.min_block.to_be_bytes());
        block[2..4].copy_from_slice(&self.max_block.to_be_bytes());
        block[4..7].copy_from_slice(&self.min_frame.to_be_bytes()[1..]);
        block[7..10].copy_from_slice(&self.max_frame.to_be_bytes()[1..]);
        let packed = (u64::from(self.sample_rate) << 44)
            | (u64::from(self.channels - 1) << 41)
            | (u64::from(self.bits - 1) << 36)
            | (self.total_samples & 0xf_ffff_ffff);
        block[10..18].copy_from_slice(&packed.to_be_bytes());
        block[18..].copy_from_slice(&self.md5);
        block
    }
}

pub(crate) struct Flac {
    writer: FlacStreamWriter<FrameBytes>,
    /// The bytes `writer` writes a frame to.
    frame: FrameBytes,
    channels: usize,
    bits: u32,
    pending: Vec<i32>,
    info: StreamInfoBlock,
    /// The checksum of the samples coded so far.
    md5: md5::Context,
    /// The samples of a block as the checksum takes them: little-endian, in whole bytes.
    md5_bytes: Vec<u8>,
}

impl Flac {
    pub(crate) fn new(settings: &Settings) -> Result<Self> {
        let channels = settings.channels;
        let bits = settings.bits;
        // A stream the encoder can't code is refused now rather than at its first frame.
        FlacStreamWriter::new(std::io::sink(), Options::default())
            .write(
                settings.sample_rate,
                u8::try_from(channels).unwrap_or(u8::MAX),
                bits,
                &vec![0; channels],
            )
            .map_err(|error| {
                refused(
                    "FLAC",
                    format!(
                        "{channels} channels of {bits} bits at {} Hz ({error})",
                        settings.sample_rate
                    ),
                )
            })?;
        let frame = FrameBytes::default();
        Ok(Self {
            writer: FlacStreamWriter::new(frame.clone(), Options::default()),
            frame,
            channels,
            bits,
            pending: Vec::new(),
            info: StreamInfoBlock {
                min_block: BLOCK_SIZE as u16,
                max_block: BLOCK_SIZE as u16,
                min_frame: 0,
                max_frame: 0,
                sample_rate: settings.sample_rate,
                channels: channels as u8,
                bits: bits as u8,
                total_samples: 0,
                md5: [0; 16],
            },
            md5: md5::Context::new(),
            md5_bytes: Vec::new(),
        })
    }

    /// Numbers the frames as those after `blocks` others, by coding as many of a sample each.
    pub(crate) fn skip(&mut self, blocks: u64) -> Result<()> {
        let silence = vec![0; self.channels];
        for _ in 0..blocks {
            self.writer
                .write(
                    self.info.sample_rate,
                    self.info.channels,
                    self.bits,
                    &silence,
                )
                .map_err(|error| Error::Encode(format!("FLAC: {error}")))?;
            self.frame.take();
        }
        Ok(())
    }

    /// The STREAMINFO of the frames so far: before the first, of an unknown length, frame
    /// sizes and checksum.
    pub(crate) fn stream_info(&self) -> StreamInfoBlock {
        StreamInfoBlock {
            md5: match self.info.total_samples {
                0 => [0; 16],
                _ => self.md5.clone().finalize().0,
            },
            ..self.info
        }
    }

    fn encode_block(
        &mut self,
        from: usize,
        len: usize,
        out: &mut Vec<EncodedPacket>,
    ) -> Result<()> {
        let frames = len / self.channels;
        let samples = &self.pending[from..from + len];
        self.writer
            .write(
                self.info.sample_rate,
                self.info.channels,
                self.bits,
                samples,
            )
            .map_err(|error| Error::Encode(format!("FLAC: {error}")))?;
        let width = self.bits.div_ceil(8) as usize;
        self.md5_bytes.clear();
        for sample in samples {
            self.md5_bytes
                .extend_from_slice(&sample.to_le_bytes()[..width]);
        }
        self.md5.consume(&self.md5_bytes);
        let data = self.frame.take();
        let size = data.len() as u32;
        let first = self.info.total_samples == 0;
        self.info.min_frame = match first {
            true => size,
            false => self.info.min_frame.min(size),
        };
        self.info.max_frame = self.info.max_frame.max(size);
        self.info.total_samples += frames as u64;
        // STREAMINFO block sizes are at least 16, as the last block alone may be shorter.
        if first && frames < BLOCK_SIZE {
            let bound = (frames as u16).max(MIN_STREAMINFO_BLOCK);
            self.info.min_block = bound;
            self.info.max_block = bound;
        }
        out.push(EncodedPacket {
            data,
            samples: frames as u32,
        });
        Ok(())
    }
}

/// The bytes of a frame, shared between the encoder that writes them and the one that takes
/// them.
#[derive(Clone, Default)]
struct FrameBytes(Arc<Mutex<Vec<u8>>>);

impl FrameBytes {
    fn take(&self) -> Vec<u8> {
        std::mem::take(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

impl Write for FrameBytes {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl PacketEncoder for Flac {
    fn encode(&mut self, pcm: &[f32], out: &mut Vec<EncodedPacket>) -> Result<()> {
        let bits = self.bits;
        self.pending
            .extend(pcm.iter().map(|&sample| to_int(sample, bits)));
        let block = BLOCK_SIZE * self.channels;
        let mut from = 0;
        while self.pending.len() - from >= block {
            self.encode_block(from, block, out)?;
            from += block;
        }
        self.pending.drain(..from);
        Ok(())
    }

    fn finish(&mut self, out: &mut Vec<EncodedPacket>) -> Result<()> {
        if !self.pending.is_empty() {
            let len = self.pending.len();
            self.encode_block(0, len, out)?;
            self.pending.clear();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use flac_codec::decode::{
        FlacSampleReader,
        Verified,
        verify_reader,
    };

    use super::*;
    use crate::{
        format::AudioCodec,
        mux::raw::flac_header,
    };

    #[test]
    fn frames_decode_to_their_samples_and_streaminfo_describes_them() {
        for (channels, bits, frames) in [
            (2, 24, 2 * BLOCK_SIZE + 5),
            (1, 16, BLOCK_SIZE + 1),
            (1, 16, 1),
        ] {
            let settings = Settings {
                codec: AudioCodec::Flac,
                sample_rate: 44_100,
                channels,
                bits,
                rate: None,
            };
            let pcm: Vec<f32> = (0..frames * channels)
                .map(|n| ((n as f32 * 0.37).sin() + (n * n % 89) as f32 / 400.0) * 0.6)
                .collect();
            let mut encoder = Flac::new(&settings).expect("FLAC encoder");
            let mut packets = Vec::new();
            encoder.encode(&pcm, &mut packets).expect("encodes");
            encoder.finish(&mut packets).expect("finishes");
            let info = encoder.stream_info();
            let sizes = packets.iter().map(|packet| packet.data.len() as u32);
            assert_eq!(info.min_frame, sizes.clone().min().expect("frames"));
            assert_eq!(info.max_frame, sizes.max().expect("frames"));
            assert_eq!(info.total_samples, frames as u64);
            assert!((16..=BLOCK_SIZE as u16).contains(&info.min_block));
            assert!(info.max_block >= info.min_block);

            let mut flac = flac_header(&info.to_bytes(), true);
            for packet in &packets {
                flac.extend_from_slice(&packet.data);
            }
            assert_eq!(
                verify_reader(&flac[..]).expect("decodes"),
                Verified::MD5Match
            );
            let mut decoded = vec![0; pcm.len() + 1];
            let mut reader = FlacSampleReader::new(&flac[..]).expect("reader");
            let mut read = 0;
            while let Ok(len @ 1..) = reader.read(&mut decoded[read..]) {
                read += len;
            }
            let expected: Vec<i32> = pcm.iter().map(|&sample| to_int(sample, bits)).collect();
            assert_eq!(&decoded[..read], &expected[..], "{channels} of {bits} bits");
        }
    }

    #[test]
    fn a_rate_no_frame_header_codes_is_refused_up_front() {
        let settings = |sample_rate| Settings {
            codec: AudioCodec::Flac,
            sample_rate,
            channels: 2,
            bits: 16,
            rate: None,
        };
        assert!(Flac::new(&settings(70_010)).is_ok());
        assert!(matches!(
            Flac::new(&settings(70_001)),
            Err(Error::OpenEncoder(_))
        ));
    }

    #[test]
    fn stream_info_packs_its_fields() {
        let block = StreamInfoBlock {
            min_block: 4096,
            max_block: 4096,
            min_frame: 14,
            max_frame: 0x01_0203,
            sample_rate: 44_100,
            channels: 2,
            bits: 16,
            total_samples: 88_200,
            md5: [7; 16],
        }
        .to_bytes();
        assert_eq!(&block[..10], &[16, 0, 16, 0, 0, 0, 14, 1, 2, 3]);
        assert_eq!(
            &block[10..18],
            &[0x0a, 0xc4, 0x42, 0xf0, 0x00, 0x01, 0x58, 0x88]
        );
        assert_eq!(&block[18..], &[7; 16]);
    }
}
