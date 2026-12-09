// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Streams that are their codec's frames one after another: MP3, ADTS and native FLAC.

use super::AudioWriter;
use crate::{
    Error,
    Result,
    bits::BitWriter,
    encode::{
        EncodedPacket,
        PacketEncoder,
        aac::Aac,
        flac::Flac,
        mp3::Mp3,
    },
    sink::ByteSink,
};

/// An encoder whose frames, one after another, are the stream.
pub(crate) trait FramedEncoder: PacketEncoder {
    /// What the stream begins with, before its first frame.
    fn header(&self) -> Vec<u8> {
        Vec::new()
    }

    /// What replaces the beginning of the stream once it ends, where the output can be
    /// rewritten: a header that counts what follows.
    fn final_header(&mut self) -> Option<Vec<u8>> {
        None
    }
}

/// A stream of frames one after another, from an encoder or copied from a source, after a
/// header of `header` bytes.
pub(crate) struct FramedFile {
    sink: ByteSink,
}

impl FramedFile {
    pub(crate) fn new(header: &[u8], mut sink: ByteSink) -> Result<Self> {
        sink.write_all(header)?;
        Ok(Self { sink })
    }

    pub(crate) fn push(&mut self, frame: &[u8]) -> Result<()> {
        self.sink.write_all(frame)
    }

    /// Ends the stream, writing `header` over its beginning where given and the output can be
    /// rewritten.
    pub(crate) fn finish(mut self, header: Option<&[u8]>) -> Result<()> {
        if let Some(header) = header {
            self.sink.rewrite_at(0, header)?;
        }
        self.sink.finish()
    }
}

/// An MP3 stream, whose Xing/Info tag is filled in once it ends; AAC in ADTS frames; or a
/// native FLAC stream, its marker and STREAMINFO alone as its metadata, then its frames
/// (RFC 9639, clause 6), STREAMINFO given its length and frame sizes once it ends.
pub(crate) struct FramedWriter<E> {
    encoder: E,
    file: FramedFile,
    packets: Vec<EncodedPacket>,
}

impl<E: FramedEncoder> FramedWriter<E> {
    pub(crate) fn new(encoder: E, sink: ByteSink) -> Result<Self> {
        let file = FramedFile::new(&encoder.header(), sink)?;
        Ok(Self {
            encoder,
            file,
            packets: Vec::new(),
        })
    }

    fn drain(&mut self) -> Result<()> {
        for packet in self.packets.drain(..) {
            self.file.push(&packet.data)?;
        }
        Ok(())
    }
}

impl<E: FramedEncoder> AudioWriter for FramedWriter<E> {
    fn write(&mut self, pcm: &[f32]) -> Result<()> {
        self.encoder.encode(pcm, &mut self.packets)?;
        self.drain()
    }

    fn finish(mut self: Box<Self>) -> Result<()> {
        self.encoder.finish(&mut self.packets)?;
        self.drain()?;
        let header = self.encoder.final_header();
        self.file.finish(header.as_deref())
    }
}

impl FramedEncoder for Mp3 {
    fn final_header(&mut self) -> Option<Vec<u8>> {
        self.take_info_tag()
    }
}

impl FramedEncoder for Aac {}

impl FramedEncoder for Flac {
    fn header(&self) -> Vec<u8> {
        flac_header(&self.stream_info().to_bytes())
    }

    fn final_header(&mut self) -> Option<Vec<u8>> {
        Some(self.header())
    }
}

/// The marker and a last metadata block of STREAMINFO, whose data is `info`.
pub(crate) fn flac_header(info: &[u8]) -> Vec<u8> {
    let mut header = Vec::with_capacity(4 + 4 + info.len());
    header.extend_from_slice(b"fLaC");
    header.extend_from_slice(&streaminfo_block(info, true));
    header
}

/// STREAMINFO, whose data is `info`, as a metadata block, its header first.
pub(crate) fn streaminfo_block(info: &[u8], last: bool) -> Vec<u8> {
    let mut block = Vec::with_capacity(4 + info.len());
    block.push(if last { 0x80 } else { 0x00 });
    block.extend_from_slice(&(info.len() as u32).to_be_bytes()[1..]);
    block.extend_from_slice(info);
    block
}

/// The fields of each ADTS header of a stream of AAC (ISO/IEC 13818-7, clause 6.2), which
/// frame its `raw_data_block()`s one each.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AdtsFraming {
    /// The audio object type less 1.
    pub(crate) profile: u8,
    pub(crate) rate_index: u8,
    pub(crate) channel_configuration: u8,
}

impl AdtsFraming {
    /// `block` in an ADTS frame: a header without a CRC, then the block.
    pub(crate) fn frame(&self, block: &[u8], out: &mut Vec<u8>) -> Result<()> {
        let length = ADTS_HEADER_BYTES + block.len();
        if length > MAX_ADTS_FRAME_BYTES {
            return Err(Error::Encode(format!(
                "ADTS: a raw_data_block() of {} bytes, past what a frame holds",
                block.len()
            )));
        }
        let mut header = BitWriter::new();
        header.put(0xfff, 12);
        header.put(0, 1); // ID: MPEG-4
        header.put(0, 2); // layer
        header.put(1, 1); // protection_absent
        header.put(u64::from(self.profile), 2);
        header.put(u64::from(self.rate_index), 4);
        header.put(0, 1); // private_bit
        header.put(u64::from(self.channel_configuration), 3);
        header.put(0, 4); // original_copy, home, copyright_identification_bit and _start
        header.put(length as u64, 13);
        header.put(0x7ff, 11); // adts_buffer_fullness: of a variable rate
        header.put(0, 2); // number_of_raw_data_blocks_in_frame, less 1
        out.extend_from_slice(header.bytes());
        out.extend_from_slice(block);
        Ok(())
    }
}

const ADTS_HEADER_BYTES: usize = 7;
/// The most aac_frame_length's 13 bits hold.
const MAX_ADTS_FRAME_BYTES: usize = (1 << 13) - 1;
