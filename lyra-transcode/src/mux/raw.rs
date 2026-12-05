// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Streams that are their codec's frames one after another: MP3, ADTS and native FLAC.

use super::AudioWriter;
use crate::{
    Result,
    encode::{
        EncodedPacket,
        PacketEncoder,
        aac::Aac,
        flac::{
            Flac,
            StreamInfoBlock,
        },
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

/// An MP3 stream, whose Xing/Info tag is filled in once it ends; AAC in ADTS frames; or a
/// native FLAC stream, its marker and STREAMINFO alone as its metadata, then its frames
/// (RFC 9639, clause 6), STREAMINFO given its length and frame sizes once it ends.
pub(crate) struct FramedWriter<E> {
    encoder: E,
    sink: ByteSink,
    packets: Vec<EncodedPacket>,
}

impl<E: FramedEncoder> FramedWriter<E> {
    pub(crate) fn new(encoder: E, mut sink: ByteSink) -> Result<Self> {
        sink.write_all(&encoder.header())?;
        Ok(Self {
            encoder,
            sink,
            packets: Vec::new(),
        })
    }

    fn drain(&mut self) -> Result<()> {
        for packet in self.packets.drain(..) {
            self.sink.write_all(&packet.data)?;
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
        if let Some(header) = self.encoder.final_header() {
            self.sink.rewrite_at(0, &header)?;
        }
        self.sink.finish()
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
        flac_header(&self.stream_info())
    }

    fn final_header(&mut self) -> Option<Vec<u8>> {
        Some(self.header())
    }
}

/// The marker and a last metadata block of STREAMINFO.
pub(crate) fn flac_header(info: &StreamInfoBlock) -> Vec<u8> {
    let mut header = Vec::with_capacity(4 + 4 + StreamInfoBlock::LEN);
    header.extend_from_slice(b"fLaC");
    header.extend_from_slice(&streaminfo_block(info, true));
    header
}

/// STREAMINFO as a metadata block, its header first.
pub(crate) fn streaminfo_block(info: &StreamInfoBlock, last: bool) -> Vec<u8> {
    let mut block = Vec::with_capacity(4 + StreamInfoBlock::LEN);
    block.push(if last { 0x80 } else { 0x00 });
    block.extend_from_slice(&(StreamInfoBlock::LEN as u32).to_be_bytes()[1..]);
    block.extend_from_slice(&info.to_bytes());
    block
}
