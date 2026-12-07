// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! MP4 files of packets, as chelys writes them: whole files, streamed fragmented files, and the
//! fragments of HLS.

use chelys::mp4::{
    self,
    FragmentOptions,
    FragmentedWriter,
    StreamingWriter,
    Track,
};

use super::AudioWriter;
use crate::{
    Error,
    Result,
    encode::{
        EncodedPacket,
        PacketEncoder,
        aac::Aac,
        alac::Alac,
        flac::Flac,
        opus::Opus,
    },
    sink::ByteSink,
};

/// An encoder whose packets an MP4 track holds.
pub(crate) enum Mp4Encoder {
    Aac(Box<Aac>),
    Alac(Box<Alac>),
    Flac(Box<Flac>),
    Opus(Box<Opus>),
}

impl Mp4Encoder {
    fn encoder(&mut self) -> &mut dyn PacketEncoder {
        match self {
            Self::Aac(encoder) => encoder.as_mut(),
            Self::Alac(encoder) => encoder.as_mut(),
            Self::Flac(encoder) => encoder.as_mut(),
            Self::Opus(encoder) => encoder.as_mut(),
        }
    }

    /// The track of the packets so far: for FLAC, whose STREAMINFO counts them, of those.
    pub(crate) fn track(&self) -> Result<Track> {
        let track = match self {
            Self::Aac(encoder) => encoder.track()?,
            Self::Alac(encoder) => mp4::alac::Config::from_magic_cookie(&encoder.magic_cookie())
                .map(Track::from)
                .map_err(|error| Error::Encode(format!("MP4 ALAC: {error}")))?,
            Self::Flac(encoder) => {
                mp4::flac::Config::from_streaminfo(&encoder.stream_info().to_bytes())
                    .map(Track::from)
                    .map_err(|error| Error::Encode(format!("MP4 FLAC: {error}")))?
            }
            Self::Opus(encoder) => mp4::opus::Config::from_id_header(encoder.id_header())
                .map(Track::from)
                .map_err(|error| Error::Encode(format!("MP4 Opus: {error}")))?,
        };
        Ok(track)
    }
}

impl PacketEncoder for Mp4Encoder {
    fn encode(&mut self, pcm: &[f32], out: &mut Vec<EncodedPacket>) -> Result<()> {
        self.encoder().encode(pcm, out)
    }

    fn finish(&mut self, out: &mut Vec<EncodedPacket>) -> Result<()> {
        self.encoder().finish(out)
    }
}

/// A whole MP4 file of AAC, ALAC or Opus, its media written as it is encoded and its index
/// last. An output that can seek holds the media in one box, whose size is written once the
/// stream ends; one that can't, in a box of each second.
pub(crate) struct Mp4Writer {
    encoder: Mp4Encoder,
    writer: StreamingWriter<ByteSink>,
    channels: usize,
    frames_in: u64,
    packets: Vec<EncodedPacket>,
}

impl Mp4Writer {
    pub(crate) fn new(encoder: Mp4Encoder, channels: usize, sink: ByteSink) -> Result<Self> {
        let track = encoder.track()?;
        let writer = match sink.rewritable() {
            true => StreamingWriter::new_seekable(track, sink),
            false => StreamingWriter::new(track, sink),
        };
        Ok(Self {
            encoder,
            writer,
            channels,
            frames_in: 0,
            packets: Vec::new(),
        })
    }

    fn push(&mut self) -> Result<()> {
        for packet in self.packets.drain(..) {
            self.writer
                .push_with_duration(&packet.data, packet.samples)
                .map_err(|error| Error::Encode(format!("MP4: {error}")))?;
        }
        Ok(())
    }
}

impl AudioWriter for Mp4Writer {
    fn write(&mut self, pcm: &[f32]) -> Result<()> {
        self.frames_in += (pcm.len() / self.channels) as u64;
        self.encoder.encode(pcm, &mut self.packets)?;
        self.push()
    }

    fn finish(mut self: Box<Self>) -> Result<()> {
        self.encoder.finish(&mut self.packets)?;
        self.push()?;
        // AAC's delay and Opus's pre-skip are left out by the edit list, which presents the
        // input's frames, in the track's timescale: Opus's 48 kHz, whatever it encodes at.
        let length = match &self.encoder {
            Mp4Encoder::Aac(_) => Some(self.frames_in),
            Mp4Encoder::Opus(encoder) => Some(encoder.length()),
            Mp4Encoder::Alac(_) | Mp4Encoder::Flac(_) => None,
        };
        let mut sink = self
            .writer
            .finish(length)
            .map_err(|unfinished| Error::Encode(format!("MP4: {}", unfinished.error())))?;
        sink.finish()
    }
}

/// A fragmented MP4 file, for a stream read as it is written: each second of packets is written
/// as it is encoded. Where its length is known it declares it, so that it presents the input's
/// frames and not the padding of its last packet, which a player presents of a file of no
/// length.
pub(crate) struct FragmentedMp4Writer {
    encoder: Mp4Encoder,
    writer: FragmentedWriter,
    packets: Vec<EncodedPacket>,
    bytes: Vec<u8>,
    sink: ByteSink,
}

impl FragmentedMp4Writer {
    /// The file of `encoder`'s packets of `length` frames of input, where known.
    pub(crate) fn new(
        encoder: Mp4Encoder,
        length: Option<u64>,
        mut sink: ByteSink,
    ) -> Result<Self> {
        let options = FragmentOptions::default();
        let options = match length {
            Some(length) => options.length(length),
            None => options,
        };
        let writer = FragmentedWriter::new(encoder.track()?, options);
        sink.write_all(writer.init_segment())?;
        Ok(Self {
            encoder,
            writer,
            packets: Vec::new(),
            bytes: Vec::new(),
            sink,
        })
    }

    fn push(&mut self) -> Result<()> {
        for packet in self.packets.drain(..) {
            self.writer
                .push_with_duration(&packet.data, packet.samples, &mut self.bytes)
                .map_err(|error| Error::Encode(format!("fMP4: {error}")))?;
        }
        self.sink.write_all(&self.bytes)?;
        self.bytes.clear();
        Ok(())
    }
}

impl AudioWriter for FragmentedMp4Writer {
    fn write(&mut self, pcm: &[f32]) -> Result<()> {
        self.encoder.encode(pcm, &mut self.packets)?;
        self.push()
    }

    fn finish(mut self: Box<Self>) -> Result<()> {
        self.encoder.finish(&mut self.packets)?;
        self.push()?;
        let Self {
            writer,
            mut bytes,
            mut sink,
            ..
        } = *self;
        writer
            .finish(&mut bytes)
            .map_err(|unfinished| Error::Encode(format!("fMP4: {}", unfinished.error())))?;
        sink.write_all(&bytes)?;
        sink.finish()
    }
}
