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

/// An MP4 file of packets, from an encoder or copied from a source. A whole file has its media
/// written as it comes and its index last: in one box, whose size is written once the stream
/// ends, where the output can seek, and in a box of each second where it can't. A fragmented
/// file, for a stream read as it is written, has each second of packets written as it comes,
/// and declares its length when made where it is known, so that it presents the input's frames
/// and not the padding of its last packet, which a player presents of a file of no length.
pub(crate) enum Mp4File {
    Whole(Box<StreamingWriter<ByteSink>>),
    Fragmented(Box<Fragmented>),
}

pub(crate) struct Fragmented {
    writer: FragmentedWriter,
    bytes: Vec<u8>,
    sink: ByteSink,
}

impl Mp4File {
    pub(crate) fn whole(track: Track, sink: ByteSink) -> Self {
        Self::Whole(Box::new(match sink.rewritable() {
            true => StreamingWriter::new_seekable(track, sink),
            false => StreamingWriter::new(track, sink),
        }))
    }

    /// A fragmented file of `track`, of `length` frames of input in the track's timescale,
    /// where known.
    pub(crate) fn fragmented(
        track: Track,
        length: Option<u64>,
        mut sink: ByteSink,
    ) -> Result<Self> {
        let options = FragmentOptions::default();
        let options = match length {
            Some(length) => options.length(length),
            None => options,
        };
        let writer = FragmentedWriter::new(track, options);
        sink.write_all(writer.init_segment())?;
        Ok(Self::Fragmented(Box::new(Fragmented {
            writer,
            bytes: Vec::new(),
            sink,
        })))
    }

    /// Writes a packet of `samples` in the track's timescale, or as many as the track reads
    /// from the packet without them.
    pub(crate) fn push(&mut self, packet: &[u8], samples: Option<u32>) -> Result<()> {
        match self {
            Self::Whole(writer) => match samples {
                Some(samples) => writer.push_with_duration(packet, samples),
                None => writer.push(packet),
            }
            .map_err(|error| Error::Encode(format!("MP4: {error}"))),
            Self::Fragmented(file) => {
                let Fragmented {
                    writer,
                    bytes,
                    sink,
                } = file.as_mut();
                match samples {
                    Some(samples) => writer.push_with_duration(packet, samples, bytes),
                    None => writer.push(packet, bytes),
                }
                .map_err(|error| Error::Encode(format!("fMP4: {error}")))?;
                sink.write_all(bytes)?;
                bytes.clear();
                Ok(())
            }
        }
    }

    /// Ends the file. A whole file presents `length` frames of input after the track's delay
    /// or pre-skip, in the track's timescale, where given; a fragmented one declared its own
    /// when made.
    pub(crate) fn finish(self, length: Option<u64>) -> Result<()> {
        match self {
            Self::Whole(writer) => {
                let mut sink = writer
                    .finish(length)
                    .map_err(|unfinished| Error::Encode(format!("MP4: {}", unfinished.error())))?;
                sink.finish()
            }
            Self::Fragmented(file) => {
                let Fragmented {
                    writer,
                    mut bytes,
                    mut sink,
                } = *file;
                writer
                    .finish(&mut bytes)
                    .map_err(|unfinished| Error::Encode(format!("fMP4: {}", unfinished.error())))?;
                sink.write_all(&bytes)?;
                sink.finish()
            }
        }
    }
}

/// An MP4 file of AAC, ALAC or Opus, written as it is encoded.
pub(crate) struct Mp4Writer {
    encoder: Mp4Encoder,
    file: Mp4File,
    channels: usize,
    frames_in: u64,
    packets: Vec<EncodedPacket>,
}

impl Mp4Writer {
    pub(crate) fn new(encoder: Mp4Encoder, file: Mp4File, channels: usize) -> Self {
        Self {
            encoder,
            file,
            channels,
            frames_in: 0,
            packets: Vec::new(),
        }
    }

    fn push(&mut self) -> Result<()> {
        for packet in self.packets.drain(..) {
            self.file.push(&packet.data, Some(packet.samples))?;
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
        self.file.finish(length)
    }
}
