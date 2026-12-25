// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Reading a file's audio: its container, chosen by the type lofty reads it as, and its
//! decoder.

pub(crate) mod adts;
pub(crate) mod alac;
pub(crate) mod flac;
mod mpeg;
pub(crate) mod opus;

use std::{
    collections::VecDeque,
    fs::{
        File,
        Metadata,
    },
    io::{
        BufReader,
        Cursor,
        Read,
        Seek,
    },
    path::Path,
};

use aac_decoder_symphonia::AacDecoder;
use ape_codec_symphonia::{
    ApeDecoder,
    ApeReader,
};
use lofty::file::FileType;
use symphonia::{
    core::{
        audio::Channels,
        codecs::{
            CodecParameters,
            audio::{
                AudioCodecParameters,
                AudioDecoder,
                AudioDecoderOptions,
                well_known::{
                    CODEC_ID_AAC,
                    CODEC_ID_ALAC,
                    CODEC_ID_FLAC,
                    CODEC_ID_MONKEYS_AUDIO,
                    CODEC_ID_MP3,
                    CODEC_ID_OPUS,
                    CODEC_ID_VORBIS,
                    profiles::{
                        CODEC_PROFILE_AAC_HE,
                        CODEC_PROFILE_AAC_HE_V2,
                    },
                },
            },
        },
        errors::Error as SymphoniaError,
        formats::{
            FormatOptions,
            FormatReader,
            SeekMode,
            SeekTo,
            SeekedTo,
            TrackType,
        },
        io::{
            MediaSourceStream,
            ReadOnlySource,
        },
        packet::Packet,
        units::{
            Duration,
            TimeBase,
            Timestamp,
        },
    },
    default::formats::{
        AiffReader,
        FlacReader,
        IsoMp4Reader,
        MpaReader,
        OggReader,
        WavReader,
    },
};

use crate::{
    Error,
    Result,
    format::SUPPORTED_SAMPLE_RATES_HZ,
    layout::Layout,
};

/// What codec a source's audio is in, as far as copying it matters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SourceCodec {
    Aac,
    Alac,
    Flac,
    Mp3,
    Opus,
    Other,
}

/// A file's audio track, read packet by packet and decoded to interleaved samples.
///
/// Its frames are the decoder's, at the rate it outputs, which SBR makes twice the rate the
/// container times HE-AAC at: packets' timestamps, durations and trims are taken to them.
pub(crate) struct Source {
    reader: Box<dyn FormatReader>,
    track_id: u32,
    /// The time base of the track's timestamps, or a tick for each frame at the track's rate.
    time_base: Option<TimeBase>,
    decoder: Decoder,
    pub(crate) codec: SourceCodec,
    pub(crate) params: AudioCodecParameters,
    /// The rate the track's parameters give, at which packets' trims count frames.
    track_rate: u32,
    /// The rate the decoder outputs.
    pub(crate) sample_rate: u32,
    /// Whether the audio is HE-AAC: AAC whose decoder found SBR in its first packet, by which
    /// it settles whether the stream has it.
    pub(crate) high_efficiency: bool,
    /// The bits of each sample, where the source is lossless or PCM.
    pub(crate) bits_per_sample: Option<u32>,
    /// The frames the track presents, where its container counts them: not where its reader
    /// estimates them from the bitrate, as of ADTS and of MPEG audio, whose frames may vary in
    /// size.
    pub(crate) frames: Option<u64>,
    /// The frames a decoder needs before a frame to decode it as the whole stream does.
    pre_roll: u64,
    layout: Layout,
    /// The channels the decoder last gave, of which `layout` is the layout.
    channels: Option<Channels>,
    samples: Vec<f32>,
    /// Where the packets read since the last that decoded to audio end, where they failed to.
    lost_to: Option<u64>,
    /// Packets read before they are asked for, to be given first.
    pending: VecDeque<Packet>,
    /// The packets before the first the track presents, as an edit list leaves an encoder's
    /// delay out, which a seek can't go back to: given again where a seek's pre-roll reaches
    /// the start. `None` where they hold more than a source keeps.
    head: Option<Vec<Packet>>,
    /// Whether the container doesn't count the stream's frames, which its reader estimates
    /// from the first frames' bitrate: ADTS, and MPEG audio whose first frame holds no Xing,
    /// Info or VBRI frame count.
    pub(crate) uncounted: bool,
    /// The AudioSpecificConfig of an ADTS stream, which its reader gives none of: made of its
    /// first frame, where that describes one.
    adts_config: Option<Vec<u8>>,
}

/// What the start of a stream tells apart from its reader.
struct StreamStart {
    file_type: FileType,
    /// An ADTS stream's first frame, of whose header the reader keeps neither the profile nor a
    /// program_config_element() in place of a channel configuration.
    adts_frame: Option<Vec<u8>>,
    /// [`Source::uncounted`].
    uncounted: bool,
}

impl StreamStart {
    fn read(file_type: FileType, stream: impl Read) -> Result<Self> {
        let (adts_frame, uncounted) = match file_type {
            FileType::Aac => (adts::first_frame(stream).map_err(Error::ReadInput)?, true),
            FileType::Mpeg => (
                None,
                !mpeg::counts_frames(stream).map_err(Error::ReadInput)?,
            ),
            _ => (None, false),
        };
        Ok(Self {
            file_type,
            adts_frame,
            uncounted,
        })
    }
}

/// What a packet decoded to.
enum Decoding {
    /// Audio, from the frame at this position.
    Audio(i64),
    /// None, as a packet its trims leave nothing of gives.
    Nothing,
    /// None, the packet damaged.
    Failed,
}

/// A run of decoded audio, interleaved.
pub(crate) struct Decoded<'a> {
    pub(crate) samples: &'a [f32],
    pub(crate) layout: &'a Layout,
    /// The frame of the first sample, counted on the source's timeline from its first frame
    /// to be presented.
    pub(crate) position: i64,
}

enum Decoder {
    Symphonia {
        decoder: Box<dyn AudioDecoder>,
        /// Whether the decoder leaves out the frames a packet's trims mark.
        trims: bool,
    },
    Opus(Box<opus::Decoder>),
}

impl Decoder {
    fn reset(&mut self) {
        match self {
            Self::Symphonia { decoder, .. } => decoder.reset(),
            Self::Opus(decoder) => decoder.reset(),
        }
    }
}

impl Source {
    pub(crate) fn open(path: &Path) -> Result<Self> {
        Self::open_expected(path, |_| true)
    }

    /// Opens the file at `path` where `expected` takes what it opened, by its metadata.
    pub(crate) fn open_expected(
        path: &Path,
        expected: impl FnOnce(&Metadata) -> bool,
    ) -> Result<Self> {
        let mut file = File::open(path).map_err(Error::ReadInput)?;
        let metadata = file.metadata().map_err(Error::ReadInput)?;
        if !expected(&metadata) {
            return Err(Error::InputChanged);
        }
        // A file is opened once, so that a pipe's audio is read whole, and nothing is read of a
        // file put in its place: its start is read again from a regular file, and kept for the
        // decoder of a pipe.
        let regular = metadata.is_file();
        let (start, mss) = if regular {
            let file_type = guess_file_type(BufReader::new(&mut file))?;
            file.rewind().map_err(Error::ReadInput)?;
            let start = StreamStart::read(file_type, &mut file)?;
            file.rewind().map_err(Error::ReadInput)?;
            let mss = MediaSourceStream::new(Box::new(file), Default::default());
            (start, mss)
        } else {
            let mut head = Vec::new();
            (&mut file)
                .take(PIPE_HEAD_BYTES)
                .read_to_end(&mut head)
                .map_err(Error::ReadInput)?;
            let start = StreamStart::read(guess_file_type(Cursor::new(&head))?, &*head)?;
            let source = ReadOnlySource::new(Cursor::new(head).chain(file));
            (
                start,
                MediaSourceStream::new(Box::new(source), Default::default()),
            )
        };
        let StreamStart {
            file_type,
            adts_frame,
            uncounted,
        } = start;
        let options = FormatOptions::default();
        let reader: Box<dyn FormatReader> = match file_type {
            FileType::Vorbis | FileType::Opus | FileType::OggFlac => {
                Box::new(OggReader::try_new(mss, options)?)
            }
            FileType::Flac => Box::new(FlacReader::try_new(mss, options)?),
            FileType::Aac => Box::new(adts::AdtsReader::try_new(mss)?),
            FileType::Mpeg => Box::new(MpaReader::try_new(mss, options)?),
            FileType::Mp4 => Box::new(IsoMp4Reader::try_new(mss, options)?),
            FileType::Wav => Box::new(WavReader::try_new(mss, options)?),
            FileType::Aiff => Box::new(AiffReader::try_new(mss, options)?),
            FileType::Ape => Box::new(ApeReader::try_new(mss, options)?),
            other => {
                return Err(Error::UnsupportedInput(format!(
                    "no decoder for {other:?} files"
                )));
            }
        };
        let mut source = Self::from_reader(reader, uncounted)?;
        source.adts_config = adts_frame.and_then(|frame| adts::audio_specific_config(&frame).ok());
        Ok(source)
    }

    /// The source of the track `reader` reads, whose length the reader estimates where
    /// `uncounted`.
    fn from_reader(reader: Box<dyn FormatReader>, uncounted: bool) -> Result<Self> {
        let track = reader
            .default_track(TrackType::Audio)
            .ok_or(Error::NoAudioStream)?;
        let Some(CodecParameters::Audio(params)) = &track.codec_params else {
            return Err(Error::NoAudioStream);
        };
        let params = params.clone();
        let track_id = track.id;
        let track_rate = params.sample_rate.unwrap_or(0);
        let time_base = track
            .time_base
            .or_else(|| TimeBase::try_from_recip(track_rate));
        let num_frames = track.num_frames.filter(|_| !uncounted);
        let duration = track.duration.filter(|_| !uncounted);

        let (decoder, codec, sample_rate) = if params.codec == CODEC_ID_OPUS {
            let decoder = opus::Decoder::new(&params)?;
            (
                Decoder::Opus(Box::new(decoder)),
                SourceCodec::Opus,
                opus::SAMPLE_RATE,
            )
        } else {
            let options = AudioDecoderOptions::default();
            let unsupported = |error: SymphoniaError| Error::UnsupportedInput(error.to_string());
            let decoder: Box<dyn AudioDecoder> = match params.codec {
                CODEC_ID_AAC => {
                    Box::new(AacDecoder::try_new(&params, &options).map_err(unsupported)?)
                }
                CODEC_ID_MONKEYS_AUDIO => {
                    Box::new(ApeDecoder::try_new(&params, &options).map_err(unsupported)?)
                }
                _ => symphonia::default::get_codecs()
                    .make_audio_decoder(&params, &options)
                    .map_err(unsupported)?,
            };
            let trims = [CODEC_ID_AAC, CODEC_ID_MP3, CODEC_ID_VORBIS].contains(&params.codec);
            let codec = match params.codec {
                CODEC_ID_AAC => SourceCodec::Aac,
                CODEC_ID_MP3 => SourceCodec::Mp3,
                CODEC_ID_FLAC => SourceCodec::Flac,
                CODEC_ID_ALAC => SourceCodec::Alac,
                _ => SourceCodec::Other,
            };
            let decoder = Decoder::Symphonia { decoder, trims };
            (decoder, codec, track_rate)
        };
        let layout = match &decoder {
            Decoder::Opus(decoder) => decoder.layout().clone(),
            Decoder::Symphonia { .. } => params
                .channels
                .as_ref()
                .map_or(Layout::Discrete(0), Layout::of),
        };
        let bits_per_sample = match codec {
            SourceCodec::Aac | SourceCodec::Mp3 | SourceCodec::Opus => None,
            _ if params.codec == CODEC_ID_VORBIS => None,
            _ => params.bits_per_sample,
        };
        let mut source = Self {
            reader,
            track_id,
            time_base,
            decoder,
            codec,
            params,
            track_rate,
            sample_rate,
            high_efficiency: false,
            bits_per_sample,
            frames: None,
            pre_roll: 0,
            layout,
            channels: None,
            samples: Vec::new(),
            lost_to: None,
            pending: VecDeque::new(),
            head: None,
            adts_config: None,
            uncounted,
        };
        if codec == SourceCodec::Aac {
            source.settle()?;
        }
        source.read_head()?;
        let sample_rate = source.sample_rate;
        if !SUPPORTED_SAMPLE_RATES_HZ.contains(&sample_rate) {
            return Err(Error::UnsupportedInputSampleRate(sample_rate));
        }
        // Two of the codec's frames, which a decoder overlaps. SBR and parametric stereo code
        // their parameters against those of the frames before, which encoders code afresh only
        // now and again: within a second, as far as seen.
        source.pre_roll = match codec {
            SourceCodec::Aac if source.high_efficiency => u64::from(sample_rate),
            SourceCodec::Aac => 2 * 1024,
            SourceCodec::Mp3 => 2 * 1152,
            SourceCodec::Opus => u64::from(opus::SEEK_PRE_ROLL),
            SourceCodec::Other if source.params.codec == CODEC_ID_VORBIS => 4096,
            _ => 0,
        };
        source.frames = match (num_frames, duration) {
            (Some(frames), _) => Some(source.output_frames(frames)),
            (None, Some(ticks)) => {
                u64::try_from(source.ticks_to_frames(i128::from(ticks.get()))).ok()
            }
            (None, None) => None,
        };
        Ok(source)
    }

    /// Takes the rate and channels AAC decodes to from the first packets, which its parameters
    /// may not give: SBR signalled only in the packets doubles the rate, and parametric stereo
    /// makes a mono track stereo. The packets read are given again, to a decoder started over.
    fn settle(&mut self) -> Result<()> {
        const MAX_PACKETS: usize = 8;
        while self.pending.len() < MAX_PACKETS {
            let Some(packet) = self.read_packet()? else {
                break;
            };
            let Decoder::Symphonia { decoder, .. } = &mut self.decoder else {
                return Ok(());
            };
            let decoded = decoder
                .decode(&packet)
                .is_ok_and(|buffer| buffer.spec().rate() > 0);
            self.pending.push_back(packet);
            if decoded {
                let params = decoder.codec_params();
                if let Some(rate) = params.sample_rate {
                    self.sample_rate = rate;
                }
                if let Some(channels) = &params.channels {
                    self.layout = Layout::of(channels);
                }
                self.high_efficiency = high_efficiency(params);
                break;
            }
        }
        self.decoder.reset();
        Ok(())
    }

    /// Keeps the packets before the track's first presented timestamp, reading them where
    /// they aren't already, unless they hold more than `MAX_HEAD_BYTES`.
    fn read_head(&mut self) -> Result<()> {
        let mut head = Vec::new();
        let mut bytes = 0;
        loop {
            if head.len() == self.pending.len() {
                match self.read_packet()? {
                    Some(packet) => self.pending.push_back(packet),
                    None => break,
                }
            }
            let packet = &self.pending[head.len()];
            if !packet.pts.is_negative() {
                break;
            }
            bytes += packet.data.len();
            if bytes > MAX_HEAD_BYTES {
                return Ok(());
            }
            head.push(packet.clone());
        }
        self.head = Some(head);
        Ok(())
    }

    /// The frames at the decoder's rate that `frames` at the track's rate last, as the decoder
    /// counts a packet's trims, rounded to the nearest.
    fn output_frames(&self, frames: u64) -> u64 {
        if self.track_rate == 0 || self.track_rate == self.sample_rate {
            return frames;
        }
        let (track, output) = (u128::from(self.track_rate), u128::from(self.sample_rate));
        ((u128::from(frames) * output + track / 2) / track) as u64
    }

    fn trim_frames(&self, trim: Duration) -> u64 {
        self.output_frames(trim.get())
    }

    /// Where the source's frame `frame` lies in its track's timestamps.
    fn timestamp(&self, frame: u64) -> i64 {
        let Some(base) = self.time_base else {
            return frame as i64;
        };
        let ts = i128::from(frame) * i128::from(base.denom.get())
            / (i128::from(base.numer.get()) * i128::from(self.sample_rate));
        ts as i64
    }

    /// The frame at the source's timestamp `ts`.
    fn frame(&self, ts: Timestamp) -> i64 {
        self.ticks_to_frames(i128::from(ts.get()))
    }

    /// The frames that `ticks` of the track's time base last.
    fn ticks_to_frames(&self, ticks: i128) -> i64 {
        let Some(base) = self.time_base else {
            return ticks as i64;
        };
        let frames = ticks * i128::from(base.numer.get()) * i128::from(self.sample_rate)
            / i128::from(base.denom.get());
        frames as i64
    }

    /// The frames `packet` decodes to, as its container times it, the delay and padding a
    /// decoder trims from them included: its duration in the track's ticks, and its trims in
    /// frames at the track's rate.
    pub(crate) fn packet_frames(&self, packet: &Packet) -> u64 {
        let presented = u64::try_from(self.ticks_to_frames(i128::from(packet.dur.get())));
        let trims = packet
            .trim_start
            .get()
            .saturating_add(packet.trim_end.get());
        presented.unwrap_or(0) + self.output_frames(trims)
    }

    /// The frame `packet` starts at, as its container times it.
    pub(crate) fn packet_start(&self, packet: &Packet) -> i64 {
        self.frame(packet.pts)
    }

    /// The frames a source not yet read holds before the first it presents, as an edit list
    /// leaves an encoder's delay out: where its first packet starts before its timeline does.
    pub(crate) fn priming(&self) -> u64 {
        self.pending
            .front()
            .map_or(0, |packet| (-self.packet_start(packet)).max(0) as u64)
    }

    /// Goes to the packet that holds `frame`, for packets copied as they are. A source that
    /// can't seek is read from where it is; one that fails to read on the way fails.
    pub(crate) fn seek_packet(&mut self, frame: u64) -> Result<()> {
        let to = SeekTo::Timestamp {
            ts: Timestamp::new(self.timestamp(frame)),
            track_id: self.track_id,
        };
        if seeked(self.reader.seek(SeekMode::Accurate, to))?.is_some() {
            self.reset();
        }
        Ok(())
    }

    /// Goes back far enough before `frame` that the frames from it on decode as the whole
    /// stream's do. A source that can't seek is read from its start. Fails where that reaches
    /// back to a start it didn't keep the packets before, or the stream fails to read on the
    /// way.
    pub(crate) fn seek(&mut self, frame: u64) -> Result<()> {
        let from = frame.saturating_sub(self.pre_roll);
        let to = SeekTo::Timestamp {
            ts: Timestamp::new(self.timestamp(from)),
            track_id: self.track_id,
        };
        let Some(seeked) = seeked(self.reader.seek(SeekMode::Accurate, to))? else {
            return Ok(());
        };
        self.reset();
        if from == 0 {
            let head = self.head.as_ref().ok_or_else(|| {
                Error::UnsupportedInput(format!(
                    "more than {MAX_HEAD_BYTES} bytes of audio before the track's start"
                ))
            })?;
            let head = head.iter().filter(|packet| packet.pts < seeked.actual_ts);
            self.pending.extend(head.cloned());
        }
        Ok(())
    }

    fn reset(&mut self) {
        self.pending.clear();
        self.decoder.reset();
    }

    /// The next packet of the track that the reader gives, starting the decoder over where the
    /// reader asks. A stream whose length the reader estimates ends where its packets do, not
    /// where the estimate trims them.
    fn read_packet(&mut self) -> Result<Option<Packet>> {
        loop {
            match self.reader.next_packet() {
                Ok(Some(mut packet)) if packet.track_id == self.track_id => {
                    if self.uncounted
                        && packet.trim_end > Duration::ZERO
                        && let Some(frames) = mpeg::frame_samples(&packet.data)
                    {
                        packet.dur = Duration::new(frames.saturating_sub(packet.trim_start.get()));
                        packet.trim_end = Duration::ZERO;
                    }
                    return Ok(Some(packet));
                }
                Ok(Some(_)) => {}
                Ok(None) => return Ok(None),
                Err(SymphoniaError::IoError(error))
                    if error.kind() == std::io::ErrorKind::UnexpectedEof =>
                {
                    return Ok(None);
                }
                Err(SymphoniaError::ResetRequired) => self.decoder.reset(),
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// The next packet of the track, as the container holds it.
    pub(crate) fn next_packet(&mut self) -> Result<Option<Packet>> {
        if let Some(packet) = self.pending.pop_front() {
            return Ok(Some(packet));
        }
        self.read_packet()
    }

    /// The next run of decoded audio, `None` at the end of the track. A packet that fails to
    /// decode is skipped, as a damaged frame is, leaving a gap in the runs' positions.
    pub(crate) fn next(&mut self) -> Result<Option<Decoded<'_>>> {
        let position = loop {
            let Some(packet) = self.next_packet()? else {
                return Ok(None);
            };
            match self.decode(&packet)? {
                Decoding::Audio(position) => {
                    self.lost_to = None;
                    break position;
                }
                Decoding::Nothing => {}
                // A packet that presents no frames, as padding past the track's end, loses none.
                Decoding::Failed if packet.dur.get() > 0 => {
                    let end = self.packet_start(&packet)
                        + self.trim_frames(packet.trim_start) as i64
                        + self.ticks_to_frames(i128::from(packet.dur.get()));
                    self.lost_to = u64::try_from(end).ok();
                }
                Decoding::Failed => {}
            }
        };
        Ok(Some(Decoded {
            samples: &self.samples,
            layout: &self.layout,
            position,
        }))
    }

    /// Decodes `packet` into `samples`, its trims left out.
    fn decode(&mut self, packet: &Packet) -> Result<Decoding> {
        let trim_start = self.trim_frames(packet.trim_start) as usize;
        let trim_end = self.trim_frames(packet.trim_end) as usize;
        let position = self.frame(packet.pts) + trim_start as i64;
        self.samples.clear();
        let (frames, trimmed) = match &mut self.decoder {
            Decoder::Symphonia { decoder, trims } => match decoder.decode(packet) {
                // Audio at another rate than the track settled on is out of its time, as a
                // damaged frame is.
                Ok(buffer) if buffer.spec().rate() != self.sample_rate => {
                    return Ok(Decoding::Failed);
                }
                Ok(buffer) => {
                    let channels = buffer.spec().channels();
                    if self.channels.as_ref() != Some(channels) {
                        self.layout = Layout::of(channels);
                        self.channels = Some(channels.clone());
                    }
                    buffer.copy_to_vec_interleaved::<f32>(&mut self.samples);
                    (buffer.frames(), *trims)
                }
                // A decoder reads only the packet, so its reading past the end is the packet's
                // damage too.
                Err(SymphoniaError::DecodeError(_) | SymphoniaError::IoError(_)) => {
                    return Ok(Decoding::Failed);
                }
                Err(SymphoniaError::ResetRequired) => {
                    decoder.reset();
                    return Ok(Decoding::Failed);
                }
                Err(error) => return Err(error.into()),
            },
            Decoder::Opus(decoder) => match decoder.decode(&packet.data, &mut self.samples) {
                Ok(()) => (self.samples.len() / self.layout.count(), false),
                Err(Error::Decode(_)) => return Ok(Decoding::Failed),
                Err(error) => return Err(error),
            },
        };
        if !trimmed {
            let channels = self.layout.count();
            let end = frames.saturating_sub(trim_end);
            let start = trim_start.min(end);
            self.samples.truncate(end * channels);
            self.samples.drain(..start * channels);
        }
        Ok(if self.samples.is_empty() {
            Decoding::Nothing
        } else {
            Decoding::Audio(position)
        })
    }

    /// Where the packets after the last run of decoded audio end, where they failed to decode,
    /// which leaves the track's last frames missing.
    pub(crate) fn lost_to(&self) -> Option<u64> {
        self.lost_to
    }

    /// The source's channel layout: as its parameters give it until it decodes, and then as
    /// its decoder does.
    pub(crate) fn layout(&self) -> &Layout {
        &self.layout
    }

    /// The codec's own configuration, as the container gives it: an AudioSpecificConfig, a
    /// FLAC STREAMINFO block, an ALAC magic cookie or an Opus identification header.
    pub(crate) fn extra_data(&self) -> Option<&[u8]> {
        self.params
            .extra_data
            .as_deref()
            .or(self.adts_config.as_deref())
    }
}

/// Where a seek went, or `None` where the reader can't seek there, which leaves the source
/// read from where it is; a failure to read the stream on the way fails.
fn seeked(result: symphonia::core::errors::Result<SeekedTo>) -> Result<Option<SeekedTo>> {
    match result {
        Ok(seeked) => Ok(Some(seeked)),
        Err(SymphoniaError::SeekError(_)) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Reads past the ID3v2 tags that begin `reader`, giving the bytes after them it read to tell,
/// at most 10, which the stream goes on from.
fn skip_id3v2(reader: &mut impl Read) -> std::io::Result<Vec<u8>> {
    let mut head = Vec::with_capacity(10);
    loop {
        head.clear();
        reader.by_ref().take(10).read_to_end(&mut head)?;
        if head.len() < 10 || !head.starts_with(b"ID3") {
            return Ok(head);
        }
        // A syncsafe size, of the tag after its header, and a footer where flagged.
        let size = head[6..10]
            .iter()
            .fold(0u64, |size, &byte| size << 7 | u64::from(byte & 0x7f));
        let footer = if head[5] & 0x10 != 0 { 10 } else { 0 };
        std::io::copy(
            &mut reader.by_ref().take(size + footer),
            &mut std::io::sink(),
        )?;
    }
}

/// Whether AAC of `params`, as its decoder reports them, is HE-AAC.
fn high_efficiency(params: &AudioCodecParameters) -> bool {
    matches!(
        params.profile,
        Some(CODEC_PROFILE_AAC_HE | CODEC_PROFILE_AAC_HE_V2)
    )
}

/// The most of the packets before a track's start a source keeps, to decode from it again:
/// far more than an encoder's delay.
const MAX_HEAD_BYTES: usize = 1 << 20;

/// The codec of a file's audio, as its decoder takes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbedCodec {
    Aac,
    /// AAC whose configuration signals SBR, or whose first packet holds it, by which its decoder
    /// settles whether the stream has it.
    HeAac,
    Alac,
    Flac,
    Mp3,
    Opus,
    Other,
}

/// A file's audio as its decoder takes it, which its container may not give: HE-AAC at the rate
/// and channels it decodes to, where its container gives its AAC LC's, and AAC with the channels a
/// program config element in the stream gives, where its container gives none.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProbedAudio {
    pub codec: ProbedCodec,
    pub sample_rate_hz: u32,
    pub channels: u32,
}

/// The audio of the file at `input`, as its decoder opens it.
pub fn probe_audio(input: &Path) -> Result<ProbedAudio> {
    let source = Source::open(input)?;
    let codec = match source.codec {
        SourceCodec::Aac if source.high_efficiency => ProbedCodec::HeAac,
        SourceCodec::Aac => ProbedCodec::Aac,
        SourceCodec::Alac => ProbedCodec::Alac,
        SourceCodec::Flac => ProbedCodec::Flac,
        SourceCodec::Mp3 => ProbedCodec::Mp3,
        SourceCodec::Opus => ProbedCodec::Opus,
        SourceCodec::Other => ProbedCodec::Other,
    };
    Ok(ProbedAudio {
        codec,
        sample_rate_hz: source.sample_rate,
        channels: source.layout().count() as u32,
    })
}

/// The bytes of a pipe its type is guessed from: past the ID3v2 tags before most MP3 audio,
/// when they hold no picture.
const PIPE_HEAD_BYTES: u64 = 64 * 1024;

fn guess_file_type(reader: impl Read + Seek) -> Result<FileType> {
    lofty::probe::Probe::new(reader)
        .guess_file_type()
        .map_err(Error::ReadInput)?
        .file_type()
        .ok_or_else(|| Error::UnsupportedInput("unrecognized file type".to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn asset(name: &str) -> std::path::PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../lyra-server/tests/assets/transcoding")
            .join(name)
    }

    #[test]
    fn aac_opens_at_the_rate_and_channels_it_decodes_to() {
        // Name, rate, channels, HE-AAC.
        for (name, rate, channels, high_efficiency) in [
            ("aac.aac", 44_100, 2, false),
            ("aac.m4a", 44_100, 2, false),
            ("aac-51.aac", 48_000, 6, false),
            ("aac-51.m4a", 48_000, 6, false),
            // A program config element in the stream gives the channels its header doesn't.
            ("aac-pce.aac", 44_100, 2, false),
            ("aac-51-pce.aac", 48_000, 6, false),
            // SBR doubles the 22.05 kHz the containers give.
            ("he-aac.aac", 44_100, 2, true),
            ("he-aac.m4a", 44_100, 2, true),
            ("he-aac-88k.m4a", 44_100, 2, true),
            // Parametric stereo makes stereo of the mono they give.
            ("he-aac-v2.aac", 44_100, 2, true),
            ("he-aac-v2.m4a", 44_100, 2, true),
        ] {
            let source = Source::open(&asset(name)).expect("opens");
            assert_eq!(
                (source.sample_rate, source.layout().count()),
                (rate, channels),
                "{name}"
            );
            assert_eq!(source.high_efficiency, high_efficiency, "{name}");
            let expected = ProbedAudio {
                codec: if high_efficiency {
                    ProbedCodec::HeAac
                } else {
                    ProbedCodec::Aac
                },
                sample_rate_hz: rate,
                channels: channels as u32,
            };
            assert_eq!(
                probe_audio(&asset(name)).expect("reads"),
                expected,
                "{name}"
            );
        }
    }

    #[test]
    fn a_probe_names_the_codec_the_decoder_takes() {
        for (name, codec, channels) in [
            ("mp3-cbr.mp3", ProbedCodec::Mp3, 2),
            ("alac-16.m4a", ProbedCodec::Alac, 2),
            ("flac-16.flac", ProbedCodec::Flac, 2),
            ("opus-stereo.opus", ProbedCodec::Opus, 2),
            ("opus.m4a", ProbedCodec::Opus, 2),
            ("opus-51.m4a", ProbedCodec::Opus, 6),
            ("vorbis-stereo.ogg", ProbedCodec::Other, 2),
            ("ape-16.ape", ProbedCodec::Other, 2),
        ] {
            let probed = probe_audio(&asset(name)).expect("reads");
            assert_eq!((probed.codec, probed.channels), (codec, channels), "{name}");
        }
    }

    /// An AIFF file of stereo samples of `bits` bits, of frames counting up, whose samples are
    /// little-endian in AIFF-C ("sowt") where `little_endian`, and big-endian in AIFF otherwise.
    fn aiff(path: &Path, bits: u16, little_endian: bool) {
        let frames = 64u32;
        let bytes = usize::from(bits / 8);
        let mut comm = Vec::new();
        comm.extend(2u16.to_be_bytes());
        comm.extend(frames.to_be_bytes());
        comm.extend(bits.to_be_bytes());
        // 44100 as an 80-bit IEEE 754 extended float.
        comm.extend([0x40, 0x0E, 0xAC, 0x44, 0, 0, 0, 0, 0, 0]);
        if little_endian {
            // The compression type and an empty name, padded to an even length.
            comm.extend(b"sowt\0\0");
        }
        let mut data = Vec::new();
        for frame in 0..frames as i32 {
            for sample in [frame << 16, -(frame << 16)] {
                let sample = sample.to_be_bytes();
                let mut sample = sample[..bytes].to_vec();
                if little_endian {
                    sample.reverse();
                }
                data.extend(sample);
            }
        }
        let mut body = if little_endian {
            let mut body = b"AIFC".to_vec();
            body.extend(b"FVER");
            body.extend(4u32.to_be_bytes());
            body.extend(0xA280_5140u32.to_be_bytes());
            body
        } else {
            b"AIFF".to_vec()
        };
        body.extend(b"COMM");
        body.extend((comm.len() as u32).to_be_bytes());
        body.extend(comm);
        body.extend(b"SSND");
        body.extend((data.len() as u32 + 8).to_be_bytes());
        body.extend([0u8; 8]);
        body.extend(data);
        let mut file = b"FORM".to_vec();
        file.extend((body.len() as u32).to_be_bytes());
        file.extend(body);
        std::fs::write(path, file).expect("an AIFF file");
    }

    #[test]
    fn little_endian_aiff_decodes_as_big_endian_aiff_does() {
        let dir = crate::job::tests::scratch("sowt-input");
        for bits in [8, 16, 24, 32] {
            let (little, big) = (
                dir.join(format!("{bits}.aifc")),
                dir.join(format!("{bits}.aiff")),
            );
            aiff(&little, bits, true);
            aiff(&big, bits, false);
            let mut source = Source::open(&little).expect("little-endian AIFF opens");
            assert_eq!(source.bits_per_sample, Some(u32::from(bits)), "{bits} bits");
            assert_eq!(
                pcm(&mut source),
                pcm(&mut Source::open(&big).expect("opens")),
                "{bits} bits"
            );
        }
    }

    /// Ogg FLAC, as the transcoder writes it and as FFmpeg does.
    #[test]
    fn ogg_flac_reads_as_flac() {
        let dir = crate::job::tests::scratch("ogg-flac-input");
        let pcm = dir.join("tone.wav");
        crate::job::tests::wav(&pcm, 44_100, &crate::job::tests::tone(44_100, 4_410));
        let ogg = dir.join("tone.oga");
        let output = crate::Output::seekable(File::create(&ogg).expect("an Ogg file"))
            .audio_format(crate::AudioFormat::Ogg)
            .codec(crate::AudioCodec::Flac);
        crate::Transcode::new(&pcm, output)
            .start()
            .expect("valid output")
            .wait()
            .expect("Ogg FLAC encodes");
        let probed = probe_audio(&ogg).expect("reads");
        assert_eq!((probed.codec, probed.channels), (ProbedCodec::Flac, 1));

        let mut ffmpeg = Source::open(&asset("flac.ogg")).expect("FFmpeg's Ogg FLAC reads");
        assert_eq!(
            (ffmpeg.codec, ffmpeg.sample_rate, ffmpeg.layout().count()),
            (SourceCodec::Flac, 44_100, 2)
        );
        assert_eq!(ffmpeg.frames, Some(44_100));
        let decoded: usize = runs(&mut ffmpeg).iter().map(|(_, frames)| frames).sum();
        assert_eq!(decoded, 44_100);
    }

    /// The position of each run of audio the source decodes to, and its frames.
    fn runs(source: &mut Source) -> Vec<(i64, usize)> {
        let mut runs = Vec::new();
        while let Some(decoded) = source.next().expect("decodes") {
            runs.push((
                decoded.position,
                decoded.samples.len() / decoded.layout.count(),
            ));
        }
        runs
    }

    #[test]
    fn he_aac_is_timed_at_the_rate_it_decodes_to() {
        let mut source = Source::open(&asset("he-aac.m4a")).expect("opens");
        // The edit list's 1 s at 22.05 kHz, as the decoder's frames.
        assert_eq!(source.frames, Some(44_100));
        let whole = runs(&mut source);
        assert_eq!(whole.first().map(|run| run.0), Some(0));
        assert_eq!(whole.iter().map(|run| run.1).sum::<usize>(), 44_100);
        for pair in whole.windows(2) {
            assert_eq!(
                pair[0].0 + pair[0].1 as i64,
                pair[1].0,
                "runs follow each other"
            );
        }

        // Its last packet is all padding, which leaves no gap to fill.
        let decoded = crate::decode_pcm_s16(&asset("he-aac.m4a"), None, 44_100, 2, None);
        assert_eq!(decoded.expect("decodes").len(), 2 * 44_100);

        // A seek goes back a second, and decodes from a packet's start.
        let v2 = asset("he-aac-v2.m4a");
        let whole = runs(&mut Source::open(&v2).expect("opens"));
        let mut source = Source::open(&v2).expect("opens");
        source.seek(200_000).expect("seeks");
        let from = runs(&mut source);
        let first = from.first().expect("audio after the seek").0;
        assert!(
            (200_000 - 44_100 - 2_048..=200_000 - 44_100).contains(&first),
            "{first}"
        );
        assert!(
            whole.ends_with(&from),
            "the runs after the seek are the whole's"
        );
    }

    /// The samples the source decodes to, from the position of the first.
    fn pcm(source: &mut Source) -> (i64, Vec<f32>) {
        let mut first = None;
        let mut samples = Vec::new();
        while let Some(decoded) = source.next().expect("decodes") {
            first.get_or_insert(decoded.position);
            samples.extend_from_slice(decoded.samples);
        }
        (first.expect("audio"), samples)
    }

    #[test]
    fn a_seek_whose_pre_roll_reaches_the_start_decodes_the_encoder_delay() {
        let path = asset("he-aac.m4a");
        let (_, whole) = pcm(&mut Source::open(&path).expect("opens"));
        let mut source = Source::open(&path).expect("opens");
        source.seek(441).expect("seeks");
        assert_eq!(pcm(&mut source), (0, whole));
    }

    #[test]
    fn a_seek_to_a_packet_gives_each_packet_once() {
        let mut source = Source::open(&asset("aac.aac")).expect("opens");
        source.seek_packet(44).expect("seeks");
        let mut starts = Vec::new();
        while let Some(packet) = source.next_packet().expect("reads") {
            starts.push(source.packet_start(&packet));
        }
        assert_eq!(starts.first(), Some(&0));
        assert!(starts.is_sorted_by(|a, b| a < b), "{starts:?}");
    }

    #[test]
    fn a_packet_s_frames_take_its_trims_at_the_track_s_rate() {
        fn packets(path: &Path) -> Vec<(i64, u64)> {
            let mut source = Source::open(path).expect("opens");
            let mut packets = Vec::new();
            while let Some(packet) = source.next_packet().expect("reads") {
                packets.push((source.packet_start(&packet), source.packet_frames(&packet)));
            }
            packets
        }

        // he-aac.m4a timed in 88.2 kHz ticks rather than 22.05 kHz, the rate at which the
        // trims of both count the AAC LC's frames.
        let (timed, retimed) = (asset("he-aac.m4a"), asset("he-aac-88k.m4a"));
        assert_eq!(packets(&retimed), packets(&timed));
        assert_eq!(
            pcm(&mut Source::open(&retimed).expect("opens")),
            pcm(&mut Source::open(&timed).expect("opens"))
        );
    }

    #[test]
    fn aac_channels_a_program_places_decode_at_their_speakers() {
        use symphonia::core::audio::Position as P;
        // A program_config_element() gives the channels of these streams.
        for (name, positions) in [
            (
                "aac-51-pce.aac",
                vec![
                    P::FRONT_LEFT,
                    P::FRONT_RIGHT,
                    P::FRONT_CENTER,
                    P::LFE1,
                    P::REAR_LEFT,
                    P::REAR_RIGHT,
                ],
            ),
            ("aac-pce.aac", vec![P::FRONT_LEFT, P::FRONT_RIGHT]),
        ] {
            let mut source = Source::open(&asset(name)).expect("opens");
            assert!(source.next().expect("decodes").is_some(), "{name}");
            assert_eq!(source.layout(), &Layout::Positioned(positions), "{name}");
        }
    }

    /// The source of the MP4 file `bytes`.
    fn mp4(bytes: Vec<u8>) -> Source {
        let mss = MediaSourceStream::new(Box::new(Cursor::new(bytes)), Default::default());
        let reader = IsoMp4Reader::try_new(mss, FormatOptions::default()).expect("reads");
        Source::from_reader(Box::new(reader), false).expect("opens")
    }

    /// Where the first box of `kind` in `bytes` starts its contents, past its type.
    fn find_box(bytes: &[u8], kind: &[u8; 4]) -> usize {
        let at = bytes.windows(4).position(|window| window == kind);
        at.expect("the box") + 4
    }

    fn read_u32(bytes: &[u8], at: usize) -> u32 {
        u32::from_be_bytes(bytes[at..at + 4].try_into().expect("four bytes"))
    }

    #[test]
    fn a_seek_to_the_start_decodes_every_packet_before_it() {
        // he-aac-v2.m4a with 40 more of its packets before its edit list's start.
        let mut bytes = std::fs::read(asset("he-aac-v2.m4a")).expect("reads");
        let media_time = find_box(&bytes, b"elst") + 12;
        let start = read_u32(&bytes, media_time) + 40 * 1_024;
        bytes[media_time..media_time + 4].copy_from_slice(&start.to_be_bytes());
        let (_, whole) = pcm(&mut mp4(bytes.clone()));
        let mut source = mp4(bytes);
        source.seek(441).expect("seeks");
        assert_eq!(pcm(&mut source), (0, whole));
    }

    #[test]
    fn a_damaged_packet_of_padding_alone_loses_no_frames() {
        for name in ["he-aac.m4a", "he-aac-v2.m4a"] {
            // Their last packet is past their edit list's end, and ends the mdat box before
            // the moov box.
            let mut bytes = std::fs::read(asset(name)).expect("reads");
            let stsz = find_box(&bytes, b"stsz");
            let count = read_u32(&bytes, stsz + 8) as usize;
            let last = read_u32(&bytes, stsz + 12 + 4 * (count - 1)) as usize;
            let end = find_box(&bytes, b"moov") - 8;
            bytes[end - last..end].fill(0xff);
            let mut source = mp4(bytes);
            let frames = source.frames.expect("frames");
            let (first, samples) = pcm(&mut source);
            assert_eq!(first as u64 + samples.len() as u64 / 2, frames, "{name}");
            assert!(
                source.lost_to().is_none_or(|lost_to| lost_to <= frames),
                "{name}: {:?}",
                source.lost_to()
            );
        }
    }

    /// A source is of the one file opened at its path, where its caller expects that one: what is
    /// read apart from its reader isn't of a file put there since.
    #[test]
    fn a_source_reads_only_the_file_it_opened() {
        let dir = crate::job::tests::scratch("one-open");
        for name in ["mp3-vbr.mp3", "aac.aac"] {
            let path = dir.join(name);
            std::fs::copy(asset(name), &path).expect("copies");
            let refused = Source::open_expected(&path, |_| false);
            assert!(matches!(refused, Err(Error::InputChanged)), "{name}");

            let mut source = Source::open_expected(&path, |_| std::fs::remove_file(&path).is_ok())
                .unwrap_or_else(|error| panic!("{name}: {error}"));
            assert_eq!(
                pcm(&mut source),
                pcm(&mut Source::open(&asset(name)).expect("opens")),
                "{name}"
            );
        }
    }
}
