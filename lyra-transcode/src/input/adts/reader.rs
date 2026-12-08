// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! A reader of ADTS streams, in place of Symphonia's: its frames are found as one header leads
//! to the next, past bytes that are no frame, so that junk after the audio ends the stream
//! rather than fail it, and a frame of another configuration than the first, or of more than
//! one raw_data_block(), fails the stream where it comes rather than be decoded as the first
//! frame's audio.

use symphonia::core::{
    codecs::{
        CodecParameters,
        audio::{
            AudioCodecParameters,
            well_known::CODEC_ID_AAC,
        },
    },
    errors::{
        Error,
        Result,
        SeekErrorKind,
    },
    formats::{
        FormatInfo,
        FormatReader,
        MediaInfo,
        SeekMode,
        SeekTo,
        SeekedTo,
        Track,
        well_known::FORMAT_ID_ADTS,
    },
    io::{
        MediaSource,
        MediaSourceStream,
        ReadBytes,
    },
    meta::{
        Metadata,
        MetadataLog,
    },
    packet::Packet,
    units::{
        Duration,
        TimeBase,
        Timestamp,
    },
};
use symphonia_common::mpeg::audio::{
    Mpeg4AudioChannels,
    get_mpeg4_audio_channels_by_config_index,
};

use super::{
    BLOCK_SAMPLES,
    Frames,
    Header,
};

const FORMAT_INFO: FormatInfo = FormatInfo {
    format: FORMAT_ID_ADTS,
    short_name: "aac",
    long_name: "Audio Data Transport Stream (native AAC)",
};

pub(crate) struct AdtsReader<'s> {
    frames: Frames<MediaSourceStream<'s>>,
    /// The first frame's header, whose configuration every frame is to share.
    first: Header,
    /// Where the first frame starts in the stream.
    first_position: u64,
    /// A frame read ahead, by a seek that stopped before it.
    pending: Option<(Header, Vec<u8>)>,
    next_timestamp: u64,
    tracks: Vec<Track>,
    media_info: MediaInfo,
    metadata: MetadataLog,
}

impl<'s> AdtsReader<'s> {
    pub(crate) fn try_new(mut stream: MediaSourceStream<'s>) -> Result<Self> {
        let head = crate::input::skip_id3v2(&mut stream)?;
        let position = stream.pos();
        let mut frames = Frames::new(stream, head, position);
        let Some((first, frame)) = frames.next_frame()? else {
            return Err(Error::DecodeError("adts: no frame"));
        };
        let first_position = frames.position() - frame.len() as u64;

        let mut params = AudioCodecParameters::new();
        params
            .for_codec(CODEC_ID_AAC)
            .with_sample_rate(first.sample_rate());
        if let Mpeg4AudioChannels::Channels(channels) =
            get_mpeg4_audio_channels_by_config_index(u32::from(first.channel_configuration))
        {
            params.with_channels(channels);
        }
        let mut track = Track::new(0);
        track.with_codec_params(CodecParameters::Audio(params));
        if let Some(time_base) = TimeBase::try_from_recip(first.sample_rate()) {
            track.with_time_base(time_base);
        }
        Ok(Self {
            frames,
            first,
            first_position,
            pending: Some((first, frame)),
            next_timestamp: 0,
            media_info: MediaInfo::from_track(&track),
            tracks: vec![track],
            metadata: MetadataLog::default(),
        })
    }

    /// The next frame, of the first frame's configuration.
    fn next_frame(&mut self) -> Result<Option<(Header, Vec<u8>)>> {
        let Some((header, frame)) = (match self.pending.take() {
            Some(pending) => Some(pending),
            None => self.frames.next_frame()?,
        }) else {
            return Ok(None);
        };
        if !header.same_configuration(&self.first) {
            return Err(Error::Unsupported(
                "adts: a frame of another profile, rate or channel configuration than the first",
            ));
        }
        if header.blocks > 1 {
            return Err(Error::Unsupported(
                "adts: a frame of more than one raw_data_block()",
            ));
        }
        Ok(Some((header, frame)))
    }
}

impl FormatReader for AdtsReader<'_> {
    fn format_info(&self) -> &FormatInfo {
        &FORMAT_INFO
    }

    fn media_info(&self) -> &MediaInfo {
        &self.media_info
    }

    fn metadata(&mut self) -> Metadata<'_> {
        self.metadata.metadata()
    }

    fn seek(&mut self, _mode: SeekMode, to: SeekTo) -> Result<SeekedTo> {
        let required = match to {
            SeekTo::Timestamp { ts, .. } => ts,
            SeekTo::Time { time, .. } => self.tracks[0]
                .time_base
                .and_then(|time_base| time_base.calc_timestamp(time))
                .ok_or(Error::SeekError(SeekErrorKind::OutOfRange))?,
        };
        let required_frame = u64::try_from(required.get()).unwrap_or(0);
        if required_frame < self.next_timestamp {
            if !self.frames.reader().is_seekable() {
                return Err(Error::SeekError(SeekErrorKind::ForwardOnly));
            }
            self.frames.rewind(self.first_position)?;
            self.pending = None;
            self.next_timestamp = 0;
        }
        loop {
            let Some((header, frame)) = self.next_frame()? else {
                return Err(Error::SeekError(SeekErrorKind::OutOfRange));
            };
            if self.next_timestamp + header.samples() > required_frame {
                self.pending = Some((header, frame));
                break;
            }
            self.next_timestamp += header.samples();
        }
        Ok(SeekedTo {
            track_id: 0,
            required_ts: required,
            actual_ts: Timestamp::new(self.next_timestamp as i64),
        })
    }

    fn tracks(&self) -> &[Track] {
        &self.tracks
    }

    fn next_packet(&mut self) -> Result<Option<Packet>> {
        let Some((header, frame)) = self.next_frame()? else {
            return Ok(None);
        };
        let timestamp = Timestamp::new(self.next_timestamp as i64);
        self.next_timestamp += BLOCK_SAMPLES;
        Ok(Some(Packet::new(
            0,
            timestamp,
            Duration::new(BLOCK_SAMPLES),
            frame[header.header_bytes()..].to_vec(),
        )))
    }

    fn into_inner<'s>(self: Box<Self>) -> MediaSourceStream<'s>
    where
        Self: 's,
    {
        self.frames.into_inner()
    }
}

#[cfg(test)]
mod tests {
    use std::path::{
        Path,
        PathBuf,
    };

    use crate::{
        Error,
        decode_pcm_s16,
        input::adts::Frames,
        job::tests::scratch,
    };

    fn asset(name: &str) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../lyra-server/tests/assets/transcoding")
            .join(name)
    }

    /// The frames of aac.aac, each whole.
    fn frames() -> Vec<Vec<u8>> {
        let bytes = std::fs::read(asset("aac.aac")).expect("ADTS");
        let mut frames = Frames::new(bytes.as_slice(), Vec::new(), 0);
        std::iter::from_fn(|| frames.next_frame().expect("reads").map(|(_, frame)| frame)).collect()
    }

    fn decode(dir: &Path, bytes: &[u8]) -> crate::Result<Vec<i16>> {
        let path = dir.join("stream.aac");
        std::fs::write(&path, bytes).expect("ADTS");
        decode_pcm_s16(&path, None, 44_100, 2, None)
    }

    /// Junk after the last frame, a header among it, ends the stream rather than fail it.
    #[test]
    fn junk_after_the_last_frame_ends_the_stream() {
        let dir = scratch("adts-junk");
        let whole = std::fs::read(asset("aac.aac")).expect("ADTS");
        let mut junk = whole.clone();
        junk.extend_from_slice(&[0xff, 0xf1, 0x7c, 0x00, 0x00, 0xff, 0xfc]);
        junk.extend([0; 100]);
        assert_eq!(
            decode(&dir, &junk).expect("decodes"),
            decode(&dir, &whole).expect("decodes")
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Frames of another rate than the first, a single one among them too, or one of two
    /// raw_data_block()s, fail the stream where they come, rather than be decoded as audio of
    /// the first frame's configuration or left out.
    #[test]
    fn frames_unlike_the_first_fail_the_stream() {
        let dir = scratch("adts-unlike");
        let frames = frames();
        let mut rate = frames[..10].concat();
        for mut other in frames[10..].iter().cloned() {
            other[2] = (other[2] & !0x3c) | (3 << 2);
            rate.extend(other);
        }
        let mut lone = frames[..10].concat();
        let mut other = frames[10].clone();
        other[2] = (other[2] & !0x3c) | (3 << 2);
        lone.extend(other);
        lone.extend(frames[11..].concat());
        let mut blocks = frames[..10].concat();
        let mut two = frames[10].clone();
        two[6] |= 0x01;
        blocks.extend(two);
        blocks.extend(frames[11..].concat());
        for (stream, refused) in [
            (rate, "another profile, rate"),
            (lone, "another profile, rate"),
            (blocks, "raw_data_block"),
        ] {
            let result = decode(&dir, &stream);
            assert!(
                matches!(&result, Err(Error::Decode(message)) if message.contains(refused)),
                "{result:?}"
            );
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A header in what isn't audio, claiming more bytes than the stream holds, ends no stream,
    /// and a lone frame before an ID3v1 tag decodes.
    #[test]
    fn false_headers_and_tags_end_no_stream() {
        let dir = scratch("adts-false");
        let frames = frames();
        let mut stream = frames[..3].concat();
        stream.extend([0xff, 0xf1, 0x50, 0x43, 0xff, 0xff, 0xfc]);
        stream.extend(frames[3..14].concat());
        let whole = decode(&dir, &frames[..14].concat()).expect("decodes");
        assert_eq!(decode(&dir, &stream).expect("decodes"), whole);
        let mut tagged = frames[0].clone();
        tagged.extend(b"TAG");
        tagged.extend([0; 125]);
        let lone = decode(&dir, &tagged).expect("decodes");
        assert_eq!(lone.len(), 1_024 * 2);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A frame of two raw_data_block()s that a seek reads past fails the transcode from after
    /// it, rather than be skipped by the seek and leave the audio after it timed a block early,
    /// whether encoded or copied.
    #[test]
    fn a_seek_past_a_frame_it_refuses_fails() {
        let dir = scratch("adts-seek-refused");
        let mut frames = frames();
        frames[3][6] |= 0x01;
        let path = dir.join("stream.aac");
        std::fs::write(&path, frames.concat()).expect("ADTS");
        let encoded = crate::Output::seekable(
            std::fs::File::create(dir.join("part.flac")).expect("FLAC file"),
        )
        .audio_format(crate::AudioFormat::Flac);
        let out = dir.join("hls");
        std::fs::create_dir_all(&out).expect("HLS directory");
        let copied = crate::Output::hls(&out, crate::HlsSegmentType::FragmentedMp4, 6)
            .codec(crate::AudioCodec::Copy);
        for output in [encoded, copied] {
            let result = crate::Transcode::new(&path, output)
                .start_ms(Some(200))
                .end_ms(Some(300))
                .start()
                .expect("valid output")
                .wait();
            assert!(
                matches!(&result, Err(Error::Decode(message)) if message.contains("raw_data_block")),
                "{result:?}"
            );
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A seek goes to the frame that holds its time, back to the stream's start where it has
    /// to.
    #[test]
    fn a_seek_goes_to_the_frame_that_holds_its_time() {
        let dir = scratch("adts-seek");
        let path = dir.join("stream.aac");
        std::fs::copy(asset("aac.aac"), &path).expect("ADTS");
        let whole = decode_pcm_s16(&path, None, 44_100, 2, None).expect("decodes");
        let mut source = crate::input::Source::open(&path).expect("opens");
        while source.next_packet().expect("reads").is_some() {}
        source.seek_packet(10 * 1_024 + 5).expect("seeks");
        let packet = source.next_packet().expect("reads").expect("a packet");
        assert_eq!(packet.pts.get(), 10 * 1_024);
        assert!(!whole.is_empty());
        let _ = std::fs::remove_dir_all(dir);
    }
}
