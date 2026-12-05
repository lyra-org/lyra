// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! HLS renditions: a stream of packets cut into segment files, MPEG-TS or fMP4.
//!
//! A segment is cut before the packet that ends past the middle of the next boundary, a
//! multiple of the segment duration: the packet whose start lies nearest it, up to the count of
//! segments [`hls_segment_count`](crate::hls_segment_count) gives the rendition's length. MP3's
//! encoder begins a frame's main data in itself at the same packets, so that each segment
//! decodes alone. Each file is written whole under a temporary name and then renamed, so that a
//! file present is complete; a fragmented rendition's init segment comes before its first
//! segment.

use std::{
    fs,
    path::{
        Path,
        PathBuf,
    },
};

use chelys::mp4::{
    FragmentInfo,
    FragmentOptions,
    FragmentedWriter,
    Track,
};

use super::{
    AudioWriter,
    ts::{
        AdtsHeader,
        StreamType,
        TsMuxer,
    },
};
use crate::{
    Error,
    Result,
    encode::{
        EncodedPacket,
        PacketEncoder,
    },
    output::HlsTarget,
};

/// The segment files of a rendition.
pub(crate) struct SegmentFiles {
    target: HlsTarget,
    /// The samples the rendition is to have where known, in the segments' timescale.
    length: Option<u64>,
    /// The segments a playlist of the rendition's length lists, where it is known: as many are
    /// written, the last taking whatever remains.
    count: Option<u64>,
    timescale: u32,
    written: u64,
}

impl SegmentFiles {
    pub(crate) fn new(
        target: HlsTarget,
        length: Option<u64>,
        count: Option<u64>,
        timescale: u32,
    ) -> Self {
        Self {
            target,
            length,
            count,
            timescale,
            written: 0,
        }
    }

    fn cutter(&self) -> Cutter {
        Cutter::new(u64::from(self.target.segment_seconds.max(1)) * u64::from(self.timescale))
    }

    /// Whether another segment may begin after the one being written.
    fn may_cut(&self) -> bool {
        self.count.is_none_or(|count| self.written + 1 < count)
    }

    /// Fails unless every segment the playlist lists was written.
    fn complete(&self) -> Result<()> {
        match self.count {
            Some(count) if self.written < count => Err(Error::Decode(format!(
                "the audio ends in segment {} of the {count} its length lists",
                self.written
            ))),
            _ => Ok(()),
        }
    }

    fn write_init(&self, bytes: &[u8]) -> Result<()> {
        let Some(path) = self.target.init_path() else {
            return Err(Error::InvalidOutputSpec(
                "these segments have no init segment".to_string(),
            ));
        };
        write_whole(&path, bytes)
    }

    fn write(&mut self, bytes: &[u8]) -> Result<()> {
        write_whole(&self.target.segment_path(self.written), bytes)?;
        self.written += 1;
        Ok(())
    }
}

/// Writes `bytes` to `path` by way of a temporary file beside it.
fn write_whole(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut temporary = PathBuf::from(path);
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".tmp");
    temporary.set_file_name(name);
    fs::write(&temporary, bytes)
        .map_err(|error| Error::Write(format!("{}: {error}", temporary.display())))?;
    fs::rename(&temporary, path)
        .map_err(|error| Error::Write(format!("{}: {error}", path.display())))
}

/// Where segments are cut: before the packet whose start is nearest each boundary, the later
/// where two are as near, but never before the first.
struct Cutter {
    period: u64,
    next: u64,
    first: bool,
}

impl Cutter {
    fn new(period: u64) -> Self {
        Self {
            period,
            next: 1,
            first: true,
        }
    }

    /// Whether a segment ends before a packet of `duration` samples starting at `start`.
    fn cuts_before(&mut self, start: u64, duration: u64) -> bool {
        let first = std::mem::replace(&mut self.first, false);
        let reach = 2 * start + duration;
        if reach <= 2 * self.next * self.period {
            return false;
        }
        self.next = reach.div_ceil(2 * self.period);
        !first
    }
}

/// A rendition's packets, cut into segments.
pub(crate) enum Segmenter {
    Ts(TsSegmenter),
    Fmp4(Fmp4Segmenter),
}

impl Segmenter {
    pub(crate) fn push(&mut self, packet: &[u8], samples: u32) -> Result<()> {
        match self {
            Self::Ts(segmenter) => segmenter.push(packet, samples),
            Self::Fmp4(segmenter) => segmenter.push(packet, samples),
        }
    }

    pub(crate) fn finish(self) -> Result<()> {
        match self {
            Self::Ts(segmenter) => segmenter.finish(),
            Self::Fmp4(segmenter) => segmenter.finish(),
        }
    }
}

/// MPEG-TS segments of MP3 frames or AAC in ADTS.
pub(crate) struct TsSegmenter {
    muxer: TsMuxer,
    files: SegmentFiles,
    cutter: Cutter,
    /// The ADTS header to give each raw AAC packet, where packets come without one.
    adts: Option<AdtsHeader>,
    segment: Vec<u8>,
    frame: Vec<u8>,
    position: u64,
    segment_start: u64,
}

impl TsSegmenter {
    pub(crate) fn new(
        stream_type: StreamType,
        sample_rate: u32,
        adts: Option<AdtsHeader>,
        files: SegmentFiles,
    ) -> Self {
        let mut muxer = TsMuxer::new(stream_type, sample_rate);
        let mut segment = Vec::new();
        muxer.start_segment(&mut segment);
        Self {
            muxer,
            cutter: files.cutter(),
            files,
            adts,
            segment,
            frame: Vec::new(),
            position: 0,
            segment_start: 0,
        }
    }

    fn end_segment(&mut self) -> Result<()> {
        self.muxer.flush(&mut self.segment);
        self.files.write(&self.segment)?;
        self.segment.clear();
        self.segment_start = self.position;
        Ok(())
    }

    fn push(&mut self, packet: &[u8], samples: u32) -> Result<()> {
        if self.cutter.cuts_before(self.position, u64::from(samples)) && self.files.may_cut() {
            self.end_segment()?;
            self.muxer.start_segment(&mut self.segment);
        }
        let frame = match &self.adts {
            Some(header) => {
                self.frame.clear();
                header.write(packet.len(), &mut self.frame);
                self.frame.extend_from_slice(packet);
                &self.frame
            }
            None => packet,
        };
        self.muxer.frame(frame, self.position, &mut self.segment);
        self.position += u64::from(samples);
        Ok(())
    }

    fn finish(mut self) -> Result<()> {
        if self.position > self.segment_start || self.files.written == 0 {
            self.end_segment()?;
        }
        self.files.complete()
    }
}

/// fMP4 segments, each one fragment, after an init segment.
pub(crate) struct Fmp4Segmenter {
    writer: Box<FragmentedWriter>,
    files: SegmentFiles,
    cutter: Cutter,
    /// Whether the writer holds each packet until the next, as of a stream that ends with
    /// padding: a fragment ended after a packet is pushed then ends before it.
    holds: bool,
    /// The samples a decoder's output starts with before the input, which segments are cut
    /// after.
    delay: u64,
    fragments: Vec<Vec<u8>>,
    position: u64,
}

impl Fmp4Segmenter {
    /// Segments of `track`, which `files` gives in the track's timescale. With `trim`, the
    /// rendition presents only the samples of the files' length, after the delay its edit
    /// leaves out, and not the padding of the last packet.
    pub(crate) fn new(track: Track, trim: bool, files: SegmentFiles) -> Result<Self> {
        let (holds, delay) = match &track {
            Track::Opus(config) => (true, u64::from(config.pre_skip())),
            Track::Flac(_) | Track::Alac(_) => (false, 0),
            _ => {
                return Err(Error::InvalidOutputSpec(
                    "no fMP4 segments of this codec".to_string(),
                ));
            }
        };
        // The fragments end only where a segment is cut.
        let mut options = FragmentOptions::default().manual();
        if trim && let Some(length) = files.length {
            options = options.length(length);
        }
        let writer = Box::new(FragmentedWriter::new(track, options));
        files.write_init(writer.init_segment())?;
        Ok(Self {
            writer,
            cutter: files.cutter(),
            files,
            holds,
            delay,
            fragments: Vec::new(),
            position: 0,
        })
    }

    fn write_fragments(&mut self) -> Result<()> {
        write_fragments(&mut self.files, &mut self.fragments)
    }

    fn push(&mut self, packet: &[u8], samples: u32) -> Result<()> {
        let start = self.position.saturating_sub(self.delay);
        let cut = self.cutter.cuts_before(start, u64::from(samples)) && self.files.may_cut();
        let fragments = &mut self.fragments;
        let mut sink = |bytes: &[u8], _: FragmentInfo| fragments.push(bytes.to_vec());
        if cut && !self.holds {
            self.writer.end_fragment(&mut sink);
        }
        self.writer
            .push_with_duration(packet, samples, &mut sink)
            .map_err(|error| Error::Encode(format!("fMP4: {error}")))?;
        if cut && self.holds {
            self.writer.end_fragment(&mut sink);
        }
        self.position += u64::from(samples);
        self.write_fragments()
    }

    fn finish(self) -> Result<()> {
        let Self {
            writer,
            mut files,
            mut fragments,
            ..
        } = self;
        let mut sink = |bytes: &[u8], _: FragmentInfo| fragments.push(bytes.to_vec());
        writer
            .finish(&mut sink)
            .map_err(|unfinished| Error::Encode(format!("fMP4: {}", unfinished.error())))?;
        write_fragments(&mut files, &mut fragments)?;
        files.complete()
    }
}

fn write_fragments(files: &mut SegmentFiles, fragments: &mut Vec<Vec<u8>>) -> Result<()> {
    for fragment in fragments.drain(..) {
        files.write(&fragment)?;
    }
    Ok(())
}

/// An HLS rendition encoded from samples.
pub(crate) struct HlsWriter {
    encoder: Box<dyn PacketEncoder>,
    segmenter: Segmenter,
    packets: Vec<EncodedPacket>,
}

impl HlsWriter {
    pub(crate) fn new(encoder: Box<dyn PacketEncoder>, segmenter: Segmenter) -> Self {
        Self {
            encoder,
            segmenter,
            packets: Vec::new(),
        }
    }

    fn push(&mut self) -> Result<()> {
        for packet in self.packets.drain(..) {
            self.segmenter.push(&packet.data, packet.samples)?;
        }
        Ok(())
    }
}

impl AudioWriter for HlsWriter {
    fn write(&mut self, pcm: &[f32]) -> Result<()> {
        self.encoder.encode(pcm, &mut self.packets)?;
        self.push()
    }

    fn finish(mut self: Box<Self>) -> Result<()> {
        self.encoder.finish(&mut self.packets)?;
        self.push()?;
        self.segmenter.finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn segments_cut_at_the_packet_nearest_each_boundary() {
        // Six seconds at 44.1 kHz in MP3 frames: 229 or 230 frames a segment, as chelys
        // places its independent frames.
        let mut cutter = Cutter::new(264_600);
        let cuts: Vec<u64> = (0..1_000u64)
            .filter(|&index| cutter.cuts_before(index * 1_152, 1_152))
            .collect();
        assert_eq!(&cuts[..3], &[230, 459, 689]);
        for (n, &frame) in cuts.iter().enumerate() {
            let boundary = (n as u64 + 1) * 264_600;
            let start = frame * 1_152;
            assert!(2 * start + 1_152 > 2 * boundary);
            assert!(2 * start < 2 * boundary + 1_152);
        }
    }

    #[test]
    fn a_tail_of_half_a_second_or_less_joins_the_segment_before_it() {
        assert_eq!(crate::hls_segment_count(1, 6), 1);
        assert_eq!(crate::hls_segment_count(6_000, 6), 1);
        assert_eq!(crate::hls_segment_count(6_500, 6), 1);
        assert_eq!(crate::hls_segment_count(6_501, 6), 2);
        assert_eq!(crate::hls_segment_count(12_000, 6), 2);
        assert_eq!(crate::hls_segment_count(12_501, 6), 3);
    }
}
