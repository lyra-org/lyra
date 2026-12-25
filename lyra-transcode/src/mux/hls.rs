// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! HLS renditions: a stream of packets cut into segment files, MPEG-TS or fMP4.
//!
//! A segment is cut before the packet that ends past the middle of the next boundary, a
//! multiple of the segment duration: the packet whose start lies nearest it, up to the count of
//! segments [`hls_segment_count`](crate::hls_segment_count) gives the rendition's length, and
//! [`Timeline`] counts those cuts ahead of the packets, for the playlist to list. MP3's
//! encoder begins a frame's main data in itself at the same packets, and HE-AAC's sends the
//! headers of its spectral band replication and parametric stereo in them, so that each segment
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
        aac::Aac,
    },
    output::{
        HlsFile,
        HlsTarget,
    },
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
    /// The first segment written to its file: those before it are another encode's.
    first: u64,
    /// The segments ended, written to their files or not.
    ended: u64,
}

impl SegmentFiles {
    pub(crate) fn new(
        target: HlsTarget,
        length: Option<u64>,
        count: Option<u64>,
        timescale: u32,
        first: u64,
    ) -> Self {
        Self {
            target,
            length,
            count,
            timescale,
            first,
            ended: 0,
        }
    }

    fn cutter(&self) -> Cutter {
        Cutter::new(u64::from(self.target.segment_seconds.max(1)) * u64::from(self.timescale))
    }

    /// Whether another segment may begin after the one being written.
    fn may_cut(&self) -> bool {
        self.count.is_none_or(|count| self.ended + 1 < count)
    }

    /// Fails unless every segment the playlist lists was written.
    fn complete(&self) -> Result<()> {
        match self.count {
            Some(count) if self.ended < count => Err(Error::Decode(format!(
                "the audio ends in segment {} of the {count} its length lists",
                self.ended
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
        write_whole(&path, bytes)?;
        self.tell(HlsFile::Init);
        Ok(())
    }

    fn write(&mut self, bytes: &[u8]) -> Result<()> {
        if self.ended >= self.first {
            write_whole(&self.target.segment_path(self.ended), bytes)?;
            self.tell(HlsFile::Segment(self.ended));
        }
        self.ended += 1;
        Ok(())
    }

    fn tell(&self, file: HlsFile) {
        if let Some(written) = &self.target.written {
            written(file);
        }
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
    Ts(Box<TsSegmenter>),
    Fmp4(Box<Fmp4Segmenter>),
}

impl Segmenter {
    pub(crate) fn push(&mut self, packet: &[u8], samples: u32) -> Result<()> {
        match self {
            Self::Ts(segmenter) => segmenter.push(packet, samples),
            Self::Fmp4(segmenter) => segmenter.push(packet, samples),
        }
    }

    /// Pushes `silence` for each of the `packets` before the first of an encode that starts
    /// within the rendition, so that what it pushes is cut, timed and counted as the whole
    /// rendition's encode has it. The segments they fall in go in no file.
    pub(crate) fn skip(&mut self, packets: u64, silence: &EncodedPacket) -> Result<()> {
        for _ in 0..packets {
            self.push(&silence.data, silence.samples)?;
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> Result<()> {
        match self {
            Self::Ts(segmenter) => segmenter.finish(),
            Self::Fmp4(segmenter) => segmenter.finish(),
        }
    }
}

/// MPEG-TS segments of MP3 frames.
pub(crate) struct TsSegmenter {
    muxer: TsMuxer,
    files: SegmentFiles,
    cutter: Cutter,
    segment: Vec<u8>,
    position: u64,
    segment_start: u64,
}

impl TsSegmenter {
    pub(crate) fn new(stream_type: StreamType, sample_rate: u32, files: SegmentFiles) -> Self {
        let mut muxer = TsMuxer::new(stream_type, sample_rate);
        let mut segment = Vec::new();
        muxer.start_segment(&mut segment);
        Self {
            muxer,
            cutter: files.cutter(),
            files,
            segment,
            position: 0,
            segment_start: 0,
        }
    }

    fn end_segment(&mut self) -> Result<()> {
        self.muxer.end_segment(&mut self.segment);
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
        self.muxer.frame(packet, self.position, &mut self.segment);
        self.position += u64::from(samples);
        Ok(())
    }

    fn finish(mut self) -> Result<()> {
        if self.position > self.segment_start || self.files.ended == 0 {
            self.end_segment()?;
        }
        self.files.complete()
    }
}

/// The packets the writer of `track`'s fragments holds, and the samples at the start of the
/// stream its segments are cut after: Opus's segments, and those of AAC of a known delay, start
/// on the presentation's multiples of their duration, after the pre-skip or the delay. The
/// writer holds the latest packet of either, which may end past the input.
fn track_cut(track: &Track) -> Result<(usize, u64)> {
    match track {
        Track::Opus(config) => Ok((1, u64::from(config.pre_skip()))),
        Track::Aac(config) => Ok(match config.delay() {
            Some(delay) => (1, u64::from(delay)),
            None => (0, 0),
        }),
        Track::Flac(_) | Track::Alac(_) => Ok((0, 0)),
        _ => Err(Error::InvalidOutputSpec(
            "no fMP4 segments of this codec".to_string(),
        )),
    }
}

/// Where the packets of an encoded rendition fall on its timeline, in its timescale: each
/// lasts `packet`, but the last may end early, its segments are cut on the timeline from
/// `cut_delay` into the stream, and its edit, if any, presents the stream from `edit` into it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Timeline {
    pub(crate) packet: u64,
    pub(crate) cut_delay: u64,
    pub(crate) edit: u64,
}

impl Timeline {
    /// Of `track`'s packets of `packet` samples, as [`Fmp4Segmenter::new`] cuts them.
    pub(crate) fn of_track(track: &Track, packet: u64) -> Result<Self> {
        let (_, delay) = track_cut(track)?;
        Ok(Self {
            packet,
            cut_delay: delay,
            edit: delay,
        })
    }

    /// Of `encoder`'s AAC, as [`Fmp4Segmenter::aac`] cuts it.
    pub(crate) fn of_aac(encoder: &Aac) -> Self {
        Self {
            packet: u64::from(encoder.frame_samples()),
            cut_delay: 0,
            edit: u64::from(encoder.delay()),
        }
    }

    /// Of MPEG-TS segments of packets of `packet` samples, cut from the start of the stream.
    pub(crate) fn of_ts(packet: u64) -> Self {
        Self {
            packet,
            cut_delay: 0,
            edit: 0,
        }
    }

    /// The packets, by index, before which a rendition presenting `length` samples is cut
    /// every `period`, as a segmenter cuts them, up to `limit` cuts, a step for each. They are
    /// counted of packets whose last ends with the length: a stream whose last packets run on
    /// past it, as an encoder's padding does, is cut there the same, and its segmenter makes no
    /// more cuts than counted.
    pub(crate) fn cuts(&self, period: u64, length: u64, limit: u64) -> Vec<u64> {
        let packet = self.packet.max(1);
        let end = self.edit + length;
        let packets = end.div_ceil(packet);
        // The start of the packet at `index`, doubled, on the timeline cuts are made on, and
        // its duration added.
        let reach = |index: u64| {
            let duration = if index + 1 == packets {
                end - index * packet
            } else {
                packet
            };
            2 * (index * packet).saturating_sub(self.cut_delay) + duration
        };
        let mut cuts = Vec::new();
        let mut next = 1;
        while (cuts.len() as u64) < limit {
            let bound = 2 * next * period;
            // The first packet reaching past the boundary, of those that last `packet`.
            let index = if packet > bound {
                0
            } else {
                (bound + 2 * self.cut_delay - packet) / (2 * packet) + 1
            };
            if index >= packets || (index + 1 == packets && reach(index) <= bound) {
                break;
            }
            if index > 0 {
                cuts.push(index);
            }
            next = reach(index).div_ceil(2 * period);
        }
        cuts
    }

    /// The segments a rendition presenting `length` samples makes, cut every `period`, of at
    /// most `limit`: as many as there are packets to cut them before.
    pub(crate) fn segments(&self, period: u64, length: u64, limit: u64) -> u64 {
        self.cuts(period, length, limit.saturating_sub(1)).len() as u64 + 1
    }

    /// The samples each of the `count` segments of a rendition of `length` samples presents,
    /// cut every `period` as a segmenter cuts them: from where its edit presents the packet
    /// each starts with to where it presents the next segment's, the first from the start and
    /// the last to the end.
    pub(crate) fn presented(&self, period: u64, length: u64, count: u64) -> Vec<u64> {
        let mut bounds = vec![0];
        bounds.extend(
            self.cuts(period, length, count.saturating_sub(1))
                .into_iter()
                .map(|index| (index * self.packet).saturating_sub(self.edit).min(length)),
        );
        bounds.push(length);
        bounds.windows(2).map(|pair| pair[1] - pair[0]).collect()
    }
}

/// fMP4 segments, each one fragment, after an init segment.
pub(crate) struct Fmp4Segmenter {
    writer: Box<FragmentedWriter>,
    files: SegmentFiles,
    cutter: Cutter,
    /// The latest packets the writer holds until the next comes, of a stream that ends with
    /// padding, so that the last can end with the input: a fragment ended after a packet is
    /// pushed ends before as many packets.
    held: usize,
    /// The samples at the start of the stream that its segments are cut after.
    delay: u64,
    /// Where a segment is to be cut before a packet pushed already: how many more packets to
    /// push before the writer has taken every packet before it, and no other.
    cut_in: Option<usize>,
    fragments: Vec<Vec<u8>>,
    position: u64,
}

impl Fmp4Segmenter {
    /// Segments of `track`, FLAC, ALAC, Opus or AAC-LC, which `files` gives in the track's
    /// timescale.
    /// With `trim`, the rendition presents only the samples of the files' length, after the
    /// delay its edit leaves out, and not the padding of the last packet.
    pub(crate) fn new(track: Track, trim: bool, files: SegmentFiles) -> Result<Self> {
        let (held, delay) = track_cut(&track)?;
        Self::cut(track, held, delay, trim, files)
    }

    /// Segments of `encoder`'s AAC, presenting only the samples of the files' length. Under
    /// HE-AAC, the encoder is to send its headers in the frames that start nearest each multiple
    /// of the segment duration, counted as it counts them: from the start of its output, its
    /// delay included, which the segments are then cut on.
    pub(crate) fn aac(encoder: &Aac, files: SegmentFiles) -> Result<Self> {
        // The writer holds the latest packet, or the latest two under SBR, whose last may lie
        // wholly past the input's end.
        let held = if encoder.sbr() { 2 } else { 1 };
        let delay = Timeline::of_aac(encoder).cut_delay;
        Self::cut(encoder.track()?, held, delay, true, files)
    }

    fn cut(track: Track, held: usize, delay: u64, trim: bool, files: SegmentFiles) -> Result<Self> {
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
            held,
            delay,
            cut_in: None,
            fragments: Vec::new(),
            position: 0,
        })
    }

    fn write_fragments(&mut self) -> Result<()> {
        write_fragments(&mut self.files, &mut self.fragments)
    }

    fn push(&mut self, packet: &[u8], samples: u32) -> Result<()> {
        let start = self.position.saturating_sub(self.delay);
        if self.cutter.cuts_before(start, u64::from(samples)) && self.files.may_cut() {
            self.cut_in = Some(self.held);
        }
        let fragments = &mut self.fragments;
        let mut sink = |bytes: &[u8], _: FragmentInfo| fragments.push(bytes.to_vec());
        if self.cut_in == Some(0) {
            self.writer.end_fragment(&mut sink);
            self.cut_in = None;
        }
        self.writer
            .push_with_duration(packet, samples, &mut sink)
            .map_err(|error| Error::Encode(format!("fMP4: {error}")))?;
        if let Some(pushes) = &mut self.cut_in {
            *pushes -= 1;
            if *pushes == 0 {
                self.writer.end_fragment(&mut sink);
                self.cut_in = None;
            }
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

    /// The cuts a timeline counts are those a cutter makes of its packets, the last ending
    /// with the length.
    #[test]
    fn a_timeline_cuts_where_its_packets_are_cut() {
        for (packet, cut_delay, edit) in [
            (1_152, 0, 0),
            (4_096, 0, 0),
            (960, 312, 312),
            (2_048, 0, 3_587),
            (5_000, 0, 0),
            (13_000, 700, 0),
        ] {
            let timeline = Timeline {
                packet,
                cut_delay,
                edit,
            };
            for period in [1_000, 6_000, 264_600] {
                for length in (0..40_000).step_by(997).chain([264_600 * 3 + 17]) {
                    let end = edit + length;
                    let mut cutter = Cutter::new(period);
                    let walked: Vec<u64> = (0..end.div_ceil(packet))
                        .filter(|&index| {
                            let start = index * packet;
                            let duration = packet.min(end - start);
                            cutter.cuts_before(start.saturating_sub(cut_delay), duration)
                        })
                        .collect();
                    let case = (packet, cut_delay, edit, period, length);
                    assert_eq!(timeline.cuts(period, length, u64::MAX), walked, "{case:?}");
                    let limit = walked.len() as u64 / 2;
                    assert_eq!(
                        timeline.cuts(period, length, limit),
                        &walked[..limit as usize],
                        "{case:?}"
                    );
                }
            }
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
