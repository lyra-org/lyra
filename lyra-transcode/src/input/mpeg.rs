// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! MPEG audio frames, as far as the decoder needs them: whether a stream's first frame counts
//! its frames, without which the reader only estimates the stream's length, and the samples a
//! frame holds.

use std::io::{
    Cursor,
    Read,
};

/// Whether the first frame of the MPEG audio `reader` reads, past any ID3v2 tags, holds a count
/// of the stream's frames: a Xing or Info header with its frames field, or a VBRI header. The
/// first frame is the first header whose frame the next header follows, so that junk before the
/// audio that happens to hold a sync word, or one of those tags, isn't taken for it.
pub(super) fn counts_frames(mut reader: impl Read) -> std::io::Result<bool> {
    let head = super::skip_id3v2(&mut reader)?;
    let mut bytes = Vec::new();
    Cursor::new(head)
        .chain(reader)
        .take(64 * 1024)
        .read_to_end(&mut bytes)?;
    let Some((start, header)) = (0..bytes.len()).find_map(|at| {
        let header = MpegHeader::parse(&bytes[at..])?;
        let next = at + header.length;
        // The next frame, of the same stream, or the end of the stream.
        let followed = match bytes.get(next..) {
            Some([]) => true,
            Some(rest) => MpegHeader::parse(rest).is_some_and(|next| next.same_stream(&header)),
            None => false,
        };
        followed.then_some((at, header))
    }) else {
        return Ok(false);
    };
    let frame = &bytes[start..start + header.length];
    // Only Layer III streams carry these headers.
    if header.layer != 3 {
        return Ok(false);
    }
    let mono = frame[3] >> 6 == 0x03;
    let crc = if frame[1] & 0x01 == 0 { 2 } else { 0 };
    let side_info = match (header.version == MPEG1, mono) {
        (true, false) => 32,
        (true, true) | (false, false) => 17,
        (false, true) => 9,
    };
    Ok(match info_tag_frames(frame, 4 + crc, 4 + side_info) {
        Some(frames) => frames.is_some_and(|frames| frames > 0),
        None => vbri_frames(frame).is_some_and(|frames| frames > 0),
    })
}

/// The frame count of the Xing or Info tag in `frame`, as the reader reads one: right after the
/// side information, at `tag`, which runs from `side_info`, after the header and any CRC, and
/// is all zeros in a frame that holds a tag, the CRC not moving the tag. `None` without a tag
/// whose fields are all there, `Some(None)` for one that doesn't count the frames.
fn info_tag_frames(frame: &[u8], side_info: usize, tag: usize) -> Option<Option<u32>> {
    let field = |at: usize| {
        frame
            .get(at..at + 4)
            .map(|bytes| u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    };
    if !matches!(frame.get(tag..tag + 4), Some(b"Xing" | b"Info"))
        || frame[side_info..tag].iter().any(|&byte| byte != 0)
    {
        return None;
    }
    let flags = field(tag + 4)?;
    // The frames, bytes, table of contents and quality fields the flags say follow.
    let fields = [4, 4, 100, 4]
        .iter()
        .enumerate()
        .filter(|&(bit, _)| flags & (1 << bit) != 0)
        .map(|(_, &bytes)| bytes)
        .sum::<usize>();
    if frame.len() < tag + 8 + fields {
        return None;
    }
    Some((flags & 0x01 != 0).then(|| field(tag + 8)).flatten())
}

/// The frame count of the VBRI tag in `frame`, 32 bytes after its header: of version 1, the only
/// one, with its fields all there.
fn vbri_frames(frame: &[u8]) -> Option<u32> {
    let tag = frame.get(36..36 + 26)?;
    (&tag[..4] == b"VBRI" && tag[4..6] == [0, 1])
        .then(|| u32::from_be_bytes([tag[14], tag[15], tag[16], tag[17]]))
}

/// The version field of MPEG-1 audio.
const MPEG1: u8 = 0b11;

/// What an MPEG audio frame header (ISO/IEC 11172-3, clause 2.4.2.3, and its MPEG-2 and 2.5
/// extensions) tells of its frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct MpegHeader {
    /// The version field: 0 for MPEG-2.5, 2 for MPEG-2, 3 for MPEG-1.
    version: u8,
    /// The layer, 1 to 3.
    layer: u8,
    sample_rate: u32,
    /// The frame's bytes, header included.
    length: usize,
}

impl MpegHeader {
    /// The header `bytes` begin with, of a frame of a bitrate the tables give: not of a free
    /// format, a reserved version or layer, or a forbidden bitrate or rate.
    fn parse(bytes: &[u8]) -> Option<Self> {
        let &[0xff, second, third, ..] = bytes else {
            return None;
        };
        if second & 0xe0 != 0xe0 || bytes.len() < 4 {
            return None;
        }
        let version = (second >> 3) & 0x03;
        let layer = match (second >> 1) & 0x03 {
            0b01 => 3,
            0b10 => 2,
            0b11 => 1,
            _ => return None,
        };
        if version == 0b01 {
            return None;
        }
        const KBPS: [[u16; 15]; 5] = [
            [
                0, 32, 64, 96, 128, 160, 192, 224, 256, 288, 320, 352, 384, 416, 448,
            ],
            [
                0, 32, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320, 384,
            ],
            [
                0, 32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320,
            ],
            [
                0, 32, 48, 56, 64, 80, 96, 112, 128, 144, 160, 176, 192, 224, 256,
            ],
            [0, 8, 16, 24, 32, 40, 48, 56, 64, 80, 96, 112, 128, 144, 160],
        ];
        let table = match (version == MPEG1, layer) {
            (true, layer) => usize::from(layer - 1),
            (false, 1) => 3,
            (false, _) => 4,
        };
        let kbps = *KBPS[table].get(usize::from(third >> 4))?;
        if kbps == 0 {
            return None;
        }
        let base_rate = match (third >> 2) & 0x03 {
            0 => 44_100,
            1 => 48_000,
            2 => 32_000,
            _ => return None,
        };
        let sample_rate = match version {
            MPEG1 => base_rate,
            0b10 => base_rate / 2,
            _ => base_rate / 4,
        };
        let padding = usize::from((third >> 1) & 0x01);
        let bps = usize::from(kbps) * 1000;
        let rate = sample_rate as usize;
        let length = match layer {
            1 => (12 * bps / rate + padding) * 4,
            3 if version != MPEG1 => 72 * bps / rate + padding,
            _ => 144 * bps / rate + padding,
        };
        Some(Self {
            version,
            layer,
            sample_rate,
            length,
        })
    }

    /// Whether `other` is a frame of the same stream as this one.
    fn same_stream(&self, other: &Self) -> bool {
        (self.version, self.layer, self.sample_rate)
            == (other.version, other.layer, other.sample_rate)
    }
}

/// The samples of the MPEG audio frame `frame` begins with, as its header gives them.
pub(super) fn frame_samples(frame: &[u8]) -> Option<u64> {
    let &[0xff, second, ..] = frame else {
        return None;
    };
    let mpeg1 = (second >> 3) & 0x03 == 0x03;
    match (second >> 1) & 0x03 {
        0x03 => Some(384),
        0x02 => Some(1_152),
        0x01 if mpeg1 => Some(1_152),
        0x01 => Some(576),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::path::{
        Path,
        PathBuf,
    };

    use super::*;
    use crate::input::Source;

    fn asset(name: &str) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../lyra-server/tests/assets/transcoding")
            .join(name)
    }

    /// The reader trims packets past its estimate of the length, which a decode doesn't follow.
    #[test]
    fn a_stream_whose_length_is_estimated_decodes_to_its_last_packet() {
        let decoded = crate::decode_pcm_s16(&asset("mp3-vbr-unindexed.mp3"), None, 44_100, 2, None)
            .expect("decodes");
        assert_eq!(decoded.len(), 78 * 1_152 * 2);
    }

    /// A length tag counts the frames only as the reader reads it: a VBRI tag of version 1
    /// with a count, and a Xing tag with one right after the side information, whether a CRC
    /// comes before that or not.
    #[test]
    fn length_tags_count_only_as_the_reader_reads_them() {
        let unindexed = std::fs::read(asset("mp3-vbr-unindexed.mp3")).expect("MP3");
        let vbri = |version: u16, frames: u32| {
            let mut file = unindexed.clone();
            file[36..40].copy_from_slice(b"VBRI");
            file[40..42].copy_from_slice(&version.to_be_bytes());
            file[50..54].copy_from_slice(&frames.to_be_bytes());
            file
        };
        assert!(counts_frames(Cursor::new(vbri(1, 78))).expect("reads"));
        assert!(!counts_frames(Cursor::new(vbri(0, 78))).expect("reads"));
        assert!(!counts_frames(Cursor::new(vbri(1, 0))).expect("reads"));
        let dir = crate::job::tests::scratch("vbri-version");

        let indexed = std::fs::read(asset("mp3-vbr.mp3")).expect("MP3");
        let mut protected = indexed.clone();
        // protection_absent 0: a CRC follows the header, and the tag stays where it was.
        protected[1] &= !0x01;
        assert!(counts_frames(Cursor::new(&protected)).expect("reads"));
        let path = dir.join("protected.mp3");
        std::fs::write(&path, &protected).expect("MP3");
        assert!(Source::open(&path).expect("opens").frames.is_some());
        let mut uncounted = indexed;
        // The Xing tag's flags, without the frames field's.
        uncounted[36 + 7] &= !0x01;
        assert!(!counts_frames(Cursor::new(&uncounted)).expect("reads"));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn an_id3v2_tag_is_read_past_to_the_first_frame() {
        let mut tagged = b"ID3\x04\x00\x10\x00\x00\x01\x00".to_vec();
        tagged.extend(std::iter::repeat_n(0xff, 128));
        tagged.extend_from_slice(b"3DI\x04\x00\x00\x00\x00\x01\x00");
        let indexed = std::fs::read(asset("mp3-vbr.mp3")).expect("MP3");
        let mut file = tagged.clone();
        file.extend_from_slice(&indexed);
        assert!(counts_frames(Cursor::new(&file)).expect("reads"));
        let mut file = tagged;
        file.extend_from_slice(&std::fs::read(asset("mp3-vbr-unindexed.mp3")).expect("MP3"));
        assert!(!counts_frames(Cursor::new(&file)).expect("reads"));
    }

    /// Junk before the audio that holds a sync word and a Xing tag with a frame count isn't
    /// the first frame: no frame follows it.
    #[test]
    fn a_frame_count_counts_only_in_a_frame_the_next_follows() {
        // A mono frame header of 128 kbps at 44.1 kHz, its Xing tag after its side info.
        let mut junk = vec![0xff, 0xfb, 0x90, 0xc0];
        junk.extend([0; 17]);
        junk.extend_from_slice(b"Xing\x00\x00\x00\x01");
        junk.extend([0; 64]);
        let unindexed = std::fs::read(asset("mp3-vbr-unindexed.mp3")).expect("MP3");
        let file = [junk.as_slice(), &unindexed].concat();
        assert!(!counts_frames(Cursor::new(&file)).expect("reads"));
        // The free format the review's junk used is no frame either.
        let mut free = vec![0xff, 0xfb, 0x00, 0xc0];
        free.extend([0; 17]);
        free.extend_from_slice(b"Xing\x00\x00\x00\x01");
        let file = [free.as_slice(), &unindexed].concat();
        assert!(!counts_frames(Cursor::new(&file)).expect("reads"));
        let indexed = std::fs::read(asset("mp3-vbr.mp3")).expect("MP3");
        let file = [junk.as_slice(), &indexed].concat();
        assert!(counts_frames(Cursor::new(&file)).expect("reads"));
    }
}
