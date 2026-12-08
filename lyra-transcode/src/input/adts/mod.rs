// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! ADTS streams (ISO/IEC 13818-7, clause 6.2): their frames, found as each header leads to the
//! next, which Lyra's own reader takes, and the AudioSpecificConfig() a stream's first frame
//! gives, of its header and of the program_config_element() that begins its raw_data_block()
//! where the header gives no channel configuration.

mod reader;

use std::io::{
    self,
    Read,
};

pub(crate) use reader::AdtsReader;

use crate::bits::{
    BitReader,
    BitWriter,
};

/// The bytes of an ADTS header, before the CRC that follows it where `protection_absent` is 0.
const HEADER_BYTES: usize = 7;

/// The samples of a raw_data_block() of AAC in ADTS.
pub(crate) const BLOCK_SAMPLES: u64 = 1_024;

/// The `id_syn_ele` of a program_config_element() (ISO/IEC 13818-7, Table 36).
pub(crate) const ID_PCE: u32 = 5;

/// The rates of the sampling_frequency_index values ADTS may give (ISO/IEC 13818-7, Table 35).
const RATES: [u32; 13] = [
    96_000, 88_200, 64_000, 48_000, 44_100, 32_000, 24_000, 22_050, 16_000, 12_000, 11_025, 8_000,
    7_350,
];

/// What an ADTS frame's header tells of the frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Header {
    /// The profile, the audio object type less 1.
    pub(crate) profile: u8,
    pub(crate) rate_index: u8,
    pub(crate) channel_configuration: u8,
    /// Whether a CRC follows the header, `protection_absent` being 0.
    pub(crate) protected: bool,
    /// The frame's bytes, header included.
    pub(crate) length: usize,
    /// The raw_data_block()s the frame holds.
    pub(crate) blocks: u8,
}

impl Header {
    /// The header `bytes` begin with: of the layer ADTS has, a rate the table gives, and a
    /// frame long enough to hold it.
    pub(crate) fn parse(bytes: &[u8]) -> Option<Self> {
        let header = bytes.get(..HEADER_BYTES)?;
        let mut r = BitReader::new(header);
        let mut field = |bits| r.read(bits).expect("the header's 56 bits");
        if field(12) != 0xfff {
            return None;
        }
        field(1); // ID
        if field(2) != 0 {
            return None;
        }
        let protected = field(1) == 0;
        let profile = field(2) as u8;
        let rate_index = field(4) as u8;
        field(1); // private_bit
        let channel_configuration = field(3) as u8;
        field(4); // original_copy, home, copyright_identification_bit and _start
        let length = field(13) as usize;
        field(11); // adts_buffer_fullness
        let blocks = field(2) as u8 + 1;
        let header = Self {
            profile,
            rate_index,
            channel_configuration,
            protected,
            length,
            blocks,
        };
        (usize::from(rate_index) < RATES.len() && length >= header.header_bytes()).then_some(header)
    }

    /// The bytes before the frame's first raw_data_block(): the header, and where protected,
    /// the positions of the blocks after the first and the CRC.
    pub(crate) fn header_bytes(&self) -> usize {
        HEADER_BYTES
            + if self.protected {
                2 * usize::from(self.blocks)
            } else {
                0
            }
    }

    pub(crate) fn sample_rate(&self) -> u32 {
        RATES[usize::from(self.rate_index)]
    }

    /// The samples the frame decodes to.
    pub(crate) fn samples(&self) -> u64 {
        u64::from(self.blocks) * BLOCK_SAMPLES
    }

    /// Whether `other` is of the same audio as this frame: its profile, rate and channel
    /// configuration.
    pub(crate) fn same_configuration(&self, other: &Self) -> bool {
        (self.profile, self.rate_index, self.channel_configuration)
            == (other.profile, other.rate_index, other.channel_configuration)
    }
}

/// The frames of an ADTS stream. A frame is taken where its header is whole and its bytes are
/// all there, and it is bounded: the next header follows it, of whatever configuration, or a
/// tag that ends the audio, ID3v1's or APE's, or the stream ends exactly there. A frame where
/// the last one taken ended is taken unbounded too, as one before bytes that are no frame,
/// unless a bounded frame starts within it. Any other candidate, one that runs past the
/// stream's end or that nothing bounds, is a sync word in what isn't audio, and the frames are
/// looked for again from the byte after it.
pub(crate) struct Frames<R> {
    reader: R,
    buffer: Vec<u8>,
    /// Where the next frame is looked for in `buffer`.
    at: usize,
    /// The position in the stream of `buffer`'s start.
    base: u64,
    eof: bool,
    /// Whether the next frame is looked for where the stream's audio starts or the last frame
    /// taken ended.
    synced: bool,
}

/// The starts of the tags that may follow the audio: ID3v1's and APE's.
const TAGS: [&[u8]; 2] = [b"TAG", b"APETAGEX"];

impl<R: Read> Frames<R> {
    /// The frames of what `reader` reads from `position` in the stream on, after `head`, bytes
    /// already read from before it, where the audio starts.
    pub(crate) fn new(reader: R, head: Vec<u8>, position: u64) -> Self {
        Self {
            reader,
            base: position - head.len() as u64,
            buffer: head,
            at: 0,
            eof: false,
            synced: true,
        }
    }

    /// The position in the stream of the next byte to be looked at.
    pub(crate) fn position(&self) -> u64 {
        self.base + self.at as u64
    }

    /// The next frame, its header and its bytes, header included, or `None` at the stream's
    /// end.
    pub(crate) fn next_frame(&mut self) -> io::Result<Option<(Header, Vec<u8>)>> {
        loop {
            if !self.fill(HEADER_BYTES)? {
                return Ok(None);
            }
            let Some(header) = self.whole(0)? else {
                self.skip();
                continue;
            };
            let taken = self.bounded(header.length)?
                || (self.synced && !self.overlaps_bounded(header.length)?);
            if !taken {
                self.skip();
                continue;
            }
            let frame = self.buffer[self.at..self.at + header.length].to_vec();
            self.at += header.length;
            self.synced = true;
            return Ok(Some((header, frame)));
        }
    }

    /// The header of a frame at `offset` from where the next is looked for whose bytes are all
    /// there.
    fn whole(&mut self, offset: usize) -> io::Result<Option<Header>> {
        if !self.fill(offset + HEADER_BYTES)? {
            return Ok(None);
        }
        let Some(header) = Header::parse(&self.buffer[self.at + offset..]) else {
            return Ok(None);
        };
        Ok(self.fill(offset + header.length)?.then_some(header))
    }

    /// Whether a frame ending at `offset` from where the next is looked for is bounded: the
    /// stream ends there, or a header or a tag follows.
    fn bounded(&mut self, offset: usize) -> io::Result<bool> {
        let whole_header = self.fill(offset + HEADER_BYTES)?;
        let after = &self.buffer[(self.at + offset).min(self.buffer.len())..];
        Ok(after.is_empty()
            || (whole_header && Header::parse(after).is_some())
            || TAGS.iter().any(|tag| after.starts_with(tag)))
    }

    /// Whether a bounded frame starts within the `length` bytes from where the next frame is
    /// looked for, after their first.
    fn overlaps_bounded(&mut self, length: usize) -> io::Result<bool> {
        for offset in 1..length {
            if let Some(header) = self.whole(offset)?
                && self.bounded(offset + header.length)?
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Takes `reader` back to `position` in the stream, where a frame starts.
    pub(crate) fn rewind(&mut self, position: u64) -> io::Result<()>
    where
        R: io::Seek,
    {
        self.reader.seek(io::SeekFrom::Start(position))?;
        self.buffer.clear();
        self.at = 0;
        self.base = position;
        self.eof = false;
        self.synced = true;
        Ok(())
    }

    pub(crate) fn reader(&self) -> &R {
        &self.reader
    }

    pub(crate) fn into_inner(self) -> R {
        self.reader
    }

    /// Passes over a byte that starts no frame.
    fn skip(&mut self) {
        self.at += 1;
        self.synced = false;
    }

    /// Whether `len` bytes from where the next frame is looked for are in the buffer, read
    /// into it where they aren't yet, or the stream ends before them.
    fn fill(&mut self, len: usize) -> io::Result<bool> {
        if self.at > 1 << 16 {
            self.buffer.drain(..self.at);
            self.base += self.at as u64;
            self.at = 0;
        }
        while self.buffer.len() - self.at < len && !self.eof {
            let mut chunk = [0; 8_192];
            let read = self.reader.read(&mut chunk)?;
            if read == 0 {
                self.eof = true;
            }
            self.buffer.extend_from_slice(&chunk[..read]);
        }
        Ok(self.buffer.len() - self.at >= len)
    }
}

/// The first ADTS frame of the stream `reader` reads from its start, past any ID3v2 tags: its
/// header and its raw_data_block(). `None` where the stream holds none.
pub(crate) fn first_frame(mut reader: impl Read) -> io::Result<Option<Vec<u8>>> {
    let head = super::skip_id3v2(&mut reader)?;
    let mut frames = Frames::new(reader, head.clone(), head.len() as u64);
    Ok(frames.next_frame()?.map(|(_, frame)| frame))
}

/// The AudioSpecificConfig() of the ADTS stream whose first frame is `frame`, header included:
/// the header's profile, sampling frequency and channel configuration (ISO/IEC 13818-7, clause
/// 6.2), and where the configuration is 0, the program_config_element() its raw_data_block()
/// begins with.
pub(crate) fn audio_specific_config(frame: &[u8]) -> Result<Vec<u8>, String> {
    let short = || "an ADTS frame cut short".to_string();
    let mut r = BitReader::new(frame);
    let mut field = |bits| r.read(bits).ok_or_else(short);
    if field(12)? != 0xfff {
        return Err("not an ADTS frame".to_string());
    }
    field(1)?; // ID
    if field(2)? != 0 {
        return Err("an ADTS frame of a layer other than 0".to_string());
    }
    let protection_absent = field(1)?;
    let profile = field(2)?;
    let index = field(4)?;
    if index > 12 {
        return Err(format!(
            "ADTS of sampling_frequency_index {index}, which is reserved"
        ));
    }
    field(1)?; // private_bit
    let configuration = field(3)?;
    field(4)?; // original_copy, home, copyright_identification_bit and _start
    let length = field(13)? as usize;
    field(11)?; // adts_buffer_fullness
    let blocks = field(2)? + 1;
    if blocks > 1 {
        return Err(format!("ADTS frames of {blocks} raw_data_block()s"));
    }

    // AudioSpecificConfig() with GASpecificConfig() (ISO/IEC 14496-3, Tables 1.19 and 4.1): the
    // audio object type is the profile plus 1, as ISO/IEC 14496-3, Annex 1.A, gives it, and the
    // frames are of 1024 samples, as ADTS has them.
    let mut asc = BitWriter::new();
    asc.put(u64::from(profile + 1), 5);
    asc.put(u64::from(index), 4);
    asc.put(u64::from(configuration), 4);
    asc.put(0, 1); // frameLengthFlag
    asc.put(0, 1); // dependsOnCoreCoder
    asc.put(0, 1); // extensionFlag
    if configuration == 0 {
        // The CRC, adts_error_check(), comes between the header and the raw_data_block().
        let start = HEADER_BYTES + if protection_absent == 0 { 2 } else { 0 };
        let block = frame.get(start..length).ok_or_else(short)?;
        let mut r = BitReader::new(block);
        if r.read(3) != Some(ID_PCE) {
            return Err(
                "ADTS of channel configuration 0 whose first frame begins with no \
                 program_config_element()"
                    .to_string(),
            );
        }
        program_config_element(&mut r, Some(&mut asc)).ok_or_else(short)?;
    }
    asc.align();
    Ok(asc.into_bytes())
}

/// The audio channel elements a program_config_element() places: the channels' elements in the
/// order of their channels, and their element_instance_tags.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Program {
    /// The front, side and back elements, in that order: whether each is a channel pair, and
    /// its tag.
    pub(crate) channels: Vec<(bool, u32)>,
    /// The tag of each low frequency enhancement element.
    pub(crate) lfe: Vec<u32>,
}

/// Reads a program_config_element() (ISO/IEC 14496-3, Table 4.2) from `r`, past its
/// `id_syn_ele`, and writes it to `out` where given. Its byte_alignment() is relative to the
/// start of what holds it, an AudioSpecificConfig() or a raw_data_block() (Table 4.2, note 1):
/// to `r`'s start where read, and to `out`'s where written. `None` where it is cut short.
pub(crate) fn program_config_element(
    r: &mut BitReader,
    out: Option<&mut BitWriter>,
) -> Option<Program> {
    let mut pce = Transcription { r, out };
    pce.field(4)?; // element_instance_tag
    pce.field(2)?; // object_type
    pce.field(4)?; // sampling_frequency_index
    let front = pce.field(4)?;
    let side = pce.field(4)?;
    let back = pce.field(4)?;
    let lfe = pce.field(2)?;
    let assoc_data = pce.field(3)?;
    let valid_cc = pce.field(4)?;
    // The mono and stereo mixdown element numbers, and the matrix mixdown index with
    // pseudo_surround_enable, each after its flag.
    for bits in [4, 4, 3] {
        if pce.field(1)? == 1 {
            pce.field(bits)?;
        }
    }
    let mut program = Program {
        channels: Vec::new(),
        lfe: Vec::new(),
    };
    for _ in 0..front + side + back {
        let pair = pce.field(1)? == 1;
        program.channels.push((pair, pce.field(4)?));
    }
    for _ in 0..lfe {
        program.lfe.push(pce.field(4)?);
    }
    for _ in 0..assoc_data {
        pce.field(4)?;
    }
    for _ in 0..valid_cc {
        pce.field(1)?; // cc_element_is_ind_sw
        pce.field(4)?;
    }
    pce.r.align();
    if let Some(out) = pce.out.as_deref_mut() {
        out.align();
    }
    let comment_field_bytes = pce.field(8)?;
    for _ in 0..comment_field_bytes {
        pce.field(8)?;
    }
    Some(program)
}

/// Fields read, and written as they are read.
struct Transcription<'r, 'b, 'w> {
    r: &'r mut BitReader<'b>,
    out: Option<&'w mut BitWriter>,
}

impl Transcription<'_, '_, '_> {
    fn field(&mut self, bits: u32) -> Option<u32> {
        let value = self.r.read(bits)?;
        if let Some(out) = self.out.as_deref_mut() {
            out.put(u64::from(value), bits);
        }
        Some(value)
    }
}

#[cfg(test)]
mod tests {
    use std::path::{
        Path,
        PathBuf,
    };

    use chelys::mp4::aac::Config;

    use super::*;

    fn asset(name: &str) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../lyra-server/tests/assets/transcoding")
            .join(name)
    }

    fn config_of(name: &str) -> (Vec<u8>, Config) {
        let file = std::fs::File::open(asset(name)).expect("opens");
        let frame = first_frame(file).expect("reads").expect("a frame");
        let asc = audio_specific_config(&frame).expect("an AudioSpecificConfig()");
        let config = Config::from_audio_specific_config(&asc, None)
            .unwrap_or_else(|error| panic!("{name}: {error}"));
        (asc, config)
    }

    /// The frames of aac.aac, each whole, as the file lays them out one after another.
    fn laid_out() -> Vec<Vec<u8>> {
        let bytes = std::fs::read(asset("aac.aac")).expect("ADTS");
        let mut frames = Vec::new();
        let mut at = 0;
        while let Some(header) = bytes.get(at..).and_then(Header::parse) {
            frames.push(bytes[at..at + header.length].to_vec());
            at += header.length;
        }
        assert_eq!((frames.len(), at), (45, bytes.len()));
        frames
    }

    /// The frames found in `stream`, by their bytes.
    fn found(stream: &[u8]) -> Vec<Vec<u8>> {
        let mut frames = Frames::new(stream, Vec::new(), 0);
        std::iter::from_fn(|| frames.next_frame().expect("reads").map(|(_, frame)| frame)).collect()
    }

    /// Every whole frame is found, and only those: past a header in what isn't audio, whether it
    /// claims more bytes than the stream holds or bytes that hold frames, past junk between
    /// frames, before a tag, and of another rate than the frames around it, which the reader
    /// then refuses. Of ordinary files, as many are found as ffprobe counts. Of these streams,
    /// ffprobe counts fewer where a false header claims the frames after it, 4 and 25, and
    /// where junk follows a frame, 13 and 28, and one more where the stream ends in a frame cut
    /// short or in junk, which it takes for a frame; of the others, as many.
    #[test]
    fn every_whole_frame_is_found() {
        let frames = laid_out();
        let concat = |frames: &[Vec<u8>]| frames.concat();
        let mut rate = frames[5].clone();
        rate[2] = (rate[2] & !0x3c) | (3 << 2);
        // A header of a frame of 8,191 bytes, which bytes of frames follow.
        let false_header = [0xff, 0xf1, 0x50, 0x43, 0xff, 0xff, 0xfc];
        let mut long = concat(&frames[..3]);
        long.extend(false_header);
        long.extend(concat(&frames[3..]));
        for (label, stream, expected) in [
            (
                "a false header past the end",
                [
                    &concat(&frames[..3])[..],
                    &false_header,
                    &concat(&frames[3..14]),
                ]
                .concat(),
                frames[..14].to_vec(),
            ),
            ("a false header over frames", long, frames.clone()),
            (
                "junk between frames",
                [&frames[0][..], b"\x00\x13\x37\x00", &concat(&frames[1..14])].concat(),
                frames[..14].to_vec(),
            ),
            (
                "a header of junk between frames",
                [
                    &concat(&frames[..10])[..],
                    &[0xff, 0xf1, 0x00, 0x13, 0x37],
                    &concat(&frames[10..]),
                ]
                .concat(),
                frames.clone(),
            ),
            (
                "a frame before an ID3v1 tag",
                [&frames[0][..], b"TAG", &[0; 125]].concat(),
                frames[..1].to_vec(),
            ),
            (
                "frames before an APE tag",
                [&concat(&frames[..14])[..], b"APETAGEX", &[0; 24]].concat(),
                frames[..14].to_vec(),
            ),
            (
                "a frame of another rate",
                [&concat(&frames[..5])[..], &rate, &concat(&frames[6..14])].concat(),
                [&frames[..5], &[rate.clone()], &frames[6..14]].concat(),
            ),
            (
                "a last frame cut short",
                [
                    &concat(&frames[..14])[..],
                    &frames[14][..frames[14].len() / 2],
                ]
                .concat(),
                frames[..14].to_vec(),
            ),
            (
                "junk after the last frame",
                [
                    &concat(&frames[..14])[..],
                    &[0xff, 0xf1, 0x7c, 0x00, 0x00, 0xff, 0xfc],
                    &[0; 100],
                ]
                .concat(),
                frames[..14].to_vec(),
            ),
            ("the whole file", concat(&frames), frames.clone()),
        ] {
            let found = found(&stream);
            assert_eq!(found.len(), expected.len(), "{label}");
            assert!(found == expected, "{label}");
        }
        for (name, count) in [
            ("aac.aac", 45),
            ("aac-51.aac", 25),
            ("aac-pce.aac", 6),
            ("aac-51-pce.aac", 6),
            ("he-aac.aac", 25),
            ("he-aac-v2.aac", 26),
        ] {
            let bytes = std::fs::read(asset(name)).expect("ADTS");
            assert_eq!(found(&bytes).len(), count, "{name}");
        }
    }

    #[test]
    fn streams_configure_the_channels_their_headers_or_programs_give() {
        for (name, rate, channels) in [
            ("aac.aac", 44_100, 2),
            ("aac-51.aac", 48_000, 6),
            ("aac-pce.aac", 44_100, 2),
            ("aac-51-pce.aac", 48_000, 6),
        ] {
            let (asc, config) = config_of(name);
            assert_eq!(
                (
                    config.sample_rate(),
                    config.channels(),
                    config.frame_samples()
                ),
                (rate, channels, 1024),
                "{name}"
            );
            let configuration = (asc[1] >> 3) & 0x0f;
            let pce = name.contains("pce");
            assert_eq!(configuration == 0, pce, "{name}");
            assert_eq!(asc.len() > 2, pce, "{name}");
        }
    }

    /// An ADTS header of AAC LC at 44.1 kHz of `configuration`, before a raw_data_block() of
    /// `block`, with a CRC where `crc`.
    fn adts(configuration: u8, block: &[u8], crc: bool) -> Vec<u8> {
        let length = HEADER_BYTES + if crc { 2 } else { 0 } + block.len();
        let mut header = BitWriter::new();
        header.put(0xfff, 12);
        header.put(0, 1);
        header.put(0, 2);
        header.put(u64::from(!crc), 1);
        header.put(1, 2);
        header.put(4, 4);
        header.put(0, 1);
        header.put(u64::from(configuration), 3);
        header.put(0, 4);
        header.put(length as u64, 13);
        header.put(0x7ff, 11);
        header.put(0, 2);
        if crc {
            header.put(0xbeef, 16);
        }
        let mut frame = header.into_bytes();
        frame.extend_from_slice(block);
        frame
    }

    /// A raw_data_block() beginning with a program_config_element() of a front CPE of tag 3
    /// and an LFE of tag 1, with `comment`.
    fn pce_block(comment: &[u8]) -> Vec<u8> {
        let mut block = BitWriter::new();
        block.put(u64::from(ID_PCE), 3);
        block.put(0, 4); // element_instance_tag
        block.put(1, 2); // object_type
        block.put(4, 4); // sampling_frequency_index
        block.put(1, 4); // num_front_channel_elements
        block.put(0, 4);
        block.put(0, 4);
        block.put(1, 2); // num_lfe_channel_elements
        block.put(0, 3);
        block.put(0, 4);
        block.put(0, 3); // no mixdowns
        block.put(1, 1);
        block.put(3, 4); // a CPE of tag 3
        block.put(1, 4); // an LFE of tag 1
        block.align();
        block.put(comment.len() as u64, 8);
        for &byte in comment {
            block.put(u64::from(byte), 8);
        }
        block.put(7, 3); // ID_END
        block.align();
        block.into_bytes()
    }

    #[test]
    fn a_program_is_realigned_to_the_configuration() {
        // The fields before the alignment end at bit 3 + 43 in the block, aligned by 2 bits,
        // and at bit 16 + 43 in the AudioSpecificConfig(), aligned by 5.
        let comment = b"Lyra";
        let block = pce_block(comment);
        assert_eq!(block[6], comment.len() as u8);
        let frame = adts(0, &block, false);
        let asc = audio_specific_config(&frame).expect("an AudioSpecificConfig()");
        assert_eq!(asc.len(), 8 + 1 + comment.len());
        assert_eq!(asc[8], comment.len() as u8);
        assert_eq!(&asc[9..], comment);

        let config = Config::from_audio_specific_config(&asc, None).expect("chelys reads it");
        assert_eq!((config.sample_rate(), config.channels()), (44_100, 3));

        let mut r = BitReader::new(&asc);
        r.read(16);
        let program = program_config_element(&mut r, None).expect("reads back");
        assert_eq!(
            program,
            Program {
                channels: vec![(true, 3)],
                lfe: vec![1],
            }
        );
        assert_eq!(r.left(), 0);
    }

    #[test]
    fn a_crc_comes_before_the_raw_data_block() {
        let frame = adts(0, &pce_block(b""), true);
        let crc = audio_specific_config(&frame).expect("an AudioSpecificConfig()");
        let plain = audio_specific_config(&adts(0, &pce_block(b""), false)).expect("one too");
        assert_eq!(crc, plain);
        assert_eq!(
            audio_specific_config(&adts(2, &[0xe0], true)).expect("stereo"),
            [0x12, 0x10]
        );
    }

    #[test]
    fn configuration_0_needs_a_program_first() {
        // An ID_END alone.
        let error = audio_specific_config(&adts(0, &[0xe0], false)).expect_err("refused");
        assert!(error.contains("program_config_element"), "{error}");
    }

    #[test]
    fn the_first_frame_follows_any_id3v2_tag() {
        let stream = std::fs::read(asset("aac.aac")).expect("reads");
        let frame = first_frame(stream.as_slice())
            .expect("reads")
            .expect("a frame");
        // A tag of 300 bytes, with 0xfff1 within it, and a footer.
        let mut tagged = b"ID3\x04\x00\x10\x00\x00\x02\x2c".to_vec();
        tagged.extend_from_slice(&[0xff, 0xf1].repeat(150));
        tagged.extend_from_slice(b"3DI\x04\x00\x10\x00\x00\x02\x2c");
        tagged.extend_from_slice(&stream);
        let after = first_frame(tagged.as_slice())
            .expect("reads")
            .expect("a frame");
        assert_eq!(after, frame);
        assert_eq!(
            audio_specific_config(&after).expect("an AudioSpecificConfig()"),
            [0x12, 0x10]
        );
        assert_eq!(
            first_frame(&b"ID3\x04\x00\x00\x00\x00\x02"[..]).expect("reads"),
            None
        );
        assert_eq!(first_frame(&tagged[..100]).expect("reads"), None);
    }
}
