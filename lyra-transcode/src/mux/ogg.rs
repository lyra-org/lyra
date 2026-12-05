// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Ogg streams: Vorbis and Opus as chelys writes them, and FLAC (the Ogg mapping of FLAC
//! 1.1.1), which chelys doesn't map, paged here.

use chelys::ogg;

use super::{
    AudioWriter,
    crc32_from,
    raw::streaminfo_block,
};
use crate::{
    Error,
    Result,
    encode::{
        EncodedPacket,
        PacketEncoder,
        Settings,
        flac::Flac,
        opus::Opus,
        refused,
        vorbis::vorbis_config,
    },
    sink::ByteSink,
};

/// The serial number of every stream written: each output holds one logical stream.
const SERIAL: u32 = 0x4c79_7261;
const VENDOR: &str = "Lyra";

/// Gives `sink` what a chelys writer pages, keeping its first failure.
struct Pages<'a> {
    sink: &'a mut ByteSink,
    result: Result<()>,
}

impl<'a> Pages<'a> {
    fn new(sink: &'a mut ByteSink) -> Self {
        Self {
            sink,
            result: Ok(()),
        }
    }

    fn page(&mut self, page: &[u8]) {
        if self.result.is_ok() {
            self.result = self.sink.write_all(page);
        }
    }
}

pub(crate) struct VorbisWriter {
    encoder: Option<ogg::vorbis::Encoder>,
    sink: ByteSink,
}

impl VorbisWriter {
    pub(crate) fn new(settings: &Settings, mut sink: ByteSink) -> Result<Self> {
        let (config, _) = vorbis_config(settings)?;
        let encoder =
            ogg::vorbis::Encoder::new(config, SERIAL).map_err(|error| refused("Vorbis", error))?;
        sink.write_all(encoder.header_pages())?;
        Ok(Self {
            encoder: Some(encoder),
            sink,
        })
    }
}

impl AudioWriter for VorbisWriter {
    fn write(&mut self, pcm: &[f32]) -> Result<()> {
        let Some(encoder) = self.encoder.as_mut() else {
            return Ok(());
        };
        let mut pages = Pages::new(&mut self.sink);
        encoder
            .encode_interleaved(pcm, &mut |page: &[u8]| pages.page(page))
            .map_err(|error| Error::Encode(format!("Vorbis: {error:?}")))?;
        pages.result
    }

    fn finish(mut self: Box<Self>) -> Result<()> {
        if let Some(encoder) = self.encoder.take() {
            let mut pages = Pages::new(&mut self.sink);
            encoder.finish(&mut |page: &[u8]| pages.page(page));
            pages.result?;
        }
        self.sink.finish()
    }
}

pub(crate) struct OpusWriter {
    encoder: Opus,
    writer: Option<ogg::opus::Writer>,
    sink: ByteSink,
    packets: Vec<EncodedPacket>,
}

impl OpusWriter {
    pub(crate) fn new(encoder: Opus, mut sink: ByteSink) -> Result<Self> {
        let config = ogg::opus::Config::from_id_header(encoder.id_header())
            .map_err(|error| refused("Ogg Opus", error))?;
        let writer = ogg::opus::Writer::new(config, VENDOR, SERIAL);
        sink.write_all(writer.header_pages())?;
        Ok(Self {
            encoder,
            writer: Some(writer),
            sink,
            packets: Vec::new(),
        })
    }

    fn push(&mut self) -> Result<()> {
        let Some(writer) = self.writer.as_mut() else {
            return Ok(());
        };
        let mut pages = Pages::new(&mut self.sink);
        for packet in self.packets.drain(..) {
            writer
                .push(&packet.data, &mut |page: &[u8]| pages.page(page))
                .map_err(|error| Error::Encode(format!("Ogg Opus: {error}")))?;
        }
        pages.result
    }
}

impl AudioWriter for OpusWriter {
    fn write(&mut self, pcm: &[f32]) -> Result<()> {
        self.encoder.encode(pcm, &mut self.packets)?;
        self.push()
    }

    fn finish(mut self: Box<Self>) -> Result<()> {
        self.encoder.finish(&mut self.packets)?;
        self.push()?;
        if let Some(writer) = self.writer.take() {
            let length = self.encoder.length();
            let mut pages = Pages::new(&mut self.sink);
            writer
                .finish(Some(length), &mut |page: &[u8]| pages.page(page))
                .map_err(|error| Error::Encode(format!("Ogg Opus: {error}")))?;
            pages.result?;
        }
        self.sink.finish()
    }
}

/// FLAC in Ogg: a first page of the mapping's header, which holds STREAMINFO, then a page of
/// a VORBIS_COMMENT block, then the frames, a packet each. The first page is written again
/// once the stream ends, as the native stream's STREAMINFO is.
pub(crate) struct FlacWriter {
    encoder: Flac,
    pager: Pager,
    sink: ByteSink,
    packets: Vec<EncodedPacket>,
    samples: u64,
}

impl FlacWriter {
    pub(crate) fn new(encoder: Flac, mut sink: ByteSink) -> Result<Self> {
        let mut pager = Pager::new(SERIAL);
        let mut pages = Vec::new();
        pager.packet(&flac_first_packet(&encoder), 0, &mut pages);
        pager.flush(&mut pages, true);
        pager.packet(&vorbis_comment_block(), 0, &mut pages);
        pager.flush(&mut pages, true);
        sink.write_all(&pages)?;
        Ok(Self {
            encoder,
            pager,
            sink,
            packets: Vec::new(),
            samples: 0,
        })
    }

    fn push(&mut self) -> Result<()> {
        let mut pages = Vec::new();
        for packet in self.packets.drain(..) {
            self.samples += u64::from(packet.samples);
            self.pager.packet(&packet.data, self.samples, &mut pages);
        }
        self.sink.write_all(&pages)
    }
}

impl AudioWriter for FlacWriter {
    fn write(&mut self, pcm: &[f32]) -> Result<()> {
        self.encoder.encode(pcm, &mut self.packets)?;
        self.push()
    }

    fn finish(mut self: Box<Self>) -> Result<()> {
        self.encoder.finish(&mut self.packets)?;
        self.push()?;
        let mut pages = Vec::new();
        self.pager.finish(&mut pages);
        self.sink.write_all(&pages)?;
        let packet = flac_first_packet(&self.encoder);
        let mut first = Vec::new();
        Pager::new(SERIAL).page(
            &[&packet],
            &[packet.len() as u8],
            0,
            0,
            PageFlags::FIRST,
            &mut first,
        );
        self.sink.rewrite_at(0, &first)?;
        self.sink.finish()
    }
}

/// The first packet of FLAC in Ogg: the mapping's version 1.0, one header packet after it,
/// the native stream's marker and STREAMINFO.
fn flac_first_packet(encoder: &Flac) -> Vec<u8> {
    let mut packet = Vec::with_capacity(51);
    packet.extend_from_slice(b"\x7fFLAC\x01\x00");
    packet.extend_from_slice(&1u16.to_be_bytes());
    packet.extend_from_slice(b"fLaC");
    packet.extend_from_slice(&streaminfo_block(&encoder.stream_info(), false));
    packet
}

/// A last metadata block of VORBIS_COMMENT, of the vendor alone.
fn vorbis_comment_block() -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&(VENDOR.len() as u32).to_le_bytes());
    body.extend_from_slice(VENDOR.as_bytes());
    body.extend_from_slice(&0u32.to_le_bytes());
    let mut block = vec![0x80 | 4];
    block.extend_from_slice(&(body.len() as u32).to_be_bytes()[1..]);
    block.extend_from_slice(&body);
    block
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PageFlags(u8);

impl PageFlags {
    const CONTINUED: Self = Self(0x01);
    const FIRST: Self = Self(0x02);
    const LAST: Self = Self(0x04);
}

/// Pages an Ogg logical stream (RFC 3533): packets are laced into pages of up to about 4 KiB,
/// a packet too long for one continuing on the next.
struct Pager {
    serial: u32,
    sequence: u32,
    first: bool,
    /// The lacing values and data of the page being filled.
    lacing: Vec<u8>,
    data: Vec<u8>,
    /// The granule position of the last packet that ends on the page, if one does.
    granule: Option<u64>,
    /// The granule position of the last packet that ended on a page written.
    last_granule: u64,
    /// Whether the page begins with the rest of a packet.
    continued: bool,
}

const PAGE_BYTES: usize = 4_096;
const MAX_SEGMENTS: usize = 255;

impl Pager {
    fn new(serial: u32) -> Self {
        Self {
            serial,
            sequence: 0,
            first: true,
            lacing: Vec::new(),
            data: Vec::new(),
            granule: None,
            last_granule: 0,
            continued: false,
        }
    }

    /// Adds a packet whose last sample is at `granule`, giving `out` the pages it fills. A
    /// full page is held until the next packet, so that the stream's last page, which
    /// [`finish`](Self::finish) marks, holds its last packet.
    fn packet(&mut self, packet: &[u8], granule: u64, out: &mut Vec<u8>) {
        if self.data.len() >= PAGE_BYTES {
            self.flush(out, false);
        }
        let mut rest = packet;
        loop {
            if self.lacing.len() == MAX_SEGMENTS {
                self.flush(out, false);
                self.continued = true;
            }
            let segment = rest.len().min(255);
            self.lacing.push(segment as u8);
            self.data.extend_from_slice(&rest[..segment]);
            rest = &rest[segment..];
            if segment < 255 {
                break;
            }
        }
        self.granule = Some(granule);
    }

    /// Ends the page being filled, if it holds anything, or if `always`.
    fn flush(&mut self, out: &mut Vec<u8>, always: bool) {
        if self.lacing.is_empty() && !always {
            return;
        }
        let mut flags = if self.continued {
            PageFlags::CONTINUED.0
        } else {
            0
        };
        if self.first {
            flags |= PageFlags::FIRST.0;
        }
        let lacing = std::mem::take(&mut self.lacing);
        let data = std::mem::take(&mut self.data);
        self.write_page(&lacing, &data, PageFlags(flags), out);
        self.continued = false;
    }

    /// Ends the stream on a last page.
    fn finish(&mut self, out: &mut Vec<u8>) {
        let mut flags = PageFlags::LAST.0;
        if self.continued {
            flags |= PageFlags::CONTINUED.0;
        }
        let lacing = std::mem::take(&mut self.lacing);
        let data = std::mem::take(&mut self.data);
        self.write_page(&lacing, &data, PageFlags(flags), out);
    }

    fn write_page(&mut self, lacing: &[u8], data: &[u8], flags: PageFlags, out: &mut Vec<u8>) {
        // "A page that ... has no packet ending on it has a granule position of -1"; an empty
        // last page keeps the stream's end.
        let ends_packet = lacing.iter().any(|&value| value < 255);
        let granule = match self.granule {
            Some(granule) if ends_packet => {
                self.granule = None;
                self.last_granule = granule;
                granule
            }
            _ if lacing.is_empty() => self.last_granule,
            _ => u64::MAX,
        };
        let sequence = self.sequence;
        self.page(&[data], lacing, granule, sequence, flags, out);
        self.sequence += 1;
        self.first = false;
    }

    fn page(
        &self,
        data: &[&[u8]],
        lacing: &[u8],
        granule: u64,
        sequence: u32,
        flags: PageFlags,
        out: &mut Vec<u8>,
    ) {
        let start = out.len();
        out.extend_from_slice(b"OggS");
        out.push(0);
        out.push(flags.0);
        out.extend_from_slice(&granule.to_le_bytes());
        out.extend_from_slice(&self.serial.to_le_bytes());
        out.extend_from_slice(&sequence.to_le_bytes());
        out.extend_from_slice(&[0; 4]);
        out.push(lacing.len() as u8);
        out.extend_from_slice(lacing);
        for part in data {
            out.extend_from_slice(part);
        }
        let crc = crc32(&out[start..]);
        out[start + 22..start + 26].copy_from_slice(&crc.to_le_bytes());
    }
}

fn crc32(bytes: &[u8]) -> u32 {
    crc32_from(0, bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pages_check_with_the_ogg_crc() {
        // "OggS" with nothing after it, as a check of the register's update.
        assert_eq!(crc32(b"OggS"), 0x5fb0_a94f);
    }

    #[test]
    fn long_packets_continue_on_the_next_page() {
        let mut pager = Pager::new(1);
        let mut out = Vec::new();
        pager.packet(&[7; 70_000], 1_000, &mut out);
        pager.finish(&mut out);
        let pages: Vec<usize> = out
            .windows(4)
            .enumerate()
            .filter_map(|(at, magic)| (magic == b"OggS").then_some(at))
            .collect();
        assert_eq!(pages.len(), 2);
        let second = pages[1];
        assert_eq!(out[second + 5], PageFlags::CONTINUED.0 | PageFlags::LAST.0);
        assert_eq!(
            u64::from_le_bytes(out[6..14].try_into().expect("granule")),
            u64::MAX,
            "no packet ends on the first page"
        );
        assert_eq!(
            u64::from_le_bytes(out[second + 6..second + 14].try_into().expect("granule")),
            1_000
        );
    }
}
