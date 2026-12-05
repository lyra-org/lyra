// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! MPEG-2 transport streams of one audio stream (ISO/IEC 13818-1), as HLS segments hold them:
//! each segment begins with the program's tables and a PES packet, so that a client can start
//! at any segment.
//!
//! The muxing is written here, as an HLS audio rendition needs little of the format: one
//! program of one elementary stream, its PES packets of whole frames, timed by their PTS.

use super::crc32_from;

const PACKET_LEN: usize = 188;
const PMT_PID: u16 = 0x1000;
const AUDIO_PID: u16 = 0x0100;
const PROGRAM_NUMBER: u16 = 1;
/// The 90 kHz clock's time of the first sample: 1.4 s, as other muxers start, leaving the
/// PCR room to precede it.
const FIRST_PTS: u64 = 126_000;
/// How far the PCR runs ahead of the PTS of the packet it is sent with.
const PCR_LEAD: u64 = 63_000;
/// The payload a PES packet gathers frames up to.
const PES_PAYLOAD: usize = 2_930;
const STREAM_ID_AUDIO: u8 = 0xc0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StreamType {
    /// MPEG-1 audio (ISO/IEC 11172-3), as MP3 at 32, 44.1 and 48 kHz.
    Mpeg1Audio = 0x03,
    /// MPEG-2 audio (ISO/IEC 13818-3), as MP3 at the lower rates.
    Mpeg2Audio = 0x04,
    /// AAC in ADTS (ISO/IEC 13818-7).
    AdtsAac = 0x0f,
}

/// Packs frames into a transport stream, in segments.
pub(crate) struct TsMuxer {
    stream_type: StreamType,
    sample_rate: u32,
    pat_cc: u8,
    pmt_cc: u8,
    audio_cc: u8,
    /// The frames of the PES packet being gathered, and the sample its first starts at.
    pes: Vec<u8>,
    pes_start: Option<u64>,
}

impl TsMuxer {
    pub(crate) fn new(stream_type: StreamType, sample_rate: u32) -> Self {
        Self {
            stream_type,
            sample_rate,
            pat_cc: 0,
            pmt_cc: 0,
            audio_cc: 0,
            pes: Vec::new(),
            pes_start: None,
        }
    }

    /// Begins a segment: the program's tables.
    pub(crate) fn start_segment(&mut self, out: &mut Vec<u8>) {
        let pat = pat_section();
        section_packet(0, &mut self.pat_cc, &pat, out);
        let pmt = pmt_section(self.stream_type);
        section_packet(PMT_PID, &mut self.pmt_cc, &pmt, out);
    }

    /// Adds a frame that starts at sample `start` of the stream.
    pub(crate) fn frame(&mut self, frame: &[u8], start: u64, out: &mut Vec<u8>) {
        if self.pes_start.is_none() {
            self.pes_start = Some(start);
        }
        self.pes.extend_from_slice(frame);
        if self.pes.len() >= PES_PAYLOAD {
            self.flush(out);
        }
    }

    /// Ends the PES packet being gathered, as a segment ends.
    pub(crate) fn flush(&mut self, out: &mut Vec<u8>) {
        let Some(start) = self.pes_start.take() else {
            return;
        };
        let pts = FIRST_PTS + start * 90_000 / u64::from(self.sample_rate);
        let pes = pes_packet(&self.pes, pts);
        self.pes.clear();
        let pcr = pts.saturating_sub(PCR_LEAD);
        let mut rest = pes.as_slice();
        let mut first = true;
        while !rest.is_empty() {
            let packet_start = out.len();
            out.push(0x47);
            let pusi = if first { 0x40 } else { 0x00 };
            out.extend_from_slice(&[pusi | (AUDIO_PID >> 8) as u8, AUDIO_PID as u8]);
            let control_at = out.len();
            out.push(0);
            // The adaptation field: the PCR and a random access mark on a PES packet's first
            // TS packet, and stuffing where the payload doesn't fill the last.
            let mut field = Vec::new();
            if first {
                field.push(0x50);
                field.extend_from_slice(&pcr_bytes(pcr));
            }
            let room = PACKET_LEN - 4 - if field.is_empty() { 0 } else { 1 + field.len() };
            if rest.len() < room {
                let stuffing = room - rest.len();
                if field.is_empty() {
                    // A field of its length byte alone takes 1 byte, with its flags 2.
                    match stuffing {
                        1 => {}
                        n => {
                            field.push(0x00);
                            field.resize(n - 1, 0xff);
                        }
                    }
                    out.push(field.len() as u8);
                } else {
                    field.resize(field.len() + stuffing, 0xff);
                    out.push(field.len() as u8);
                }
                out.extend_from_slice(&field);
            } else if !field.is_empty() {
                out.push(field.len() as u8);
                out.extend_from_slice(&field);
            }
            let has_field = out.len() > control_at + 1;
            out[control_at] = if has_field { 0x30 } else { 0x10 } | (self.audio_cc & 0x0f);
            self.audio_cc = self.audio_cc.wrapping_add(1);
            let take = (PACKET_LEN - (out.len() - packet_start)).min(rest.len());
            out.extend_from_slice(&rest[..take]);
            rest = &rest[take..];
            debug_assert_eq!(out.len() - packet_start, PACKET_LEN);
            first = false;
        }
    }
}

fn pcr_bytes(pcr: u64) -> [u8; 6] {
    let base = pcr & 0x1_ffff_ffff;
    [
        (base >> 25) as u8,
        (base >> 17) as u8,
        (base >> 9) as u8,
        (base >> 1) as u8,
        ((base & 1) << 7) as u8 | 0x7e,
        0x00,
    ]
}

/// A PES packet of `payload`, presented at `pts`.
fn pes_packet(payload: &[u8], pts: u64) -> Vec<u8> {
    let mut pes = Vec::with_capacity(14 + payload.len());
    pes.extend_from_slice(&[0x00, 0x00, 0x01, STREAM_ID_AUDIO]);
    let length = 3 + 5 + payload.len();
    // A length past the field's reach is given as 0, unbounded, as for video.
    let length = u16::try_from(length).unwrap_or(0);
    pes.extend_from_slice(&length.to_be_bytes());
    pes.extend_from_slice(&[0x80, 0x80, 0x05]);
    pes.extend_from_slice(&timestamp(0x2, pts));
    pes.extend_from_slice(payload);
    pes
}

/// A PTS or DTS field: its 4-bit prefix and 33 bits of the 90 kHz clock, with marker bits.
fn timestamp(prefix: u8, ts: u64) -> [u8; 5] {
    let ts = ts & 0x1_ffff_ffff;
    [
        (prefix << 4) | (((ts >> 30) as u8 & 0x07) << 1) | 1,
        (ts >> 22) as u8,
        (((ts >> 15) as u8) << 1) | 1,
        (ts >> 7) as u8,
        ((ts as u8) << 1) | 1,
    ]
}

/// A section in one TS packet, stuffed to its end.
fn section_packet(pid: u16, cc: &mut u8, section: &[u8], out: &mut Vec<u8>) {
    let start = out.len();
    out.extend_from_slice(&[
        0x47,
        0x40 | (pid >> 8) as u8,
        pid as u8,
        0x10 | (*cc & 0x0f),
        0x00,
    ]);
    *cc = cc.wrapping_add(1);
    out.extend_from_slice(section);
    out.resize(start + PACKET_LEN, 0xff);
}

/// A section of `table_id` with the long syntax: `id`, version 0, current, of `body`, with
/// its CRC.
fn long_section(table_id: u8, id: u16, body: &[u8]) -> Vec<u8> {
    let length = 5 + body.len() + 4;
    let mut section = Vec::with_capacity(3 + length);
    section.push(table_id);
    section.extend_from_slice(&(0xb000 | length as u16).to_be_bytes());
    section.extend_from_slice(&id.to_be_bytes());
    section.extend_from_slice(&[0xc1, 0x00, 0x00]);
    section.extend_from_slice(body);
    let crc = crc32_from(0xffff_ffff, &section);
    section.extend_from_slice(&crc.to_be_bytes());
    section
}

fn pat_section() -> Vec<u8> {
    let mut body = Vec::with_capacity(4);
    body.extend_from_slice(&PROGRAM_NUMBER.to_be_bytes());
    body.extend_from_slice(&(0xe000 | PMT_PID).to_be_bytes());
    long_section(0x00, 1, &body)
}

fn pmt_section(stream_type: StreamType) -> Vec<u8> {
    let mut body = Vec::with_capacity(9);
    body.extend_from_slice(&(0xe000 | AUDIO_PID).to_be_bytes());
    body.extend_from_slice(&0xf000u16.to_be_bytes());
    body.push(stream_type as u8);
    body.extend_from_slice(&(0xe000 | AUDIO_PID).to_be_bytes());
    body.extend_from_slice(&0xf000u16.to_be_bytes());
    long_section(0x02, PROGRAM_NUMBER, &body)
}

/// An ADTS header for a raw AAC frame of `payload_len` bytes (ISO/IEC 13818-7, clause 6.2),
/// of the object type, rate index and channel configuration an AudioSpecificConfig gives.
pub(crate) struct AdtsHeader {
    profile: u8,
    rate_index: u8,
    channel_config: u8,
}

impl AdtsHeader {
    /// From an AudioSpecificConfig's first fields: AAC Main, LC, SSR or LTP, at a rate the
    /// rate table holds, of a channel configuration ADTS can give.
    pub(crate) fn from_audio_specific_config(asc: &[u8]) -> Option<Self> {
        let [first, second, ..] = *asc else {
            return None;
        };
        let object_type = first >> 3;
        let rate_index = ((first & 0x07) << 1) | (second >> 7);
        let channel_config = (second >> 3) & 0x0f;
        if !(1..=4).contains(&object_type) || rate_index > 12 || !(1..=7).contains(&channel_config)
        {
            return None;
        }
        Some(Self {
            profile: object_type - 1,
            rate_index,
            channel_config,
        })
    }

    /// For AAC LC at `sample_rate`, of `channels` in their default configuration.
    pub(crate) fn lc(sample_rate: u32, channels: usize) -> Option<Self> {
        const RATES: [u32; 13] = [
            96_000, 88_200, 64_000, 48_000, 44_100, 32_000, 24_000, 22_050, 16_000, 12_000, 11_025,
            8_000, 7_350,
        ];
        let rate_index = RATES.iter().position(|&rate| rate == sample_rate)? as u8;
        let channel_config = match channels {
            1..=6 => channels as u8,
            8 => 7,
            _ => return None,
        };
        Some(Self {
            profile: 1,
            rate_index,
            channel_config,
        })
    }

    pub(crate) fn write(&self, payload_len: usize, out: &mut Vec<u8>) {
        let frame_len = payload_len + 7;
        out.extend_from_slice(&[
            0xff,
            0xf1,
            (self.profile << 6) | (self.rate_index << 2) | (self.channel_config >> 2),
            ((self.channel_config & 0x03) << 6) | ((frame_len >> 11) as u8 & 0x03),
            (frame_len >> 3) as u8,
            ((frame_len as u8 & 0x07) << 5) | 0x1f,
            0xfc,
        ]);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tables_check_with_the_mpeg_crc() {
        let pat = pat_section();
        assert_eq!(
            crc32_from(0xffff_ffff, &pat),
            0,
            "a section's CRC zeroes the register"
        );
        let pmt = pmt_section(StreamType::AdtsAac);
        assert_eq!(crc32_from(0xffff_ffff, &pmt), 0);
    }

    #[test]
    fn packets_are_whole() {
        let mut muxer = TsMuxer::new(StreamType::AdtsAac, 48_000);
        let mut out = Vec::new();
        muxer.start_segment(&mut out);
        for (index, len) in [7usize, 183, 184, 400, 3_000].into_iter().enumerate() {
            muxer.frame(&vec![0xaa; len], index as u64 * 1024, &mut out);
            muxer.flush(&mut out);
        }
        assert_eq!(out.len() % PACKET_LEN, 0);
        assert!(out.chunks(PACKET_LEN).all(|packet| packet[0] == 0x47));
    }

    #[test]
    fn timestamps_keep_their_markers() {
        assert_eq!(timestamp(0x2, FIRST_PTS), [0x21, 0x00, 0x07, 0xd8, 0x61]);
    }

    #[test]
    fn adts_headers_follow_the_config() {
        let header = AdtsHeader::from_audio_specific_config(&[0x12, 0x10]).expect("LC");
        let mut out = Vec::new();
        header.write(100, &mut out);
        assert_eq!(out, [0xff, 0xf1, 0x50, 0x80, 0x0d, 0x7f, 0xfc]);
    }
}
