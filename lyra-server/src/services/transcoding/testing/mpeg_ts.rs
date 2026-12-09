// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! MPEG-TS, which Symphonia doesn't read, unwrapped to the audio stream of its first program.

const PACKET: usize = 188;
const SYNC: u8 = 0x47;
const PAT_PID: u16 = 0;

/// What the audio stream holds, by its PMT stream type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Stream {
    /// AAC in ADTS frames.
    Adts,
    /// MPEG audio frames.
    Mpeg,
}

/// The audio stream of `ts`'s first program, its PES payloads joined.
pub(super) fn unwrap(ts: &[u8]) -> (Stream, Vec<u8>) {
    assert_eq!(ts.len() % PACKET, 0, "MPEG-TS of whole packets");
    let mut pmt_pid = None;
    let mut audio: Option<(u16, Stream)> = None;
    let mut payload = Vec::new();
    for packet in ts.as_chunks::<PACKET>().0 {
        assert_eq!(packet[0], SYNC, "an MPEG-TS sync byte");
        let start = packet[1] & 0x40 != 0;
        let pid = u16::from_be_bytes([packet[1] & 0x1f, packet[2]]);
        let control = packet[3] >> 4 & 0b11;
        if control & 0b01 == 0 {
            continue;
        }
        let data = if control & 0b10 != 0 {
            &packet[5 + usize::from(packet[4])..]
        } else {
            &packet[4..]
        };
        if pid == PAT_PID && start {
            let section = section(data);
            // Program number and PID pairs, the first a program's past the network PID.
            pmt_pid = section[8..]
                .as_chunks::<4>()
                .0
                .iter()
                .find(|entry| u16::from_be_bytes([entry[0], entry[1]]) != 0)
                .map(|entry| u16::from_be_bytes([entry[2] & 0x1f, entry[3]]));
        } else if Some(pid) == pmt_pid && start && audio.is_none() {
            let section = section(data);
            let info_length = usize::from(u16::from_be_bytes([section[10] & 0x0f, section[11]]));
            let mut streams = &section[12 + info_length..];
            while streams.len() >= 5 {
                let stream_pid = u16::from_be_bytes([streams[1] & 0x1f, streams[2]]);
                let stream = match streams[0] {
                    0x0f => Some(Stream::Adts),
                    0x03 | 0x04 => Some(Stream::Mpeg),
                    _ => None,
                };
                if let Some(stream) = stream {
                    audio = Some((stream_pid, stream));
                    break;
                }
                let es_info_length =
                    usize::from(u16::from_be_bytes([streams[3] & 0x0f, streams[4]]));
                streams = &streams[5 + es_info_length..];
            }
        } else if audio.is_some_and(|(audio_pid, _)| audio_pid == pid) {
            if start {
                assert_eq!(&data[..3], [0, 0, 1], "a PES start code");
                payload.extend_from_slice(&data[9 + usize::from(data[8])..]);
            } else {
                payload.extend_from_slice(data);
            }
        }
    }
    let (_, stream) = audio.expect("MPEG-TS with an audio stream");
    (stream, payload)
}

/// The section a PSI packet's payload starts, from its table id to before its CRC.
fn section(data: &[u8]) -> &[u8] {
    let section = &data[1 + usize::from(data[0])..];
    let length = usize::from(u16::from_be_bytes([section[1] & 0x0f, section[2]]));
    &section[..3 + length - 4]
}
