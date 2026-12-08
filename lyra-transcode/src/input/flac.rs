// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! FLAC frames as a reader finds them (RFC 9639, section 9.1): their headers, and the CRCs
//! that tell a frame damaged.

/// The bytes of `frame`'s header before what its block size and sample rate codes add: the
/// sync code, the codes and the coded number, of as many bytes as its first begins with ones,
/// or one.
fn fixed_header_bytes(frame: &[u8]) -> Option<usize> {
    if frame.len() < 5 || frame[0] != 0xff || frame[1] & 0xfe != 0xf8 {
        return None;
    }
    match frame[4].leading_ones() {
        0 => Some(5),
        ones @ 2..=7 => Some(4 + ones as usize),
        _ => None,
    }
}

/// The bytes of `frame`'s header, its CRC-8 included, where they're whole.
fn header_bytes(frame: &[u8]) -> Option<usize> {
    let block_bytes = match frame.get(2)? >> 4 {
        6 => 1,
        7 => 2,
        _ => 0,
    };
    let rate_bytes = match frame[2] & 0x0f {
        12 => 1,
        13 | 14 => 2,
        _ => 0,
    };
    let bytes = fixed_header_bytes(frame)? + block_bytes + rate_bytes + 1;
    (bytes <= frame.len()).then_some(bytes)
}

/// The samples `frame` holds, as its header's block size code gives them.
pub(crate) fn block_size(frame: &[u8]) -> Option<u32> {
    let code = frame.get(2)? >> 4;
    let uncommon = fixed_header_bytes(frame)?;
    match code {
        1 => Some(192),
        2..=5 => Some(144 << code),
        6 => frame.get(uncommon).map(|&size| u32::from(size) + 1),
        7 => frame
            .get(uncommon..uncommon + 2)
            .map(|size| u32::from(u16::from_be_bytes([size[0], size[1]])) + 1),
        8..=15 => Some(1 << code),
        _ => None,
    }
}

/// Whether `frame` is whole and passes its CRCs: its header's CRC-8 and the frame's CRC-16.
pub(crate) fn intact(frame: &[u8]) -> bool {
    let Some(header) = header_bytes(frame) else {
        return false;
    };
    let Some((body, footer)) = frame.split_last_chunk::<2>() else {
        return false;
    };
    header + 2 <= frame.len()
        && crc8(&frame[..header - 1]) == frame[header - 1]
        && crc16(body) == u16::from_be_bytes(*footer)
}

/// A frame header's CRC-8: polynomial 0x07, from 0.
pub(crate) fn crc8(bytes: &[u8]) -> u8 {
    let mut crc = 0u8;
    for &byte in bytes {
        crc ^= byte;
        for _ in 0..8 {
            crc = if crc & 0x80 != 0 {
                (crc << 1) ^ 0x07
            } else {
                crc << 1
            };
        }
    }
    crc
}

/// A frame's CRC-16: polynomial 0x8005, from 0.
pub(crate) fn crc16(bytes: &[u8]) -> u16 {
    let mut crc = 0u16;
    for &byte in bytes {
        crc ^= u16::from(byte) << 8;
        for _ in 0..8 {
            crc = if crc & 0x8000 != 0 {
                (crc << 1) ^ 0x8005
            } else {
                crc << 1
            };
        }
    }
    crc
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_crcs_check_their_data() {
        // RFC 9639's example frame header, of 4,096 samples of 44.1 kHz stereo, 16 bits.
        assert_eq!(crc8(&[0xff, 0xf8, 0x69, 0x18, 0x00, 0x00]), 0xbf);
        assert_eq!(crc16(b"123456789"), 0xfee8);
    }

    #[test]
    fn frames_give_their_block_size_in_a_code_or_after_their_number() {
        assert_eq!(block_size(&[0xff, 0xf8, 0x19, 0x18, 0x00]), Some(192));
        assert_eq!(block_size(&[0xff, 0xf8, 0x59, 0x18, 0x00]), Some(4_608));
        assert_eq!(block_size(&[0xff, 0xf8, 0xc9, 0x18, 0x00]), Some(4_096));
        assert_eq!(block_size(&[0xff, 0xf8, 0xf9, 0x18, 0x00]), Some(32_768));
        assert_eq!(block_size(&[0xff, 0xf8, 0x69, 0x18, 0x00, 0x0f]), Some(16));
        assert_eq!(
            block_size(&[0xff, 0xf9, 0x79, 0x18, 0xc2, 0x80, 0x0f, 0x9e]),
            Some(3_999)
        );
        assert_eq!(block_size(&[0xff, 0xf8, 0x79, 0x18, 0x00, 0x0f]), None);
    }
}
