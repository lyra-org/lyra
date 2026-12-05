// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use super::to_int;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Endian {
    Little,
    Big,
}

/// Appends `pcm` as signed integers of `bits`, 16 or 24, in `endian` byte order.
pub(crate) fn write(pcm: &[f32], bits: u32, endian: Endian, out: &mut Vec<u8>) {
    let bytes = (bits / 8) as usize;
    out.reserve(pcm.len() * bytes);
    for &sample in pcm {
        let value = to_int(sample, bits).to_le_bytes();
        match endian {
            Endian::Little => out.extend_from_slice(&value[..bytes]),
            Endian::Big => out.extend(value[..bytes].iter().rev()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn samples_pack_in_their_byte_order() {
        let mut out = Vec::new();
        write(&[0.5, -1.0], 16, Endian::Little, &mut out);
        assert_eq!(out, [0x00, 0x40, 0x00, 0x80]);
        out.clear();
        write(&[0.5], 24, Endian::Big, &mut out);
        assert_eq!(out, [0x40, 0x00, 0x00]);
    }
}
