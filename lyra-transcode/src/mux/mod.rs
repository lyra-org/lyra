// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! The containers, each written from samples through its encoder.

pub(crate) mod hls;
pub(crate) mod mp4;
pub(crate) mod ogg;
pub(crate) mod pcm;
pub(crate) mod raw;
pub(crate) mod ts;

use crate::Result;

/// Encodes and writes audio, interleaved in its encoder's channel order and at its rate.
pub(crate) trait AudioWriter: Send {
    fn write(&mut self, pcm: &[f32]) -> Result<()>;
    fn finish(self: Box<Self>) -> Result<()>;
}

/// The CRC of Ogg pages and MPEG-2 sections: polynomial 0x04c11db7, unreflected, from `init`.
pub(crate) fn crc32_from(init: u32, bytes: &[u8]) -> u32 {
    let mut crc = init;
    for &byte in bytes {
        crc ^= u32::from(byte) << 24;
        for _ in 0..8 {
            crc = if crc & 0x8000_0000 != 0 {
                (crc << 1) ^ 0x04c1_1db7
            } else {
                crc << 1
            };
        }
    }
    crc
}
