// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Bitstreams read and written most significant bit first, as the codecs' syntax gives their
//! fields.

/// Reads fields most significant bit first.
pub(crate) struct BitReader<'a> {
    bytes: &'a [u8],
    /// The bits read.
    at: usize,
}

impl<'a> BitReader<'a> {
    pub(crate) fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, at: 0 }
    }

    /// The bits read so far.
    pub(crate) fn position(&self) -> usize {
        self.at
    }

    /// The bits not yet read.
    pub(crate) fn left(&self) -> usize {
        8 * self.bytes.len() - self.at
    }

    /// The next `bits`, at most 32, or `None` where fewer are left.
    pub(crate) fn read(&mut self, bits: u32) -> Option<u32> {
        debug_assert!(bits <= 32);
        if bits as usize > self.left() {
            return None;
        }
        let mut value = 0u64;
        for _ in 0..bits {
            let bit = (self.bytes[self.at / 8] >> (7 - self.at % 8)) & 1;
            value = (value << 1) | u64::from(bit);
            self.at += 1;
        }
        Some(value as u32)
    }

    /// Skips to the next byte's start, if not at one.
    pub(crate) fn align(&mut self) {
        self.at = self.at.next_multiple_of(8);
    }
}

/// Writes fields most significant bit first.
#[derive(Default)]
pub(crate) struct BitWriter {
    bytes: Vec<u8>,
    /// The bits written.
    len: usize,
}

impl BitWriter {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Writes the low `bits` of `value`, at most 64.
    pub(crate) fn put(&mut self, value: u64, bits: u32) {
        debug_assert!(bits <= 64);
        for shift in (0..bits).rev() {
            if self.len.is_multiple_of(8) {
                self.bytes.push(0);
            }
            let bit = ((value >> shift) & 1) as u8;
            let last = self.bytes.len() - 1;
            self.bytes[last] |= bit << (7 - self.len % 8);
            self.len += 1;
        }
    }

    /// Writes `bits` zeros.
    pub(crate) fn zeros(&mut self, bits: usize) {
        self.len += bits;
        self.bytes.resize(self.len.div_ceil(8), 0);
    }

    /// Writes the first `bits` of `bytes`, as they are.
    pub(crate) fn put_bits(&mut self, bytes: &[u8], bits: usize) {
        let mut reader = BitReader::new(bytes);
        let mut left = bits;
        while left > 0 {
            let chunk = left.min(32) as u32;
            let value = reader.read(chunk).expect("bits within the bytes");
            self.put(u64::from(value), chunk);
            left -= chunk as usize;
        }
    }

    /// Pads with zeros to the next byte's start, if not at one.
    pub(crate) fn align(&mut self) {
        self.len = self.len.next_multiple_of(8);
    }

    /// The bytes written, the last padded with zeros.
    pub(crate) fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub(crate) fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fields_read_as_they_are_written() {
        let mut writer = BitWriter::new();
        writer.put(0b101, 3);
        writer.put(0xabcd, 16);
        writer.put(u64::from(u32::MAX), 32);
        writer.align();
        writer.put(1, 1);
        let bytes = writer.into_bytes();
        let mut reader = BitReader::new(&bytes);
        assert_eq!(reader.read(3), Some(0b101));
        assert_eq!(reader.read(16), Some(0xabcd));
        assert_eq!(reader.read(32), Some(u32::MAX));
        reader.align();
        assert_eq!(reader.position(), 56);
        assert_eq!(reader.read(1), Some(1));
        assert_eq!(reader.read(8), None);
    }

    #[test]
    fn zeros_run_on_from_any_bit() {
        let mut writer = BitWriter::new();
        writer.put(1, 1);
        writer.zeros(9);
        writer.put(1, 1);
        writer.zeros(5);
        writer.put(0xff, 8);
        assert_eq!(writer.into_bytes(), [0x80, 0x20, 0xff]);
    }
}
