// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Native FLAC seek points (RFC 9639, section 8.5). The offsets count only audio
//! bytes, so adding tags before the first frame leaves them valid.

const POINT_BYTES: usize = 18;
const MAX_POINTS: u64 = 8192;
const UNKNOWN_LENGTH_POINTS: u64 = 360;

pub(super) struct SeekTable {
    interval: u64,
    sample: u64,
    offset: u64,
    slots: usize,
    points: Vec<[u8; POINT_BYTES]>,
}

impl SeekTable {
    pub(super) fn new(rate: u32, expected: Option<u64>) -> Self {
        let interval = u64::from(rate) * 10;
        let slots = expected
            .map_or(UNKNOWN_LENGTH_POINTS, |samples| samples.div_ceil(interval))
            .clamp(2, MAX_POINTS) as usize;
        Self {
            interval,
            sample: 0,
            offset: 0,
            slots,
            points: Vec::with_capacity(slots),
        }
    }

    /// Index the first frame at or after each interval. If the length was
    /// underestimated, double the spacing without moving the audio.
    pub(super) fn frame(&mut self, bytes: usize, samples: u16) {
        if self.points.len() == self.slots && self.sample >= self.slots as u64 * self.interval {
            for i in 1..self.slots.div_ceil(2) {
                self.points[i] = self.points[2 * i];
            }
            self.points.truncate(self.slots.div_ceil(2));
            self.interval *= 2;
        }
        if self.sample >= self.points.len() as u64 * self.interval {
            let mut point = [0; POINT_BYTES];
            point[..8].copy_from_slice(&self.sample.to_be_bytes());
            point[8..16].copy_from_slice(&self.offset.to_be_bytes());
            point[16..].copy_from_slice(&samples.to_be_bytes());
            self.points.push(point);
        }
        self.sample += u64::from(samples);
        self.offset += bytes as u64;
    }

    /// The last metadata block. Unused slots follow the real points and have
    /// the all-ones sample number reserved for placeholders.
    pub(super) fn block(&self) -> Vec<u8> {
        let size = self.slots * POINT_BYTES;
        let mut block = Vec::with_capacity(4 + size);
        block.push(0x83);
        block.extend_from_slice(&(size as u32).to_be_bytes()[1..]);
        block.extend_from_slice(self.points.as_flattened());
        for _ in self.points.len()..self.slots {
            block.extend_from_slice(&u64::MAX.to_be_bytes());
            block.extend_from_slice(&[0; 10]);
        }
        block
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_underestimated_length_widens_the_spacing_in_place() {
        let mut table = SeekTable::new(8_000, Some(240_000));
        let size = table.block().len();
        for _ in 0..81 {
            table.frame(100, 8_000);
        }
        let block = table.block();
        assert_eq!(block.len(), size);
        assert_eq!(&block[..4], &[0x83, 0, 0, 54]);
        for (point, second) in block[4..].as_chunks::<18>().0.iter().zip([0u64, 40, 80]) {
            assert_eq!(&point[..8], &(second * 8_000).to_be_bytes());
            assert_eq!(&point[8..16], &(second * 100).to_be_bytes());
        }
    }

    #[test]
    fn variable_blocks_and_an_unknown_length_leave_placeholders_last() {
        let mut table = SeekTable::new(8_000, None);
        table.frame(170, 50_000);
        table.frame(110, 30_000);
        table.frame(31, 27);
        let block = table.block();
        assert_eq!(&block[22..30], &80_000u64.to_be_bytes());
        assert_eq!(&block[30..38], &280u64.to_be_bytes());
        assert_eq!(&block[38..40], &27u16.to_be_bytes());
        assert!(
            block[40..]
                .as_chunks::<18>()
                .0
                .iter()
                .all(|point| point[..8] == [0xff; 8])
        );
    }
}
