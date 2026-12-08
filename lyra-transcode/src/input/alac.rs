// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! ALAC frames as a reader finds them: the samples a frame's header gives.

use crate::{
    Error,
    Result,
};

/// The samples an ALAC frame's header gives, where its first element is of audio, a single
/// channel, a channel pair or a low-frequency channel: `Some` of the count after its
/// partial-frame flag, where set, as for a stream's last frame, and `Some(None)` where clear,
/// for a frame of the stream's frame length. `None` for a frame of another first element.
/// Fails where the header is cut short.
pub(crate) fn frame_samples(frame: &[u8]) -> Result<Option<Option<u32>>> {
    let truncated = || Error::Decode(format!("an ALAC frame of {} bytes", frame.len()));
    // The element's tag, u(3), its instance tag, u(4), 12 unused bits, then the flag, the
    // shift, u(2), the escape flag, and where flagged the count, u(32): 55 bits in all.
    let Some(&first) = frame.first() else {
        return Err(truncated());
    };
    if !matches!(first >> 5, 0 | 1 | 3) {
        return Ok(None);
    }
    let mut bits = [0; 8];
    let head = frame.len().min(7);
    bits[..head].copy_from_slice(&frame[..head]);
    let bits = u64::from_be_bytes(bits);
    match (frame.len(), bits >> 44 & 1) {
        (..3, _) => Err(truncated()),
        (_, 0) => Ok(Some(None)),
        (..7, _) => Err(truncated()),
        _ => Ok(Some(Some((bits >> 9) as u32))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The first 8 bytes of a frame whose first element is of `tag` and gives `count`, if any.
    fn frame(tag: u64, count: Option<u32>) -> [u8; 8] {
        let flagged = count.map_or(0, |count| 1 << 44 | u64::from(count) << 9);
        (tag << 61 | flagged).to_be_bytes()
    }

    #[test]
    fn a_frame_gives_its_samples_after_its_flag_or_none_without_it() {
        let samples = |frame: &[u8]| frame_samples(frame).expect("whole");
        assert_eq!(samples(&frame(0, Some(4_097))), Some(Some(4_097)));
        assert_eq!(samples(&frame(1, Some(1))), Some(Some(1)));
        assert_eq!(samples(&frame(3, Some(u32::MAX))), Some(Some(u32::MAX)));
        assert_eq!(samples(&frame(0, None)), Some(None));
        assert_eq!(samples(&frame(0, None)[..3]), Some(None));
        // A data stream element.
        assert_eq!(samples(&frame(4, Some(4_097))), None);
    }

    #[test]
    fn a_header_cut_short_fails() {
        assert!(frame_samples(&[]).is_err());
        assert!(frame_samples(&frame(0, None)[..2]).is_err());
        assert!(frame_samples(&frame(0, Some(4_097))[..6]).is_err());
    }
}
