// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Silent ALAC frames, written bit by bit as Apple's encoder writes a frame it leaves
//! uncompressed: its samples as they are, which decoders read whatever Rice parameters the
//! stream's cookie gives, so that they describe any stream of 1 to 8 channels of 16, 20, 24 or
//! 32 bits.

use super::Refused;
use crate::bits::BitWriter;

/// The elements of a frame, which Apple's encoder writes by the frame's channels: a single
/// channel, an LFE channel among them, or a pair.
#[derive(Clone, Copy)]
enum Element {
    Single = 0,
    Pair = 1,
}

/// The element that ends a frame.
const END: u64 = 7;

/// The longest frame a decoder takes: Symphonia's, and four times the longest Apple's encoder
/// writes.
const MAX_FRAME_LENGTH: u32 = 65_536;

/// The elements of a frame of 1 to 8 channels, in their order in the frame.
const ELEMENTS: [&[Element]; 8] = {
    use Element::{
        Pair,
        Single,
    };
    [
        &[Single],
        &[Pair],
        &[Single, Pair],
        &[Single, Pair, Single],
        &[Single, Pair, Pair],
        &[Single, Pair, Pair, Single],
        &[Single, Pair, Pair, Single, Single],
        &[Single, Pair, Pair, Pair, Single],
    ]
};

pub(crate) struct AlacSilence {
    frame_length: u32,
    bits: u8,
    channels: u8,
    /// A frame of the frame length, as each but the stream's last is.
    whole: Vec<u8>,
}

impl AlacSilence {
    /// For the stream whose magic cookie is `cookie`, as its container gives it.
    pub(crate) fn new(cookie: &[u8]) -> std::result::Result<Self, Refused> {
        // Some containers keep the cookie behind the headers of a format atom and an 'alac'
        // atom, as the earliest encoders wrote it.
        let cookie = match cookie {
            [_, _, _, _, b'f', b'r', b'm', b'a', rest @ ..] => rest.get(4..).unwrap_or_default(),
            cookie => cookie,
        };
        let cookie = match cookie {
            [_, _, _, _, b'a', b'l', b'a', b'c', rest @ ..] => rest.get(4..).unwrap_or_default(),
            cookie => cookie,
        };
        let config = cookie
            .get(..24)
            .ok_or_else(|| "ALAC without its magic cookie".to_string())?;
        let frame_length = u32::from_be_bytes([config[0], config[1], config[2], config[3]]);
        let (bits, channels) = (config[5], config[9]);
        if !(1..=MAX_FRAME_LENGTH).contains(&frame_length)
            || !matches!(bits, 16 | 20 | 24 | 32)
            || !(1..=8).contains(&channels)
        {
            return Err(format!(
                "ALAC of {channels} channels of {bits} bits in frames of {frame_length}, which \
                 the format forbids"
            ));
        }
        let mut silence = Self {
            frame_length,
            bits,
            channels,
            whole: Vec::new(),
        };
        silence.whole = silence.write(frame_length);
        Ok(silence)
    }

    /// The samples of each frame but the stream's last: the cookie's frameLength.
    pub(crate) fn frame_length(&self) -> u32 {
        self.frame_length
    }

    /// The bytes of the longest frame of silence: one of the frame length, or one a sample
    /// short of it, which gives its length in 32 bits more.
    pub(crate) fn max_frame_bytes(&self) -> usize {
        let short = (self.frame_length > 1).then(|| self.write(self.frame_length - 1).len());
        self.whole.len().max(short.unwrap_or(0))
    }

    /// A frame of `len` silent samples, 1 to the frame length.
    pub(crate) fn frame(&self, len: u32) -> Vec<u8> {
        debug_assert!((1..=self.frame_length).contains(&len));
        if len == self.frame_length {
            self.whole.clone()
        } else {
            self.write(len)
        }
    }

    fn write(&self, len: u32) -> Vec<u8> {
        let partial = len < self.frame_length;
        let mut frame = BitWriter::new();
        let (mut singles, mut pairs) = (0, 0);
        for &element in ELEMENTS[usize::from(self.channels) - 1] {
            // Each kind of element numbered on its own, from 0.
            let instance = match element {
                Element::Single => &mut singles,
                Element::Pair => &mut pairs,
            };
            frame.put(element as u64, 3);
            frame.put(*instance, 4);
            *instance += 1;
            // 12 unused bits; the sample count's flag, the bytes shifted off, and the escape
            // flag, set: the samples follow uncompressed, interleaved in a pair. Decoders read
            // an uncompressed frame's samples whole whatever bytes it says are shifted off, as
            // Apple's resets them, but FFmpeg takes no pair of 32 bits but one that shifts off
            // a byte, which Apple's encoder never says of an uncompressed frame.
            let shifted = u64::from(self.bits == 32 && matches!(element, Element::Pair));
            frame.put(0, 12);
            frame.put(u64::from(partial), 1);
            frame.put(shifted, 2);
            frame.put(1, 1);
            if partial {
                frame.put(u64::from(len), 32);
            }
            let samples = len as usize * if let Element::Pair = element { 2 } else { 1 };
            frame.zeros(samples * usize::from(self.bits));
        }
        frame.put(END, 3);
        frame.align();
        frame.into_bytes()
    }
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    use alac_encoder::{
        AlacEncoder,
        FormatDescription,
    };
    use chelys::mp4;
    use symphonia::core::{
        audio::Channels,
        codecs::audio::{
            AudioCodecParameters,
            AudioDecoder,
            well_known::CODEC_ID_ALAC,
        },
        packet::Packet,
        units::{
            Duration,
            Timestamp,
        },
    };

    use super::*;
    use crate::job::tests::scratch;

    const RATE: u32 = 44_100;

    fn cookie(channels: u32, bits: u32, frame_length: u32) -> Vec<u8> {
        AlacEncoder::new(&FormatDescription::alac(
            f64::from(RATE),
            frame_length,
            channels,
            bits,
        ))
        .magic_cookie()
    }

    fn decoder(cookie: &[u8]) -> Box<dyn AudioDecoder> {
        let mut params = AudioCodecParameters::new();
        params
            .for_codec(CODEC_ID_ALAC)
            .with_extra_data(cookie.into())
            .with_sample_rate(RATE)
            .with_channels(Channels::Discrete(u16::from(cookie[9])));
        symphonia::default::get_codecs()
            .make_audio_decoder(&params, &Default::default())
            .expect("Symphonia's ALAC decoder")
    }

    /// Each packet as Symphonia decodes it, its samples interleaved, at 32 bits.
    fn symphonia_decodes(cookie: &[u8], packets: &[Vec<u8>]) -> Vec<Vec<i32>> {
        let mut decoder = decoder(cookie);
        packets
            .iter()
            .map(|packet| {
                let packet = Packet::new(0, Timestamp::new(0), Duration::new(0), packet.clone());
                let buffer = decoder
                    .decode(&packet)
                    .expect("Symphonia decodes the frame");
                let mut samples = Vec::new();
                buffer.copy_to_vec_interleaved::<i32>(&mut samples);
                samples
            })
            .collect()
    }

    /// The packets, each of its samples, as ffmpeg decodes them from an M4A file: interleaved,
    /// at 32 bits.
    fn ffmpeg_decodes(test: &str, cookie: &[u8], packets: &[(Vec<u8>, u32)]) -> Vec<i32> {
        let config = mp4::alac::Config::from_magic_cookie(cookie).expect("an ALAC configuration");
        let mut writer = mp4::Writer::new(config);
        for (packet, samples) in packets {
            writer
                .push_with_duration(packet, *samples)
                .expect("an ALAC packet");
        }
        let mut file = Vec::new();
        writer.finish(None, &mut file).expect("an M4A file");
        let path = scratch(test).join("silence.m4a");
        std::fs::write(&path, file).expect("the M4A file written");
        let output = Command::new("ffmpeg")
            .args(["-v", "error", "-i"])
            .arg(&path)
            .args(["-f", "s32le", "-"])
            .output()
            .expect("ffmpeg, which these tests need, on the PATH");
        let errors = String::from_utf8_lossy(&output.stderr);
        assert!(
            output.status.success() && errors.is_empty(),
            "ffmpeg decodes {test}: {errors}"
        );
        output
            .stdout
            .chunks_exact(4)
            .map(|sample| i32::from_le_bytes(sample.try_into().unwrap()))
            .collect()
    }

    /// Checks that whole and partial frames of silence for `cookie` decode to as many zeros as
    /// they stand for, with Symphonia and with ffmpeg.
    fn decodes_to_silence(test: &str, cookie: &[u8]) {
        symphonia_decodes_to_silence(test, cookie);
        ffmpeg_decodes_to_silence(test, cookie);
    }

    /// The frames of silence `decodes_to_silence` checks, and the samples each stands for.
    fn silent_frames(cookie: &[u8]) -> Vec<(Vec<u8>, u32)> {
        let silence = AlacSilence::new(cookie).expect("ALAC silence");
        let whole = silence.frame_length();
        [whole, 10, whole, 1, whole - 1]
            .into_iter()
            .map(|len| (silence.frame(len), len))
            .collect()
    }

    fn symphonia_decodes_to_silence(test: &str, cookie: &[u8]) {
        let channels = usize::from(cookie[9]);
        let packets = silent_frames(cookie);
        let frames = packets
            .iter()
            .map(|(packet, _)| packet.clone())
            .collect::<Vec<_>>();
        for (samples, (_, len)) in symphonia_decodes(cookie, &frames).iter().zip(&packets) {
            assert_eq!(samples.len(), *len as usize * channels, "{test}: Symphonia");
            assert!(
                samples.iter().all(|&sample| sample == 0),
                "{test}: Symphonia"
            );
        }
    }

    fn ffmpeg_decodes_to_silence(test: &str, cookie: &[u8]) {
        let channels = usize::from(cookie[9]);
        let packets = silent_frames(cookie);
        let samples = ffmpeg_decodes(test, cookie, &packets);
        let total = packets.iter().map(|(_, len)| *len as usize).sum::<usize>();
        assert_eq!(samples.len(), total * channels, "{test}: ffmpeg");
        assert!(samples.iter().all(|&sample| sample == 0), "{test}: ffmpeg");
    }

    #[test]
    fn alac_silence_decodes_to_silence_whatever_the_rice_parameters() {
        let mut stream = cookie(2, 16, 4_096);
        // pb, mb and kb, which the encoder sets to 40, 10 and 14.
        stream[6..9].copy_from_slice(&[20, 12, 10]);
        decodes_to_silence("alac-silence-rice", &stream);
    }

    #[test]
    fn alac_silence_decodes_to_silence_at_each_bit_depth() {
        for bits in [16, 20, 24] {
            decodes_to_silence(
                &format!("alac-silence-{bits}-bits"),
                &cookie(2, bits, 4_096),
            );
        }
        decodes_to_silence("alac-silence-32-bits-mono", &cookie(1, 32, 4_096));
    }

    /// FFmpeg refuses uncompressed pairs of 32 bits, Apple's encoder's included, unless the
    /// frame says a byte is shifted off.
    #[test]
    fn alac_silence_decodes_to_silence_in_32_bit_pairs() {
        for channels in [2, 6] {
            decodes_to_silence(
                &format!("alac-silence-32-bits-{channels}-channels"),
                &cookie(channels, 32, 4_096),
            );
        }
    }

    #[test]
    fn alac_silence_decodes_to_silence_in_each_layout() {
        for channels in 1..=8 {
            decodes_to_silence(
                &format!("alac-silence-{channels}-channels"),
                &cookie(channels, 24, 1_152),
            );
        }
    }

    #[test]
    fn alac_silence_takes_the_cookie_behind_its_atom_headers() {
        let bare = cookie(6, 16, 4_096);
        let alac_atom = [&[0, 0, 0, 36][..], b"alac", &[0; 4], &bare[..24]].concat();
        let in_atoms = [
            &[0, 0, 0, 12][..],
            b"frma",
            b"alac",
            &alac_atom,
            &[0, 0, 0, 8, 0, 0, 0, 0],
        ]
        .concat();
        let silence = AlacSilence::new(&bare).expect("ALAC silence");
        for wrapped in [&alac_atom, &in_atoms] {
            let behind = AlacSilence::new(wrapped).expect("ALAC silence behind atom headers");
            assert_eq!(behind.frame_length(), 4_096);
            assert_eq!(behind.frame(4_096), silence.frame(4_096));
            assert_eq!(behind.frame(10), silence.frame(10));
        }
    }

    #[test]
    fn alac_silence_refuses_what_the_format_forbids() {
        let stream = cookie(2, 16, 4_096);
        let with = |at: usize, value: u8| {
            let mut cookie = stream.clone();
            cookie[at] = value;
            cookie
        };
        let no_frames = [&[0; 4][..], &stream[4..]].concat();
        let too_long = [&65_537_u32.to_be_bytes()[..], &stream[4..]].concat();
        for cookie in [
            with(9, 0),
            with(9, 9),
            with(5, 12),
            no_frames,
            too_long,
            stream[..20].to_vec(),
        ] {
            assert!(AlacSilence::new(&cookie).is_err());
        }
    }

    #[test]
    fn alac_silence_between_frames_leaves_them_as_they_were() {
        let (channels, frame_length) = (2, 4_096);
        let mut noise = 0x2545_f491_u32;
        let audio = (0..3)
            .map(|frame| {
                (0..frame_length as usize * channels as usize)
                    .map(|index| {
                        noise ^= noise << 13;
                        noise ^= noise >> 17;
                        noise ^= noise << 5;
                        let tone = (index as f64 / 40.0 + f64::from(frame)).sin() * 12_000.0;
                        tone as i32 + (noise % 2_001) as i32 - 1_000
                    })
                    .collect::<Vec<_>>()
            })
            .collect::<Vec<_>>();
        let format = FormatDescription::alac(f64::from(RATE), frame_length, channels, 16);
        let mut encoder = AlacEncoder::new(&format);
        let mut buffer = vec![0; format.max_packet_size()];
        let mut packets = audio
            .iter()
            .map(|pcm| {
                let len = encoder.encode(pcm, &mut buffer);
                buffer[..len].to_vec()
            })
            .collect::<Vec<_>>();
        let stream = encoder.magic_cookie();
        let silence = AlacSilence::new(&stream).expect("ALAC silence");
        packets.insert(1, silence.frame(frame_length));
        packets.insert(3, silence.frame(100));
        let decoded = symphonia_decodes(&stream, &packets);
        let shifted = |pcm: &[i32]| pcm.iter().map(|&sample| sample << 16).collect::<Vec<_>>();
        assert_eq!(decoded[0], shifted(&audio[0]));
        assert_eq!(decoded[1], vec![0; frame_length as usize * 2]);
        assert_eq!(decoded[2], shifted(&audio[1]));
        assert_eq!(decoded[3], vec![0; 200]);
        assert_eq!(decoded[4], shifted(&audio[2]));
    }
}
