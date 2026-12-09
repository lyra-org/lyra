// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Silence in a copied stream's own codec, to stand where the stream's audio is missing. Each
//! packet is a frame the configuration the copy already gave its decoder describes, and needs
//! nothing before it: MP3 frames start their main data in themselves, and AAC, ALAC, FLAC and
//! Opus frames carry all they need. FLAC, ALAC and AAC-LC frames of silence are written bit by
//! bit, for any stream a copy takes; MP3's and Opus's are made by the encoders, which match
//! every stream of theirs a copy takes.

mod aac;
mod alac;
mod flac;

use std::num::NonZeroU32;

pub(crate) use aac::audio_object_type;
use alac::AlacSilence;
use flac::FlacSilence;
pub(crate) use flac::{
    MIN_BLOCK as MIN_FLAC_BLOCK,
    variable_blocking,
};
use ropus::{
    OPUS_APPLICATION_AUDIO,
    OpusMSEncoder,
};

use crate::{
    Error,
    Result,
    encode::{
        EncodedPacket,
        PacketEncoder,
        Settings,
        mp3::Mp3,
    },
    format::AudioCodec,
    output::RateSetting,
};

/// How a run of silence meets the frames it stands for where a codec takes only frames of its
/// stream's length: inside the stream, in the whole frames nearest them; at its end, in as many
/// as cover them, the last cut short where the codec can.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fit {
    Nearest,
    End,
}

pub(crate) enum Silence {
    /// A packet of `samples` that stands as it is anywhere in its stream.
    Repeated {
        packet: Vec<u8>,
        samples: u32,
    },
    Flac(FlacSilence),
    Alac(AlacSilence),
}

/// The packets an encoder makes of silence before the one taken, as it settles.
const SETTLE_PACKETS: usize = 4;

/// A bitrate below any an encoder takes, which it raises to its lowest: silence needs no more.
const LOWEST_KBPS: u32 = 1;

/// A stream the encoders make no silence in, described by what rules it out.
pub(crate) type Refused = String;

impl Silence {
    /// MP3 frames at `sample_rate` of `channels`, each beginning its main data in itself.
    pub(crate) fn mp3(sample_rate: u32, channels: usize) -> std::result::Result<Self, Refused> {
        let settings = Settings {
            codec: AudioCodec::Mp3,
            sample_rate,
            channels: channels.clamp(1, 2),
            bits: 16,
            rate: Some(RateSetting::Bitrate { kbps: LOWEST_KBPS }),
        };
        let refused =
            |error: Error| format!("MP3 of {channels} channels at {sample_rate} Hz ({error})");
        let mut encoder = Mp3::new(&settings, false, NonZeroU32::new(1)).map_err(refused)?;
        Self::repeated(&mut encoder, settings.channels, 1_152).map_err(refused)
    }

    /// AAC-LC frames of the stream whose AudioSpecificConfig is `audio_specific_config`, carrying
    /// a program_config_element() first where `first_packet`, a packet of the stream, does.
    pub(crate) fn aac(
        audio_specific_config: &[u8],
        first_packet: Option<&[u8]>,
    ) -> std::result::Result<Self, Refused> {
        let (packet, samples) = aac::silent_frame(audio_specific_config, first_packet)?;
        Ok(Self::Repeated { packet, samples })
    }

    /// Opus packets of 20 ms, of the streams an identification header describes.
    pub(crate) fn opus(head: &[u8]) -> std::result::Result<Self, Refused> {
        let broken = || "Opus with a broken identification header".to_string();
        let channels = *head.get(9).ok_or_else(broken)?;
        let (streams, coupled, mapping) = match head.get(18) {
            Some(0) => (1, channels.saturating_sub(1), (0..channels).collect()),
            Some(_) => {
                let streams = *head.get(19).ok_or_else(broken)?;
                let coupled = *head.get(20).ok_or_else(broken)?;
                let mapping = head
                    .get(21..21 + usize::from(channels))
                    .ok_or_else(broken)?
                    .to_vec();
                (streams, coupled, mapping)
            }
            None => return Err(broken()),
        };
        let refused = |code: i32| {
            format!("Opus of {channels} channels in {streams} streams, {coupled} coupled ({code})")
        };
        let mut encoder = OpusMSEncoder::new(
            48_000,
            i32::from(channels),
            i32::from(streams),
            i32::from(coupled),
            &mapping,
            OPUS_APPLICATION_AUDIO,
        )
        .map_err(refused)?;
        let frame = 960;
        let pcm = vec![0i16; frame * usize::from(channels)];
        let mut buffer = vec![0u8; 1_275 * 3 * usize::from(streams.max(1)) + 7];
        let max = buffer.len() as i32;
        let mut packet = Vec::new();
        for _ in 0..=SETTLE_PACKETS {
            let len = encoder
                .encode(&pcm, frame as i32, &mut buffer, max)
                .map_err(refused)?;
            packet = buffer[..len as usize].to_vec();
        }
        Ok(Self::Repeated {
            packet,
            samples: frame as u32,
        })
    }

    /// FLAC frames of a stream whose STREAMINFO is `stream_info`, numbered as `first_frame`, a
    /// frame of the stream, numbers its frames: by frame, or by sample where its blocks vary.
    pub(crate) fn flac(
        stream_info: &[u8],
        first_frame: Option<&[u8]>,
    ) -> std::result::Result<Self, Refused> {
        FlacSilence::new(stream_info, first_frame).map(Self::Flac)
    }

    /// ALAC frames of a stream whose magic cookie is `cookie`.
    pub(crate) fn alac(cookie: &[u8]) -> std::result::Result<Self, Refused> {
        AlacSilence::new(cookie).map(Self::Alac)
    }

    /// The bytes of the longest frame of ALAC silence of the stream whose magic cookie is
    /// `cookie`, where it makes any.
    pub(crate) fn alac_max_frame_bytes(cookie: &[u8]) -> Option<usize> {
        AlacSilence::new(cookie)
            .ok()
            .map(|silence| silence.max_frame_bytes())
    }

    /// Takes a packet of silence from `encoder` once it has settled.
    fn repeated(encoder: &mut dyn PacketEncoder, channels: usize, frame: usize) -> Result<Self> {
        let pcm = vec![0.0; (SETTLE_PACKETS + 4) * frame * channels];
        let mut packets = Vec::new();
        encoder.encode(&pcm, &mut packets)?;
        let EncodedPacket { data, samples } = packets
            .into_iter()
            .nth(SETTLE_PACKETS)
            .ok_or_else(|| Error::Encode("the encoder made no silence".to_string()))?;
        Ok(Self::Repeated {
            packet: data,
            samples,
        })
    }

    /// Packets of silence for `frames` from `position`, the stream's sample they start at, fit
    /// as `fit` has them; with the samples they stand for. FLAC of variable blocks and ALAC take
    /// any length of frame, and so silence of exactly the frames missing.
    pub(crate) fn packets(
        &mut self,
        position: u64,
        frames: u64,
        fit: Fit,
        out: &mut Vec<EncodedPacket>,
    ) -> u64 {
        let mut written = 0;
        match self {
            Self::Repeated { packet, samples } => {
                let frame = u64::from(*samples);
                let (whole, rest) = (frames / frame, frames % frame);
                let covered = match fit {
                    Fit::End if rest > 0 => whole + 1,
                    Fit::Nearest if 2 * rest >= frame => whole + 1,
                    _ => whole,
                };
                for _ in 0..covered {
                    out.push(EncodedPacket {
                        data: packet.clone(),
                        samples: *samples,
                    });
                    written += frame;
                }
            }
            Self::Flac(flac) => {
                for run in flac.runs(frames, fit) {
                    out.push(EncodedPacket {
                        data: flac.frame(position + written, run),
                        samples: run,
                    });
                    written += u64::from(run);
                }
            }
            Self::Alac(alac) => {
                let frame = u64::from(alac.frame_length());
                let (whole, rest) = (frames / frame, frames % frame);
                let runs =
                    std::iter::repeat_n(frame, whole as usize).chain((rest > 0).then_some(rest));
                for run in runs {
                    out.push(EncodedPacket {
                        data: alac.frame(run as u32),
                        samples: run as u32,
                    });
                    written += run;
                }
            }
        }
        written
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn packets(silence: &mut Silence, position: u64, frames: u64, fit: Fit) -> Vec<EncodedPacket> {
        let mut out = Vec::new();
        let written = silence.packets(position, frames, fit, &mut out);
        assert_eq!(
            written,
            out.iter()
                .map(|packet| u64::from(packet.samples))
                .sum::<u64>()
        );
        out
    }

    #[test]
    fn mp3_silence_begins_its_main_data_in_each_frame() {
        for (rate, channels) in [(44_100, 2), (48_000, 1), (22_050, 2), (8_000, 1)] {
            let mut silence = Silence::mp3(rate, channels).expect("MP3 silence");
            let Silence::Repeated { packet, samples } = &silence else {
                panic!("a repeated frame");
            };
            assert_eq!(*samples, if rate >= 32_000 { 1_152 } else { 576 });
            let protected = packet[1] & 0x01 == 0;
            let side_info = &packet[4 + if protected { 2 } else { 0 }..];
            let main_data_begin = if rate >= 32_000 {
                u16::from(side_info[0]) << 1 | u16::from(side_info[1] >> 7)
            } else {
                u16::from(side_info[0])
            };
            assert_eq!(main_data_begin, 0, "{rate} Hz");
            let frames = u64::from(*samples);
            assert_eq!(packets(&mut silence, 0, 3 * frames + 1, Fit::End).len(), 4);
            assert_eq!(
                packets(&mut silence, 0, 3 * frames + 1, Fit::Nearest).len(),
                3
            );
        }
    }

    #[test]
    fn flac_silence_takes_up_the_numbering_of_its_stream() {
        // STREAMINFO of 4,096-sample blocks of 44.1 kHz stereo, 16 bits.
        let mut info = [0u8; 34];
        info[0..4].copy_from_slice(&[0x10, 0x00, 0x10, 0x00]);
        info[10..14].copy_from_slice(&[0x0a, 0xc4, 0x42, 0xf0]);
        let mut fixed = Silence::flac(&info, Some(&[0xff, 0xf8])).expect("FLAC silence");
        let frames = packets(&mut fixed, 3 * 4_096, 2 * 4_096 + 100, Fit::End);
        assert_eq!(
            frames
                .iter()
                .map(|frame| (frame.data[1], frame.data[4], frame.samples))
                .collect::<Vec<_>>(),
            [(0xf8, 3, 4_096), (0xf8, 4, 4_096), (0xf8, 5, 100)],
            "frames 3 to 5, the last cut short at the end"
        );

        let mut variable = Silence::flac(&info, Some(&[0xff, 0xf9])).expect("FLAC silence");
        let frames = packets(&mut variable, 64, 4_096, Fit::Nearest);
        assert_eq!(
            (frames[0].data[1], frames[0].data[4]),
            (0xf9, 64),
            "by sample"
        );
    }

    #[test]
    fn opus_silence_has_the_streams_of_its_header() {
        let mut head = b"OpusHead".to_vec();
        head.extend_from_slice(&[1, 6, 0x38, 0x01, 0x80, 0xbb, 0, 0, 0, 0, 1, 4, 2]);
        head.extend_from_slice(&[0, 4, 1, 2, 3, 5]);
        let mut silence = Silence::opus(&head).expect("Opus silence");
        let frames = packets(&mut silence, 0, 960 * 2, Fit::Nearest);
        assert_eq!(frames.len(), 2);
        let mut decoder =
            ropus::OpusMSDecoder::new(48_000, 6, 4, 2, &[0, 4, 1, 2, 3, 5]).expect("decoder");
        let mut pcm = vec![0i16; 960 * 6];
        for frame in &frames {
            assert_eq!(frame.samples, 960);
            let decoded = decoder
                .decode(
                    Some(&frame.data),
                    frame.data.len() as i32,
                    &mut pcm,
                    960,
                    false,
                )
                .expect("decodes as the header's four streams");
            assert_eq!(decoded, 960);
            assert!(pcm.iter().all(|&sample| sample == 0));
        }
    }
}
