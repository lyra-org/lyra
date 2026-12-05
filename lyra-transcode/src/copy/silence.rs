// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Silence in a copied stream's own codec, made by the encoders, to stand where the stream's
//! audio is missing. Each packet is a frame the configuration the copy already gave its decoder
//! describes, and needs nothing before it: MP3 frames start their main data in themselves, and
//! AAC, ALAC, FLAC and Opus frames carry all they need. A stream whose configuration the
//! encoders can't match has no silence, and is described as the reason.

use std::num::NonZeroU32;

use alac_encoder::{
    AlacEncoder,
    FormatDescription,
};
use flac_codec::stream::{
    BitsPerSample,
    BlockSize,
    ChannelAssignment,
    Frame,
    FrameHeader,
    FrameNumber,
    Independent,
    SampleRate,
    Subframe,
    SubframeWidth,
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
        aac::Aac,
        mp3::Mp3,
    },
    format::AudioCodec,
    output::RateSetting,
};

/// How a run of silence meets the frames it stands for: inside the stream, in the whole frames
/// nearest them, so that the stream's frames keep their size; at its end, in as many as cover
/// them, the last cut short where the codec can.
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
    Alac(Box<AlacSilence>),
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

    /// AAC LC frames of 1,024 samples at `sample_rate` of `channels`, for a stream whose
    /// AudioSpecificConfig, where it has one, is of them.
    pub(crate) fn aac(
        sample_rate: u32,
        channels: usize,
        audio_specific_config: Option<&[u8]>,
    ) -> std::result::Result<Self, Refused> {
        if let Some(&[first, second, ..]) = audio_specific_config {
            let object_type = first >> 3;
            if object_type != 2 {
                return Err(format!("AAC of object type {object_type}, not LC"));
            }
            if (second >> 2) & 1 == 1 {
                return Err("AAC in frames of 960 samples, not 1,024".to_string());
            }
        }
        let settings = Settings {
            codec: AudioCodec::Aac,
            sample_rate,
            channels,
            bits: 16,
            rate: Some(RateSetting::Bitrate { kbps: LOWEST_KBPS }),
        };
        let refused =
            |error: Error| format!("AAC of {channels} channels at {sample_rate} Hz ({error})");
        let mut encoder = Aac::new(&settings, chelys::aac::Framing::Raw).map_err(refused)?;
        Self::repeated(&mut encoder, channels, 1_024).map_err(refused)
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
        let info = stream_info
            .get(..18)
            .ok_or_else(|| "FLAC without its STREAMINFO".to_string())?;
        let min_block = u16::from_be_bytes([info[0], info[1]]);
        let max_block = u16::from_be_bytes([info[2], info[3]]);
        let sample_rate =
            (u32::from(info[10]) << 12) | (u32::from(info[11]) << 4) | (u32::from(info[12]) >> 4);
        let channels = ((info[12] >> 1) & 0x07) + 1;
        let bits = (((info[12] & 0x01) << 4) | (info[13] >> 4)) + 1;
        let bits = match bits {
            8 => BitsPerSample::Bps8,
            12 => BitsPerSample::Bps12,
            16 => BitsPerSample::Bps16,
            20 => BitsPerSample::Bps20,
            24 => BitsPerSample::Bps24,
            bits => return Err(format!("FLAC of {bits} bits, not 8, 12, 16, 20 or 24")),
        };
        let sample_rate = match SampleRate::try_from(sample_rate) {
            Ok(SampleRate::Streaminfo(_)) | Err(_) => {
                return Err(format!(
                    "FLAC at {sample_rate} Hz, which a frame header doesn't code"
                ));
            }
            Ok(rate) => rate,
        };
        let channels = Independent::try_from(usize::from(channels))
            .map_err(|()| format!("FLAC of {channels} channels"))?;
        let variable = match first_frame {
            Some(&[0xff, second, ..]) => second & 0x01 == 1,
            _ => min_block != max_block,
        };
        let silence = FlacSilence {
            block: u32::from(max_block),
            variable,
            sample_rate,
            channels,
            bits,
        };
        // A frame the encoder refuses to describe is refused now rather than mid-stream.
        silence
            .frame(0, silence.block)
            .map_err(|error| format!("FLAC in blocks of {max_block} ({error})"))?;
        Ok(Self::Flac(silence))
    }

    /// ALAC frames of a stream whose magic cookie is `cookie`, where the encoder codes as the
    /// cookie tells the decoder to read: its frames' Rice parameters are the cookie's.
    pub(crate) fn alac(cookie: &[u8]) -> std::result::Result<Self, Refused> {
        let cookie = match cookie {
            [_, _, _, _, b'a', b'l', b'a', b'c', rest @ ..] if rest.len() >= 28 => &rest[4..],
            cookie => cookie,
        };
        let config = cookie
            .get(..24)
            .ok_or_else(|| "ALAC without its magic cookie".to_string())?;
        let frames = u32::from_be_bytes([config[0], config[1], config[2], config[3]]);
        let (bits, channels) = (u32::from(config[5]), u32::from(config[9]));
        let sample_rate = u32::from_be_bytes([config[20], config[21], config[22], config[23]]);
        if !(1..=16_384).contains(&frames)
            || !matches!(bits, 16 | 20 | 24 | 32)
            || !(1..=8).contains(&channels)
        {
            return Err(format!(
                "ALAC of {channels} channels of {bits} bits in frames of {frames}"
            ));
        }
        let format = FormatDescription::alac(f64::from(sample_rate), frames, channels, bits);
        let encoder = AlacEncoder::new(&format);
        // pb, mb and kb; decoders take maxRun as a constant.
        let rice = |cookie: &[u8]| format!("pb {}, mb {}, kb {}", cookie[6], cookie[7], cookie[8]);
        let (stream, encoder_rice) = (rice(config), rice(&encoder.magic_cookie()));
        if stream != encoder_rice {
            return Err(format!(
                "ALAC with the Rice parameters {stream}, not the encoder's {encoder_rice}"
            ));
        }
        Ok(Self::Alac(Box::new(AlacSilence {
            buffer: vec![0; format.max_packet_size()],
            encoder,
            frames,
            channels: channels as usize,
            full: None,
        })))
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
    /// as `fit` has them; with the samples they stand for.
    pub(crate) fn packets(
        &mut self,
        position: u64,
        frames: u64,
        fit: Fit,
        out: &mut Vec<EncodedPacket>,
    ) -> Result<u64> {
        let runs = |frame: u64, cut: bool| -> Vec<u64> {
            let (whole, rest) = (frames / frame, frames % frame);
            let mut runs = vec![frame; whole as usize];
            match fit {
                Fit::End if rest > 0 && cut => runs.push(rest),
                Fit::End if rest > 0 => runs.push(frame),
                Fit::Nearest if 2 * rest >= frame => runs.push(frame),
                _ => {}
            }
            runs
        };
        let mut written = 0;
        match self {
            Self::Repeated { packet, samples } => {
                for run in runs(u64::from(*samples), false) {
                    out.push(EncodedPacket {
                        data: packet.clone(),
                        samples: run as u32,
                    });
                    written += run;
                }
            }
            Self::Flac(flac) => {
                for run in runs(u64::from(flac.block), true) {
                    out.push(EncodedPacket {
                        data: flac.frame(position + written, run as u32)?,
                        samples: run as u32,
                    });
                    written += run;
                }
            }
            Self::Alac(alac) => {
                for run in runs(u64::from(alac.frames), true) {
                    out.push(EncodedPacket {
                        data: alac.frame(run as u32),
                        samples: run as u32,
                    });
                    written += run;
                }
            }
        }
        Ok(written)
    }
}

pub(crate) struct FlacSilence {
    block: u32,
    variable: bool,
    sample_rate: SampleRate<u32>,
    channels: Independent,
    bits: BitsPerSample,
}

impl FlacSilence {
    /// A frame of `len` silent samples from the stream's sample `position`.
    fn frame(&self, position: u64, len: u32) -> Result<Vec<u8>> {
        let refused = |error: flac_codec::Error| Error::Encode(format!("FLAC: {error}"));
        let block_size = u16::try_from(len).map_err(|_| flac_codec::Error::InvalidBlockSize);
        let block_size = block_size.and_then(BlockSize::try_from).map_err(refused)?;
        let frame = Frame {
            header: FrameHeader {
                blocking_strategy: self.variable,
                block_size,
                sample_rate: self.sample_rate,
                channel_assignment: ChannelAssignment::Independent(self.channels),
                bits_per_sample: self.bits,
                frame_number: FrameNumber(match self.variable {
                    true => position,
                    false => position / u64::from(self.block),
                }),
            },
            subframes: (0..self.channels as usize)
                .map(|_| {
                    SubframeWidth::Common(Subframe::Constant {
                        block_size: u16::from(block_size),
                        sample: 0,
                        wasted_bps: 0,
                    })
                })
                .collect(),
        };
        let mut data = Vec::new();
        frame.write_subset(&mut data).map_err(refused)?;
        Ok(data)
    }
}

pub(crate) struct AlacSilence {
    encoder: AlacEncoder,
    frames: u32,
    channels: usize,
    buffer: Vec<u8>,
    /// A whole frame of silence, once made.
    full: Option<Vec<u8>>,
}

impl AlacSilence {
    fn frame(&mut self, len: u32) -> Vec<u8> {
        if len == self.frames
            && let Some(full) = &self.full
        {
            return full.clone();
        }
        let pcm = vec![0; len as usize * self.channels];
        let written = self.encoder.encode(&pcm, &mut self.buffer);
        let frame = self.buffer[..written].to_vec();
        if len == self.frames {
            self.full = Some(frame.clone());
        }
        frame
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refusal(silence: std::result::Result<Silence, Refused>) -> Refused {
        match silence {
            Ok(_) => panic!("silence for a stream the encoders can't match"),
            Err(refused) => refused,
        }
    }

    fn packets(silence: &mut Silence, position: u64, frames: u64, fit: Fit) -> Vec<EncodedPacket> {
        let mut out = Vec::new();
        let written = silence
            .packets(position, frames, fit, &mut out)
            .expect("silence");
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
    fn alac_silence_needs_the_encoders_rice_parameters() {
        let format = FormatDescription::alac(44_100.0, 4_096, 2, 16);
        let cookie = AlacEncoder::new(&format).magic_cookie();
        let mut silence = Silence::alac(&cookie).expect("ALAC silence");
        let frames = packets(&mut silence, 0, 4_096 + 10, Fit::End);
        assert_eq!(
            frames.iter().map(|frame| frame.samples).collect::<Vec<_>>(),
            [4_096, 10]
        );
        let mut other = cookie.clone();
        other[10..12].copy_from_slice(&[0, 0]);
        assert!(Silence::alac(&other).is_ok(), "another maxRun");
        other[7] = 12;
        assert_eq!(
            refusal(Silence::alac(&other)),
            "ALAC with the Rice parameters pb 40, mb 12, kb 14, not the encoder's pb 40, mb 10, \
             kb 14"
        );
    }

    #[test]
    fn aac_silence_is_only_of_lc_in_frames_of_1024() {
        assert!(Silence::aac(44_100, 2, Some(&[0x12, 0x10])).is_ok(), "LC");
        assert!(Silence::aac(44_100, 2, None).is_ok(), "ADTS, of LC");
        assert_eq!(
            refusal(Silence::aac(44_100, 2, Some(&[0x0a, 0x10]))),
            "AAC of object type 1, not LC"
        );
        assert_eq!(
            refusal(Silence::aac(44_100, 2, Some(&[0x12, 0x14]))),
            "AAC in frames of 960 samples, not 1,024"
        );
    }

    #[test]
    fn flac_silence_is_of_at_most_24_bits() {
        // STREAMINFO of 4,096-sample blocks of 44.1 kHz stereo, 32 bits.
        let mut info = [0u8; 34];
        info[0..4].copy_from_slice(&[0x10, 0x00, 0x10, 0x00]);
        info[10..14].copy_from_slice(&[0x0a, 0xc4, 0x43, 0xf0]);
        assert_eq!(
            refusal(Silence::flac(&info, None)),
            "FLAC of 32 bits, not 8, 12, 16, 20 or 24"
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
