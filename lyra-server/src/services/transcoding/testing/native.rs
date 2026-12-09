// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Audio read back with Symphonia's readers and decoders, aac-decoder for AAC and ropus for
//! Opus: not through lyra-transcode, so that what wrote a transcode doesn't also read it.

use std::{
    io::Cursor,
    path::Path,
};

use aac_decoder_symphonia::AacDecoder;
use ropus::OpusMSDecoder;
use symphonia::{
    core::{
        codecs::{
            CodecParameters,
            audio::{
                AudioCodecParameters,
                AudioDecoder,
                AudioDecoderOptions,
                well_known::{
                    CODEC_ID_AAC,
                    CODEC_ID_ALAC,
                    CODEC_ID_FLAC,
                    CODEC_ID_MP3,
                    CODEC_ID_OPUS,
                    CODEC_ID_PCM_S16BE,
                    CODEC_ID_PCM_S16LE,
                    CODEC_ID_PCM_S24LE,
                    CODEC_ID_VORBIS,
                    profiles::{
                        CODEC_PROFILE_AAC_HE,
                        CODEC_PROFILE_AAC_HE_V2,
                        CODEC_PROFILE_AAC_LC,
                    },
                },
            },
        },
        errors::Error as SymphoniaError,
        formats::{
            FormatOptions,
            FormatReader,
            TrackType,
            probe::Hint,
            well_known::{
                FORMAT_ID_ADTS,
                FORMAT_ID_AIFF,
                FORMAT_ID_FLAC,
                FORMAT_ID_ISOMP4,
                FORMAT_ID_MP3,
                FORMAT_ID_OGG,
                FORMAT_ID_WAVE,
            },
        },
        io::{
            BufReader,
            MediaSourceStream,
            ReadOnlySource,
        },
        meta::MetadataOptions,
        packet::Packet,
    },
    default::formats::{
        AdtsReader,
        MpaReader,
    },
};
use symphonia_common::xiph::audio::opus::OpusHead;

use super::{
    Codec,
    Container,
    Decoded,
    Probed,
    Profile,
    mpeg_ts,
};

/// The most frames an Opus packet decodes to: 120 ms.
const MAX_OPUS_FRAMES: usize = 5_760;

enum Decoder {
    Symphonia {
        decoder: Box<dyn AudioDecoder>,
        /// Whether the decoder leaves out the frames a packet's trims mark.
        trims: bool,
    },
    Opus {
        decoder: Box<OpusMSDecoder>,
        channels: usize,
        /// Each output channel's index in what the decoder gives.
        order: &'static [usize],
        /// The header's output gain.
        gain: f64,
        pcm: Vec<i16>,
    },
}

/// The first audio track of `path`, read as `hint` names its container or as Symphonia
/// detects it. Its rate and channels are those it decodes to first, as HE-AAC's are only found
/// in its packets.
pub(super) fn read(path: &Path, hint: Option<Container>) -> (Probed, Decoded) {
    let bytes =
        std::fs::read(path).unwrap_or_else(|error| panic!("{} is read: {error}", path.display()));
    let (container, mut reader) = open(path, bytes, hint);
    let track = reader
        .default_track(TrackType::Audio)
        .unwrap_or_else(|| panic!("{} has no audio stream", path.display()));
    let Some(CodecParameters::Audio(params)) = &track.codec_params else {
        panic!("{} has no audio stream", path.display());
    };
    let params = params.clone();
    let track_id = track.id;
    let codec = codec(&params);
    let mut decoder = decoder(&params);

    let mut first: Option<(u32, usize)> = None;
    let mut samples = Vec::new();
    while let Some(packet) = next_packet(&mut *reader, track_id) {
        let Some((rate, channels)) = decode_packet(&mut decoder, &packet, &mut samples) else {
            continue;
        };
        first.get_or_insert((rate, channels));
    }
    let (sample_rate, channels) =
        first.unwrap_or_else(|| panic!("{} has no audio that decodes", path.display()));
    let profile = match &decoder {
        Decoder::Symphonia { decoder, .. } if params.codec == CODEC_ID_AAC => {
            match decoder.codec_params().profile {
                Some(CODEC_PROFILE_AAC_LC) => Some(Profile::AacLc),
                Some(CODEC_PROFILE_AAC_HE) => Some(Profile::HeAac),
                Some(CODEC_PROFILE_AAC_HE_V2) => Some(Profile::HeAacV2),
                other => panic!("{}: AAC of profile {other:?}", path.display()),
            }
        }
        _ => None,
    };
    let probed = Probed {
        container,
        codec,
        sample_rate,
        channels,
        bits: codec.lossless().then_some(params.bits_per_sample).flatten(),
        profile,
    };
    let decoded = Decoded {
        rate: sample_rate,
        channels,
        samples,
    };
    (probed, decoded)
}

/// The packets of the first audio track of `path`, each as its bytes.
pub(super) fn packets(path: &Path) -> Vec<Vec<u8>> {
    let bytes =
        std::fs::read(path).unwrap_or_else(|error| panic!("{} is read: {error}", path.display()));
    let (_, mut reader) = open(path, bytes, None);
    let track_id = reader
        .default_track(TrackType::Audio)
        .unwrap_or_else(|| panic!("{} has no audio stream", path.display()))
        .id;
    let mut packets = Vec::new();
    while let Some(packet) = next_packet(&mut *reader, track_id) {
        packets.push(packet.data.to_vec());
    }
    packets
}

/// The reader of `bytes`, the contents of `path`, and its container.
fn open(
    path: &Path,
    bytes: Vec<u8>,
    hint: Option<Container>,
) -> (Container, Box<dyn FormatReader>) {
    let options = FormatOptions::default();
    if hint == Some(Container::MpegTs) {
        let (stream, payload) = mpeg_ts::unwrap(&bytes);
        // Unseekable, as a reader of MPEG audio that can seek estimates the stream's length from
        // its first frame's bitrate and trims what lies past it.
        let source = ReadOnlySource::new(Cursor::new(payload));
        let mss = MediaSourceStream::new(Box::new(source), Default::default());
        let reader: Box<dyn FormatReader> = match stream {
            mpeg_ts::Stream::Adts => Box::new(AdtsReader::try_new(mss, options).expect("ADTS")),
            mpeg_ts::Stream::Mpeg => {
                Box::new(MpaReader::try_new(mss, options).expect("MPEG audio"))
            }
        };
        return (Container::MpegTs, reader);
    }
    let mss = MediaSourceStream::new(Box::new(Cursor::new(bytes)), Default::default());
    let reader = symphonia::default::get_probe()
        .probe(&Hint::new(), mss, options, MetadataOptions::default())
        .unwrap_or_else(|error| panic!("{} is no format Symphonia reads: {error}", path.display()));
    let container = match reader.format_info().format {
        FORMAT_ID_ADTS => Container::Adts,
        FORMAT_ID_AIFF => Container::Aiff,
        FORMAT_ID_FLAC => Container::Flac,
        FORMAT_ID_ISOMP4 => Container::Mp4,
        FORMAT_ID_MP3 => Container::Mp3,
        FORMAT_ID_OGG => Container::Ogg,
        FORMAT_ID_WAVE => Container::Wav,
        _ => panic!(
            "{}: Symphonia reads an unexpected {}",
            path.display(),
            reader.format_info().short_name
        ),
    };
    if let Some(hint) = hint {
        assert_eq!(container, hint, "{}: the container", path.display());
    }
    (container, reader)
}

fn codec(params: &AudioCodecParameters) -> Codec {
    match params.codec {
        CODEC_ID_AAC => Codec::Aac,
        CODEC_ID_ALAC => Codec::Alac,
        CODEC_ID_FLAC => Codec::Flac,
        CODEC_ID_MP3 => Codec::Mp3,
        CODEC_ID_OPUS => Codec::Opus,
        CODEC_ID_VORBIS => Codec::Vorbis,
        CODEC_ID_PCM_S16BE => Codec::PcmS16Be,
        CODEC_ID_PCM_S16LE => Codec::PcmS16Le,
        CODEC_ID_PCM_S24LE => Codec::PcmS24Le,
        other => panic!("an unexpected codec, {other:?}"),
    }
}

fn decoder(params: &AudioCodecParameters) -> Decoder {
    let options = AudioDecoderOptions::default();
    match params.codec {
        CODEC_ID_OPUS => {
            let extra = params.extra_data.as_deref().expect("an Opus header");
            let head = OpusHead::read(&mut BufReader::new(extra), 15).expect("an Opus header");
            let channels = head.channels.count();
            assert!(
                head.mapping_family <= 1,
                "Opus of channel mapping family {}",
                head.mapping_family
            );
            let decoder = OpusMSDecoder::new(
                48_000,
                channels as i32,
                i32::from(head.stream_count),
                i32::from(head.coupled_stream_count),
                &head.channel_mapping,
            )
            .expect("an Opus decoder of the header");
            Decoder::Opus {
                decoder: Box::new(decoder),
                channels,
                order: VORBIS_TO_FILE_ORDER[channels - 1],
                gain: 10_f64.powf(f64::from(head.gain) / (20.0 * 256.0)),
                pcm: vec![0; MAX_OPUS_FRAMES * channels],
            }
        }
        CODEC_ID_AAC => Decoder::Symphonia {
            decoder: Box::new(AacDecoder::try_new(params, &options).expect("an AAC decoder")),
            trims: true,
        },
        codec => Decoder::Symphonia {
            decoder: symphonia::default::get_codecs()
                .make_audio_decoder(params, &options)
                .expect("a decoder of the codec"),
            trims: [CODEC_ID_MP3, CODEC_ID_VORBIS].contains(&codec),
        },
    }
}

/// For each count of channels, the channel of Vorbis order each of the file order takes: that
/// of WAV and FLAC, which the inputs are written in.
const VORBIS_TO_FILE_ORDER: [&[usize]; 8] = [
    &[0],
    &[0, 1],
    &[0, 2, 1],
    &[0, 1, 2, 3],
    &[0, 2, 1, 3, 4],
    &[0, 2, 1, 5, 3, 4],
    &[0, 2, 1, 6, 5, 3, 4],
    &[0, 2, 1, 7, 5, 6, 3, 4],
];

/// The next packet of `track_id`, `None` at the end of the stream.
fn next_packet(reader: &mut dyn FormatReader, track_id: u32) -> Option<Packet> {
    loop {
        match reader.next_packet() {
            Ok(Some(packet)) if packet.track_id == track_id => return Some(packet),
            Ok(Some(_)) => {}
            Ok(None) => return None,
            Err(SymphoniaError::IoError(error))
                if error.kind() == std::io::ErrorKind::UnexpectedEof =>
            {
                return None;
            }
            Err(error) => panic!("the stream reads: {error}"),
        }
    }
}

/// Appends `packet` decoded, its trims left out, to `samples`, and gives the rate and channels
/// it decoded at.
fn decode_packet(
    decoder: &mut Decoder,
    packet: &Packet,
    samples: &mut Vec<i32>,
) -> Option<(u32, usize)> {
    let start = samples.len();
    let (rate, channels, trimmed) = match decoder {
        Decoder::Symphonia { decoder, trims } => {
            let buffer = decoder
                .decode(packet)
                .unwrap_or_else(|error| panic!("a packet decodes: {error}"));
            let spec = buffer.spec();
            if spec.rate() == 0 {
                return None;
            }
            let (rate, channels) = (spec.rate(), spec.channels().count());
            let mut decoded = Vec::new();
            buffer.copy_to_vec_interleaved::<i32>(&mut decoded);
            samples.extend(decoded);
            (rate, channels, *trims)
        }
        Decoder::Opus {
            decoder,
            channels,
            order,
            gain,
            pcm,
        } => {
            let frames = decoder
                .decode(
                    Some(&packet.data),
                    packet.data.len() as i32,
                    pcm,
                    MAX_OPUS_FRAMES as i32,
                    false,
                )
                .unwrap_or_else(|code| panic!("an Opus packet decodes: error {code}"));
            let scale = 65_536.0 * *gain;
            for frame in pcm.chunks_exact(*channels).take(frames as usize) {
                samples.extend(
                    order
                        .iter()
                        .map(|&channel| (f64::from(frame[channel]) * scale).round() as i32),
                );
            }
            (48_000, *channels, false)
        }
    };
    if !trimmed {
        let frames = (samples.len() - start) / channels;
        let trim_end = (packet.trim_end.get() as usize).min(frames);
        let trim_start = (packet.trim_start.get() as usize).min(frames - trim_end);
        samples.truncate(samples.len() - trim_end * channels);
        samples.drain(start..start + trim_start * channels);
    }
    Some((rate, channels))
}
