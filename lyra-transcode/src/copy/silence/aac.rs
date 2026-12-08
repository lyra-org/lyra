// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Silent AAC-LC frames, written bit by bit: each audio channel element of the stream's
//! configuration, with a long window of no scalefactor bands, `max_sfb` 0, and so no spectral
//! data (ISO/IEC 13818-7, Tables 15 and 16). A frame decodes to its window's overlap with the
//! frame before it, which is silent where that frame is one of them: a run of them decodes to
//! zeros after its first.
//!
//! The coupling channel elements a program_config_element() lists are left out, as the syntax
//! lets any frame leave them out.

use super::Refused;
use crate::{
    bits::{
        BitReader,
        BitWriter,
    },
    input::adts::{
        ID_PCE,
        Program,
        program_config_element,
    },
};

/// The audio object type of AAC LC (ISO/IEC 14496-3, Table 1.1).
const AAC_LC: u32 = 2;

/// The audio object type of SBR (ISO/IEC 14496-3, Table 1.1).
const SBR: u32 = 5;

/// The `id_syn_ele` of each element (ISO/IEC 13818-7, Table 36).
const ID_SCE: u64 = 0;
const ID_CPE: u64 = 1;
const ID_LFE: u64 = 3;
const ID_END: u64 = 7;

/// An audio channel element, of its `element_instance_tag`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Element {
    Single(u8),
    Pair(u8),
    Lfe(u8),
}

/// The elements of channel configuration `configuration`, in the order received, with the
/// instance tags each kind takes in turn: ISO/IEC 14496-3, Table 1.23, as FFmpeg's
/// `ff_aac_channel_layout_map` and aac-decoder's `channel_configuration::elements` list them.
fn configuration_elements(configuration: u32) -> Option<&'static [Element]> {
    use Element::{
        Lfe as L,
        Pair as P,
        Single as S,
    };
    Some(match configuration {
        1 => &[S(0)],
        2 => &[P(0)],
        3 => &[S(0), P(0)],
        4 => &[S(0), P(0), S(1)],
        5 => &[S(0), P(0), P(1)],
        6 => &[S(0), P(0), P(1), L(0)],
        7 => &[S(0), P(0), P(1), P(2), L(0)],
        11 => &[S(0), P(0), P(1), S(1), L(0)],
        12 => &[S(0), P(0), P(1), P(2), L(0)],
        // 22.2: the middle layer and its two LFEs, then the top layer, then the bottom.
        13 => &[
            S(0),
            P(0),
            P(1),
            P(2),
            P(3),
            S(1),
            L(0),
            L(1),
            S(2),
            P(4),
            P(5),
            S(3),
            P(6),
            S(4),
            S(5),
            P(7),
        ],
        14 => &[S(0), P(0), P(1), L(0), P(2)],
        _ => return None,
    })
}

/// A raw_data_block() of silence for the AAC-LC stream whose AudioSpecificConfig is
/// `audio_specific_config`, carrying a program_config_element() first where `first_packet`, a
/// packet of the stream, does; and the samples it decodes to.
///
/// The packet's program, which a decoder takes at each frame that carries it, gives the
/// elements where it has one; its bits are copied as they are, at the place they take in the
/// packet.
pub(crate) fn silent_frame(
    audio_specific_config: &[u8],
    first_packet: Option<&[u8]>,
) -> std::result::Result<(Vec<u8>, u32), Refused> {
    let (mut elements, samples) = configuration(audio_specific_config)?;
    let mut frame = BitWriter::new();
    if let Some(packet) = first_packet {
        let mut r = BitReader::new(packet);
        if r.read(3) == Some(ID_PCE) {
            let program = program_config_element(&mut r, None).ok_or_else(|| {
                "AAC whose packet has a program_config_element() cut short".to_string()
            })?;
            frame.put_bits(packet, r.position());
            elements = program_elements(&program)?;
        }
    }
    for element in elements {
        let (id, tag) = match element {
            Element::Single(tag) => (ID_SCE, tag),
            Element::Pair(tag) => (ID_CPE, tag),
            Element::Lfe(tag) => (ID_LFE, tag),
        };
        frame.put(id, 3);
        frame.put(u64::from(tag), 4);
        if id == ID_CPE {
            // common_window, its ics_info(), and ms_mask_present of 0, no M/S.
            frame.put(1, 1);
            silent_ics_info(&mut frame);
            frame.put(0, 2);
            silent_channel_stream(&mut frame, false);
            silent_channel_stream(&mut frame, false);
        } else {
            silent_channel_stream(&mut frame, true);
        }
    }
    frame.put(ID_END, 3);
    frame.align();
    Ok((frame.into_bytes(), samples))
}

/// An individual_channel_stream() of no spectral data (ISO/IEC 13818-7, Table 16), with its
/// own ics_info() where `own_info`, as one outside a common window has.
fn silent_channel_stream(out: &mut BitWriter, own_info: bool) {
    out.put(0, 8); // global_gain, which scales no band
    if own_info {
        silent_ics_info(out);
    }
    // No section_data(), scale_factor_data() or spectral_data() at max_sfb 0;
    // pulse_data_present, tns_data_present and gain_control_data_present.
    out.put(0, 3);
}

/// An ics_info() of a long window of no scalefactor bands.
fn silent_ics_info(out: &mut BitWriter) {
    out.put(0, 1); // ics_reserved_bit
    out.put(0, 2); // window_sequence: ONLY_LONG_SEQUENCE
    out.put(0, 1); // window_shape: sine
    out.put(0, 6); // max_sfb
    out.put(0, 1); // predictor_data_present
}

/// The elements of a frame of the stream whose AudioSpecificConfig() is `asc`, and the samples
/// each frame decodes to.
fn configuration(asc: &[u8]) -> std::result::Result<(Vec<Element>, u32), Refused> {
    let short = || "AAC whose AudioSpecificConfig() is cut short".to_string();
    let mut r = BitReader::new(asc);
    let object_type = audio_object_type(&mut r).ok_or_else(short)?;
    if object_type != AAC_LC {
        return Err(format!(
            "AAC of audio object type {object_type}, where AAC LC is 2"
        ));
    }
    match r.read(4).ok_or_else(short)? {
        0xf => {
            r.read(24).ok_or_else(short)?;
        }
        index @ (0xd | 0xe) => {
            return Err(format!(
                "AAC of samplingFrequencyIndex {index}, which is reserved"
            ));
        }
        _ => {}
    }
    let channel_configuration = r.read(4).ok_or_else(short)?;
    // GASpecificConfig() (ISO/IEC 14496-3, Table 4.1).
    let samples = if r.read(1).ok_or_else(short)? == 1 {
        960
    } else {
        1024
    };
    if r.read(1).ok_or_else(short)? == 1 {
        r.read(14).ok_or_else(short)?; // coreCoderDelay
    }
    if r.read(1).ok_or_else(short)? == 1 {
        return Err("AAC LC of an extensionFlag of 1, which is to be 0".to_string());
    }
    let elements = match channel_configuration {
        0 => {
            let program = program_config_element(&mut r, None).ok_or_else(short)?;
            program_elements(&program)?
        }
        configuration => configuration_elements(configuration)
            .ok_or_else(|| {
                format!("AAC of channelConfiguration {configuration}, which is reserved")
            })?
            .to_vec(),
    };
    // SBR signalled after AAC LC's configuration, in a way backward compatible (ISO/IEC
    // 14496-3, clause 1.6.5.2), whose frames decode to twice the samples.
    if r.left() >= 16
        && r.read(11) == Some(0x2b7)
        && audio_object_type(&mut r) == Some(SBR)
        && r.read(1) == Some(1)
    {
        return Err("HE-AAC, whose SBR is signalled after AAC LC's configuration".to_string());
    }
    Ok((elements, samples))
}

/// The elements of `program`: its front, side and back channels', then its LFEs'.
fn program_elements(program: &Program) -> std::result::Result<Vec<Element>, Refused> {
    let elements: Vec<Element> = (program.channels.iter())
        .map(|&(pair, tag)| match pair {
            true => Element::Pair(tag as u8),
            false => Element::Single(tag as u8),
        })
        .chain(program.lfe.iter().map(|&tag| Element::Lfe(tag as u8)))
        .collect();
    if elements.is_empty() {
        return Err("AAC of a program_config_element() of no channels".to_string());
    }
    Ok(elements)
}

/// `GetAudioObjectType()` (ISO/IEC 14496-3, Table 1.20).
fn audio_object_type(r: &mut BitReader) -> Option<u32> {
    let object_type = r.read(5)?;
    Some(if object_type == 31 {
        32 + r.read(6)?
    } else {
        object_type
    })
}

#[cfg(test)]
mod tests {
    use std::{
        io::Write,
        path::Path,
        process::{
            Command,
            Stdio,
        },
    };

    use aac_decoder_symphonia::AacDecoder;
    use chelys::mp4::{
        Writer,
        aac::Config,
    };
    use symphonia::core::{
        codecs::audio::{
            AudioCodecParameters,
            AudioDecoder,
            AudioDecoderOptions,
            well_known::CODEC_ID_AAC,
        },
        packet::Packet,
        units::{
            Duration,
            Timestamp,
        },
    };

    use super::*;
    use crate::input::adts;

    /// An AudioSpecificConfig() of AAC LC at `samplingFrequencyIndex` `index`, of
    /// `configuration`, of frames of 960 samples where `short`, and of `program` after it.
    fn asc(index: u64, configuration: u64, short: bool, program: &[u8]) -> Vec<u8> {
        let mut asc = BitWriter::new();
        asc.put(u64::from(AAC_LC), 5);
        asc.put(index, 4);
        asc.put(configuration, 4);
        asc.put(u64::from(short), 1);
        asc.put(0, 2);
        let mut bytes = asc.into_bytes();
        // The program, taken byte-aligned at bit 16, as in the configuration.
        bytes.extend_from_slice(program);
        bytes
    }

    /// The MP4 file of `packets`, raw_data_block()s of the stream of `asc`.
    fn mp4(asc: &[u8], packets: &[Vec<u8>]) -> Vec<u8> {
        let config = Config::from_audio_specific_config(asc, None).expect("chelys takes it");
        let mut writer = Writer::new(config);
        for packet in packets {
            writer.push(packet).expect("a packet");
        }
        let mut file = Vec::new();
        writer.finish(None, &mut file).expect("writes");
        file
    }

    /// What ffmpeg decodes the MP4 file of `packets` to, interleaved, with no warning.
    fn ffmpeg(asc: &[u8], packets: &[Vec<u8>]) -> Vec<f32> {
        let file = mp4(asc, packets);
        let mut child = Command::new("ffmpeg")
            .args(["-v", "warning", "-i", "pipe:0", "-f", "f32le", "pipe:1"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("ffmpeg runs");
        let mut stdin = child.stdin.take().expect("stdin");
        let writer = std::thread::spawn(move || stdin.write_all(&file));
        let output = child.wait_with_output().expect("ffmpeg finishes");
        writer.join().expect("joins").expect("writes the file");
        let log = String::from_utf8_lossy(&output.stderr);
        assert!(output.status.success() && log.is_empty(), "ffmpeg: {log}");
        (output.stdout.chunks_exact(4))
            .map(|bytes| f32::from_le_bytes(bytes.try_into().expect("four bytes")))
            .collect()
    }

    /// What the crate's Symphonia decoder decodes `packets` to, interleaved, and its channels.
    fn symphonia(asc: &[u8], packets: &[Vec<u8>]) -> (usize, Vec<f32>) {
        let mut params = AudioCodecParameters::new();
        params.for_codec(CODEC_ID_AAC).with_extra_data(asc.into());
        let mut decoder =
            AacDecoder::try_new(&params, &AudioDecoderOptions::default()).expect("a decoder");
        let (mut channels, mut samples) = (0, Vec::new());
        for (index, packet) in packets.iter().enumerate() {
            let packet = Packet::new(
                0,
                Timestamp::new(1024 * index as i64),
                Duration::from(1024u64),
                packet.clone(),
            );
            let buffer = decoder.decode(&packet).expect("decodes");
            channels = buffer.spec().channels().count();
            let mut decoded = Vec::new();
            buffer.copy_to_vec_interleaved::<f32>(&mut decoded);
            samples.extend(decoded);
        }
        (channels, samples)
    }

    /// Checks that `frames` of silence of `asc` decode to zeros of `channels` in both decoders.
    fn decodes_to_zeros(name: &str, asc: &[u8], first_packet: Option<&[u8]>, channels: usize) {
        let (frame, samples) = silent_frame(asc, first_packet).expect("a silent frame");
        let packets = vec![frame; 6];
        let length = channels * 6 * samples as usize;
        let decoded = ffmpeg(asc, &packets);
        assert_eq!(decoded.len(), length, "{name}: ffmpeg's length");
        assert!(decoded.iter().all(|&s| s == 0.0), "{name}: ffmpeg's zeros");
        if samples == 960 {
            return;
        }
        let (decoded_channels, decoded) = symphonia(asc, &packets);
        assert_eq!(decoded_channels, channels, "{name}: Symphonia's channels");
        assert_eq!(decoded.len(), length, "{name}: Symphonia's length");
        assert!(
            decoded.iter().all(|&s| s == 0.0),
            "{name}: Symphonia's zeros"
        );
    }

    #[test]
    fn silence_decodes_to_zeros_in_each_channel_configuration() {
        // Name, samplingFrequencyIndex, channelConfiguration, channels.
        for (name, index, configuration, channels) in [
            ("stereo", 4, 2, 2),
            ("mono", 4, 1, 1),
            ("3.0", 3, 3, 3),
            ("4.0", 3, 4, 4),
            ("5.0", 3, 5, 5),
            ("5.1", 3, 6, 6),
            ("7.1 front", 3, 7, 8),
            ("6.1", 3, 11, 7),
            ("7.1 back", 3, 12, 8),
            ("22.2", 3, 13, 24),
            ("7.1 top", 3, 14, 8),
        ] {
            decodes_to_zeros(name, &asc(index, configuration, false, &[]), None, channels);
        }
    }

    #[test]
    fn silence_of_960_sample_frames_lasts_960() {
        let asc = asc(3, 2, true, &[]);
        assert_eq!(silent_frame(&asc, None).expect("a silent frame").1, 960);
        decodes_to_zeros("960", &asc, None, 2);
        // The crate's Symphonia decoder takes frames of 1024 alone.
        let mut params = AudioCodecParameters::new();
        params.for_codec(CODEC_ID_AAC).with_extra_data(asc.into());
        assert!(AacDecoder::try_new(&params, &AudioDecoderOptions::default()).is_err());
    }

    /// The raw_data_block()s of the ADTS stream `name`, and its AudioSpecificConfig().
    fn adts_stream(name: &str) -> (Vec<u8>, Vec<Vec<u8>>) {
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../lyra-server/tests/assets/transcoding")
            .join(name);
        let bytes = std::fs::read(path).expect("reads");
        let mut rest = bytes.as_slice();
        let mut packets = Vec::new();
        let mut asc = None;
        while let Some(frame) = adts::first_frame(rest).expect("reads") {
            asc.get_or_insert_with(|| adts::audio_specific_config(&frame).expect("configures"));
            let header = if frame[1] & 1 == 0 { 9 } else { 7 };
            packets.push(frame[header..].to_vec());
            let at = rest
                .windows(frame.len())
                .position(|window| window == frame)
                .expect("the frame");
            rest = &rest[at + frame.len()..];
        }
        (asc.expect("a frame"), packets)
    }

    #[test]
    fn silence_of_a_program_decodes_to_zeros_with_or_without_it_in_band() {
        for (name, channels) in [("aac-pce.aac", 2), ("aac-51-pce.aac", 6)] {
            let (asc, packets) = adts_stream(name);
            decodes_to_zeros(name, &asc, None, channels);
            let (frame, _) = silent_frame(&asc, Some(&packets[0])).expect("a silent frame");
            // The program's bits, as the packet has them.
            let mut r = BitReader::new(&packets[0]);
            r.read(3);
            program_config_element(&mut r, None).expect("a program");
            let bits = r.position();
            let mut copied = BitWriter::new();
            copied.put_bits(&frame, bits);
            let mut original = BitWriter::new();
            original.put_bits(&packets[0], bits);
            assert_eq!(copied.into_bytes(), original.into_bytes(), "{name}");
            decodes_to_zeros(name, &asc, Some(&packets[0]), channels);
        }
    }

    #[test]
    fn a_program_s_side_and_back_elements_follow_its_front_ones() {
        // A program of a front SCE of tag 2 and CPE of tag 5, a side CPE of tag 1, a back SCE
        // of tag 7, and an LFE of tag 3, as an AudioSpecificConfig() places it.
        let mut pce = BitWriter::new();
        pce.put(0, 4);
        pce.put(1, 2);
        pce.put(3, 4);
        pce.put(2, 4);
        pce.put(1, 4);
        pce.put(1, 4);
        pce.put(1, 2);
        pce.put(0, 3);
        pce.put(1, 4); // a coupling channel element, which no frame need have
        pce.put(0, 3);
        for (pair, tag) in [(0, 2), (1, 5), (1, 1), (0, 7)] {
            pce.put(pair, 1);
            pce.put(tag, 4);
        }
        pce.put(3, 4);
        pce.put(1, 1);
        pce.put(4, 4);
        pce.align();
        pce.put(0, 8);
        let asc = asc(3, 0, false, &pce.into_bytes());
        let (elements, _) = configuration(&asc).expect("configures");
        assert_eq!(
            elements,
            [
                Element::Single(2),
                Element::Pair(5),
                Element::Pair(1),
                Element::Single(7),
                Element::Lfe(3),
            ]
        );
        decodes_to_zeros("program", &asc, None, 7);
    }

    #[test]
    fn silence_within_a_stream_keeps_its_length_and_a_run_of_it_is_silent() {
        for (name, channels) in [("aac.aac", 2), ("aac-pce.aac", 2)] {
            let (asc, mut packets) = adts_stream(name);
            let (frame, _) = silent_frame(&asc, Some(&packets[0])).expect("a silent frame");
            // One frame at 1, and a run of four from 3, which decodes to zeros after its first.
            packets.insert(1, frame.clone());
            for _ in 0..4 {
                packets.insert(3, frame.clone());
            }
            let length = channels * 1024 * packets.len();
            let run = channels * 1024 * 4..channels * 1024 * 7;
            let decoded = ffmpeg(&asc, &packets);
            assert_eq!(decoded.len(), length, "{name}: ffmpeg's length");
            assert!(decoded[run.clone()].iter().all(|&s| s == 0.0), "{name}");
            assert!(decoded[..run.start].iter().any(|&s| s != 0.0), "{name}");
            let (_, decoded) = symphonia(&asc, &packets);
            assert_eq!(decoded.len(), length, "{name}: Symphonia's length");
            assert!(decoded[run].iter().all(|&s| s == 0.0), "{name}");
        }
    }

    #[test]
    fn other_than_aac_lc_is_refused() {
        // AAC Main, of audio object type 1, and HE-AAC signalled after AAC LC's configuration.
        let error = silent_frame(&[0x0a, 0x10], None).expect_err("refused");
        assert!(error.contains("audio object type 1"), "{error}");
        let error = silent_frame(&[0x13, 0x10, 0x56, 0xe5, 0x98], None).expect_err("refused");
        assert!(error.contains("HE-AAC"), "{error}");
        let error = silent_frame(&[0x12, 0x40], None).expect_err("refused");
        assert!(error.contains("reserved"), "{error}");
        assert!(silent_frame(&[0x12], None).is_err());
    }
}
