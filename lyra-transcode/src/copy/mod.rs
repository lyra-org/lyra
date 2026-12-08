// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! HLS renditions of a source's packets as they are. A copy keeps to the rendition's length as
//! an encode does: where the source's packets leave a gap of a millisecond or more, or end short
//! of the length, silence in the source's own codec fills it, up to the most an encode fills;
//! past that the copy fails.

mod silence;

use std::sync::atomic::{
    AtomicU64,
    Ordering,
};

use chelys::mp4::Track;
use silence::{
    Fit,
    Silence,
};
use symphonia::core::{
    codecs::audio::AudioDecoderOptions,
    packet::Packet,
};

use crate::{
    Error,
    Result,
    input::{
        Source,
        SourceCodec,
    },
    job::{
        check_gap,
        check_tail,
        fills_gap,
        mp3_stream_type,
        no_audio,
    },
    mux::hls::{
        Fmp4Segmenter,
        SegmentFiles,
        Segmenter,
        TsSegmenter,
    },
    output::{
        HlsSegmentType,
        HlsTarget,
    },
};

/// Copies the source's packets into `segments` HLS segments, from the packet that holds `start`
/// to the last that starts before `end`, with silence where packets are missing before `end`.
/// A copy of AAC from the start keeps the packets of the encoder's delay before it, which the
/// segments' edit leaves out.
pub(crate) fn copy_hls(
    mut source: Source,
    target: HlsTarget,
    start: u64,
    end: Option<u64>,
    segments: Option<u64>,
    stop: &dyn Fn() -> Result<()>,
    copied: &AtomicU64,
) -> Result<()> {
    let rate = source.sample_rate;
    let segment_type = target.segment_type;
    let files = SegmentFiles::new(
        target,
        end.map(|end| end.saturating_sub(start)),
        segments,
        rate,
    );
    let extra_data = source.extra_data().map(<[u8]>::to_vec);
    let refused = |what: &str| Error::InvalidOutputSpec(format!("can't copy {what}"));
    let mp3_frame = if rate >= 32_000 { 1_152 } else { 576 };
    // The frames of the delay before the start that a copy of AAC from it keeps.
    let delay = match source.codec {
        SourceCodec::Aac if start == 0 => source.priming(),
        _ => 0,
    };
    if start > 0 {
        source.seek_packet(start)?;
    }
    // The first packet, which tells how a FLAC stream numbers its frames, and whether AAC
    // carries a program_config_element() in each.
    let Some(first) = source.next_packet()? else {
        return Err(no_audio());
    };
    let (mut segmenter, aac_frame) = match (segment_type, source.codec) {
        // Copied segments wouldn't each decode on their own: the source's SBR and parametric
        // stereo headers, and the values it codes in time from the frames before, fall where
        // its encoder put them, not on segment boundaries, so a player starting at a later
        // segment plays AAC-LC alone until the next header.
        (_, SourceCodec::Aac) if source.high_efficiency => return Err(refused("HE-AAC")),
        (HlsSegmentType::MpegTs, SourceCodec::Mp3) => (
            Segmenter::Ts(TsSegmenter::new(mp3_stream_type(rate), rate, files)),
            None,
        ),
        (
            HlsSegmentType::FragmentedMp4,
            codec @ (SourceCodec::Aac | SourceCodec::Flac | SourceCodec::Alac | SourceCodec::Opus),
        ) => {
            let extra = extra_data
                .as_deref()
                .ok_or_else(|| refused("a stream without its codec configuration"))?;
            let track: Track = match codec {
                SourceCodec::Aac => {
                    let delay = (delay > 0).then_some(delay as u32);
                    chelys::mp4::aac::Config::from_audio_specific_config(extra, delay)
                        .map(Into::into)
                        .map_err(|error| refused(&format!("AAC: {error}")))?
                }
                SourceCodec::Flac => {
                    let stream_info = flac_streaminfo(extra);
                    let variable = silence::variable_blocking(stream_info, Some(&first.data));
                    chelys::mp4::flac::Config::from_streaminfo(&copied_streaminfo(
                        stream_info,
                        variable,
                    ))
                    .map(Into::into)
                    .map_err(|error| refused(&format!("FLAC: {error}")))?
                }
                SourceCodec::Alac => {
                    chelys::mp4::alac::Config::from_magic_cookie(&copied_cookie(extra))
                        .map(Into::into)
                        .map_err(|error| refused(&format!("ALAC: {error}")))?
                }
                _ => chelys::mp4::opus::Config::from_id_header(extra)
                    .map(Into::into)
                    .map_err(|error| refused(&format!("Opus: {error}")))?,
            };
            let aac_frame = match &track {
                Track::Aac(config) => Some(u64::from(config.frame_samples())),
                _ => None,
            };
            (
                Segmenter::Fmp4(Box::new(Fmp4Segmenter::new(track, false, files)?)),
                aac_frame,
            )
        }
        (segment_type, codec) => {
            return Err(refused(&format!(
                "{codec:?} into {segment_type:?} segments"
            )));
        }
    };
    let mut filler = Filler {
        codec: source.codec,
        rate,
        channels: source.layout().count(),
        extra_data,
        first_packet: first.data.to_vec(),
        silence: None,
    };
    // The source frame the copy starts at, and the one it continues from.
    let from = start as i64 - delay as i64;
    let mut next = from;
    // The last packet taken, held until the next shows whether silence follows it, with its
    // first frame and its frames.
    let mut held: Option<(Packet, i64, u64)> = None;
    let mut first = Some(first);
    loop {
        let packet = match first.take() {
            Some(packet) => packet,
            None => match source.next_packet()? {
                Some(packet) => packet,
                None => break,
            },
        };
        stop()?;
        // A FLAC frame that fails its CRCs is left out, for silence to fill as a gap: FLAC's own
        // reader drops such frames itself, but MP4's gives them as they are.
        if source.codec == SourceCodec::Flac && !crate::input::flac::intact(&packet.data) {
            continue;
        }
        let packet_start = source.packet_start(&packet);
        if end.is_some_and(|end| packet_start >= end as i64) {
            break;
        }
        let samples = match source.codec {
            SourceCodec::Aac => aac_frame.unwrap_or(1_024),
            SourceCodec::Mp3 => mp3_frame,
            _ => source.packet_frames(&packet),
        };
        copied.fetch_add(samples, Ordering::Relaxed);
        let packet_end = packet_start + samples as i64;
        if packet_end <= from {
            continue;
        }
        if let Some((previous, _, frames)) = held.take() {
            segmenter.push(&previous.data, frames as u32)?;
        }
        let gap = (packet_start - next).max(0) as u64;
        check_gap(gap, next.max(0) as u64, rate)?;
        if fills_gap(gap, rate) {
            let at = next.max(0) as u64;
            next += filler.fill(&mut segmenter, at, gap, Fit::Nearest, copied)? as i64;
        }
        held = Some((packet, packet_start, samples));
        next = next.max(packet_end);
    }
    let Some((last, last_start, last_frames)) = held else {
        return Err(no_audio());
    };
    let missing = end.map_or(0, |end| (end as i64 - next).max(0) as u64);
    if let Err(error) = check_tail(missing, rate) {
        let _ = segmenter
            .push(&last.data, last_frames as u32)
            .and_then(|()| segmenter.finish());
        return Err(error);
    }
    if fills_gap(missing, rate) {
        let (data, frames) = filler.complete(
            &source,
            last,
            last_start.max(0) as u64,
            last_frames,
            missing,
        )?;
        segmenter.push(&data, frames as u32)?;
        let padded = frames.saturating_sub(last_frames);
        copied.fetch_add(padded, Ordering::Relaxed);
        let (at, missing) = (next.max(0) as u64 + padded, missing - padded.min(missing));
        if fills_gap(missing, rate) {
            filler.fill(&mut segmenter, at, missing, Fit::End, copied)?;
        }
    } else {
        segmenter.push(&last.data, last_frames as u32)?;
    }
    segmenter.finish()
}

/// What a copy needs to fill where its packets are missing, and the silence it made from it
/// the first time it had to.
struct Filler {
    codec: SourceCodec,
    rate: u32,
    channels: usize,
    extra_data: Option<Vec<u8>>,
    /// The first packet, which tells how a FLAC stream numbers its frames, and whether AAC
    /// carries a program_config_element() in each.
    first_packet: Vec<u8>,
    silence: Option<Silence>,
}

impl Filler {
    /// Pushes silence for `frames` from the source's frame `position` into `segmenter`: the
    /// frames it stands for.
    fn fill(
        &mut self,
        segmenter: &mut Segmenter,
        position: u64,
        frames: u64,
        fit: Fit,
        copied: &AtomicU64,
    ) -> Result<u64> {
        let mut packets = Vec::new();
        let filled = self
            .silence(position, frames)?
            .packets(position, frames, fit, &mut packets);
        for packet in packets {
            segmenter.push(&packet.data, packet.samples)?;
        }
        copied.fetch_add(filled, Ordering::Relaxed);
        Ok(filled)
    }

    /// The stream's silence, made the first time `frames` from `position` need it.
    fn silence(&mut self, position: u64, frames: u64) -> Result<&mut Silence> {
        if self.silence.is_none() {
            let extra = self.extra_data.as_deref();
            let made = match self.codec {
                SourceCodec::Mp3 => Silence::mp3(self.rate, self.channels),
                SourceCodec::Aac => {
                    Silence::aac(extra.unwrap_or_default(), Some(&self.first_packet))
                }
                SourceCodec::Flac => Silence::flac(
                    flac_streaminfo(extra.unwrap_or_default()),
                    Some(&self.first_packet),
                ),
                SourceCodec::Alac => Silence::alac(extra.unwrap_or_default()),
                SourceCodec::Opus => Silence::opus(extra.unwrap_or_default()),
                SourceCodec::Other => Err("a stream copy doesn't take".to_string()),
            };
            let seconds = |frames: u64| frames as f64 / f64::from(self.rate);
            self.silence = Some(made.map_err(|stream| {
                Error::NoSilence(format!(
                    "{:.3} s missing at {:.3} s with silence in {stream}",
                    seconds(frames),
                    seconds(position)
                ))
            })?);
        }
        Ok(self.silence.as_mut().expect("the silence was just made"))
    }
}

impl Filler {
    /// The last packet, `frames` from the source's frame `position`, as silence of `missing`
    /// frames is to follow it: as it is, but for a short last frame of a FLAC stream of fixed
    /// blocks, which only a stream's last frame may be. That one is written again whole, its
    /// samples followed by as much of the silence as fills its block, so that the frames of
    /// silence after it start where their numbers place them. A last frame that doesn't decode
    /// is lost audio, and silence in full. Gives the frame and the frames it holds.
    fn complete(
        &mut self,
        source: &Source,
        last: Packet,
        position: u64,
        frames: u64,
        missing: u64,
    ) -> Result<(Vec<u8>, u64)> {
        if self.codec != SourceCodec::Flac {
            return Ok((last.data.to_vec(), frames));
        }
        let Silence::Flac(flac) = self.silence(position + frames, missing)? else {
            unreachable!("FLAC is filled with FLAC silence");
        };
        let block = u64::from(flac.block());
        if flac.variable() || frames >= block {
            return Ok((last.data.to_vec(), frames));
        }
        let samples = flac_samples(source, &last, flac.bits()).unwrap_or_default();
        let whole = block.min(frames + missing);
        Ok((flac.verbatim(position, whole as u32, &samples), whole))
    }
}

/// The samples of the FLAC frame `packet`, interleaved, at the stream's `bits`; `None` where it
/// doesn't decode.
fn flac_samples(source: &Source, packet: &Packet, bits: u32) -> Option<Vec<i32>> {
    let mut decoder = symphonia::default::get_codecs()
        .make_audio_decoder(&source.params, &AudioDecoderOptions::default())
        .ok()?;
    let buffer = decoder.decode(packet).ok()?;
    let mut samples = Vec::new();
    buffer.copy_to_vec_interleaved::<i32>(&mut samples);
    // The decoder scales samples to 32 bits.
    for sample in &mut samples {
        *sample >>= 32 - bits;
    }
    Some(samples)
}

/// The STREAMINFO of a copy of the stream of `stream_info`: the copy's frames may differ in
/// size and number from the stream's, and its audio from the stream's where silence fills it
/// or it starts or ends inside the stream, which isn't known until the copy is done. So its
/// frame sizes, total samples and MD5 are left unknown, as 0, and a stream of variable blocks
/// takes frames of silence as short as any frame may be.
fn copied_streaminfo(stream_info: &[u8], variable: bool) -> Vec<u8> {
    let mut info = stream_info.to_vec();
    if info.len() < 34 {
        return info;
    }
    if variable {
        info[..2].copy_from_slice(&(silence::MIN_FLAC_BLOCK as u16).to_be_bytes());
    }
    // The minimum and maximum frame sizes, u(24) each.
    info[4..10].fill(0);
    // The total samples, the low 4 bits of byte 13 and the 4 bytes after, then the MD5.
    info[13] &= 0xf0;
    info[14..34].fill(0);
    info
}

/// STREAMINFO's data, from a codec configuration that may hold it as a metadata block, after
/// the stream's marker.
fn flac_streaminfo(extra: &[u8]) -> &[u8] {
    let extra = extra.strip_prefix(b"fLaC").unwrap_or(extra);
    if extra.len() == 4 + 34 {
        &extra[4..]
    } else {
        extra
    }
}

/// The magic cookie of a copy of the ALAC stream of `cookie`: its maxFrameBytes, where it gives
/// one, raised to cover the frames of silence the copy may add, which store their samples whole.
fn copied_cookie(cookie: &[u8]) -> Vec<u8> {
    let mut copied = cookie.to_vec();
    let silence = Silence::alac_max_frame_bytes(cookie);
    if let (Some(field), Some(silence)) = (copied.get_mut(12..16), silence) {
        let max = u32::from_be_bytes([field[0], field[1], field[2], field[3]]);
        if max != 0 {
            let covered = max.max(u32::try_from(silence).unwrap_or(u32::MAX));
            field.copy_from_slice(&covered.to_be_bytes());
        }
    }
    copied
}

#[cfg(test)]
mod tests {
    use std::path::{
        Path,
        PathBuf,
    };

    use crate::{
        AudioCodec,
        Error,
        HLS_INIT_SEGMENT,
        HlsSegmentType,
        Output,
        Transcode,
        decode_pcm_s16,
        job::tests::{
            damaged_flac,
            declared_flac,
            flac,
            flac_frames,
            scratch,
            segments,
            tone,
            wav,
        },
    };

    /// Copies `input` into fMP4 segments in `out`, emptied first.
    fn copy(input: &Path, out: &Path) -> crate::Result<()> {
        let _ = std::fs::remove_dir_all(out);
        std::fs::create_dir_all(out).expect("HLS directory");
        let output = Output::hls(out, HlsSegmentType::FragmentedMp4, 6).codec(AudioCodec::Copy);
        Transcode::new(input, output).start()?.wait()
    }

    /// The segments in `out` after their init segment, as one file.
    fn joined(out: &Path) -> PathBuf {
        let mut bytes = std::fs::read(out.join(HLS_INIT_SEGMENT)).expect("init segment");
        for name in segments(out) {
            bytes.extend(std::fs::read(out.join(name)).expect("segment"));
        }
        let path = out.join("joined.mp4");
        std::fs::write(&path, bytes).expect("joined segments");
        path
    }

    fn asset(name: &str) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../lyra-server/tests/assets/transcoding")
            .join(name)
    }

    /// Each packet of the first audio stream `ffprobe` reads from `path`: its bytes and its
    /// duration.
    fn probed_packets(path: &Path) -> Vec<(Vec<u8>, u64)> {
        let output = std::process::Command::new("ffprobe")
            .args(["-v", "error", "-select_streams", "a:0"])
            .args([
                "-show_entries",
                "packet=pos,size,duration",
                "-of",
                "compact=p=0",
            ])
            .arg(path)
            .output()
            .expect("ffprobe runs");
        assert!(output.status.success(), "ffprobe reads {}", path.display());
        let bytes = std::fs::read(path).expect("the file");
        String::from_utf8(output.stdout)
            .expect("text")
            .lines()
            .map(|line| {
                let field = |name: &str| -> u64 {
                    line.split('|')
                        .find_map(|field| field.strip_prefix(&format!("{name}=")))
                        .and_then(|value| value.parse().ok())
                        .unwrap_or_else(|| panic!("{name} in {line}"))
                };
                let (pos, size) = (field("pos") as usize, field("size") as usize);
                (bytes[pos..pos + size].to_vec(), field("duration"))
            })
            .collect()
    }

    /// Whether a FLAC frame numbers itself by sample, and its number.
    fn flac_number(frame: &[u8]) -> (bool, u64) {
        let lead = frame[4];
        let continuations = lead.leading_ones().saturating_sub(1) as usize;
        let mut number = u64::from(lead & (0x7f >> continuations));
        for byte in &frame[5..5 + continuations] {
            number = number << 6 | u64::from(byte & 0x3f);
        }
        (frame[1] & 0x01 == 1, number)
    }

    /// The STREAMINFO the init segment in `out` gives its FLAC track.
    fn init_streaminfo(out: &Path) -> Vec<u8> {
        let init = std::fs::read(out.join(HLS_INIT_SEGMENT)).expect("init segment");
        let at = init
            .windows(4)
            .position(|window| window == b"dfLa")
            .expect("a dfLa box");
        // The box's version and flags, then the metadata block's header.
        init[at + 12..at + 12 + 34].to_vec()
    }

    /// Checks that `info`, a copy's STREAMINFO, gives the blocks `blocks` and leaves its frame
    /// sizes, total samples and MD5 unknown.
    fn assert_copied_streaminfo(info: &[u8], blocks: (u16, u16)) {
        let min = u16::from_be_bytes([info[0], info[1]]);
        let max = u16::from_be_bytes([info[2], info[3]]);
        assert_eq!((min, max), blocks, "block sizes");
        assert!(info[4..10].iter().all(|&byte| byte == 0), "frame sizes");
        assert_eq!(info[13] & 0x0f, 0, "total samples");
        assert!(
            info[14..34].iter().all(|&byte| byte == 0),
            "total samples and MD5"
        );
    }

    /// Checks that the FLAC frames of the copy in `out` hold `block` samples each but the last,
    /// and number themselves one after another from 0.
    fn assert_fixed_frames(out: &Path, block: u64) {
        let packets = probed_packets(&joined(out));
        for (index, (frame, duration)) in packets.iter().enumerate() {
            assert_eq!(flac_number(frame), (false, index as u64), "frame {index}");
            if index + 1 < packets.len() {
                assert_eq!(*duration, block, "frame {index}");
            }
        }
    }

    /// HE-AAC's segments wouldn't each decode alone, and AAC of another object type than LC
    /// has no MP4 track of chelys's.
    #[test]
    fn aac_other_than_lc_is_not_copied() {
        let dir = scratch("copy-aac-refused");
        let out = dir.join("hls");
        // aac.aac with its ADTS headers' profile made AAC Main's.
        let mut main = std::fs::read(asset("aac.aac")).expect("ADTS");
        let mut at = 0;
        while at + 7 <= main.len() {
            assert_eq!(main[at..at + 2], [0xff, 0xf1], "an ADTS header at {at}");
            main[at + 2] &= 0x3f;
            at += usize::from(main[at + 3] & 0x03) << 11
                | usize::from(main[at + 4]) << 3
                | usize::from(main[at + 5] >> 5);
        }
        std::fs::write(dir.join("main.aac"), main).expect("AAC Main");
        for (input, refused) in [
            (asset("he-aac.aac"), "HE-AAC"),
            (asset("he-aac.m4a"), "HE-AAC"),
            (dir.join("main.aac"), "audio object type 1"),
        ] {
            let result = copy(&input, &out);
            assert!(
                matches!(&result, Err(Error::InvalidOutputSpec(message)) if message.contains(refused)),
                "{}: {result:?}",
                input.display()
            );
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_copy_ending_short_of_its_length_is_filled_with_silence() {
        let dir = scratch("copy-short");
        let out = dir.join("hls");
        let rate = 44_100;
        let original = tone(rate, 4 * rate as usize);

        // 4 s ends in a frame of 272 samples, which silence makes whole before going on.
        let filled = declared_flac(&dir, rate, 4, 19);
        copy(&filled, &out).expect("filled out");
        assert_eq!(segments(&out).len(), 4);
        let decoded = decode_pcm_s16(&joined(&out), None, rate, 1, None).expect("decodes");
        assert_eq!(decoded.len(), 19 * rate as usize);
        assert_eq!(decoded[..original.len()], original[..]);
        assert!(decoded[original.len()..].iter().all(|&sample| sample == 0));
        assert_fixed_frames(&out, 4_096);
        assert_copied_streaminfo(&init_streaminfo(&out), (4_096, 4_096));

        let short = declared_flac(&dir, rate, 4, 65);
        let result = copy(&short, &out);
        assert!(matches!(result, Err(Error::Decode(_))), "{result:?}");
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_gap_in_the_copied_packets_is_filled_with_silence() {
        let dir = scratch("copy-gap");
        let rate = 48_000;
        let original = tone(rate, 10 * rate as usize);
        wav(&dir.join("tone.wav"), rate, &original);
        flac(&dir.join("tone.wav"), &dir.join("tone.flac"));
        let whole = std::fs::read(dir.join("tone.flac")).expect("FLAC");
        // Frames 40 and 41, of 4,096 samples each, go missing.
        let starts = flac_frames(&whole);
        let mut gapped = whole[..starts[40]].to_vec();
        gapped.extend_from_slice(&whole[starts[42]..]);
        std::fs::write(dir.join("gapped.flac"), &gapped).expect("gapped FLAC");

        let out = dir.join("hls");
        copy(&dir.join("gapped.flac"), &out).expect("copies");
        let decoded = decode_pcm_s16(&joined(&out), None, rate, 1, None).expect("decodes");
        let (from, to) = (40 * 4_096, 42 * 4_096);
        assert_eq!(decoded.len(), original.len());
        assert_eq!(decoded[..from], original[..from]);
        assert!(decoded[from..to].iter().all(|&sample| sample == 0));
        assert_eq!(decoded[to..], original[to..]);
        assert_fixed_frames(&out, 4_096);
        assert_copied_streaminfo(&init_streaminfo(&out), (4_096, 4_096));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A gap of a frame of 1,024 samples between two intact frames, in a stream of blocks of
    /// 1,024 to 4,096, is filled to its exact length, under half the largest block as it is,
    /// by frames numbered by the samples they start at.
    #[test]
    fn a_gap_in_variable_blocks_is_filled_to_its_length() {
        let dir = scratch("copy-variable-gap");
        let (rate, block) = (48_000, 1_024);
        let whole = std::fs::read(asset("flac-variable.flac")).expect("FLAC");
        let original =
            decode_pcm_s16(&asset("flac-variable.flac"), None, rate, 2, None).expect("decodes");
        let frames = probed_packets(&asset("flac-variable.flac"));
        assert_eq!(
            frames[..6]
                .iter()
                .map(|(_, duration)| *duration)
                .collect::<Vec<_>>(),
            [1_024, 1_024, 1_024, 1_024, 4_096, 1_024]
        );
        let start = |index: usize| {
            whole
                .windows(frames[index].0.len())
                .position(|window| window == frames[index].0)
                .expect("the frame")
        };
        // Frame 1 goes missing.
        let mut gapped = whole[..start(1)].to_vec();
        gapped.extend_from_slice(&whole[start(2)..]);
        std::fs::write(dir.join("gapped.flac"), &gapped).expect("gapped FLAC");

        let out = dir.join("hls");
        copy(&dir.join("gapped.flac"), &out).expect("copies");
        let decoded = decode_pcm_s16(&joined(&out), None, rate, 2, None).expect("decodes");
        let (from, to) = (block * 2, 2 * block * 2);
        assert_eq!(decoded.len(), original.len());
        assert_eq!(decoded[..from], original[..from]);
        assert!(decoded[from..to].iter().all(|&sample| sample == 0));
        assert_eq!(decoded[to..], original[to..]);
        let mut position = 0;
        for (index, (frame, duration)) in probed_packets(&joined(&out)).iter().enumerate() {
            assert_eq!(flac_number(frame), (true, position), "frame {index}");
            position += duration;
        }
        assert_copied_streaminfo(&init_streaminfo(&out), (16, 4_096));
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A copy that starts or ends inside the stream holds other audio than the source's, so its
    /// STREAMINFO counts no samples and gives no MD5, as one filled with silence does.
    #[test]
    fn a_copy_of_part_of_a_stream_gives_no_streaminfo_of_the_whole() {
        let dir = scratch("copy-part");
        let out = dir.join("hls");
        let source = declared_flac(&dir, 44_100, 10, 10);
        // STREAMINFO, after the marker and its block's header.
        let source_info = std::fs::read(&source).expect("FLAC")[8..42].to_vec();
        assert!(
            source_info[14..34].iter().any(|&byte| byte != 0),
            "the source counts its samples and gives its MD5"
        );
        for (start_ms, end_ms) in [(None, Some(3_000)), (Some(2_000), None)] {
            let _ = std::fs::remove_dir_all(&out);
            std::fs::create_dir_all(&out).expect("HLS directory");
            let output =
                Output::hls(&out, HlsSegmentType::FragmentedMp4, 6).codec(AudioCodec::Copy);
            Transcode::new(&source, output)
                .start_ms(start_ms)
                .end_ms(end_ms)
                .start()
                .expect("valid output")
                .wait()
                .expect("copies");
            assert_copied_streaminfo(&init_streaminfo(&out), (4_096, 4_096));
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// ADTS of channel configuration 0 gives its channels in a program_config_element() of its
    /// first raw_data_block(), which the copy keeps there as well as putting it in the init
    /// segment's configuration: ffmpeg decodes both, with no complaint, to the source's audio.
    #[test]
    fn a_copy_of_adts_keeps_the_program_its_first_packet_carries() {
        let dir = scratch("copy-pce");
        let out = dir.join("hls");
        for (name, channels) in [("aac-pce.aac", 2), ("aac-51-pce.aac", 6)] {
            copy(&asset(name), &out).expect("copies");
            let packets = probed_packets(&joined(&out));
            // ID_PCE, the first element's id_syn_ele.
            assert_eq!(
                packets[0].0[0] >> 5,
                5,
                "{name}: the first packet's program"
            );
            // ffmpeg warns of ADTS that its length is estimated, so only the copy is to decode
            // without a warning.
            let decode = |path: &Path, quiet: bool| {
                let output = std::process::Command::new("ffmpeg")
                    .args(["-nostdin", "-v", "warning", "-i"])
                    .arg(path)
                    .args(["-f", "s32le", "-"])
                    .output()
                    .expect("ffmpeg runs");
                assert!(
                    output.status.success() && (output.stderr.is_empty() || !quiet),
                    "{name}: {}",
                    String::from_utf8_lossy(&output.stderr)
                );
                output.stdout
            };
            let copied = decode(&joined(&out), true);
            let source = decode(&asset(name), false);
            assert_eq!(copied.len() % (4 * channels), 0, "{name}");
            assert!(copied.len() >= source.len(), "{name}");
            assert!(copied[..source.len()] == source[..], "{name}: the audio");
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The init segment's cookie gives a maxFrameBytes no packet of the copy exceeds, those of
    /// silence included, which store their samples whole.
    #[test]
    fn a_copy_of_alac_declares_the_largest_frame_it_holds() {
        let dir = scratch("copy-alac-max");
        let out = dir.join("hls");
        for name in ["alac-51.m4a", "alac-16.m4a"] {
            let _ = std::fs::remove_dir_all(&out);
            std::fs::create_dir_all(&out).expect("HLS directory");
            let output =
                Output::hls(&out, HlsSegmentType::FragmentedMp4, 6).codec(AudioCodec::Copy);
            Transcode::new(asset(name), output)
                .end_ms(Some(2_000))
                .start()
                .expect("valid output")
                .wait()
                .expect("copies");
            let init = std::fs::read(out.join(HLS_INIT_SEGMENT)).expect("init segment");
            // The 'alac' box within the sample entry of the same name: its version and flags,
            // then the cookie, whose maxFrameBytes is at its byte 12.
            let at = init
                .windows(4)
                .enumerate()
                .filter(|(_, window)| *window == b"alac")
                .nth(1)
                .map(|(at, _)| at)
                .expect("an 'alac' box");
            let max = u32::from_be_bytes(init[at + 16..at + 20].try_into().expect("4 bytes"));
            let largest = probed_packets(&joined(&out))
                .iter()
                .map(|(packet, _)| packet.len())
                .max()
                .expect("packets");
            assert!(
                largest <= max as usize,
                "{name}: {largest} bytes, {max} declared"
            );
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A frame of FLAC in MP4 whose CRC-16 fails is copied as silence in its place, as one of
    /// native FLAC is, and the frames around it as they are.
    #[test]
    fn a_frame_in_mp4_that_fails_its_crc_is_copied_as_silence() {
        let dir = scratch("copy-mp4-crc");
        let rate = 48_000;
        let original = tone(rate, 2 * rate as usize);
        wav(&dir.join("tone.wav"), rate, &original);
        flac(&dir.join("tone.wav"), &dir.join("tone.flac"));
        let native = std::fs::read(dir.join("tone.flac")).expect("FLAC");
        let starts = flac_frames(&native);
        let third = &native[starts[2]..starts[3]];
        let status = std::process::Command::new("ffmpeg")
            .args(["-v", "error", "-y", "-i"])
            .arg(dir.join("tone.flac"))
            .args(["-c", "copy", "-f", "mp4"])
            .arg(dir.join("tone.m4a"))
            .status()
            .expect("ffmpeg runs");
        assert!(status.success());
        let mut mp4 = std::fs::read(dir.join("tone.m4a")).expect("MP4");
        let at = mp4
            .windows(third.len())
            .position(|window| window == third)
            .expect("the third frame");
        // A bit of the frame's CRC-16.
        mp4[at + third.len() - 1] ^= 0x01;
        std::fs::write(dir.join("damaged.m4a"), &mp4).expect("MP4");
        let out = dir.join("hls");
        copy(&dir.join("damaged.m4a"), &out).expect("copies");
        let decoded = decode_pcm_s16(&joined(&out), None, rate, 1, None).expect("decodes");
        let (from, to) = (2 * 4_096, 3 * 4_096);
        assert_eq!(decoded.len(), original.len());
        assert_eq!(decoded[..from], original[..from]);
        assert!(decoded[from..to].iter().all(|&sample| sample == 0));
        assert_eq!(decoded[to..], original[to..]);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A frame whose CRC-16 fails, its header and timing intact, is copied as silence in its
    /// place, and the frames around it as they are.
    #[test]
    fn a_frame_that_fails_its_crc_is_copied_as_silence() {
        let dir = scratch("copy-crc");
        let out = dir.join("hls");
        let rate = 48_000;
        let (damaged, original) = damaged_flac(&dir, rate, 2 * rate as usize, 5);
        copy(&damaged, &out).expect("copies");
        let decoded = decode_pcm_s16(&joined(&out), None, rate, 1, None).expect("decodes");
        let (from, to) = (5 * 4_096, 6 * 4_096);
        assert_eq!(decoded.len(), original.len());
        assert_eq!(decoded[..from], original[..from]);
        assert!(decoded[from..to].iter().all(|&sample| sample == 0));
        assert_eq!(decoded[to..], original[to..]);
        assert_fixed_frames(&out, 4_096);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_gap_longer_than_silence_fills_fails_the_copy() {
        let dir = scratch("copy-long-gap");
        let rate = 8_000;
        wav(&dir.join("tone.wav"), rate, &tone(rate, 20 * rate as usize));
        flac(&dir.join("tone.wav"), &dir.join("tone.flac"));
        let whole = std::fs::read(dir.join("tone.flac")).expect("FLAC");
        // Seven seconds of 4,096-sample frames at 8 kHz go missing.
        let starts = flac_frames(&whole);
        let mut gapped = whole[..starts[5]].to_vec();
        gapped.extend_from_slice(&whole[starts[5 + 14]..]);
        std::fs::write(dir.join("gapped.flac"), &gapped).expect("gapped FLAC");

        let result = copy(&dir.join("gapped.flac"), &dir.join("hls"));
        assert!(matches!(result, Err(Error::Decode(_))), "{result:?}");
        let _ = std::fs::remove_dir_all(dir);
    }
}
