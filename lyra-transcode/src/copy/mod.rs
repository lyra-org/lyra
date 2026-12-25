// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! A source's packets as they are, in HLS renditions or in whole files. A copy into HLS keeps to
//! the rendition's length as an encode does: where the source's packets leave a gap of a
//! millisecond or more, or end short of the length, silence in the source's own codec fills it,
//! up to the most an encode fills; past that the copy fails.

mod file;
mod silence;

pub(crate) use file::copy_file;
pub use file::file_copy_fits;

use std::{
    path::Path,
    sync::atomic::{
        AtomicU64,
        Ordering,
    },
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
        0,
    );
    let extra_data = source.extra_data().map(<[u8]>::to_vec);
    let mp3_frame = if rate >= 32_000 { 1_152 } else { 576 };
    let priming = source.priming();
    if start > 0 {
        source.seek_packet(start)?;
    }
    let Some(first) = source.next_packet()? else {
        return Err(no_audio());
    };
    let HlsSetup {
        track,
        longest,
        delay,
    } = hls_setup(&source, segment_type, &first.data, priming, start)
        .map_err(Error::InvalidOutputSpec)?;
    let (mut segmenter, aac_frame) = match track {
        None => (
            Segmenter::Ts(Box::new(TsSegmenter::new(
                mp3_stream_type(rate),
                rate,
                files,
            ))),
            None,
        ),
        Some(track) => {
            let aac_frame = match &track {
                Track::Aac(config) => Some(u64::from(config.frame_samples())),
                _ => None,
            };
            (
                Segmenter::Fmp4(Box::new(Fmp4Segmenter::new(track, false, files)?)),
                aac_frame,
            )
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
    // Where on the source's timeline the segments have got to: where their first packet
    // starts, then on by each packet and each run of silence they take. Gaps too short to fill
    // alone, and what silence fit in whole frames leaves over, put them behind the source, until
    // together they make a gap that is filled.
    let mut reached = from;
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
        // AAC and MP3 frames hold a fixed number of samples, and FLAC and ALAC frames the
        // number their header gives, which a container of another timescale than the rate
        // times only to the nearest tick.
        let samples = match source.codec {
            SourceCodec::Aac => aac_frame.unwrap_or(1_024),
            SourceCodec::Mp3 => mp3_frame,
            codec => header_samples(codec, &packet.data, longest)?
                .map_or_else(|| source.packet_frames(&packet), u64::from),
        };
        if let Some(longest) = longest
            && samples > u64::from(longest)
        {
            return Err(Error::Decode(format!(
                "a {:?} packet of {samples} frames at {:.3} s, past the {longest} its stream \
                 declares",
                source.codec,
                packet_start as f64 / f64::from(rate)
            )));
        }
        copied.fetch_add(samples, Ordering::Relaxed);
        let packet_end = packet_start + samples as i64;
        if packet_end <= from {
            continue;
        }
        match held.take() {
            Some((previous, _, frames)) => segmenter.push(&previous.data, frames as u32)?,
            // Only AAC and Opus keep frames before the start, which their segments leave out:
            // the segments of other codecs would present them, out of step with their listing.
            None if packet_start < from && longest.is_some() => {
                return Err(Error::InvalidOutputSpec(format!(
                    "can't copy {:?} whose first packet starts before the copy does",
                    source.codec
                )));
            }
            None => reached = reached.min(packet_start),
        }
        let gap = (packet_start - next).max(0) as u64;
        check_gap(gap, next.max(0) as u64, rate)?;
        let behind = packet_start - reached;
        if behind > 0 && fills_gap(behind as u64, rate) {
            let at = reached.max(0) as u64;
            reached += filler.fill(&mut segmenter, at, behind as u64, Fit::Nearest, copied)? as i64;
        }
        held = Some((packet, packet_start, samples));
        reached += samples as i64;
        next = next.max(packet_end);
    }
    let Some((last, last_start, last_frames)) = held else {
        return Err(no_audio());
    };
    let missing = end.map_or(0, |end| (end as i64 - reached).max(0) as u64);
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
        let (at, missing) = (
            reached.max(0) as u64 + padded,
            missing - padded.min(missing),
        );
        if fills_gap(missing, rate) {
            filler.fill(&mut segmenter, at, missing, Fit::End, copied)?;
        }
    } else {
        segmenter.push(&last.data, last_frames as u32)?;
    }
    segmenter.finish()
}

/// How a copy into HLS segments is set up, before the segments take a packet.
struct HlsSetup {
    /// The fMP4 segments' track; `None` for MPEG-TS segments.
    track: Option<Track>,
    /// The longest packet FLAC and ALAC declare, which no packet of the copy may run past.
    longest: Option<u32>,
    /// The frames before the start that the copy keeps, of the priming before its track's start:
    /// AAC's encoder delay, which the segments' edit leaves out, and Opus's pre-skip, which its
    /// header does.
    delay: u64,
}

/// The setup of a copy of `source`'s packets from `start` into HLS segments of `segment_type`,
/// from its codec configuration, the `priming` before its track's start, and its first packet,
/// `first`, which tells how a FLAC stream numbers its frames; or why the segments can't hold
/// them.
fn hls_setup(
    source: &Source,
    segment_type: HlsSegmentType,
    first: &[u8],
    priming: u64,
    start: u64,
) -> std::result::Result<HlsSetup, String> {
    let refused = |what: &str| format!("can't copy {what}");
    let delay = match source.codec {
        SourceCodec::Aac | SourceCodec::Opus if start == 0 => priming,
        _ => 0,
    };
    let extra_data = source.extra_data();
    let longest = match source.codec {
        codec @ (SourceCodec::Flac | SourceCodec::Alac) => {
            // Their segments would present the packets before the track's start, which no edit
            // of a copy's leaves out.
            if priming > 0 {
                return Err(refused(&format!(
                    "{codec:?} whose first packet starts before its track does"
                )));
            }
            Some(
                short_packets(codec, extra_data, source.sample_rate).ok_or_else(|| {
                    refused(&format!(
                        "{codec:?} that doesn't declare its packets last under a third of a second"
                    ))
                })?,
            )
        }
        _ => None,
    };
    let track = match (segment_type, source.codec) {
        // Copied segments wouldn't each decode on their own: the source's SBR and parametric
        // stereo headers, and the values it codes in time from the frames before, fall where
        // its encoder put them, not on segment boundaries, so a player starting at a later
        // segment plays AAC-LC alone until the next header.
        (_, SourceCodec::Aac) if source.high_efficiency => return Err(refused("HE-AAC")),
        (HlsSegmentType::MpegTs, SourceCodec::Mp3) => None,
        (
            HlsSegmentType::FragmentedMp4,
            codec @ (SourceCodec::Aac | SourceCodec::Flac | SourceCodec::Alac | SourceCodec::Opus),
        ) => {
            let extra =
                extra_data.ok_or_else(|| refused("a stream without its codec configuration"))?;
            Some(match codec {
                SourceCodec::Aac => {
                    let delay = (delay > 0).then_some(delay as u32);
                    chelys::mp4::aac::Config::from_audio_specific_config(extra, delay)
                        .map(Into::into)
                        .map_err(|error| refused(&format!("AAC: {error}")))?
                }
                SourceCodec::Flac => {
                    let stream_info = flac_streaminfo(extra);
                    let variable = silence::variable_blocking(stream_info, Some(first));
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
                _ => opus_config(extra)
                    .map(Into::into)
                    .map_err(|error| refused(&format!("Opus: {error}")))?,
            })
        }
        (segment_type, codec) => {
            return Err(refused(&format!(
                "{codec:?} into {segment_type:?} segments"
            )));
        }
    };
    Ok(HlsSetup {
        track,
        longest,
        delay,
    })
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

/// The ALAC magic cookie in `extra`, a codec configuration that may hold it behind the headers
/// of a format atom and an 'alac' atom, as the earliest encoders wrote it.
pub(crate) fn alac_cookie(extra: &[u8]) -> &[u8] {
    let extra = match extra {
        [_, _, _, _, b'f', b'r', b'm', b'a', rest @ ..] => rest.get(4..).unwrap_or_default(),
        extra => extra,
    };
    match extra {
        [_, _, _, _, b'a', b'l', b'a', b'c', rest @ ..] => rest.get(4..).unwrap_or_default(),
        extra => extra,
    }
}

/// The frames the longest packet of a stream of FLAC or ALAC, `codec`, holds, as `extra`, its
/// codec configuration, declares them: STREAMINFO's maximum block size, or the magic cookie's
/// frameLength. `None` for other codecs, and where it declares none.
fn declared_packet_frames(codec: SourceCodec, extra: &[u8]) -> Option<u32> {
    let frames = match codec {
        SourceCodec::Flac => flac_streaminfo(extra)
            .get(2..4)
            .map(|max| u32::from(u16::from_be_bytes([max[0], max[1]]))),
        SourceCodec::Alac => alac_cookie(extra)
            .get(..4)
            .map(|length| u32::from_be_bytes([length[0], length[1], length[2], length[3]])),
        _ => None,
    };
    frames.filter(|&frames| frames > 0)
}

/// The frames the longest packet of a stream of FLAC or ALAC, `codec`, at `rate` holds, as
/// `extra`, its codec configuration, declares them, where they last under a third of a second;
/// `None` where they may last longer.
///
/// A copy is cut before the packet whose start lies nearest each multiple of the segment
/// duration, within half a packet of it, and listed in segments of that duration, the last of
/// what remains. It ends with the last packet that starts before its length, whole, which a
/// file longer than the length it is listed to runs on past it. So a segment lasts within a
/// packet of what it is listed as lasting, and the last within one and a half: under a third
/// of a second each, under half a second in all, which rounds to no more than the target
/// duration.
fn short_packets(codec: SourceCodec, extra: Option<&[u8]>, rate: u32) -> Option<u32> {
    declared_packet_frames(codec, extra?).filter(|&frames| u64::from(frames) * 3 < u64::from(rate))
}

/// Whether the packets of the audio at `input` copy into HLS segments of `segment_type`: whether
/// a copy from its start is set up, from the source's codec configuration and its first packet,
/// as it is before the segments take a packet.
pub fn hls_copy_fits(input: &Path, segment_type: HlsSegmentType) -> Result<bool> {
    let mut source = Source::open(input)?;
    let priming = source.priming();
    let Some(first) = source.next_packet()? else {
        return Err(no_audio());
    };
    Ok(hls_setup(&source, segment_type, &first.data, priming, 0).is_ok())
}

/// The samples a FLAC or ALAC frame, `codec`, holds as its header gives them: a FLAC frame's
/// block size, and an ALAC frame's count where it gives one and otherwise its stream's
/// `frame_length`, its longest. `None` for other codecs, and where the header doesn't tell.
fn header_samples(
    codec: SourceCodec,
    frame: &[u8],
    frame_length: Option<u32>,
) -> Result<Option<u32>> {
    Ok(match (codec, frame_length) {
        (SourceCodec::Flac, _) => crate::input::flac::block_size(frame),
        (SourceCodec::Alac, Some(frame_length)) => {
            crate::input::alac::frame_samples(frame)?.map(|count| count.unwrap_or(frame_length))
        }
        _ => None,
    })
}

/// The MP4 configuration of copied Opus whose identification header is `head`. It declares the
/// shortest packet Opus has, 2.5 ms, so that it takes a stream's packets of any length; its
/// pre-roll, the packets that make 80 ms of the shortest declared, is then more packets than a
/// stream of longer ones needs.
pub(crate) fn opus_config(
    head: &[u8],
) -> std::result::Result<chelys::mp4::opus::Config, chelys::mp4::opus::ConfigError> {
    const SHORTEST_PACKET: u32 = 120;
    chelys::mp4::opus::Config::from_id_header(head)?.shortest_packet(SHORTEST_PACKET)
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

    use aac_decoder_symphonia::AacDecoder;
    use flac_codec::encode::{
        FlacSampleWriter,
        Options,
    };
    use symphonia::core::codecs::audio::{
        AudioDecoder,
        AudioDecoderOptions,
    };

    use super::{
        header_samples,
        silence::Silence,
    };
    use crate::input::SourceCodec;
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
            short_opus,
            symphonia_packets,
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

    /// Each packet of the first audio track Symphonia reads from `path`: its bytes and its
    /// duration.
    fn packets(path: &Path) -> Vec<(Vec<u8>, u64)> {
        symphonia_packets(path)
            .1
            .into_iter()
            .map(|packet| (packet.data.to_vec(), packet.block_dur().get()))
            .collect()
    }

    /// The AAC of `path` as Symphonia reads it and aac-decoder decodes it, interleaved, with
    /// every packet decoding.
    fn aac_decoded(path: &Path) -> Vec<f32> {
        let (params, packets) = symphonia_packets(path);
        let mut decoder =
            AacDecoder::try_new(&params, &AudioDecoderOptions::default()).expect("a decoder");
        let mut samples = Vec::new();
        for (index, packet) in packets.iter().enumerate() {
            let buffer = decoder.decode(packet).unwrap_or_else(|error| {
                panic!("{}: packet {index} decodes: {error}", path.display())
            });
            let mut decoded = Vec::new();
            buffer.copy_to_vec_interleaved::<f32>(&mut decoded);
            samples.extend(decoded);
        }
        samples
    }

    /// `samples` of a mono tone at `rate` encoded by flac-codec in blocks of `block`, at `path`.
    fn flac_of_blocks(path: &Path, rate: u32, samples: usize, block: u16) {
        let options = Options::default()
            .block_size(block)
            .expect("a block size")
            .no_padding()
            .no_seektable()
            .overwrite();
        let mut writer =
            FlacSampleWriter::create(path, options, rate, 16, 1, None).expect("a FLAC writer");
        let pcm: Vec<i32> = tone(rate, samples).into_iter().map(i32::from).collect();
        writer.write(&pcm).expect("FLAC encodes");
        writer.finalize().expect("FLAC encodes");
    }

    /// The FLAC frames `frames`, of the stream whose STREAMINFO is `stream_info`, in MP4 at
    /// `path`.
    fn flac_in_mp4<'a>(
        path: &Path,
        stream_info: &[u8],
        frames: impl IntoIterator<Item = &'a [u8]>,
    ) {
        let config =
            chelys::mp4::flac::Config::from_streaminfo(stream_info).expect("a FLAC configuration");
        let mut writer = chelys::mp4::Writer::new(config);
        for frame in frames {
            writer.push(frame).expect("a FLAC frame");
        }
        let mut file = Vec::new();
        writer.finish(None, &mut file).expect("an MP4 file");
        std::fs::write(path, file).expect("MP4");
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
        let packets = packets(&joined(out));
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
            assert!(
                !crate::hls_copy_fits(&input, HlsSegmentType::FragmentedMp4).expect("reads"),
                "{}",
                input.display()
            );
            let result = copy(&input, &out);
            assert!(
                matches!(&result, Err(Error::InvalidOutputSpec(message)) if message.contains(refused)),
                "{}: {result:?}",
                input.display()
            );
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// MP3 is copied into MPEG-TS segments alone, and the other codecs into fMP4 alone.
    #[test]
    fn copies_fit_the_segments_of_their_codec() {
        use HlsSegmentType::{
            FragmentedMp4,
            MpegTs,
        };
        for (name, segment_type, fits) in [
            ("mp3-cbr.mp3", MpegTs, true),
            ("mp3-cbr.mp3", FragmentedMp4, false),
            ("aac.m4a", FragmentedMp4, true),
            ("aac.m4a", MpegTs, false),
            ("opus-stereo.opus", FragmentedMp4, true),
            ("alac-16.m4a", FragmentedMp4, true),
            ("vorbis-stereo.ogg", FragmentedMp4, false),
        ] {
            assert_eq!(
                crate::hls_copy_fits(&asset(name), segment_type).expect("reads"),
                fits,
                "{name} into {segment_type:?}"
            );
        }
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
        let frames = packets(&asset("flac-variable.flac"));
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
        for (index, (frame, duration)) in packets(&joined(&out)).iter().enumerate() {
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
        let source = declared_flac(&dir, 48_000, 10, 10);
        // STREAMINFO, after the marker and its block's header.
        let source_info = std::fs::read(&source).expect("FLAC")[8..42].to_vec();
        assert!(
            source_info[14..34].iter().any(|&byte| byte != 0),
            "the source counts its samples and gives its MD5"
        );
        // From 2.048 s, the start of the source's block 24.
        for (start_ms, end_ms) in [(None, Some(3_000)), (Some(2_048), None)] {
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
    /// segment's configuration: every packet of both decodes, to the source's audio.
    #[test]
    fn a_copy_of_adts_keeps_the_program_its_first_packet_carries() {
        let dir = scratch("copy-pce");
        let out = dir.join("hls");
        for (name, channels) in [("aac-pce.aac", 2), ("aac-51-pce.aac", 6)] {
            copy(&asset(name), &out).expect("copies");
            let packets = packets(&joined(&out));
            // ID_PCE, the first element's id_syn_ele.
            assert_eq!(
                packets[0].0[0] >> 5,
                5,
                "{name}: the first packet's program"
            );
            let copied = aac_decoded(&joined(&out));
            let source = aac_decoded(&asset(name));
            assert_eq!(copied.len() % channels, 0, "{name}");
            assert!(copied.len() >= source.len(), "{name}");
            assert!(copied[..source.len()] == source[..], "{name}: the audio");
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The length each segment in `out` of fMP4 at `rate` presents, decoded on its own after
    /// the init segment.
    fn presented(out: &Path, rate: u32) -> Vec<f64> {
        let init = std::fs::read(out.join(HLS_INIT_SEGMENT)).expect("init segment");
        segments(out)
            .iter()
            .map(|name| {
                let path = out.with_file_name(format!("lone-{name}.mp4"));
                let segment = std::fs::read(out.join(name)).expect("segment");
                std::fs::write(&path, [init.as_slice(), &segment].concat()).expect("segment");
                let decoded = decode_pcm_s16(&path, None, rate, 1, None).expect("decodes");
                decoded.len() as f64 / f64::from(rate)
            })
            .collect()
    }

    /// FLAC and ALAC whose packets may last a third of a second or longer, such as FLAC of
    /// blocks of 32,768 samples or ALAC of frames of 4,096 at 8 kHz, would be cut further from
    /// where their playlist lists them than the target duration allows, so they aren't copied.
    #[test]
    fn flac_and_alac_of_packets_of_a_third_of_a_second_or_longer_are_not_copied() {
        let dir = scratch("copy-long-packets");
        let blocks = |name: &str, block: u16| {
            let path = dir.join(name);
            flac_of_blocks(&path, 8_000, 92_000, block);
            path
        };
        for (input, fits) in [
            (blocks("blocks.flac", 32_768), false),
            (blocks("long.flac", 3_789), false),
            (blocks("third.flac", 2_667), false),
            (blocks("under.flac", 2_666), true),
            (asset("alac-8k.m4a"), false),
            (asset("alac-16k.m4a"), true),
        ] {
            let name = input.display();
            assert_eq!(
                crate::hls_copy_fits(&input, HlsSegmentType::FragmentedMp4).expect("reads"),
                fits,
                "{name}"
            );
            let result = copy(&input, &dir.join("hls"));
            if fits {
                result.unwrap_or_else(|error| panic!("{name}: {error}"));
            } else {
                assert!(
                    matches!(&result, Err(Error::InvalidOutputSpec(message)) if message.contains("a third of a second")),
                    "{name}: {result:?}"
                );
            }
        }
        assert!(
            crate::hls_copy_fits(&asset("flac-variable.flac"), HlsSegmentType::FragmentedMp4)
                .expect("reads")
        );
        assert!(
            crate::hls_copy_fits(&asset("aac.m4a"), HlsSegmentType::FragmentedMp4).expect("reads")
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A copy whose packets last just under a third of a second is cut where every segment,
    /// the last included, lasts within half a second of its nominal listing and rounds to no
    /// more than its target duration: of a file as long as its listing, and of one that runs
    /// on 2 s past it, whose last packet the copy takes whole.
    #[test]
    fn a_copy_of_packets_under_a_third_of_a_second_keeps_to_its_target_duration() {
        let dir = scratch("copy-short-packets");
        let input = dir.join("blocks.flac");
        let rate = 8_000;
        let out = dir.join("hls");
        let lengths = [
            6_501, 11_800, 12_000, 12_400, 12_499, 18_000, 18_250, 18_500, 20_000,
        ];
        for (end_ms, file_ms) in lengths
            .into_iter()
            .flat_map(|end_ms| [(end_ms, end_ms), (end_ms, end_ms + 2_000)])
        {
            let label = format!("{end_ms} ms of {file_ms}");
            flac_of_blocks(
                &input,
                rate,
                (file_ms * u64::from(rate) / 1000) as usize,
                2_666,
            );
            let _ = std::fs::remove_dir_all(&out);
            std::fs::create_dir_all(&out).expect("HLS directory");
            let output =
                || Output::hls(&out, HlsSegmentType::FragmentedMp4, 6).codec(AudioCodec::Copy);
            let listed = output()
                .hls_segments(Some((rate, 1)), None, end_ms)
                .expect("listed segments");
            Transcode::new(&input, output())
                .end_ms(Some(end_ms))
                .start()
                .expect("valid output")
                .wait()
                .expect("copies");
            let presented = presented(&out, rate);
            assert_eq!(presented.len(), listed.seconds.len(), "{label}");
            for (presented, listed_seconds) in presented.iter().zip(&listed.seconds) {
                assert!(
                    (presented - listed_seconds).abs() < 0.5,
                    "{label}: {presented} s listed as {listed_seconds} s"
                );
                assert!(
                    presented.round() as u64 <= listed.target_seconds(),
                    "{label}: {presented} s under a target of {}",
                    listed.target_seconds()
                );
            }
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The segments of a copy of FLAC or ALAC have no edit to leave out frames before the
    /// copy's start, which a first packet starting before it would hold, out of step with the
    /// listing: FLAC in MP4 whose edit starts 329 ms into a first frame of 330 ms isn't copied,
    /// nor is FLAC copied from inside a frame.
    #[test]
    fn flac_whose_first_packet_starts_before_the_copy_is_not_copied() {
        let dir = scratch("copy-early-packet");
        let input = dir.join("blocks.flac");
        flac_of_blocks(&input, 8_000, 64_000, 2_640);
        assert!(crate::hls_copy_fits(&input, HlsSegmentType::FragmentedMp4).expect("reads"));
        let edited = asset("flac-edited.m4a");
        assert!(!crate::hls_copy_fits(&edited, HlsSegmentType::FragmentedMp4).expect("reads"));

        let out = dir.join("hls");
        for (input, start_ms) in [(&edited, None), (&input, Some(1_000))] {
            let _ = std::fs::remove_dir_all(&out);
            std::fs::create_dir_all(&out).expect("HLS directory");
            let output =
                Output::hls(&out, HlsSegmentType::FragmentedMp4, 6).codec(AudioCodec::Copy);
            let result = Transcode::new(input, output)
                .start_ms(start_ms)
                .start()
                .expect("valid output")
                .wait();
            assert!(
                matches!(&result, Err(Error::InvalidOutputSpec(message)) if message.contains("starts before")),
                "{}: {result:?}",
                input.display()
            );
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A copy of Opus keeps the packets of its pre-skip, which its header still leaves out,
    /// however many there are: here four of 20 ms, which a pre-skip of 80 ms holds whole, so
    /// that it decodes to the source's audio from its start.
    #[test]
    fn a_copy_of_opus_keeps_the_packets_of_its_pre_skip() {
        let dir = scratch("copy-pre-skip");
        let mut bytes = std::fs::read(asset("opus-stereo.opus")).expect("Opus");
        let head = bytes
            .windows(8)
            .position(|window| window == b"OpusHead")
            .expect("an identification header");
        bytes[head + 10..head + 12].copy_from_slice(&3_840u16.to_le_bytes());
        // The first page, its CRC computed again over the page with the CRC's field zeroed.
        let segments = usize::from(bytes[26]);
        let size = 27
            + segments
            + bytes[27..27 + segments]
                .iter()
                .map(|&len| usize::from(len))
                .sum::<usize>();
        bytes[22..26].fill(0);
        let crc = crate::mux::crc32_from(0, &bytes[..size]);
        bytes[22..26].copy_from_slice(&crc.to_le_bytes());
        let input = dir.join("long.opus");
        std::fs::write(&input, &bytes).expect("Opus");

        let out = dir.join("hls");
        copy(&input, &out).expect("copies");
        let source = decode_pcm_s16(&input, None, 48_000, 2, None).expect("decodes");
        let copied = decode_pcm_s16(&joined(&out), None, 48_000, 2, None).expect("decodes");
        // The copy keeps the last packet whole, past the end the source's last page gives.
        assert!(
            copied.len() >= source.len(),
            "{} for {}",
            copied.len(),
            source.len()
        );
        assert!(
            copied[..source.len()] == source[..],
            "the copy decodes to the source's audio"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Opus of packets shorter than 20 ms, which the segments' track takes as it does any.
    #[test]
    fn opus_of_packets_shorter_than_20_ms_is_copied() {
        let dir = scratch("copy-short-opus");
        let input = dir.join("short.opus");
        short_opus(&input);
        let out = dir.join("hls");
        copy(&input, &out).expect("copies");
        let source: Vec<_> = packets(&input).into_iter().map(|(data, _)| data).collect();
        let copied: Vec<_> = packets(&joined(&out))
            .into_iter()
            .map(|(data, _)| data)
            .collect();
        assert_eq!(copied, source);
        let _ = std::fs::remove_dir_all(dir);
    }

    /// FLAC and ALAC frames are timed by the samples their headers give, whole, rather than by
    /// a container whose timescale times them only to the nearest tick: 100 ticks of 3 kHz
    /// for a frame of 8 kHz audio give 266.67 samples, which rounded down would lose one in
    /// every three frames to the copy's timeline.
    #[test]
    fn flac_and_alac_frames_are_timed_by_their_headers() {
        let flac = [0xff, 0xf8, 0xc9, 0x18, 0x00];
        assert_eq!(
            header_samples(SourceCodec::Flac, &flac, None).expect("whole"),
            Some(4_096)
        );
        let alac = |count: Option<u32>| {
            let flagged = count.map_or(0, |count| 1 << 44 | u64::from(count) << 9);
            flagged.to_be_bytes()
        };
        let timed = |frame: &[u8]| header_samples(SourceCodec::Alac, frame, Some(4_096));
        assert_eq!(timed(&alac(Some(267))).expect("whole"), Some(267));
        assert_eq!(timed(&alac(None)).expect("whole"), Some(4_096));
        assert_eq!(
            timed(&[0x80; 8]).expect("whole"),
            None,
            "a data stream element"
        );
        assert!(timed(&alac(Some(267))[..5]).is_err());
        assert_eq!(
            header_samples(SourceCodec::Aac, &flac, Some(1_024)).expect("whole"),
            None
        );
    }

    /// Gaps each too short to fill, between packets of FLAC of variable blocks, are filled once
    /// together they make one, so that the copy reaches every segment its length lists: here
    /// 750 frames of 64 samples at 8 kHz, 7 apart, which would make 6 s, and its length 6.656.
    #[test]
    fn gaps_too_short_to_fill_are_filled_once_they_add_up() {
        let dir = scratch("copy-short-gaps");
        let rate = 8_000;
        let mut info = vec![0x00, 0x10, 0x00, 0x40, 0, 0, 0, 0, 0, 0];
        // The rate, u(20), the channels less one, u(3), the bits less one, u(5), and the count
        // of samples, u(36), left unknown; then the MD5.
        info.extend((u64::from(rate) << 44 | 15 << 36).to_be_bytes());
        info.extend([0; 16]);
        let Ok(Silence::Flac(frames)) = Silence::flac(&info, Some(&[0xff, 0xf9])) else {
            panic!("FLAC frames of silence");
        };
        let mut file = b"fLaC\x80\x00\x00\x22".to_vec();
        file.extend(&info);
        for index in 0..750 {
            file.extend(frames.frame(index * 71, 64));
        }
        let input = dir.join("gapped.flac");
        std::fs::write(&input, &file).expect("FLAC");

        let out = dir.join("hls");
        std::fs::create_dir_all(&out).expect("HLS directory");
        let output = || Output::hls(&out, HlsSegmentType::FragmentedMp4, 6).codec(AudioCodec::Copy);
        let end_ms = 6_656;
        let listed = output()
            .hls_segments(Some((rate, 1)), None, end_ms)
            .expect("listed segments");
        assert_eq!(listed.seconds.len(), 2);
        Transcode::new(&input, output())
            .end_ms(Some(end_ms))
            .start()
            .expect("valid output")
            .wait()
            .expect("copies");
        assert_eq!(segments(&out).len(), 2);
        let decoded = decode_pcm_s16(&joined(&out), None, rate, 1, None).expect("decodes");
        let length = (end_ms * u64::from(rate) / 1000) as usize;
        assert!(
            decoded.len().abs_diff(length) < 64,
            "{} frames for {length}",
            decoded.len()
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A packet that holds more than the longest its stream declares fails the copy, the
    /// stream's last as any other, whether its container or its header tells: FLAC in MP4, as
    /// FLAC's own reader doesn't read such frames, of variable blocks where its STREAMINFO
    /// declares none over 1,024, and of fixed blocks of 2,048 samples but a last frame of 4,096;
    /// and ALAC whose last frame's header gives more than its cookie's frame length.
    #[test]
    fn a_packet_past_the_longest_its_stream_declares_fails_the_copy() {
        let dir = scratch("copy-past-longest");
        let mut info = std::fs::read(asset("flac-variable.flac")).expect("FLAC")[8..42].to_vec();
        // STREAMINFO's maximum block size, after the minimum.
        info[2..4].copy_from_slice(&1_024u16.to_be_bytes());
        let frames = packets(&asset("flac-variable.flac"));
        let frames = frames.iter().map(|(frame, _)| frame.as_slice());
        flac_in_mp4(&dir.join("variable.m4a"), &info, frames);

        let rate = 44_100;
        flac_of_blocks(&dir.join("narrow.flac"), rate, 20_480, 2_048);
        flac_of_blocks(&dir.join("wide.flac"), rate, 49_152, 4_096);
        let narrow = std::fs::read(dir.join("narrow.flac")).expect("FLAC");
        let wide = std::fs::read(dir.join("wide.flac")).expect("FLAC");
        let (narrow_starts, wide_starts) = (flac_frames(&narrow), flac_frames(&wide));
        // The narrow stream's first 9 frames, then the wide one's frame 9, numbered the same.
        let spliced = narrow_starts[..10]
            .windows(2)
            .map(|frame| &narrow[frame[0]..frame[1]])
            .chain([&wide[wide_starts[9]..wide_starts[10]]]);
        flac_in_mp4(&dir.join("spliced.m4a"), &narrow[8..42], spliced);

        for (name, longest) in [("variable", 1_024), ("spliced", 2_048)] {
            let mp4 = dir.join(format!("{name}.m4a"));
            let result = copy(&mp4, &dir.join("hls"));
            assert!(
                matches!(&result, Err(Error::Decode(message)) if message.contains(&format!("past the {longest}"))),
                "{name}: {result:?}"
            );
        }

        // ALAC whose last frame, of 2,944 samples, says in its header it holds 4,097, past the
        // 4,096 of its cookie, though its container times it as it holds.
        let mut bytes = std::fs::read(asset("alac-16k.m4a")).expect("ALAC");
        let (last, frames) = packets(&asset("alac-16k.m4a")).pop().expect("packets");
        assert_eq!(frames, 2_944);
        assert_eq!(
            crate::input::alac::frame_samples(&last).expect("whole"),
            Some(Some(2_944))
        );
        let at = bytes
            .windows(last.len())
            .position(|window| window == last)
            .expect("the last frame");
        let head = u64::from_be_bytes(bytes[at..at + 8].try_into().expect("8 bytes"));
        let head = head & !(u64::from(u32::MAX) << 9) | 4_097 << 9;
        bytes[at..at + 8].copy_from_slice(&head.to_be_bytes());
        let alac = dir.join("partial.m4a");
        std::fs::write(&alac, &bytes).expect("ALAC");
        let result = copy(&alac, &dir.join("hls"));
        assert!(
            matches!(&result, Err(Error::Decode(message)) if message.contains("4097 frames")),
            "ALAC: {result:?}"
        );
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
            let largest = packets(&joined(&out))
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
        let frames = starts
            .iter()
            .zip(starts[1..].iter().copied().chain([native.len()]))
            .map(|(&start, end)| &native[start..end]);
        flac_in_mp4(&dir.join("tone.m4a"), &native[8..42], frames);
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
        let rate = 16_000;
        wav(&dir.join("tone.wav"), rate, &tone(rate, 20 * rate as usize));
        flac(&dir.join("tone.wav"), &dir.join("tone.flac"));
        let whole = std::fs::read(dir.join("tone.flac")).expect("FLAC");
        // Over seven seconds of 4,096-sample frames at 16 kHz go missing.
        let starts = flac_frames(&whole);
        let mut gapped = whole[..starts[5]].to_vec();
        gapped.extend_from_slice(&whole[starts[5 + 28]..]);
        std::fs::write(dir.join("gapped.flac"), &gapped).expect("gapped FLAC");

        let result = copy(&dir.join("gapped.flac"), &dir.join("hls"));
        assert!(matches!(result, Err(Error::Decode(_))), "{result:?}");
        let _ = std::fs::remove_dir_all(dir);
    }
}
