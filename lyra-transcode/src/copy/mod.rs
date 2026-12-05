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

use silence::{
    Fit,
    Silence,
};

use crate::{
    Error,
    Result,
    input::{
        Source,
        SourceCodec,
    },
    job::{
        MAX_SILENCE_SECONDS,
        ends_short,
        fills_gap,
        mp3_stream_type,
        skips,
    },
    mux::{
        hls::{
            Fmp4Segmenter,
            SegmentFiles,
            Segmenter,
            TsSegmenter,
        },
        ts::{
            AdtsHeader,
            StreamType,
        },
    },
    output::{
        HlsSegmentType,
        HlsTarget,
    },
};

/// Copies the source's packets into `segments` HLS segments, from the packet that holds `start`
/// to the last that starts before `end`, with silence where packets are missing before `end`.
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
    let mut segmenter = match (segment_type, source.codec) {
        // Copied segments wouldn't each decode on their own: the source's SBR and parametric
        // stereo headers, and the values it codes in time from the frames before, fall where
        // its encoder put them, not on segment boundaries, so a player starting at a later
        // segment plays AAC-LC alone until the next header.
        (_, SourceCodec::Aac) if source.high_efficiency => return Err(refused("HE-AAC")),
        (HlsSegmentType::MpegTs, SourceCodec::Aac) => {
            // The header names the stream's own channel configuration, which one with its own
            // program, or none, lacks.
            let header = match extra_data.as_deref() {
                Some(config) => AdtsHeader::from_audio_specific_config(config),
                None => (source.params.channels.as_ref())
                    .and_then(|channels| AdtsHeader::lc(rate, channels.count())),
            }
            .ok_or_else(|| refused("AAC without a channel configuration ADTS gives"))?;
            Segmenter::Ts(TsSegmenter::new(
                StreamType::AdtsAac,
                rate,
                Some(header),
                files,
            ))
        }
        (HlsSegmentType::MpegTs, SourceCodec::Mp3) => {
            Segmenter::Ts(TsSegmenter::new(mp3_stream_type(rate), rate, None, files))
        }
        (
            HlsSegmentType::FragmentedMp4,
            codec @ (SourceCodec::Flac | SourceCodec::Alac | SourceCodec::Opus),
        ) => {
            let extra = extra_data
                .as_deref()
                .ok_or_else(|| refused("a stream without its codec configuration"))?;
            let track = match codec {
                SourceCodec::Flac => {
                    chelys::mp4::flac::Config::from_streaminfo(flac_streaminfo(extra))
                        .map(Into::into)
                        .map_err(|error| refused(&format!("FLAC: {error}")))?
                }
                SourceCodec::Alac => chelys::mp4::alac::Config::from_magic_cookie(extra)
                    .map(Into::into)
                    .map_err(|error| refused(&format!("ALAC: {error}")))?,
                _ => chelys::mp4::opus::Config::from_id_header(extra)
                    .map(Into::into)
                    .map_err(|error| refused(&format!("Opus: {error}")))?,
            };
            Segmenter::Fmp4(Fmp4Segmenter::new(track, false, files)?)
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
        first_frame: None,
        silence: None,
    };
    if start > 0 {
        source.seek_packet(start);
    }
    let max_silence = MAX_SILENCE_SECONDS * u64::from(rate);
    // The source frame the copy continues from.
    let mut next = start;
    while let Some(packet) = source.next_packet()? {
        stop()?;
        let packet_start = source.packet_start(&packet);
        if end.is_some_and(|end| packet_start >= end as i64) {
            break;
        }
        let samples = match source.codec {
            SourceCodec::Aac => 1_024,
            SourceCodec::Mp3 => mp3_frame,
            _ => source.packet_frames(&packet),
        };
        copied.fetch_add(samples, Ordering::Relaxed);
        let packet_end = packet_start + samples as i64;
        if packet_end <= start as i64 {
            continue;
        }
        filler
            .first_frame
            .get_or_insert_with(|| packet.data.to_vec());
        let gap = u64::try_from(packet_start)
            .unwrap_or(0)
            .saturating_sub(next);
        if gap > max_silence {
            return Err(skips(gap, next, rate));
        }
        if fills_gap(gap, rate) {
            let filled = filler.fill(&mut segmenter, next, gap, Fit::Nearest, copied)?;
            next += filled;
        }
        segmenter.push(&packet.data, samples as u32)?;
        next = next.max(packet_end as u64);
    }
    if let Some(end) = end {
        let missing = end.saturating_sub(next);
        if missing > max_silence {
            let _ = segmenter.finish();
            return Err(ends_short(missing, rate));
        }
        if fills_gap(missing, rate) {
            filler.fill(&mut segmenter, next, missing, Fit::End, copied)?;
        }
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
    /// The first packet copied, which tells how a FLAC stream numbers its frames.
    first_frame: Option<Vec<u8>>,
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
        let filled =
            self.silence(position, frames)?
                .packets(position, frames, fit, &mut packets)?;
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
                SourceCodec::Aac => Silence::aac(self.rate, self.channels, extra),
                SourceCodec::Flac => Silence::flac(
                    flac_streaminfo(extra.unwrap_or_default()),
                    self.first_frame.as_deref(),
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
            declared_flac,
            flac,
            flac_frames,
            scratch,
            segments,
            tone,
            wav,
        },
    };

    /// A stream the encoders make no silence in fails the fill, with what rules its silence out.
    #[test]
    fn a_fill_without_silence_names_the_stream_it_fails_on() {
        let format = alac_encoder::FormatDescription::alac(44_100.0, 4_096, 2, 16);
        let mut cookie = alac_encoder::AlacEncoder::new(&format).magic_cookie();
        cookie[7] = 12;
        let mut filler = super::Filler {
            codec: crate::input::SourceCodec::Alac,
            rate: 44_100,
            channels: 2,
            extra_data: Some(cookie),
            first_frame: None,
            silence: None,
        };
        let error = filler
            .silence(44_100, 22_050)
            .err()
            .expect("no ALAC silence");
        assert!(matches!(error, Error::NoSilence(_)), "{error:?}");
        assert_eq!(
            error.to_string(),
            "can't fill 0.500 s missing at 1.000 s with silence in ALAC with the Rice parameters \
             pb 40, mb 12, kb 14, not the encoder's pb 40, mb 10, kb 14"
        );
    }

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

    #[test]
    fn aac_an_adts_header_misdescribes_is_not_copied() {
        let dir = scratch("copy-aac-refused");
        let out = dir.join("hls");
        for (name, refused) in [
            ("he-aac.aac", "HE-AAC"),
            // A program_config_element() gives their channels.
            ("aac-51-pce.aac", "channel configuration"),
            ("aac-pce.aac", "channel configuration"),
        ] {
            let _ = std::fs::remove_dir_all(&out);
            std::fs::create_dir_all(&out).expect("HLS directory");
            let input = Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../lyra-server/tests/assets/transcoding")
                .join(name);
            let output = Output::hls(&out, HlsSegmentType::MpegTs, 6).codec(AudioCodec::Copy);
            let result = Transcode::new(&input, output)
                .start()
                .expect("starts")
                .wait();
            assert!(
                matches!(&result, Err(Error::InvalidOutputSpec(message)) if message.contains(refused)),
                "{name}: {result:?}"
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

        let filled = declared_flac(&dir, rate, 4, 10);
        copy(&filled, &out).expect("filled out");
        assert_eq!(segments(&out).len(), 2);
        let decoded = decode_pcm_s16(&joined(&out), None, rate, 1, None).expect("decodes");
        assert_eq!(decoded.len(), 10 * rate as usize);
        assert_eq!(decoded[..original.len()], original[..]);
        assert!(decoded[original.len()..].iter().all(|&sample| sample == 0));

        let short = declared_flac(&dir, rate, 4, 11);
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
