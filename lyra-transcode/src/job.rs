// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! A transcode: a file's audio from one frame to another, decoded, mixed to the output's
//! channels, resampled to its rate and written through its encoder, on a thread of its own.

use std::{
    num::NonZeroU32,
    panic::{
        AssertUnwindSafe,
        catch_unwind,
    },
    path::{
        Path,
        PathBuf,
    },
    sync::{
        Arc,
        Condvar,
        Mutex,
        MutexGuard,
        atomic::{
            AtomicBool,
            AtomicU64,
            Ordering,
        },
    },
    thread::JoinHandle,
    time::{
        Duration,
        Instant,
    },
};

use chelys::aac::Framing;

use crate::{
    Error,
    Result,
    encode::{
        self,
        PacketEncoder,
        Settings,
        aac::Aac,
        alac::Alac,
        flac::Flac,
        mp3::Mp3,
        opus::{
            self,
            Opus,
        },
    },
    format::{
        AudioCodec,
        AudioFormat,
    },
    input::Source,
    layout::{
        Layout,
        Remix,
    },
    mux::{
        AudioWriter,
        hls::{
            Fmp4Segmenter,
            HlsWriter,
            SegmentFiles,
            Segmenter,
            TsSegmenter,
        },
        mp4::{
            FragmentedMp4Writer,
            Mp4Encoder,
            Mp4Writer,
        },
        ogg,
        pcm::{
            Container,
            PcmWriter,
        },
        raw::FramedWriter,
        ts::StreamType,
    },
    output::{
        HlsSegmentType,
        HlsTarget,
        Output,
        Target,
        hls_segment_count,
    },
    resample::{
        Quality,
        Resampler,
        resampled_frames,
    },
    sink::ByteSink,
};

/// The frames a run of silence is written in.
const SILENCE_FRAMES: u64 = 4_096;
/// The most silence a transcode writes where the source's audio is missing, in seconds: in a
/// gap its packets leave, as where one fails to decode, or at the end of an HLS rendition whose
/// source ends short of its length. Past it the source is taken as broken.
pub(crate) const MAX_SILENCE_SECONDS: u64 = 6;

pub struct Transcode {
    input: PathBuf,
    start_ms: Option<u64>,
    end_ms: Option<u64>,
    output: Output,
}

impl Transcode {
    pub fn new(input: impl Into<PathBuf>, output: Output) -> Self {
        Self {
            input: input.into(),
            start_ms: None,
            end_ms: None,
            output,
        }
    }

    /// Where the output starts: the source's first frame at or after `start_ms`.
    pub fn start_ms(mut self, start_ms: Option<u64>) -> Self {
        self.start_ms = start_ms;
        self
    }

    /// Where the output ends: before the source's first frame at or after `end_ms`. An HLS
    /// rendition is as long as from its start to `end_ms`, or to the end of the source's
    /// length without one, whatever the audio decodes to.
    pub fn end_ms(mut self, end_ms: Option<u64>) -> Self {
        self.end_ms = end_ms;
        self
    }

    /// Starts the transcode on a thread of its own, once its output is found valid.
    pub fn start(self) -> Result<TranscodeHandle> {
        self.output.validate()?;
        Ok(TranscodeHandle::start(self))
    }
}

/// Decodes `input` up to `end_ms`, mixed to `channels` and resampled to `sample_rate_hz` as a
/// fingerprint is computed from it, into signed 16-bit samples, interleaved. Decoding stops
/// with [`Error::Timeout`] once `deadline` passes.
pub fn decode_pcm_s16(
    input: &Path,
    end_ms: Option<u64>,
    sample_rate_hz: u32,
    channels: u32,
    deadline: Option<Instant>,
) -> Result<Vec<i16>> {
    let mut source = Source::open(input)?;
    let rate = source.sample_rate;
    let settings = Settings {
        codec: AudioCodec::PcmS16Le,
        sample_rate: sample_rate_hz,
        channels: channels.max(1) as usize,
        bits: 16,
        rate: None,
    };
    let mut samples = Vec::new();
    let writer = SamplesWriter(&mut samples);
    let range = Range {
        start: 0,
        end: end_ms.map(|ms| frame_at(ms, rate)),
        fill_to: None,
    };
    let stop = || match deadline {
        Some(deadline) if Instant::now() >= deadline => Err(Error::Timeout),
        _ => Ok(()),
    };
    decode(&mut source, range, &stop, &AtomicU64::new(0), |layout| {
        Pipeline::new(
            &settings,
            Quality::Fingerprint,
            Box::new(writer),
            layout,
            rate,
        )
    })?;
    Ok(samples)
}

/// Samples kept as signed 16-bit integers.
struct SamplesWriter<'a>(&'a mut Vec<i16>);

impl AudioWriter for SamplesWriter<'_> {
    fn write(&mut self, pcm: &[f32]) -> Result<()> {
        self.0
            .extend(pcm.iter().map(|&sample| encode::to_int(sample, 16) as i16));
        Ok(())
    }

    fn finish(self: Box<Self>) -> Result<()> {
        Ok(())
    }
}

/// Where a transcode's thread is.
enum Outcome {
    Running,
    Ended(Result<()>),
    /// Ended, its outcome given out.
    Given,
}

/// What a transcode's thread shares with its handle.
struct Shared {
    outcome: Mutex<Outcome>,
    ended: Condvar,
    /// The source's frames decoded, or copied, so far.
    frames: AtomicU64,
}

#[must_use = "dropping a TranscodeHandle aborts the transcode and waits for its thread to exit"]
pub struct TranscodeHandle {
    thread: Option<JoinHandle<()>>,
    abort: Arc<AtomicBool>,
    shared: Arc<Shared>,
}

impl TranscodeHandle {
    fn start(transcode: Transcode) -> Self {
        let abort = Arc::new(AtomicBool::new(false));
        let shared = Arc::new(Shared {
            outcome: Mutex::new(Outcome::Running),
            ended: Condvar::new(),
            frames: AtomicU64::new(0),
        });
        let thread = {
            let abort = abort.clone();
            let shared = shared.clone();
            std::thread::spawn(move || {
                let outcome =
                    catch_unwind(AssertUnwindSafe(|| run(transcode, &abort, &shared.frames)))
                        .unwrap_or(Err(Error::Panicked));
                *shared.outcome.lock().unwrap_or_else(|e| e.into_inner()) = Outcome::Ended(outcome);
                shared.ended.notify_all();
            })
        };
        Self {
            thread: Some(thread),
            abort,
            shared,
        }
    }

    pub fn wait(mut self) -> Result<()> {
        let shared = self.shared.clone();
        let outcome = shared.outcome.lock().unwrap_or_else(|e| e.into_inner());
        let outcome = shared
            .ended
            .wait_while(outcome, |outcome| matches!(outcome, Outcome::Running))
            .unwrap_or_else(|e| e.into_inner());
        self.give(outcome).unwrap_or(Ok(()))
    }

    /// Whether the transcode has stopped, by finishing, failing or being aborted.
    pub fn is_finished(&self) -> bool {
        !matches!(
            *self
                .shared
                .outcome
                .lock()
                .unwrap_or_else(|e| e.into_inner()),
            Outcome::Running
        )
    }

    /// The source's frames decoded, or copied, so far: the transcode's progress, which an
    /// output that holds what it encodes until the end doesn't show.
    pub fn frames_decoded(&self) -> u64 {
        self.shared.frames.load(Ordering::Relaxed)
    }

    /// The transcode's outcome, if it ends within `timeout`. It is given once; a later call
    /// gives `Ok`.
    pub fn wait_completion_timeout(&mut self, timeout: Duration) -> Option<Result<()>> {
        let shared = self.shared.clone();
        let outcome = shared.outcome.lock().unwrap_or_else(|e| e.into_inner());
        let (outcome, _) = shared
            .ended
            .wait_timeout_while(outcome, timeout, |outcome| {
                matches!(outcome, Outcome::Running)
            })
            .unwrap_or_else(|e| e.into_inner());
        self.give(outcome)
    }

    /// The outcome of a transcode that has ended, once its thread has exited.
    fn give(&mut self, mut outcome: MutexGuard<'_, Outcome>) -> Option<Result<()>> {
        let result = match std::mem::replace(&mut *outcome, Outcome::Given) {
            Outcome::Running => {
                *outcome = Outcome::Running;
                return None;
            }
            Outcome::Ended(result) => result,
            Outcome::Given => Ok(()),
        };
        drop(outcome);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
        Some(result)
    }

    /// Stops the transcode, and gives its outcome if it stops within `timeout`.
    pub fn abort_with_timeout(mut self, timeout: Duration) -> Result<()> {
        self.abort.store(true, Ordering::SeqCst);
        let Some(result) = self.wait_completion_timeout(timeout) else {
            let _ = self.thread.take();
            return Err(Error::Timeout);
        };
        result
    }
}

impl Drop for TranscodeHandle {
    fn drop(&mut self) {
        self.abort.store(true, Ordering::SeqCst);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

/// The source's first frame at or after `ms`.
fn frame_at(ms: u64, sample_rate: u32) -> u64 {
    (u128::from(ms) * u128::from(sample_rate)).div_ceil(1000) as u64
}

/// The source's frames a transcode takes: from `start` to before `end`, and silence after the
/// audio to `fill_to`.
#[derive(Clone, Copy)]
struct Range {
    start: u64,
    end: Option<u64>,
    fill_to: Option<u64>,
}

fn run(transcode: Transcode, abort: &AtomicBool, frames: &AtomicU64) -> Result<()> {
    let Transcode {
        input,
        start_ms,
        end_ms,
        output,
    } = transcode;
    let mut source = Source::open(&input)?;
    let rate = source.sample_rate;
    let start = start_ms.map_or(0, |ms| frame_at(ms, rate));
    let mut end = end_ms.map(|ms| frame_at(ms, rate));
    // An HLS rendition's playlist lists the segments of its length, which its segments are to
    // have exactly: the source's frames are cut there, and silence fills them out where the
    // decoder ends short of it.
    let (fill_to, segments) = match &output.target {
        Target::Hls(target) => {
            end = end.or(source.frames);
            let length_ms = end_ms
                .or_else(|| Some(source.frames? * 1000 / u64::from(rate)))
                .map(|end_ms| end_ms.saturating_sub(start_ms.unwrap_or(0)));
            let count = length_ms.map(|ms| hls_segment_count(ms, target.segment_seconds));
            (end, count)
        }
        Target::Bytes(_) => {
            // A file ends where its source does, whatever later end it is asked for.
            if let (Some(asked), Some(frames)) = (end, source.frames) {
                end = Some(asked.min(frames));
            }
            // A fragmented MP4 stream declares its length where it is known, so that it
            // presents no padding after it, and is cut and filled out to it as a rendition is.
            if fragmented_mp4_stream(&output) {
                end = end.or(source.frames);
                (end, None)
            } else {
                (None, None)
            }
        }
    };
    let stop = || {
        if abort.load(Ordering::Relaxed) {
            Err(Error::Aborted)
        } else {
            Ok(())
        }
    };
    if output.resolved_codec() == AudioCodec::Copy {
        let Target::Hls(target) = output.target else {
            return Err(Error::InvalidOutputSpec(
                "a stream is copied only into HLS segments".to_string(),
            ));
        };
        return crate::copy::copy_hls(source, target, start, end, segments, &stop, frames);
    }
    let expected = end.map(|end| end.saturating_sub(start));
    let source_bits = source.bits_per_sample;
    let range = Range {
        start,
        end,
        fill_to,
    };
    decode(&mut source, range, &stop, frames, |layout| {
        let settings = Settings::resolve(&output, rate, layout.count(), source_bits);
        let expected = expected.map(|frames| resampled_frames(frames, rate, settings.sample_rate));
        let writer = writer(output, &settings, rate, expected, segments)?;
        Pipeline::new(&settings, Quality::Listening, writer, layout, rate)
    })
}

/// Decodes `range` of `source` through the pipeline `pipeline` makes for the source's layout.
/// Where packets are missing or fail to decode, the gap they leave is filled with silence, so
/// that what follows keeps its time.
fn decode<'a>(
    source: &mut Source,
    range: Range,
    stop: &dyn Fn() -> Result<()>,
    decoded_frames: &AtomicU64,
    pipeline: impl FnOnce(&Layout) -> Result<Pipeline<'a>>,
) -> Result<()> {
    let Range {
        start,
        end,
        fill_to,
    } = range;
    if start > 0 {
        source.seek(start)?;
    }
    let rate = source.sample_rate;
    let max_silence = MAX_SILENCE_SECONDS * u64::from(rate);
    let fills = |gap: u64| fills_gap(gap, rate);
    let skips = |gap: u64, at: u64| skips(gap, at, rate);
    let mut make = Some(pipeline);
    let mut pipeline: Option<Pipeline> = None;
    // The source frame the output continues from.
    let mut next = start;
    let mut samples = Vec::new();
    while let Some(decoded) = source.next()? {
        stop()?;
        let channels = decoded.layout.count();
        if channels == 0 {
            continue;
        }
        let frames = decoded.samples.len() / channels;
        decoded_frames.fetch_add(frames as u64, Ordering::Relaxed);
        let position = decoded.position;
        let past_end = end.filter(|&end| position >= end as i64);
        let from = (start as i64 - position).clamp(0, frames as i64) as usize;
        let to = end.map_or(frames, |end| {
            (end as i64 - position).clamp(0, frames as i64) as usize
        });
        if from >= to && past_end.is_none() {
            continue;
        }
        let pipeline = match &mut pipeline {
            Some(pipeline) => pipeline,
            None => pipeline.insert(make.take().expect("a pipeline")(decoded.layout)?),
        };
        // Where the audio resumes, or the output ends before it does.
        let first = past_end.unwrap_or((position + from as i64) as u64);
        let gap = first.saturating_sub(next);
        if gap > max_silence {
            return Err(skips(gap, next));
        }
        if fills(gap) {
            pipeline.silence(gap, decoded.layout, stop)?;
            next = first;
        }
        if past_end.is_some() {
            break;
        }
        samples.clear();
        samples.extend(
            decoded.samples[from * channels..to * channels]
                .iter()
                .map(|&sample| if sample.is_finite() { sample } else { 0.0 }),
        );
        pipeline.push(&samples, decoded.layout)?;
        next = first.max(next) + (to - from) as u64;
    }
    let mut pipeline = match pipeline {
        Some(pipeline) => pipeline,
        None => {
            let layout = match source.layout() {
                layout if layout.count() > 0 => layout.clone(),
                _ => return Err(Error::NoAudioStream),
            };
            make.take().expect("a pipeline")(&layout)?
        }
    };
    let layout = pipeline.from.clone();
    // Packets at the end that failed to decode leave a gap no later audio closes.
    if let Some(lost_to) = source.lost_to() {
        let lost_to = end.map_or(lost_to, |end| lost_to.min(end));
        let gap = lost_to.saturating_sub(next);
        if gap > max_silence {
            pipeline.finish()?;
            return Err(skips(gap, next));
        }
        if fills(gap) {
            pipeline.silence(gap, &layout, stop)?;
            next = lost_to;
        }
    }
    if let Some(fill_to) = fill_to {
        let missing = fill_to.saturating_sub(next);
        if missing > max_silence {
            pipeline.finish()?;
            return Err(ends_short(missing, rate));
        }
        pipeline.silence(missing, &layout, stop)?;
    }
    pipeline.finish()
}

/// Whether a gap of `frames` in audio at `rate` is filled with silence: one under a millisecond
/// is taken as rounding in the container's timestamps.
pub(crate) fn fills_gap(frames: u64, rate: u32) -> bool {
    frames * 1000 >= u64::from(rate)
}

/// Decoded audio's way to its writer: mixed to the encoder's channels, then resampled.
struct Pipeline<'a> {
    from: Layout,
    to: Layout,
    remix: Remix,
    resampler: Option<Resampler>,
    writer: Box<dyn AudioWriter + 'a>,
    mixed: Vec<f32>,
    resampled: Vec<f32>,
}

impl<'a> Pipeline<'a> {
    fn new(
        settings: &Settings,
        quality: Quality,
        writer: Box<dyn AudioWriter + 'a>,
        layout: &Layout,
        source_rate: u32,
    ) -> Result<Self> {
        let to = encode::layout(settings.codec, settings.channels);
        let resampler = if settings.sample_rate == source_rate {
            None
        } else {
            Some(Resampler::new(
                source_rate,
                settings.sample_rate,
                settings.channels,
                quality,
            )?)
        };
        Ok(Self {
            from: layout.clone(),
            remix: Remix::new(layout, &to),
            to,
            resampler,
            writer,
            mixed: Vec::new(),
            resampled: Vec::new(),
        })
    }

    fn push(&mut self, samples: &[f32], layout: &Layout) -> Result<()> {
        if *layout != self.from {
            self.remix = Remix::new(layout, &self.to);
            self.from = layout.clone();
        }
        self.mixed.clear();
        self.remix.apply(samples, &mut self.mixed);
        match &mut self.resampler {
            Some(resampler) => {
                self.resampled.clear();
                resampler.process(&self.mixed, &mut self.resampled)?;
                if self.resampled.is_empty() {
                    return Ok(());
                }
                self.writer.write(&self.resampled)
            }
            None => self.writer.write(&self.mixed),
        }
    }

    /// Pushes `frames` frames of silence in `layout`.
    fn silence(
        &mut self,
        mut frames: u64,
        layout: &Layout,
        stop: &dyn Fn() -> Result<()>,
    ) -> Result<()> {
        let mut samples = Vec::new();
        while frames > 0 {
            stop()?;
            let run = frames.min(SILENCE_FRAMES);
            samples.clear();
            samples.resize(run as usize * layout.count(), 0.0);
            self.push(&samples, layout)?;
            frames -= run;
        }
        Ok(())
    }

    fn finish(mut self) -> Result<()> {
        if let Some(resampler) = &mut self.resampler {
            self.resampled.clear();
            resampler.finish(&mut self.resampled)?;
            if !self.resampled.is_empty() {
                self.writer.write(&self.resampled)?;
            }
        }
        self.writer.finish()
    }
}

/// The writer of `output`, of audio as `settings` give it. `expected` is the frames it will
/// take, and `segments` the HLS segments they make, where known.
fn writer(
    output: Output,
    settings: &Settings,
    source_rate: u32,
    expected: Option<u64>,
    segments: Option<u64>,
) -> Result<Box<dyn AudioWriter>> {
    let layout = encode::layout(settings.codec, settings.channels);
    let sink = match output.target {
        Target::Hls(target) => {
            return hls_writer(target, settings, source_rate, expected, segments);
        }
        Target::Bytes(destination) => ByteSink::new(destination, output.streaming),
    };
    let codec = settings.codec;
    let format = output
        .format
        .or_else(|| codec.preferred_format())
        .ok_or_else(|| Error::InvalidOutputSpec(format!("no container for {}", codec.as_str())))?;
    let pcm = |sink, container| -> Result<Box<dyn AudioWriter>> {
        Ok(Box::new(PcmWriter::new(
            sink,
            container,
            settings.sample_rate,
            &layout,
            settings.bits,
        )?))
    };
    Ok(match (format, codec) {
        (AudioFormat::Mp3, AudioCodec::Mp3) => {
            let encoder = Mp3::new(settings, sink.rewritable(), None)?;
            Box::new(FramedWriter::new(encoder, sink)?)
        }
        (AudioFormat::Aac, AudioCodec::Aac) if output.streaming => {
            Box::new(FramedWriter::new(Aac::new(settings, Framing::Adts)?, sink)?)
        }
        (AudioFormat::Flac, AudioCodec::Flac) => {
            Box::new(FramedWriter::new(Flac::new(settings)?, sink)?)
        }
        (AudioFormat::Ogg, AudioCodec::Vorbis) => Box::new(ogg::VorbisWriter::new(settings, sink)?),
        (AudioFormat::Ogg | AudioFormat::Opus, AudioCodec::Opus) => Box::new(ogg::OpusWriter::new(
            Opus::new(settings, source_rate)?,
            sink,
        )?),
        (AudioFormat::Ogg, AudioCodec::Flac) => {
            Box::new(ogg::FlacWriter::new(Flac::new(settings)?, sink)?)
        }
        (
            AudioFormat::Aac | AudioFormat::M4a | AudioFormat::Alac,
            AudioCodec::Aac | AudioCodec::Alac,
        ) => {
            let encoder = match codec {
                AudioCodec::Aac => Mp4Encoder::Aac(Box::new(Aac::new(settings, Framing::Raw)?)),
                _ => Mp4Encoder::Alac(Box::new(Alac::new(settings)?)),
            };
            if output.streaming {
                Box::new(FragmentedMp4Writer::new(encoder, expected, sink)?)
            } else {
                Box::new(Mp4Writer::new(encoder, settings.channels, sink)?)
            }
        }
        (AudioFormat::Wav, AudioCodec::PcmS16Le | AudioCodec::PcmS24Le) => {
            pcm(sink, Container::Wave)?
        }
        (AudioFormat::Aiff, AudioCodec::PcmS16Be | AudioCodec::PcmS24Be) => {
            pcm(sink, Container::Aiff)?
        }
        (format, codec) => {
            return Err(Error::InvalidOutputSpec(format!(
                "{} does not hold {}",
                format.as_str(),
                codec.as_str()
            )));
        }
    })
}

/// Whether `output` is streamed as fragmented MP4, as [`writer`] streams an MP4 format.
fn fragmented_mp4_stream(output: &Output) -> bool {
    let codec = output.resolved_codec();
    matches!(output.target, Target::Bytes(_))
        && output.streaming
        && matches!(
            output.format.or_else(|| codec.preferred_format()),
            Some(AudioFormat::M4a | AudioFormat::Alac)
        )
        && matches!(codec, AudioCodec::Aac | AudioCodec::Alac)
}

fn hls_writer(
    target: HlsTarget,
    settings: &Settings,
    source_rate: u32,
    expected: Option<u64>,
    segments: Option<u64>,
) -> Result<Box<dyn AudioWriter>> {
    let rate = settings.sample_rate;
    let period = target.segment_seconds.max(1) * rate;
    let segment_type = target.segment_type;
    let (encoder, segmenter) = match (segment_type, settings.codec) {
        (HlsSegmentType::MpegTs, AudioCodec::Aac) => (
            Box::new(Aac::new(settings, Framing::Adts)?) as Box<dyn PacketEncoder>,
            Segmenter::Ts(TsSegmenter::new(
                StreamType::AdtsAac,
                rate,
                None,
                SegmentFiles::new(target, expected, segments, rate),
            )),
        ),
        (HlsSegmentType::MpegTs, AudioCodec::Mp3) => (
            Box::new(Mp3::new(settings, false, NonZeroU32::new(period))?) as Box<dyn PacketEncoder>,
            Segmenter::Ts(TsSegmenter::new(
                mp3_stream_type(rate),
                rate,
                None,
                SegmentFiles::new(target, expected, segments, rate),
            )),
        ),
        (
            HlsSegmentType::FragmentedMp4,
            codec @ (AudioCodec::Flac | AudioCodec::Alac | AudioCodec::Opus),
        ) => {
            let (encoder, timescale) = match codec {
                AudioCodec::Flac => (Mp4Encoder::Flac(Flac::new(settings)?), rate),
                AudioCodec::Alac => (Mp4Encoder::Alac(Box::new(Alac::new(settings)?)), rate),
                _ => (
                    Mp4Encoder::Opus(Opus::new(settings, source_rate)?),
                    opus::TIMESCALE,
                ),
            };
            let length = expected.map(|frames| frames * u64::from(timescale / rate));
            let files = SegmentFiles::new(target, length, segments, timescale);
            // Opus presents its input after the pre-skip, and its last segment leaves out the
            // padding after the input's length.
            let trim = codec == AudioCodec::Opus;
            let segmenter = Fmp4Segmenter::new(encoder.track()?, trim, files)?;
            (
                Box::new(encoder) as Box<dyn PacketEncoder>,
                Segmenter::Fmp4(segmenter),
            )
        }
        (segment_type, codec) => {
            return Err(Error::InvalidOutputSpec(format!(
                "no HLS {segment_type:?} segments of {}",
                codec.as_str()
            )));
        }
    };
    Ok(Box::new(HlsWriter::new(encoder, segmenter)))
}

pub(crate) fn mp3_stream_type(sample_rate: u32) -> StreamType {
    if sample_rate >= 32_000 {
        StreamType::Mpeg1Audio
    } else {
        StreamType::Mpeg2Audio
    }
}

/// The failure of audio at `rate` that skips `gap` frames from frame `at`, more than silence
/// fills.
pub(crate) fn skips(gap: u64, at: u64, rate: u32) -> Error {
    Error::Decode(format!(
        "the audio skips {:.1} s at {:.1} s",
        gap as f64 / f64::from(rate),
        at as f64 / f64::from(rate)
    ))
}

pub(crate) fn ends_short(missing: u64, rate: u32) -> Error {
    Error::Decode(format!(
        "the audio ends {:.1} s short of its length",
        missing as f64 / f64::from(rate)
    ))
}

#[cfg(test)]
pub(crate) mod tests {
    use std::{
        fs::File,
        io::Write,
    };

    use super::*;

    #[test]
    fn ranges_start_at_the_first_frame_at_or_after_their_time() {
        assert_eq!(frame_at(0, 44_100), 0);
        assert_eq!(frame_at(1, 44_100), 45);
        assert_eq!(frame_at(1_000, 44_100), 44_100);
    }

    /// A directory of its own for `test`, emptied.
    pub(crate) fn scratch(test: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("lyra-transcode-{test}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("scratch directory");
        dir
    }

    /// A mono 16-bit WAVE file of `samples` at `rate`.
    pub(crate) fn wav(path: &Path, rate: u32, samples: &[i16]) {
        let data_len = (samples.len() * 2) as u32;
        let mut bytes = Vec::new();
        bytes.extend_from_slice(b"RIFF");
        bytes.extend_from_slice(&(36 + data_len).to_le_bytes());
        bytes.extend_from_slice(b"WAVEfmt ");
        bytes.extend_from_slice(&16u32.to_le_bytes());
        bytes.extend_from_slice(&1u16.to_le_bytes());
        bytes.extend_from_slice(&1u16.to_le_bytes());
        bytes.extend_from_slice(&rate.to_le_bytes());
        bytes.extend_from_slice(&(rate * 2).to_le_bytes());
        bytes.extend_from_slice(&2u16.to_le_bytes());
        bytes.extend_from_slice(&16u16.to_le_bytes());
        bytes.extend_from_slice(b"data");
        bytes.extend_from_slice(&data_len.to_le_bytes());
        for sample in samples {
            bytes.extend_from_slice(&sample.to_le_bytes());
        }
        std::fs::write(path, bytes).expect("WAVE file");
    }

    pub(crate) fn tone(rate: u32, frames: usize) -> Vec<i16> {
        (0..frames)
            .map(|n| {
                let t = n as f64 / f64::from(rate);
                ((t * 440.0 * std::f64::consts::TAU).sin() * 12_000.0) as i16
            })
            .collect()
    }

    /// `input` encoded as native FLAC at `path`.
    pub(crate) fn flac(input: &Path, path: &Path) {
        let output = Output::seekable(File::create(path).expect("FLAC file"))
            .audio_format(AudioFormat::Flac);
        Transcode::new(input, output)
            .start()
            .expect("valid output")
            .wait()
            .expect("FLAC encode");
    }

    #[test]
    fn audio_after_a_frame_that_fails_to_decode_keeps_its_time() {
        let dir = scratch("damaged-frame");
        let rate = 44_100;
        let original = tone(rate, 10 * rate as usize);
        wav(&dir.join("tone.wav"), rate, &original);
        flac(&dir.join("tone.wav"), &dir.join("tone.flac"));
        let mut damaged = std::fs::read(dir.join("tone.flac")).expect("FLAC");
        let middle = damaged.len() / 2;
        for byte in &mut damaged[middle..middle + 64] {
            *byte = !*byte;
        }
        std::fs::write(dir.join("damaged.flac"), &damaged).expect("damaged FLAC");

        let decoded =
            decode_pcm_s16(&dir.join("damaged.flac"), None, rate, 1, None).expect("decodes");
        assert_eq!(decoded.len(), original.len());
        let differs: Vec<usize> = (0..original.len())
            .filter(|&n| decoded[n] != original[n])
            .collect();
        let (first, last) = (differs[0], differs[differs.len() - 1]);
        assert!(
            last - first < rate as usize / 2,
            "only the damaged frames differ: {first}..={last}"
        );
        assert!(
            decoded[first..=last].iter().all(|&sample| sample == 0),
            "they are silent"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    fn hls_flac(input: &Path, dir: &Path) -> Result<()> {
        let output = Output::hls(dir, HlsSegmentType::FragmentedMp4, 6).codec(AudioCodec::Flac);
        Transcode::new(input, output).start()?.wait()
    }

    pub(crate) fn segments(dir: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(dir)
            .expect("segments")
            .map(|entry| {
                entry
                    .expect("entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .filter(|name| name.starts_with("segment-"))
            .collect();
        names.sort();
        names
    }

    #[test]
    fn gaps_of_a_millisecond_or_more_are_filled() {
        assert!(!fills_gap(44, 44_100));
        assert!(fills_gap(45, 44_100));
        assert!(!fills_gap(47, 48_000));
        assert!(fills_gap(48, 48_000));
        assert!(fills_gap(1, 1_000));
    }

    /// Where each frame of native FLAC `flac` starts, by the frame numbers in its headers.
    pub(crate) fn flac_frames(flac: &[u8]) -> Vec<usize> {
        let first = (4..flac.len())
            .find(|&at| flac[at] == 0xff && flac[at + 1] == 0xf8)
            .expect("a first frame");
        // The channels and sample size, which the last frame shares with the first as it
        // doesn't the block size.
        let layout = flac[first + 3];
        let mut starts = vec![first];
        for number in 1u8..0x80 {
            let next = (starts[starts.len() - 1] + 1..flac.len().saturating_sub(4)).find(|&at| {
                flac[at..at + 2] == [0xff, 0xf8] && flac[at + 3..at + 5] == [layout, number]
            });
            match next {
                Some(at) => starts.push(at),
                None => break,
            }
        }
        starts
    }

    /// A FLAC of `frames` of a tone at `rate` whose frame `damaged` fails to decode, in `dir`.
    fn damaged_flac(dir: &Path, rate: u32, frames: usize, damaged: usize) -> (PathBuf, Vec<i16>) {
        let original = tone(rate, frames);
        wav(&dir.join("tone.wav"), rate, &original);
        flac(&dir.join("tone.wav"), &dir.join("tone.flac"));
        let mut flac = std::fs::read(dir.join("tone.flac")).expect("FLAC");
        let starts = flac_frames(&flac);
        let end = starts.get(damaged + 1).copied().unwrap_or(flac.len());
        for byte in &mut flac[starts[damaged] + 16..end - 2] {
            *byte = !*byte;
        }
        let path = dir.join("damaged.flac");
        std::fs::write(&path, &flac).expect("damaged FLAC");
        (path, original)
    }

    #[test]
    fn a_frame_that_fails_to_decode_just_before_the_end_is_filled() {
        let dir = scratch("damaged-before-end");
        let rate = 48_000;
        // The third block of 4,096 ends at 256 ms, where the fourth starts.
        let (damaged, _) = damaged_flac(&dir, rate, rate as usize, 2);
        let decoded = decode_pcm_s16(&damaged, Some(256), rate, 1, None).expect("decodes");
        assert_eq!(decoded.len(), 3 * 4_096);
        assert!(decoded[2 * 4_096..].iter().all(|&sample| sample == 0));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_last_packet_that_fails_to_decode_is_filled() {
        let dir = scratch("damaged-last");
        let rate = 44_100;
        let original = tone(rate, 10 * 4_096 + 1_000);
        wav(&dir.join("tone.wav"), rate, &original);
        let path = dir.join("tone.m4a");
        let output = Output::seekable(File::create(&path).expect("M4A file"))
            .audio_format(AudioFormat::M4a)
            .codec(AudioCodec::Alac);
        Transcode::new(dir.join("tone.wav"), output)
            .start()
            .expect("valid output")
            .wait()
            .expect("ALAC encode");
        // The last packet is the end of the media data, which the sample table delimits.
        let mut m4a = std::fs::read(&path).expect("M4A");
        let mut at = 0;
        let mdat_end = loop {
            let size = u32::from_be_bytes(m4a[at..at + 4].try_into().expect("a box size")) as usize;
            if &m4a[at + 4..at + 8] == b"mdat" {
                break at + size;
            }
            at += size;
        };
        for byte in &mut m4a[mdat_end - 200..mdat_end] {
            *byte = !*byte;
        }
        std::fs::write(&path, &m4a).expect("damaged M4A");

        let decoded = decode_pcm_s16(&path, None, rate, 1, None).expect("decodes");
        assert_eq!(decoded.len(), original.len());
        assert_eq!(decoded[..10 * 4_096], original[..10 * 4_096]);
        assert!(decoded[10 * 4_096..].iter().all(|&sample| sample == 0));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_tail_of_half_a_second_or_less_joins_the_last_segment() {
        let dir = scratch("tail");
        let rate = 48_000;
        let out = dir.join("hls");
        for (ms, count) in [(6_001, 1), (6_500, 1), (6_501, 2)] {
            wav(&dir.join("tone.wav"), rate, &tone(rate, ms * 48));
            let _ = std::fs::remove_dir_all(&out);
            std::fs::create_dir_all(&out).expect("HLS directory");
            hls_flac(&dir.join("tone.wav"), &out).expect("HLS encode");
            assert_eq!(segments(&out).len(), count, "{ms} ms");
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// Whether the first MP3 frame of MPEG-TS segment `ts` begins its main data in itself.
    fn begins_its_main_data(ts: &[u8]) -> bool {
        let payload = ts
            .chunks(188)
            .filter(|packet| packet[1] & 0x40 != 0)
            .map(|packet| match packet[3] & 0x30 {
                0x30 => &packet[5 + usize::from(packet[4])..],
                _ => &packet[4..],
            })
            .find(|payload| payload.starts_with(&[0, 0, 1]))
            .expect("a PES packet");
        let frame = &payload[9 + usize::from(payload[8])..];
        assert_eq!(frame[0], 0xff, "an MP3 frame");
        let side_info = if frame[1] & 0x01 == 0 { 6 } else { 4 };
        (u16::from(frame[side_info]) << 1 | u16::from(frame[side_info + 1] >> 7)) == 0
    }

    #[test]
    fn mp3_segments_begin_at_the_encoders_independent_frames() {
        let dir = scratch("mp3-independent");
        let rate = 44_100;
        let out = dir.join("hls");
        for (ms, count) in [(6_001, 1), (12_200, 2)] {
            wav(&dir.join("tone.wav"), rate, &tone(rate, ms * 441 / 10));
            let _ = std::fs::remove_dir_all(&out);
            std::fs::create_dir_all(&out).expect("HLS directory");
            let output = Output::hls(&out, HlsSegmentType::MpegTs, 6).codec(AudioCodec::Mp3);
            Transcode::new(dir.join("tone.wav"), output)
                .start()
                .expect("valid output")
                .wait()
                .expect("HLS encode");
            let names = segments(&out);
            assert_eq!(names.len(), count, "{ms} ms");
            for name in &names[1..] {
                let ts = std::fs::read(out.join(name)).expect("segment");
                assert!(begins_its_main_data(&ts), "{name} of {ms} ms");
            }
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A streamed MP4 file declares the length the source or the range gives, so that a player
    /// that honours it presents the input and none of the padding after it; it is cut and filled
    /// out to that length.
    #[test]
    fn a_streamed_mp4_file_declares_its_length() {
        let dir = scratch("streamed-length");
        let rate = 44_100;
        let stream = |source: &str, output: AudioFormat, codec: AudioCodec, end_ms| {
            let path = dir.join(format!("stream.{}", output.extension()));
            let file = std::fs::File::create(&path).expect("stream file");
            let output = Output::stream(file)
                .streaming()
                .audio_format(output)
                .codec(codec);
            Transcode::new(dir.join(source), output)
                .end_ms(end_ms)
                .start()
                .expect("valid output")
                .wait()
                .unwrap_or_else(|error| panic!("{source} to {codec:?} to {end_ms:?}: {error}"));
            std::fs::read(&path).expect("stream")
        };
        // The MovieExtendsHeaderBox's fragment_duration, in samples.
        let declared = |bytes: &[u8]| {
            let mehd = bytes.windows(4).position(|window| window == b"mehd")?;
            Some(match bytes[mehd + 4] {
                0 => u64::from(u32::from_be_bytes(
                    bytes[mehd + 8..mehd + 12].try_into().expect("4 bytes"),
                )),
                _ => u64::from_be_bytes(bytes[mehd + 8..mehd + 16].try_into().expect("8 bytes")),
            })
        };
        wav(&dir.join("tone.wav"), rate, &tone(rate, rate as usize));
        let adts = stream("tone.wav", AudioFormat::Aac, AudioCodec::Aac, None);
        std::fs::write(dir.join("tone.aac"), adts).expect("ADTS file");
        let cases = [
            ("tone.wav", None, Some(44_100)),
            ("tone.wav", Some(1), Some(45)),
            // An end past the source's, which it counts, is the source's.
            ("tone.wav", Some(1_500), Some(44_100)),
            ("tone.wav", Some(10_000), Some(44_100)),
            // An ADTS stream's length is only estimated from its bitrate.
            ("tone.aac", None, None),
            ("tone.aac", Some(500), Some(22_050)),
        ];
        for codec in [AudioCodec::Aac, AudioCodec::Alac] {
            for (source, end_ms, length) in cases {
                let bytes = stream(source, AudioFormat::M4a, codec, end_ms);
                assert_eq!(
                    declared(&bytes),
                    length,
                    "{source} to {codec:?} to {end_ms:?}"
                );
            }
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    /// A FLAC whose STREAMINFO declares `declared_seconds` of the `seconds` of tone it holds.
    pub(crate) fn declared_flac(
        dir: &Path,
        rate: u32,
        seconds: usize,
        declared_seconds: u64,
    ) -> PathBuf {
        wav(
            &dir.join("tone.wav"),
            rate,
            &tone(rate, seconds * rate as usize),
        );
        flac(&dir.join("tone.wav"), &dir.join("tone.flac"));
        // STREAMINFO's total samples, the low 36 bits of its bytes 13 to 17.
        let mut flac = std::fs::read(dir.join("tone.flac")).expect("FLAC");
        let info = 8;
        let total = declared_seconds * u64::from(rate);
        flac[info + 13] = (flac[info + 13] & 0xf0) | ((total >> 32) as u8 & 0x0f);
        flac[info + 14..info + 18].copy_from_slice(&(total as u32).to_be_bytes());
        let path = dir.join("declared.flac");
        std::fs::write(&path, &flac).expect("FLAC");
        path
    }

    #[test]
    fn a_rendition_is_as_long_as_its_end_whatever_its_file_holds() {
        let dir = scratch("rendition-end");
        let rate = 44_100;
        wav(&dir.join("tone.wav"), rate, &tone(rate, 5 * rate as usize));
        let out = dir.join("hls");
        for (end_ms, fills) in [(10_000, true), (12_000, false)] {
            let _ = std::fs::remove_dir_all(&out);
            std::fs::create_dir_all(&out).expect("HLS directory");
            let output =
                Output::hls(&out, HlsSegmentType::FragmentedMp4, 6).codec(AudioCodec::Flac);
            let result = Transcode::new(dir.join("tone.wav"), output)
                .end_ms(Some(end_ms))
                .start()
                .expect("valid output")
                .wait();
            if fills {
                result.expect("filled out");
                assert_eq!(segments(&out).len(), 2);
            } else {
                assert!(matches!(result, Err(Error::Decode(_))), "{result:?}");
            }
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_source_far_shorter_than_its_declared_length_fails_rather_than_fill_it() {
        let dir = scratch("short-source");
        let declared = declared_flac(&dir, 44_100, 1, 3_600);
        let out = dir.join("hls");
        std::fs::create_dir_all(&out).expect("HLS directory");
        let result = hls_flac(&declared, &out);
        assert!(matches!(result, Err(Error::Decode(_))), "{result:?}");
        assert_eq!(segments(&out), ["segment-00000.m4s"]);
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn a_panic_in_the_transcode_ends_it_with_an_error() {
        struct Panics;

        impl Write for Panics {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                panic!("the output panics");
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let dir = scratch("panic");
        wav(&dir.join("tone.wav"), 8_000, &tone(8_000, 8_000));
        let output = Output::stream(Panics).audio_format(AudioFormat::Wav);
        let mut handle = Transcode::new(dir.join("tone.wav"), output)
            .start()
            .expect("valid output");
        let outcome = handle.wait_completion_timeout(Duration::from_secs(30));
        assert!(matches!(outcome, Some(Err(Error::Panicked))), "{outcome:?}");
        assert!(handle.is_finished());
        let _ = std::fs::remove_dir_all(dir);
    }
}
