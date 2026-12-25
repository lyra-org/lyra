// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use rubato::{
    Async,
    Fft,
    FixedAsync,
    FixedSync,
    Indexing,
    Resampler as _,
    SincInterpolationParameters,
    SincInterpolationType,
    WindowFunction,
    audioadapter_buffers::direct::InterleavedSlice,
};

use crate::{
    Error,
    Result,
};

const CHUNK_FRAMES: usize = 1024;

/// How closely a resampler's filter follows the ideal one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Quality {
    /// For listening: rubato's FFT resampler, exact for the ratio of two whole rates.
    Listening,
    /// For fingerprinting, as Chromaprint's resampler does it: a short filter cut off at 80%
    /// of the band, linearly interpolated.
    Fingerprint,
}

const FINGERPRINT_FILTER: SincInterpolationParameters = SincInterpolationParameters {
    sinc_len: 16,
    f_cutoff: Some(0.8),
    oversampling_factor: 256,
    interpolation: SincInterpolationType::Linear,
    window: WindowFunction::Blackman2,
};

/// The frames that `frames` at `from_hz` make at `to_hz`, as [`Resampler`] makes them: the
/// nearest whole number, the greater where two are as near.
pub(crate) fn resampled_frames(frames: u64, from_hz: u32, to_hz: u32) -> u64 {
    let (from, to) = (u128::from(from_hz), u128::from(to_hz));
    ((2 * u128::from(frames) * to + from) / (2 * from)) as u64
}

/// Converts interleaved audio from one sample rate to another, its output as long as the input
/// at the new rate, the filter's delay left out.
///
/// At listening quality the input is extended past each end by its point reflection there, so
/// that the filter rings no more at the ends than within, rather than at a step to silence.
pub(crate) struct Resampler {
    inner: Box<dyn rubato::Resampler<f32>>,
    channels: usize,
    from_hz: u32,
    to_hz: u32,
    /// The frames of reflection past each end of the input.
    edge: usize,
    /// Whether the input's start, and its reflection, have been given to the filter.
    started: bool,
    pending: Vec<f32>,
    /// The input's last frames, up to `edge + 1`, to reflect at its end.
    tail: Vec<f32>,
    scratch: Vec<f32>,
    delay: usize,
    frames_in: u64,
    frames_out: u64,
}

impl Resampler {
    pub(crate) fn new(from_hz: u32, to_hz: u32, channels: usize, quality: Quality) -> Result<Self> {
        let ratio = f64::from(to_hz) / f64::from(from_hz);
        let refused = |error: rubato::ResamplerConstructionError| {
            Error::OpenEncoder(format!("resampler: {error}"))
        };
        let (inner, delay, edge): (Box<dyn rubato::Resampler<f32>>, usize, usize) = match quality {
            Quality::Listening => {
                // Each FFT takes an even number of the input frames that span whole output
                // frames, so that its delay is whole frames at both rates. The reflection at
                // each end spans one FFT, as the filter does.
                let (from, to) = (from_hz as usize, to_hz as usize);
                let fft_frames = fft_frames(from, to);
                let inner = Fft::<f32>::new_custom(
                    from,
                    to,
                    fft_frames,
                    1,
                    channels,
                    WindowFunction::BlackmanHarris2,
                    FixedSync::Input,
                )
                .map_err(refused)?;
                let delay = inner.output_delay() + fft_frames * to / from;
                (Box::new(inner), delay, fft_frames)
            }
            Quality::Fingerprint => {
                let inner = Async::<f32>::new_sinc(
                    ratio,
                    1.0,
                    &FINGERPRINT_FILTER,
                    CHUNK_FRAMES,
                    channels,
                    FixedAsync::Input,
                )
                .map_err(refused)?;
                // The filter is centred a frame before the half of its length that rubato's
                // `output_delay` gives, which also rounds it down: measured against the phase
                // of a sine.
                let delay =
                    (FINGERPRINT_FILTER.sinc_len as f64 * ratio / 2.0 - 1.0).round() as usize;
                (Box::new(inner), delay, 0)
            }
        };
        let scratch = vec![0.0; inner.output_frames_max() * channels];
        Ok(Self {
            inner,
            channels,
            from_hz,
            to_hz,
            edge,
            started: false,
            pending: Vec::new(),
            tail: Vec::new(),
            scratch,
            delay,
            frames_in: 0,
            frames_out: 0,
        })
    }

    /// Takes `input` and appends the audio it completes to `out`.
    pub(crate) fn process(&mut self, input: &[f32], out: &mut Vec<f32>) -> Result<()> {
        self.frames_in += (input.len() / self.channels) as u64;
        self.pending.extend_from_slice(input);
        if self.edge > 0 {
            self.tail.extend_from_slice(input);
            let keep = (self.edge + 1) * self.channels;
            if self.tail.len() > 2 * keep {
                self.tail.drain(..self.tail.len() - keep);
            }
        }
        if !self.started {
            if self.pending.len() / self.channels <= self.edge {
                return Ok(());
            }
            self.start();
        }
        let mut used = 0;
        while (self.pending.len() - used) / self.channels >= self.inner.input_frames_next() {
            used += self.run(used, None, out)?;
        }
        self.pending.drain(..used);
        Ok(())
    }

    /// Ends the input, and appends the rest of the output to `out`.
    pub(crate) fn finish(&mut self, out: &mut Vec<f32>) -> Result<()> {
        let total = resampled_frames(self.frames_in, self.from_hz, self.to_hz);
        if total == 0 {
            return Ok(());
        }
        if !self.started {
            self.start();
        }
        let keep = (self.edge + 1) * self.channels;
        let tail = &self.tail[self.tail.len().saturating_sub(keep)..];
        self.pending
            .extend(reflection(tail, self.channels, self.edge, End::Last));
        let mut used = 0;
        while self.frames_out < total {
            let left = (self.pending.len() - used) / self.channels;
            used += self.run(used, Some(left), out)?;
        }
        self.pending.clear();
        let excess = (self.frames_out - total) as usize * self.channels;
        out.truncate(out.len() - excess);
        self.frames_out = total;
        Ok(())
    }

    /// Puts the reflection of the input's start before it.
    fn start(&mut self) {
        self.started = true;
        let head = reflection(&self.pending, self.channels, self.edge, End::First);
        self.pending.splice(0..0, head);
    }

    /// Resamples a chunk from `from` in the pending input, of `partial` frames padded with
    /// silence if given; returns the samples it took.
    fn run(&mut self, from: usize, partial: Option<usize>, out: &mut Vec<f32>) -> Result<usize> {
        let frames_next = self.inner.input_frames_next();
        let available = (self.pending.len() - from) / self.channels;
        let padded;
        let input: &[f32] = if available >= frames_next {
            &self.pending[from..from + frames_next * self.channels]
        } else {
            padded = {
                let mut chunk = self.pending[from..].to_vec();
                chunk.resize(frames_next * self.channels, 0.0);
                chunk
            };
            &padded
        };
        let input = InterleavedSlice::new(input, self.channels, frames_next)
            .map_err(|error| Error::Encode(format!("resampler input: {error}")))?;
        let frames_max = self.scratch.len() / self.channels;
        let mut output = InterleavedSlice::new_mut(&mut self.scratch, self.channels, frames_max)
            .map_err(|error| Error::Encode(format!("resampler output: {error}")))?;
        let indexing = partial.map(|frames| Indexing::new().partial_len(frames));
        let (taken, written) = self
            .inner
            .process_into_buffer(&input, &mut output, indexing.as_ref())
            .map_err(|error| Error::Encode(format!("resampler: {error}")))?;
        let skip = self.delay.min(written);
        self.delay -= skip;
        out.extend_from_slice(&self.scratch[skip * self.channels..written * self.channels]);
        self.frames_out += (written - skip) as u64;
        Ok(taken.min(available) * self.channels)
    }
}

#[derive(Clone, Copy)]
enum End {
    First,
    Last,
}

/// The `edge` frames past the `end` of `frames`, in order, each the point reflection about the
/// frame at that end of the frame as far inside. Audio shorter than its reflection reflects its
/// far end for the rest.
fn reflection(frames: &[f32], channels: usize, edge: usize, end: End) -> Vec<f32> {
    let count = frames.len() / channels;
    if count == 0 {
        return Vec::new();
    }
    let frame = |index: usize| &frames[index * channels..(index + 1) * channels];
    let mut out = Vec::with_capacity(edge * channels);
    for step in 1..=edge {
        let (pivot, mirrored) = match end {
            End::First => (0, (edge + 1 - step).min(count - 1)),
            End::Last => (count - 1, count - 1 - step.min(count - 1)),
        };
        for (pivot, sample) in frame(pivot).iter().zip(frame(mirrored)) {
            out.push(2.0 * pivot - sample);
        }
    }
    out
}

/// The input frames of each FFT at [`Quality::Listening`].
fn fft_frames(from: usize, to: usize) -> usize {
    let span = from / gcd(from, to);
    CHUNK_FRAMES.div_ceil(2 * span) * 2 * span
}

/// Where to start the input of a [`Resampler`] at [`Quality::Listening`] for its output from
/// frame `output` on to be that of the whole input: a frame of the input, and how many frames
/// of the output from there to leave out. The FFTs start where the whole input's do, and the
/// one the output starts in follows another of the audio, not of its reflection.
pub(crate) fn start_before(output: u64, from_hz: u32, to_hz: u32) -> (u64, u64) {
    let (from, to) = (from_hz as usize, to_hz as usize);
    let frames_in = fft_frames(from, to);
    let (frames_in, frames_out) = (frames_in as u64, (frames_in * to / from) as u64);
    let ffts = (output / frames_out).saturating_sub(2);
    (ffts * frames_in, output - ffts * frames_out)
}

pub(crate) fn gcd(mut a: usize, mut b: usize) -> usize {
    while b != 0 {
        (a, b) = (b, a % b);
    }
    a
}

#[cfg(test)]
mod tests {
    use super::*;

    fn resample(from: u32, to: u32, frames: usize, chunks: usize) -> Vec<f32> {
        let mut resampler = Resampler::new(from, to, 2, Quality::Listening).expect("resampler");
        let tone: Vec<f32> = (0..frames)
            .flat_map(|i| {
                let s = (i as f32 * 0.01).sin() * 0.5;
                [s, -s]
            })
            .collect();
        let mut out = Vec::new();
        for chunk in tone.chunks((frames / chunks).max(1) * 2) {
            resampler.process(chunk, &mut out).expect("process");
        }
        resampler.finish(&mut out).expect("finish");
        out
    }

    #[test]
    fn output_is_as_long_as_the_input_at_the_new_rate() {
        assert_eq!(resample(48_000, 44_100, 24_000, 7).len(), 22_050 * 2);
        assert_eq!(resample(48_000, 44_100, 12_000, 1).len(), 11_025 * 2);
        assert_eq!(resample(8_000, 48_000, 999, 3).len(), 5_994 * 2);
    }

    #[test]
    fn output_is_in_time_with_the_input() {
        for (from, to) in [
            (96_000, 48_000),
            (44_100, 48_000),
            (48_000, 44_100),
            (22_050, 48_000),
        ] {
            for quality in [Quality::Listening, Quality::Fingerprint] {
                let tone = |rate: u32, frames: usize| -> Vec<f32> {
                    (0..frames)
                        .map(|i| {
                            (std::f64::consts::TAU * 1000.0 * i as f64 / f64::from(rate)).sin()
                                as f32
                        })
                        .collect()
                };
                let mut resampler = Resampler::new(from, to, 1, quality).expect("resampler");
                let mut out = Vec::new();
                resampler
                    .process(&tone(from, from as usize), &mut out)
                    .expect("process");
                resampler.finish(&mut out).expect("finish");
                let expected = tone(to, out.len());
                let middle = out.len() / 4..3 * out.len() / 4;
                let error = middle
                    .map(|i| (out[i] - expected[i]).abs())
                    .fold(0.0, f32::max);
                // A 1 kHz tone moves by up to 0.14 a frame at 44.1 kHz and over, and by half
                // that in the half frame by which the delay is rounded.
                assert!(error < 0.1, "{from} -> {to}, {quality:?}: {error}");
            }
        }
    }

    #[test]
    fn the_ends_ring_no_more_than_the_rest() {
        // A tone that starts and stops at its peak, a step a filter rings at.
        let tone = |rate: u32, frames: usize| -> Vec<f32> {
            (0..frames)
                .map(|i| (std::f64::consts::TAU * 500.0 * i as f64 / f64::from(rate)).cos() as f32)
                .collect()
        };
        for (from, to) in [(96_000, 48_000), (44_100, 48_000), (44_100, 32_000)] {
            let mut resampler = Resampler::new(from, to, 1, Quality::Listening).expect("resampler");
            let mut out = Vec::new();
            resampler
                .process(&tone(from, from as usize / 4), &mut out)
                .expect("process");
            resampler.finish(&mut out).expect("finish");
            let expected = tone(to, out.len());
            let (signal, error) = out
                .iter()
                .zip(&expected)
                .fold((0.0, 0.0), |(s, e), (a, b)| {
                    (s + f64::from(*b).powi(2), e + f64::from(a - b).powi(2))
                });
            let snr = 10.0 * (signal / error).log10();
            assert!(snr > 90.0, "{from} -> {to}: {snr:.1} dB");
        }
    }

    #[test]
    fn output_starts_with_the_input_not_the_filter_delay() {
        let out = resample(44_100, 48_000, 44_100, 10);
        let first_loud = out.iter().position(|s| s.abs() > 0.01).expect("signal");
        assert!(first_loud < 16, "{first_loud}");
    }
}
