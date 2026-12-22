// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

mod fingerprint;

use std::{
    path::Path,
    time::{
        Duration,
        Instant,
    },
};

use base64::{
    Engine,
    engine::general_purpose::URL_SAFE_NO_PAD as BASE64,
};
use realfft::RealFftPlanner;
use thiserror::Error;

pub use fingerprint::{
    BANDS_LEN,
    Chroma,
    FFT_FRAME_SIZE,
    FingerprintCalculator,
    HAMMING,
    SAMPLE_RATE,
    SAMPLE_RATE_STRING,
    WINDOW_SIZE,
    compress,
};

const DEFAULT_DURATION_SECS: u32 = 120;
const CHANNELS: u32 = 1;

#[derive(Error, Debug)]
pub enum Error {
    #[error("transcode error: {0}")]
    Transcode(#[from] lyra_transcode::Error),
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
    #[error("audio too short to fingerprint")]
    EmptyFingerprint,
}

/// Computes a compressed Chromaprint fingerprint for an audio file.
pub fn compute_fingerprint_from_file(
    path: &Path,
    duration_secs: Option<u32>,
    timeout: Option<Duration>,
) -> Result<String, Error> {
    let raw = compute_raw_fingerprint_from_file(path, duration_secs, timeout)?;
    let compressed = compress(&raw);
    Ok(BASE64.encode(&compressed))
}

/// Computes a raw (uncompressed) Chromaprint fingerprint for an audio file.
///
/// Decoding stops after `duration_secs` (120 by default), so damage later in
/// the file doesn't affect the result.
pub fn compute_raw_fingerprint_from_file(
    path: &Path,
    duration_secs: Option<u32>,
    timeout: Option<Duration>,
) -> Result<Vec<u32>, Error> {
    let duration = duration_secs.unwrap_or(DEFAULT_DURATION_SECS);
    let samples = decode_samples(path, duration, timeout)?;
    let fingerprint = compute_fingerprint_from_samples(&samples, Some(duration));
    if fingerprint.is_empty() {
        return Err(Error::EmptyFingerprint);
    }
    Ok(fingerprint)
}

pub fn compute_fingerprint_from_samples(samples: &[i16], duration_secs: Option<u32>) -> Vec<u32> {
    let duration = duration_secs.unwrap_or(DEFAULT_DURATION_SECS);
    let target_samples = duration as usize * SAMPLE_RATE as usize;
    let usable_samples = samples.len().min(target_samples);
    let samples = &samples[..usable_samples];

    let hop = WINDOW_SIZE / 3;
    let hamming = &*HAMMING;
    let fft = RealFftPlanner::<f32>::new().plan_fft_forward(WINDOW_SIZE);
    let mut windowed = fft.make_input_vec();
    let mut spectrum = fft.make_output_vec();
    let mut scratch = fft.make_scratch_vec();
    let mut powers = [0.0f32; FFT_FRAME_SIZE];

    let mut chroma = Chroma::new();
    let mut calculator = FingerprintCalculator::new();

    let mut offset = 0;
    while offset + WINDOW_SIZE <= samples.len() {
        let window = &samples[offset..offset + WINDOW_SIZE];
        for ((value, &sample), &weight) in windowed.iter_mut().zip(window).zip(hamming) {
            *value = f32::from(sample) / 32768.0 * weight;
        }

        fft.process_with_scratch(&mut windowed, &mut spectrum, &mut scratch)
            .expect("buffers sized by the plan");
        for (power, bin) in powers.iter_mut().zip(&spectrum) {
            *power = bin.norm_sqr();
        }

        if let Some(features) = chroma.filter(&powers) {
            calculator.add_features(features);
        }

        offset += hop;
    }

    calculator.into_fingerprint()
}

fn decode_samples(
    path: &Path,
    duration_secs: u32,
    timeout: Option<Duration>,
) -> Result<Vec<i16>, Error> {
    let mut samples = lyra_transcode::decode_pcm_s16(
        path,
        Some(u64::from(duration_secs) * 1000),
        SAMPLE_RATE,
        CHANNELS,
        timeout.map(|timeout| Instant::now() + timeout),
    )?;
    samples.truncate(duration_secs as usize * SAMPLE_RATE as usize * CHANNELS as usize);
    Ok(samples)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fingerprints_deterministic_samples() {
        let samples = synthetic_samples(30);
        let fingerprint = compute_fingerprint_from_samples(&samples, Some(30));

        assert_eq!(fingerprint.len(), 221);
        assert_eq!(fingerprint_checksum(&fingerprint), 0xb03797b3012bf8aa);
    }

    fn synthetic_samples(duration_secs: u32) -> Vec<i16> {
        let len = SAMPLE_RATE as usize * duration_secs as usize;
        (0..len)
            .map(|i| {
                let a = (i as f32 * 0.011).sin() * 16_000.0;
                let b = (i as f32 * 0.037).sin() * 8_000.0;
                (a + b).clamp(i16::MIN as f32, i16::MAX as f32) as i16
            })
            .collect()
    }

    fn fingerprint_checksum(fingerprint: &[u32]) -> u64 {
        fingerprint
            .iter()
            .fold(0xcbf29ce484222325u64, |hash, value| {
                (hash ^ *value as u64).wrapping_mul(0x100000001b3)
            })
    }
}
