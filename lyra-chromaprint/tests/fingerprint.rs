// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Fingerprints of encoded files against fingerprints of the tune they were made from, which
//! `lyra-server/tests/assets/transcoding/generate.py` synthesizes the same way.

use std::path::{
    Path,
    PathBuf,
};

use lyra_chromaprint::{
    SAMPLE_RATE,
    compute_fingerprint_from_samples,
    compute_raw_fingerprint_from_file,
};

const MELODY: [i32; 20] = [
    60, 64, 67, 72, 62, 65, 69, 74, 57, 60, 64, 69, 55, 59, 62, 67, 53, 57, 60, 65,
];
const NOTE_SECONDS: f64 = 0.4;

fn asset(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../lyra-server/tests/assets/transcoding")
        .join(name)
}

fn melody(t: f64, notes: &[i32]) -> f64 {
    use std::f64::consts::PI;
    let index = (t / NOTE_SECONDS).floor();
    let note = notes[index as usize % notes.len()];
    let frequency = 440.0 * 2.0_f64.powf(f64::from(note - 69) / 12.0);
    let local = t - index * NOTE_SECONDS;
    let envelope = (local / 0.01)
        .min((NOTE_SECONDS - local) / 0.01)
        .clamp(0.0, 1.0);
    let w = 2.0 * PI * frequency * local;
    0.3 * envelope * (w.sin() + 0.5 * (2.0 * w).sin() + 0.25 * (3.0 * w).sin()) / 1.75
}

/// `seconds` of the tune of `notes` as 16-bit samples at the fingerprint's rate.
fn tune(notes: &[i32], seconds: u32) -> Vec<i16> {
    (0..SAMPLE_RATE * seconds)
        .map(|n| {
            (melody(f64::from(n) / f64::from(SAMPLE_RATE), notes) * 32_768.0 + 0.5).floor() as i16
        })
        .collect()
}

/// The share of bits that differ between two fingerprints, over the shorter one.
fn bit_error_rate(a: &[u32], b: &[u32]) -> f64 {
    let len = a.len().min(b.len());
    assert!(len > 0, "fingerprints are not empty");
    let differing: u32 = a.iter().zip(b).map(|(a, b)| (a ^ b).count_ones()).sum();
    f64::from(differing) / (32.0 * len as f64)
}

fn fingerprint(name: &str, duration_secs: Option<u32>) -> Vec<u32> {
    compute_raw_fingerprint_from_file(&asset(name), duration_secs, None)
        .unwrap_or_else(|error| panic!("{name} fingerprints: {error}"))
}

#[test]
fn a_file_at_the_fingerprint_rate_fingerprints_as_its_samples() {
    let expected = compute_fingerprint_from_samples(&tune(&MELODY, 8), None);
    let actual = fingerprint("melody.flac", None);
    assert_eq!(actual.len(), expected.len());
    assert_eq!(bit_error_rate(&actual, &expected), 0.0);
}

#[test]
fn a_lossy_file_at_another_rate_fingerprints_close_to_its_tune() {
    let expected = compute_fingerprint_from_samples(&tune(&MELODY, 13), None);
    let actual = fingerprint("melody.opus", None);
    assert!(
        actual.len().abs_diff(expected.len()) <= 1,
        "{} items for {}",
        actual.len(),
        expected.len()
    );
    let rate = bit_error_rate(&actual, &expected);
    assert!(rate < 0.1, "bit error rate {rate}");
}

#[test]
fn a_fingerprint_reads_no_further_than_its_duration() {
    let expected = compute_fingerprint_from_samples(&tune(&MELODY, 5), Some(5));
    let actual = fingerprint("melody.opus", Some(5));
    assert!(
        actual.len().abs_diff(expected.len()) <= 1,
        "{} items for {}",
        actual.len(),
        expected.len()
    );
    let rate = bit_error_rate(&actual, &expected);
    assert!(rate < 0.1, "bit error rate {rate}");
}

/// Decoding stops at the duration rather than at the end of the input: here a FIFO that holds
/// more audio than that and stays open until the fingerprint is done.
#[test]
fn decoding_stops_at_the_duration() {
    use std::io::Write;

    use rustix::fs::{
        CWD,
        Mode,
    };

    let samples = tune(&MELODY, 20);
    let mut wav = b"RIFF".to_vec();
    let data_len = u32::MAX - 36;
    wav.extend((36 + data_len).to_le_bytes());
    wav.extend(b"WAVEfmt ");
    wav.extend(16_u32.to_le_bytes());
    wav.extend(1_u16.to_le_bytes());
    wav.extend(1_u16.to_le_bytes());
    wav.extend(SAMPLE_RATE.to_le_bytes());
    wav.extend((SAMPLE_RATE * 2).to_le_bytes());
    wav.extend(2_u16.to_le_bytes());
    wav.extend(16_u16.to_le_bytes());
    wav.extend(b"data");
    wav.extend(data_len.to_le_bytes());
    wav.extend(samples.iter().flat_map(|sample| sample.to_le_bytes()));

    let dir = tempfile::tempdir().expect("a temporary directory");
    let fifo = dir.path().join("endless.wav");
    rustix::fs::mkfifoat(CWD, &fifo, Mode::RUSR | Mode::WUSR).expect("the FIFO is made");
    let (done, finished) = std::sync::mpsc::channel::<()>();
    let writer = fifo.clone();
    std::thread::spawn(move || {
        let mut fifo = std::fs::OpenOptions::new()
            .write(true)
            .open(writer)
            .expect("the FIFO opens");
        let _ = fifo.write_all(&wav);
        // Closing at last lets a decode that reads to the end finish and fail the test.
        let _ = finished.recv_timeout(std::time::Duration::from_secs(60));
    });

    let actual =
        compute_raw_fingerprint_from_file(&fifo, Some(5), Some(std::time::Duration::from_secs(30)))
            .expect("decoding stops after five seconds");
    drop(done);
    let expected = compute_fingerprint_from_samples(&tune(&MELODY, 5), Some(5));
    assert_eq!(actual.len(), expected.len());
    assert_eq!(bit_error_rate(&actual, &expected), 0.0);
}

#[test]
fn another_tune_fingerprints_apart() {
    let mut other = MELODY;
    other.reverse();
    let other = compute_fingerprint_from_samples(&tune(&other, 13), None);
    for name in ["melody.flac", "melody.opus"] {
        let rate = bit_error_rate(&fingerprint(name, None), &other);
        assert!(rate > 0.3, "{name}: bit error rate {rate}");
    }
}
