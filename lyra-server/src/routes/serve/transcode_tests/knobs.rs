// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Requests that cap the sample rate or bit depth, or mix channels down.

use super::*;
use Fidelity::{
    Lossy,
    Rounded,
};

async fn serve(track: Track, options: ServeTrackOptions) -> anyhow::Result<Delivered> {
    Library::of(&[track])
        .await?
        .serve(track, options, DeliveryTarget::Download)
        .await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sample_rate_cap_resamples_flac() -> anyhow::Result<()> {
    let track = whole("flac-24-96k.flac");
    let delivered = serve(
        track,
        ServeTrackOptions {
            sample_rate_hz: Some(48_000),
            ..request("flac", None)
        },
    )
    .await?;
    delivered.assert_stream(Container::Flac, Codec::Flac, 48_000, 2);
    delivered.assert_bits(24);
    delivered.assert_audio(track, Length::Exact, Lossy(80.0));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_bit_depth_cap_rounds_flac_to_16_bits() -> anyhow::Result<()> {
    let track = whole("flac-24-96k.flac");
    let delivered = serve(
        track,
        ServeTrackOptions {
            bit_depth: Some(16),
            ..request("flac", None)
        },
    )
    .await?;
    delivered.assert_bits(16);
    delivered.assert_audio(track, Length::Exact, Rounded(16));
    Ok(())
}

/// Least-squares weights of `sources` that best make up `mixed`, and the decibels by which the
/// mix stands above what they leave unexplained.
fn mix_weights(mixed: &[f64], sources: &[Vec<f64>]) -> (Vec<f64>, f64) {
    let n = sources.len();
    let mut system = vec![vec![0.0; n + 1]; n];
    for (row, a) in sources.iter().enumerate() {
        for (column, b) in sources.iter().enumerate() {
            system[row][column] = a.iter().zip(b).map(|(a, b)| a * b).sum();
        }
        system[row][n] = a.iter().zip(mixed).map(|(a, y)| a * y).sum();
    }
    for pivot in 0..n {
        let best = (pivot..n)
            .max_by(|a, b| system[*a][pivot].abs().total_cmp(&system[*b][pivot].abs()))
            .expect("a row");
        system.swap(pivot, best);
        let pivot_row = system[pivot].clone();
        for (row, values) in system.iter_mut().enumerate() {
            if row != pivot {
                let factor = values[pivot] / pivot_row[pivot];
                for (value, pivot_value) in values.iter_mut().zip(&pivot_row).skip(pivot) {
                    *value -= factor * pivot_value;
                }
            }
        }
    }
    let weights: Vec<f64> = (0..n)
        .map(|row| system[row][n] / system[row][row])
        .collect();
    let fitted: Vec<f64> = (0..mixed.len())
        .map(|frame| {
            sources
                .iter()
                .zip(&weights)
                .map(|(source, weight)| source[frame] * weight)
                .sum()
        })
        .collect();
    (weights, snr_db(&fitted, mixed))
}

/// Checks that each output channel mixes the source channels `feeds` names for it, and no other
/// but those in `unchecked`, leaving at most what `min_snr_db` allows unexplained.
fn assert_mix(
    delivered: &Delivered,
    track: Track,
    feeds: &[&[usize]],
    unchecked: &[usize],
    min_snr_db: f64,
) {
    let clip = track.input().clip;
    let decoded = &delivered.decoded;
    assert_eq!(decoded.channels, feeds.len(), "{}", delivered.label);
    assert_eq!(decoded.frames(), clip.frames, "{}", delivered.label);
    let sources: Vec<Vec<f64>> = (0..clip.channels)
        .map(|channel| clip.channel(channel, clip.rate, 0.0, clip.frames))
        .collect();
    for (output, fed_by) in feeds.iter().enumerate() {
        let (weights, snr) = mix_weights(&decoded.channel(output), &sources);
        assert!(
            snr >= min_snr_db,
            "{}: channel {output} is no mix of the source's, {snr:.1} dB",
            delivered.label
        );
        for (source, weight) in weights.iter().enumerate() {
            if fed_by.contains(&source) {
                assert!(
                    *weight > 0.1,
                    "{}: channel {output} takes {weight:.3} of source channel {source}",
                    delivered.label
                );
            } else if !unchecked.contains(&source) {
                assert!(
                    weight.abs() < 0.01,
                    "{}: channel {output} takes {weight:.3} of source channel {source}",
                    delivered.label
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn stereo_mixes_down_to_mono() -> anyhow::Result<()> {
    let track = whole("flac-16.flac");
    let delivered = serve(
        track,
        ServeTrackOptions {
            channels: Some(1),
            ..request("flac", None)
        },
    )
    .await?;
    delivered.assert_stream(Container::Flac, Codec::Flac, 44_100, 1);
    assert_mix(&delivered, track, &[&[0, 1]], &[], 60.0);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn surround_mixes_down_to_stereo() -> anyhow::Result<()> {
    let track = whole("flac-51.flac");
    let delivered = serve(
        track,
        ServeTrackOptions {
            channels: Some(2),
            ..request("flac", None)
        },
    )
    .await?;
    delivered.assert_stream(Container::Flac, Codec::Flac, 48_000, 2);
    // 5.1 in file order: front left, front right, center, LFE, back left, back right.
    assert_mix(&delivered, track, &[&[0, 2, 4], &[1, 2, 5]], &[3], 60.0);
    Ok(())
}
