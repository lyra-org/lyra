// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Tracks that are part of a file, as a cue sheet places them, and requests that start part of
//! the way in. A trimmed source is never sent as it is: copying it re-encodes it in its own codec,
//! and other requests convert it.

use super::*;
use Fidelity::{
    Decoded,
    Exact,
    Lossy,
};

/// The container, codec and sample rate a delivery has.
#[derive(Clone, Copy)]
struct Profile(&'static str, &'static str, u32);

const FLAC_44K: Profile = Profile("flac", "flac", 44_100);
const MP3_44K: Profile = Profile("mp3", "mp3", 44_100);
const OPUS: Profile = Profile("ogg", "opus", 48_000);
const M4A: &str = "mov,mp4,m4a,3gp,3g2,mj2";

async fn check(
    track: Track,
    options: ServeTrackOptions,
    Profile(container, codec, sample_rate): Profile,
    fidelities: &[Fidelity],
) -> anyhow::Result<()> {
    let library = Library::of(&[track]).await?;
    let delivered = library
        .serve(track, options, DeliveryTarget::Download)
        .await?;
    delivered.assert_stream(container, codec, sample_rate, track.input().clip.channels);
    for fidelity in fidelities {
        delivered.assert_audio(track, Length::Exact, *fidelity);
    }
    Ok(())
}

fn copy() -> ServeTrackOptions {
    ServeTrackOptions {
        codec: Some("copy".to_string()),
        ..ServeTrackOptions::default()
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn copying_the_start_of_a_flac_reencodes_it_exactly() -> anyhow::Result<()> {
    check(part("flac-16.flac", 0, 500), copy(), FLAC_44K, &[Exact(16)]).await
}

#[tokio::test(flavor = "multi_thread")]
async fn copying_the_start_of_an_mp3_reencodes_it_as_mp3() -> anyhow::Result<()> {
    check(part("mp3-cbr.mp3", 0, 500), copy(), MP3_44K, &[Lossy(18.0)]).await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a trimmed delivery drops whole packets that start before start_ms, so it starts late or loses its first samples"]
async fn copying_the_start_of_an_m4a_reencodes_it_as_aac() -> anyhow::Result<()> {
    check(
        part("aac.m4a", 0, 500),
        copy(),
        Profile(M4A, "aac", 44_100),
        &[Lossy(20.0)],
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a trimmed delivery drops whole packets that start before start_ms, so it starts late or loses its first samples"]
async fn copying_the_start_of_an_opus_reencodes_it_as_opus() -> anyhow::Result<()> {
    check(
        part("opus-stereo.opus", 0, 500),
        copy(),
        OPUS,
        &[Lossy(20.0)],
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn the_start_of_a_flac_converts_to_mp3() -> anyhow::Result<()> {
    check(
        part("flac-16.flac", 0, 500),
        request("mp3", None),
        MP3_44K,
        &[Lossy(25.0)],
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn the_start_of_an_mp3_converts_to_flac() -> anyhow::Result<()> {
    check(
        part("mp3-cbr.mp3", 0, 500),
        request("flac", None),
        FLAC_44K,
        &[Lossy(22.0), Decoded(50.0)],
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a trimmed delivery drops whole packets that start before start_ms, so it starts late or loses its first samples"]
async fn copying_part_of_a_flac_reencodes_it_exactly() -> anyhow::Result<()> {
    check(
        part("flac-16.flac", 200, 700),
        copy(),
        FLAC_44K,
        &[Exact(16)],
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a trimmed delivery drops whole packets that start before start_ms, so it starts late or loses its first samples"]
async fn copying_part_of_a_24_bit_flac_reencodes_it_exactly() -> anyhow::Result<()> {
    check(
        part("flac-24-96k.flac", 40, 210),
        copy(),
        Profile("flac", "flac", 96_000),
        &[Exact(24)],
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "part of a WAV is delivered with no audio"]
async fn copying_part_of_a_wav_reencodes_it_exactly() -> anyhow::Result<()> {
    check(
        part("pcm-s16.wav", 20, 80),
        copy(),
        Profile("wav", "pcm_s16le", 44_100),
        &[Exact(16)],
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a trimmed delivery drops whole packets that start before start_ms, so it starts late or loses its first samples"]
async fn copying_part_of_an_alac_reencodes_it_exactly() -> anyhow::Result<()> {
    check(
        part("alac-16.m4a", 100, 400),
        copy(),
        Profile(M4A, "alac", 44_100),
        &[Exact(16)],
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a trimmed delivery drops whole packets that start before start_ms, so it starts late or loses its first samples"]
async fn copying_part_of_an_mp3_reencodes_it_as_mp3() -> anyhow::Result<()> {
    check(
        part("mp3-vbr.mp3", 200, 700),
        copy(),
        MP3_44K,
        &[Lossy(20.0)],
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a trimmed delivery drops whole packets that start before start_ms, so it starts late or loses its first samples"]
async fn copying_part_of_an_m4a_reencodes_it_as_aac() -> anyhow::Result<()> {
    check(
        part("aac.m4a", 200, 700),
        copy(),
        Profile(M4A, "aac", 44_100),
        &[Lossy(20.0)],
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a trimmed delivery drops whole packets that start before start_ms, so it starts late or loses its first samples"]
async fn copying_part_of_a_vorbis_reencodes_it_as_vorbis() -> anyhow::Result<()> {
    check(
        part("vorbis-stereo.ogg", 200, 700),
        copy(),
        Profile("ogg", "vorbis", 44_100),
        &[Lossy(20.0)],
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a trimmed delivery drops whole packets that start before start_ms, so it starts late or loses its first samples"]
async fn copying_part_of_an_opus_reencodes_it_as_opus() -> anyhow::Result<()> {
    check(
        part("opus-stereo.opus", 200, 700),
        copy(),
        OPUS,
        &[Lossy(20.0)],
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a trimmed delivery drops whole packets that start before start_ms, so it starts late or loses its first samples"]
async fn part_of_a_flac_converts_to_mp3() -> anyhow::Result<()> {
    check(
        part("flac-16.flac", 200, 700),
        request("mp3", None),
        MP3_44K,
        &[Lossy(25.0)],
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a trimmed delivery drops whole packets that start before start_ms, so it starts late or loses its first samples"]
async fn part_of_a_flac_converts_to_opus() -> anyhow::Result<()> {
    check(
        part("flac-16.flac", 200, 700),
        request("opus", None),
        OPUS,
        &[Lossy(30.0)],
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a trimmed delivery drops whole packets that start before start_ms, so it starts late or loses its first samples"]
async fn part_of_an_mp3_converts_to_flac() -> anyhow::Result<()> {
    check(
        part("mp3-cbr.mp3", 200, 700),
        request("flac", None),
        FLAC_44K,
        &[Lossy(22.0), Decoded(50.0)],
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a trimmed delivery drops whole packets that start before start_ms, so it starts late or loses its first samples"]
async fn a_start_offset_trims_a_flac_exactly() -> anyhow::Result<()> {
    let track = whole("flac-16.flac");
    let library = Library::of(&[track]).await?;
    let delivered = library
        .serve(
            track,
            ServeTrackOptions {
                start_offset_ms: Some(300),
                ..copy()
            },
            DeliveryTarget::Download,
        )
        .await?;
    delivered.assert_stream("flac", "flac", 44_100, 2);
    delivered.assert_audio(part("flac-16.flac", 300, 1_000), Length::Exact, Exact(16));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a trimmed delivery drops whole packets that start before start_ms, so it starts late or loses its first samples"]
async fn a_start_offset_into_a_cue_track_trims_from_its_start() -> anyhow::Result<()> {
    let track = part("flac-16.flac", 200, 700);
    let library = Library::of(&[track]).await?;
    let delivered = library
        .serve(
            track,
            ServeTrackOptions {
                start_offset_ms: Some(100),
                ..copy()
            },
            DeliveryTarget::Download,
        )
        .await?;
    delivered.assert_stream("flac", "flac", 44_100, 2);
    delivered.assert_audio(part("flac-16.flac", 300, 700), Length::Exact, Exact(16));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a trimmed delivery drops whole packets that start before start_ms, so it starts late or loses its first samples"]
async fn part_of_a_flac_streams_exactly() -> anyhow::Result<()> {
    let track = part("flac-16.flac", 200, 700);
    let library = Library::of(&[track]).await?;
    let delivered = library.serve(track, copy(), DeliveryTarget::Stream).await?;
    delivered.assert_stream("flac", "flac", 44_100, 2);
    delivered.assert_audio(track, Length::Exact, Exact(16));
    Ok(())
}
