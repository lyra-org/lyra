// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Tracks that are part of a file, as a cue sheet places them, and requests that start part of
//! the way in. A trimmed source is never sent as it is: copying it re-encodes it in its own codec,
//! and other requests convert it.

use super::*;
use Fidelity::{
    Exact,
    Lossy,
};

/// The container, codec and sample rate a delivery has.
#[derive(Clone, Copy)]
struct Stream(Container, Codec, u32);

const FLAC_44K: Stream = Stream(Container::Flac, Codec::Flac, 44_100);
const MP3_44K: Stream = Stream(Container::Mp3, Codec::Mp3, 44_100);

async fn check(
    track: Track,
    options: ServeTrackOptions,
    Stream(container, codec, sample_rate): Stream,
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
async fn copying_the_start_of_an_mp3_reencodes_it_as_mp3() -> anyhow::Result<()> {
    check(part("mp3-cbr.mp3", 0, 500), copy(), MP3_44K, &[Lossy(18.0)]).await
}

#[tokio::test(flavor = "multi_thread")]
async fn copying_part_of_an_m4a_opus_reencodes_it_as_opus_in_m4a() -> anyhow::Result<()> {
    check(
        part("opus.m4a", 200, 700),
        copy(),
        Stream(Container::Mp4, Codec::Opus, 48_000),
        &[Lossy(20.0)],
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn copying_part_of_a_5_1_opus_reencodes_it_as_opus() -> anyhow::Result<()> {
    for (track, container) in [
        (part("opus-51.m4a", 100, 400), Container::Mp4),
        (part("opus-51.opus", 100, 400), Container::Ogg),
    ] {
        check(
            track,
            copy(),
            Stream(container, Codec::Opus, 48_000),
            &[Lossy(15.0)],
        )
        .await?;
    }
    Ok(())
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
async fn copying_part_of_a_flac_reencodes_it_exactly() -> anyhow::Result<()> {
    check(
        part("flac-16.flac", 200, 700),
        copy(),
        FLAC_44K,
        &[Exact(16)],
    )
    .await
}

/// The part spans the end of the file's first frame, at 3.34 seconds.
#[tokio::test(flavor = "multi_thread")]
async fn part_of_an_ape_is_sent_as_flac_exactly() -> anyhow::Result<()> {
    check(
        part("ape-long.ape", 3_000, 5_000),
        ServeTrackOptions::default(),
        Stream(Container::Flac, Codec::Flac, 22_050),
        &[Exact(16)],
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn copying_part_of_a_wav_reencodes_it_exactly() -> anyhow::Result<()> {
    check(
        part("pcm-s16.wav", 20, 80),
        copy(),
        Stream(Container::Wav, Codec::PcmS16Le, 44_100),
        &[Exact(16)],
    )
    .await
}

#[tokio::test(flavor = "multi_thread")]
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
    delivered.assert_stream(Container::Flac, Codec::Flac, 44_100, 2);
    delivered.assert_audio(part("flac-16.flac", 300, 1_000), Length::Exact, Exact(16));
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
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
    delivered.assert_stream(Container::Flac, Codec::Flac, 44_100, 2);
    delivered.assert_audio(part("flac-16.flac", 300, 700), Length::Exact, Exact(16));
    Ok(())
}

/// Checks HE-AAC `track` served with `options` as FLAC against the decode of its file, from
/// the frame `from` places: its encoder leaves the SBR decoder's delay out of the priming, so that
/// the audio lags its signal in both.
async fn check_he_aac(track: Track, options: ServeTrackOptions, from: Track) -> anyhow::Result<()> {
    let library = Library::of(&[track]).await?;
    let delivered = library
        .serve(track, options, DeliveryTarget::Download)
        .await?;
    delivered.assert_stream(Container::Flac, Codec::Flac, 44_100, 2);
    let source = decode(&track.input().path(), None);
    let decoded = &delivered.decoded;
    let (first, frames) = from.frames();
    assert_eq!(decoded.frames(), frames, "{}", delivered.label);
    for channel in 0..2 {
        let reference = &source.channel(channel)[first..first + frames];
        let snr = snr_db(&decoded.channel(channel), reference);
        assert!(
            snr >= DECODERS_AGREE_DB,
            "{}: channel {channel} is {snr:.1} dB above its difference",
            delivered.label
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn part_of_an_he_aac_m4a_converts_to_flac() -> anyhow::Result<()> {
    let track = part("he-aac-v2.m4a", 1_500, 4_000);
    check_he_aac(track, request("flac", None), track).await
}

#[tokio::test(flavor = "multi_thread")]
async fn part_of_an_he_aac_adts_stream_converts_to_flac() -> anyhow::Result<()> {
    let track = part("he-aac.aac", 200, 700);
    check_he_aac(track, request("flac", None), track).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_start_offset_trims_he_aac() -> anyhow::Result<()> {
    let options = ServeTrackOptions {
        start_offset_ms: Some(300),
        ..request("flac", None)
    };
    check_he_aac(whole("he-aac.m4a"), options, part("he-aac.m4a", 300, 1_000)).await
}
