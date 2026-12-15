// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Each input format, read through a FLAC download, which keeps whatever its decoder produced.

use super::*;
use Fidelity::{
    Decoded,
    Exact,
    Lossy,
    Rounded,
};

async fn check(name: &'static str, length: Length, fidelity: Fidelity) -> anyhow::Result<()> {
    let track = whole(name);
    let library = Library::of(&[track]).await?;
    let delivered = library
        .serve(track, request("flac", None), DeliveryTarget::Download)
        .await?;
    let clip = track.input().clip;
    delivered.assert_stream(Container::Flac, Codec::Flac, clip.rate, clip.channels);
    delivered.assert_audio(track, length, fidelity);
    Ok(())
}

/// Checks a lossy input against its signal, and the FLAC against the decode of the input,
/// which a decoder only rounds differently.
async fn check_lossy(name: &'static str, length: Length, min_snr_db: f64) -> anyhow::Result<()> {
    let track = whole(name);
    let library = Library::of(&[track]).await?;
    let delivered = library
        .serve(track, request("flac", None), DeliveryTarget::Download)
        .await?;
    let clip = track.input().clip;
    delivered.assert_stream(Container::Flac, Codec::Flac, clip.rate, clip.channels);
    delivered.assert_audio(track, length, Lossy(min_snr_db));
    delivered.assert_audio(track, length, Decoded(DECODERS_AGREE_DB));
    Ok(())
}

/// Checks the FLAC of `name` against the decode of it, frame for frame: HE-AAC, whose
/// encoder leaves the SBR decoder's delay out of the priming it gives, so that the audio lags its
/// signal in both.
async fn check_decoded(name: &'static str) -> anyhow::Result<()> {
    let track = whole(name);
    let library = Library::of(&[track]).await?;
    let delivered = library
        .serve(track, request("flac", None), DeliveryTarget::Download)
        .await?;
    let clip = track.input().clip;
    delivered.assert_stream(Container::Flac, Codec::Flac, clip.rate, clip.channels);
    let source = decode(&track.input().path(), None);
    let decoded = &delivered.decoded;
    assert_eq!(decoded.frames(), source.frames(), "{name}: frames");
    for channel in 0..clip.channels {
        let snr = snr_db(&decoded.channel(channel), &source.channel(channel));
        assert!(
            snr >= DECODERS_AGREE_DB,
            "{name}: channel {channel} is {snr:.1} dB above its difference from the input's decode"
        );
    }
    Ok(())
}

/// Checks that `name` is served as it is, as a stream asking for nothing else gets it.
async fn check_served_as_is(name: &'static str, content_type: &str) -> anyhow::Result<()> {
    let track = whole(name);
    let library = Library::of(&[track]).await?;
    let (_, headers, body) = library
        .answer(
            Method::GET,
            track,
            ServeTrackOptions::default(),
            DeliveryTarget::Stream,
            &HeaderMap::new(),
        )
        .await?;
    assert_eq!(
        headers
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some(content_type),
        "{name}"
    );
    assert!(
        body == std::fs::read(track.input().path())?,
        "{name} is served as it is"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn wav_24_bit() -> anyhow::Result<()> {
    check("pcm-s24.wav", Length::Exact, Exact(24)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn wav_32_bit() -> anyhow::Result<()> {
    check("pcm-s32.wav", Length::Exact, Rounded(24)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn wav_extensible_5_1() -> anyhow::Result<()> {
    check("pcm-51.wav", Length::Exact, Exact(16)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn flac_16_bit() -> anyhow::Result<()> {
    check("flac-16.flac", Length::Exact, Exact(16)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn ape_16_bit() -> anyhow::Result<()> {
    check("ape-16.ape", Length::Exact, Exact(16)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn ape_24_bit() -> anyhow::Result<()> {
    check("ape-24.ape", Length::Exact, Exact(24)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn ape_is_served_as_it_is() -> anyhow::Result<()> {
    check_served_as_is("ape-16.ape", "audio/x-ape").await
}

#[tokio::test(flavor = "multi_thread")]
async fn wavpack_is_served_as_it_is() -> anyhow::Result<()> {
    check_served_as_is("wavpack.wv", "audio/x-wavpack").await
}

#[tokio::test(flavor = "multi_thread")]
async fn mp3_cbr_with_a_lame_header() -> anyhow::Result<()> {
    check_lossy("mp3-cbr.mp3", Length::Exact, 22.0).await
}

/// Without a header counting its frames, an MP3 keeps its encoder's priming and is read to its
/// end, not to the length its first frames suggest.
#[tokio::test(flavor = "multi_thread")]
async fn mp3_without_a_header() -> anyhow::Result<()> {
    check_lossy("mp3-untagged.mp3", Length::Primed(1_105), 22.0).await
}

#[tokio::test(flavor = "multi_thread")]
async fn aac_in_adts_keeps_its_priming() -> anyhow::Result<()> {
    check_lossy("aac.aac", Length::Primed(1_024), 28.0).await
}

#[tokio::test(flavor = "multi_thread")]
async fn aac_in_m4a_with_an_edit_list_and_itunsmpb() -> anyhow::Result<()> {
    check_lossy("aac.m4a", Length::Exact, 28.0).await
}

#[tokio::test(flavor = "multi_thread")]
async fn aac_5_1_in_m4a() -> anyhow::Result<()> {
    check_lossy("aac-51.m4a", Length::Exact, 20.0).await
}

#[tokio::test(flavor = "multi_thread")]
async fn aac_5_1_in_adts_keeps_its_priming() -> anyhow::Result<()> {
    check_lossy("aac-51.aac", Length::Primed(1_024), 20.0).await
}

#[tokio::test(flavor = "multi_thread")]
async fn he_aac_in_m4a_with_an_edit_list() -> anyhow::Result<()> {
    check_decoded("he-aac.m4a").await
}

#[tokio::test(flavor = "multi_thread")]
async fn he_aac_in_adts_keeps_its_priming() -> anyhow::Result<()> {
    check_decoded("he-aac.aac").await
}

#[tokio::test(flavor = "multi_thread")]
async fn he_aac_v2_in_m4a_with_an_edit_list() -> anyhow::Result<()> {
    check_decoded("he-aac-v2.m4a").await
}

#[tokio::test(flavor = "multi_thread")]
async fn he_aac_v2_in_adts_keeps_its_priming() -> anyhow::Result<()> {
    check_decoded("he-aac-v2.aac").await
}

#[tokio::test(flavor = "multi_thread")]
async fn vorbis_stereo() -> anyhow::Result<()> {
    check_lossy("vorbis-stereo.ogg", Length::Exact, 30.0).await
}

#[tokio::test(flavor = "multi_thread")]
async fn opus_stereo() -> anyhow::Result<()> {
    check_lossy("opus-stereo.opus", Length::Exact, 33.0).await
}

#[tokio::test(flavor = "multi_thread")]
async fn speex_is_served_as_it_is() -> anyhow::Result<()> {
    check_served_as_is("speex.spx", "audio/ogg").await
}
