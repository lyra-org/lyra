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
    delivered.assert_stream("flac", "flac", clip.rate, clip.channels);
    delivered.assert_audio(track, length, fidelity);
    Ok(())
}

/// Checks a lossy input against its signal, and the FLAC against `ffmpeg`'s decode of the input,
/// which a decoder only rounds differently.
async fn check_lossy(name: &'static str, length: Length, min_snr_db: f64) -> anyhow::Result<()> {
    let track = whole(name);
    let library = Library::of(&[track]).await?;
    let delivered = library
        .serve(track, request("flac", None), DeliveryTarget::Download)
        .await?;
    let clip = track.input().clip;
    delivered.assert_stream("flac", "flac", clip.rate, clip.channels);
    delivered.assert_audio(track, length, Lossy(min_snr_db));
    delivered.assert_audio(track, length, Decoded(DECODERS_AGREE_DB));
    Ok(())
}

/// How far apart two decoders of the same lossy stream may be, in decibels of the signal above
/// their difference.
const DECODERS_AGREE_DB: f64 = 50.0;

/// Checks that `name` is served as it is, as a stream asking for nothing else gets it.
async fn check_served_as_is(name: &'static str, content_type: &str) -> anyhow::Result<()> {
    let track = whole(name);
    let library = Library::of(&[track]).await?;
    let delivered = library
        .serve(track, ServeTrackOptions::default(), DeliveryTarget::Stream)
        .await?;
    delivered.assert_content_type(content_type);
    assert!(
        delivered.body == std::fs::read(track.input().path())?,
        "{name} is served as it is"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn wav_16_bit() -> anyhow::Result<()> {
    check("pcm-s16.wav", Length::Exact, Exact(16)).await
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
async fn wav_float() -> anyhow::Result<()> {
    check("pcm-f32.wav", Length::Exact, Rounded(24)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn wav_8_bit() -> anyhow::Result<()> {
    check("pcm-u8.wav", Length::Exact, Exact(8)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn wav_extensible_5_1() -> anyhow::Result<()> {
    check("pcm-51.wav", Length::Exact, Exact(16)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn aiff_16_bit() -> anyhow::Result<()> {
    check("pcm-s16.aiff", Length::Exact, Exact(16)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn aiff_24_bit() -> anyhow::Result<()> {
    check("pcm-s24.aiff", Length::Exact, Exact(24)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn aifc_little_endian() -> anyhow::Result<()> {
    check("pcm-sowt.aifc", Length::Exact, Exact(16)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn flac_16_bit() -> anyhow::Result<()> {
    check("flac-16.flac", Length::Exact, Exact(16)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn flac_24_bit_96_khz() -> anyhow::Result<()> {
    check("flac-24-96k.flac", Length::Exact, Exact(24)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn flac_24_bit_192_khz() -> anyhow::Result<()> {
    check("flac-24-192k.flac", Length::Exact, Exact(24)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn flac_5_1() -> anyhow::Result<()> {
    check("flac-51.flac", Length::Exact, Exact(16)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn flac_noise() -> anyhow::Result<()> {
    check("noise.flac", Length::Exact, Exact(16)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn alac_16_bit() -> anyhow::Result<()> {
    check("alac-16.m4a", Length::Exact, Exact(16)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn alac_24_bit() -> anyhow::Result<()> {
    check("alac-24.m4a", Length::Exact, Exact(24)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn mp3_cbr_with_a_lame_header() -> anyhow::Result<()> {
    check_lossy("mp3-cbr.mp3", Length::Exact, 22.0).await
}

#[tokio::test(flavor = "multi_thread")]
async fn mp3_vbr_with_a_xing_header() -> anyhow::Result<()> {
    check_lossy("mp3-vbr.mp3", Length::Exact, 35.0).await
}

#[tokio::test(flavor = "multi_thread")]
async fn mp3_noise() -> anyhow::Result<()> {
    check_lossy("noise.mp3", Length::Exact, 4.0).await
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
async fn vorbis_mono() -> anyhow::Result<()> {
    check_lossy("vorbis-mono.ogg", Length::Exact, 33.0).await
}

#[tokio::test(flavor = "multi_thread")]
async fn vorbis_stereo() -> anyhow::Result<()> {
    check_lossy("vorbis-stereo.ogg", Length::Exact, 30.0).await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "5.1 Vorbis decodes 64 frames past the last page's granule position"]
async fn vorbis_5_1() -> anyhow::Result<()> {
    check_lossy("vorbis-51.ogg", Length::Exact, 5.0).await
}

#[tokio::test(flavor = "multi_thread")]
async fn opus_stereo() -> anyhow::Result<()> {
    check_lossy("opus-stereo.opus", Length::Exact, 33.0).await
}

#[tokio::test(flavor = "multi_thread")]
async fn opus_5_1() -> anyhow::Result<()> {
    check_lossy("opus-51.opus", Length::Exact, 15.0).await
}

#[tokio::test(flavor = "multi_thread")]
async fn speex_is_served_as_it_is() -> anyhow::Result<()> {
    check_served_as_is("speex.spx", "audio/ogg").await
}

#[tokio::test(flavor = "multi_thread")]
async fn aac_5_1_is_served_as_it_is() -> anyhow::Result<()> {
    check_served_as_is("aac-51.m4a", "audio/mp4").await
}
