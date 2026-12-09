// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Each output format and codec, streamed and downloaded, from one 16-bit stereo FLAC input.

use super::*;
use DeliveryTarget::{
    Download,
    Stream,
};
use Fidelity::{
    Exact,
    Lossy,
};

const SOURCE: Track = whole("flac-16.flac");

/// What a request for an output gets.
struct Output {
    source: Track,
    format: &'static str,
    codec: Option<&'static str>,
    bitrate_bps: Option<u32>,
    target: DeliveryTarget,
    content_type: &'static str,
    container: Container,
    probed_codec: Codec,
    sample_rate: u32,
    /// The bits per sample of integer audio.
    bits: Option<u32>,
    profile: Option<Profile>,
    length: Length,
    fidelity: Fidelity,
}

async fn check(output: Output) -> anyhow::Result<()> {
    let source = output.source;
    let library = Library::of(&[source]).await?;
    let options = ServeTrackOptions {
        bitrate_bps: output.bitrate_bps,
        ..request(output.format, output.codec)
    };
    let delivered = library.serve(source, options, output.target).await?;
    delivered.assert_content_type(output.content_type);
    delivered.assert_stream(
        output.container,
        output.probed_codec,
        output.sample_rate,
        source.input().clip.channels,
    );
    if let Some(bits) = output.bits {
        delivered.assert_bits(bits);
    }
    if let Some(profile) = output.profile {
        delivered.assert_profile(profile);
    }
    delivered.assert_audio(source, output.length, output.fidelity);
    Ok(())
}

const MP3: Output = Output {
    source: SOURCE,
    format: "mp3",
    codec: None,
    bitrate_bps: None,
    target: Download,
    content_type: "audio/mpeg",
    container: Container::Mp3,
    probed_codec: Codec::Mp3,
    sample_rate: 44_100,
    bits: None,
    profile: None,
    length: Length::Exact,
    fidelity: Lossy(25.0),
};

const FLAC: Output = Output {
    source: SOURCE,
    format: "flac",
    codec: None,
    bitrate_bps: None,
    target: Download,
    content_type: "audio/flac",
    container: Container::Flac,
    probed_codec: Codec::Flac,
    sample_rate: 44_100,
    bits: Some(16),
    profile: None,
    length: Length::Exact,
    fidelity: Exact(16),
};

const WAV: Output = Output {
    format: "wav",
    content_type: "audio/wav",
    container: Container::Wav,
    probed_codec: Codec::PcmS16Le,
    ..FLAC
};

const VORBIS: Output = Output {
    format: "ogg",
    codec: Some("vorbis"),
    content_type: "audio/ogg",
    container: Container::Ogg,
    probed_codec: Codec::Vorbis,
    fidelity: Lossy(35.0),
    ..MP3
};

const OPUS: Output = Output {
    format: "opus",
    content_type: "audio/ogg",
    container: Container::Ogg,
    probed_codec: Codec::Opus,
    sample_rate: 48_000,
    fidelity: Lossy(35.0),
    ..MP3
};

const AAC_IN_MP4: Output = Output {
    format: "aac",
    content_type: "audio/mp4",
    container: Container::Mp4,
    probed_codec: Codec::Aac,
    fidelity: Lossy(38.0),
    ..MP3
};

const HE_AAC: Output = Output {
    format: "m4a",
    codec: Some("he_aac"),
    profile: Some(Profile::HeAac),
    fidelity: Lossy(40.0),
    ..AAC_IN_MP4
};

/// HE-AAC v2 codes its stereo as parametric stereo, which keeps no channel's own waveform, so its
/// input has the same tune on both. A steady note matches itself a whole number of periods
/// later, so the input ends where the middle the priming is measured at falls between two notes.
const HE_AAC_V2: Output = Output {
    source: part("melody.opus", 0, 6_400),
    bitrate_bps: Some(32_000),
    sample_rate: 48_000,
    profile: Some(Profile::HeAacV2),
    fidelity: Lossy(20.0),
    ..HE_AAC
};

const OPUS_IN_MP4: Output = Output {
    format: "m4a",
    codec: Some("opus"),
    content_type: "audio/mp4",
    container: Container::Mp4,
    ..OPUS
};

const ALAC: Output = Output {
    format: "m4a",
    codec: Some("alac"),
    content_type: "audio/mp4",
    container: Container::Mp4,
    probed_codec: Codec::Alac,
    ..FLAC
};

const fn streamed(output: Output) -> Output {
    Output {
        target: Stream,
        ..output
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn mp3_download_is_gapless() -> anyhow::Result<()> {
    check(MP3).await
}

#[tokio::test(flavor = "multi_thread")]
async fn mp3_stream_keeps_its_priming() -> anyhow::Result<()> {
    check(Output {
        length: Length::Padded(MAX_PRIMING),
        ..streamed(MP3)
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn wav_stream() -> anyhow::Result<()> {
    check(streamed(WAV)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn wav_24_bit_download() -> anyhow::Result<()> {
    check(Output {
        codec: Some("pcm_s24le"),
        probed_codec: Codec::PcmS24Le,
        bits: Some(24),
        ..WAV
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn ogg_vorbis_stream() -> anyhow::Result<()> {
    check(streamed(VORBIS)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn opus_stream() -> anyhow::Result<()> {
    check(streamed(OPUS)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn aac_download_is_gapless_mp4() -> anyhow::Result<()> {
    check(AAC_IN_MP4).await
}

#[tokio::test(flavor = "multi_thread")]
async fn aac_stream_is_adts_with_its_priming() -> anyhow::Result<()> {
    check(Output {
        content_type: "audio/aac",
        container: Container::Adts,
        length: Length::Padded(MAX_PRIMING),
        ..streamed(AAC_IN_MP4)
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn m4a_aac_stream_trims_its_priming() -> anyhow::Result<()> {
    check(Output {
        format: "m4a",
        length: Length::Padded(0),
        ..streamed(AAC_IN_MP4)
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn m4a_opus_download() -> anyhow::Result<()> {
    check(OPUS_IN_MP4).await
}

#[tokio::test(flavor = "multi_thread")]
async fn m4a_opus_stream_trims_its_pre_skip() -> anyhow::Result<()> {
    check(Output {
        length: Length::Padded(0),
        ..streamed(OPUS_IN_MP4)
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn m4a_opus_5_1_download() -> anyhow::Result<()> {
    check(Output {
        source: whole("flac-51.flac"),
        fidelity: Lossy(15.0),
        ..OPUS_IN_MP4
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn m4a_alac_download() -> anyhow::Result<()> {
    check(ALAC).await
}

#[tokio::test(flavor = "multi_thread")]
async fn he_aac_m4a_download_is_gapless() -> anyhow::Result<()> {
    check(HE_AAC).await
}

#[tokio::test(flavor = "multi_thread")]
async fn he_aac_download_as_aac_is_gapless_mp4() -> anyhow::Result<()> {
    check(Output {
        format: "aac",
        ..HE_AAC
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn he_aac_stream_is_adts_with_its_priming() -> anyhow::Result<()> {
    check(Output {
        format: "aac",
        content_type: "audio/aac",
        container: Container::Adts,
        length: Length::Padded(MAX_PRIMING),
        ..streamed(HE_AAC)
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn m4a_he_aac_stream_trims_its_priming() -> anyhow::Result<()> {
    check(Output {
        length: Length::Padded(0),
        ..streamed(HE_AAC)
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn he_aac_v2_m4a_download_is_gapless() -> anyhow::Result<()> {
    check(HE_AAC_V2).await
}

#[tokio::test(flavor = "multi_thread")]
async fn he_aac_v2_stream_is_adts_with_its_priming() -> anyhow::Result<()> {
    check(Output {
        format: "aac",
        content_type: "audio/aac",
        container: Container::Adts,
        length: Length::Padded(MAX_PRIMING),
        ..streamed(HE_AAC_V2)
    })
    .await
}
