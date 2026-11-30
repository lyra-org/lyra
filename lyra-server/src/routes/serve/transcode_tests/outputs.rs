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
    format: &'static str,
    codec: Option<&'static str>,
    target: DeliveryTarget,
    content_type: &'static str,
    container: &'static str,
    probed_codec: &'static str,
    sample_rate: u32,
    /// The bits per sample of integer audio.
    bits: Option<u32>,
    length: Length,
    fidelity: Fidelity,
}

async fn check(output: Output) -> anyhow::Result<()> {
    let library = Library::of(&[SOURCE]).await?;
    let delivered = library
        .serve(SOURCE, request(output.format, output.codec), output.target)
        .await?;
    delivered.assert_content_type(output.content_type);
    delivered.assert_stream(output.container, output.probed_codec, output.sample_rate, 2);
    if let Some(bits) = output.bits {
        delivered.assert_bits(bits);
    }
    delivered.assert_audio(SOURCE, output.length, output.fidelity);
    Ok(())
}

const MP3: Output = Output {
    format: "mp3",
    codec: None,
    target: Download,
    content_type: "audio/mpeg",
    container: "mp3",
    probed_codec: "mp3",
    sample_rate: 44_100,
    bits: None,
    length: Length::Exact,
    fidelity: Lossy(25.0),
};

const FLAC: Output = Output {
    format: "flac",
    codec: None,
    target: Download,
    content_type: "audio/flac",
    container: "flac",
    probed_codec: "flac",
    sample_rate: 44_100,
    bits: Some(16),
    length: Length::Exact,
    fidelity: Exact(16),
};

const WAV: Output = Output {
    format: "wav",
    content_type: "audio/wav",
    container: "wav",
    probed_codec: "pcm_s16le",
    ..FLAC
};

const AIFF: Output = Output {
    format: "aiff",
    content_type: "audio/aiff",
    container: "aiff",
    probed_codec: "pcm_s16be",
    ..FLAC
};

const VORBIS: Output = Output {
    format: "ogg",
    content_type: "audio/ogg",
    container: "ogg",
    probed_codec: "vorbis",
    fidelity: Lossy(35.0),
    ..MP3
};

const OPUS: Output = Output {
    format: "opus",
    content_type: "audio/ogg",
    container: "ogg",
    probed_codec: "opus",
    sample_rate: 48_000,
    fidelity: Lossy(35.0),
    ..MP3
};

const AAC_IN_MP4: Output = Output {
    format: "aac",
    content_type: "audio/mp4",
    container: "mov,mp4,m4a,3gp,3g2,mj2",
    probed_codec: "aac",
    fidelity: Lossy(38.0),
    ..MP3
};

const ALAC: Output = Output {
    format: "m4a",
    codec: Some("alac"),
    content_type: "audio/mp4",
    container: "mov,mp4,m4a,3gp,3g2,mj2",
    probed_codec: "alac",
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
async fn flac_download() -> anyhow::Result<()> {
    check(FLAC).await
}

#[tokio::test(flavor = "multi_thread")]
async fn flac_stream() -> anyhow::Result<()> {
    check(streamed(FLAC)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn wav_download() -> anyhow::Result<()> {
    check(WAV).await
}

#[tokio::test(flavor = "multi_thread")]
async fn wav_stream() -> anyhow::Result<()> {
    check(streamed(WAV)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn wav_24_bit_download() -> anyhow::Result<()> {
    check(Output {
        codec: Some("pcm_s24le"),
        probed_codec: "pcm_s24le",
        bits: Some(24),
        ..WAV
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn aiff_download() -> anyhow::Result<()> {
    check(AIFF).await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "a streamed AIFF leaves its FORM and SSND sizes zero, which FFmpeg can't read"]
async fn aiff_stream() -> anyhow::Result<()> {
    check(streamed(AIFF)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn ogg_vorbis_download() -> anyhow::Result<()> {
    check(VORBIS).await
}

#[tokio::test(flavor = "multi_thread")]
async fn ogg_vorbis_stream() -> anyhow::Result<()> {
    check(streamed(VORBIS)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn ogg_opus_download() -> anyhow::Result<()> {
    check(Output {
        format: "ogg",
        codec: Some("opus"),
        ..OPUS
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn ogg_flac_download() -> anyhow::Result<()> {
    check(Output {
        format: "ogg",
        codec: Some("flac"),
        content_type: "audio/ogg",
        container: "ogg",
        ..FLAC
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn opus_download() -> anyhow::Result<()> {
    check(OPUS).await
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
        container: "aac",
        length: Length::Padded(MAX_PRIMING),
        ..streamed(AAC_IN_MP4)
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn m4a_aac_download() -> anyhow::Result<()> {
    check(Output {
        format: "m4a",
        ..AAC_IN_MP4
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
async fn m4a_alac_download() -> anyhow::Result<()> {
    check(ALAC).await
}

#[tokio::test(flavor = "multi_thread")]
async fn m4a_alac_stream() -> anyhow::Result<()> {
    check(streamed(ALAC)).await
}

#[tokio::test(flavor = "multi_thread")]
async fn alac_download() -> anyhow::Result<()> {
    check(Output {
        format: "alac",
        codec: None,
        ..ALAC
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn webm_opus_stream() -> anyhow::Result<()> {
    check(streamed(Output {
        format: "webm",
        content_type: "audio/webm",
        container: "matroska,webm",
        ..OPUS
    }))
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn webm_vorbis_download() -> anyhow::Result<()> {
    check(Output {
        format: "webm",
        codec: Some("vorbis"),
        content_type: "audio/webm",
        container: "matroska,webm",
        ..VORBIS
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "WMA output drops the first 2048 frames of the input"]
async fn wma_download() -> anyhow::Result<()> {
    check(Output {
        format: "wma",
        content_type: "audio/x-ms-wma",
        container: "asf",
        probed_codec: "wmav2",
        fidelity: Lossy(20.0),
        ..MP3
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn caf_download_copies_the_source_audio() -> anyhow::Result<()> {
    check(Output {
        format: "caf",
        content_type: "audio/x-caf",
        container: "caf",
        ..FLAC
    })
    .await
}
