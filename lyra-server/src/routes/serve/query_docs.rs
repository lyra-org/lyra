// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! The names delivery accepts in its query parameters, as their OpenAPI descriptions list them.

use lyra_ffmpeg::AudioCodec;

use crate::services::{
    delivery::decision::supported_formats,
    hls::codec::HLS_CODECS,
};

fn ticked<'a>(names: impl IntoIterator<Item = &'a str>) -> String {
    names
        .into_iter()
        .map(|name| format!("`{name}`"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Each format with the codecs it takes, such as `` `ogg` (`vorbis`, `opus`, `flac`) ``.
pub(crate) fn format_codecs() -> String {
    supported_formats()
        .map(|format| {
            let codecs = ticked(format.compatible_codecs().iter().map(AudioCodec::as_str));
            format!("`{}` ({codecs})", format.as_str())
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// The formats a stream sends only as the source is.
pub(crate) fn unstreamable_formats() -> String {
    ticked(
        supported_formats()
            .filter(|format| !format.supports_streaming())
            .map(|format| format.as_str()),
    )
}

pub(crate) fn codec_names() -> String {
    ticked(lyra_ffmpeg::SUPPORTED_CODECS.iter().copied())
}

/// The codecs HLS encodes, then `copy`.
pub(crate) fn hls_codec_names() -> String {
    ticked(
        HLS_CODECS
            .iter()
            .map(AudioCodec::as_str)
            .chain([AudioCodec::Copy.as_str()]),
    )
}

pub(crate) fn sample_rate_hz() -> String {
    let rates = lyra_ffmpeg::SUPPORTED_SAMPLE_RATES_HZ;
    format!(
        "Sample rate cap in Hz, from {} to {}; ignored when the source's sample rate is no higher.",
        rates.start(),
        rates.end()
    )
}
