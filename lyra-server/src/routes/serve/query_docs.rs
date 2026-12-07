// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! The names delivery accepts in its query parameters, as their OpenAPI descriptions list them.

use lyra_transcode::{
    AudioCodec,
    AudioFormat,
};

use crate::services::hls::codec::HLS_CODECS;

fn ticked<'a>(names: impl IntoIterator<Item = &'a str>) -> String {
    names
        .into_iter()
        .map(|name| format!("`{name}`"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Each format with the codecs it takes, such as `` `ogg` (`vorbis`, `opus`, `flac`) ``.
pub(crate) fn format_codecs() -> String {
    lyra_transcode::SUPPORTED_FORMATS
        .iter()
        .filter_map(|name| AudioFormat::parse(name))
        .map(|format| {
            let codecs = ticked(format.compatible_codecs().iter().map(AudioCodec::as_str));
            format!("`{}` ({codecs})", format.as_str())
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// What `he_aac` encodes, which its name alone doesn't say.
pub(crate) const HE_AAC: &str = "`he_aac` is HE-AAC, or HE-AAC v2 for stereo at 32 kbit/s or less, \
     and targets 64 kbit/s unless a bitrate is set.";

/// What a `codec` preference list takes, after its own opening.
pub(crate) fn codec_preferences() -> String {
    format!(
        "from: {}. {} An entry may name the format to encode its codec in as `format/codec`, one of \
         the pairs `format` lists: `copy,m4a/opus,m4a/aac` sends the source as it is, or else Opus \
         in MP4. A bare codec is encoded in `format`, or else in its own format, as `opus` is in \
         Ogg; a request whose entries name a format passes no `format`. An unrecognised name \
         fails with 400, as do a pair `format` doesn't list, `copy` with a format, and a list \
         naming no codec the output format takes.",
        ticked(lyra_transcode::SUPPORTED_CODECS.iter().copied()),
        HE_AAC,
    )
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
    let rates = lyra_transcode::SUPPORTED_SAMPLE_RATES_HZ;
    format!(
        "Sample rate cap in Hz, from {} to {}; ignored when the source's sample rate is no higher.",
        rates.start(),
        rates.end()
    )
}
