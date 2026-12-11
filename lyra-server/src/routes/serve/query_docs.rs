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

pub(crate) const DOWNLOAD_METADATA: &str = "Download tags and artwork. `track` (default) uses the track's catalog metadata and selected cover, keeping the audio intact when no conversion is requested. `file` uses embedded tags and pictures, returning the original bytes when possible and translating supported fields on conversion. Streams and HLS are unaffected.";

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
         Ogg; a request whose entries name a format passes no `format`. `copy`, and a codec that \
         is the source's own, keep the source's audio as it is: the source file is sent where the \
         output format writes the file's container, `aac` writing ADTS as a stream and MP4 as a \
         download, and otherwise its packets are copied into the output format's container where \
         that holds the codec, as Ogg Opus is into `m4a` and ADTS into a downloaded `aac`; the \
         source's codec is otherwise encoded anew. An unrecognised name \
         fails with 400, as do a pair `format` doesn't list, `copy` with a format, and a list \
         naming no codec the output format takes.",
        ticked(lyra_transcode::SUPPORTED_CODECS.iter().copied()),
        HE_AAC,
    )
}

/// What `copy_profiles` gates.
pub(crate) const COPY_PROFILES: &str = "Optional comma-separated `container/codec` pairs the \
     client plays as they are (e.g. m4a/aac,ogg/opus,flac/flac), named as `source.container` and \
     `source.codec` of a delivery description. When given, they narrow `copy` alone: it sends \
     the source file as it is only if its pair is listed, and otherwise copies its audio into a \
     listed container of its codec other than its own, the requested `format`'s or else the \
     first the transcoder writes, before the next codec preference applies. A codec preference \
     naming the source's codec keeps its audio whatever the list names. With the list, `copy` \
     keeps no source whose codec is unknown, and for an empty list none at all; without it, \
     `copy` may send any source as it is.";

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
