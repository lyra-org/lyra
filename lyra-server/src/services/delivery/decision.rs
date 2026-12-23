// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_db::track_sources::{
    SourceCodec,
    SourceContainer,
};
use lyra_transcode::{
    AudioCodec,
    AudioFormat,
    AudioVbrMode,
    EncoderProbe,
    Output,
};

use super::{
    DeliveryError,
    ValidatedTrackSource,
    source::file_copy_fits,
};
use crate::services::playback_sources::{
    SourceDescription,
    transcoder_container,
};

const DEFAULT_VBR_CHANNELS: u32 = 2;

/// The bitrate a lossy encode with `codec` targets where nothing sets one, for files and HLS
/// alike: HE-AAC's is a low one, at which it codes better than AAC-LC.
pub(crate) fn default_lossy_bitrate_kbps(codec: AudioCodec) -> u32 {
    match codec {
        AudioCodec::HeAac => 64,
        _ => 192,
    }
}

#[derive(Default)]
pub(crate) struct ValidatedRequest {
    pub(crate) format: Option<AudioFormat>,
    pub(crate) codecs: Vec<CodecPreference>,
    /// The containers and codecs `copy` may deliver; `None` lets it deliver any.
    pub(crate) copy_profiles: Option<Vec<CopyProfile>>,
}

impl ValidatedRequest {
    /// Whether `copy` may send the source file as it is: its own pair is listed.
    fn allows_copy_of(&self, source: &ValidatedTrackSource) -> bool {
        let Some(profiles) = &self.copy_profiles else {
            return true;
        };
        let (Some(container), Some(codec)) = (source.format.container, source.format.codec) else {
            return false;
        };
        profiles.contains(&CopyProfile { container, codec })
    }

    /// Whether `copy` may copy the source's audio into a file of `format`: a listed pair is of
    /// the source's codec in the container `format` writes.
    fn allows_remux_into(
        &self,
        source: &ValidatedTrackSource,
        format: AudioFormat,
        streaming: bool,
    ) -> bool {
        let Some(profiles) = &self.copy_profiles else {
            return true;
        };
        profiles.iter().any(|profile| {
            Some(profile.codec) == source.format.codec
                && transcoder_container(profile.container) == Some(format.container(streaming))
        })
    }

    /// Whether the preferences name nothing but `copy`.
    fn copy_only(&self) -> bool {
        !self.codecs.is_empty()
            && self
                .codecs
                .iter()
                .all(|preference| matches!(preference, CodecPreference::Copy))
    }
}

/// An entry of a request's codec preferences: `copy`, or a codec to encode, in the format the
/// entry names, as `m4a/opus` does, or else in the request's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CodecPreference {
    Copy,
    Encode {
        format: Option<AudioFormat>,
        codec: AudioCodec,
    },
}

impl CodecPreference {
    fn parse(entry: &str) -> Result<Self, DeliveryError> {
        let (format, name) = match entry.split_once('/') {
            Some((format, name)) => {
                let format = AudioFormat::parse(format.trim()).ok_or_else(|| {
                    DeliveryError::bad_request(format!(
                        "Unsupported codec format: {entry}. Supported formats: {:?}",
                        lyra_transcode::SUPPORTED_FORMATS
                    ))
                })?;
                (Some(format), name.trim())
            }
            None => (None, entry),
        };
        let codec = AudioCodec::parse(name).ok_or_else(|| {
            DeliveryError::bad_request(format!(
                "Unsupported codec: {entry}. Supported codecs: {:?}",
                lyra_transcode::SUPPORTED_CODECS
            ))
        })?;
        match (format, codec) {
            (None, AudioCodec::Copy) => Ok(Self::Copy),
            (Some(_), AudioCodec::Copy) => Err(DeliveryError::bad_request(format!(
                "Invalid codec: {entry}. copy takes the requested format, so it names none"
            ))),
            (Some(format), codec) if !format.supports_codec(codec) => {
                Err(DeliveryError::bad_request(format!(
                    "Invalid codec: {entry}. Format '{}' takes [{}]",
                    format.as_str(),
                    codec_names(format.compatible_codecs())
                )))
            }
            (format, codec) => Ok(Self::Encode { format, codec }),
        }
    }

    fn names_format(&self) -> bool {
        matches!(
            self,
            Self::Encode {
                format: Some(_),
                ..
            }
        )
    }
}

impl std::fmt::Display for CodecPreference {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Copy => f.write_str(AudioCodec::Copy.as_str()),
            Self::Encode {
                format: Some(format),
                codec,
            } => write!(f, "{}/{}", format.as_str(), codec.as_str()),
            Self::Encode {
                format: None,
                codec,
            } => f.write_str(codec.as_str()),
        }
    }
}

/// A source container and codec a client plays as they are, named as a delivery describes its
/// source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct CopyProfile {
    container: SourceContainer,
    codec: SourceCodec,
}

fn parse_copy_profiles(
    copy_profiles: Option<String>,
) -> Result<Option<Vec<CopyProfile>>, DeliveryError> {
    let Some(copy_profiles) = copy_profiles else {
        return Ok(None);
    };

    copy_profiles
        .split(',')
        .map(str::trim)
        .filter(|profile| !profile.is_empty())
        .map(|profile| {
            let (container, codec) = profile.split_once('/').ok_or_else(|| {
                DeliveryError::bad_request(format!(
                    "Invalid copy profile: {profile}. Expected container/codec, such as m4a/aac."
                ))
            })?;
            let container = SourceContainer::parse(container).ok_or_else(|| {
                DeliveryError::bad_request(format!(
                    "Unsupported copy profile container: {container}. Supported containers: {:?}",
                    SourceContainer::VALUES
                ))
            })?;
            let codec = SourceCodec::parse(codec).ok_or_else(|| {
                DeliveryError::bad_request(format!(
                    "Unsupported copy profile codec: {codec}. Supported codecs: {:?}",
                    SourceCodec::VALUES
                ))
            })?;
            Ok(CopyProfile { container, codec })
        })
        .collect::<Result<Vec<_>, _>>()
        .map(Some)
}

fn parse_codec_preferences(codec: Option<String>) -> Result<Vec<CodecPreference>, DeliveryError> {
    codec
        .as_deref()
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(CodecPreference::parse)
        .collect()
}

/// The codecs of an HLS request's `codec` preferences. HLS picks its segments' container, so an
/// entry naming a format is refused.
pub(crate) fn validate_hls_codecs(codec: Option<String>) -> Result<Vec<AudioCodec>, DeliveryError> {
    parse_codec_preferences(codec)?
        .into_iter()
        .map(|preference| match preference {
            CodecPreference::Copy => Ok(AudioCodec::Copy),
            CodecPreference::Encode {
                format: None,
                codec,
            } => Ok(codec),
            CodecPreference::Encode {
                format: Some(_), ..
            } => Err(DeliveryError::bad_request(format!(
                "Invalid HLS codec: {preference}. HLS picks its segments' container, so a codec \
                 names no format"
            ))),
        })
        .collect()
}

fn codec_names(codecs: &[AudioCodec]) -> String {
    codecs
        .iter()
        .map(AudioCodec::as_str)
        .collect::<Vec<_>>()
        .join(", ")
}

fn incompatible_codecs_error(
    output_format: AudioFormat,
    preferences: &[CodecPreference],
) -> DeliveryError {
    let requested = preferences
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    DeliveryError::bad_request(format!(
        "Requested codecs [{requested}] are not compatible with format '{}'. Supported codecs: [{}]",
        output_format.extension(),
        codec_names(output_format.compatible_codecs())
    ))
}

pub(crate) fn validate_request(
    format: Option<String>,
    codec: Option<String>,
    copy_profiles: Option<String>,
) -> Result<ValidatedRequest, DeliveryError> {
    let format = match format {
        Some(fmt) => {
            let parsed = AudioFormat::parse(&fmt).ok_or_else(|| {
                DeliveryError::bad_request(format!(
                    "Unsupported format: {}. Supported formats: {:?}",
                    fmt,
                    lyra_transcode::SUPPORTED_FORMATS
                ))
            })?;
            Some(parsed)
        }
        None => None,
    };
    let codecs = parse_codec_preferences(codec)?;
    if format.is_some() && codecs.iter().any(CodecPreference::names_format) {
        return Err(DeliveryError::bad_request(
            "format can't be given with codec entries that name their own format, such as m4a/opus",
        ));
    }
    let copy_profiles = parse_copy_profiles(copy_profiles)?;
    Ok(ValidatedRequest {
        format,
        codecs,
        copy_profiles,
    })
}

/// The formats a copy into a listed container is written in, the first that writes the container
/// and holds the codec taken.
const REMUX_FORMATS: [AudioFormat; 7] = [
    AudioFormat::M4a,
    AudioFormat::Alac,
    AudioFormat::Aac,
    AudioFormat::Ogg,
    AudioFormat::Opus,
    AudioFormat::Flac,
    AudioFormat::Mp3,
];

/// The format of a delivered file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FileFormat {
    /// One the transcoder writes.
    Written(AudioFormat),
    /// One it doesn't, which only a source file sent as it is has.
    Ape,
    Musepack,
    WavPack,
}

impl FileFormat {
    /// The format of the source file, when its scan told it.
    fn of(source: &ValidatedTrackSource) -> Option<Self> {
        if let Some(format) = source.entry_format {
            return Some(Self::Written(format));
        }
        match source.format.container? {
            SourceContainer::Ape => Some(Self::Ape),
            SourceContainer::Mpc => Some(Self::Musepack),
            SourceContainer::WavPack => Some(Self::WavPack),
            // MPEG audio of another layer than MP3's.
            SourceContainer::Mp3 => Some(Self::Written(AudioFormat::Mp3)),
            _ => None,
        }
    }

    fn written(self) -> Option<AudioFormat> {
        match self {
            Self::Written(format) => Some(format),
            Self::Ape | Self::Musepack | Self::WavPack => None,
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Written(format) => format.as_str(),
            Self::Ape => SourceContainer::Ape.as_str(),
            Self::Musepack => SourceContainer::Mpc.as_str(),
            Self::WavPack => SourceContainer::WavPack.as_str(),
        }
    }

    fn mime_type(self, streaming: bool) -> &'static str {
        match self {
            Self::Written(format) => format.mime_type(streaming),
            Self::Ape => "audio/x-ape",
            Self::Musepack => "audio/x-musepack",
            Self::WavPack => "audio/x-wavpack",
        }
    }

    pub(crate) fn extension(self) -> &'static str {
        match self {
            Self::Written(format) => format.extension(),
            Self::Ape => "ape",
            Self::Musepack => "mpc",
            Self::WavPack => "wv",
        }
    }
}

/// How a delivery keeps the source's audio as it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kept {
    /// The source file, as it is, of this format.
    AsIs(FileFormat),
    /// The source's packets, copied into a file of this format.
    Remuxed(AudioFormat),
}

impl Kept {
    fn format(self) -> FileFormat {
        match self {
            Self::AsIs(format) => format,
            Self::Remuxed(format) => FileFormat::Written(format),
        }
    }
}

/// What a request's preferences resolve to for a source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Resolved {
    Kept(Kept),
    Encoded(AudioFormat, AudioCodec),
}

/// Whether a file of `format` is the source file's own format: one written in its container
/// that holds its codec, as `ogg` is of an Ogg Opus file and `alac` of an M4A ALAC file, but
/// `aac` of an ADTS file only as a stream, a download of `aac` being MP4. Where its container or
/// codec is unknown, the format its entry names.
fn is_own_format(source: &ValidatedTrackSource, format: AudioFormat, streaming: bool) -> bool {
    match (
        source.format.container.and_then(transcoder_container),
        source.source_codec,
    ) {
        (Some(container), Some(codec)) => {
            container == format.container(streaming) && format.supports_codec(codec)
        }
        _ => source.entry_format == Some(format),
    }
}

/// Whether the transcoder copies the source's packets into a file of `format`.
fn remuxes_into(source: &ValidatedTrackSource, format: AudioFormat, streaming: bool) -> bool {
    source
        .source_codec
        .is_some_and(|codec| format.copies(codec, streaming))
}

/// The first of a request's preferences the source can take, keeping its audio as it is where
/// `keep` lets a preference keep it, and encoding it otherwise.
///
/// `copy` sends the source file as it is, in the requested format where that is the file's own,
/// where `copy_profiles` lists its container and codec; otherwise it copies its packets into the
/// requested format, or without one into the first listed container of the source's codec
/// other than its own. A codec named in a format, its entry's, else the request's, else the
/// codec's own, keeps the source's audio where it is the source's codec, whatever
/// `copy_profiles` lists: the source file as it is where the format is its own, and else its
/// packets copied into the format where the transcoder copies them. Without preferences, the
/// request is as of `copy` then the default codec of the requested format, or else the
/// source's, or else FLAC for lossless audio in a format the transcoder doesn't write.
fn resolve_output(
    validated: &ValidatedRequest,
    source: &ValidatedTrackSource,
    streaming: bool,
    keep: bool,
) -> Result<Resolved, DeliveryError> {
    let requested = validated.format;
    let as_is = validated.allows_copy_of(source);
    let own_file = FileFormat::of(source);
    let own = |format: AudioFormat| Kept::AsIs(own_file.unwrap_or(FileFormat::Written(format)));
    let copied = || match requested {
        Some(format) if is_own_format(source, format, streaming) => as_is.then(|| own(format)),
        Some(format) => (remuxes_into(source, format, streaming)
            && validated.allows_remux_into(source, format, streaming))
        .then_some(Kept::Remuxed(format)),
        None => match own_file {
            Some(format) if as_is => Some(Kept::AsIs(format)),
            _ => validated.copy_profiles.as_ref().and_then(|_| {
                REMUX_FORMATS
                    .into_iter()
                    .find(|&format| {
                        !is_own_format(source, format, streaming)
                            && remuxes_into(source, format, streaming)
                            && validated.allows_remux_into(source, format, streaming)
                    })
                    .map(Kept::Remuxed)
            }),
        },
    };
    let encoded = |format: AudioFormat, codec: AudioCodec| {
        if !keep || source.source_codec != Some(codec) {
            Resolved::Encoded(format, codec)
        } else if is_own_format(source, format, streaming) {
            Resolved::Kept(own(format))
        } else if remuxes_into(source, format, streaming) {
            Resolved::Kept(Kept::Remuxed(format))
        } else {
            Resolved::Encoded(format, codec)
        }
    };
    let unsupported_source = || {
        DeliveryError::bad_request(match source.format.container {
            Some(container) => format!(
                "Track source has unsupported format: {}",
                container.as_str()
            ),
            None => "Track source has unsupported format".to_string(),
        })
    };
    if validated.codecs.is_empty() {
        if keep && let Some(kept) = copied() {
            return Ok(Resolved::Kept(kept));
        }
        let format = requested
            .or(source.entry_format)
            .or_else(|| source.format.is_lossless().then_some(AudioFormat::Flac))
            .ok_or_else(unsupported_source)?;
        return Ok(encoded(format, format.default_codec()));
    }

    for preference in &validated.codecs {
        match *preference {
            CodecPreference::Copy => {
                if keep && let Some(kept) = copied() {
                    return Ok(Resolved::Kept(kept));
                }
            }
            CodecPreference::Encode { format, codec } => {
                if let Some(format) = format.or(requested).or_else(|| codec.preferred_format())
                    && format.supports_codec(codec)
                {
                    return Ok(encoded(format, codec));
                }
            }
        }
    }
    Err(match requested {
        Some(format) => incompatible_codecs_error(format, &validated.codecs),
        None => unsupported_source(),
    })
}

#[derive(Debug, Clone, Default)]
pub(crate) struct TranscodePolicy {
    /// The cap that constrains the delivery decision. `None` means the request
    /// asked for no reduction, so it must not force a re-encode.
    pub(crate) bitrate_bps: Option<u32>,
    /// The bitrate the encoder should actually target. A cap that is dropped for
    /// asking too much still pins this to the source, so dropping a cap never
    /// silently inflates the encode up to the default.
    pub(crate) encoder_bitrate_bps: Option<u32>,
    pub(crate) sample_rate_hz: Option<u32>,
    pub(crate) channels: Option<u32>,
    /// The channel count the encoder sees: the cap, else the source's. It sets no layout; rate
    /// control reads it to judge a bitrate per channel.
    pub(crate) encoder_channels: Option<u32>,
    /// The bit depth cap that constrains the delivery decision; `None` when the request asked for
    /// none, the source is no deeper, or the codec is lossy.
    pub(crate) bit_depth: Option<u32>,
    /// The bit depth a lossless encoder should store: the cap, else the source's.
    pub(crate) encoder_bit_depth: Option<u32>,
    pub(crate) prefer_vbr: bool,
}

impl TranscodePolicy {
    /// Whether the policy changes the audio beyond its bit depth: a bitrate, sample rate or
    /// channel count below the source's.
    fn reshapes(&self) -> bool {
        self.bitrate_bps.is_some() || self.sample_rate_hz.is_some() || self.channels.is_some()
    }
}

/// Per-request transcode knobs as supplied by the caller, before policy clamping.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct TranscodeKnobs {
    pub(crate) bitrate_bps: Option<u32>,
    pub(crate) sample_rate_hz: Option<u32>,
    pub(crate) channels: Option<u32>,
    pub(crate) bit_depth: Option<u32>,
    pub(crate) prefer_vbr: Option<bool>,
}

impl TranscodeKnobs {
    pub(crate) fn validate(self) -> Result<Self, DeliveryError> {
        if matches!(self.bitrate_bps, Some(0)) {
            return Err(DeliveryError::bad_request(
                "bitrate_bps must be greater than zero",
            ));
        }
        let rates = lyra_transcode::SUPPORTED_SAMPLE_RATES_HZ;
        if self.sample_rate_hz.is_some_and(|hz| !rates.contains(&hz)) {
            return Err(DeliveryError::bad_request(format!(
                "sample_rate_hz must be between {} and {} Hz",
                rates.start(),
                rates.end()
            )));
        }
        if matches!(self.channels, Some(0)) {
            return Err(DeliveryError::bad_request(
                "channels must be greater than zero",
            ));
        }
        if self.bit_depth.is_some_and(|bits| bits != 16 && bits != 24) {
            return Err(DeliveryError::bad_request("bit_depth must be 16 or 24"));
        }

        Ok(self)
    }
}

/// The source-side audio characteristics a policy is normalized against.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct SourceAudio {
    pub(crate) bitrate_bps: Option<u32>,
    pub(crate) sample_rate_hz: Option<u32>,
    pub(crate) channels: Option<u32>,
    /// Lossy sources read as 16 bits, the depth a lossless encoder stores their decoded audio at.
    pub(crate) bit_depth: Option<u32>,
    /// Whether the source is a known *lossy* codec, and therefore whether
    /// `bitrate_bps` is a quality ceiling worth encoding to.
    ///
    /// A lossless source's bitrate says how large the file is, not how much
    /// quality a lossy encoder could use. An unknown codec is treated the same
    /// as lossless: not pinnable.
    pub(crate) lossy: bool,
}

impl From<&ValidatedTrackSource> for SourceAudio {
    fn from(source: &ValidatedTrackSource) -> Self {
        let lossy = source
            .source_codec
            .is_some_and(|codec| !codec.is_lossless());
        Self {
            bitrate_bps: source.format.bitrate_bps,
            sample_rate_hz: source.format.sample_rate_hz,
            channels: source.format.channel_count,
            bit_depth: source.format.bit_depth.or(lossy.then_some(16)),
            lossy,
        }
    }
}

fn clamp_to_codec_minimum(output_codec: AudioCodec, bitrate_bps: u32) -> u32 {
    let Some(min) = output_codec
        .min_bitrate_bps()
        .filter(|min| bitrate_bps < *min)
    else {
        return bitrate_bps;
    };

    tracing::info!(
        target: "transcode_policy",
        codec = ?output_codec,
        requested_bps = bitrate_bps,
        clamped_bps = min,
        "bitrate below codec minimum; clamping"
    );
    min
}

fn clamp_to_codec_maximum(output_codec: AudioCodec, bitrate_bps: u32, channels: u32) -> u32 {
    let Some(max) = output_codec
        .max_bitrate_bps(channels)
        .filter(|max| bitrate_bps > *max)
    else {
        return bitrate_bps;
    };

    tracing::info!(
        target: "transcode_policy",
        codec = ?output_codec,
        requested_bps = bitrate_bps,
        channels,
        clamped_bps = max,
        "bitrate above codec maximum; clamping"
    );
    max
}

fn clamp_to_codec_bitrate_range(output_codec: AudioCodec, bitrate_bps: u32, channels: u32) -> u32 {
    clamp_to_codec_maximum(
        output_codec,
        clamp_to_codec_minimum(output_codec, bitrate_bps),
        channels,
    )
}

/// Normalizes the requested knobs against the source and the output codec.
///
/// A knob survives only when honoring it would change the audio downward. A
/// request at or above the source asks for no change we are willing to make —
/// we never upsample, upmix, or inflate a bitrate — so it is dropped, which is
/// what lets an equal-valued request stay a bit-exact passthrough. When the
/// source value is unknown the knob is kept, because a no-op cannot be proven.
pub(crate) fn apply_transcode_policy(
    knobs: TranscodeKnobs,
    output_codec: AudioCodec,
    source: SourceAudio,
) -> Result<TranscodePolicy, DeliveryError> {
    let knobs = knobs.validate()?;

    let sample_rate_hz = match knobs.sample_rate_hz {
        None => None,
        Some(hz)
            if source
                .sample_rate_hz
                .is_some_and(|source_hz| hz >= source_hz) =>
        {
            tracing::info!(
                target: "transcode_policy",
                codec = ?output_codec,
                requested_hz = hz,
                source_hz = source.sample_rate_hz,
                "requested sample rate is not below the source; delivering the source rate"
            );
            None
        }
        Some(hz) => match output_codec.native_sample_rate_hz() {
            Some(native) if hz != native => {
                tracing::info!(
                    target: "transcode_policy",
                    codec = ?output_codec,
                    requested_hz = hz,
                    delivered_hz = native,
                    "codec substitutes sample rate; delivering native rate"
                );
                Some(native)
            }
            _ => Some(hz),
        },
    };
    let sample_rate_hz = match sample_rate_hz {
        None => None,
        Some(hz) => {
            let delivered_hz =
                output_codec.encoded_sample_rate_hz(source.sample_rate_hz.unwrap_or(hz), Some(hz));
            if source
                .sample_rate_hz
                .is_some_and(|source_hz| delivered_hz >= source_hz)
            {
                tracing::info!(
                    target: "transcode_policy",
                    codec = ?output_codec,
                    requested_hz = hz,
                    delivered_hz,
                    source_hz = source.sample_rate_hz,
                    "encoder rate for the requested sample rate is not below the source; delivering the source rate"
                );
                None
            } else {
                Some(hz)
            }
        }
    };

    let channels = match knobs.channels {
        None => None,
        Some(ch) if source.channels.is_some_and(|source_ch| ch >= source_ch) => {
            tracing::info!(
                target: "transcode_policy",
                codec = ?output_codec,
                requested_channels = ch,
                source_channels = source.channels,
                "requested channel count is not below the source; delivering the source channels"
            );
            None
        }
        Some(ch) => Some(ch),
    };
    let lossless_output = output_codec.is_lossless();
    let bit_depth = match knobs.bit_depth {
        None => None,
        Some(bits) if !lossless_output => {
            tracing::info!(
                target: "transcode_policy",
                codec = ?output_codec,
                requested_bits = bits,
                "bit depth ignored for lossy codec"
            );
            None
        }
        Some(bits)
            if source
                .bit_depth
                .is_some_and(|source_bits| bits >= source_bits) =>
        {
            tracing::info!(
                target: "transcode_policy",
                codec = ?output_codec,
                requested_bits = bits,
                source_bits = source.bit_depth,
                "requested bit depth is not below the source; delivering the source depth"
            );
            None
        }
        Some(bits) => Some(bits),
    };
    let encoder_bit_depth = lossless_output
        .then(|| bit_depth.or(source.bit_depth))
        .flatten();

    let encoder_channels = channels
        .or(source.channels)
        .filter(|channels| *channels > 0)
        .unwrap_or(1);

    let (bitrate_bps, encoder_bitrate_bps) = match knobs.bitrate_bps {
        None => (None, None),
        Some(bps) => {
            if output_codec.is_lossless() {
                tracing::info!(
                    target: "transcode_policy",
                    codec = ?output_codec,
                    requested_bps = bps,
                    "bitrate cap ignored for lossless codec"
                );
                (None, None)
            } else if let Some(source_bps) = source.bitrate_bps
                && bps >= source_bps
            {
                // source bitrate is the average for VBR sources; peaks may exceed it and are not preserved here.
                let delivered_bps = source.lossy.then(|| {
                    clamp_to_codec_bitrate_range(
                        output_codec,
                        bps.min(source_bps),
                        encoder_channels,
                    )
                });
                tracing::info!(
                    target: "transcode_policy",
                    codec = ?output_codec,
                    requested_bps = bps,
                    source_bps,
                    lossy_source = source.lossy,
                    delivered_bps,
                    "cap at or above source bitrate; it no longer constrains the decision, and the encoder targets the source when the source is lossy"
                );
                (None, delivered_bps)
            } else {
                let delivered_bps =
                    clamp_to_codec_bitrate_range(output_codec, bps, encoder_channels);
                (Some(delivered_bps), Some(delivered_bps))
            }
        }
    };

    Ok(TranscodePolicy {
        bitrate_bps,
        encoder_bitrate_bps,
        sample_rate_hz,
        channels,
        encoder_channels: channels
            .or(source.channels)
            .filter(|channels| *channels > 0),
        bit_depth,
        encoder_bit_depth,
        prefer_vbr: knobs.prefer_vbr.unwrap_or(false),
    })
}

/// The sample rate an encode with `codec` delivers, under a cap of `cap_hz`, of a source at
/// `source_hz`, when known.
pub(crate) fn delivered_sample_rate(
    codec: AudioCodec,
    cap_hz: Option<u32>,
    source_hz: Option<u32>,
) -> Option<u32> {
    match (cap_hz, source_hz) {
        (Some(cap), source_hz) => {
            Some(codec.encoded_sample_rate_hz(source_hz.unwrap_or(cap), Some(cap)))
        }
        (None, Some(source_hz)) => Some(codec.encoded_sample_rate_hz(source_hz, None)),
        (None, None) => codec.native_sample_rate_hz(),
    }
}

/// Which endpoint a decision is being resolved for. Decides whether the output is
/// read as it is written, and which content type is delivered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeliveryTarget {
    Stream,
    Download,
}

impl DeliveryTarget {
    pub(crate) fn is_streaming(self) -> bool {
        matches!(self, Self::Stream)
    }

    fn content_type(self, output_format: FileFormat) -> &'static str {
        output_format.mime_type(self.is_streaming())
    }
}

/// The rate-control directive handed to the encoder. Exactly one of these
/// applies, so a bitrate is never recorded for an output that carries none.
///
/// `TargetBitrate` names the directive, not the outcome: it sets a target
/// bitrate and nothing else, so an encoder that is variable-bitrate by default
/// (Opus, for one) stays variable. It is not a claim of constant bitrate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum RateControl {
    TargetBitrate { bitrate_kbps: u32 },
    Abr { bitrate_kbps: u32 },
    Quality(u8),
}

impl RateControl {
    /// The target bitrate and VBR quality a description reports for `rate_control`.
    pub(crate) fn described(rate_control: Option<Self>) -> (Option<u32>, Option<u8>) {
        match rate_control {
            Some(Self::TargetBitrate { bitrate_kbps } | Self::Abr { bitrate_kbps }) => {
                (Some(bitrate_kbps.saturating_mul(1000)), None)
            }
            Some(Self::Quality(quality)) => (None, Some(quality)),
            None => (None, None),
        }
    }

    /// The rate control of a lossy `codec` encode targeting `bitrate_kbps` of audio with
    /// `channels` channels: the codec's VBR mode for that bitrate when VBR is preferred and the
    /// codec has one, else the bitrate as a target. File deliveries and HLS both resolve it here,
    /// judging the bitrate in the kilobits per second the encoder receives.
    pub(crate) fn resolve(
        codec: AudioCodec,
        bitrate_kbps: u32,
        channels: Option<u32>,
        prefer_vbr: bool,
    ) -> Self {
        let vbr_mode = prefer_vbr
            .then(|| {
                codec.vbr_mode(
                    bitrate_kbps.saturating_mul(1000),
                    channels.unwrap_or(DEFAULT_VBR_CHANNELS),
                )
            })
            .flatten();
        match vbr_mode {
            Some(AudioVbrMode::Quality(quality)) => Self::Quality(quality),
            Some(AudioVbrMode::Abr) => Self::Abr { bitrate_kbps },
            None => Self::TargetBitrate { bitrate_kbps },
        }
    }

    /// `output` encoding under this rate control.
    pub(crate) fn apply(self, output: Output) -> Output {
        match self {
            Self::Quality(quality) => output.audio_quality(quality),
            Self::Abr { bitrate_kbps } => output.audio_abr_bitrate_kbps(bitrate_kbps),
            Self::TargetBitrate { bitrate_kbps } => output.audio_bitrate_kbps(bitrate_kbps),
        }
    }
}

/// Encoder settings as they are actually handed to the encoder, after the lossy
/// rate-control defaults and the VBR gate have been applied.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub(crate) struct EncoderSettings {
    /// `None` when the codec carries no rate control (copy or lossless).
    pub(crate) rate_control: Option<RateControl>,
    pub(crate) sample_rate_hz: Option<u32>,
    pub(crate) channels: Option<u32>,
    /// The bit depth the encoder stores; `None` for lossy codecs, copy, and a lossless encode of
    /// a source of unknown depth.
    pub(crate) bit_depth: Option<u32>,
}

impl EncoderSettings {
    pub(super) fn resolve(codec: AudioCodec, policy: &TranscodePolicy) -> Self {
        let rate_controlled = !matches!(codec, AudioCodec::Copy) && !codec.is_lossless();
        let rate_control = rate_controlled.then(|| {
            RateControl::resolve(
                codec,
                encoder_bitrate_kbps(codec, policy.encoder_bitrate_bps),
                policy.encoder_channels.or(policy.channels),
                policy.prefer_vbr,
            )
        });

        Self {
            rate_control,
            sample_rate_hz: policy.sample_rate_hz,
            channels: policy.channels,
            bit_depth: policy
                .encoder_bit_depth
                .and_then(|bits| codec.encoded_bit_depth(bits)),
        }
    }

    /// `output` encoding with these settings.
    pub(crate) fn apply(self, mut output: Output) -> Output {
        if let Some(rate_control) = self.rate_control {
            output = rate_control.apply(output);
        }
        if let Some(hz) = self.sample_rate_hz {
            output = output.sample_rate_hz(hz);
        }
        if let Some(ch) = self.channels {
            output = output.channels(ch);
        }
        if let Some(bits) = self.bit_depth {
            output = output.bit_depth(bits);
        }
        output
    }
}

/// Why a delivery re-encodes instead of serving the source file. Every reason that applies is set.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct TranscodeReasons {
    /// The output container differs from the source's, or the source's is unknown.
    pub(crate) container: bool,
    /// The requested codecs rule out the source's audio in its own container.
    pub(crate) codec: bool,
    /// A bitrate cap below the source.
    pub(crate) bitrate: bool,
    /// A sample rate below the source.
    pub(crate) sample_rate: bool,
    /// A channel count below the source.
    pub(crate) channels: bool,
    /// A bit depth below the source.
    pub(crate) bit_depth: bool,
    /// Only part of the file is delivered: a CUE segment or a start offset.
    pub(crate) range: bool,
}

impl TranscodeReasons {
    pub(crate) fn names(self) -> Vec<&'static str> {
        [
            (self.container, "container"),
            (self.codec, "codec"),
            (self.bitrate, "bitrate"),
            (self.sample_rate, "sample_rate"),
            (self.channels, "channels"),
            (self.bit_depth, "bit_depth"),
            (self.range, "range"),
        ]
        .into_iter()
        .filter_map(|(set, name)| set.then_some(name))
        .collect()
    }
}

/// The single resolved answer to "what are we delivering, and how".
#[derive(Debug, Clone, Copy)]
pub(crate) struct DeliveryDecision {
    pub(crate) output_format: FileFormat,
    pub(crate) codec: AudioCodec,
    pub(crate) content_type: &'static str,
    /// The source file can be served verbatim; no transcode is needed.
    pub(crate) direct_passthrough: bool,
    pub(crate) encoder: EncoderSettings,
    /// The sample rate of the delivered audio, when known: the encoder's rate for an encode.
    pub(crate) sample_rate_hz: Option<u32>,
    /// Empty exactly when `direct_passthrough` is set.
    pub(crate) reasons: TranscodeReasons,
}

impl DeliveryDecision {
    /// Whether the source's packets are copied into another container.
    fn remuxes(&self) -> bool {
        self.codec == AudioCodec::Copy && !self.direct_passthrough
    }

    pub(crate) fn configure_output(&self, output: Output) -> Output {
        let mut output = output.codec(self.codec);
        if let FileFormat::Written(format) = self.output_format {
            output = output.audio_format(format);
        }
        self.encoder.apply(output)
    }
}

/// What a delivery decision serves, in the shape the API and plugins report it.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct DeliveryDescription {
    /// `false` when the original audio and container are kept. A download can still rewrite tags.
    pub(crate) transcode: bool,
    /// Why the audio or container changes: `container`, `codec`, `bitrate`,
    /// `sample_rate`, `channels`, `bit_depth`, or `range` (a CUE segment or a start offset).
    /// `container` alone where the source's audio is copied into another container as it is.
    /// Empty for the source file.
    pub(crate) reasons: Vec<&'static str>,
    /// The delivered file format, as the `format` request option names it, or as
    /// `source.container` does for a source file served in a format that option doesn't take.
    pub(crate) container: &'static str,
    /// The delivered audio codec, as the `codec` request option names it; the source's codec when
    /// its audio is served as it is, in its file or copied into another container, and absent
    /// when that is unknown.
    pub(crate) codec: Option<&'static str>,
    pub(crate) content_type: &'static str,
    /// A lossy encode's target bitrate, or the source's bitrate when its audio is served as it
    /// is; absent for a lossless encode and for quality-based VBR.
    pub(crate) bitrate_bps: Option<u32>,
    /// The encoder's VBR quality, when it encodes by quality rather than bitrate.
    pub(crate) vbr_quality: Option<u8>,
    pub(crate) sample_rate_hz: Option<u32>,
    pub(crate) channels: Option<u32>,
    /// The bits per sample of lossless audio; absent for lossy audio and when unknown.
    pub(crate) bit_depth: Option<u32>,
    pub(crate) source: SourceDescription,
}

impl DeliveryDecision {
    pub(crate) fn describe(&self, source: &ValidatedTrackSource) -> DeliveryDescription {
        let format = &source.format;
        let source_description = SourceDescription::from(format);
        if self.direct_passthrough {
            return DeliveryDescription {
                transcode: false,
                reasons: Vec::new(),
                container: self.output_format.as_str(),
                codec: format.codec.map(SourceCodec::as_str),
                content_type: self.content_type,
                bitrate_bps: format.bitrate_bps,
                vbr_quality: None,
                sample_rate_hz: format.sample_rate_hz,
                channels: format.channel_count,
                bit_depth: format.bit_depth,
                source: source_description,
            };
        }
        if self.codec == AudioCodec::Copy {
            return DeliveryDescription {
                transcode: true,
                reasons: self.reasons.names(),
                container: self.output_format.as_str(),
                codec: format.codec.map(SourceCodec::as_str),
                content_type: self.content_type,
                bitrate_bps: format.bitrate_bps,
                vbr_quality: None,
                sample_rate_hz: format.sample_rate_hz,
                channels: format.channel_count,
                bit_depth: format.bit_depth,
                source: source_description,
            };
        }
        let (bitrate_bps, vbr_quality) = RateControl::described(self.encoder.rate_control);
        DeliveryDescription {
            transcode: true,
            reasons: self.reasons.names(),
            container: self.output_format.as_str(),
            codec: Some(self.codec.as_str()),
            content_type: self.content_type,
            bitrate_bps,
            vbr_quality,
            sample_rate_hz: self.sample_rate_hz,
            channels: self.encoder.channels.or(format.channel_count),
            bit_depth: self.encoder.bit_depth,
            source: source_description,
        }
    }
}

/// The format and codec that re-encode `source` in its own codec where it would otherwise be kept
/// in `kept`: that format where it holds the codec, else the source's own, when the transcoder
/// can encode the codec into it. A source that would have been kept, were it not trimmed, is
/// re-encoded in them.
fn source_encoding(
    source: &ValidatedTrackSource,
    kept: FileFormat,
) -> Option<(AudioFormat, AudioCodec)> {
    let codec = source.source_codec.filter(AudioCodec::encodes)?;
    if let Some(kept) = kept.written()
        && kept.supports_codec(codec)
    {
        return Some((kept, codec));
    }
    let format = source.entry_format?;
    format.supports_codec(codec).then_some((format, codec))
}

/// The policy for re-encoding `source` in its own codec, `codec`, where it would otherwise be
/// copied. A lossy encode the request sets no bitrate cap for targets the source's bitrate, within
/// the codec's maximum, so it loses no more quality than the re-encode itself costs; one of unknown
/// bitrate keeps the default.
fn source_codec_policy(
    knobs: TranscodeKnobs,
    codec: AudioCodec,
    source: &ValidatedTrackSource,
) -> Result<TranscodePolicy, DeliveryError> {
    let audio = SourceAudio::from(source);
    let mut policy = apply_transcode_policy(knobs, codec, audio)?;
    if audio.lossy
        && policy.bitrate_bps.is_none()
        && let Some(source_bps) = audio.bitrate_bps
    {
        let channels = policy.encoder_channels.unwrap_or(1);
        policy.encoder_bitrate_bps = Some(clamp_to_codec_maximum(codec, source_bps, channels));
    }
    Ok(policy)
}

/// An encode of a source in its own codec, as its encoder sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct OwnEncode {
    codec: AudioCodec,
    sample_rate_hz: u32,
    channels: u32,
    rate_control: Option<RateControl>,
}

impl OwnEncode {
    /// What this encode's encoder takes, as a delivery configures it; `None` when it refuses
    /// these settings.
    fn probe(self) -> Option<EncoderProbe> {
        let format = self.codec.preferred_format()?;
        let mut output = Output::stream(std::io::sink())
            .audio_format(format)
            .codec(self.codec);
        if let Some(rate_control) = self.rate_control {
            output = rate_control.apply(output);
        }
        output.probe_encoder(self.sample_rate_hz, self.channels)
    }
}

/// The encode of `source` in its lossy own codec, `codec`, under `policy`, as a probe of its encoder
/// sees it. `None` when the source's sample rate or channel count is unknown: the encode then isn't
/// probed, and isn't used.
fn own_encode(
    codec: AudioCodec,
    policy: &TranscodePolicy,
    source: &ValidatedTrackSource,
) -> Result<Option<OwnEncode>, DeliveryError> {
    let (Some(source_hz), Some(channels @ 1..)) =
        (source.format.sample_rate_hz, policy.encoder_channels)
    else {
        return Ok(None);
    };
    Ok(Some(OwnEncode {
        codec,
        sample_rate_hz: codec.encoded_sample_rate_hz(source_hz, policy.sample_rate_hz),
        channels,
        rate_control: EncoderSettings::resolve(codec, policy).rate_control,
    }))
}

/// The kilobits per second a `codec` encoder targets for `bitrate_bps`, rounded up, or the
/// codec's default without one.
fn encoder_bitrate_kbps(codec: AudioCodec, bitrate_bps: Option<u32>) -> u32 {
    bitrate_bps
        .map(|bps| bps.saturating_add(999) / 1000)
        .filter(|kbps| *kbps > 0)
        .unwrap_or_else(|| default_lossy_bitrate_kbps(codec))
}

/// How a request whose codec preferences take the source's audio as it is gets it.
#[derive(Debug, Clone)]
pub(crate) enum SourceAudioChoice {
    /// The source is sent as it is.
    Copy,
    /// The source is re-encoded in its own codec under this policy: only trimming, or a bit depth
    /// cap, rules copying out, and the encode changes nothing else about the audio.
    OwnCodec(AudioCodec, TranscodePolicy),
    /// Copying is ruled out, and the request's next preference converts the source.
    Convert,
}

/// What a request whose preferences take `source`'s audio as it is gets: `own_codec` is the
/// source's codec where the transcoder can re-encode it, and `fallback` the codec the preferences
/// name next, where they name one. A source that isn't `copyable`, or is trimmed, is never
/// copied, nor is one the knobs reshape as either `fallback` or the source's codec would encode
/// it. The source's codec then re-encodes it only when that encode changes nothing but trimming
/// or a bit depth cap asks for, and, for a lossy codec, a probe found its encoder takes the
/// source's audio. Streams and HLS both decide by it.
pub(crate) fn choose_source_audio(
    knobs: TranscodeKnobs,
    source: &ValidatedTrackSource,
    own_codec: Option<AudioCodec>,
    fallback: Option<AudioCodec>,
    copyable: bool,
) -> Result<SourceAudioChoice, DeliveryError> {
    let policy_of = |codec: Option<AudioCodec>| {
        codec
            .map(|codec| apply_transcode_policy(knobs, codec, source.into()))
            .transpose()
    };
    let fallback_policy = policy_of(fallback)?;
    let source_policy = policy_of(own_codec.or(source.source_codec))?;
    let (reshaping, reference_depth) = match (&fallback_policy, &source_policy) {
        (None, None) => {
            let knobs = knobs.validate()?;
            (
                knobs.bitrate_bps.is_some()
                    || knobs.sample_rate_hz.is_some()
                    || knobs.channels.is_some(),
                knobs.bit_depth.is_some(),
            )
        }
        (fallback_policy, source_policy) => (
            [fallback_policy, source_policy]
                .into_iter()
                .flatten()
                .any(TranscodePolicy::reshapes),
            fallback_policy
                .as_ref()
                .or(source_policy.as_ref())
                .is_some_and(|policy| policy.bit_depth.is_some()),
        ),
    };
    let own = match own_codec {
        Some(codec) if !reshaping => Some((codec, source_codec_policy(knobs, codec, source)?)),
        _ => None,
    };
    let reducing_depth = match &own {
        Some((_, policy)) => policy.bit_depth.is_some(),
        None => reference_depth,
    };
    if copyable && !(source.is_trimmed() || reshaping || reducing_depth) {
        return Ok(SourceAudioChoice::Copy);
    }
    let Some((codec, mut policy)) = own else {
        return Ok(SourceAudioChoice::Convert);
    };
    if !codec.is_lossless() {
        let Some(probe) = own_encode(codec, &policy, source)?.and_then(OwnEncode::probe) else {
            return Ok(SourceAudioChoice::Convert);
        };
        // An encoder that lowers a target it can't use, as the AAC encoder does for low
        // sample rates, encodes at what it reports, which the delivery then describes and keys.
        if let Some(bitrate_bps) = probe.bitrate_bps {
            policy.encoder_bitrate_bps = Some(bitrate_bps);
        }
    }
    Ok(SourceAudioChoice::OwnCodec(codec, policy))
}

/// Resolves the delivery decision for a source that already has any request
/// start offset applied.
///
/// When the preferences keep the source's audio as it is, [`choose_source_audio`] decides
/// whether it is kept, re-encoded in its own codec, or converted with the codec the preferences
/// name next, resolved only then. Otherwise the preferences' codec encodes it. Kept, the source
/// file is sent as it is where the format is its own, and its packets are copied into the format
/// otherwise: a remux, which changes the container alone. A remux is taken only where the
/// source's packets copy into the format, which its file is read for only where a remux would be
/// taken; otherwise it is ruled out as it is for a trimmed source.
///
/// A source the transcoder can't decode is sent whole, as it is, whatever the request asks.
pub(crate) async fn resolve_delivery(
    validated: &ValidatedRequest,
    source: &ValidatedTrackSource,
    knobs: TranscodeKnobs,
    target: DeliveryTarget,
) -> Result<DeliveryDecision, DeliveryError> {
    let decision = decide_delivery(validated, source, knobs, target, true)?;
    if decision.remuxes()
        && let Some(format) = decision.output_format.written()
        && !file_copy_fits(source, format, target.is_streaming()).await?
    {
        return decide_delivery(validated, source, knobs, target, false);
    }
    Ok(decision)
}

/// The delivery decision [`resolve_delivery`] resolves, where a remux's packets `remux_fits` into
/// its format.
fn decide_delivery(
    validated: &ValidatedRequest,
    source: &ValidatedTrackSource,
    knobs: TranscodeKnobs,
    target: DeliveryTarget,
    remux_fits: bool,
) -> Result<DeliveryDecision, DeliveryError> {
    let as_is;
    let (validated, knobs) = if source.format.decodable() {
        (validated, knobs)
    } else if source.is_trimmed() {
        return Err(DeliveryError::bad_request(
            "The source's audio can't be decoded, so it is only sent whole, and can't be cut for \
             a CUE segment or a start offset",
        ));
    } else {
        as_is = ValidatedRequest::default();
        (&as_is, TranscodeKnobs::default())
    };
    let streaming = target.is_streaming();
    let copy_only = validated.copy_only();
    let resolved = resolve_output(validated, source, streaming, true).map_err(|error| {
        if copy_only && !validated.allows_copy_of(source) {
            DeliveryError::bad_request(
                "The source is not in copy_profiles, and codec names no codec to convert it to",
            )
        } else {
            error
        }
    })?;

    let (output_format, codec, policy, kept) = match resolved {
        Resolved::Kept(kept) => {
            let fallback = match resolve_output(validated, source, streaming, false) {
                Ok(Resolved::Encoded(format, codec)) => Ok((format, codec)),
                Ok(Resolved::Kept(_)) => unreachable!("only a preference that keeps keeps"),
                Err(error) => Err(error),
            };
            let own = source_encoding(source, kept.format());
            let choice = choose_source_audio(
                knobs,
                source,
                own.map(|(_, codec)| codec),
                fallback.as_ref().ok().map(|(_, codec)| *codec),
                remux_fits || matches!(kept, Kept::AsIs(_)),
            )?;
            match choice {
                SourceAudioChoice::Copy => (
                    kept.format(),
                    AudioCodec::Copy,
                    TranscodePolicy::default(),
                    Some(kept),
                ),
                SourceAudioChoice::OwnCodec(codec, policy) => {
                    let format =
                        own.map_or(kept.format(), |(format, _)| FileFormat::Written(format));
                    (format, codec, policy, None)
                }
                SourceAudioChoice::Convert => {
                    let (format, codec) = fallback.map_err(|error| {
                        if copy_only {
                            DeliveryError::bad_request(
                                "The source can't be sent as it is, and codec names no codec to convert it to",
                            )
                        } else {
                            error
                        }
                    })?;
                    (
                        FileFormat::Written(format),
                        codec,
                        apply_transcode_policy(knobs, codec, source.into())?,
                        None,
                    )
                }
            }
        }
        Resolved::Encoded(format, codec) => (
            FileFormat::Written(format),
            codec,
            apply_transcode_policy(knobs, codec, source.into())?,
            None,
        ),
    };
    let trimmed = source.is_trimmed();
    let codec = knobs
        .bit_depth
        .map_or(codec, |bits| codec.capped_to_bit_depth(bits));

    let direct_passthrough = matches!(kept, Some(Kept::AsIs(_)));

    let reasons = if direct_passthrough {
        TranscodeReasons::default()
    } else if kept.is_some() {
        TranscodeReasons {
            container: true,
            ..TranscodeReasons::default()
        }
    } else {
        let container = match source.format.container.and_then(transcoder_container) {
            Some(container) => {
                output_format
                    .written()
                    .map(|format| format.container(streaming))
                    != Some(container)
            }
            None => FileFormat::of(source) != Some(output_format),
        };
        let bitrate = policy.bitrate_bps.is_some();
        let sample_rate = policy.sample_rate_hz.is_some();
        let channels = policy.channels.is_some();
        let bit_depth = policy.bit_depth.is_some();
        TranscodeReasons {
            container,
            codec: !(container || bitrate || sample_rate || channels || bit_depth || trimmed),
            bitrate,
            sample_rate,
            channels,
            bit_depth,
            range: trimmed,
        }
    };
    let encoder = EncoderSettings::resolve(codec, &policy);
    let sample_rate_hz = if kept.is_some() {
        source.format.sample_rate_hz
    } else {
        delivered_sample_rate(codec, encoder.sample_rate_hz, source.format.sample_rate_hz)
    };
    let decision = DeliveryDecision {
        output_format,
        codec,
        // A file served as it is keeps its own framing: an `aac` source is ADTS, where a download
        // encoded to `aac` is MP4.
        content_type: if direct_passthrough {
            output_format.mime_type(true)
        } else {
            target.content_type(output_format)
        },
        direct_passthrough,
        encoder,
        sample_rate_hz,
        reasons,
    };
    Ok(decision)
}

#[cfg(test)]
mod tests {
    use super::{
        CodecPreference,
        DeliveryDecision,
        DeliveryTarget,
        EncoderSettings,
        FileFormat,
        RateControl,
        Resolved,
        SourceAudio,
        TranscodeKnobs,
        TranscodePolicy,
        apply_transcode_policy,
        decide_delivery,
        default_lossy_bitrate_kbps,
        encoder_bitrate_kbps,
        resolve_output,
        source_codec_policy,
        validate_request,
    };
    use crate::services::delivery::{
        DeliveryError,
        ValidatedTrackSource,
    };
    use lyra_db::track_sources::{
        SourceCodec,
        SourceContainer,
    };
    use lyra_transcode::{
        AudioCodec,
        AudioFormat,
        Output,
    };
    use std::path::PathBuf;

    fn bad_request_message(err: DeliveryError) -> String {
        match err {
            DeliveryError::BadRequest(message) => message,
            other => panic!("expected a bad request, got {other:?}"),
        }
    }

    fn policy_passthrough(
        bitrate_bps: Option<u32>,
        sample_rate_hz: Option<u32>,
        channels: Option<u32>,
    ) -> TranscodePolicy {
        TranscodePolicy {
            bitrate_bps,
            encoder_bitrate_bps: bitrate_bps,
            sample_rate_hz,
            channels,
            encoder_channels: None,
            bit_depth: None,
            encoder_bit_depth: None,
            prefer_vbr: false,
        }
    }

    fn configure(format: AudioFormat, codec: AudioCodec, policy: &TranscodePolicy) -> Output {
        DeliveryDecision {
            output_format: FileFormat::Written(format),
            codec,
            content_type: DeliveryTarget::Stream.content_type(FileFormat::Written(format)),
            direct_passthrough: false,
            encoder: EncoderSettings::resolve(codec, policy),
            sample_rate_hz: None,
            reasons: Default::default(),
        }
        .configure_output(Output::stream(std::io::sink()))
    }

    fn flac_source(start_ms: Option<u64>, end_ms: Option<u64>) -> ValidatedTrackSource {
        ValidatedTrackSource {
            source_id: agdb::DbId(2),
            version: crate::services::playback_sources::SourceVersion::fixed("source-pub-2"),
            track_public_id: "track-pub-test".to_string(),
            input_path: "track.flac".to_string(),
            entry_format: Some(AudioFormat::Flac),
            source_codec: Some(AudioCodec::Flac),
            full_path: PathBuf::from("track.flac"),
            start_ms,
            end_ms,
            format: lyra_db::track_sources::SourceFormat {
                sample_rate_hz: Some(96_000),
                channel_count: Some(2),
                bitrate_bps: Some(900_000),
                file_duration_ms: Some(20_000),
                ..Default::default()
            },
        }
    }

    #[test]
    fn configure_output_defaults_bitrate_to_192_kbps_when_unset() {
        let output = configure(
            AudioFormat::Mp3,
            AudioCodec::Mp3,
            &policy_passthrough(None, None, None),
        );
        assert_eq!(output.configured_audio_bitrate_kbps(), Some(192));
        assert_eq!(output.configured_sample_rate_hz(), None);
        assert_eq!(output.configured_channels(), None);
    }

    #[test]
    fn configure_output_applies_supplied_bitrate_sample_rate_and_channels() {
        let output = configure(
            AudioFormat::Opus,
            AudioCodec::Opus,
            &policy_passthrough(Some(96_000), Some(48_000), Some(2)),
        );
        assert_eq!(output.configured_audio_bitrate_kbps(), Some(96));
        assert_eq!(output.configured_sample_rate_hz(), Some(48_000));
        assert_eq!(output.configured_channels(), Some(2));
    }

    #[test]
    fn configure_output_feeds_the_default_bitrate_into_the_vbr_gate() {
        let policy = TranscodePolicy {
            bitrate_bps: None,
            encoder_bitrate_bps: None,
            sample_rate_hz: None,
            channels: None,
            encoder_channels: None,
            bit_depth: None,
            encoder_bit_depth: None,
            prefer_vbr: true,
        };
        assert_eq!(
            EncoderSettings::resolve(AudioCodec::Mp3, &policy).rate_control,
            Some(RateControl::Quality(75)),
            "the 192 kbps default must drive the VBR gate when no bitrate is requested, and the quality-mode result must not also carry a bitrate the encoder never receives"
        );

        let output = configure(AudioFormat::Mp3, AudioCodec::Mp3, &policy);
        assert_eq!(output.configured_audio_quality(), Some(75));
        assert_eq!(output.configured_audio_bitrate_kbps(), None);
    }

    #[test]
    fn configure_output_uses_abr_when_the_codec_selects_it() {
        let policy = TranscodePolicy {
            bitrate_bps: Some(64_000),
            encoder_bitrate_bps: Some(64_000),
            sample_rate_hz: None,
            channels: Some(2),
            encoder_channels: None,
            bit_depth: None,
            encoder_bit_depth: None,
            prefer_vbr: true,
        };
        assert_eq!(
            EncoderSettings::resolve(AudioCodec::Mp3, &policy).rate_control,
            Some(RateControl::Abr { bitrate_kbps: 64 })
        );

        let output = configure(AudioFormat::Mp3, AudioCodec::Mp3, &policy);
        assert_eq!(output.configured_audio_bitrate_kbps(), Some(64));
        assert!(output.configured_audio_abr());
        assert_eq!(output.configured_audio_quality(), None);
    }

    #[test]
    fn configure_output_falls_back_to_a_plain_target_bitrate_when_the_codec_has_no_vbr_mode() {
        let policy = TranscodePolicy {
            bitrate_bps: Some(128_000),
            encoder_bitrate_bps: Some(128_000),
            sample_rate_hz: None,
            channels: Some(2),
            encoder_channels: None,
            bit_depth: None,
            encoder_bit_depth: None,
            prefer_vbr: true,
        };
        assert_eq!(
            EncoderSettings::resolve(AudioCodec::Opus, &policy).rate_control,
            Some(RateControl::TargetBitrate { bitrate_kbps: 128 })
        );

        let output = configure(AudioFormat::Opus, AudioCodec::Opus, &policy);
        assert_eq!(output.configured_audio_bitrate_kbps(), Some(128));
        assert!(!output.configured_audio_abr());
        assert_eq!(output.configured_audio_quality(), None);
    }

    #[test]
    fn configure_output_skips_rate_control_for_lossless_codecs() {
        let policy = TranscodePolicy {
            bitrate_bps: Some(96_000),
            encoder_bitrate_bps: Some(96_000),
            sample_rate_hz: Some(48_000),
            channels: None,
            encoder_channels: None,
            bit_depth: None,
            encoder_bit_depth: None,
            prefer_vbr: true,
        };
        assert_eq!(
            EncoderSettings::resolve(AudioCodec::Flac, &policy).rate_control,
            None
        );

        let output = configure(AudioFormat::Flac, AudioCodec::Flac, &policy);
        assert_eq!(output.configured_audio_bitrate_kbps(), None);
        assert_eq!(output.configured_audio_quality(), None);
        assert_eq!(
            output.configured_sample_rate_hz(),
            Some(48_000),
            "sample rate still applies to lossless outputs"
        );
    }

    #[test]
    fn configure_output_skips_rate_control_for_copy() {
        let policy = TranscodePolicy {
            bitrate_bps: Some(96_000),
            encoder_bitrate_bps: Some(96_000),
            sample_rate_hz: None,
            channels: None,
            encoder_channels: None,
            bit_depth: None,
            encoder_bit_depth: None,
            prefer_vbr: true,
        };
        assert_eq!(
            EncoderSettings::resolve(AudioCodec::Copy, &policy).rate_control,
            None
        );

        let output = configure(AudioFormat::Flac, AudioCodec::Copy, &policy);
        assert_eq!(output.configured_audio_bitrate_kbps(), None);
        assert_eq!(output.configured_audio_quality(), None);
    }

    fn knobs(
        bitrate_bps: Option<u32>,
        sample_rate_hz: Option<u32>,
        channels: Option<u32>,
    ) -> TranscodeKnobs {
        TranscodeKnobs {
            bitrate_bps,
            sample_rate_hz,
            channels,
            bit_depth: None,
            prefer_vbr: None,
        }
    }

    #[test]
    fn policy_rejects_zero_bitrate() {
        let err = apply_transcode_policy(
            knobs(Some(0), None, None),
            AudioCodec::Mp3,
            SourceAudio::default(),
        )
        .expect_err("bitrate_bps=0 must fail fast, not silently fall back to the default");
        assert!(matches!(err, DeliveryError::BadRequest(_)), "{err:?}");

        let err = TranscodeKnobs {
            bitrate_bps: Some(0),
            ..TranscodeKnobs::default()
        }
        .validate()
        .expect_err("standalone validation must use the same error");
        assert_eq!(
            bad_request_message(err),
            "bitrate_bps must be greater than zero"
        );
    }

    #[test]
    fn policy_rejects_an_unsupported_sample_rate() {
        let (min, max) = lyra_transcode::SUPPORTED_SAMPLE_RATES_HZ.into_inner();
        for hz in [0, 1, min - 1, max + 1, u32::MAX] {
            let err = apply_transcode_policy(
                knobs(None, Some(hz), None),
                AudioCodec::Flac,
                SourceAudio::default(),
            )
            .expect_err("an unsupported sample rate must fail fast");
            assert_eq!(
                bad_request_message(err),
                "sample_rate_hz must be between 1000 and 768000 Hz",
                "{hz} Hz"
            );
        }
    }

    #[test]
    fn policy_rejects_zero_channels() {
        let err = apply_transcode_policy(
            knobs(None, None, Some(0)),
            AudioCodec::Mp3,
            SourceAudio::default(),
        )
        .expect_err("channels=0 must fail fast");
        assert_eq!(
            bad_request_message(err),
            "channels must be greater than zero"
        );
    }

    #[test]
    fn policy_clamps_bitrate_below_codec_minimum() {
        let policy = apply_transcode_policy(
            knobs(Some(1), None, None),
            AudioCodec::Mp3,
            SourceAudio::default(),
        )
        .expect("below-minimum bitrate should clamp, not reject");
        assert_eq!(
            policy.bitrate_bps,
            Some(AudioCodec::Mp3.min_bitrate_bps().unwrap())
        );
    }

    #[test]
    fn policy_rewrites_opus_sample_rate_to_native_48000() {
        let policy = apply_transcode_policy(
            knobs(None, Some(44_100), None),
            AudioCodec::Opus,
            SourceAudio {
                sample_rate_hz: Some(96_000),
                ..SourceAudio::default()
            },
        )
        .expect("opus substitutes non-48kHz sample rates");
        assert_eq!(
            policy.sample_rate_hz,
            Some(48_000),
            "opus substitutes internally; advertise what we deliver"
        );
    }

    #[test]
    fn policy_passes_bitrate_through_when_source_unknown() {
        let policy = apply_transcode_policy(
            knobs(Some(192_000), None, None),
            AudioCodec::Mp3,
            SourceAudio::default(),
        )
        .expect("unknown source bitrate must not block the cap");
        assert_eq!(
            policy.bitrate_bps,
            Some(192_000),
            "when source bitrate is unknown, the requested cap flows through untouched"
        );
        assert_eq!(policy.encoder_bitrate_bps, Some(192_000));
    }

    #[test]
    fn policy_pins_the_encoder_to_the_source_when_the_cap_is_dropped() {
        // Dropping the cap must not mean "fall back to the 192 kbps default": a source that
        // cannot supply more quality must not be re-encoded upward.
        for requested in [Some(96_000), Some(128_000), Some(900_000)] {
            let policy = apply_transcode_policy(
                knobs(requested, None, None),
                AudioCodec::Vorbis,
                SourceAudio {
                    bitrate_bps: Some(96_000),
                    lossy: true,
                    ..SourceAudio::default()
                },
            )
            .expect("a cap at or above the source is dropped, not rejected");
            assert_eq!(
                policy.bitrate_bps, None,
                "requested={requested:?} must not constrain the decision"
            );
            assert_eq!(
                policy.encoder_bitrate_bps,
                Some(96_000),
                "requested={requested:?} must still encode at the source bitrate"
            );
            assert_eq!(
                EncoderSettings::resolve(AudioCodec::Vorbis, &policy).rate_control,
                Some(RateControl::TargetBitrate { bitrate_kbps: 96 }),
                "requested={requested:?} must reach the encoder as 96 kbps, not the 192 kbps default"
            );
        }
    }

    #[test]
    fn policy_leaves_a_dropped_cap_at_the_default_for_a_lossless_source() {
        // A lossless source's bitrate measures file size, not quality headroom. Pinning a
        // lossy encoder to it would target absurd rates — a 24/96 FLAC runs several Mbps,
        // and even a safe encoder clamp would not make that a meaningful quality target.
        for source in [
            SourceAudio {
                bitrate_bps: Some(4_600_000),
                lossy: false,
                ..SourceAudio::default()
            },
            // An unknown source codec is treated the same: not pinnable.
            SourceAudio {
                bitrate_bps: Some(4_600_000),
                ..SourceAudio::default()
            },
        ] {
            let policy = apply_transcode_policy(
                knobs(Some(5_000_000), None, None),
                AudioCodec::Opus,
                source,
            )
            .expect("the cap is dropped, not rejected");
            assert_eq!(policy.bitrate_bps, None);
            assert_eq!(
                policy.encoder_bitrate_bps, None,
                "lossy={} must fall back to the default rather than pinning to the source",
                source.lossy
            );
            assert_eq!(
                EncoderSettings::resolve(AudioCodec::Opus, &policy).rate_control,
                Some(RateControl::TargetBitrate {
                    bitrate_kbps: default_lossy_bitrate_kbps(AudioCodec::Opus)
                }),
            );
        }

        // The same request against a lossy source of the same bitrate does pin, so the
        // distinction is the source's codec and nothing else.
        let policy = apply_transcode_policy(
            knobs(Some(5_000_000), None, None),
            AudioCodec::Opus,
            SourceAudio {
                bitrate_bps: Some(320_000),
                channels: Some(2),
                lossy: true,
                ..SourceAudio::default()
            },
        )
        .expect("the cap is dropped, not rejected");
        assert_eq!(policy.encoder_bitrate_bps, Some(320_000));
    }

    #[test]
    fn policy_clamps_a_dropped_cap_up_to_the_codec_minimum() {
        let policy = apply_transcode_policy(
            knobs(Some(40_000), None, None),
            AudioCodec::Mp3,
            SourceAudio {
                bitrate_bps: Some(20_000),
                lossy: true,
                ..SourceAudio::default()
            },
        )
        .expect("a cap above a very low source is dropped");
        assert_eq!(policy.bitrate_bps, None);
        assert_eq!(
            policy.encoder_bitrate_bps,
            Some(AudioCodec::Mp3.min_bitrate_bps().unwrap()),
            "the source bitrate is below what mp3 can encode, so the minimum still applies"
        );
    }

    #[test]
    fn policy_leaves_the_encoder_unset_for_lossless_output() {
        let policy = apply_transcode_policy(
            knobs(Some(96_000), None, None),
            AudioCodec::Flac,
            SourceAudio {
                bitrate_bps: Some(900_000),
                ..SourceAudio::default()
            },
        )
        .expect("lossless ignores the cap");
        assert_eq!(policy.bitrate_bps, None);
        assert_eq!(
            policy.encoder_bitrate_bps, None,
            "a lossless encoder takes no bitrate at all"
        );
    }

    #[test]
    fn policy_retains_bitrate_cap_below_source_bitrate() {
        let policy = apply_transcode_policy(
            knobs(Some(96_000), None, None),
            AudioCodec::Mp3,
            SourceAudio {
                bitrate_bps: Some(320_000),
                ..SourceAudio::default()
            },
        )
        .expect("legitimate cap below source should pass through");
        assert_eq!(policy.bitrate_bps, Some(96_000));
        assert_eq!(policy.encoder_bitrate_bps, Some(96_000));
    }

    #[test]
    fn policy_drops_sample_rate_and_channels_that_are_not_below_the_source() {
        let source = SourceAudio {
            bitrate_bps: None,
            sample_rate_hz: Some(44_100),
            channels: Some(2),
            bit_depth: None,
            lossy: true,
        };

        let equal =
            apply_transcode_policy(knobs(None, Some(44_100), Some(2)), AudioCodec::Mp3, source)
                .expect("equal values ask for no change");
        assert_eq!(equal.sample_rate_hz, None);
        assert_eq!(equal.channels, None);

        let above =
            apply_transcode_policy(knobs(None, Some(96_000), Some(6)), AudioCodec::Mp3, source)
                .expect("above-source values ask for upsampling and upmixing");
        assert_eq!(
            above.sample_rate_hz, None,
            "we never upsample, so the knob is a no-op and must not force a re-encode"
        );
        assert_eq!(above.channels, None, "we never upmix");
    }

    #[test]
    fn policy_retains_sample_rate_and_channels_below_the_source() {
        let policy = apply_transcode_policy(
            knobs(None, Some(22_050), Some(1)),
            AudioCodec::Mp3,
            SourceAudio {
                bitrate_bps: None,
                sample_rate_hz: Some(44_100),
                channels: Some(2),
                bit_depth: None,
                lossy: true,
            },
        )
        .expect("downward requests are honored");
        assert_eq!(policy.sample_rate_hz, Some(22_050));
        assert_eq!(policy.channels, Some(1));
    }

    #[test]
    fn policy_retains_sample_rate_and_channels_when_the_source_is_unknown() {
        let policy = apply_transcode_policy(
            knobs(None, Some(48_000), Some(2)),
            AudioCodec::Mp3,
            SourceAudio::default(),
        )
        .expect("an unprovable no-op must be honored rather than dropped");
        assert_eq!(
            policy.sample_rate_hz,
            Some(48_000),
            "without a known source rate we cannot prove the knob is a no-op, so it stands"
        );
        assert_eq!(policy.channels, Some(2));
    }

    #[test]
    fn validate_request_parses_ordered_codec_preferences() {
        let validated = validate_request(
            Some("ogg".to_string()),
            Some("copy, opus,vorbis".to_string()),
            None,
        )
        .expect("ordered codec preferences should parse");
        assert_eq!(validated.format, Some(AudioFormat::Ogg));
        assert_eq!(
            validated.codecs,
            vec![
                CodecPreference::Copy,
                encode(None, AudioCodec::Opus),
                encode(None, AudioCodec::Vorbis),
            ]
        );
    }

    fn encode(format: Option<AudioFormat>, codec: AudioCodec) -> CodecPreference {
        CodecPreference::Encode { format, codec }
    }

    #[test]
    fn validate_request_parses_codecs_in_formats() {
        let validated =
            validate_request(None, Some("copy,m4a/opus, MP4/aac,flac".to_string()), None)
                .expect("codecs in formats should parse");
        assert_eq!(
            validated.codecs,
            vec![
                CodecPreference::Copy,
                encode(Some(AudioFormat::M4a), AudioCodec::Opus),
                encode(Some(AudioFormat::M4a), AudioCodec::Aac),
                encode(None, AudioCodec::Flac),
            ]
        );
    }

    #[test]
    fn validate_request_trims_a_codec_in_a_format() {
        let validated = validate_request(None, Some(" m4a / opus , ogg/ vorbis".to_string()), None)
            .expect("spaces around the slash parse");
        assert_eq!(
            validated.codecs,
            vec![
                encode(Some(AudioFormat::M4a), AudioCodec::Opus),
                encode(Some(AudioFormat::Ogg), AudioCodec::Vorbis),
            ]
        );
    }

    #[test]
    fn validate_request_refuses_a_codec_its_format_cannot_hold() {
        for codec in [
            "m4a/copy",
            "ogg/aac",
            "webm/opus",
            "m4a/wma",
            "/opus",
            "m4a/",
            "m4a//opus",
            "m4a/opus/aac",
            "mp4/m4a/opus",
        ] {
            let err = validate_request(None, Some(codec.to_string()), None)
                .err()
                .unwrap_or_else(|| panic!("{codec} parses"));
            assert!(
                matches!(err, DeliveryError::BadRequest(_)),
                "{codec}: {err:?}"
            );
        }
    }

    #[test]
    fn validate_request_refuses_a_format_beside_codecs_in_formats() {
        let err = validate_request(
            Some("m4a".to_string()),
            Some("copy,m4a/opus".to_string()),
            None,
        )
        .err()
        .expect("format and codecs in formats can't be mixed");
        assert_eq!(
            bad_request_message(err),
            "format can't be given with codec entries that name their own format, such as m4a/opus"
        );
    }

    /// What a request of `format` and `codec` resolves to for a file of `entry_format` in the
    /// format's default codec, as a stream, with the source's audio kept where `keep`: a kept
    /// source as `copy` of its format.
    fn output(
        format: Option<&str>,
        codec: &str,
        entry_format: Option<AudioFormat>,
        keep: bool,
    ) -> Result<(AudioFormat, AudioCodec), DeliveryError> {
        let validated = validate_request(format.map(str::to_string), Some(codec.to_string()), None)
            .expect("parses");
        let mut source = flac_source(None, None);
        source.entry_format = entry_format;
        source.source_codec = entry_format.map(|format| format.default_codec());
        Ok(match resolve_output(&validated, &source, true, keep)? {
            Resolved::Kept(kept) => (
                kept.format()
                    .written()
                    .expect("a format the transcoder writes"),
                AudioCodec::Copy,
            ),
            Resolved::Encoded(format, codec) => (format, codec),
        })
    }

    #[test]
    fn an_unsupported_source_is_refused_without_its_path() {
        let validated = validate_request(None, None, None).expect("parses");
        let mut source = flac_source(None, None);
        source.entry_format = None;
        source.source_codec = None;
        source.full_path = PathBuf::from("/music/Private Artist/song.mpc");
        source.input_path = source.full_path.to_string_lossy().into_owned();
        for (container, expected) in [
            (
                Some(SourceContainer::Mpc),
                "Track source has unsupported format: mpc",
            ),
            (None, "Track source has unsupported format"),
        ] {
            source.format.container = container;
            let err = resolve_output(&validated, &source, true, false)
                .expect_err("an unknown entry format is refused");
            assert_eq!(bad_request_message(err), expected);
        }
    }

    /// A source in a container the transcoder doesn't write.
    fn unwritten_source(container: SourceContainer, codec: SourceCodec) -> ValidatedTrackSource {
        let mut source = flac_source(None, None);
        source.format.container = Some(container);
        source.format.codec = Some(codec);
        source.entry_format = crate::services::playback_sources::transcoder_format(source.format);
        source.source_codec = crate::services::playback_sources::transcoder_codec(codec);
        source
    }

    #[test]
    fn a_file_of_a_format_the_transcoder_does_not_write_is_sent_as_it_is() {
        for (container, codec, name, content_type) in [
            (SourceContainer::Ape, SourceCodec::Ape, "ape", "audio/x-ape"),
            (
                SourceContainer::Mpc,
                SourceCodec::Musepack8,
                "mpc",
                "audio/x-musepack",
            ),
            (
                SourceContainer::WavPack,
                SourceCodec::WavPack,
                "wavpack",
                "audio/x-wavpack",
            ),
            (SourceContainer::Mp3, SourceCodec::Mp2, "mp3", "audio/mpeg"),
        ] {
            let source = unwritten_source(container, codec);
            for preference in [None, Some("copy"), Some("copy,opus")] {
                let decision = stream_with(&source, preference, TranscodeKnobs::default());
                let label = format!("{codec:?} {preference:?}");
                assert!(decision.direct_passthrough, "{label}");
                let described = decision.describe(&source);
                assert_eq!(
                    (
                        described.transcode,
                        described.container,
                        described.content_type
                    ),
                    (false, name, content_type),
                    "{label}"
                );
                assert_eq!(described.codec, Some(codec.as_str()), "{label}");
            }
        }
    }

    #[test]
    fn part_of_an_ape_file_is_converted_to_flac_or_the_codec_asked_for() {
        let mut source = unwritten_source(SourceContainer::Ape, SourceCodec::Ape);
        source.start_ms = Some(1_000);
        for (codec, format, encoded) in [
            (None, AudioFormat::Flac, AudioCodec::Flac),
            (Some("copy,opus"), AudioFormat::Opus, AudioCodec::Opus),
        ] {
            let decision = stream_with(&source, codec, TranscodeKnobs::default());
            assert_eq!(
                (decision.output_format, decision.codec),
                (FileFormat::Written(format), encoded),
                "{codec:?}"
            );
            assert!(decision.reasons.range, "{codec:?}");
        }

        source.format.codec_version = Some(3_970);
        let validated = validate_request(None, None, None).expect("parses");
        let refused = decide_delivery(
            &validated,
            &source,
            TranscodeKnobs::default(),
            DeliveryTarget::Stream,
            true,
        )
        .expect_err("audio Lyra can't decode can't be cut");
        assert!(bad_request_message(refused).contains("can't be decoded"));
    }

    #[test]
    fn resolve_output_uses_next_preference_when_copy_is_disallowed() {
        let flac = Some(AudioFormat::Flac);
        assert_eq!(
            output(None, "copy,opus", flac, true).expect("copy allowed"),
            (AudioFormat::Flac, AudioCodec::Copy)
        );
        assert_eq!(
            output(None, "copy,opus", flac, false).expect("copy disallowed"),
            (AudioFormat::Opus, AudioCodec::Opus)
        );
    }

    #[test]
    fn resolve_output_encodes_a_codec_in_the_format_its_entry_names() {
        let flac = Some(AudioFormat::Flac);
        assert_eq!(
            output(None, "copy,m4a/opus,m4a/aac", flac, true).expect("copy allowed"),
            (AudioFormat::Flac, AudioCodec::Copy)
        );
        assert_eq!(
            output(None, "copy,m4a/opus,m4a/aac", flac, false).expect("copy disallowed"),
            (AudioFormat::M4a, AudioCodec::Opus)
        );
        assert_eq!(
            output(None, "ogg/flac", Some(AudioFormat::Mp3), true).expect("flac in ogg"),
            (AudioFormat::Ogg, AudioCodec::Flac)
        );
        assert_eq!(
            output(None, "ogg/flac", flac, true).expect("a flac source in ogg"),
            (AudioFormat::Ogg, AudioCodec::Copy),
            "a FLAC source is copied into Ogg"
        );
    }

    #[test]
    fn resolve_output_matches_first_compatible_codec_for_requested_format() {
        assert_eq!(
            output(Some("ogg"), "opus,flac", Some(AudioFormat::Flac), true)
                .expect("first compatible codec should be selected"),
            (AudioFormat::Ogg, AudioCodec::Opus)
        );
    }

    #[test]
    fn resolve_output_accepts_opus_for_m4a() {
        assert_eq!(
            output(Some("m4a"), "opus", Some(AudioFormat::Flac), true)
                .expect("Opus should be valid for m4a"),
            (AudioFormat::M4a, AudioCodec::Opus)
        );
    }

    #[test]
    fn resolve_output_rejects_incompatible_requested_codec_list() {
        let err = output(Some("mp3"), "copy", Some(AudioFormat::Flac), false)
            .expect_err("copy cannot satisfy an explicit mp3 transcode request");
        assert!(matches!(err, DeliveryError::BadRequest(_)), "{err:?}");
    }

    #[test]
    fn resolve_output_prefers_copy_for_matching_mp3_source_before_transcoding() {
        assert_eq!(
            output(Some("mp3"), "copy,mp3", Some(AudioFormat::Mp3), true)
                .expect("mp3 source should preserve copy before mp3 transcode"),
            (AudioFormat::Mp3, AudioCodec::Copy)
        );
    }

    #[test]
    fn resolve_output_falls_back_to_mp3_transcode_when_source_is_not_mp3() {
        assert_eq!(
            output(Some("mp3"), "copy,mp3", Some(AudioFormat::Flac), true)
                .expect("non-mp3 source should fall back to mp3 transcode"),
            (AudioFormat::Mp3, AudioCodec::Mp3)
        );
    }

    #[test]
    fn resolve_delivery_frames_aac_by_the_format_its_entry_names() {
        let flac = flac_source(None, None);
        for (codec, target, content_type) in [
            ("aac/aac", DeliveryTarget::Stream, "audio/aac"),
            ("aac/aac", DeliveryTarget::Download, "audio/mp4"),
            ("m4a/aac", DeliveryTarget::Stream, "audio/mp4"),
            ("m4a/aac", DeliveryTarget::Download, "audio/mp4"),
        ] {
            let validated = validate_request(None, Some(codec.to_string()), None).expect("parses");
            let decision =
                decide_delivery(&validated, &flac, TranscodeKnobs::default(), target, true)
                    .expect("resolves");
            assert_eq!(decision.codec, AudioCodec::Aac, "{codec}");
            assert_eq!(decision.content_type, content_type, "{codec} {target:?}");
        }
    }

    #[test]
    fn resolve_delivery_copies_a_listed_source_and_converts_others_into_a_named_format() {
        let mut flac = flac_source(None, None);
        flac.format.container = Some(SourceContainer::Flac);
        flac.format.codec = Some(SourceCodec::Flac);

        let listed = stream_with_copy_profiles(&flac, Some("copy,m4a/opus"), "flac/flac")
            .expect("a listed flac resolves");
        assert!(listed.direct_passthrough);

        let unlisted = stream_with_copy_profiles(&flac, Some("copy,m4a/opus"), "m4a/aac")
            .expect("an unlisted flac resolves");
        assert_eq!(
            unlisted.output_format,
            FileFormat::Written(AudioFormat::M4a)
        );
        assert_eq!(unlisted.codec, AudioCodec::Opus);
        assert_eq!(unlisted.content_type, "audio/mp4");
    }

    #[test]
    fn he_aac_is_encoded_in_the_format_its_entry_names() {
        let source = flac_source(None, None);
        for (codec, format, content_type) in [
            ("aac/he_aac", AudioFormat::Aac, "audio/aac"),
            ("m4a/he_aac", AudioFormat::M4a, "audio/mp4"),
        ] {
            let decision = stream(&source, None, Some(codec), TranscodeKnobs::default())
                .expect("the request resolves");
            assert_eq!(
                decision.output_format,
                FileFormat::Written(format),
                "{codec}"
            );
            assert_eq!(decision.codec, AudioCodec::HeAac, "{codec}");
            assert_eq!(decision.content_type, content_type, "{codec}");
        }
    }

    #[test]
    fn resolve_delivery_reports_direct_passthrough_for_untouched_source() {
        let source = flac_source(None, None);
        let validated = validate_request(None, None, None).expect("empty request parses");
        let decision = decide_delivery(
            &validated,
            &source,
            TranscodeKnobs::default(),
            DeliveryTarget::Stream,
            true,
        )
        .expect("flac source streams as-is");

        assert!(decision.direct_passthrough);
        assert_eq!(
            decision.output_format,
            FileFormat::Written(AudioFormat::Flac)
        );
        assert_eq!(decision.codec, AudioCodec::Copy);
        assert_eq!(decision.encoder.rate_control, None);
        assert_eq!(decision.content_type, "audio/flac");
    }

    #[test]
    fn resolve_delivery_drops_passthrough_when_a_knob_forces_transcoding() {
        let source = flac_source(None, None);
        let validated = validate_request(None, None, None).expect("empty request parses");
        let decision = decide_delivery(
            &validated,
            &source,
            TranscodeKnobs {
                sample_rate_hz: Some(48_000),
                ..TranscodeKnobs::default()
            },
            DeliveryTarget::Download,
            true,
        )
        .expect("sample rate knob forces a re-encode");

        assert!(!decision.direct_passthrough);
        assert_eq!(decision.codec, AudioCodec::Flac);
        assert_eq!(decision.encoder.sample_rate_hz, Some(48_000));
        assert_eq!(
            decision.encoder.rate_control, None,
            "lossless re-encodes carry no bitrate"
        );
    }

    #[test]
    fn resolve_delivery_streams_an_unchanged_source_in_any_container() {
        let mut m4a = flac_source(None, None);
        m4a.entry_format = Some(AudioFormat::M4a);
        m4a.source_codec = Some(AudioCodec::Alac);
        let validated = validate_request(None, None, None).expect("empty request parses");

        let decision = decide_delivery(
            &validated,
            &m4a,
            TranscodeKnobs::default(),
            DeliveryTarget::Stream,
            true,
        )
        .expect("the original m4a file streams");
        assert!(decision.direct_passthrough);
        assert_eq!(decision.content_type, "audio/mp4");
    }

    fn m4a_source(codec: Option<SourceCodec>) -> ValidatedTrackSource {
        let mut source = flac_source(None, None);
        source.entry_format = Some(AudioFormat::M4a);
        source.source_codec = codec.and_then(crate::services::playback_sources::transcoder_codec);
        source.format.container = Some(SourceContainer::M4a);
        source.format.codec = codec;
        source
    }

    fn stream_with_copy_profiles(
        source: &ValidatedTrackSource,
        codec: Option<&str>,
        copy_profiles: &str,
    ) -> Result<DeliveryDecision, DeliveryError> {
        let validated = validate_request(
            None,
            codec.map(str::to_string),
            Some(copy_profiles.to_string()),
        )
        .expect("the request parses");
        decide_delivery(
            &validated,
            source,
            TranscodeKnobs::default(),
            DeliveryTarget::Stream,
            true,
        )
    }

    #[test]
    fn resolve_delivery_copies_a_source_whose_pair_is_listed() {
        let decision = stream_with_copy_profiles(
            &m4a_source(Some(SourceCodec::Aac)),
            None,
            "flac/flac, m4a/aac",
        )
        .expect("an aac m4a resolves");
        assert!(decision.direct_passthrough);
    }

    #[test]
    fn resolve_delivery_converts_a_source_whose_pair_is_not_listed() {
        let decision =
            stream_with_copy_profiles(&m4a_source(Some(SourceCodec::Alac)), None, "m4a/aac")
                .expect("an alac m4a resolves");
        assert!(!decision.direct_passthrough);
        assert_eq!(
            decision.output_format,
            FileFormat::Written(AudioFormat::M4a)
        );
        assert_eq!(decision.codec, AudioCodec::Aac);
        assert_eq!(decision.reasons.names(), vec!["codec"]);
    }

    #[test]
    fn resolve_delivery_converts_a_source_with_an_unknown_codec() {
        let decision = stream_with_copy_profiles(&m4a_source(None), Some("copy,aac"), "m4a/aac")
            .expect("an m4a of unknown codec resolves");
        assert!(!decision.direct_passthrough);
        assert_eq!(decision.codec, AudioCodec::Aac);
    }

    fn ogg_opus_source() -> ValidatedTrackSource {
        let mut ogg_opus = flac_source(None, None);
        ogg_opus.entry_format = Some(AudioFormat::Opus);
        ogg_opus.source_codec = Some(AudioCodec::Opus);
        ogg_opus.format.container = Some(SourceContainer::Ogg);
        ogg_opus.format.codec = Some(SourceCodec::Opus);
        ogg_opus.format.sample_rate_hz = Some(48_000);
        ogg_opus.format.bitrate_bps = Some(128_000);
        ogg_opus
    }

    #[test]
    fn resolve_delivery_copies_into_a_listed_container_of_the_source_codec() {
        let ogg_opus = ogg_opus_source();

        let listed = stream_with_copy_profiles(&ogg_opus, Some("copy,aac"), "ogg/opus")
            .expect("a listed ogg opus resolves");
        assert!(listed.direct_passthrough);

        let remuxed = stream_with_copy_profiles(&ogg_opus, Some("copy,aac"), "flac/flac,m4a/opus")
            .expect("an unlisted ogg opus resolves");
        assert!(!remuxed.direct_passthrough);
        assert_eq!(remuxed.output_format, FileFormat::Written(AudioFormat::M4a));
        assert_eq!(remuxed.codec, AudioCodec::Copy);
        assert_eq!(remuxed.content_type, "audio/mp4");
        assert_eq!(remuxed.reasons.names(), vec!["container"]);

        let converted = stream_with_copy_profiles(&ogg_opus, Some("copy,aac"), "m4a/aac")
            .expect("an ogg opus of no listed container resolves");
        assert_eq!(
            converted.output_format,
            FileFormat::Written(AudioFormat::M4a)
        );
        assert_eq!(converted.codec, AudioCodec::Aac);
    }

    #[test]
    fn resolve_delivery_reencodes_a_trimmed_source_in_its_own_codec() {
        let mut flac = flac_source(Some(1_000), None);
        flac.format.container = Some(SourceContainer::Flac);
        flac.format.codec = Some(SourceCodec::Flac);

        let decision = stream_with_copy_profiles(&flac, Some("copy,opus"), "flac/flac")
            .expect("a trimmed flac resolves");
        assert!(!decision.direct_passthrough);
        assert_eq!(
            decision.output_format,
            FileFormat::Written(AudioFormat::Flac)
        );
        assert_eq!(decision.codec, AudioCodec::Flac);
        assert_eq!(decision.reasons.names(), vec!["range"]);

        let unlisted = stream_with_copy_profiles(&flac, Some("copy,opus"), "m4a/aac")
            .expect("an unlisted trimmed flac resolves");
        assert_eq!(unlisted.codec, AudioCodec::Opus);
    }

    fn mp3_source(start_ms: Option<u64>, bitrate_bps: Option<u32>) -> ValidatedTrackSource {
        let mut mp3 = flac_source(start_ms, None);
        mp3.entry_format = Some(AudioFormat::Mp3);
        mp3.source_codec = Some(AudioCodec::Mp3);
        mp3.format.container = Some(SourceContainer::Mp3);
        mp3.format.codec = Some(SourceCodec::Mp3);
        mp3.format.sample_rate_hz = Some(44_100);
        mp3.format.bitrate_bps = bitrate_bps;
        mp3
    }

    fn stream_with(
        source: &ValidatedTrackSource,
        codec: Option<&str>,
        knobs: TranscodeKnobs,
    ) -> DeliveryDecision {
        let validated = validate_request(None, codec.map(str::to_string), None).expect("parses");
        decide_delivery(&validated, source, knobs, DeliveryTarget::Stream, true)
            .expect("the request resolves")
    }

    #[test]
    fn resolve_delivery_reencodes_a_trimmed_lossy_source_at_its_own_bitrate() {
        for codec in [None, Some("copy,opus")] {
            let decision = stream_with(
                &mp3_source(Some(1_000), Some(320_000)),
                codec,
                TranscodeKnobs::default(),
            );
            assert!(!decision.direct_passthrough, "{codec:?}");
            assert_eq!(
                decision.output_format,
                FileFormat::Written(AudioFormat::Mp3),
                "{codec:?}"
            );
            assert_eq!(decision.codec, AudioCodec::Mp3, "{codec:?}");
            assert_eq!(
                decision.encoder.rate_control,
                Some(RateControl::TargetBitrate { bitrate_kbps: 320 }),
                "{codec:?}"
            );
            assert_eq!(decision.reasons.names(), vec!["range"], "{codec:?}");
        }
    }

    fn vorbis_source(
        sample_rate_hz: u32,
        channels: u32,
        bitrate_bps: Option<u32>,
    ) -> ValidatedTrackSource {
        let mut vorbis = flac_source(Some(1_000), None);
        vorbis.entry_format = Some(AudioFormat::Ogg);
        vorbis.source_codec = Some(AudioCodec::Vorbis);
        vorbis.format.container = Some(SourceContainer::Ogg);
        vorbis.format.codec = Some(SourceCodec::Vorbis);
        vorbis.format.sample_rate_hz = Some(sample_rate_hz);
        vorbis.format.channel_count = Some(channels);
        vorbis.format.bitrate_bps = bitrate_bps;
        vorbis
    }

    #[test]
    fn resolve_delivery_keeps_a_trimmed_lossy_source_below_its_codec_minimum() {
        let decision = stream_with(
            &vorbis_source(22_050, 1, Some(32_000)),
            Some("copy,opus"),
            TranscodeKnobs::default(),
        );
        assert_eq!(
            decision.output_format,
            FileFormat::Written(AudioFormat::Ogg)
        );
        assert_eq!(decision.codec, AudioCodec::Vorbis);
        assert_eq!(
            decision.encoder.rate_control,
            Some(RateControl::TargetBitrate { bitrate_kbps: 32 })
        );
    }

    #[test]
    fn resolve_delivery_clamps_a_trimmed_lossy_source_to_its_codec_maximum() {
        let mut opus = vorbis_source(48_000, 1, Some(300_000));
        opus.entry_format = Some(AudioFormat::Opus);
        opus.source_codec = Some(AudioCodec::Opus);
        opus.format.codec = Some(SourceCodec::Opus);

        let decision = stream_with(&opus, None, TranscodeKnobs::default());
        assert_eq!(decision.codec, AudioCodec::Opus);
        assert_eq!(
            decision.encoder.rate_control,
            Some(RateControl::TargetBitrate { bitrate_kbps: 256 })
        );
    }

    #[test]
    fn resolve_delivery_converts_a_trimmed_lossy_source_its_encoder_refuses() {
        let known = stream_with(
            &vorbis_source(8_000, 1, Some(24_000)),
            Some("copy,opus"),
            TranscodeKnobs::default(),
        );
        assert_eq!(known.codec, AudioCodec::Vorbis);
        assert_eq!(
            known.encoder.rate_control,
            Some(RateControl::TargetBitrate { bitrate_kbps: 24 })
        );

        // Vorbis takes no more than about 42 kbps at 8 kHz mono, so the default can't be
        // encoded in the source's own codec.
        let unknown = stream_with(
            &vorbis_source(8_000, 1, None),
            Some("copy,opus"),
            TranscodeKnobs::default(),
        );
        assert_eq!(
            unknown.output_format,
            FileFormat::Written(AudioFormat::Opus)
        );
        assert_eq!(unknown.codec, AudioCodec::Opus);

        let validated = validate_request(None, Some("copy".to_string()), None).expect("parses");
        let err = decide_delivery(
            &validated,
            &vorbis_source(8_000, 1, None),
            TranscodeKnobs::default(),
            DeliveryTarget::Stream,
            true,
        )
        .expect_err("nothing else to convert to");
        assert_eq!(
            bad_request_message(err),
            "The source can't be sent as it is, and codec names no codec to convert it to"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "encodes audio, too slow under Miri")]
    fn trimmed_low_rate_vorbis_encodes_as_resolved() {
        let dir = tempfile::tempdir().expect("tempdir");
        let input = dir.path().join("low.ogg");
        lyra_transcode::Transcode::new(
            concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/assets/metadata/integration_track.flac"
            ),
            Output::seekable(std::fs::File::create(&input).expect("fixture file"))
                .audio_format(AudioFormat::Ogg)
                .codec(AudioCodec::Vorbis)
                .sample_rate_hz(8_000)
                .channels(1)
                .audio_bitrate_kbps(24),
        )
        .start()
        .expect("the fixture encode starts")
        .wait()
        .expect("the fixture encodes");

        for bitrate_bps in [Some(24_000), None] {
            let mut source = vorbis_source(8_000, 1, bitrate_bps);
            source.start_ms = Some(500);
            source.end_ms = Some(1_500);
            let decision = stream_with(&source, Some("copy,opus"), TranscodeKnobs::default());
            let output = dir.path().join(format!("out-{bitrate_bps:?}"));
            let file = std::fs::File::create(&output).expect("output file");
            lyra_transcode::Transcode::new(
                &input,
                decision.configure_output(Output::seekable(file)),
            )
            .start_ms(source.start_ms)
            .end_ms(source.end_ms)
            .start()
            .expect("the encode starts")
            .wait()
            .unwrap_or_else(|err| panic!("{bitrate_bps:?}: {:?} failed: {err}", decision.codec));
            assert!(
                std::fs::metadata(&output).expect("output written").len() > 0,
                "{bitrate_bps:?}"
            );
        }
    }

    #[test]
    fn resolve_delivery_follows_the_preferences_when_the_own_codec_encode_reshapes() {
        let source = mp3_source(Some(1_000), Some(320_000));

        let capped = stream_with(
            &source,
            Some("copy,flac"),
            TranscodeKnobs {
                bitrate_bps: Some(128_000),
                ..TranscodeKnobs::default()
            },
        );
        assert_eq!(capped.output_format, FileFormat::Written(AudioFormat::Flac));
        assert_eq!(capped.codec, AudioCodec::Flac);

        let resampled = stream_with(
            &source,
            Some("copy,opus"),
            TranscodeKnobs {
                sample_rate_hz: Some(22_050),
                ..TranscodeKnobs::default()
            },
        );
        assert_eq!(resampled.codec, AudioCodec::Opus);
        assert_eq!(resampled.encoder.sample_rate_hz, None);
    }

    #[test]
    fn resolve_delivery_converts_a_trimmed_source_its_format_cannot_hold() {
        let mut mp3_in_m4a = mp3_source(Some(1_000), Some(320_000));
        mp3_in_m4a.entry_format = Some(AudioFormat::M4a);
        mp3_in_m4a.format.container = Some(SourceContainer::M4a);

        let decision = stream_with(&mp3_in_m4a, Some("copy,aac"), TranscodeKnobs::default());
        assert_eq!(
            decision.output_format,
            FileFormat::Written(AudioFormat::M4a)
        );
        assert_eq!(decision.codec, AudioCodec::Aac);
        assert_eq!(
            decision.encoder.rate_control,
            Some(RateControl::TargetBitrate {
                bitrate_kbps: default_lossy_bitrate_kbps(AudioCodec::Aac)
            })
        );
    }

    #[test]
    fn resolve_delivery_reencodes_a_trimmed_m4a_opus_source_in_m4a() {
        let mut opus_in_m4a = mp3_source(Some(1_000), Some(128_000));
        opus_in_m4a.entry_format = Some(AudioFormat::M4a);
        opus_in_m4a.source_codec = Some(AudioCodec::Opus);
        opus_in_m4a.format.container = Some(SourceContainer::M4a);
        opus_in_m4a.format.codec = Some(SourceCodec::Opus);
        opus_in_m4a.format.sample_rate_hz = Some(48_000);

        let decision = stream_with(&opus_in_m4a, Some("copy,aac"), TranscodeKnobs::default());
        assert_eq!(
            decision.output_format,
            FileFormat::Written(AudioFormat::M4a)
        );
        assert_eq!(decision.codec, AudioCodec::Opus);
        assert_eq!(decision.reasons.names(), vec!["range"]);
        assert_eq!(
            decision.encoder.rate_control,
            Some(RateControl::TargetBitrate { bitrate_kbps: 128 })
        );
    }

    #[test]
    fn resolve_delivery_judges_vbr_per_source_channel() {
        let vbr = TranscodeKnobs {
            prefer_vbr: Some(true),
            ..TranscodeKnobs::default()
        };
        let mut mono = mp3_source(Some(1_000), Some(96_000));
        mono.format.channel_count = Some(1);
        assert_eq!(
            stream_with(&mono, None, vbr).encoder.rate_control,
            Some(RateControl::Quality(75))
        );

        let stereo = mp3_source(Some(1_000), Some(96_000));
        assert_eq!(
            stream_with(&stereo, None, vbr).encoder.rate_control,
            Some(RateControl::Abr { bitrate_kbps: 96 })
        );
        assert_eq!(stream_with(&mono, None, vbr).encoder.channels, None);
    }

    #[test]
    fn resolve_delivery_converts_a_source_whose_own_codec_the_knobs_reshape() {
        let resample = TranscodeKnobs {
            sample_rate_hz: Some(32_000),
            ..TranscodeKnobs::default()
        };
        for start_ms in [None, Some(1_000)] {
            let decision = stream_with(
                &mp3_source(start_ms, Some(320_000)),
                Some("copy,opus"),
                resample,
            );
            assert_eq!(decision.codec, AudioCodec::Opus, "{start_ms:?}");

            let validated = validate_request(None, Some("copy".to_string()), None).expect("parses");
            let err = decide_delivery(
                &validated,
                &mp3_source(start_ms, Some(320_000)),
                resample,
                DeliveryTarget::Stream,
                true,
            )
            .expect_err("nothing to convert to");
            assert_eq!(
                bad_request_message(err),
                "The source can't be sent as it is, and codec names no codec to convert it to",
                "{start_ms:?}"
            );
        }
    }

    #[test]
    fn resolve_delivery_reencodes_a_trimmed_surround_source_in_its_own_codec() {
        let mut quad = vorbis_source(48_000, 4, Some(256_000));
        quad.entry_format = Some(AudioFormat::Opus);
        quad.source_codec = Some(AudioCodec::Opus);
        quad.format.codec = Some(SourceCodec::Opus);

        let decision = stream_with(&quad, Some("copy,aac"), TranscodeKnobs::default());
        assert_eq!(decision.codec, AudioCodec::Opus);
        assert_eq!(decision.reasons.names(), vec!["range"]);
        assert_eq!(
            decision.encoder.rate_control,
            Some(RateControl::TargetBitrate { bitrate_kbps: 256 })
        );
    }

    #[test]
    fn resolve_delivery_encodes_at_the_bitrate_the_own_encoder_takes() {
        let mut aac = mp3_source(Some(1_000), Some(64_000));
        aac.entry_format = Some(AudioFormat::M4a);
        aac.source_codec = Some(AudioCodec::Aac);
        aac.format.container = Some(SourceContainer::M4a);
        aac.format.codec = Some(SourceCodec::Aac);
        aac.format.sample_rate_hz = Some(8_000);
        aac.format.channel_count = Some(1);

        let decision = stream_with(&aac, None, TranscodeKnobs::default());
        assert_eq!(decision.codec, AudioCodec::Aac);
        assert_eq!(
            decision.encoder.rate_control,
            Some(RateControl::TargetBitrate { bitrate_kbps: 48 })
        );
        assert_eq!(decision.describe(&aac).bitrate_bps, Some(48_000));
    }

    #[test]
    fn resolve_delivery_judges_vbr_in_the_kilobits_the_encoder_takes() {
        let vbr = TranscodeKnobs {
            prefer_vbr: Some(true),
            ..TranscodeKnobs::default()
        };
        for (bitrate_bps, rate_control) in [
            (244_000, RateControl::Quality(90)),
            (244_999, RateControl::Abr { bitrate_kbps: 245 }),
        ] {
            let source = mp3_source(Some(1_000), Some(bitrate_bps));
            assert_eq!(
                stream_with(&source, None, vbr).encoder.rate_control,
                Some(rate_control),
                "{bitrate_bps}"
            );
            let policy = source_codec_policy(vbr, AudioCodec::Mp3, &source).expect("policy");
            assert_eq!(
                RateControl::resolve(
                    AudioCodec::Mp3,
                    encoder_bitrate_kbps(AudioCodec::Mp3, policy.encoder_bitrate_bps),
                    policy.encoder_channels,
                    true,
                ),
                rate_control,
                "{bitrate_bps}"
            );
        }
    }

    #[test]
    fn resolve_delivery_serves_a_copied_adts_file_as_aac() {
        let mut adts = mp3_source(None, Some(128_000));
        adts.entry_format = Some(AudioFormat::Aac);
        adts.source_codec = Some(AudioCodec::Aac);
        adts.format.container = Some(SourceContainer::Aac);
        adts.format.codec = Some(SourceCodec::Aac);

        for target in [DeliveryTarget::Stream, DeliveryTarget::Download] {
            let validated = validate_request(None, Some("copy".to_string()), None).expect("parses");
            let decision =
                decide_delivery(&validated, &adts, TranscodeKnobs::default(), target, true)
                    .expect("an adts file copies");
            assert!(decision.direct_passthrough);
            assert_eq!(decision.content_type, "audio/aac", "{target:?}");
        }
    }

    #[test]
    fn resolve_delivery_copies_or_reencodes_for_copy_alone() {
        let validated =
            validate_request(None, Some("copy".to_string()), Some("mp3/mp3".to_string()))
                .expect("parses");
        let resolve = |source: &ValidatedTrackSource| {
            decide_delivery(
                &validated,
                source,
                TranscodeKnobs::default(),
                DeliveryTarget::Stream,
                true,
            )
            .expect("copy alone resolves")
        };

        let whole = resolve(&mp3_source(None, Some(320_000)));
        assert!(whole.direct_passthrough);

        let offset = resolve(
            &crate::services::delivery::apply_request_start_offset(
                mp3_source(None, Some(320_000)),
                Some(1_000),
            )
            .expect("the offset applies"),
        );
        assert!(!offset.direct_passthrough);
        assert_eq!(offset.codec, AudioCodec::Mp3);
        assert_eq!(
            offset.encoder.rate_control,
            Some(RateControl::TargetBitrate { bitrate_kbps: 320 })
        );

        let flac = validate_request(None, Some("copy".to_string()), None).expect("parses");
        let flac = decide_delivery(
            &flac,
            &flac_source(None, None),
            TranscodeKnobs {
                bitrate_bps: Some(128_000),
                ..TranscodeKnobs::default()
            },
            DeliveryTarget::Stream,
            true,
        )
        .expect("a lossless source ignores the cap");
        assert!(flac.direct_passthrough);
    }

    #[test]
    fn resolve_delivery_reencodes_a_trimmed_lossy_source_of_unknown_bitrate_at_the_default() {
        let decision = stream_with(
            &mp3_source(Some(1_000), None),
            None,
            TranscodeKnobs::default(),
        );
        assert_eq!(decision.codec, AudioCodec::Mp3);
        assert_eq!(
            decision.encoder.rate_control,
            Some(RateControl::TargetBitrate {
                bitrate_kbps: default_lossy_bitrate_kbps(AudioCodec::Mp3)
            })
        );
    }

    #[test]
    fn resolve_delivery_keeps_the_request_in_charge_of_a_trimmed_lossy_source() {
        let source = mp3_source(Some(1_000), Some(320_000));

        let not_copied = stream_with(&source, Some("opus"), TranscodeKnobs::default());
        assert_eq!(not_copied.codec, AudioCodec::Opus);
        assert_eq!(
            not_copied.encoder.rate_control,
            Some(RateControl::TargetBitrate {
                bitrate_kbps: default_lossy_bitrate_kbps(AudioCodec::Opus)
            })
        );

        let capped = stream_with(
            &source,
            None,
            TranscodeKnobs {
                bitrate_bps: Some(128_000),
                ..TranscodeKnobs::default()
            },
        );
        assert_eq!(capped.codec, AudioCodec::Mp3);
        assert_eq!(
            capped.encoder.rate_control,
            Some(RateControl::TargetBitrate { bitrate_kbps: 128 })
        );
        assert_eq!(capped.reasons.names(), vec!["bitrate", "range"]);

        let downmixed = stream_with(
            &source,
            Some("copy,opus"),
            TranscodeKnobs {
                channels: Some(1),
                ..TranscodeKnobs::default()
            },
        );
        assert_eq!(downmixed.codec, AudioCodec::Opus);
        assert_eq!(
            downmixed.encoder.rate_control,
            Some(RateControl::TargetBitrate {
                bitrate_kbps: default_lossy_bitrate_kbps(AudioCodec::Opus)
            })
        );
    }

    #[test]
    fn resolve_delivery_follows_the_preferences_when_a_knob_rules_out_copy() {
        let validated =
            validate_request(None, Some("copy,opus".to_string()), None).expect("parses");
        let decision = decide_delivery(
            &validated,
            &flac_source(Some(1_000), None),
            TranscodeKnobs {
                channels: Some(1),
                ..TranscodeKnobs::default()
            },
            DeliveryTarget::Stream,
            true,
        )
        .expect("a downmixed trimmed flac resolves");
        assert_eq!(
            decision.output_format,
            FileFormat::Written(AudioFormat::Opus)
        );
        assert_eq!(decision.codec, AudioCodec::Opus);
    }

    #[test]
    fn resolve_delivery_rejects_copy_alone_when_the_pair_is_not_listed() {
        let err = stream_with_copy_profiles(
            &m4a_source(Some(SourceCodec::Alac)),
            Some("copy"),
            "m4a/aac",
        )
        .expect_err("nothing to convert to");
        assert_eq!(
            bad_request_message(err),
            "The source is not in copy_profiles, and codec names no codec to convert it to"
        );
    }

    /// The list narrows `copy` alone: empty, it sends nothing as it is, but a codec the request
    /// names that is the source's own, in a file of its own format, sends it as it is.
    #[test]
    fn resolve_delivery_sends_a_named_codec_as_it_is_whatever_copy_profiles_lists() {
        let source = m4a_source(Some(SourceCodec::Aac));
        stream_with_copy_profiles(&source, Some("copy"), "").expect_err("nothing to convert to");
        let decision =
            stream_with_copy_profiles(&source, Some("copy,aac"), "").expect("an aac m4a resolves");
        assert!(decision.direct_passthrough);
        assert_eq!(
            decision.output_format,
            FileFormat::Written(AudioFormat::M4a)
        );
        assert_eq!(decision.codec, AudioCodec::Copy);
        assert!(decision.reasons.names().is_empty());

        let converted =
            stream_with_copy_profiles(&source, Some("copy,opus"), "").expect("an aac m4a resolves");
        assert_eq!(converted.codec, AudioCodec::Opus);
    }

    #[test]
    fn validate_request_reads_copy_profiles() {
        for copy_profiles in ["", " ", ",,"] {
            let validated =
                validate_request(None, None, Some(copy_profiles.to_string())).expect("parses");
            assert_eq!(
                validated.copy_profiles,
                Some(Vec::new()),
                "{copy_profiles:?}"
            );
        }

        for (copy_profiles, message) in [
            (
                "m4a",
                "Invalid copy profile: m4a. Expected container/codec, such as m4a/aac.",
            ),
            ("mp4/aac", "Unsupported copy profile container: mp4."),
            ("m4a/ac3", "Unsupported copy profile codec: ac3."),
        ] {
            let err = validate_request(None, None, Some(copy_profiles.to_string()))
                .err()
                .expect("the copy profile is rejected");
            let actual = bad_request_message(err);
            assert!(actual.starts_with(message), "{actual}");
        }
    }

    #[test]
    fn resolve_delivery_streams_an_encoded_m4a() {
        let mut mp3 = flac_source(None, None);
        mp3.entry_format = Some(AudioFormat::Mp3);
        mp3.source_codec = Some(AudioCodec::Mp3);
        let validated = validate_request(None, Some("copy,aac".to_string()), None).expect("parses");
        let downmix = TranscodeKnobs {
            channels: Some(1),
            ..TranscodeKnobs::default()
        };

        let decision = decide_delivery(&validated, &mp3, downmix, DeliveryTarget::Stream, true)
            .expect("m4a streams as fragmented mp4");
        assert!(!decision.direct_passthrough);
        assert_eq!(
            decision.output_format,
            FileFormat::Written(AudioFormat::M4a)
        );
        assert_eq!(decision.codec, AudioCodec::Aac);
    }

    #[test]
    fn resolve_delivery_clamps_source_bitrate_to_the_opus_channel_limit() {
        let mut source = m4a_source(Some(SourceCodec::Aac));
        source.format.bitrate_bps = Some(768_000);
        source.format.channel_count = Some(2);
        let validated =
            validate_request(None, Some("opus".to_string()), None).expect("opus parses");

        let decision = decide_delivery(
            &validated,
            &source,
            TranscodeKnobs {
                bitrate_bps: Some(900_000),
                channels: Some(1),
                ..TranscodeKnobs::default()
            },
            DeliveryTarget::Download,
            true,
        )
        .expect("the source can be transcoded to Opus");

        assert_eq!(
            decision.output_format,
            FileFormat::Written(AudioFormat::Opus)
        );
        assert_eq!(decision.codec, AudioCodec::Opus);
        assert_eq!(decision.encoder.channels, Some(1));
        assert_eq!(
            decision.encoder.rate_control,
            Some(RateControl::TargetBitrate { bitrate_kbps: 256 })
        );
    }

    fn with_bit_depth(mut source: ValidatedTrackSource, bits: u32) -> ValidatedTrackSource {
        source.format.bit_depth = Some(bits);
        source
    }

    fn capped_to(bits: u32) -> TranscodeKnobs {
        TranscodeKnobs {
            bit_depth: Some(bits),
            ..TranscodeKnobs::default()
        }
    }

    fn stream(
        source: &ValidatedTrackSource,
        format: Option<&str>,
        codec: Option<&str>,
        knobs: TranscodeKnobs,
    ) -> Result<DeliveryDecision, DeliveryError> {
        let validated =
            validate_request(format.map(str::to_string), codec.map(str::to_string), None)
                .expect("the request parses");
        decide_delivery(&validated, source, knobs, DeliveryTarget::Stream, true)
    }

    /// A source of `container` and `codec`, whose file is of `entry_format`.
    fn source_of(
        container: SourceContainer,
        codec: SourceCodec,
        entry_format: AudioFormat,
    ) -> ValidatedTrackSource {
        let mut source = flac_source(None, None);
        source.entry_format = Some(entry_format);
        source.source_codec = crate::services::playback_sources::transcoder_codec(codec);
        source.format.container = Some(container);
        source.format.codec = Some(codec);
        source.format.sample_rate_hz = Some(48_000);
        source.format.bitrate_bps = Some(if codec.is_lossless() {
            900_000
        } else {
            128_000
        });
        source
    }

    fn resolve(
        source: &ValidatedTrackSource,
        format: Option<&str>,
        codec: Option<&str>,
        knobs: TranscodeKnobs,
        target: DeliveryTarget,
    ) -> DeliveryDecision {
        let validated =
            validate_request(format.map(str::to_string), codec.map(str::to_string), None)
                .expect("the request parses");
        decide_delivery(&validated, source, knobs, target, true).expect("the request resolves")
    }

    /// Checks that `decision` copies the source's audio into a file of `format`, of
    /// `content_type`, for the container alone.
    fn assert_remuxed(
        decision: &DeliveryDecision,
        format: AudioFormat,
        content_type: &str,
        case: &str,
    ) {
        assert!(!decision.direct_passthrough, "{case}");
        assert_eq!(
            (decision.output_format, decision.codec),
            (FileFormat::Written(format), AudioCodec::Copy),
            "{case}"
        );
        assert_eq!(decision.content_type, content_type, "{case}");
        assert_eq!(decision.reasons.names(), vec!["container"], "{case}");
        assert_eq!(decision.encoder.rate_control, None, "{case}");
    }

    #[test]
    fn a_preference_or_copy_into_another_container_of_the_source_codec_remuxes() {
        use DeliveryTarget::{
            Download,
            Stream,
        };
        let ogg_opus = ogg_opus_source();
        let m4a_opus = source_of(SourceContainer::M4a, SourceCodec::Opus, AudioFormat::M4a);
        let adts = source_of(SourceContainer::Aac, SourceCodec::Aac, AudioFormat::Aac);
        let m4a_aac = source_of(SourceContainer::M4a, SourceCodec::Aac, AudioFormat::M4a);
        let m4a_he_aac = source_of(SourceContainer::M4a, SourceCodec::HeAac, AudioFormat::M4a);
        let flac = source_of(SourceContainer::Flac, SourceCodec::Flac, AudioFormat::Flac);
        let ogg_flac = source_of(SourceContainer::Ogg, SourceCodec::Flac, AudioFormat::Ogg);
        let mp3_in_m4a = source_of(SourceContainer::M4a, SourceCodec::Mp3, AudioFormat::M4a);
        for (source, format, codec, target, output, content_type) in [
            (
                &ogg_opus,
                None,
                Some("m4a/opus"),
                Stream,
                AudioFormat::M4a,
                "audio/mp4",
            ),
            (
                &ogg_opus,
                None,
                Some("m4a/opus"),
                Download,
                AudioFormat::M4a,
                "audio/mp4",
            ),
            (
                &ogg_opus,
                Some("m4a"),
                Some("copy"),
                Stream,
                AudioFormat::M4a,
                "audio/mp4",
            ),
            (
                &ogg_opus,
                Some("m4a"),
                None,
                Stream,
                AudioFormat::M4a,
                "audio/mp4",
            ),
            (
                &m4a_opus,
                Some("opus"),
                None,
                Stream,
                AudioFormat::Opus,
                "audio/ogg",
            ),
            (
                &m4a_opus,
                None,
                Some("ogg/opus"),
                Download,
                AudioFormat::Ogg,
                "audio/ogg",
            ),
            (
                &adts,
                None,
                Some("m4a/aac"),
                Stream,
                AudioFormat::M4a,
                "audio/mp4",
            ),
            (
                &adts,
                Some("m4a"),
                None,
                Download,
                AudioFormat::M4a,
                "audio/mp4",
            ),
            (
                &adts,
                Some("aac"),
                None,
                Download,
                AudioFormat::Aac,
                "audio/mp4",
            ),
            (
                &m4a_aac,
                Some("aac"),
                None,
                Stream,
                AudioFormat::Aac,
                "audio/aac",
            ),
            (
                &m4a_aac,
                None,
                Some("aac/aac"),
                Stream,
                AudioFormat::Aac,
                "audio/aac",
            ),
            (
                &m4a_he_aac,
                None,
                Some("aac/he_aac"),
                Stream,
                AudioFormat::Aac,
                "audio/aac",
            ),
            (
                &flac,
                Some("ogg"),
                None,
                Stream,
                AudioFormat::Ogg,
                "audio/ogg",
            ),
            (
                &flac,
                None,
                Some("ogg/flac"),
                Download,
                AudioFormat::Ogg,
                "audio/ogg",
            ),
            (
                &ogg_flac,
                Some("flac"),
                None,
                Stream,
                AudioFormat::Flac,
                "audio/flac",
            ),
            (
                &ogg_flac,
                None,
                Some("flac"),
                Download,
                AudioFormat::Flac,
                "audio/flac",
            ),
            (
                &mp3_in_m4a,
                Some("mp3"),
                None,
                Stream,
                AudioFormat::Mp3,
                "audio/mpeg",
            ),
        ] {
            let case = format!("{:?} {format:?} {codec:?} {target:?}", source.format.codec);
            let decision = resolve(source, format, codec, TranscodeKnobs::default(), target);
            assert_remuxed(&decision, output, content_type, &case);
        }

        // A download of `aac` is MP4, which `copy` copies ADTS into where the list names it.
        let validated = validate_request(
            Some("aac".to_string()),
            Some("copy".to_string()),
            Some("m4a/aac".to_string()),
        )
        .expect("the request parses");
        let decision =
            decide_delivery(&validated, &adts, TranscodeKnobs::default(), Download, true)
                .expect("ADTS copies into MP4");
        assert_remuxed(
            &decision,
            AudioFormat::Aac,
            "audio/mp4",
            "ADTS copy into aac",
        );
    }

    /// A format whose container is the source file's, holding its codec, sends the file as it
    /// is, however the format is named; `aac` is ADTS only as a stream.
    #[test]
    fn a_format_of_the_source_container_sends_the_file_as_it_is() {
        use DeliveryTarget::{
            Download,
            Stream,
        };
        let ogg_opus = ogg_opus_source();
        let m4a_alac = source_of(SourceContainer::M4a, SourceCodec::Alac, AudioFormat::M4a);
        let m4a_aac = source_of(SourceContainer::M4a, SourceCodec::Aac, AudioFormat::M4a);
        let adts = source_of(SourceContainer::Aac, SourceCodec::Aac, AudioFormat::Aac);
        let ogg_vorbis = source_of(SourceContainer::Ogg, SourceCodec::Vorbis, AudioFormat::Ogg);
        for (source, format, codec, target, output, content_type) in [
            (
                &ogg_opus,
                Some("ogg"),
                None,
                Stream,
                AudioFormat::Opus,
                "audio/ogg",
            ),
            (
                &ogg_opus,
                Some("ogg"),
                Some("copy"),
                Stream,
                AudioFormat::Opus,
                "audio/ogg",
            ),
            (
                &ogg_opus,
                None,
                Some("ogg/opus"),
                Download,
                AudioFormat::Opus,
                "audio/ogg",
            ),
            (
                &ogg_opus,
                None,
                Some("opus"),
                Stream,
                AudioFormat::Opus,
                "audio/ogg",
            ),
            (
                &m4a_alac,
                Some("alac"),
                None,
                Stream,
                AudioFormat::M4a,
                "audio/mp4",
            ),
            (
                &m4a_alac,
                None,
                Some("alac"),
                Download,
                AudioFormat::M4a,
                "audio/mp4",
            ),
            (
                &m4a_aac,
                Some("aac"),
                None,
                Download,
                AudioFormat::M4a,
                "audio/mp4",
            ),
            (
                &adts,
                Some("aac"),
                None,
                Stream,
                AudioFormat::Aac,
                "audio/aac",
            ),
            (
                &m4a_aac,
                None,
                Some("m4a/aac"),
                Stream,
                AudioFormat::M4a,
                "audio/mp4",
            ),
            (
                &ogg_vorbis,
                None,
                Some("vorbis"),
                Stream,
                AudioFormat::Ogg,
                "audio/ogg",
            ),
        ] {
            let case = format!("{:?} {format:?} {codec:?} {target:?}", source.format.codec);
            let decision = resolve(source, format, codec, TranscodeKnobs::default(), target);
            assert!(decision.direct_passthrough, "{case}");
            assert_eq!(
                decision.output_format,
                FileFormat::Written(output),
                "{case}"
            );
            assert_eq!(decision.content_type, content_type, "{case}");
            assert!(decision.reasons.names().is_empty(), "{case}");
        }
    }

    #[test]
    fn a_codec_no_container_of_the_format_takes_as_it_is_is_reencoded() {
        let ogg_vorbis = source_of(SourceContainer::Ogg, SourceCodec::Vorbis, AudioFormat::Ogg);
        let decision = resolve(
            &ogg_vorbis,
            Some("m4a"),
            Some("copy,aac"),
            TranscodeKnobs::default(),
            DeliveryTarget::Stream,
        );
        assert_eq!(
            (decision.output_format, decision.codec),
            (FileFormat::Written(AudioFormat::M4a), AudioCodec::Aac)
        );
        assert_eq!(decision.reasons.names(), vec!["container"]);

        let wav = source_of(
            SourceContainer::Wav,
            SourceCodec::PcmS16Le,
            AudioFormat::Wav,
        );
        let decision = resolve(
            &wav,
            None,
            Some("aiff/pcm_s16be"),
            TranscodeKnobs::default(),
            DeliveryTarget::Download,
        );
        assert_eq!(decision.codec, AudioCodec::PcmS16Be);
    }

    /// A remux is ruled out as copying the file is: a trimmed source is re-encoded in its own
    /// codec into the format it would have been copied into, and one the knobs reshape is
    /// converted as the preferences ask.
    #[test]
    fn what_rules_out_sending_the_source_rules_out_a_remux() {
        let mut trimmed = ogg_opus_source();
        trimmed.start_ms = Some(1_000);
        let decision = resolve(
            &trimmed,
            None,
            Some("m4a/opus"),
            TranscodeKnobs::default(),
            DeliveryTarget::Stream,
        );
        assert_eq!(
            (decision.output_format, decision.codec),
            (FileFormat::Written(AudioFormat::M4a), AudioCodec::Opus)
        );
        assert_eq!(
            decision.encoder.rate_control,
            Some(RateControl::TargetBitrate { bitrate_kbps: 128 }),
            "at the source's bitrate"
        );
        assert_eq!(decision.reasons.names(), vec!["container", "range"]);

        let capped = resolve(
            &ogg_opus_source(),
            None,
            Some("m4a/opus"),
            TranscodeKnobs {
                bitrate_bps: Some(64_000),
                ..TranscodeKnobs::default()
            },
            DeliveryTarget::Stream,
        );
        assert_eq!(
            (capped.output_format, capped.codec),
            (FileFormat::Written(AudioFormat::M4a), AudioCodec::Opus)
        );
        assert_eq!(
            capped.encoder.rate_control,
            Some(RateControl::TargetBitrate { bitrate_kbps: 64 })
        );

        let mut deep = source_of(SourceContainer::Flac, SourceCodec::Flac, AudioFormat::Flac);
        deep.format.bit_depth = Some(24);
        let decision = resolve(
            &deep,
            Some("ogg"),
            None,
            TranscodeKnobs {
                bit_depth: Some(16),
                ..TranscodeKnobs::default()
            },
            DeliveryTarget::Stream,
        );
        assert_eq!(
            (decision.output_format, decision.codec),
            (FileFormat::Written(AudioFormat::Ogg), AudioCodec::Flac)
        );
        assert_eq!(decision.encoder.bit_depth, Some(16));
    }

    /// A remux whose packets don't copy into the format is re-encoded in the source's codec into
    /// it, as a trimmed source is.
    #[test]
    fn a_remux_whose_packets_do_not_fit_is_re_encoded_in_the_source_codec() {
        let decide = |source: &ValidatedTrackSource, format: Option<&str>, codec: Option<&str>| {
            let validated =
                validate_request(format.map(str::to_string), codec.map(str::to_string), None)
                    .expect("the request parses");
            decide_delivery(
                &validated,
                source,
                TranscodeKnobs::default(),
                DeliveryTarget::Download,
                false,
            )
            .expect("the request resolves")
        };
        let m4a_flac = source_of(SourceContainer::M4a, SourceCodec::Flac, AudioFormat::M4a);
        let decision = decide(&m4a_flac, Some("flac"), None);
        assert_eq!(
            (decision.output_format, decision.codec),
            (FileFormat::Written(AudioFormat::Flac), AudioCodec::Flac)
        );
        assert_eq!(decision.reasons.names(), vec!["container"]);

        let decision = decide(&ogg_opus_source(), None, Some("m4a/opus"));
        assert_eq!(
            (decision.output_format, decision.codec),
            (FileFormat::Written(AudioFormat::M4a), AudioCodec::Opus)
        );
        assert_eq!(
            decision.encoder.rate_control,
            Some(RateControl::TargetBitrate { bitrate_kbps: 128 }),
            "at the source's bitrate"
        );

        let as_is = decide(&ogg_opus_source(), None, Some("ogg/opus"));
        assert!(as_is.direct_passthrough, "the file itself needs no copy");
    }

    #[test]
    fn describe_reports_a_remux_as_the_source_audio_in_another_container() {
        let source = ogg_opus_source();
        let decision = resolve(
            &source,
            None,
            Some("m4a/opus"),
            TranscodeKnobs::default(),
            DeliveryTarget::Stream,
        );
        let description = decision.describe(&source);
        assert!(description.transcode);
        assert_eq!(description.reasons, vec!["container"]);
        assert_eq!(description.container, "m4a");
        assert_eq!(description.codec, Some("opus"));
        assert_eq!(description.content_type, "audio/mp4");
        assert_eq!(description.bitrate_bps, Some(128_000));
        assert_eq!(description.sample_rate_hz, Some(48_000));
        assert_eq!(description.channels, Some(2));
    }

    #[test]
    fn describe_reports_the_rate_the_encoder_produces() {
        let source = flac_source(None, None);
        let mp3 =
            stream(&source, Some("mp3"), None, knobs(None, None, None)).expect("mp3 resolves");
        assert_eq!(mp3.describe(&source).sample_rate_hz, Some(48_000));

        let capped = stream(&source, Some("mp3"), None, knobs(None, Some(45_000), None))
            .expect("a capped mp3 resolves");
        assert_eq!(capped.encoder.sample_rate_hz, Some(45_000));
        assert_eq!(capped.describe(&source).sample_rate_hz, Some(44_100));

        let flac = stream(&source, Some("flac"), None, knobs(None, Some(88_200), None))
            .expect("a capped flac resolves");
        assert_eq!(flac.describe(&source).sample_rate_hz, Some(88_200));

        let passthrough = stream(&source, None, None, knobs(None, None, None)).expect("as it is");
        assert!(passthrough.direct_passthrough);
        assert_eq!(passthrough.describe(&source).sample_rate_hz, Some(96_000));
    }

    #[test]
    fn policy_drops_a_sample_rate_the_encoder_delivers_at_the_source_rate() {
        let source = SourceAudio {
            bitrate_bps: None,
            sample_rate_hz: Some(44_100),
            channels: Some(2),
            bit_depth: None,
            lossy: true,
        };
        let lowest = SourceAudio {
            sample_rate_hz: Some(8_000),
            ..source
        };
        let rounded_up =
            apply_transcode_policy(knobs(None, Some(4_000), None), AudioCodec::Mp3, lowest)
                .expect("a cap below every rate the encoder has resolves");
        assert_eq!(
            rounded_up.sample_rate_hz, None,
            "mp3 encodes nothing below 8 kHz, so the cap can't lower an 8 kHz source"
        );

        let between =
            apply_transcode_policy(knobs(None, Some(43_000), None), AudioCodec::Mp3, source)
                .expect("a cap between two encoder rates resolves");
        assert_eq!(between.sample_rate_hz, Some(43_000));

        let opus = SourceAudio {
            sample_rate_hz: Some(48_000),
            ..source
        };
        let native =
            apply_transcode_policy(knobs(None, Some(44_100), None), AudioCodec::Opus, opus)
                .expect("opus resolves");
        assert_eq!(native.sample_rate_hz, None, "opus always encodes at 48 kHz");

        let lowered =
            apply_transcode_policy(knobs(None, Some(23_000), None), AudioCodec::Mp3, source)
                .expect("a cap below the source resolves");
        assert_eq!(lowered.sample_rate_hz, Some(23_000));
    }

    #[test]
    fn knobs_reject_a_bit_depth_other_than_16_or_24() {
        for bits in [0, 8, 20, 32] {
            let err = capped_to(bits)
                .validate()
                .expect_err("only 16 and 24 bits are deliverable");
            assert_eq!(bad_request_message(err), "bit_depth must be 16 or 24");
        }
        capped_to(16).validate().expect("16 bits validate");
        capped_to(24).validate().expect("24 bits validate");
    }

    #[test]
    fn resolve_delivery_reencodes_a_deeper_flac_at_the_cap() {
        let source = with_bit_depth(flac_source(None, None), 24);
        let decision = stream(&source, None, None, capped_to(16)).expect("the cap resolves");

        assert!(!decision.direct_passthrough);
        assert_eq!(
            decision.output_format,
            FileFormat::Written(AudioFormat::Flac)
        );
        assert_eq!(decision.codec, AudioCodec::Flac);
        assert_eq!(decision.encoder.bit_depth, Some(16));
        assert_eq!(decision.reasons.names(), vec!["bit_depth"]);
        let description = decision.describe(&source);
        assert_eq!(description.bit_depth, Some(16));
        assert_eq!(description.source.bit_depth, Some(24));
    }

    #[test]
    fn resolve_delivery_keeps_passthrough_when_the_source_is_no_deeper_than_the_cap() {
        for bits in [16, 24] {
            let source = with_bit_depth(flac_source(None, None), 16);
            let decision = stream(&source, None, None, capped_to(bits)).expect("the cap resolves");
            assert!(
                decision.direct_passthrough,
                "a {bits}-bit cap on a 16-bit source"
            );
            assert_eq!(decision.describe(&source).bit_depth, Some(16));
        }
    }

    #[test]
    fn resolve_delivery_reencodes_a_deeper_alac_in_its_own_codec() {
        let source = with_bit_depth(m4a_source(Some(SourceCodec::Alac)), 24);
        let decision = stream(&source, None, None, capped_to(16)).expect("the cap resolves");

        assert_eq!(
            decision.output_format,
            FileFormat::Written(AudioFormat::M4a)
        );
        assert_eq!(
            decision.codec,
            AudioCodec::Alac,
            "the cap must not turn ALAC into the container's default AAC"
        );
        assert_eq!(decision.encoder.bit_depth, Some(16));
        assert_eq!(decision.reasons.names(), vec!["bit_depth"]);
    }

    #[test]
    fn resolve_delivery_swaps_a_24_bit_pcm_codec_for_its_16_bit_counterpart() {
        let mut source = with_bit_depth(flac_source(None, None), 24);
        source.entry_format = Some(AudioFormat::Wav);
        source.source_codec = Some(AudioCodec::PcmS24Le);
        source.format.container = Some(SourceContainer::Wav);
        source.format.codec = Some(SourceCodec::PcmS24Le);

        let own = stream(&source, None, None, capped_to(16)).expect("the cap resolves");
        assert_eq!(own.output_format, FileFormat::Written(AudioFormat::Wav));
        assert_eq!(own.codec, AudioCodec::PcmS16Le);
        assert_eq!(own.describe(&source).bit_depth, Some(16));

        let requested = stream(&source, Some("wav"), Some("pcm_s24le"), capped_to(16))
            .expect("the cap resolves");
        assert_eq!(requested.codec, AudioCodec::PcmS16Le);

        let shallow = with_bit_depth(flac_source(None, None), 16);
        let padded = stream(&shallow, Some("wav"), Some("pcm_s24le"), capped_to(16))
            .expect("the cap resolves");
        assert_eq!(
            padded.codec,
            AudioCodec::PcmS16Le,
            "a source the cap doesn't constrain still gets no deeper output than it"
        );
        assert_eq!(padded.describe(&shallow).bit_depth, Some(16));
    }

    #[test]
    fn resolve_delivery_ignores_the_cap_for_lossy_output() {
        let source = with_bit_depth(flac_source(None, None), 24);
        let decision = stream(&source, Some("mp3"), None, capped_to(16)).expect("the mp3 resolves");

        assert_eq!(decision.codec, AudioCodec::Mp3);
        assert_eq!(decision.encoder.bit_depth, None);
        assert_eq!(decision.reasons.names(), vec!["container"]);
        assert_eq!(decision.describe(&source).bit_depth, None);
    }

    #[test]
    fn resolve_delivery_keeps_the_source_depth_for_a_lossless_reencode() {
        let source = with_bit_depth(flac_source(Some(1_000), Some(5_000)), 24);
        let decision =
            stream(&source, None, None, TranscodeKnobs::default()).expect("the slice resolves");

        assert_eq!(decision.codec, AudioCodec::Flac);
        assert_eq!(decision.encoder.bit_depth, Some(24));
        assert_eq!(
            decision
                .configure_output(Output::stream(std::io::sink()))
                .configured_bit_depth(),
            Some(24)
        );
    }

    #[test]
    fn resolve_delivery_reads_a_lossy_source_as_16_bits_for_lossless_output() {
        let mut source = m4a_source(Some(SourceCodec::Aac));
        source.format.bit_depth = None;
        let decision =
            stream(&source, Some("flac"), None, capped_to(16)).expect("the flac resolves");

        assert_eq!(decision.encoder.bit_depth, Some(16));
        assert_eq!(decision.reasons.names(), vec!["container"]);
    }

    #[test]
    #[cfg_attr(miri, ignore = "sets up encoders, too slow under Miri")]
    fn own_codec_encodes_are_taken_at_common_rates() {
        for codec in [
            AudioCodec::Mp3,
            AudioCodec::Aac,
            AudioCodec::Vorbis,
            AudioCodec::Opus,
        ] {
            for (source_hz, channels) in [(44_100, 1), (44_100, 2), (48_000, 1), (48_000, 2)] {
                let sample_rate_hz = codec.encoded_sample_rate_hz(source_hz, None);
                for rate_control in [
                    RateControl::TargetBitrate { bitrate_kbps: 192 },
                    RateControl::TargetBitrate { bitrate_kbps: 96 },
                    RateControl::resolve(codec, 128, Some(channels), true),
                ] {
                    let encode = super::OwnEncode {
                        codec,
                        sample_rate_hz,
                        channels,
                        rate_control: Some(rate_control),
                    };
                    let probe = encode
                        .probe()
                        .unwrap_or_else(|| panic!("{encode:?} is refused"));
                    match rate_control {
                        RateControl::TargetBitrate { bitrate_kbps } => assert!(
                            probe
                                .bitrate_bps
                                .is_some_and(|bps| bps > 0 && bps <= bitrate_kbps * 1000),
                            "{encode:?}: {probe:?}"
                        ),
                        RateControl::Quality(_) => {
                            assert_eq!(probe.bitrate_bps, None, "{encode:?}")
                        }
                        RateControl::Abr { .. } => {}
                    }
                }
            }
        }
    }

    #[test]
    fn aac_past_stereo_is_converted_and_segmented() {
        let mut source = m4a_source(Some(SourceCodec::Aac));
        source.format.channel_count = Some(6);
        let decision = stream_with(&source, Some("flac"), TranscodeKnobs::default());
        assert_eq!(decision.codec, AudioCodec::Flac);
        assert!(crate::services::delivery::segmentable(&source));
    }

    /// HE-AAC is never copied into segments, which wouldn't each decode on their own: its SBR
    /// and parametric stereo headers don't fall on segment boundaries, so a player starting at
    /// a later segment would play AAC-LC alone until the next header. Where a copy would take
    /// it, it is re-encoded in its own codec instead.
    #[tokio::test]
    async fn he_aac_is_converted_and_its_segments_encoded_in_its_own_codec() {
        let source = he_aac_source(SourceContainer::M4a, None);
        let decision = stream_with(&source, Some("flac"), TranscodeKnobs::default());
        assert_eq!(decision.codec, AudioCodec::Flac);
        let hls = crate::services::delivery::resolve_hls_output(
            &source,
            &[AudioCodec::Copy, AudioCodec::Aac],
            TranscodeKnobs::default(),
        )
        .await
        .expect("segments");
        assert!(!hls.profile.is_copy);
        assert_eq!(hls.profile.codec, AudioCodec::HeAac);
    }

    /// An HE-AAC source of 48 kbit/s in `container`, from `start_ms`.
    fn he_aac_source(container: SourceContainer, start_ms: Option<u64>) -> ValidatedTrackSource {
        let mut source = flac_source(start_ms, None);
        source.format.container = Some(container);
        source.format.codec = Some(SourceCodec::HeAac);
        source.format.sample_rate_hz = Some(44_100);
        source.format.bitrate_bps = Some(48_000);
        source.entry_format = crate::services::playback_sources::transcoder_format(source.format);
        source.source_codec = Some(AudioCodec::HeAac);
        source
    }

    #[test]
    fn a_whole_he_aac_file_is_sent_as_it_is() {
        for container in [SourceContainer::M4a, SourceContainer::Aac] {
            for codec in [None, Some("copy"), Some("copy,aac")] {
                let decision = stream_with(
                    &he_aac_source(container, None),
                    codec,
                    TranscodeKnobs::default(),
                );
                assert!(decision.direct_passthrough, "{container:?} {codec:?}");
            }
        }
    }

    #[test]
    fn a_trimmed_he_aac_source_is_reencoded_in_its_own_codec_and_format() {
        for (container, format) in [
            (SourceContainer::M4a, AudioFormat::M4a),
            (SourceContainer::Aac, AudioFormat::Aac),
        ] {
            for codec in [None, Some("copy"), Some("copy,mp3")] {
                let decision = stream_with(
                    &he_aac_source(container, Some(1_000)),
                    codec,
                    TranscodeKnobs::default(),
                );
                let label = format!("{container:?} {codec:?}");
                assert_eq!(
                    decision.output_format,
                    FileFormat::Written(format),
                    "{label}"
                );
                assert_eq!(decision.codec, AudioCodec::HeAac, "{label}");
                assert_eq!(decision.reasons.names(), vec!["range"], "{label}");
                assert_eq!(
                    decision.encoder.rate_control,
                    Some(RateControl::TargetBitrate { bitrate_kbps: 48 }),
                    "{label}"
                );
            }
        }
    }

    /// A format of AAC encodes AAC-LC where it doesn't copy the source, and `aac` names AAC-LC,
    /// not the HE-AAC of a source.
    #[test]
    fn a_request_naming_no_codec_encodes_aac_lc() {
        let he_aac = he_aac_source(SourceContainer::M4a, None);
        let flac = flac_source(None, None);
        for (source, format, codec) in [
            (&he_aac, None, Some("aac")),
            (&he_aac, None, Some("aac/aac")),
            (&flac, Some("m4a"), None),
            (&flac, Some("aac"), None),
        ] {
            let decision =
                stream(source, format, codec, TranscodeKnobs::default()).expect("resolves");
            assert_eq!(decision.codec, AudioCodec::Aac, "{format:?} {codec:?}");
        }
        let remuxed = stream(&he_aac, Some("aac"), None, TranscodeKnobs::default())
            .expect("the request resolves");
        assert_eq!(
            (remuxed.output_format, remuxed.codec),
            (FileFormat::Written(AudioFormat::Aac), AudioCodec::Copy),
            "HE-AAC copied into ADTS"
        );
    }

    #[test]
    fn he_aac_encodes_into_m4a_or_adts_at_its_own_default() {
        let source = flac_source(None, None);
        for (format, expected, content_type) in [
            (None, AudioFormat::M4a, "audio/mp4"),
            (Some("m4a"), AudioFormat::M4a, "audio/mp4"),
            (Some("aac"), AudioFormat::Aac, "audio/aac"),
        ] {
            let decision = stream(&source, format, Some("he_aac"), TranscodeKnobs::default())
                .expect("the request resolves");
            assert_eq!(
                decision.output_format,
                FileFormat::Written(expected),
                "{format:?}"
            );
            assert_eq!(decision.codec, AudioCodec::HeAac, "{format:?}");
            assert_eq!(decision.content_type, content_type, "{format:?}");
            assert_eq!(
                decision.encoder.rate_control,
                Some(RateControl::TargetBitrate {
                    bitrate_kbps: default_lossy_bitrate_kbps(AudioCodec::HeAac)
                }),
                "{format:?}"
            );
        }
        assert_eq!(default_lossy_bitrate_kbps(AudioCodec::HeAac), 64);
        let vbr = stream(
            &source,
            None,
            Some("he_aac"),
            TranscodeKnobs {
                prefer_vbr: Some(true),
                bitrate_bps: Some(32_000),
                ..TranscodeKnobs::default()
            },
        )
        .expect("the request resolves");
        assert_eq!(
            vbr.encoder.rate_control,
            Some(RateControl::Abr { bitrate_kbps: 32 })
        );
        let error = stream(
            &source,
            Some("mp3"),
            Some("he_aac"),
            TranscodeKnobs::default(),
        )
        .expect_err("MP3 holds no HE-AAC");
        assert!(bad_request_message(error).contains("not compatible"));
    }
}
