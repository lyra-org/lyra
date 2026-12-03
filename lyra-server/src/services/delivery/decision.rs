// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_db::track_sources::{
    SourceCodec,
    SourceContainer,
};
use lyra_ffmpeg::{
    AudioCodec,
    AudioFormat,
    AudioVbrMode,
    Output,
};
use std::path::Path as FsPath;

use super::{
    DeliveryError,
    ValidatedTrackSource,
    probe::OwnEncode,
};
use crate::services::playback_sources::SourceDescription;

const DEFAULT_LOSSY_BITRATE_KBPS: u32 = 192;
const DEFAULT_VBR_CHANNELS: u32 = 2;

pub(crate) struct ValidatedRequest {
    pub(crate) format: Option<AudioFormat>,
    pub(crate) preferred_codecs: Vec<AudioCodec>,
    /// The sources `copy` may send as they are; `None` lets it send any.
    pub(crate) copy_profiles: Option<Vec<CopyProfile>>,
}

impl ValidatedRequest {
    fn allows_copy_of(&self, source: &ValidatedTrackSource) -> bool {
        let Some(profiles) = &self.copy_profiles else {
            return true;
        };
        let (Some(container), Some(codec)) = (source.format.container, source.format.codec) else {
            return false;
        };
        profiles.contains(&CopyProfile { container, codec })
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

/// The formats `format` names, in [`lyra_ffmpeg::SUPPORTED_FORMATS`] order.
pub(crate) fn supported_formats() -> impl Iterator<Item = AudioFormat> {
    lyra_ffmpeg::SUPPORTED_FORMATS
        .iter()
        .filter_map(|name| AudioFormat::parse(name))
}

fn parse_preferred_codecs(codec: Option<String>) -> Result<Vec<AudioCodec>, DeliveryError> {
    let Some(codec) = codec else {
        return Ok(Vec::new());
    };

    let mut preferred_codecs = Vec::new();
    for raw_codec in codec.split(',') {
        let trimmed = raw_codec.trim();
        if trimmed.is_empty() {
            continue;
        }
        let parsed = AudioCodec::parse(trimmed).ok_or_else(|| {
            DeliveryError::bad_request(format!(
                "Unsupported codec: {}. Supported codecs: {:?}",
                trimmed,
                lyra_ffmpeg::SUPPORTED_CODECS
            ))
        })?;
        preferred_codecs.push(parsed);
    }

    Ok(preferred_codecs)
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
    preferred_codecs: &[AudioCodec],
) -> DeliveryError {
    DeliveryError::bad_request(format!(
        "Requested codecs [{}] are not compatible with format '{}'. Supported codecs: [{}]",
        codec_names(preferred_codecs),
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
                    lyra_ffmpeg::SUPPORTED_FORMATS
                ))
            })?;
            Some(parsed)
        }
        None => None,
    };
    let preferred_codecs = parse_preferred_codecs(codec)?;
    let copy_profiles = parse_copy_profiles(copy_profiles)?;
    Ok(ValidatedRequest {
        format,
        preferred_codecs,
        copy_profiles,
    })
}

fn resolve_output_format(
    requested_format: Option<AudioFormat>,
    preferred_codecs: &[AudioCodec],
    entry_format: Option<AudioFormat>,
    entry_path: &FsPath,
    allow_copy: bool,
) -> Result<AudioFormat, DeliveryError> {
    if let Some(fmt) = requested_format {
        return Ok(fmt);
    }

    if allow_copy
        && matches!(preferred_codecs.first(), Some(AudioCodec::Copy))
        && let Some(entry_format) = entry_format
    {
        return Ok(entry_format);
    }

    for codec in preferred_codecs {
        if matches!(codec, AudioCodec::Copy) {
            continue;
        }
        if let Some(fmt) = codec.preferred_format() {
            return Ok(fmt);
        }
    }

    entry_format.ok_or_else(|| {
        DeliveryError::bad_request(format!(
            "Track source has unsupported format: {}",
            entry_path.to_string_lossy()
        ))
    })
}

fn resolve_codec(
    preferred_codecs: &[AudioCodec],
    output_format: AudioFormat,
    entry_format: Option<AudioFormat>,
    allow_copy: bool,
) -> Result<AudioCodec, DeliveryError> {
    if !preferred_codecs.is_empty() {
        for codec in preferred_codecs {
            if matches!(codec, AudioCodec::Copy) {
                if allow_copy && Some(output_format) == entry_format {
                    return Ok(AudioCodec::Copy);
                }
                continue;
            }
            if output_format.supports_codec(*codec) {
                return Ok(*codec);
            }
        }

        return Err(incompatible_codecs_error(output_format, preferred_codecs));
    }

    if allow_copy && Some(output_format) == entry_format {
        return Ok(AudioCodec::Copy);
    }

    Ok(output_format.default_codec())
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
        let rates = lyra_ffmpeg::SUPPORTED_SAMPLE_RATES_HZ;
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
                encoded_sample_rate(output_codec, source.sample_rate_hz.unwrap_or(hz), Some(hz))?;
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

/// The sample rate `codec`'s encoder produces from audio at `source_hz`, capped at `cap_hz`.
fn encoded_sample_rate(
    codec: AudioCodec,
    source_hz: u32,
    cap_hz: Option<u32>,
) -> Result<u32, DeliveryError> {
    codec
        .encoded_sample_rate_hz(source_hz, cap_hz)
        .map_err(|error| DeliveryError::Internal(error.into()))
}

/// The sample rate an encode with `codec` delivers, under a cap of `cap_hz`, of a source at
/// `source_hz`, when known.
pub(crate) fn delivered_sample_rate(
    codec: AudioCodec,
    cap_hz: Option<u32>,
    source_hz: Option<u32>,
) -> Result<Option<u32>, DeliveryError> {
    Ok(match (cap_hz, source_hz) {
        (Some(cap), source_hz) => Some(encoded_sample_rate(
            codec,
            source_hz.unwrap_or(cap),
            Some(cap),
        )?),
        (None, Some(source_hz)) => Some(encoded_sample_rate(codec, source_hz, None)?),
        (None, None) => codec.native_sample_rate_hz(),
    })
}

/// Which endpoint a decision is being resolved for. Decides both whether the
/// output container has to be streamable and which content type is delivered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeliveryTarget {
    Stream,
    Download,
}

impl DeliveryTarget {
    pub(crate) fn is_streaming(self) -> bool {
        matches!(self, Self::Stream)
    }

    fn content_type(self, output_format: AudioFormat) -> &'static str {
        output_format.mime_type(self.is_streaming())
    }
}

/// The rate-control directive handed to the encoder. Exactly one of these
/// applies, so a bitrate is never recorded for an output that carries none.
///
/// `TargetBitrate` names the directive, not the outcome: it sets a target
/// bitrate and nothing else, so an encoder that is variable-bitrate by default
/// (libopus, for one) stays variable. It is not a claim of constant bitrate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum RateControl {
    TargetBitrate { bitrate_kbps: u32 },
    Abr { bitrate_kbps: u32 },
    Quality(i32),
}

impl RateControl {
    /// The target bitrate and VBR quality a description reports for `rate_control`.
    pub(crate) fn described(rate_control: Option<Self>) -> (Option<u32>, Option<i32>) {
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
            Self::Quality(quality) => output.audio_global_quality(quality),
            Self::Abr { bitrate_kbps } => output.audio_abr_bitrate_kbps(bitrate_kbps),
            Self::TargetBitrate { bitrate_kbps } => output.audio_bitrate_kbps(bitrate_kbps),
        }
    }
}

/// Encoder settings as they are actually handed to ffmpeg, after the lossy
/// rate-control defaults and the VBR gate have been applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
    fn resolve(codec: AudioCodec, policy: &TranscodePolicy) -> Self {
        let rate_controlled = !matches!(codec, AudioCodec::Copy) && !codec.is_lossless();
        let rate_control = rate_controlled.then(|| {
            RateControl::resolve(
                codec,
                encoder_bitrate_kbps(policy.encoder_bitrate_bps),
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
    pub(crate) output_format: AudioFormat,
    pub(crate) codec: AudioCodec,
    pub(crate) content_type: &'static str,
    /// The source file can be served verbatim; no ffmpeg run is needed.
    pub(crate) direct_passthrough: bool,
    pub(crate) encoder: EncoderSettings,
    /// The sample rate of the delivered audio, when known: the encoder's rate for an encode.
    pub(crate) sample_rate_hz: Option<u32>,
    /// Empty exactly when `direct_passthrough` is set.
    pub(crate) reasons: TranscodeReasons,
}

impl DeliveryDecision {
    /// The source file streams in any container; only an encoded output depends on the muxer.
    pub(crate) fn is_streamable(&self) -> bool {
        self.direct_passthrough || self.output_format.supports_streaming()
    }

    pub(crate) fn configure_output(&self, output: Output) -> Output {
        let mut output = output.audio_format(self.output_format).codec(self.codec);
        if let Some(rate_control) = self.encoder.rate_control {
            output = rate_control.apply(output);
        }
        if let Some(hz) = self.encoder.sample_rate_hz {
            output = output.sample_rate_hz(hz);
        }
        if let Some(ch) = self.encoder.channels {
            output = output.channels(ch);
        }
        if let Some(bits) = self.encoder.bit_depth {
            output = output.bit_depth(bits);
        }
        output
    }
}

/// What a delivery decision serves, in the shape the API and plugins report it.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct DeliveryDescription {
    /// `false` when the source file is served as it is.
    pub(crate) transcode: bool,
    /// Why the source is re-encoded: `container`, `codec`, `bitrate`, `sample_rate`,
    /// `channels`, `bit_depth`, or `range` (a CUE segment or a start offset). Empty for the
    /// source file.
    pub(crate) reasons: Vec<&'static str>,
    /// The delivered file format, as the `format` request option names it.
    pub(crate) container: &'static str,
    /// The delivered audio codec, as FFmpeg names it; the source's codec when it is served as it
    /// is, and absent when that is unknown.
    pub(crate) codec: Option<&'static str>,
    pub(crate) content_type: &'static str,
    /// A lossy encode's target bitrate, or the source's bitrate when it is served as it is; absent
    /// for a lossless encode and for quality-based VBR.
    pub(crate) bitrate_bps: Option<u32>,
    /// The encoder's VBR quality, when it encodes by quality rather than bitrate.
    pub(crate) vbr_quality: Option<i32>,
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

/// The source's own format and codec, when the transcoder can encode that codec into that format.
/// A source that copying would have sent as it is, were it not trimmed, is re-encoded in them.
fn source_encoding(source: &ValidatedTrackSource) -> Option<(AudioFormat, AudioCodec)> {
    let format = source.entry_format?;
    let codec = source.source_codec?;
    (codec.ffmpeg_encoder().is_some() && format.supports_codec(codec)).then_some((format, codec))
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

/// The encode of `source` in its lossy own codec, `codec`, under `policy`, as a probe of its encoder
/// sees it. `None` when the source's sample rate or channel count is unknown, or it has more than
/// two channels, whose layout a probe can't know: the encode then isn't probed, and isn't used.
pub(crate) fn own_encode(
    codec: AudioCodec,
    policy: &TranscodePolicy,
    source: &ValidatedTrackSource,
) -> Result<Option<OwnEncode>, DeliveryError> {
    let (Some(source_hz), Some(channels @ 1..=2)) =
        (source.format.sample_rate_hz, policy.encoder_channels)
    else {
        return Ok(None);
    };
    Ok(Some(OwnEncode {
        codec,
        sample_rate_hz: encoded_sample_rate(codec, source_hz, policy.sample_rate_hz)?,
        channels,
        rate_control: EncoderSettings::resolve(codec, policy).rate_control,
    }))
}

/// The encodes of `source` in its own codec that a delivery of it may use, for each way of
/// preferring VBR: a trimmed lossy source's, which only a probe of the encoder can tell it takes.
pub(crate) fn own_encodes(source: &ValidatedTrackSource) -> Result<Vec<OwnEncode>, DeliveryError> {
    let Some(codec) = source
        .source_codec
        .filter(|codec| source.is_trimmed() && !codec.is_lossless())
    else {
        return Ok(Vec::new());
    };
    let mut encodes = Vec::new();
    for prefer_vbr in [false, true] {
        let knobs = TranscodeKnobs {
            prefer_vbr: Some(prefer_vbr),
            ..TranscodeKnobs::default()
        };
        let policy = source_codec_policy(knobs, codec, source)?;
        if let Some(encode) = own_encode(codec, &policy, source)?
            && !encodes.contains(&encode)
        {
            encodes.push(encode);
        }
    }
    Ok(encodes)
}

/// The kilobits per second an encoder targets for `bitrate_bps`, rounded up, or the default
/// without one.
fn encoder_bitrate_kbps(bitrate_bps: Option<u32>) -> u32 {
    bitrate_bps
        .map(|bps| bps.saturating_add(999) / 1000)
        .filter(|kbps| *kbps > 0)
        .unwrap_or(DEFAULT_LOSSY_BITRATE_KBPS)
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
/// name next, where they name one. A trimmed source is never copied, nor is one the knobs reshape
/// as either `fallback` or the source's codec would encode it. The source's codec then re-encodes
/// it only when that encode changes nothing but trimming or a bit depth cap asks for, and, for a
/// lossy codec, a probe found its encoder takes the source's audio. Streams and HLS both decide by
/// it.
pub(crate) fn choose_source_audio(
    knobs: TranscodeKnobs,
    source: &ValidatedTrackSource,
    own_codec: Option<AudioCodec>,
    fallback: Option<AudioCodec>,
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
    if !(source.is_trimmed() || reshaping || reducing_depth) {
        return Ok(SourceAudioChoice::Copy);
    }
    let Some((codec, mut policy)) = own else {
        return Ok(SourceAudioChoice::Convert);
    };
    if !codec.is_lossless() {
        let Some(probe) = own_encode(codec, &policy, source)?
            .and_then(|encode| source.own_encodes.probe(&encode))
        else {
            return Ok(SourceAudioChoice::Convert);
        };
        // An encoder that lowers a target it can't use, as FFmpeg's AAC encoder does for low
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
/// When the preferences pick `copy` of the source in its own format, [`choose_source_audio`]
/// decides whether it is sent as it is, re-encoded in its own format and codec, or converted
/// with the codec `copy` falls back to, resolved only then. Otherwise the preferences' codec
/// encodes it.
pub(crate) fn resolve_delivery(
    validated: &ValidatedRequest,
    source: &ValidatedTrackSource,
    knobs: TranscodeKnobs,
    target: DeliveryTarget,
) -> Result<DeliveryDecision, DeliveryError> {
    let allow_copy = validated.allows_copy_of(source);
    let copy_only = !validated.preferred_codecs.is_empty()
        && validated
            .preferred_codecs
            .iter()
            .all(|codec| matches!(codec, AudioCodec::Copy));
    if !allow_copy && copy_only {
        return Err(DeliveryError::bad_request(
            "The source is not in copy_profiles, and codec names no codec to convert it to",
        ));
    }

    let copy_output_format = resolve_output_format(
        validated.format,
        &validated.preferred_codecs,
        source.entry_format,
        &source.full_path,
        allow_copy,
    )?;
    let copy_codec = resolve_codec(
        &validated.preferred_codecs,
        copy_output_format,
        source.entry_format,
        allow_copy,
    )?;
    if matches!(copy_codec, AudioCodec::Copy) && !allow_copy {
        return Err(DeliveryError::bad_request(format!(
            "Format '{}' only copies its source, and the source is not in copy_profiles",
            copy_output_format.extension()
        )));
    }

    let copies_source =
        matches!(copy_codec, AudioCodec::Copy) && source.entry_format == Some(copy_output_format);
    let (output_format, codec, policy) = if copies_source {
        let fallback = resolve_output_format(
            validated.format,
            &validated.preferred_codecs,
            source.entry_format,
            &source.full_path,
            false,
        )
        .and_then(|format| {
            let codec = resolve_codec(
                &validated.preferred_codecs,
                format,
                source.entry_format,
                false,
            )?;
            Ok((format, codec))
        });
        let own = source_encoding(source);
        let choice = choose_source_audio(
            knobs,
            source,
            own.map(|(_, codec)| codec),
            fallback.as_ref().ok().map(|(_, codec)| *codec),
        )?;
        match choice {
            SourceAudioChoice::Copy => (
                copy_output_format,
                AudioCodec::Copy,
                TranscodePolicy::default(),
            ),
            SourceAudioChoice::OwnCodec(codec, policy) => {
                let format = own.map_or(copy_output_format, |(format, _)| format);
                (format, codec, policy)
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
                    format,
                    codec,
                    apply_transcode_policy(knobs, codec, source.into())?,
                )
            }
        }
    } else if matches!(copy_codec, AudioCodec::Copy) && source.is_trimmed() {
        return Err(DeliveryError::bad_request(format!(
            "Format '{}' only copies its source, which can't be cut sample-accurately for a CUE \
             segment or a start offset",
            copy_output_format.extension()
        )));
    } else {
        (
            copy_output_format,
            copy_codec,
            apply_transcode_policy(knobs, copy_codec, source.into())?,
        )
    };
    let trimmed = source.is_trimmed();
    let codec = knobs
        .bit_depth
        .map_or(codec, |bits| codec.capped_to_bit_depth(bits));

    let direct_passthrough =
        matches!(codec, AudioCodec::Copy) && source.entry_format == Some(output_format);

    let reasons = if direct_passthrough {
        TranscodeReasons::default()
    } else {
        let container = source.entry_format != Some(output_format);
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
    let sample_rate_hz = if direct_passthrough {
        source.format.sample_rate_hz
    } else {
        delivered_sample_rate(codec, encoder.sample_rate_hz, source.format.sample_rate_hz)?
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
    if target.is_streaming() && !decision.is_streamable() {
        let streamable = supported_formats()
            .filter(AudioFormat::supports_streaming)
            .map(|format| format.as_str())
            .collect::<Vec<_>>();
        return Err(DeliveryError::bad_request(format!(
            "Format '{}' does not support streaming. Use /api/download or choose a streamable format ({}).",
            output_format.extension(),
            streamable.join(", ")
        )));
    }

    Ok(decision)
}

#[cfg(test)]
mod tests {
    use super::{
        DEFAULT_LOSSY_BITRATE_KBPS,
        DeliveryDecision,
        DeliveryTarget,
        EncoderSettings,
        RateControl,
        SourceAudio,
        TranscodeKnobs,
        TranscodePolicy,
        apply_transcode_policy,
        encoder_bitrate_kbps,
        resolve_codec,
        resolve_delivery,
        resolve_output_format,
        source_codec_policy,
        validate_request,
    };
    use crate::services::delivery::{
        DeliveryError,
        ValidatedTrackSource,
        probe::probe_own_encodes_now,
    };
    use lyra_db::track_sources::{
        SourceCodec,
        SourceContainer,
    };
    use lyra_ffmpeg::{
        AudioCodec,
        AudioFormat,
        Output,
    };
    use std::path::{
        Path,
        PathBuf,
    };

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
            output_format: format,
            codec,
            content_type: DeliveryTarget::Stream.content_type(format),
            direct_passthrough: false,
            encoder: EncoderSettings::resolve(codec, policy),
            sample_rate_hz: None,
            reasons: Default::default(),
        }
        .configure_output(Output::with_callback(|_| 0))
    }

    fn flac_source(start_ms: Option<u64>, end_ms: Option<u64>) -> ValidatedTrackSource {
        ValidatedTrackSource {
            source_id: agdb::DbId(2),
            source_public_id: "source-pub-2".to_string(),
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
            own_encodes: Default::default(),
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
    fn configure_output_rounds_bitrate_upward_to_the_nearest_kbps() {
        let output = configure(
            AudioFormat::Mp3,
            AudioCodec::Mp3,
            &policy_passthrough(Some(127_500), None, None),
        );
        assert_eq!(output.configured_audio_bitrate_kbps(), Some(128));
    }

    #[test]
    fn configure_output_uses_vbr_when_preferred() {
        let output = configure(
            AudioFormat::Mp3,
            AudioCodec::Mp3,
            &TranscodePolicy {
                bitrate_bps: Some(192_000),
                encoder_bitrate_bps: Some(192_000),
                sample_rate_hz: None,
                channels: Some(2),
                encoder_channels: None,
                bit_depth: None,
                encoder_bit_depth: None,
                prefer_vbr: true,
            },
        );
        assert_eq!(output.configured_audio_global_quality(), Some(2));
        assert_eq!(output.configured_audio_bitrate_kbps(), None);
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
            Some(RateControl::Quality(2)),
            "the 192 kbps default must drive the VBR gate when no bitrate is requested, and the quality-mode result must not also carry a bitrate the encoder never receives"
        );

        let output = configure(AudioFormat::Mp3, AudioCodec::Mp3, &policy);
        assert_eq!(output.configured_audio_global_quality(), Some(2));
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
        assert_eq!(output.configured_audio_global_quality(), None);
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
        assert_eq!(output.configured_audio_global_quality(), None);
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
        assert_eq!(output.configured_audio_global_quality(), None);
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
        assert_eq!(output.configured_audio_global_quality(), None);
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
        let (min, max) = lyra_ffmpeg::SUPPORTED_SAMPLE_RATES_HZ.into_inner();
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
    fn policy_drops_bitrate_cap_for_lossless_codec() {
        let policy = apply_transcode_policy(
            knobs(Some(96_000), None, None),
            AudioCodec::Flac,
            SourceAudio::default(),
        )
        .expect("lossless codec ignores bitrate cap");
        assert_eq!(
            policy.bitrate_bps, None,
            "flac output must drop the bitrate cap entirely rather than advertise a cap it cannot honor"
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
    fn policy_passes_matching_opus_sample_rate_through() {
        let policy = apply_transcode_policy(
            knobs(None, Some(48_000), None),
            AudioCodec::Opus,
            SourceAudio {
                sample_rate_hz: Some(96_000),
                ..SourceAudio::default()
            },
        )
        .expect("48kHz request for opus should pass through");
        assert_eq!(policy.sample_rate_hz, Some(48_000));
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
    fn policy_drops_bitrate_cap_above_source_bitrate() {
        let policy = apply_transcode_policy(
            knobs(Some(320_000), None, None),
            AudioCodec::Mp3,
            SourceAudio {
                bitrate_bps: Some(128_000),
                ..SourceAudio::default()
            },
        )
        .expect("cap above source should not inflate quality");
        assert_eq!(
            policy.bitrate_bps, None,
            "a 320 kbps cap on a 128 kbps source should drop to no cap so we don't upsample quality"
        );
    }

    #[test]
    fn policy_drops_bitrate_cap_equal_to_source_bitrate() {
        let policy = apply_transcode_policy(
            knobs(Some(128_000), None, None),
            AudioCodec::Mp3,
            SourceAudio {
                bitrate_bps: Some(128_000),
                ..SourceAudio::default()
            },
        )
        .expect("a cap equal to the source asks for no change");
        assert_eq!(
            policy.bitrate_bps, None,
            "an exactly-equal cap changes nothing, so it must not survive to force a re-encode"
        );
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
                    bitrate_kbps: DEFAULT_LOSSY_BITRATE_KBPS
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
    fn policy_preserves_untouched_knobs_for_lossy_passthrough_values() {
        let policy = apply_transcode_policy(
            knobs(Some(128_000), Some(44_100), Some(2)),
            AudioCodec::Mp3,
            SourceAudio {
                bitrate_bps: Some(320_000),
                sample_rate_hz: Some(96_000),
                channels: Some(6),
                bit_depth: None,
                lossy: true,
            },
        )
        .expect("in-range lossy values should pass through");
        assert_eq!(policy.bitrate_bps, Some(128_000));
        assert_eq!(policy.sample_rate_hz, Some(44_100));
        assert_eq!(policy.channels, Some(2));
    }

    #[test]
    fn validate_request_parses_ordered_codec_preferences() {
        let validated = validate_request(
            Some("webm".to_string()),
            Some("copy, opus,vorbis".to_string()),
            None,
        )
        .expect("ordered codec preferences should parse");
        assert_eq!(validated.format, Some(AudioFormat::Webm));
        assert_eq!(
            validated.preferred_codecs,
            vec![AudioCodec::Copy, AudioCodec::Opus, AudioCodec::Vorbis]
        );
    }

    #[test]
    fn resolve_output_format_uses_next_preference_when_copy_is_disallowed() {
        let entry_path = Path::new("track.flac");
        let preferred_codecs = vec![AudioCodec::Copy, AudioCodec::Opus];
        assert_eq!(
            resolve_output_format(
                None,
                &preferred_codecs,
                Some(AudioFormat::Flac),
                entry_path,
                true
            )
            .expect("copy-allowed output format"),
            AudioFormat::Flac
        );
        assert_eq!(
            resolve_output_format(
                None,
                &preferred_codecs,
                Some(AudioFormat::Flac),
                entry_path,
                false
            )
            .expect("copy-disallowed output format"),
            AudioFormat::Opus
        );
    }

    #[test]
    fn resolve_codec_matches_first_compatible_codec_for_requested_format() {
        let preferred_codecs = vec![AudioCodec::Opus, AudioCodec::Flac];
        let codec = resolve_codec(
            &preferred_codecs,
            AudioFormat::Ogg,
            Some(AudioFormat::Flac),
            true,
        )
        .expect("first compatible codec should be selected");
        assert_eq!(codec, AudioCodec::Opus);
    }

    #[test]
    fn resolve_codec_accepts_24_bit_pcm_for_wav() {
        let preferred_codecs = vec![AudioCodec::PcmS24Le];
        let codec = resolve_codec(
            &preferred_codecs,
            AudioFormat::Wav,
            Some(AudioFormat::Flac),
            true,
        )
        .expect("24-bit PCM should be valid for wav");
        assert_eq!(codec, AudioCodec::PcmS24Le);
    }

    #[test]
    fn resolve_codec_rejects_incompatible_requested_codec_list() {
        let err = resolve_codec(
            &[AudioCodec::Copy],
            AudioFormat::Mp3,
            Some(AudioFormat::Flac),
            false,
        )
        .expect_err("copy cannot satisfy an explicit mp3 transcode request");
        assert!(matches!(err, DeliveryError::BadRequest(_)), "{err:?}");
    }

    #[test]
    fn resolve_codec_prefers_copy_for_matching_mp3_source_before_transcoding() {
        let codec = resolve_codec(
            &[AudioCodec::Copy, AudioCodec::Mp3],
            AudioFormat::Mp3,
            Some(AudioFormat::Mp3),
            true,
        )
        .expect("mp3 source should preserve copy before mp3 transcode");
        assert_eq!(codec, AudioCodec::Copy);
    }

    #[test]
    fn resolve_codec_falls_back_to_mp3_transcode_when_source_is_not_mp3() {
        let codec = resolve_codec(
            &[AudioCodec::Copy, AudioCodec::Mp3],
            AudioFormat::Mp3,
            Some(AudioFormat::Flac),
            true,
        )
        .expect("non-mp3 source should fall back to mp3 transcode");
        assert_eq!(codec, AudioCodec::Mp3);
    }

    #[test]
    fn resolve_delivery_reports_direct_passthrough_for_untouched_source() {
        let source = flac_source(None, None);
        let validated = validate_request(None, None, None).expect("empty request parses");
        let decision = resolve_delivery(
            &validated,
            &source,
            TranscodeKnobs::default(),
            DeliveryTarget::Stream,
        )
        .expect("flac source streams as-is");

        assert!(decision.direct_passthrough);
        assert_eq!(decision.output_format, AudioFormat::Flac);
        assert_eq!(decision.codec, AudioCodec::Copy);
        assert_eq!(decision.encoder.rate_control, None);
        assert_eq!(decision.content_type, "audio/flac");
    }

    #[test]
    fn resolve_delivery_drops_passthrough_when_a_knob_forces_transcoding() {
        let source = flac_source(None, None);
        let validated = validate_request(None, None, None).expect("empty request parses");
        let decision = resolve_delivery(
            &validated,
            &source,
            TranscodeKnobs {
                sample_rate_hz: Some(48_000),
                ..TranscodeKnobs::default()
            },
            DeliveryTarget::Download,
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
    fn resolve_delivery_drops_passthrough_for_cue_ranges() {
        let source = flac_source(Some(10_000), Some(30_000));
        let validated = validate_request(None, None, None).expect("empty request parses");
        let decision = resolve_delivery(
            &validated,
            &source,
            TranscodeKnobs::default(),
            DeliveryTarget::Download,
        )
        .expect("cue-derived ranges must be re-encoded");

        assert!(!decision.direct_passthrough);
        assert_eq!(decision.codec, AudioCodec::Flac);
    }

    #[test]
    fn resolve_delivery_rejects_a_non_streamable_final_format() {
        let source = flac_source(None, None);
        // This is otherwise a valid remux decision; only the stream target cannot carry it.
        let validated = validate_request(Some("caf".to_string()), None, None).expect("caf parses");

        let err = resolve_delivery(
            &validated,
            &source,
            TranscodeKnobs::default(),
            DeliveryTarget::Stream,
        )
        .expect_err("caf cannot be streamed");
        assert_eq!(
            bad_request_message(err),
            "Format 'caf' does not support streaming. \
             Use /api/download or choose a streamable format \
             (mp3, flac, wav, ogg, webm, aac, m4a, opus, aiff, alac, wma)."
        );

        resolve_delivery(
            &validated,
            &source,
            TranscodeKnobs::default(),
            DeliveryTarget::Download,
        )
        .expect("the same request is fine for download");
    }

    #[test]
    fn resolve_delivery_streams_an_unchanged_source_in_any_container() {
        let mut m4a = flac_source(None, None);
        m4a.entry_format = Some(AudioFormat::M4a);
        m4a.source_codec = Some(AudioCodec::Alac);
        let validated = validate_request(None, None, None).expect("empty request parses");

        let decision = resolve_delivery(
            &validated,
            &m4a,
            TranscodeKnobs::default(),
            DeliveryTarget::Stream,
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
        resolve_delivery(
            &validated,
            source,
            TranscodeKnobs::default(),
            DeliveryTarget::Stream,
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
        assert_eq!(decision.output_format, AudioFormat::M4a);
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

    #[test]
    fn resolve_delivery_converts_to_the_preferred_codec_when_the_pair_is_not_listed() {
        let mut ogg_opus = flac_source(None, None);
        ogg_opus.entry_format = Some(AudioFormat::Opus);
        ogg_opus.source_codec = Some(AudioCodec::Opus);
        ogg_opus.format.container = Some(SourceContainer::Ogg);
        ogg_opus.format.codec = Some(SourceCodec::Opus);

        let listed = stream_with_copy_profiles(&ogg_opus, Some("copy,aac"), "ogg/opus")
            .expect("a listed ogg opus resolves");
        assert!(listed.direct_passthrough);

        let unlisted = stream_with_copy_profiles(&ogg_opus, Some("copy,aac"), "m4a/opus")
            .expect("an unlisted ogg opus resolves");
        assert!(!unlisted.direct_passthrough);
        assert_eq!(unlisted.output_format, AudioFormat::M4a);
        assert_eq!(unlisted.codec, AudioCodec::Aac);
    }

    #[test]
    fn resolve_delivery_reencodes_a_trimmed_source_in_its_own_codec() {
        let mut flac = flac_source(Some(1_000), None);
        flac.format.container = Some(SourceContainer::Flac);
        flac.format.codec = Some(SourceCodec::Flac);

        let decision = stream_with_copy_profiles(&flac, Some("copy,opus"), "flac/flac")
            .expect("a trimmed flac resolves");
        assert!(!decision.direct_passthrough);
        assert_eq!(decision.output_format, AudioFormat::Flac);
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
        let source = probe_own_encodes_now(source.clone());
        resolve_delivery(&validated, &source, knobs, DeliveryTarget::Stream)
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
            assert_eq!(decision.output_format, AudioFormat::Mp3, "{codec:?}");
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
        assert_eq!(decision.output_format, AudioFormat::Ogg);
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

        // libvorbis takes no more than about 42 kbps at 8 kHz mono, so the default can't be
        // encoded in the source's own codec.
        let unknown = stream_with(
            &vorbis_source(8_000, 1, None),
            Some("copy,opus"),
            TranscodeKnobs::default(),
        );
        assert_eq!(unknown.output_format, AudioFormat::Opus);
        assert_eq!(unknown.codec, AudioCodec::Opus);

        let validated = validate_request(None, Some("copy".to_string()), None).expect("parses");
        let err = resolve_delivery(
            &validated,
            &vorbis_source(8_000, 1, None),
            TranscodeKnobs::default(),
            DeliveryTarget::Stream,
        )
        .expect_err("nothing else to convert to");
        assert_eq!(
            bad_request_message(err),
            "The source can't be sent as it is, and codec names no codec to convert it to"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "requires FFmpeg C APIs")]
    fn trimmed_low_rate_vorbis_encodes_as_resolved() {
        let dir = tempfile::tempdir().expect("tempdir");
        let input = dir.path().join("low.ogg");
        lyra_ffmpeg::FfmpegContext::builder()
            .input(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/assets/metadata/integration_track.flac"
            ))
            .output(
                Output::new(&input)
                    .audio_format(AudioFormat::Ogg)
                    .codec(AudioCodec::Vorbis)
                    .sample_rate_hz(8_000)
                    .channels(1)
                    .audio_bitrate_kbps(24),
            )
            .build()
            .expect("the fixture encode builds")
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
            lyra_ffmpeg::FfmpegContext::builder()
                .input(input.to_string_lossy())
                .start_ms(source.start_ms)
                .end_ms(source.end_ms)
                .output(decision.configure_output(Output::new(&output)))
                .build()
                .expect("the encode builds")
                .start()
                .expect("the encode starts")
                .wait()
                .unwrap_or_else(|err| {
                    panic!("{bitrate_bps:?}: {:?} failed: {err}", decision.codec)
                });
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
        assert_eq!(capped.output_format, AudioFormat::Flac);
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
        assert_eq!(decision.output_format, AudioFormat::M4a);
        assert_eq!(decision.codec, AudioCodec::Aac);
        assert_eq!(
            decision.encoder.rate_control,
            Some(RateControl::TargetBitrate {
                bitrate_kbps: DEFAULT_LOSSY_BITRATE_KBPS
            })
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
            Some(RateControl::Quality(2))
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
            let err = resolve_delivery(
                &validated,
                &probe_own_encodes_now(mp3_source(start_ms, Some(320_000))),
                resample,
                DeliveryTarget::Stream,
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
    fn resolve_delivery_converts_a_trimmed_source_of_a_layout_no_probe_knows() {
        let mut quad = vorbis_source(48_000, 4, Some(256_000));
        quad.entry_format = Some(AudioFormat::Opus);
        quad.source_codec = Some(AudioCodec::Opus);
        quad.format.codec = Some(SourceCodec::Opus);

        let decision = stream_with(&quad, Some("copy,aac"), TranscodeKnobs::default());
        assert_eq!(decision.codec, AudioCodec::Aac);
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
    fn resolve_delivery_takes_no_own_lossy_codec_for_an_unprobed_source() {
        let validated =
            validate_request(None, Some("copy,opus".to_string()), None).expect("parses");
        let decision = resolve_delivery(
            &validated,
            &mp3_source(Some(1_000), Some(320_000)),
            TranscodeKnobs::default(),
            DeliveryTarget::Stream,
        )
        .expect("the request resolves");
        assert_eq!(decision.codec, AudioCodec::Opus);
    }

    #[test]
    fn resolve_delivery_judges_vbr_in_the_kilobits_the_encoder_takes() {
        let vbr = TranscodeKnobs {
            prefer_vbr: Some(true),
            ..TranscodeKnobs::default()
        };
        for (bitrate_bps, rate_control) in [
            (244_000, RateControl::Quality(0)),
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
                    encoder_bitrate_kbps(policy.encoder_bitrate_bps),
                    policy.encoder_channels,
                    true,
                ),
                rate_control,
                "{bitrate_bps}"
            );
        }
    }

    #[test]
    fn resolve_delivery_refuses_to_remux_a_trimmed_source() {
        let mut wav = flac_source(None, None);
        wav.entry_format = Some(AudioFormat::Wav);
        wav.source_codec = Some(AudioCodec::PcmS16Le);
        let validated = validate_request(Some("caf".to_string()), None, None).expect("parses");

        let whole = resolve_delivery(
            &validated,
            &wav,
            TranscodeKnobs::default(),
            DeliveryTarget::Download,
        )
        .expect("a whole wav remuxes");
        assert_eq!(whole.codec, AudioCodec::Copy);
        assert!(!whole.direct_passthrough);

        let trimmed = crate::services::delivery::apply_request_start_offset(wav, Some(1_001))
            .expect("the offset applies");
        let err = resolve_delivery(
            &validated,
            &trimmed,
            TranscodeKnobs::default(),
            DeliveryTarget::Download,
        )
        .expect_err("caf only copies");
        assert_eq!(
            bad_request_message(err),
            "Format 'caf' only copies its source, which can't be cut sample-accurately for a CUE \
             segment or a start offset"
        );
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
            let decision = resolve_delivery(&validated, &adts, TranscodeKnobs::default(), target)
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
            resolve_delivery(
                &validated,
                &probe_own_encodes_now(source.clone()),
                TranscodeKnobs::default(),
                DeliveryTarget::Stream,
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
        let flac = resolve_delivery(
            &flac,
            &flac_source(None, None),
            TranscodeKnobs {
                bitrate_bps: Some(128_000),
                ..TranscodeKnobs::default()
            },
            DeliveryTarget::Stream,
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
                bitrate_kbps: DEFAULT_LOSSY_BITRATE_KBPS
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
                bitrate_kbps: DEFAULT_LOSSY_BITRATE_KBPS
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
                bitrate_kbps: DEFAULT_LOSSY_BITRATE_KBPS
            })
        );
    }

    #[test]
    fn resolve_delivery_copies_an_untrimmed_lossy_source() {
        let decision = stream_with(
            &mp3_source(None, Some(320_000)),
            None,
            TranscodeKnobs::default(),
        );
        assert!(decision.direct_passthrough);
        assert_eq!(decision.codec, AudioCodec::Copy);
    }

    #[test]
    fn resolve_delivery_follows_the_preferences_when_a_knob_rules_out_copy() {
        let validated =
            validate_request(None, Some("copy,opus".to_string()), None).expect("parses");
        let decision = resolve_delivery(
            &validated,
            &flac_source(Some(1_000), None),
            TranscodeKnobs {
                channels: Some(1),
                ..TranscodeKnobs::default()
            },
            DeliveryTarget::Stream,
        )
        .expect("a downmixed trimmed flac resolves");
        assert_eq!(decision.output_format, AudioFormat::Opus);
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

    #[test]
    fn resolve_delivery_copies_nothing_for_an_empty_copy_profile_list() {
        let decision =
            stream_with_copy_profiles(&m4a_source(Some(SourceCodec::Aac)), Some("copy,aac"), "")
                .expect("an aac m4a resolves");
        assert!(!decision.direct_passthrough);
        assert_eq!(decision.codec, AudioCodec::Aac);
    }

    #[test]
    fn resolve_delivery_rejects_caf_when_the_pair_is_not_listed() {
        let validated =
            validate_request(Some("caf".to_string()), None, Some("m4a/aac".to_string()))
                .expect("the request parses");
        let err = resolve_delivery(
            &validated,
            &m4a_source(Some(SourceCodec::Alac)),
            TranscodeKnobs::default(),
            DeliveryTarget::Download,
        )
        .expect_err("caf only copies");
        assert_eq!(
            bad_request_message(err),
            "Format 'caf' only copies its source, and the source is not in copy_profiles"
        );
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

        let decision = resolve_delivery(&validated, &mp3, downmix, DeliveryTarget::Stream)
            .expect("m4a streams as fragmented mp4");
        assert!(!decision.direct_passthrough);
        assert_eq!(decision.output_format, AudioFormat::M4a);
        assert_eq!(decision.codec, AudioCodec::Aac);
    }

    #[test]
    fn resolve_delivery_clamps_wma_source_bitrate_to_the_opus_channel_limit() {
        let mut source = flac_source(None, None);
        source.entry_format = Some(AudioFormat::Wma);
        source.source_codec = Some(AudioCodec::Wma);
        source.format.bitrate_bps = Some(768_000);
        source.format.channel_count = Some(2);
        let validated =
            validate_request(None, Some("opus".to_string()), None).expect("opus parses");

        let decision = resolve_delivery(
            &validated,
            &source,
            TranscodeKnobs {
                bitrate_bps: Some(900_000),
                channels: Some(1),
                ..TranscodeKnobs::default()
            },
            DeliveryTarget::Download,
        )
        .expect("the WMA source can be transcoded to Opus");

        assert_eq!(decision.output_format, AudioFormat::Opus);
        assert_eq!(decision.codec, AudioCodec::Opus);
        assert_eq!(decision.encoder.channels, Some(1));
        assert_eq!(
            decision.encoder.rate_control,
            Some(RateControl::TargetBitrate { bitrate_kbps: 256 })
        );
    }

    #[test]
    fn resolve_delivery_reports_effective_lossy_encoder_settings() {
        let source = flac_source(None, None);
        let validated =
            validate_request(Some("mp3".to_string()), None, None).expect("mp3 request parses");
        let decision = resolve_delivery(
            &validated,
            &source,
            TranscodeKnobs {
                prefer_vbr: Some(true),
                ..TranscodeKnobs::default()
            },
            DeliveryTarget::Stream,
        )
        .expect("mp3 transcode resolves");

        assert_eq!(decision.codec, AudioCodec::Mp3);
        assert_eq!(decision.encoder.rate_control, Some(RateControl::Quality(2)));
        assert_eq!(decision.content_type, "audio/mpeg");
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
        resolve_delivery(&validated, source, knobs, DeliveryTarget::Stream)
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
    fn resolve_delivery_describes_the_highest_encoder_rate_under_a_cap() {
        let source = flac_source(None, None);
        let decision = stream(
            &source,
            Some("mp3"),
            None,
            TranscodeKnobs {
                sample_rate_hz: Some(23_000),
                ..TranscodeKnobs::default()
            },
        )
        .expect("the mp3 resolves");
        assert_eq!(decision.describe(&source).sample_rate_hz, Some(22_050));

        let uncapped = stream(&source, Some("mp3"), None, TranscodeKnobs::default())
            .expect("the mp3 resolves");
        assert_eq!(uncapped.describe(&source).sample_rate_hz, Some(48_000));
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
        assert_eq!(decision.output_format, AudioFormat::Flac);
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

        assert_eq!(decision.output_format, AudioFormat::M4a);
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
        assert_eq!(own.output_format, AudioFormat::Wav);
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
                .configure_output(Output::with_callback(|_| 0))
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
}
