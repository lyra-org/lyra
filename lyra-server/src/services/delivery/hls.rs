// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_transcode::{
    AudioCodec,
    HlsSegmentType,
};

use super::{
    DeliveryError,
    TrackAccess,
    TranscodeKnobs,
    ValidatedTrackSource,
    apply_request_start_offset,
    apply_transcode_policy,
    decision::{
        EncoderSettings,
        RateControl,
        SourceAudioChoice,
        TranscodePolicy,
        choose_source_audio,
        delivered_sample_rate,
    },
    reject_unbound_options,
    source::hls_copy_fits,
    validate_and_get_track_source,
    validate_hls_codecs,
};
use crate::services::{
    auth::media_tokens::DeliveryOptions,
    hls::HlsError,
    hls::codec::{
        HlsCodecProfile,
        HlsOutputConfig,
    },
    playback_sources::SourceDescription,
};

#[derive(Clone, Debug, Default)]
pub(crate) struct HlsPlaylistOptions {
    pub(crate) codec: Option<String>,
    pub(crate) bitrate_bps: Option<u32>,
    pub(crate) sample_rate_hz: Option<u32>,
    pub(crate) channels: Option<u32>,
    pub(crate) bit_depth: Option<u32>,
    pub(crate) prefer_vbr: Option<bool>,
    pub(crate) start_offset_ms: Option<u64>,
}

impl HlsPlaylistOptions {
    /// The options a request through `access` is served with; see
    /// [`super::ServeTrackOptions::bound_to`].
    pub(crate) fn bound_to(self, access: &TrackAccess) -> Result<Self, DeliveryError> {
        let TrackAccess::MediaToken(token) = access else {
            return Ok(self);
        };
        reject_unbound_options(&DeliveryOptions {
            metadata: None,
            format: None,
            codec: self.codec,
            copy_profiles: None,
            bitrate_bps: self.bitrate_bps,
            sample_rate_hz: self.sample_rate_hz,
            channels: self.channels,
            bit_depth: self.bit_depth,
            prefer_vbr: self.prefer_vbr,
        })?;
        let options = token.options.clone();
        Ok(Self {
            codec: options.codec,
            bitrate_bps: options.bitrate_bps,
            sample_rate_hz: options.sample_rate_hz,
            channels: options.channels,
            bit_depth: options.bit_depth,
            prefer_vbr: options.prefer_vbr,
            start_offset_ms: self.start_offset_ms,
        })
    }
}

/// What a track's media playlist serves: the source it segments, for how long, and the output
/// its segments are encoded to.
pub(crate) struct HlsRendition {
    pub(crate) source: ValidatedTrackSource,
    pub(crate) duration_ms: u64,
    pub(crate) output: HlsOutputConfig,
}

/// The rendition a media playlist of `track_id` through `access` with `options` serves.
pub(crate) async fn resolve_hls(
    track_id: &str,
    access: &TrackAccess,
    options: HlsPlaylistOptions,
) -> Result<HlsRendition, DeliveryError> {
    let HlsPlaylistOptions {
        codec,
        bitrate_bps,
        sample_rate_hz,
        channels,
        bit_depth,
        prefer_vbr,
        start_offset_ms,
    } = options;
    let source = apply_request_start_offset(
        validate_and_get_track_source(track_id, access).await?,
        start_offset_ms,
    )?;
    let duration_ms = source.duration_ms().ok_or_else(|| {
        DeliveryError::service_unavailable("HLS requires a known positive source duration")
    })?;
    let preferred_codecs = validate_hls_codecs(codec)?;
    let knobs = TranscodeKnobs {
        bitrate_bps,
        sample_rate_hz,
        channels,
        bit_depth,
        prefer_vbr,
    };
    let output = resolve_hls_output(&source, &preferred_codecs, knobs).await?;
    Ok(HlsRendition {
        source,
        duration_ms,
        output,
    })
}

/// Where among HLS codec preferences the one taking a source in `source_codec` as it is sits:
/// `copy`, or the source's own codec, before any other codec HLS encodes. Without preferences,
/// HLS encodes AAC.
fn source_audio_preference(
    preferred_codecs: &[AudioCodec],
    source_codec: AudioCodec,
) -> Option<usize> {
    for (index, &codec) in preferred_codecs.iter().enumerate() {
        if matches!(codec, AudioCodec::Copy) || codec == source_codec {
            return Some(index);
        }
        if HlsCodecProfile::from_requested(Some(codec)).is_ok() {
            return None;
        }
    }
    None
}

/// The first of `preferred_codecs` that HLS encodes.
fn first_encoded(preferred_codecs: &[AudioCodec]) -> Option<HlsCodecProfile> {
    preferred_codecs
        .iter()
        .filter(|codec| !matches!(codec, AudioCodec::Copy))
        .find_map(|&codec| HlsCodecProfile::from_requested(Some(codec)).ok())
}

/// Whether HLS can deliver `source`: whether its audio can be decoded.
pub(crate) fn segmentable(source: &ValidatedTrackSource) -> bool {
    source.format.decodable()
}

/// Picks the HLS output for a request. When its preferences take the source's audio as it is,
/// [`choose_source_audio`] decides, as for a stream, whether the source is segmented untouched,
/// re-encoded in its own codec, or converted with the next codec they name; otherwise the first
/// codec they name that HLS encodes, or AAC, encodes it. The source is segmented untouched only
/// where its packets copy into the segments, which its file is read for only where they would be:
/// otherwise the copy is ruled out as it is for a trimmed source.
///
/// `POST /api/tracks/{id}/playback-url` calls this at mint time so an `hls_url`
/// is only handed out when the same question answers the same way at GET time.
pub(crate) async fn resolve_hls_output(
    source: &ValidatedTrackSource,
    preferred_codecs: &[AudioCodec],
    knobs: TranscodeKnobs,
) -> Result<HlsOutputConfig, DeliveryError> {
    let output = hls_output(source, preferred_codecs, knobs, true)?;
    if !output.profile.is_copy || hls_copy_fits(source, output.profile.segment_type).await? {
        return Ok(output);
    }
    hls_output(source, preferred_codecs, knobs, false)
}

/// The HLS output [`resolve_hls_output`] picks, where the source's packets `copy_fits` into its
/// segments.
fn hls_output(
    source: &ValidatedTrackSource,
    preferred_codecs: &[AudioCodec],
    knobs: TranscodeKnobs,
    copy_fits: bool,
) -> Result<HlsOutputConfig, DeliveryError> {
    if !segmentable(source) {
        return Err(DeliveryError::bad_request(
            "The source's audio can't be decoded, so it is only sent whole and HLS can't segment it",
        ));
    }
    let bad_request = |err: HlsError| DeliveryError::bad_request(err.to_string());
    let converted = |profile: HlsCodecProfile| {
        let policy = apply_transcode_policy(knobs, profile.codec, source.into())?;
        Ok(encoded(profile, &policy))
    };

    let Some((source_codec, preference)) = source
        .source_codec
        .filter(|&codec| HlsCodecProfile::from_requested(Some(codec)).is_ok())
        .and_then(|codec| Some((codec, source_audio_preference(preferred_codecs, codec)?)))
    else {
        return converted(
            HlsCodecProfile::from_requested_codecs(preferred_codecs).map_err(bad_request)?,
        );
    };
    let preferred = preferred_codecs[preference];
    let fallback = first_encoded(&preferred_codecs[preference + 1..]).or_else(|| {
        (!matches!(preferred, AudioCodec::Copy))
            .then(|| HlsCodecProfile::from_requested(Some(preferred)).ok())
            .flatten()
    });
    match choose_source_audio(
        knobs,
        source,
        Some(source_codec),
        fallback.map(|profile| profile.codec),
        copy_fits && HlsCodecProfile::for_copy_source(source_codec).is_ok(),
    )? {
        // A copy splits only where the source's packets do, which a playlist built from the
        // stored duration and promising independent segments doesn't account for, and some audio,
        // such as AAC-LD, can't be put in segments at all. So HLS copies only for a request that
        // names no codec but the source's; another it names converts the source.
        SourceAudioChoice::Copy => {
            match first_encoded(preferred_codecs).filter(|profile| profile.codec != source_codec) {
                Some(profile) => converted(profile),
                None => Ok(HlsOutputConfig::copy(
                    HlsCodecProfile::for_copy_source(source_codec).map_err(bad_request)?,
                )),
            }
        }
        SourceAudioChoice::OwnCodec(codec, policy) => Ok(encoded(
            HlsCodecProfile::from_requested(Some(codec)).map_err(bad_request)?,
            &policy,
        )),
        SourceAudioChoice::Convert => {
            converted(fallback.ok_or_else(|| bad_request(HlsError::UnsupportedCodec))?)
        }
    }
}

/// What an HLS playlist's segments deliver, in the shape the API reports it.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct HlsDeliveryDescription {
    /// `false` when the source's audio is segmented as it is.
    pub(crate) transcode: bool,
    /// The segments' container: `mpegts` (MPEG-TS) or `fmp4` (fragmented MP4).
    pub(crate) segment_container: &'static str,
    /// The segments' audio codec, as the `codec` request option names it.
    pub(crate) codec: &'static str,
    /// A lossy encode's target bitrate, or the source's bitrate when its audio is segmented as it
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

/// What `output`, an HLS output [`resolve_hls_output`] picked for `source`, delivers.
pub(crate) fn describe_hls_output(
    output: &HlsOutputConfig,
    source: &ValidatedTrackSource,
) -> Result<HlsDeliveryDescription, DeliveryError> {
    let format = &source.format;
    let profile = output.profile;
    let segment_container = match profile.segment_type {
        HlsSegmentType::MpegTs => "mpegts",
        HlsSegmentType::FragmentedMp4 => "fmp4",
    };
    let description = if profile.is_copy {
        HlsDeliveryDescription {
            transcode: false,
            segment_container,
            codec: profile.codec.as_str(),
            bitrate_bps: format.bitrate_bps,
            vbr_quality: None,
            sample_rate_hz: format.sample_rate_hz,
            channels: format.channel_count,
            bit_depth: format.bit_depth,
            source: SourceDescription::from(format),
        }
    } else {
        let (bitrate_bps, vbr_quality) = RateControl::described(output.encoder.rate_control);
        HlsDeliveryDescription {
            transcode: true,
            segment_container,
            codec: profile.codec.as_str(),
            bitrate_bps,
            vbr_quality,
            sample_rate_hz: delivered_sample_rate(
                profile.codec,
                output.encoder.sample_rate_hz,
                format.sample_rate_hz,
            ),
            channels: output.encoder.channels.or(format.channel_count),
            bit_depth: output.encoder.bit_depth,
            source: SourceDescription::from(format),
        }
    };
    Ok(description)
}

/// The output encoding with `profile` under `policy`.
fn encoded(profile: HlsCodecProfile, policy: &TranscodePolicy) -> HlsOutputConfig {
    HlsOutputConfig {
        profile,
        encoder: EncoderSettings::resolve(profile.codec, policy),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::delivery::decision::default_lossy_bitrate_kbps;

    #[test]
    fn hls_transcode_bitrate_follows_the_source_when_a_cap_is_dropped() {
        let profile =
            HlsCodecProfile::from_requested(Some(AudioCodec::Aac)).expect("aac is an hls profile");
        // A lossy source: only then is its bitrate a target the encoder should pin to.
        let source = super::super::decision::SourceAudio {
            bitrate_bps: Some(96_000),
            lossy: true,
            ..super::super::decision::SourceAudio::default()
        };

        // A cap at the source is dropped, but the encoder must still target 96 kbps rather
        // than falling back to the codec's default.
        let policy = apply_transcode_policy(
            TranscodeKnobs {
                bitrate_bps: Some(96_000),
                ..TranscodeKnobs::default()
            },
            profile.codec,
            source,
        )
        .expect("policy");
        assert_eq!(policy.bitrate_bps, None);
        assert_eq!(
            encoded(profile, &policy).encoder.rate_control,
            Some(RateControl::TargetBitrate { bitrate_kbps: 96 }),
        );

        // With no cap at all the default still applies.
        let policy = apply_transcode_policy(TranscodeKnobs::default(), profile.codec, source)
            .expect("policy");
        assert_eq!(
            encoded(profile, &policy).encoder.rate_control,
            Some(RateControl::TargetBitrate {
                bitrate_kbps: default_lossy_bitrate_kbps(AudioCodec::Aac)
            }),
        );
    }

    fn source(codec: AudioCodec, start_ms: Option<u64>) -> ValidatedTrackSource {
        let format = codec.preferred_format();
        ValidatedTrackSource {
            source_id: agdb::DbId(2),
            version: crate::services::playback_sources::SourceVersion::fixed("source-pub-2"),
            track_public_id: "track-pub-test".to_string(),
            input_path: "track".to_string(),
            entry_format: format,
            source_codec: Some(codec),
            full_path: std::path::PathBuf::from("track"),
            start_ms,
            end_ms: start_ms.map(|start_ms| start_ms + 10_000),
            format: lyra_db::track_sources::SourceFormat {
                sample_rate_hz: Some(44_100),
                channel_count: Some(2),
                bitrate_bps: Some(320_000),
                file_duration_ms: Some(20_000),
                ..Default::default()
            },
        }
    }

    fn output(source: &ValidatedTrackSource, codec: &str) -> HlsOutputConfig {
        output_with(source, codec, TranscodeKnobs::default())
    }

    fn output_with(
        source: &ValidatedTrackSource,
        codec: &str,
        knobs: TranscodeKnobs,
    ) -> HlsOutputConfig {
        let codecs = validate_hls_codecs(Some(codec.to_string())).expect("parses");
        hls_output(source, &codecs, knobs, true).expect("resolves")
    }

    /// The bitrate `output` targets, when it targets one.
    fn kbps(output: &HlsOutputConfig) -> Option<u32> {
        match output.encoder.rate_control? {
            RateControl::TargetBitrate { bitrate_kbps } | RateControl::Abr { bitrate_kbps } => {
                Some(bitrate_kbps)
            }
            RateControl::Quality(_) => None,
        }
    }

    #[test]
    fn hls_refuses_a_codec_in_a_format() {
        let err = validate_hls_codecs(Some("copy,m4a/opus".to_string()))
            .expect_err("HLS picks its own container");
        assert!(matches!(err, DeliveryError::BadRequest(_)), "{err:?}");
    }

    /// FLAC and ALAC whose packets may last too long to copy are encoded in their own codec
    /// again, where they would be copied.
    #[test]
    fn hls_reencodes_flac_and_alac_of_packets_too_long_to_copy() {
        for codec in [AudioCodec::Flac, AudioCodec::Alac] {
            let (source, knobs) = (source(codec, None), TranscodeKnobs::default());
            let copied = hls_output(&source, &[AudioCodec::Copy], knobs, true).expect("resolves");
            assert!(copied.profile.is_copy, "{codec:?}");
            let reencoded =
                hls_output(&source, &[AudioCodec::Copy], knobs, false).expect("resolves");
            assert!(!reencoded.profile.is_copy, "{codec:?}");
            assert_eq!(reencoded.profile.codec, codec);
        }
    }

    #[test]
    fn hls_reencodes_a_trimmed_source_in_its_own_codec() {
        for codec in ["copy", "mp3"] {
            let output = output(&source(AudioCodec::Mp3, Some(1_000)), codec);
            assert!(!output.profile.is_copy, "{codec}");
            assert_eq!(output.profile.codec, AudioCodec::Mp3, "{codec}");
            assert_eq!(kbps(&output), Some(320), "{codec}");
        }

        let flac = output(&source(AudioCodec::Flac, Some(1_000)), "copy");
        assert!(!flac.profile.is_copy);
        assert_eq!(flac.profile.codec, AudioCodec::Flac);
        assert_eq!(kbps(&flac), None);
    }

    #[test]
    fn hls_follows_the_request_for_a_trimmed_source_it_does_not_take_as_it_is() {
        let output = output(&source(AudioCodec::Mp3, Some(1_000)), "aac");
        assert_eq!(output.profile.codec, AudioCodec::Aac);
        assert_eq!(
            kbps(&output),
            Some(default_lossy_bitrate_kbps(AudioCodec::Aac))
        );
    }

    #[test]
    fn hls_copies_only_for_a_request_naming_no_other_codec() {
        for codec in ["copy", "mp3", "copy,mp3", "mp3,aac"] {
            assert!(
                output(&source(AudioCodec::Mp3, None), codec)
                    .profile
                    .is_copy,
                "{codec}"
            );
        }

        for codec in ["copy,aac", "aac,copy"] {
            let converted = output(&source(AudioCodec::Mp3, None), codec);
            assert!(!converted.profile.is_copy, "{codec}");
            assert_eq!(converted.profile.codec, AudioCodec::Aac, "{codec}");
            assert_eq!(
                kbps(&converted),
                Some(default_lossy_bitrate_kbps(AudioCodec::Aac)),
                "{codec}"
            );
        }

        let trimmed = output(&source(AudioCodec::Mp3, Some(1_000)), "copy,aac");
        assert_eq!(trimmed.profile.codec, AudioCodec::Mp3);
        assert_eq!(kbps(&trimmed), Some(320));
    }

    #[test]
    fn hls_falls_back_to_the_codec_after_the_one_taking_the_source() {
        let downmix = TranscodeKnobs {
            channels: Some(1),
            ..TranscodeKnobs::default()
        };
        let next = output_with(&source(AudioCodec::Mp3, Some(1_000)), "mp3,aac", downmix);
        assert_eq!(next.profile.codec, AudioCodec::Aac);
        assert_eq!(next.encoder.channels, Some(1));

        let named = output_with(&source(AudioCodec::Mp3, Some(1_000)), "mp3", downmix);
        assert_eq!(named.profile.codec, AudioCodec::Mp3);
        assert_eq!(named.encoder.channels, Some(1));

        let err = hls_output(
            &source(AudioCodec::Mp3, Some(1_000)),
            &[AudioCodec::Copy],
            downmix,
            true,
        )
        .expect_err("nothing to convert to");
        assert!(matches!(err, DeliveryError::BadRequest(_)), "{err:?}");
    }

    #[test]
    fn hls_converts_a_source_whose_own_codec_reshapes_where_the_fallback_does_not() {
        let resample = TranscodeKnobs {
            sample_rate_hz: Some(32_000),
            ..TranscodeKnobs::default()
        };
        for start_ms in [None, Some(1_000)] {
            let output = output_with(&source(AudioCodec::Mp3, start_ms), "copy,opus", resample);
            assert_eq!(output.profile.codec, AudioCodec::Opus, "{start_ms:?}");
        }
    }

    #[test]
    fn hls_judges_knobs_by_their_policy() {
        let capped_flac = output_with(
            &source(AudioCodec::Flac, None),
            "copy",
            TranscodeKnobs {
                bitrate_bps: Some(128_000),
                ..TranscodeKnobs::default()
            },
        );
        assert!(capped_flac.profile.is_copy);

        let unchanged_rate = output_with(
            &source(AudioCodec::Mp3, None),
            "copy",
            TranscodeKnobs {
                sample_rate_hz: Some(48_000),
                ..TranscodeKnobs::default()
            },
        );
        assert!(unchanged_rate.profile.is_copy);
    }

    #[test]
    fn hls_caps_the_bit_depth_of_lossless_output() {
        let to_16 = TranscodeKnobs {
            bit_depth: Some(16),
            ..TranscodeKnobs::default()
        };
        let flac = |bit_depth| {
            let mut flac = source(AudioCodec::Flac, None);
            flac.format.bit_depth = bit_depth;
            flac
        };

        for codec in ["copy", "flac", "flac,aac"] {
            // A source of unknown depth may be deeper than the cap.
            for bit_depth in [Some(24), None] {
                let capped = output_with(&flac(bit_depth), codec, to_16);
                assert!(!capped.profile.is_copy, "{codec} {bit_depth:?}");
                assert_eq!(capped.profile.codec, AudioCodec::Flac, "{codec}");
                assert_eq!(capped.encoder.bit_depth, Some(16), "{codec} {bit_depth:?}");
            }
            let within = output_with(&flac(Some(16)), codec, to_16);
            assert!(within.profile.is_copy, "{codec}");
        }

        let lossy = output_with(&flac(Some(24)), "aac", to_16);
        assert_eq!(lossy, output(&flac(Some(24)), "aac"));
        assert_eq!(lossy.encoder.bit_depth, None);

        // Each depth is a job of its own.
        let encoded = |knobs| output_with(&flac(Some(24)), "alac", knobs);
        assert_eq!(
            encoded(TranscodeKnobs::default()).encoder.bit_depth,
            Some(24)
        );
        assert_ne!(encoded(to_16), encoded(TranscodeKnobs::default()));
    }

    #[test]
    fn hls_reencodes_a_source_a_start_offset_trims() {
        let source =
            super::super::apply_request_start_offset(source(AudioCodec::Mp3, None), Some(2_000))
                .expect("the offset applies");
        let output = output(&source, "copy");
        assert!(!output.profile.is_copy);
        assert_eq!(output.profile.codec, AudioCodec::Mp3);
        assert_eq!(kbps(&output), Some(320));
    }

    #[test]
    fn hls_judges_vbr_per_source_channel() {
        let vbr = TranscodeKnobs {
            prefer_vbr: Some(true),
            ..TranscodeKnobs::default()
        };
        let mut mono = source(AudioCodec::Mp3, Some(1_000));
        mono.format.channel_count = Some(1);
        mono.format.bitrate_bps = Some(96_000);
        let config = output_with(&mono, "copy", vbr);
        assert_eq!(config.encoder.channels, None);
        assert_eq!(config.encoder.rate_control, Some(RateControl::Quality(75)));

        let mut stereo = source(AudioCodec::Mp3, Some(1_000));
        stereo.format.bitrate_bps = Some(96_000);
        assert_eq!(
            output_with(&stereo, "copy", vbr).encoder.rate_control,
            Some(RateControl::Abr { bitrate_kbps: 96 })
        );
    }

    fn he_aac_source(start_ms: Option<u64>, bitrate_bps: u32) -> ValidatedTrackSource {
        let mut he_aac = source(AudioCodec::HeAac, start_ms);
        he_aac.format.codec = Some(lyra_db::track_sources::SourceCodec::HeAac);
        he_aac.format.bitrate_bps = Some(bitrate_bps);
        he_aac
    }

    /// HE-AAC is never copied into segments, which wouldn't each decode on their own: its SBR
    /// and parametric stereo headers don't fall on segment boundaries, so a player starting at
    /// a later segment would play AAC-LC alone until the next header. Where HLS would copy it,
    /// it re-encodes it in its own codec, at its own bitrate, into fMP4.
    #[test]
    fn hls_reencodes_he_aac_where_it_would_copy_it() {
        for start_ms in [None, Some(1_000)] {
            for codec in ["copy", "he_aac", "copy,aac", "he_aac,aac", "copy,he_aac"] {
                let output = output(&he_aac_source(start_ms, 48_000), codec);
                let label = format!("{codec} {start_ms:?}");
                assert!(!output.profile.is_copy, "{label}");
                assert_eq!(output.profile.codec, AudioCodec::HeAac, "{label}");
                assert_eq!(
                    output.profile.segment_type,
                    HlsSegmentType::FragmentedMp4,
                    "{label}"
                );
                assert!(output.profile.independent_segments(), "{label}");
                assert_eq!(kbps(&output), Some(48), "{label}");
            }
        }
        let v2 = output(&he_aac_source(None, 24_000), "copy");
        assert_eq!(v2.profile.codec, AudioCodec::HeAac);
        assert_eq!(kbps(&v2), Some(24));
    }

    #[test]
    fn hls_encodes_aac_lc_for_he_aac_without_a_codec_or_where_another_comes_first() {
        let source = he_aac_source(None, 48_000);
        let unnamed = hls_output(&source, &[], TranscodeKnobs::default(), true).expect("resolves");
        for (label, output) in [
            ("no codec", unnamed),
            ("aac", output(&source, "aac")),
            ("aac,copy", output(&source, "aac,copy")),
        ] {
            assert_eq!(output.profile.codec, AudioCodec::Aac, "{label}");
            assert_eq!(
                output.profile.segment_type,
                HlsSegmentType::FragmentedMp4,
                "{label}"
            );
        }
    }

    #[test]
    fn hls_converts_he_aac_the_knobs_reshape_with_the_next_codec() {
        let downmix = TranscodeKnobs {
            channels: Some(1),
            ..TranscodeKnobs::default()
        };
        let next = output_with(&he_aac_source(None, 48_000), "copy,mp3", downmix);
        assert_eq!(next.profile.codec, AudioCodec::Mp3);
        let named = output_with(&he_aac_source(None, 48_000), "he_aac", downmix);
        assert_eq!(named.profile.codec, AudioCodec::HeAac);
        assert_eq!(named.encoder.channels, Some(1));
    }

    #[test]
    fn hls_encodes_he_aac_at_its_own_default() {
        let output = output(&source(AudioCodec::Flac, None), "he_aac");
        assert_eq!(output.profile.codec, AudioCodec::HeAac);
        assert_eq!(output.profile.segment_type, HlsSegmentType::FragmentedMp4);
        assert_eq!(kbps(&output), Some(64));
        let vbr = output_with(
            &source(AudioCodec::Flac, None),
            "he_aac",
            TranscodeKnobs {
                prefer_vbr: Some(true),
                ..TranscodeKnobs::default()
            },
        );
        assert_eq!(
            vbr.encoder.rate_control,
            Some(RateControl::Abr { bitrate_kbps: 64 })
        );
    }

    #[test]
    fn hls_judges_vbr_in_the_kilobits_the_encoder_takes() {
        let vbr = TranscodeKnobs {
            prefer_vbr: Some(true),
            ..TranscodeKnobs::default()
        };
        for (bitrate_bps, rate_control) in [
            (244_000, RateControl::Quality(90)),
            (244_999, RateControl::Abr { bitrate_kbps: 245 }),
        ] {
            let mut mp3 = source(AudioCodec::Mp3, Some(1_000));
            mp3.format.bitrate_bps = Some(bitrate_bps);
            assert_eq!(
                output_with(&mp3, "copy", vbr).encoder.rate_control,
                Some(rate_control),
                "{bitrate_bps}"
            );
        }
    }
}
