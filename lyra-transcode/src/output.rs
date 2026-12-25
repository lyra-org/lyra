// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::{
    io::Write,
    path::PathBuf,
};

use crate::{
    format::{
        AudioCodec,
        AudioFormat,
        SUPPORTED_SAMPLE_RATES_HZ,
    },
    sink::{
        Destination,
        WriteSeek,
    },
};

/// The name of a fragmented MP4 rendition's init segment.
pub const HLS_INIT_SEGMENT: &str = "init.mp4";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum HlsSegmentType {
    MpegTs,
    FragmentedMp4,
}

impl HlsSegmentType {
    pub fn extension(self) -> &'static str {
        match self {
            Self::MpegTs => "ts",
            Self::FragmentedMp4 => "m4s",
        }
    }

    /// The name of a rendition's segment `index`, counted from 0.
    pub fn segment_name(self, index: u64) -> String {
        format!("segment-{index:05}.{}", self.extension())
    }

    /// The name of the rendition's init segment, where its segments have one.
    pub fn init_segment(self) -> Option<&'static str> {
        match self {
            Self::MpegTs => None,
            Self::FragmentedMp4 => Some(HLS_INIT_SEGMENT),
        }
    }

    /// Whether segments of this type hold what `codec` encodes, or a copy.
    fn holds(self, codec: AudioCodec) -> bool {
        match self {
            Self::MpegTs => matches!(codec, AudioCodec::Mp3 | AudioCodec::Copy),
            Self::FragmentedMp4 => matches!(
                codec,
                AudioCodec::Aac
                    | AudioCodec::Alac
                    | AudioCodec::Flac
                    | AudioCodec::HeAac
                    | AudioCodec::Opus
                    | AudioCodec::Copy
            ),
        }
    }
}

/// What an encoder set up for an output takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EncoderProbe {
    /// The bitrate the encoder targets, which an encoder lowers or raises from the output's
    /// where the audio can't use it; `None` for an output without a target bitrate.
    pub bitrate_bps: Option<u32>,
}

/// How a lossy encoder's rate is chosen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RateSetting {
    Bitrate { kbps: u32 },
    Abr { kbps: u32 },
    Quality(u8),
}

/// How far past a segment boundary a rendition must run for a segment to begin there, in ms: a
/// shorter tail joins the segment before it. Segments are cut before whole packets, and the
/// packet whose start lies nearest a boundary may run past the end; one at most twice this long
/// always leaves a packet to cut before.
const HLS_TAIL_MS: u64 = 500;

/// The segments of an HLS rendition `length_ms` long, of `segment_seconds` each: one from the
/// start, and one from each multiple of `segment_seconds` that lies more than half a second
/// before the end. The last takes whatever remains.
pub fn hls_segment_count(length_ms: u64, segment_seconds: u32) -> u64 {
    let period_ms = u64::from(segment_seconds.max(1)) * 1000;
    length_ms
        .saturating_sub(HLS_TAIL_MS)
        .div_ceil(period_ms)
        .max(1)
}

/// A file of an HLS rendition, ordered as they are written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum HlsFile {
    Init,
    /// Segment `index`, counted from 0.
    Segment(u64),
}

/// An HLS rendition's segment files, in `dir`, named as [`HlsSegmentType`] names them.
pub(crate) struct HlsTarget {
    pub(crate) dir: PathBuf,
    pub(crate) segment_type: HlsSegmentType,
    pub(crate) segment_seconds: u32,
    /// Told of each file once it is complete under its name.
    pub(crate) written: Option<Box<dyn Fn(HlsFile) + Send>>,
}

impl HlsTarget {
    pub(crate) fn segment_path(&self, index: u64) -> PathBuf {
        self.dir.join(self.segment_type.segment_name(index))
    }

    pub(crate) fn init_path(&self) -> Option<PathBuf> {
        Some(self.dir.join(self.segment_type.init_segment()?))
    }
}

pub(crate) enum Target {
    Bytes(Destination),
    Hls(HlsTarget),
}

pub struct Output {
    pub(crate) target: Target,
    pub(crate) format: Option<AudioFormat>,
    pub(crate) codec: Option<AudioCodec>,
    pub(crate) rate: Option<RateSetting>,
    pub(crate) sample_rate_hz: Option<u32>,
    pub(crate) channels: Option<u32>,
    pub(crate) bit_depth: Option<u32>,
    pub(crate) streaming: bool,
}

impl Output {
    fn with_target(target: Target) -> Self {
        Self {
            target,
            format: None,
            codec: None,
            rate: None,
            sample_rate_hz: None,
            channels: None,
            bit_depth: None,
            streaming: false,
        }
    }

    /// An output written in order, which an encode can't go back in.
    pub fn stream(writer: impl Write + Send + 'static) -> Self {
        Self::with_target(Target::Bytes(Destination::Stream(Box::new(writer))))
    }

    /// An output an encode goes back in once it ends, as to fill in a header's lengths.
    pub fn seekable(writer: impl WriteSeek + 'static) -> Self {
        Self::with_target(Target::Bytes(Destination::Seekable(Box::new(writer))))
    }

    /// An HLS rendition's segments, of `segment_seconds` each, written to `dir`.
    pub fn hls(
        dir: impl Into<PathBuf>,
        segment_type: HlsSegmentType,
        segment_seconds: u32,
    ) -> Self {
        Self::with_target(Target::Hls(HlsTarget {
            dir: dir.into(),
            segment_type,
            segment_seconds,
            written: None,
        }))
    }

    /// Whether [`Transcode::first_segment`](crate::Transcode::first_segment) can start this HLS
    /// rendition within it: a codec whose segments join those of another encode. HE-AAC's
    /// encoder counts the frames that send its headers from the start of its stream, and a copy
    /// is cut where the source's packets fall.
    pub fn starts_within(&self) -> bool {
        let codec = self.resolved_codec();
        matches!(self.target, Target::Hls(_)) && codec.encodes() && codec != AudioCodec::HeAac
    }

    /// Calls `written` on the transcode's thread with each file of this HLS rendition as soon as
    /// it is complete under its name, in the order they are written: the init segment, if any,
    /// then the segments in order. Other outputs have no files and ignore it.
    pub fn on_hls_file(mut self, written: impl Fn(HlsFile) + Send + 'static) -> Self {
        if let Target::Hls(target) = &mut self.target {
            target.written = Some(Box::new(written));
        }
        self
    }

    pub fn audio_format(mut self, format: AudioFormat) -> Self {
        self.format = Some(format);
        if self.codec.is_none() {
            self.codec = Some(format.default_codec());
        }
        self
    }

    pub fn codec(mut self, codec: AudioCodec) -> Self {
        self.codec = Some(codec);
        self
    }

    /// A target bitrate.
    pub fn audio_bitrate_kbps(mut self, kbps: u32) -> Self {
        self.rate = Some(RateSetting::Bitrate { kbps });
        self
    }

    /// A mean bitrate the encoder varies about.
    pub fn audio_abr_bitrate_kbps(mut self, kbps: u32) -> Self {
        self.rate = Some(RateSetting::Abr { kbps });
        self
    }

    /// A level of chelys's quality scale, 0 to 100, for a variable bitrate.
    pub fn audio_quality(mut self, level: u8) -> Self {
        self.rate = Some(RateSetting::Quality(level));
        self
    }

    pub fn sample_rate_hz(mut self, sample_rate: u32) -> Self {
        self.sample_rate_hz = Some(sample_rate);
        self
    }

    pub fn channels(mut self, channels: u32) -> Self {
        self.channels = Some(channels);
        self
    }

    /// The bit depth FLAC and ALAC store samples at, as [`AudioCodec::encoded_bit_depth`] reads
    /// it; other codecs ignore it. Without one they keep the source's.
    pub fn bit_depth(mut self, bits: u32) -> Self {
        self.bit_depth = Some(bits);
        self
    }

    /// The output is read as it is written, so it can't be rewritten once encoded.
    pub fn streaming(mut self) -> Self {
        self.streaming = true;
        self
    }

    #[cfg(feature = "testing")]
    pub fn configured_audio_bitrate_kbps(&self) -> Option<u32> {
        match self.rate {
            Some(RateSetting::Bitrate { kbps } | RateSetting::Abr { kbps }) => Some(kbps),
            _ => None,
        }
    }

    #[cfg(feature = "testing")]
    pub fn configured_audio_abr(&self) -> bool {
        matches!(self.rate, Some(RateSetting::Abr { .. }))
    }

    #[cfg(feature = "testing")]
    pub fn configured_audio_quality(&self) -> Option<u8> {
        match self.rate {
            Some(RateSetting::Quality(level)) => Some(level),
            _ => None,
        }
    }

    #[cfg(feature = "testing")]
    pub fn configured_sample_rate_hz(&self) -> Option<u32> {
        self.sample_rate_hz
    }

    #[cfg(feature = "testing")]
    pub fn configured_channels(&self) -> Option<u32> {
        self.channels
    }

    #[cfg(feature = "testing")]
    pub fn configured_bit_depth(&self) -> Option<u32> {
        self.bit_depth
    }

    /// The codec this output encodes with: its own, or its format's default.
    pub(crate) fn resolved_codec(&self) -> AudioCodec {
        self.codec
            .or_else(|| self.format.map(|format| format.default_codec()))
            .unwrap_or(AudioCodec::Mp3)
    }

    /// What this output's encoder takes of audio at `sample_rate_hz` with `channels` channels,
    /// or `None` when it refuses these settings.
    pub fn probe_encoder(&self, sample_rate_hz: u32, channels: u32) -> Option<EncoderProbe> {
        crate::encode::probe(self, sample_rate_hz, channels)
    }

    pub(crate) fn validate(&self) -> crate::Result<()> {
        let invalid = |message: String| Err(crate::Error::InvalidOutputSpec(message));
        let codec = self.resolved_codec();
        if let Some(format) = self.format
            && codec.encodes()
            && !format.supports_codec(codec)
        {
            return invalid(format!(
                "codec '{}' is not compatible with format '{}'",
                codec.as_str(),
                format.extension()
            ));
        }
        if let Target::Hls(hls) = &self.target {
            if !hls.segment_type.holds(codec) {
                return invalid(format!(
                    "HLS {:?} segments can't hold codec '{}'",
                    hls.segment_type,
                    codec.as_str()
                ));
            }
            if hls.segment_seconds == 0 {
                return invalid("HLS segments must last more than zero seconds".to_string());
            }
        } else if !codec.encodes() && self.format.is_none() {
            return invalid("a copied file names its format".to_string());
        }
        if let Some(rate) = self.sample_rate_hz
            && !SUPPORTED_SAMPLE_RATES_HZ.contains(&rate)
        {
            return invalid(format!(
                "audio sample rate must be between {} and {} Hz",
                SUPPORTED_SAMPLE_RATES_HZ.start(),
                SUPPORTED_SAMPLE_RATES_HZ.end()
            ));
        }
        if matches!(self.channels, Some(0)) {
            return invalid("audio channel count must be greater than zero".to_string());
        }
        if matches!(self.bit_depth, Some(0)) {
            return invalid("audio bit depth must be greater than zero".to_string());
        }
        if let Some(RateSetting::Quality(level)) = self.rate
            && level > chelys::mp3::quality::MAX_LEVEL
        {
            return invalid(format!("quality level {level} is above 100"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hls_segments_are_named_by_index() {
        let Target::Hls(hls) = Output::hls("/job", HlsSegmentType::MpegTs, 6).target else {
            unreachable!()
        };
        assert_eq!(hls.segment_path(7), PathBuf::from("/job/segment-00007.ts"));
        assert_eq!(hls.init_path(), None);
        let Target::Hls(fmp4) = Output::hls("/job", HlsSegmentType::FragmentedMp4, 6).target else {
            unreachable!()
        };
        assert_eq!(fmp4.init_path(), Some(PathBuf::from("/job/init.mp4")));
    }

    #[test]
    fn validation_refuses_codecs_outside_the_format() {
        let output = Output::stream(std::io::sink())
            .audio_format(AudioFormat::Mp3)
            .codec(AudioCodec::Flac);
        assert!(output.validate().is_err());
        let copy = Output::stream(std::io::sink()).codec(AudioCodec::Copy);
        assert!(copy.validate().is_err(), "a copied file names its format");
        let copy = Output::stream(std::io::sink())
            .audio_format(AudioFormat::Flac)
            .codec(AudioCodec::Copy);
        assert!(copy.validate().is_ok());
        let hls = |segment_type, codec| Output::hls("a", segment_type, 6).codec(codec).validate();
        assert!(hls(HlsSegmentType::MpegTs, AudioCodec::Flac).is_err());
        assert!(hls(HlsSegmentType::MpegTs, AudioCodec::Aac).is_err());
        assert!(hls(HlsSegmentType::FragmentedMp4, AudioCodec::Aac).is_ok());
        assert!(hls(HlsSegmentType::FragmentedMp4, AudioCodec::Flac).is_ok());
        assert!(hls(HlsSegmentType::MpegTs, AudioCodec::HeAac).is_err());
        assert!(hls(HlsSegmentType::FragmentedMp4, AudioCodec::HeAac).is_ok());
    }
}
