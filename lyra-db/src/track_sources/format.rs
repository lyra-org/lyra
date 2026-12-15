// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! What a track source's audio file is, as read from its contents when it was scanned.

use agdb::{
    DbError,
    DbTypeMarker,
    DbValue,
};

macro_rules! source_format_enum {
    ($(#[$meta:meta])* $name:ident { $($variant:ident => $value:literal,)+ }) => {
        $(#[$meta])*
        #[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
        #[derive(Clone, Copy, Debug, PartialEq, Eq, DbTypeMarker, serde::Serialize)]
        pub enum $name {
            $(#[serde(rename = $value)] $variant,)+
        }

        impl $name {
            /// Every value, as stored and as plugins see it.
            pub const VALUES: &[&str] = &[$($value,)+];

            pub fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $value,)+
                }
            }

            pub fn parse(value: &str) -> Option<Self> {
                match value {
                    $($value => Some(Self::$variant),)+
                    _ => None,
                }
            }

            fn from_db_str(value: &str) -> Result<Self, DbError> {
                Self::parse(value).ok_or_else(|| {
                    DbError::serialization(
                        agdb::DbErrorType::TypeError,
                        format!(concat!("invalid ", stringify!($name), " value '{}'"), value),
                    )
                })
            }
        }

        impl From<$name> for DbValue {
            fn from(value: $name) -> Self {
                Self::from(value.as_str())
            }
        }

        impl From<&$name> for DbValue {
            fn from(value: &$name) -> Self {
                (*value).into()
            }
        }

        impl TryFrom<DbValue> for $name {
            type Error = DbError;

            fn try_from(value: DbValue) -> Result<Self, Self::Error> {
                Self::from_db_str(value.string()?)
            }
        }
    };
}

source_format_enum! {
    /// The file format holding the audio.
    SourceContainer {
        Aac => "aac",
        Aiff => "aiff",
        Ape => "ape",
        Flac => "flac",
        M4a => "m4a",
        Mp3 => "mp3",
        Mpc => "mpc",
        Ogg => "ogg",
        Wav => "wav",
        WavPack => "wavpack",
    }
}

source_format_enum! {
    /// The encoding of the audio inside its container.
    SourceCodec {
        Aac => "aac",
        Alac => "alac",
        Ape => "ape",
        Flac => "flac",
        HeAac => "he_aac",
        Mp1 => "mp1",
        Mp2 => "mp2",
        Mp3 => "mp3",
        Musepack7 => "musepack7",
        Musepack8 => "musepack8",
        Opus => "opus",
        PcmF32Le => "pcm_f32le",
        PcmF64Le => "pcm_f64le",
        PcmS8 => "pcm_s8",
        PcmS16Be => "pcm_s16be",
        PcmS16Le => "pcm_s16le",
        PcmS24Be => "pcm_s24be",
        PcmS24Le => "pcm_s24le",
        PcmS32Be => "pcm_s32be",
        PcmS32Le => "pcm_s32le",
        PcmU8 => "pcm_u8",
        Speex => "speex",
        Vorbis => "vorbis",
        WavPack => "wavpack",
    }
}

/// A track source's container, codec, audio properties and length, each absent when the scan
/// couldn't tell. A CUE segment shares its file's.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SourceFormat {
    pub container: Option<SourceContainer>,
    pub codec: Option<SourceCodec>,
    /// The version of the file format holding `codec`'s audio, as its header gives it. Only stored
    /// for Monkey's Audio, whose versions need different decoders.
    pub codec_version: Option<u32>,
    pub sample_rate_hz: Option<u32>,
    pub channel_count: Option<u32>,
    pub bit_depth: Option<u32>,
    pub bitrate_bps: Option<u32>,
    /// The length of the whole file, wherever the source starts or ends in it.
    pub file_duration_ms: Option<u64>,
}

impl SourceContainer {
    /// Whether the container only ever holds lossless audio.
    pub fn is_lossless(self) -> bool {
        matches!(
            self,
            Self::Aiff | Self::Ape | Self::Flac | Self::Wav | Self::WavPack
        )
    }
}

impl SourceCodec {
    pub fn is_lossless(self) -> bool {
        matches!(
            self,
            Self::Alac
                | Self::Ape
                | Self::Flac
                | Self::PcmF32Le
                | Self::PcmF64Le
                | Self::PcmS8
                | Self::PcmS16Be
                | Self::PcmS16Le
                | Self::PcmS24Be
                | Self::PcmS24Le
                | Self::PcmS32Be
                | Self::PcmS32Le
                | Self::PcmU8
                | Self::WavPack
        )
    }
}

impl SourceFormat {
    /// Whether the audio is lossless, by its codec or, when the scan couldn't tell that, by a
    /// container that holds nothing else.
    pub fn is_lossless(&self) -> bool {
        self.codec
            .map(SourceCodec::is_lossless)
            .or_else(|| self.container.map(SourceContainer::is_lossless))
            .unwrap_or(false)
    }

    /// Whether Lyra decodes audio of this format. Audio it can't is only ever sent whole, as it
    /// is: never converted, segmented for HLS, cut, or fingerprinted. Audio of unknown container
    /// or codec is left to the decoder to read.
    pub fn decodable(&self) -> bool {
        let container = match self.container {
            None
            | Some(
                SourceContainer::Aac
                | SourceContainer::Aiff
                | SourceContainer::Ape
                | SourceContainer::Flac
                | SourceContainer::M4a
                | SourceContainer::Mp3
                | SourceContainer::Ogg
                | SourceContainer::Wav,
            ) => true,
            Some(SourceContainer::Mpc | SourceContainer::WavPack) => false,
        };
        let codec = match self.codec {
            None
            | Some(
                SourceCodec::Aac
                | SourceCodec::Alac
                | SourceCodec::Flac
                | SourceCodec::HeAac
                | SourceCodec::Mp1
                | SourceCodec::Mp2
                | SourceCodec::Mp3
                | SourceCodec::Opus
                | SourceCodec::Vorbis
                | SourceCodec::PcmF32Le
                | SourceCodec::PcmF64Le
                | SourceCodec::PcmS8
                | SourceCodec::PcmS16Be
                | SourceCodec::PcmS16Le
                | SourceCodec::PcmS24Be
                | SourceCodec::PcmS24Le
                | SourceCodec::PcmS32Be
                | SourceCodec::PcmS32Le
                | SourceCodec::PcmU8,
            ) => true,
            // Written by every Monkey's Audio since 3.99.
            Some(SourceCodec::Ape) => matches!(self.codec_version, None | Some(3990)),
            Some(
                SourceCodec::Musepack7
                | SourceCodec::Musepack8
                | SourceCodec::Speex
                | SourceCodec::WavPack,
            ) => false,
        };
        container && codec
    }
}
