// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! What tests of transcoded audio check it against: the inputs under `tests/assets/transcoding`,
//! the signals `generate.py` there made them from, and FFmpeg's `ffprobe` and `ffmpeg` programs,
//! which read outputs back. A test that needs either program fails when it is not on `PATH`.

use std::{
    ffi::OsStr,
    path::{
        Path,
        PathBuf,
    },
    process::Command,
};

/// The directory holding the inputs.
pub(crate) fn assets() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/assets/transcoding")
}

/// A WAV of a 44.1 kHz stereo sweep of `seconds` seconds.
pub(crate) fn sweep_wav(seconds: usize) -> (Input, Vec<u8>) {
    let input = Input {
        name: "the fed sweep",
        clip: Clip {
            signal: Signal::Sweep,
            rate: 44_100,
            channels: 2,
            frames: 44_100 * seconds,
        },
    };
    let data: Vec<u8> = input
        .clip
        .quantized(16)
        .into_iter()
        .flat_map(|sample| (sample as i16).to_le_bytes())
        .collect();
    let mut wav = b"RIFF".to_vec();
    wav.extend((36 + data.len() as u32).to_le_bytes());
    wav.extend(b"WAVEfmt ");
    wav.extend(16_u32.to_le_bytes());
    wav.extend(1_u16.to_le_bytes());
    wav.extend(2_u16.to_le_bytes());
    wav.extend(44_100_u32.to_le_bytes());
    wav.extend((44_100_u32 * 4).to_le_bytes());
    wav.extend(4_u16.to_le_bytes());
    wav.extend(16_u16.to_le_bytes());
    wav.extend(b"data");
    wav.extend((data.len() as u32).to_le_bytes());
    wav.extend(data);
    (input, wav)
}

/// A WAV header and this many seconds of [`sweep_wav`]'s audio.
pub(crate) fn held_from(seconds: usize) -> usize {
    44 + 44_100 * 4 * seconds
}

/// A FIFO an encode reads a WAV from: the bytes before a point at once, and the rest once it is
/// released or dropped. An encode of a held input can't finish, so whatever joins it meanwhile
/// joins a running encode.
pub(crate) struct GatedInput {
    path: PathBuf,
    opened: Option<tokio::sync::oneshot::Receiver<()>>,
    release: Option<std::sync::mpsc::Sender<()>>,
}

/// A FIFO at `path` that an encode reads `wav` from, holding back the bytes from `held_from`.
pub(crate) fn gated_input(path: &Path, wav: Vec<u8>, held_from: usize) -> GatedInput {
    use std::io::Write;

    use rustix::fs::{
        CWD,
        Mode,
    };

    rustix::fs::mkfifoat(CWD, path, Mode::RUSR | Mode::WUSR).expect("the FIFO is made");
    let (release, released) = std::sync::mpsc::channel::<()>();
    let (opened, opening) = tokio::sync::oneshot::channel();
    let fifo_path = path.to_path_buf();
    std::thread::spawn(move || -> std::io::Result<()> {
        // Blocks until an encode opens the FIFO to read it.
        let mut fifo = std::fs::OpenOptions::new().write(true).open(fifo_path)?;
        let _ = opened.send(());
        fifo.write_all(&wav[..held_from])?;
        let _ = released.recv();
        // The encode may stop reading before the end, which fails this write.
        fifo.write_all(&wav[held_from..])
    });
    GatedInput {
        path: path.to_path_buf(),
        opened: Some(opening),
        release: Some(release),
    }
}

impl GatedInput {
    pub(crate) fn path(&self) -> String {
        self.path.to_string_lossy().into_owned()
    }

    /// Waits until an encode opens the FIFO, by which time the request that started the encode
    /// reads it.
    pub(crate) async fn opened(&mut self) {
        if let Some(opening) = self.opened.take() {
            opening.await.expect("an encode opens the FIFO");
        }
    }

    /// Sends the rest of the input.
    pub(crate) fn release(&mut self) {
        self.release.take();
    }
}

impl Drop for GatedInput {
    fn drop(&mut self) {
        let path = self.path();
        FED_INPUTS
            .lock()
            .expect("fed inputs poisoned")
            .retain(|(_, input)| *input != path);
        // A reader of its own lets a feeder no encode opened the FIFO for end.
        let _ = std::os::unix::fs::OpenOptionsExt::custom_flags(
            std::fs::OpenOptions::new().read(true),
            rustix::fs::OFlags::NONBLOCK.bits() as i32,
        )
        .open(&self.path);
    }
}

/// Inputs fed to the next encode of a source in place of its file, by the source's path.
static FED_INPUTS: std::sync::Mutex<Vec<(PathBuf, String)>> = std::sync::Mutex::new(Vec::new());

/// Feeds `input` to the next encode of the file at `source` in place of the file, below the
/// checks of the source's version, so a request can be served from an encode a test holds.
pub(crate) fn feed_next_encode(source: &Path, input: &GatedInput) {
    let source = std::fs::canonicalize(source).expect("the source exists");
    FED_INPUTS
        .lock()
        .expect("fed inputs poisoned")
        .push((source, input.path()));
}

/// What an encode of `input_path` reads: the input fed in place of it, once, or the file.
pub(crate) fn fed_input(input_path: String) -> String {
    let Ok(source) = std::fs::canonicalize(&input_path) else {
        return input_path;
    };
    let mut fed = FED_INPUTS.lock().expect("fed inputs poisoned");
    match fed.iter().position(|(fed_source, _)| *fed_source == source) {
        Some(at) => fed.remove(at).1,
        None => input_path,
    }
}

/// What an input holds, as `generate.py` synthesizes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Signal {
    /// A rising sine sweep of its own range on each channel, at half scale, starting at a peak.
    Sweep,
    /// Half-scale white noise from a fixed seed, as 16-bit samples.
    Noise,
    /// A tune of 0.4-second notes with two overtones, the same on every channel.
    Melody,
}

const SWEEP_F0: [f64; 6] = [200.0, 300.0, 450.0, 60.0, 650.0, 800.0];
const SWEEP_AMPLITUDE: f64 = 0.5;
pub(crate) const MELODY: [i32; 20] = [
    60, 64, 67, 72, 62, 65, 69, 74, 57, 60, 64, 69, 55, 59, 62, 67, 53, 57, 60, 65,
];
const NOTE_SECONDS: f64 = 0.4;
const MELODY_AMPLITUDE: f64 = 0.3;
const NOISE_SEED: u32 = 0x2545_f491;

/// `signal`'s audio as `generate.py` wrote it: `frames` frames of `channels` channels at `rate`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Clip {
    pub(crate) signal: Signal,
    pub(crate) rate: u32,
    pub(crate) channels: usize,
    pub(crate) frames: usize,
}

impl Clip {
    pub(crate) fn seconds(&self) -> f64 {
        self.frames as f64 / f64::from(self.rate)
    }

    /// The clip's value on `channel` at `t` seconds, in [-1, 1). Noise has none between its
    /// samples, so only [`Self::quantized`] gives it.
    pub(crate) fn value(&self, t: f64, channel: usize) -> f64 {
        match self.signal {
            Signal::Sweep => sweep(t, channel, self.seconds()),
            Signal::Melody => melody(t, &MELODY),
            Signal::Noise => panic!("noise has no value between its samples"),
        }
    }

    /// `channel` sampled at `rate` from `start` seconds for `frames` frames.
    pub(crate) fn channel(&self, channel: usize, rate: u32, start: f64, frames: usize) -> Vec<f64> {
        if self.signal == Signal::Noise {
            assert_eq!(rate, self.rate, "noise is only known at its own rate");
            let first = (start * f64::from(rate)).round() as usize;
            let quantized = self.quantized(16);
            return (first..first + frames)
                .map(|frame| quantized[frame * self.channels + channel] as f64 / 32_768.0)
                .collect();
        }
        (0..frames)
            .map(|n| self.value(start + n as f64 / f64::from(rate), channel))
            .collect()
    }

    /// The interleaved samples `generate.py` wrote at `bits` bits.
    pub(crate) fn quantized(&self, bits: u32) -> Vec<i64> {
        if self.signal == Signal::Noise {
            assert_eq!(bits, 16, "noise is only written at 16 bits");
            return noise(self.frames * self.channels);
        }
        let scale = (1_u64 << (bits - 1)) as f64;
        (0..self.frames)
            .flat_map(|n| {
                let t = n as f64 / f64::from(self.rate);
                (0..self.channels).map(move |channel| (t, channel))
            })
            .map(|(t, channel)| (self.value(t, channel) * scale + 0.5).floor() as i64)
            .collect()
    }
}

fn sweep(t: f64, channel: usize, duration: f64) -> f64 {
    use std::f64::consts::PI;
    let f0 = SWEEP_F0[channel];
    let f1 = 4.0 * f0;
    let phase = 2.0 * PI * (f0 * t + (f1 - f0) * t * t / (2.0 * duration))
        + PI / 2.0
        + 0.5 * channel as f64;
    SWEEP_AMPLITUDE * phase.sin()
}

/// The tune of `notes` at `t` seconds.
pub(crate) fn melody(t: f64, notes: &[i32]) -> f64 {
    use std::f64::consts::PI;
    let index = (t / NOTE_SECONDS).floor();
    let note = notes[index as usize % notes.len()];
    let frequency = 440.0 * 2.0_f64.powf(f64::from(note - 69) / 12.0);
    let local = t - index * NOTE_SECONDS;
    let envelope = (local / 0.01)
        .min((NOTE_SECONDS - local) / 0.01)
        .clamp(0.0, 1.0);
    let w = 2.0 * PI * frequency * local;
    MELODY_AMPLITUDE * envelope * (w.sin() + 0.5 * (2.0 * w).sin() + 0.25 * (3.0 * w).sin()) / 1.75
}

fn noise(samples: usize) -> Vec<i64> {
    let mut state = NOISE_SEED;
    (0..samples)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            i64::from(((state >> 16) as u16 as i16) >> 1)
        })
        .collect()
}

/// One of the inputs, as `generate.py` lists it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Input {
    pub(crate) name: &'static str,
    pub(crate) clip: Clip,
}

const fn input(
    name: &'static str,
    signal: Signal,
    rate: u32,
    channels: usize,
    frames: usize,
) -> Input {
    Input {
        name,
        clip: Clip {
            signal,
            rate,
            channels,
            frames,
        },
    }
}

use Signal::{
    Melody,
    Noise,
    Sweep,
};

pub(crate) const INPUTS: &[Input] = &[
    input("pcm-s16.wav", Sweep, 44_100, 2, 4_410),
    input("pcm-s24.wav", Sweep, 44_100, 2, 4_410),
    input("pcm-s32.wav", Sweep, 22_050, 1, 2_205),
    input("pcm-f32.wav", Sweep, 22_050, 1, 2_205),
    input("pcm-u8.wav", Sweep, 22_050, 1, 2_205),
    input("pcm-51.wav", Sweep, 22_050, 6, 2_205),
    input("pcm-s16.aiff", Sweep, 44_100, 2, 4_410),
    input("pcm-s24.aiff", Sweep, 22_050, 1, 2_205),
    input("pcm-sowt.aifc", Sweep, 22_050, 1, 2_205),
    input("flac-16.flac", Sweep, 44_100, 2, 44_100),
    input("flac-24-96k.flac", Sweep, 96_000, 2, 24_000),
    input("flac-24-192k.flac", Sweep, 192_000, 2, 48_000),
    input("flac-51.flac", Sweep, 48_000, 6, 12_000),
    input("flac-32.flac", Sweep, 22_050, 1, 4_410),
    input("flac-variable.flac", Sweep, 48_000, 2, 24_000),
    input("noise.flac", Noise, 44_100, 1, 11_025),
    input("sweep-long.flac", Sweep, 22_050, 1, 154_350),
    input("alac-16.m4a", Sweep, 44_100, 2, 22_050),
    input("alac-24.m4a", Sweep, 48_000, 2, 6_000),
    input("alac-mono.m4a", Sweep, 22_050, 1, 11_025),
    input("alac-51.m4a", Sweep, 48_000, 6, 4_800),
    input("wavpack.wv", Sweep, 44_100, 2, 22_050),
    input("mp3-cbr.mp3", Sweep, 44_100, 2, 44_100),
    input("mp3-vbr.mp3", Sweep, 44_100, 2, 44_100),
    input("mp3-vbr-unindexed.mp3", Sweep, 44_100, 2, 88_200),
    input("noise.mp3", Noise, 44_100, 1, 44_100),
    input("aac.aac", Sweep, 44_100, 2, 44_100),
    input("aac.m4a", Sweep, 44_100, 2, 44_100),
    input("aac-51.m4a", Sweep, 48_000, 6, 24_000),
    input("aac-51.aac", Sweep, 48_000, 6, 24_000),
    input("aac-pce.aac", Sweep, 44_100, 2, 4_410),
    input("aac-51-pce.aac", Sweep, 48_000, 6, 4_800),
    input("he-aac.m4a", Sweep, 44_100, 2, 44_100),
    input("he-aac.aac", Sweep, 44_100, 2, 44_100),
    input("he-aac-v2.m4a", Melody, 44_100, 2, 308_700),
    input("he-aac-v2.aac", Melody, 44_100, 2, 44_100),
    input("vorbis-mono.ogg", Sweep, 44_100, 1, 44_100),
    input("vorbis-stereo.ogg", Sweep, 44_100, 2, 44_100),
    input("vorbis-51.ogg", Sweep, 48_000, 6, 24_000),
    input("opus-stereo.opus", Sweep, 48_000, 2, 48_000),
    input("opus-51.opus", Sweep, 48_000, 6, 24_000),
    input("opus.m4a", Sweep, 48_000, 2, 48_000),
    input("opus-51.m4a", Sweep, 48_000, 6, 24_000),
    input("speex.spx", Sweep, 16_000, 1, 16_000),
    input("melody.flac", Melody, 11_025, 1, 88_200),
    input("melody.opus", Melody, 48_000, 2, 624_000),
];

/// The input named `name`.
pub(crate) fn find_input(name: &str) -> &'static Input {
    INPUTS
        .iter()
        .find(|input| input.name == name)
        .unwrap_or_else(|| panic!("no input {name}"))
}

impl Input {
    pub(crate) fn path(&self) -> PathBuf {
        assets().join(self.name)
    }
}

/// Runs one of FFmpeg's programs, failing the test when it is missing or fails.
fn run_tool(program: &str, args: &[&OsStr]) -> Vec<u8> {
    let output = match Command::new(program).args(args).output() {
        Ok(output) => output,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => panic!(
            "transcoding tests read audio back with FFmpeg's `{program}` program, which is not \
             on PATH"
        ),
        Err(error) => panic!("`{program}` could not run: {error}"),
    };
    assert!(
        output.status.success(),
        "`{program} {}` failed: {}",
        args.iter()
            .map(|arg| arg.to_string_lossy())
            .collect::<Vec<_>>()
            .join(" "),
        String::from_utf8_lossy(&output.stderr)
    );
    output.stdout
}

/// An audio file's first audio stream, as `ffprobe` reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Probed {
    /// The demuxer's names, such as `mov,mp4,m4a,3gp,3g2,mj2` or `ogg`.
    pub(crate) container: String,
    pub(crate) codec: String,
    pub(crate) sample_rate: u32,
    pub(crate) channels: usize,
    /// The bits per sample of integer audio, when the stream records them.
    pub(crate) bits: Option<u32>,
    /// The codec's profile, such as `HE-AAC`, where it has one.
    pub(crate) profile: Option<String>,
}

/// `path` as the input of one of FFmpeg's programs, read with the demuxer it detects or with
/// `demuxer`, which a stream too short for detection needs.
fn input_args<'a>(path: &'a Path, demuxer: Option<&'a str>) -> Vec<&'a OsStr> {
    let mut args: Vec<&OsStr> =
        demuxer.map_or_else(Vec::new, |demuxer| vec!["-f".as_ref(), demuxer.as_ref()]);
    args.extend(["-i".as_ref(), path.as_os_str()]);
    args
}

pub(crate) fn probe(path: &Path, demuxer: Option<&str>) -> Probed {
    let stdout = run_tool(
        "ffprobe",
        &[
            &["-v".as_ref(), "error".as_ref()],
            input_args(path, demuxer).as_slice(),
            &[
                "-select_streams".as_ref(),
                "a:0".as_ref(),
                "-show_entries".as_ref(),
                "format=format_name:stream=codec_name,profile,sample_rate,channels,bits_per_raw_sample,bits_per_sample"
                    .as_ref(),
                "-of".as_ref(),
                "json".as_ref(),
            ],
        ]
        .concat(),
    );
    let json: serde_json::Value = serde_json::from_slice(&stdout).expect("ffprobe writes JSON");
    let stream = &json["streams"][0];
    let number = |value: &serde_json::Value| -> Option<u64> {
        value
            .as_u64()
            .or_else(|| value.as_str().and_then(|text| text.parse().ok()))
            .filter(|number| *number > 0)
    };
    Probed {
        container: json["format"]["format_name"]
            .as_str()
            .expect("a format name")
            .to_string(),
        codec: stream["codec_name"]
            .as_str()
            .unwrap_or_else(|| panic!("{} has no audio stream", path.display()))
            .to_string(),
        sample_rate: number(&stream["sample_rate"]).expect("a sample rate") as u32,
        channels: number(&stream["channels"]).expect("a channel count") as usize,
        bits: number(&stream["bits_per_raw_sample"])
            .or_else(|| number(&stream["bits_per_sample"]))
            .map(|bits| bits as u32),
        profile: stream["profile"].as_str().map(str::to_string),
    }
}

/// An audio file's first audio stream decoded by `ffmpeg`, as interleaved 32-bit samples.
#[derive(Debug, Clone)]
pub(crate) struct Decoded {
    pub(crate) rate: u32,
    pub(crate) channels: usize,
    pub(crate) samples: Vec<i32>,
}

pub(crate) fn decode(path: &Path, demuxer: Option<&str>) -> Decoded {
    let probed = probe(path, demuxer);
    let stdout = run_tool(
        "ffmpeg",
        &[
            &["-nostdin".as_ref(), "-v".as_ref(), "error".as_ref()],
            input_args(path, demuxer).as_slice(),
            &[
                "-map".as_ref(),
                "0:a:0".as_ref(),
                "-f".as_ref(),
                "s32le".as_ref(),
                "-c:a".as_ref(),
                "pcm_s32le".as_ref(),
                "-".as_ref(),
            ],
        ]
        .concat(),
    );
    Decoded {
        rate: probed.sample_rate,
        channels: probed.channels,
        samples: stdout
            .as_chunks::<4>()
            .0
            .iter()
            .map(|bytes| i32::from_le_bytes(*bytes))
            .collect(),
    }
}

impl Decoded {
    pub(crate) fn frames(&self) -> usize {
        self.samples.len() / self.channels
    }

    /// `channel`'s samples in [-1, 1).
    pub(crate) fn channel(&self, channel: usize) -> Vec<f64> {
        self.samples
            .iter()
            .skip(channel)
            .step_by(self.channels)
            .map(|sample| f64::from(*sample) / 2_147_483_648.0)
            .collect()
    }

    /// The samples at `bits` bits, failing on any with bits below them set.
    pub(crate) fn at_bits(&self, bits: u32) -> Vec<i64> {
        let shift = 32 - bits;
        self.samples
            .iter()
            .enumerate()
            .map(|(index, sample)| {
                assert_eq!(
                    sample & ((1_i64 << shift) - 1) as i32,
                    0,
                    "sample {index} has more than {bits} bits"
                );
                i64::from(*sample >> shift)
            })
            .collect()
    }
}

/// The ratio of `reference`'s power to that of its difference from `actual`, in decibels, over
/// their common length.
pub(crate) fn snr_db(actual: &[f64], reference: &[f64]) -> f64 {
    let (signal, error) =
        actual
            .iter()
            .zip(reference)
            .fold((0.0, 0.0), |(signal, error), (actual, reference)| {
                (
                    signal + reference * reference,
                    error + (actual - reference) * (actual - reference),
                )
            });
    10.0 * (signal / error.max(f64::MIN_POSITIVE)).log10()
}

/// How many samples later than `reference` its content sits in `actual`, within `max_lag`: the
/// shift that best correlates the two over a window from the middle of `reference`.
pub(crate) fn lag(actual: &[f64], reference: &[f64], max_lag: usize) -> isize {
    const WINDOW: usize = 4_096;
    let window = WINDOW.min(reference.len() / 2);
    let start = (reference.len() - window) / 2;
    let reference = &reference[start..start + window];
    let max_lag = max_lag as isize;
    (-max_lag..=max_lag)
        .filter(|shift| {
            let from = start as isize + shift;
            from >= 0 && from as usize + window <= actual.len()
        })
        .max_by(|a, b| {
            let score = |shift: isize| {
                let from = (start as isize + shift) as usize;
                actual[from..from + window]
                    .iter()
                    .zip(reference)
                    .map(|(a, b)| a * b)
                    .sum::<f64>()
            };
            score(*a).total_cmp(&score(*b))
        })
        .expect("some shift fits")
}

/// How decoded audio's length relates to the part of an input it was made from. Audio that
/// doesn't hold exactly that part holds it after its encoder's priming, and then up to
/// [`MAX_PADDING`] frames of padding: what a container without gapless information keeps.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Length {
    /// Every frame of the part, and nothing else.
    Exact,
    /// The part after exactly this many frames of priming.
    Primed(usize),
    /// The part after up to this many frames of priming.
    Padded(usize),
}

/// How decoded audio's samples relate to those of the part of an input it was made from.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Fidelity {
    /// The input's own samples, at this many bits.
    Exact(u32),
    /// The input's signal rounded to this many bits, each sample within one step of it.
    Rounded(u32),
    /// The input's signal at least this many decibels above the difference from it, on every
    /// channel, over the whole part and over each half second of it.
    Lossy(f64),
    /// `ffmpeg`'s decode of the input at least this many decibels above the difference from it,
    /// on every channel: what a lossless encode of a lossy input keeps, within how far decoders
    /// differ.
    Decoded(f64),
}

/// The most frames a lossy codec's priming shifts audio by in the outputs tested here: HE-AAC's.
pub(crate) const MAX_PRIMING: usize = 3_587;
/// The longest frame of the lossy codecs tested here.
pub(crate) const MAX_FRAME: usize = 2_048;
/// The most frames of padding a lossy codec ends its audio with in the outputs tested here:
/// HE-AAC's encoder ends a stream at least the 962 frames its decoders delay their output by
/// past its input, and then fills out its last frame.
pub(crate) const MAX_PADDING: usize = 962 + MAX_FRAME;
/// The low-frequency channel of 5.1 audio, in file order.
const LFE: usize = 3;

/// Checks `decoded` against the `frames` frames of `input` from its frame `first`, resampled to
/// the decoded rate. `label` names the audio in failures.
pub(crate) fn assert_audio(
    label: &str,
    decoded: &Decoded,
    input: &Input,
    (first, frames): (usize, usize),
    length: Length,
    fidelity: Fidelity,
) {
    let clip = input.clip;
    assert_eq!(decoded.channels, clip.channels, "{label}: channels");
    let expected_frames =
        (frames as u64 * u64::from(decoded.rate)).div_ceil(u64::from(clip.rate)) as usize;
    let start = first as f64 / f64::from(clip.rate);
    let references: Vec<Vec<f64>> = (0..clip.channels)
        .map(|channel| match clip.signal {
            Signal::Noise if decoded.rate != clip.rate => Vec::new(),
            _ => clip.channel(channel, decoded.rate, start, expected_frames),
        })
        .collect();

    // The priming that leads the part, as the first channel's content places it; the
    // low-frequency channel's few cycles can't tell a lag of a frame or two.
    let lossy = matches!(fidelity, Fidelity::Lossy(_) | Fidelity::Decoded(_));
    let placed = lossy || matches!(length, Length::Padded(_));
    let leads: Vec<Option<isize>> = (0..clip.channels)
        .map(|channel| {
            let lfe = clip.channels == 6 && channel == LFE;
            (placed && !lfe && !references[channel].is_empty())
                .then(|| lag(&decoded.channel(channel), &references[channel], MAX_PRIMING))
        })
        .collect();
    let lead = match length {
        Length::Exact => 0,
        Length::Primed(frames) => frames,
        Length::Padded(max) => {
            let lead = leads[0].expect("the first channel places the priming");
            assert!(
                (0..=max as isize).contains(&lead),
                "{label}: {lead} frames of priming, not at most {max}"
            );
            lead as usize
        }
    };
    if lossy {
        for (channel, measured) in leads.iter().enumerate() {
            if let Some(measured) = measured {
                assert_eq!(
                    *measured, lead as isize,
                    "{label}: channel {channel} lags {measured} frames, not {lead}"
                );
            }
        }
    }
    match length {
        Length::Exact => assert_eq!(decoded.frames(), expected_frames, "{label}: frames"),
        Length::Primed(_) | Length::Padded(_) => {
            let tail = decoded.frames() as isize - (lead + expected_frames) as isize;
            assert!(
                (0..=MAX_PADDING as isize).contains(&tail),
                "{label}: {} frames hold {lead} of priming and {expected_frames} of the part, \
                 leaving {tail}",
                decoded.frames()
            );
        }
    }

    let window = |samples: Vec<f64>| samples[lead..lead + expected_frames].to_vec();
    match fidelity {
        Fidelity::Exact(bits) => {
            assert_eq!(decoded.rate, clip.rate, "{label}: rate");
            let expected = &clip.quantized(bits)[first * clip.channels..][..frames * clip.channels];
            let actual = &decoded.at_bits(bits)[lead * clip.channels..];
            if let Some(index) = (0..expected.len()).find(|&i| actual.get(i) != Some(&expected[i]))
            {
                panic!(
                    "{label}: sample {index} is {:?}, not {}",
                    actual.get(index),
                    expected[index]
                );
            }
        }
        Fidelity::Rounded(bits) => {
            let actual = &decoded.at_bits(bits)[lead * clip.channels..];
            let scale = (1_u64 << (bits - 1)) as f64;
            for (channel, reference) in references.iter().enumerate() {
                for (frame, value) in reference.iter().enumerate() {
                    let sample = actual[frame * clip.channels + channel];
                    let ideal = value * scale;
                    assert!(
                        (sample as f64 - ideal).abs() <= 1.0,
                        "{label}: channel {channel} frame {frame} is {sample}, not about {ideal}"
                    );
                }
            }
        }
        Fidelity::Lossy(min_snr_db) => {
            let half_second = decoded.rate as usize / 2;
            for (channel, reference) in references.iter().enumerate() {
                let actual = window(decoded.channel(channel));
                let snr = snr_db(&actual, reference);
                assert!(
                    snr >= min_snr_db,
                    "{label}: channel {channel} is {snr:.1} dB above its error, not {min_snr_db}"
                );
                if clip.channels == 6 && channel == LFE {
                    continue;
                }
                for (index, (actual, reference)) in actual
                    .chunks(half_second)
                    .zip(reference.chunks(half_second))
                    .enumerate()
                {
                    let snr = snr_db(actual, reference);
                    assert!(
                        snr >= min_snr_db - 10.0,
                        "{label}: channel {channel} from {:.1} s is {snr:.1} dB above its error",
                        index as f64 / 2.0
                    );
                }
            }
        }
        Fidelity::Decoded(min_snr_db) => {
            let source = decode(&input.path(), None);
            assert_eq!(decoded.rate, source.rate, "{label}: rate");
            for channel in 0..clip.channels {
                let reference = &source.channel(channel)[lead + first..][..expected_frames];
                let snr = snr_db(&window(decoded.channel(channel)), reference);
                assert!(
                    snr >= min_snr_db,
                    "{label}: channel {channel} is {snr:.1} dB above its difference from the \
                     input's decode, not {min_snr_db}"
                );
            }
        }
    }
}
