#!/usr/bin/env python3
"""Writes the transcoding test inputs into this directory and records how in PROVENANCE.md.

The signals are the ones `services::transcoding::testing::signal` synthesizes; keep the two in
step. Run from anywhere: `python3 generate.py`. Needs ffmpeg, ffprobe, lame, flac, wavpack,
Monkey's Audio's mac, speexenc and fdkaac on PATH.
"""

import math
import os
import shlex
import struct
import subprocess
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))

# The sweep's starting frequency on each channel, in file order; each sweeps up to four times it.
SWEEP_F0 = [200.0, 300.0, 450.0, 60.0, 650.0, 800.0]
SWEEP_AMPLITUDE = 0.5
MELODY = [60, 64, 67, 72, 62, 65, 69, 74, 57, 60, 64, 69, 55, 59, 62, 67, 53, 57, 60, 65]
NOTE_SECONDS = 0.4
MELODY_AMPLITUDE = 0.3
NOISE_SEED = 0x2545F491


def sweep(t, channel, duration):
    f0 = SWEEP_F0[channel]
    f1 = 4.0 * f0
    phase = (
        2.0 * math.pi * (f0 * t + (f1 - f0) * t * t / (2.0 * duration))
        + math.pi / 2.0
        + 0.5 * channel
    )
    return SWEEP_AMPLITUDE * math.sin(phase)


def melody(t, notes):
    index = math.floor(t / NOTE_SECONDS)
    note = notes[index % len(notes)]
    frequency = 440.0 * 2.0 ** ((note - 69) / 12.0)
    local = t - index * NOTE_SECONDS
    envelope = max(0.0, min(1.0, local / 0.01, (NOTE_SECONDS - local) / 0.01))
    w = 2.0 * math.pi * frequency * local
    return (
        MELODY_AMPLITUDE
        * envelope
        * (math.sin(w) + 0.5 * math.sin(2.0 * w) + 0.25 * math.sin(3.0 * w))
        / 1.75
    )


def quantize(value, bits):
    return math.floor(value * float(1 << (bits - 1)) + 0.5)


def noise_samples(frames, channels):
    state = NOISE_SEED
    out = []
    for _ in range(frames * channels):
        state ^= (state << 13) & 0xFFFFFFFF
        state ^= state >> 17
        state ^= (state << 5) & 0xFFFFFFFF
        value = (state >> 16) & 0xFFFF
        if value >= 0x8000:
            value -= 0x10000
        out.append(value >> 1)
    return out


def signal_samples(kind, rate, channels, frames):
    """Interleaved samples in [-1, 1) of `kind` at `rate`."""
    duration = frames / rate
    out = []
    for n in range(frames):
        t = n / rate
        for channel in range(channels):
            if kind == "sweep":
                out.append(sweep(t, channel, duration))
            elif kind == "melody":
                out.append(melody(t, MELODY))
            else:
                raise ValueError(kind)
    return out


def raw_pcm(kind, rate, channels, frames, sample_format):
    """Interleaved little-endian PCM of `kind` in `sample_format` (s16, s24, s32, f32 or u8)."""
    if kind == "noise":
        assert sample_format == "s16"
        return struct.pack(f"<{frames * channels}h", *noise_samples(frames, channels))
    values = signal_samples(kind, rate, channels, frames)
    if sample_format == "s16":
        return struct.pack(f"<{len(values)}h", *(quantize(v, 16) for v in values))
    if sample_format == "s24":
        return b"".join(struct.pack("<i", quantize(v, 24))[:3] for v in values)
    if sample_format == "s32":
        return struct.pack(f"<{len(values)}i", *(quantize(v, 32) for v in values))
    if sample_format == "f32":
        return struct.pack(f"<{len(values)}f", *values)
    if sample_format == "u8":
        return bytes(quantize(v, 8) + 128 for v in values)
    raise ValueError(sample_format)


FFMPEG_RAW = {"s16": "s16le", "s24": "s24le", "s32": "s32le", "f32": "f32le", "u8": "u8"}
LAYOUTS = {1: "mono", 2: "stereo", 6: "5.1"}


def ffmpeg_input(raw, rate, channels, sample_format):
    return [
        "ffmpeg", "-nostdin", "-y", "-v", "error",
        "-f", FFMPEG_RAW[sample_format], "-ar", str(rate), "-ch_layout", LAYOUTS[channels],
        "-i", raw,
    ]


FFMPEG_OUTPUT = ["-map_metadata", "-1", "-fflags", "+bitexact", "-flags:a", "+bitexact"]


# name: (signal, rate, channels, frames, raw format, encoder, encoder arguments). A retimed
# fixture's arguments name the fixture it copies, which comes before it, and the factor. A spliced
# fixture's are two constant MP3 bitrates in kbps and how many frames of the first lead it. A
# FLAC-in-MP4 fixture's are flac's arguments and the time in seconds that FFmpeg's edit starts it
# from.
FIXTURES = {
    "pcm-s16.wav": ("sweep", 44100, 2, 4410, "s16", "ffmpeg", ["-c:a", "pcm_s16le"]),
    "pcm-s24.wav": ("sweep", 44100, 2, 4410, "s24", "ffmpeg", ["-c:a", "pcm_s24le"]),
    "pcm-s32.wav": ("sweep", 22050, 1, 2205, "s32", "ffmpeg", ["-c:a", "pcm_s32le"]),
    "pcm-f32.wav": ("sweep", 22050, 1, 2205, "f32", "ffmpeg", ["-c:a", "pcm_f32le"]),
    "pcm-u8.wav": ("sweep", 22050, 1, 2205, "u8", "ffmpeg", ["-c:a", "pcm_u8"]),
    "pcm-51.wav": ("sweep", 22050, 6, 2205, "s16", "ffmpeg", ["-c:a", "pcm_s16le"]),
    "pcm-s16.aiff": ("sweep", 44100, 2, 4410, "s16", "ffmpeg", ["-c:a", "pcm_s16be"]),
    "pcm-s24.aiff": ("sweep", 22050, 1, 2205, "s24", "ffmpeg", ["-c:a", "pcm_s24be"]),
    "pcm-sowt.aifc": ("sweep", 22050, 1, 2205, "s16", "ffmpeg", ["-c:a", "pcm_s16le", "-f", "aiff"]),
    "flac-16.flac": ("sweep", 44100, 2, 44100, "s16", "flac", []),
    "flac-24-96k.flac": ("sweep", 96000, 2, 24000, "s24", "flac", []),
    "flac-24-192k.flac": ("sweep", 192000, 2, 48000, "s24", "flac", []),
    "flac-51.flac": ("sweep", 48000, 6, 12000, "s16", "flac", []),
    "flac-32.flac": ("sweep", 22050, 1, 4410, "s32", "flac", []),
    "flac-variable.flac": ("sweep", 48000, 2, 24000, "s16", "flac", ["--blocksize=1024"]),
    "flac-long-blocks.flac": ("sweep", 8000, 1, 56000, "s16", "flac", ["--blocksize=32768", "--lax", "-T", "TITLE=flac-long-blocks", "-T", "ARTIST=Artist", "-T", "ALBUM=Album"]),
    "flac-edited.m4a": ("sweep", 8000, 1, 16000, "s16", "flac-mp4", [["--blocksize=2640"], "0.329"]),
    "noise.flac": ("noise", 44100, 1, 11025, "s16", "flac", []),
    "sweep-long.flac": ("sweep", 22050, 1, 154350, "s16", "flac", []),
    "alac-16.m4a": ("sweep", 44100, 2, 22050, "s16", "ffmpeg", ["-c:a", "alac", "-f", "ipod"]),
    "alac-24.m4a": ("sweep", 48000, 2, 6000, "s24", "ffmpeg", ["-c:a", "alac", "-sample_fmt", "s32p", "-f", "ipod"]),
    "alac-mono.m4a": ("sweep", 22050, 1, 11025, "s16", "ffmpeg", ["-c:a", "alac", "-f", "ipod"]),
    "alac-51.m4a": ("sweep", 48000, 6, 4800, "s16", "ffmpeg", ["-c:a", "alac", "-f", "ipod"]),
    "alac-8k.m4a": ("sweep", 8000, 1, 15232, "s16", "ffmpeg", ["-c:a", "alac", "-frame_size", "4096", "-metadata", "title=alac-8k", "-metadata", "artist=Artist", "-metadata", "album=Album", "-f", "ipod"]),
    "alac-16k.m4a": ("sweep", 16000, 1, 15232, "s16", "ffmpeg", ["-c:a", "alac", "-frame_size", "4096", "-f", "ipod"]),
    "wavpack.wv": ("sweep", 44100, 2, 22050, "s16", "wavpack", []),
    "ape-16.ape": ("sweep", 44100, 2, 22050, "s16", "mac", ["-c3000"]),
    "ape-24.ape": ("sweep", 48000, 2, 6000, "s24", "mac", ["-c4000"]),
    "ape-long.ape": ("sweep", 22050, 1, 154350, "s16", "mac", ["-c2000"]),
    "mp3-cbr.mp3": ("sweep", 44100, 2, 44100, "s16", "lame", ["-b", "128", "--cbr"]),
    "mp3-vbr.mp3": ("sweep", 44100, 2, 44100, "s16", "lame", ["-V", "4"]),
    "mp3-vbr-unindexed.mp3": ("sweep", 44100, 2, 88200, "s16", "lame", ["-V", "4", "-t"]),


    "mp3-untagged.mp3": ("sweep", 44100, 2, 44100, "s16", "splice", [320, 96, 20]),
    "noise.mp3": ("noise", 44100, 1, 44100, "s16", "lame", ["-b", "96", "--cbr"]),
    "aac.aac": ("sweep", 44100, 2, 44100, "s16", "ffmpeg", ["-c:a", "aac", "-b:a", "128k", "-f", "adts"]),
    "aac.m4a": ("sweep", 44100, 2, 44100, "s16", "ffmpeg", ["-c:a", "aac", "-b:a", "128k", "-metadata", "title=fixture", "-f", "ipod"]),
    "aac-51.m4a": ("sweep", 48000, 6, 24000, "s16", "ffmpeg", ["-c:a", "aac", "-b:a", "256k", "-f", "ipod"]),
    "aac-51.aac": ("sweep", 48000, 6, 24000, "s16", "ffmpeg", ["-c:a", "aac", "-b:a", "256k", "-f", "adts"]),
    "aac-pce.aac": ("sweep", 44100, 2, 4410, "s16", "ffmpeg", ["-c:a", "aac", "-b:a", "128k", "-aac_pce", "1", "-f", "adts"]),
    "aac-51-pce.aac": ("sweep", 48000, 6, 4800, "s16", "ffmpeg", ["-c:a", "aac", "-b:a", "256k", "-aac_pce", "1", "-f", "adts"]),
    "aac-long.m4a": ("sweep", 22050, 1, 143325, "s16", "ffmpeg", ["-c:a", "aac", "-b:a", "48k", "-f", "ipod"]),
    "aac-long.aac": ("sweep", 22050, 1, 143325, "s16", "ffmpeg", ["-c:a", "aac", "-b:a", "48k", "-f", "adts"]),
    "he-aac.m4a": ("sweep", 44100, 2, 44100, "s16", "fdkaac", ["-p", "5", "-b", "48000", "-G", "1"]),
    "he-aac-88k.m4a": ("sweep", 44100, 2, 44100, "s16", "retime", ["he-aac.m4a", 4]),
    "he-aac.aac": ("sweep", 44100, 2, 44100, "s16", "fdkaac", ["-p", "5", "-b", "48000", "-f", "2"]),
    "he-aac-v2.m4a": ("melody", 44100, 2, 308700, "s16", "fdkaac", ["-p", "29", "-b", "24000", "-G", "1"]),
    "he-aac-v2.aac": ("melody", 44100, 2, 44100, "s16", "fdkaac", ["-p", "29", "-b", "24000", "-f", "2"]),
    "vorbis-mono.ogg": ("sweep", 44100, 1, 44100, "s16", "ffmpeg", ["-c:a", "libvorbis", "-q:a", "4", "-f", "ogg"]),
    "vorbis-stereo.ogg": ("sweep", 44100, 2, 44100, "s16", "ffmpeg", ["-c:a", "libvorbis", "-q:a", "4", "-f", "ogg"]),
    "vorbis-51.ogg": ("sweep", 48000, 6, 24000, "s16", "ffmpeg", ["-c:a", "libvorbis", "-q:a", "2", "-f", "ogg"]),
    "flac.ogg": ("sweep", 44100, 2, 44100, "s16", "ffmpeg", ["-c:a", "flac", "-metadata", "title=flac-ogg", "-metadata", "artist=Artist", "-metadata", "album=Album", "-f", "ogg"]),
    "opus-stereo.opus": ("sweep", 48000, 2, 48000, "s16", "ffmpeg", ["-c:a", "libopus", "-b:a", "96k", "-f", "ogg"]),
    "opus-51.opus": ("sweep", 48000, 6, 24000, "s16", "ffmpeg", ["-c:a", "libopus", "-b:a", "192k", "-mapping_family", "1", "-apply_phase_inv", "0", "-f", "ogg"]),
    "opus.m4a": ("sweep", 48000, 2, 48000, "s16", "ffmpeg", ["-c:a", "libopus", "-b:a", "96k", "-f", "mp4"]),
    "opus-51.m4a": ("sweep", 48000, 6, 24000, "s16", "ffmpeg", ["-c:a", "libopus", "-b:a", "192k", "-mapping_family", "1", "-apply_phase_inv", "0", "-f", "mp4"]),
    "speex.spx": ("sweep", 16000, 1, 16000, "s16", "speexenc", ["-w"]),
    "melody.flac": ("melody", 11025, 1, 88200, "s16", "flac", []),
    "melody.opus": ("melody", 48000, 2, 624000, "s16", "ffmpeg", ["-c:a", "libopus", "-b:a", "24k", "-f", "ogg"]),
}


def run(command, log):
    log.append(" ".join(shlex.quote(part) for part in command))
    subprocess.run(command, check=True)


def wav_header(rate, channels, data_len):
    return (
        b"RIFF" + struct.pack("<I", 36 + data_len) + b"WAVEfmt "
        + struct.pack("<IHHIIHH", 16, 1, channels, rate, rate * channels * 2, channels * 2, 16)
        + b"data" + struct.pack("<I", data_len)
    )


def encode(name, spec, scratch):
    signal, rate, channels, frames, sample_format, encoder, args = spec
    out = os.path.join(HERE, name)
    commands = []
    if encoder == "retime":
        retime(os.path.join(HERE, args[0]), out, args[1])
        return [f"{args[0]} with its media timescale and times multiplied by {args[1]}, by "
                f"{os.path.basename(__file__)}"]
    raw = os.path.join(scratch, name + ".raw")
    with open(raw, "wb") as file:
        file.write(raw_pcm(signal, rate, channels, frames, sample_format))
    if encoder == "ffmpeg":
        run(ffmpeg_input(raw, rate, channels, sample_format) + FFMPEG_OUTPUT + args + [out], commands)
    elif encoder == "flac":
        run(flac(raw, rate, channels, sample_format, args, out), commands)
    elif encoder == "flac-mp4":
        flac_args, start = args
        native = os.path.join(scratch, name + ".flac")
        run(flac(raw, rate, channels, sample_format, flac_args, native), commands)
        run([
            "ffmpeg", "-nostdin", "-y", "-v", "error", "-ss", start, "-i", native,
            *FFMPEG_OUTPUT, "-c:a", "copy", "-f", "mp4", out,
        ], commands)
    elif encoder == "lame":
        run(lame(raw, rate, channels, args, out), commands)
    elif encoder == "splice":
        first, rest, lead = args
        parts = []
        for kbps in (first, rest):
            part = os.path.join(scratch, f"{name}.{kbps}.mp3")
            # Without the bit reservoir each frame stands alone, and without a resample both
            # streams keep the input's rate.
            options = ["-b", str(kbps), "--cbr", "--nores", "-t", "--resample", str(rate / 1000)]
            run(lame(raw, rate, channels, options, part), commands)
            with open(part, "rb") as file:
                parts.append(mp3_frames(file.read()))
        with open(out, "wb") as file:
            file.write(b"".join(parts[0][:lead] + parts[1][lead:]))
        commands.append(f"then the first {lead} frames of the {first} kbps stream and the rest of "
                        f"the {rest} kbps one, by {os.path.basename(__file__)}")
    elif encoder == "wavpack":
        run([
            "wavpack", "-q", "-y", f"--raw-pcm={rate},16s,{channels},le", raw, "-o", out,
        ], commands)
    elif encoder == "mac":
        wav = raw + ".wav"
        run(ffmpeg_input(raw, rate, channels, sample_format) + FFMPEG_OUTPUT + [
            "-c:a", f"pcm_{FFMPEG_RAW[sample_format]}", wav,
        ], commands)
        run(["mac", wav, out, *args], commands)
    elif encoder == "fdkaac":
        run([
            "fdkaac", "-S", "--no-timestamp", "-R", f"--raw-channels={channels}",
            f"--raw-rate={rate}", "--raw-format=S16L", *args, "-o", out, raw,
        ], commands)
    elif encoder == "speexenc":
        wav = raw + ".wav"
        with open(raw, "rb") as source, open(wav, "wb") as target:
            data = source.read()
            target.write(wav_header(rate, channels, len(data)) + data)
        run(["speexenc", *args, wav, out], commands)
    else:
        raise ValueError(encoder)
    if name == "aac.m4a":
        add_itunsmpb(out, frames)
        commands.append(f"then an iTunSMPB freeform atom, written by {os.path.basename(__file__)}")
    if name == "flac-variable.flac":
        wide = os.path.join(scratch, "wide.flac")
        run(flac(raw, rate, channels, sample_format, ["--blocksize=4096"], wide), commands)
        mix_blocks(out, wide, 4096)
        commands.append(
            f"then each run of 4096 samples taken by turns from the two, starting with the "
            f"first's frames, and every frame numbered by its first sample, as variable blocking "
            f"numbers them, by {os.path.basename(__file__)}"
        )
    return commands


def crc8(data):
    crc = 0
    for byte in data:
        crc ^= byte
        for _ in range(8):
            crc = ((crc << 1) ^ 0x07) & 0xFF if crc & 0x80 else (crc << 1) & 0xFF
    return crc


def crc16(data):
    crc = 0
    for byte in data:
        crc ^= byte << 8
        for _ in range(8):
            crc = ((crc << 1) ^ 0x8005) & 0xFFFF if crc & 0x8000 else (crc << 1) & 0xFFFF
    return crc


def coded_number(number):
    """`number` in the UTF-8-like coding of FLAC frame headers."""
    if number < 0x80:
        return bytes([number])
    continuations = next(n for n in range(1, 7) if number < 1 << (5 * n + 6))
    lead = (0xFF00 >> (continuations + 1)) & 0xFF
    out = [lead | (number >> (6 * continuations))]
    out += [0x80 | ((number >> (6 * index)) & 0x3F) for index in reversed(range(continuations))]
    return bytes(out)


def flac_frames(path):
    """The STREAMINFO block and the frames of the fixed-blocking FLAC at `path`, each frame as
    its bytes, its header's end before the CRC-8, the length of its frame number and its block
    size. The frames' positions come from ffprobe."""
    with open(path, "rb") as file:
        data = file.read()
    positions = [int(line) for line in subprocess.run(
        ["ffprobe", "-v", "error", "-select_streams", "a:0", "-show_entries", "packet=pos",
         "-of", "csv=p=0", path],
        check=True, capture_output=True, text=True,
    ).stdout.split()]
    frames = []
    for index, start in enumerate(positions):
        end = positions[index + 1] if index + 1 < len(positions) else len(data)
        frame = data[start:end]
        assert frame[0] == 0xFF and frame[1] == 0xF8, f"a fixed-blocking frame at {start}"
        # The frame number's length, from its first byte's leading ones.
        lead = frame[4]
        length = 1 if lead < 0x80 else 8 - (lead ^ 0xFF).bit_length()
        size_code = frame[2] >> 4
        extra = {0b0110: 1, 0b0111: 2}.get(size_code, 0)
        if size_code == 0b0110:
            block = frame[4 + length] + 1
        elif size_code == 0b0111:
            block = struct.unpack(">H", frame[4 + length:6 + length])[0] + 1
        else:
            block = {0b0001: 192}.get(size_code) or (
                576 << (size_code - 2) if size_code <= 0b0101 else 256 << (size_code - 8)
            )
        rate_code = frame[2] & 0x0F
        rate_extra = {0b1100: 1, 0b1101: 2, 0b1110: 2}.get(rate_code, 0)
        frames.append((frame, 4 + length + extra + rate_extra, length, block))
    return data[:positions[0]], frames


def mix_blocks(path, other, run):
    """Rewrites the fixed-blocking FLAC at `path` as one of variable blocks: each `run` samples
    taken by turns from its frames and from those of `other`, of the same audio in another
    block size, starting with its own; every frame header's blocking bit set and its frame
    number replaced by its first sample's, with both CRCs recomputed; and STREAMINFO's block
    sizes those of the two, its frame sizes left unknown."""
    head, narrow = flac_frames(path)
    _, wide = flac_frames(other)
    sources = [narrow, wide]
    out = bytearray(head)
    # STREAMINFO follows the marker and its block's header.
    blocks = sorted({frames[0][3] for frames in sources})
    out[8:12] = struct.pack(">HH", blocks[0], blocks[-1])
    out[12:18] = bytes(6)
    starts = [[], []]
    for which, frames in enumerate(sources):
        sample = 0
        for frame in frames:
            starts[which].append((sample, frame))
            sample += frame[3]
    total = sum(frame[3] for frame in narrow)
    sample = 0
    while sample < total:
        which = (sample // run) % 2
        frame, header_end, length, block = next(f for s, f in starts[which] if s == sample)
        header = bytearray(frame[:4]) + coded_number(sample)
        header[1] |= 0x01
        header += frame[4 + length:header_end]
        header.append(crc8(header))
        body = bytearray(header) + frame[header_end + 1:-2]
        body += struct.pack(">H", crc16(body))
        out += body
        sample += block
    with open(path, "wb") as file:
        file.write(out)


def flac(raw, rate, channels, sample_format, args, out):
    bits = {"s16": "16", "s24": "24", "s32": "32"}[sample_format]
    return [
        "flac", "--silent", "--force", "-8", "--no-padding", "--no-seektable",
        "--force-raw-format", "--endian=little", "--sign=signed",
        f"--channels={channels}", f"--bps={bits}", f"--sample-rate={rate}", *args,
        "-o", out, raw,
    ]


def lame(raw, rate, channels, args, out):
    mode = "m" if channels == 1 else "j"
    return [
        "lame", "--quiet", "-r", "-s", str(rate / 1000), "--bitwidth", "16",
        "--signed", "--little-endian", "-m", mode, *args, raw, out,
    ]


def mp3_frames(data):
    """The frames of an MPEG-1 Layer III stream at 44.1 kHz with no tags."""
    bitrates = [0, 32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320]
    frames = []
    position = 0
    while position < len(data):
        header = struct.unpack(">I", data[position:position + 4])[0]
        assert header >> 21 == 0x7FF and (header >> 10) & 3 == 0, "a 44.1 kHz MPEG-1 frame"
        size = 144_000 * bitrates[(header >> 12) & 15] // 44_100 + ((header >> 9) & 1)
        frames.append(data[position:position + size])
        position += size
    return frames


def boxes(data, start, end):
    position = start
    while position < end:
        size, kind = struct.unpack(">I4s", data[position:position + 8])
        yield position, size, kind
        position += size


def find_box(data, start, end, kind):
    for position, size, found in boxes(data, start, end):
        if found == kind:
            return position, size
    raise ValueError(f"no {kind!r} box")


def add_itunsmpb(path, frames):
    """Adds iTunes' gapless atom beside the edit list FFmpeg writes, from its packet count."""
    packets = int(subprocess.run(
        ["ffprobe", "-v", "error", "-select_streams", "a:0", "-count_packets",
         "-show_entries", "stream=nb_read_packets", "-of", "csv=p=0", path],
        check=True, capture_output=True, text=True,
    ).stdout.strip())
    delay = 1024
    padding = packets * 1024 - delay - frames
    value = f" 00000000 {delay:08X} {padding:08X} {frames:016X}" + " 00000000" * 8
    with open(path, "rb") as file:
        data = bytearray(file.read())
    moov, moov_size = find_box(data, 0, len(data), b"moov")
    mdat, _ = find_box(data, 0, len(data), b"mdat")
    assert mdat < moov, "chunk offsets would move"
    udta, udta_size = find_box(data, moov + 8, moov + moov_size, b"udta")
    meta, meta_size = find_box(data, udta + 8, udta + udta_size, b"meta")
    ilst, ilst_size = find_box(data, meta + 12, meta + meta_size, b"ilst")

    def box(kind, payload):
        return struct.pack(">I", 8 + len(payload)) + kind + payload

    atom = box(b"----", (
        box(b"mean", b"\0\0\0\0com.apple.iTunes")
        + box(b"name", b"\0\0\0\0iTunSMPB")
        + box(b"data", b"\0\0\0\x01\0\0\0\0" + value.encode())
    ))
    data[ilst + ilst_size:ilst + ilst_size] = atom
    for position in (moov, udta, meta, ilst):
        size = struct.unpack(">I", data[position:position + 4])[0]
        data[position:position + 4] = struct.pack(">I", size + len(atom))
    with open(path, "wb") as file:
        file.write(data)


def retime(source, out, factor):
    """Copies the MP4 at `source`, its audio track's media timescale and the times counted in it
    multiplied by `factor`: those of the mdhd, stts and elst boxes."""
    with open(source, "rb") as file:
        data = bytearray(file.read())

    def scale(position, fmt):
        size = struct.calcsize(fmt)
        value = struct.unpack(fmt, data[position:position + size])[0]
        data[position:position + size] = struct.pack(fmt, value * factor)

    def child(parent, kind):
        position, size = parent
        return find_box(data, position + 8, position + size, kind)

    moov = find_box(data, 0, len(data), b"moov")
    trak = child(moov, b"trak")
    mdia = child(trak, b"mdia")
    mdhd, _ = child(mdia, b"mdhd")
    if data[mdhd + 8] == 0:
        scale(mdhd + 20, ">I")
        scale(mdhd + 24, ">I")
    else:
        scale(mdhd + 28, ">I")
        scale(mdhd + 32, ">Q")
    stts, _ = child(child(child(mdia, b"minf"), b"stbl"), b"stts")
    for entry in range(struct.unpack(">I", data[stts + 12:stts + 16])[0]):
        scale(stts + 16 + 8 * entry + 4, ">I")
    elst, _ = child(child(trak, b"edts"), b"elst")
    long = data[elst + 8] == 1
    for entry in range(struct.unpack(">I", data[elst + 12:elst + 16])[0]):
        if long:
            scale(elst + 16 + 20 * entry + 8, ">q")
        else:
            scale(elst + 16 + 12 * entry + 4, ">i")
    with open(out, "wb") as file:
        file.write(data)


def version(command):
    result = subprocess.run(command, capture_output=True, text=True)
    return (result.stdout or result.stderr).strip().splitlines()[0]


def main():
    versions = {
        "python": sys.version.split()[0],
        "ffmpeg": version(["ffmpeg", "-version"]),
        "lame": version(["lame", "--version"]),
        "flac": version(["flac", "--version"]),
        "wavpack": version(["wavpack", "--version"]),
        "mac": version(["mac"]),
        "speexenc": version(["speexenc", "--version"]),
        "fdkaac": version(["fdkaac"]),
    }
    lines = [
        "# Transcoding test inputs",
        "",
        f"Written by `{os.path.basename(__file__)}` from the signals it describes; tests never run it.",
        "Raw PCM is synthesized by the script and written to a scratch file first.",
        "",
        "## Tools",
        "",
        *(f"- {tool}: {text}" for tool, text in versions.items()),
        "",
        "## Files",
        "",
    ]
    with tempfile.TemporaryDirectory() as scratch:
        for name, spec in FIXTURES.items():
            signal, rate, channels, frames, sample_format, _, _ = spec
            commands = encode(name, spec, scratch)
            lines.append(
                f"### {name}\n\n{signal}, {rate} Hz, {channels} channels, {frames} frames, "
                f"raw {sample_format}\n"
            )
            lines.extend(
                f"    {command.replace(scratch + '/', '').replace(HERE + '/', '')}"
                for command in commands
            )
            lines.append("")
    with open(os.path.join(HERE, "PROVENANCE.md"), "w") as file:
        file.write("\n".join(lines))


if __name__ == "__main__":
    main()
