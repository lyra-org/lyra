# Transcoding test inputs

Written by `generate.py` from the signals it describes; tests never run it.
Raw PCM is synthesized by the script and written to a scratch file first.

## Tools

- python: 3.14.10
- ffmpeg: ffmpeg version n9.1 Copyright (c) 2000-2026 the FFmpeg developers
- lame: LAME 64bits version 4.0 (https://lame.sourceforge.io)
- flac: flac 1.5.0
- wavpack: wavpack 5.9.0
- mac: --- Monkey's Audio Console Front End (v 13.45) Copyright 2000-2026 Matthew T. Ashland ---
- speexenc: speexenc (Speex encoder) version 1.2.1 (compiled Oct 18 2026)
- fdkaac: fdkaac 1.0.9

## Files

### pcm-s16.wav

sweep, 44100 Hz, 2 channels, 4410 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 44100 -ch_layout stereo -i pcm-s16.wav.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a pcm_s16le pcm-s16.wav

### pcm-s24.wav

sweep, 44100 Hz, 2 channels, 4410 frames, raw s24

    ffmpeg -nostdin -y -v error -f s24le -ar 44100 -ch_layout stereo -i pcm-s24.wav.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a pcm_s24le pcm-s24.wav

### pcm-s32.wav

sweep, 22050 Hz, 1 channels, 2205 frames, raw s32

    ffmpeg -nostdin -y -v error -f s32le -ar 22050 -ch_layout mono -i pcm-s32.wav.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a pcm_s32le pcm-s32.wav

### pcm-f32.wav

sweep, 22050 Hz, 1 channels, 2205 frames, raw f32

    ffmpeg -nostdin -y -v error -f f32le -ar 22050 -ch_layout mono -i pcm-f32.wav.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a pcm_f32le pcm-f32.wav

### pcm-u8.wav

sweep, 22050 Hz, 1 channels, 2205 frames, raw u8

    ffmpeg -nostdin -y -v error -f u8 -ar 22050 -ch_layout mono -i pcm-u8.wav.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a pcm_u8 pcm-u8.wav

### pcm-51.wav

sweep, 22050 Hz, 6 channels, 2205 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 22050 -ch_layout 5.1 -i pcm-51.wav.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a pcm_s16le pcm-51.wav

### pcm-s16.aiff

sweep, 44100 Hz, 2 channels, 4410 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 44100 -ch_layout stereo -i pcm-s16.aiff.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a pcm_s16be pcm-s16.aiff

### pcm-s24.aiff

sweep, 22050 Hz, 1 channels, 2205 frames, raw s24

    ffmpeg -nostdin -y -v error -f s24le -ar 22050 -ch_layout mono -i pcm-s24.aiff.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a pcm_s24be pcm-s24.aiff

### pcm-sowt.aifc

sweep, 22050 Hz, 1 channels, 2205 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 22050 -ch_layout mono -i pcm-sowt.aifc.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a pcm_s16le -f aiff pcm-sowt.aifc

### flac-16.flac

sweep, 44100 Hz, 2 channels, 44100 frames, raw s16

    flac --silent --force -8 --no-padding --no-seektable --force-raw-format --endian=little --sign=signed --channels=2 --bps=16 --sample-rate=44100 -o flac-16.flac flac-16.flac.raw

### flac-24-96k.flac

sweep, 96000 Hz, 2 channels, 24000 frames, raw s24

    flac --silent --force -8 --no-padding --no-seektable --force-raw-format --endian=little --sign=signed --channels=2 --bps=24 --sample-rate=96000 -o flac-24-96k.flac flac-24-96k.flac.raw

### flac-24-192k.flac

sweep, 192000 Hz, 2 channels, 48000 frames, raw s24

    flac --silent --force -8 --no-padding --no-seektable --force-raw-format --endian=little --sign=signed --channels=2 --bps=24 --sample-rate=192000 -o flac-24-192k.flac flac-24-192k.flac.raw

### flac-51.flac

sweep, 48000 Hz, 6 channels, 12000 frames, raw s16

    flac --silent --force -8 --no-padding --no-seektable --force-raw-format --endian=little --sign=signed --channels=6 --bps=16 --sample-rate=48000 -o flac-51.flac flac-51.flac.raw

### flac-32.flac

sweep, 22050 Hz, 1 channels, 4410 frames, raw s32

    flac --silent --force -8 --no-padding --no-seektable --force-raw-format --endian=little --sign=signed --channels=1 --bps=32 --sample-rate=22050 -o flac-32.flac flac-32.flac.raw

### flac-variable.flac

sweep, 48000 Hz, 2 channels, 24000 frames, raw s16

    flac --silent --force -8 --no-padding --no-seektable --force-raw-format --endian=little --sign=signed --channels=2 --bps=16 --sample-rate=48000 --blocksize=1024 -o flac-variable.flac flac-variable.flac.raw
    flac --silent --force -8 --no-padding --no-seektable --force-raw-format --endian=little --sign=signed --channels=2 --bps=16 --sample-rate=48000 --blocksize=4096 -o wide.flac flac-variable.flac.raw
    then each run of 4096 samples taken by turns from the two, starting with the first's frames, and every frame numbered by its first sample, as variable blocking numbers them, by generate.py

### flac-long-blocks.flac

sweep, 8000 Hz, 1 channels, 56000 frames, raw s16

    flac --silent --force -8 --no-padding --no-seektable --force-raw-format --endian=little --sign=signed --channels=1 --bps=16 --sample-rate=8000 --blocksize=32768 --lax -T TITLE=flac-long-blocks -T ARTIST=Artist -T ALBUM=Album -o flac-long-blocks.flac flac-long-blocks.flac.raw

### flac-edited.m4a

sweep, 8000 Hz, 1 channels, 16000 frames, raw s16

    flac --silent --force -8 --no-padding --no-seektable --force-raw-format --endian=little --sign=signed --channels=1 --bps=16 --sample-rate=8000 --blocksize=2640 -o flac-edited.m4a.flac flac-edited.m4a.raw
    ffmpeg -nostdin -y -v error -ss 0.329 -i flac-edited.m4a.flac -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a copy -f mp4 flac-edited.m4a

### noise.flac

noise, 44100 Hz, 1 channels, 11025 frames, raw s16

    flac --silent --force -8 --no-padding --no-seektable --force-raw-format --endian=little --sign=signed --channels=1 --bps=16 --sample-rate=44100 -o noise.flac noise.flac.raw

### sweep-long.flac

sweep, 22050 Hz, 1 channels, 154350 frames, raw s16

    flac --silent --force -8 --no-padding --no-seektable --force-raw-format --endian=little --sign=signed --channels=1 --bps=16 --sample-rate=22050 -o sweep-long.flac sweep-long.flac.raw

### alac-16.m4a

sweep, 44100 Hz, 2 channels, 22050 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 44100 -ch_layout stereo -i alac-16.m4a.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a alac -f ipod alac-16.m4a

### alac-24.m4a

sweep, 48000 Hz, 2 channels, 6000 frames, raw s24

    ffmpeg -nostdin -y -v error -f s24le -ar 48000 -ch_layout stereo -i alac-24.m4a.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a alac -sample_fmt s32p -f ipod alac-24.m4a

### alac-mono.m4a

sweep, 22050 Hz, 1 channels, 11025 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 22050 -ch_layout mono -i alac-mono.m4a.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a alac -f ipod alac-mono.m4a

### alac-51.m4a

sweep, 48000 Hz, 6 channels, 4800 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 48000 -ch_layout 5.1 -i alac-51.m4a.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a alac -f ipod alac-51.m4a

### alac-8k.m4a

sweep, 8000 Hz, 1 channels, 15232 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 8000 -ch_layout mono -i alac-8k.m4a.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a alac -frame_size 4096 -metadata title=alac-8k -metadata artist=Artist -metadata album=Album -f ipod alac-8k.m4a

### alac-16k.m4a

sweep, 16000 Hz, 1 channels, 15232 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 16000 -ch_layout mono -i alac-16k.m4a.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a alac -frame_size 4096 -f ipod alac-16k.m4a

### wavpack.wv

sweep, 44100 Hz, 2 channels, 22050 frames, raw s16

    wavpack -q -y --raw-pcm=44100,16s,2,le wavpack.wv.raw -o wavpack.wv

### ape-16.ape

sweep, 44100 Hz, 2 channels, 22050 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 44100 -ch_layout stereo -i ape-16.ape.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a pcm_s16le ape-16.ape.raw.wav
    mac ape-16.ape.raw.wav ape-16.ape -c3000

### ape-24.ape

sweep, 48000 Hz, 2 channels, 6000 frames, raw s24

    ffmpeg -nostdin -y -v error -f s24le -ar 48000 -ch_layout stereo -i ape-24.ape.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a pcm_s24le ape-24.ape.raw.wav
    mac ape-24.ape.raw.wav ape-24.ape -c4000

### ape-long.ape

sweep, 22050 Hz, 1 channels, 154350 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 22050 -ch_layout mono -i ape-long.ape.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a pcm_s16le ape-long.ape.raw.wav
    mac ape-long.ape.raw.wav ape-long.ape -c2000

### mp3-cbr.mp3

sweep, 44100 Hz, 2 channels, 44100 frames, raw s16

    lame --quiet -r -s 44.1 --bitwidth 16 --signed --little-endian -m j -b 128 --cbr mp3-cbr.mp3.raw mp3-cbr.mp3

### mp3-vbr.mp3

sweep, 44100 Hz, 2 channels, 44100 frames, raw s16

    lame --quiet -r -s 44.1 --bitwidth 16 --signed --little-endian -m j -V 4 mp3-vbr.mp3.raw mp3-vbr.mp3

### mp3-vbr-unindexed.mp3

sweep, 44100 Hz, 2 channels, 88200 frames, raw s16

    lame --quiet -r -s 44.1 --bitwidth 16 --signed --little-endian -m j -V 4 -t mp3-vbr-unindexed.mp3.raw mp3-vbr-unindexed.mp3

### mp3-untagged.mp3

sweep, 44100 Hz, 2 channels, 44100 frames, raw s16

    lame --quiet -r -s 44.1 --bitwidth 16 --signed --little-endian -m j -b 320 --cbr --nores -t --resample 44.1 mp3-untagged.mp3.raw mp3-untagged.mp3.320.mp3
    lame --quiet -r -s 44.1 --bitwidth 16 --signed --little-endian -m j -b 96 --cbr --nores -t --resample 44.1 mp3-untagged.mp3.raw mp3-untagged.mp3.96.mp3
    then the first 20 frames of the 320 kbps stream and the rest of the 96 kbps one, by generate.py

### noise.mp3

noise, 44100 Hz, 1 channels, 44100 frames, raw s16

    lame --quiet -r -s 44.1 --bitwidth 16 --signed --little-endian -m m -b 96 --cbr noise.mp3.raw noise.mp3

### aac.aac

sweep, 44100 Hz, 2 channels, 44100 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 44100 -ch_layout stereo -i aac.aac.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a aac -b:a 128k -f adts aac.aac

### aac.m4a

sweep, 44100 Hz, 2 channels, 44100 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 44100 -ch_layout stereo -i aac.m4a.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a aac -b:a 128k -metadata title=fixture -f ipod aac.m4a
    then an iTunSMPB freeform atom, written by generate.py

### aac-51.m4a

sweep, 48000 Hz, 6 channels, 24000 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 48000 -ch_layout 5.1 -i aac-51.m4a.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a aac -b:a 256k -f ipod aac-51.m4a

### aac-51.aac

sweep, 48000 Hz, 6 channels, 24000 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 48000 -ch_layout 5.1 -i aac-51.aac.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a aac -b:a 256k -f adts aac-51.aac

### aac-pce.aac

sweep, 44100 Hz, 2 channels, 4410 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 44100 -ch_layout stereo -i aac-pce.aac.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a aac -b:a 128k -aac_pce 1 -f adts aac-pce.aac

### aac-51-pce.aac

sweep, 48000 Hz, 6 channels, 4800 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 48000 -ch_layout 5.1 -i aac-51-pce.aac.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a aac -b:a 256k -aac_pce 1 -f adts aac-51-pce.aac

### aac-long.m4a

sweep, 22050 Hz, 1 channels, 143325 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 22050 -ch_layout mono -i aac-long.m4a.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a aac -b:a 48k -f ipod aac-long.m4a

### aac-long.aac

sweep, 22050 Hz, 1 channels, 143325 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 22050 -ch_layout mono -i aac-long.aac.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a aac -b:a 48k -f adts aac-long.aac

### he-aac.m4a

sweep, 44100 Hz, 2 channels, 44100 frames, raw s16

    fdkaac -S --no-timestamp -R --raw-channels=2 --raw-rate=44100 --raw-format=S16L -p 5 -b 48000 -G 1 -o he-aac.m4a he-aac.m4a.raw

### he-aac-88k.m4a

sweep, 44100 Hz, 2 channels, 44100 frames, raw s16

    he-aac.m4a with its media timescale and times multiplied by 4, by generate.py

### he-aac.aac

sweep, 44100 Hz, 2 channels, 44100 frames, raw s16

    fdkaac -S --no-timestamp -R --raw-channels=2 --raw-rate=44100 --raw-format=S16L -p 5 -b 48000 -f 2 -o he-aac.aac he-aac.aac.raw

### he-aac-v2.m4a

melody, 44100 Hz, 2 channels, 308700 frames, raw s16

    fdkaac -S --no-timestamp -R --raw-channels=2 --raw-rate=44100 --raw-format=S16L -p 29 -b 24000 -G 1 -o he-aac-v2.m4a he-aac-v2.m4a.raw

### he-aac-v2.aac

melody, 44100 Hz, 2 channels, 44100 frames, raw s16

    fdkaac -S --no-timestamp -R --raw-channels=2 --raw-rate=44100 --raw-format=S16L -p 29 -b 24000 -f 2 -o he-aac-v2.aac he-aac-v2.aac.raw

### vorbis-mono.ogg

sweep, 44100 Hz, 1 channels, 44100 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 44100 -ch_layout mono -i vorbis-mono.ogg.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a libvorbis -q:a 4 -f ogg vorbis-mono.ogg

### vorbis-stereo.ogg

sweep, 44100 Hz, 2 channels, 44100 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 44100 -ch_layout stereo -i vorbis-stereo.ogg.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a libvorbis -q:a 4 -f ogg vorbis-stereo.ogg

### vorbis-51.ogg

sweep, 48000 Hz, 6 channels, 24000 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 48000 -ch_layout 5.1 -i vorbis-51.ogg.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a libvorbis -q:a 2 -f ogg vorbis-51.ogg

### flac.ogg

sweep, 44100 Hz, 2 channels, 44100 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 44100 -ch_layout stereo -i flac.ogg.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a flac -metadata title=flac-ogg -metadata artist=Artist -metadata album=Album -f ogg flac.ogg

### opus-stereo.opus

sweep, 48000 Hz, 2 channels, 48000 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 48000 -ch_layout stereo -i opus-stereo.opus.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a libopus -b:a 96k -f ogg opus-stereo.opus

### opus-51.opus

sweep, 48000 Hz, 6 channels, 24000 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 48000 -ch_layout 5.1 -i opus-51.opus.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a libopus -b:a 192k -mapping_family 1 -apply_phase_inv 0 -f ogg opus-51.opus

### opus.m4a

sweep, 48000 Hz, 2 channels, 48000 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 48000 -ch_layout stereo -i opus.m4a.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a libopus -b:a 96k -f mp4 opus.m4a

### opus-51.m4a

sweep, 48000 Hz, 6 channels, 24000 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 48000 -ch_layout 5.1 -i opus-51.m4a.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a libopus -b:a 192k -mapping_family 1 -apply_phase_inv 0 -f mp4 opus-51.m4a

### speex.spx

sweep, 16000 Hz, 1 channels, 16000 frames, raw s16

    speexenc -w speex.spx.raw.wav speex.spx

### melody.flac

melody, 11025 Hz, 1 channels, 88200 frames, raw s16

    flac --silent --force -8 --no-padding --no-seektable --force-raw-format --endian=little --sign=signed --channels=1 --bps=16 --sample-rate=11025 -o melody.flac melody.flac.raw

### melody.opus

melody, 48000 Hz, 2 channels, 624000 frames, raw s16

    ffmpeg -nostdin -y -v error -f s16le -ar 48000 -ch_layout stereo -i melody.opus.raw -map_metadata -1 -fflags +bitexact -flags:a +bitexact -c:a libopus -b:a 24k -f ogg melody.opus
