local fixture = ...

local audio = require("../../routes/audio")
local item_ids = require("../../protocol/items/identifiers")
local media = require("../../protocol/items/media")

local flac = {
	container = "flac",
	codec = "flac",
	sample_rate_hz = 96000,
	channels = 2,
	bit_depth = 24,
	bitrate_bps = 2800000,
}
local mp3 = { container = "mp3", codec = "mp3", sample_rate_hz = 48000, channels = 2, bitrate_bps = 320000 }
local opus = { container = "ogg", codec = "opus", sample_rate_hz = 48000, channels = 2, bitrate_bps = 128000 }

local function with(properties: any, changes: any): any
	local copy = table.clone(properties)
	for key, value in changes do
		copy[key] = value
	end
	return copy
end

-- The song with its source's audio properties as a scan might have stored them, in place of the
-- file's.
local described: any = nil
local resolve_source = media.resolve_playback_source_for_track
media.resolve_playback_source_for_track = function(track: any, include_entry: boolean?): any
	local source = resolve_source(track, include_entry)
	return if source then with(source, described) else nil
end

local item_id = item_ids.encode(fixture.ids.song)

-- `/universal` over HLS with AAC to fall back to, as jellyfin-web asks for it. A `;` in `container`
-- separates repeated parameters.
local function hls_options(source: any, container: string, query: { [string]: string }?): any
	described = source
	local params: { [string]: { string } } = {
		api_key = { fixture.api_keys.phone },
		Container = string.split(container, ";"),
		TranscodingProtocol = { "hls" },
		TranscodingContainer = { "ts" },
		AudioCodec = { "aac" },
		MaxStreamingBitrate = { "140000000" },
		StartTimeTicks = { "0" },
	}
	for key, value in query or {} do
		params[key] = { value }
	end
	local response = audio.handle_universal_route({
		plugin_id = "jellyfin",
		request = {
			method = "GET",
			path = `/Audio/{item_id}/universal`,
			headers = {},
			query = params,
			body_raw = "",
		},
		params = { itemId = item_id },
	} :: any) :: any
	assert(response.kind == "hls_playlist", `{container} kind {response.kind} status {response.status}`)
	assert(#response.options.preferred_codecs == 1, `{container} names one codec`)
	return response.options
end

local function assert_kept(label: string, source: any, container: string, query: { [string]: string }?): any
	local options = hls_options(source, container, query)
	assert(options.preferred_codecs[1] == source.codec, `{label} becomes {options.preferred_codecs[1]}`)
	assert(options.bitrate_bps == nil, `{label} carries a bitrate`)
	return options
end

local function assert_converted(label: string, source: any, container: string, query: { [string]: string }?): any
	local options = hls_options(source, container, query)
	assert(options.preferred_codecs[1] == "aac", `{label} stays {options.preferred_codecs[1]}`)
	assert(options.bitrate_bps ~= nil, `{label} loses its bitrate`)
	return options
end

-- The entry naming the source's codec in another container picks the segments' container when it is
-- one HLS has, and the transcoding container does otherwise.
assert_kept("FLAC in mp4", flac, "mp3,mp4|flac")
assert_kept("MP3 in ts", mp3, "ts|mp3,flac")
assert_kept("Opus in mp4", opus, "mp3,mp4|opus")
assert_kept("FLAC in mp4, in a repeated parameter", flac, "mp3;mp4|flac")
assert_kept("FLAC in the transcoding container", with(flac, { container = "ogg" }), "flac", {
	TranscodingContainer = "mp4",
})
assert_converted("FLAC in ts", flac, "ts|flac")
assert_converted("FLAC in ts, the first entry", flac, "ts|flac,mp4|flac")
assert_converted("Opus in the transcoding container", opus, "opus")
assert_converted("a codec the client doesn't play", flac, "mp3,mp4|opus")

-- Audio the server wouldn't segment as it is, or was asked not to, takes the client's codec.
assert_converted("FLAC over the bitrate", flac, "mp4|flac", { MaxStreamingBitrate = "2799999" })
assert_converted("a CUE slice", with(flac, { start_ms = 0, end_ms = 500 }), "mp4|flac")
assert_converted("copying turned off", flac, "mp4|flac", { EnableAutoStreamCopy = "false" })
assert_converted("HE-AAC", with(opus, { container = "aac", codec = "he_aac" }), "mp4|aac")

-- Lossless audio meets the client's limits in its own codec, and lossy audio in the client's.
local limits = { MaxAudioSampleRate = "48000", MaxAudioBitDepth = "16", MaxAudioChannels = "2" }
local limited = assert_kept("FLAC over the limits", flac, "mp4|flac", limits)
assert(limited.sample_rate_hz == 48000 and limited.bit_depth == 16 and limited.channels == 2, "FLAC limits")
assert_converted("FLAC in an entry naming two codecs", flac, "mp4|flac,flac", { MaxAudioBitDepth = "16" })
assert_kept("MP3 within the limits", mp3, "ts|mp3", limits)
local resampled = assert_converted("MP3 over the sample rate", mp3, "ts|mp3", { MaxAudioSampleRate = "44100" })
assert(resampled.sample_rate_hz == 44100, `sample rate {resampled.sample_rate_hz}`)
assert_converted("MP3 over the channels", mp3, "ts|mp3", { MaxAudioChannels = "1" })
