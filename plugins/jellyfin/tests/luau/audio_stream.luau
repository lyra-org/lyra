local fixture = ...

local audio = require("../../routes/audio")
local item_ids = require("../../protocol/items/identifiers")
local media = require("../../protocol/items/media")

local ids = fixture.ids

-- A list in `query` is a repeated parameter.
type Query = { [string]: string | { string } }

local function request(handler, id: string, api_key: string?, query: Query?, method: string?)
	local params = { api_key = if api_key then { api_key } else nil }
	for key, value in query or {} do
		params[key] = if type(value) == "table" then value else { value }
	end
	return handler({
		plugin_id = "jellyfin",
		request = {
			method = method or "GET",
			path = `/Audio/{item_ids.encode(id)}/stream`,
			headers = {},
			query = params,
			body_raw = "",
		},
		params = { itemId = item_ids.encode(id) },
	} :: any)
end

local function assert_public_stream(response, label: string)
	assert(response.kind == "stream_track", `{label} kind {response.kind} status {response.status}`)
	assert(response.track_id == ids.song, `{label} track {response.track_id}`)
	assert(response.options and response.options.public == true, `{label} is not public`)
end

-- `/stream` is public, as upstream: any caller streams any track, whatever its credentials.
assert_public_stream(request(audio.handle_stream_route, ids.song, nil, { static = "true" }), "anonymous static")
assert_public_stream(request(audio.handle_stream_route, ids.song), "anonymous transcode")
assert_public_stream(request(audio.handle_stream_route, ids.song, fixture.api_keys.phone), "viewer")
assert_public_stream(request(audio.handle_stream_route, ids.song, "invalid"), "invalid key")
assert(request(audio.handle_stream_route, ids.album).status == 404, "a release is not a stream")

-- HEAD answers as GET does; the server leaves out the body.
assert_public_stream(request(audio.handle_stream_route, ids.song, nil, { static = "true" }, "HEAD"), "HEAD static")
assert_public_stream(request(audio.handle_stream_route, ids.song, nil, nil, "HEAD"), "HEAD transcode")
assert(request(audio.handle_stream_route, ids.album, nil, nil, "HEAD").status == 404, "HEAD of a release")

-- A valid token makes the stream act as its user, which the server counts transcodes against;
-- an invalid one leaves the caller as it was. Only the owner sees the song.
local playback = require("../../protocol/items/playback")
assert(playback.resolve_track_for_playback(ids.song) == nil, "the viewer, after an invalid key")
assert_public_stream(request(audio.handle_stream_route, ids.song, fixture.api_keys.desk), "owner")
assert(playback.resolve_track_for_playback(ids.song) ~= nil, "the owner, after the owner's key")

-- `/universal` requires auth and the caller's access to the track.
local universal = request(audio.handle_universal_route, ids.song)
assert(universal.status == 401, `anonymous universal status {universal.status}`)
local viewer_universal = request(audio.handle_universal_route, ids.song, fixture.api_keys.phone)
assert(viewer_universal.status == 404, `viewer universal status {viewer_universal.status}`)
local owner_universal = request(audio.handle_universal_route, ids.song, fixture.api_keys.desk, { static = "true" })
assert(owner_universal.kind == "stream_track", `owner universal kind {owner_universal.kind}`)
assert(owner_universal.options == nil or owner_universal.options.public == nil, "owner universal is not public")

-- A client that plays the source gets the file; the fixture's unknown bitrate counts as 40 Mbps.
local function universal_direct(query: Query): boolean
	local response = request(audio.handle_universal_route, ids.song, fixture.api_keys.desk, query)
	assert(response.kind == "stream_track", `universal kind {response.kind} status {response.status}`)
	return response.options == nil
end
assert(universal_direct({ container = "ogg", maxStreamingBitrate = "50000000" }), "the client plays ogg")
assert(not universal_direct({ container = "mp3", maxStreamingBitrate = "50000000" }), "the client plays mp3")
assert(universal_direct({ container = { "mp3", "ogg|opus" } }), "the client plays ogg, in a repeated parameter")
assert(not universal_direct({ container = "|opus" }), "an entry with an empty container")

-- `maxAudioSampleRate` limits direct play and the encode in its place.
assert(universal_direct({ container = "ogg", maxAudioSampleRate = "48000" }), "within the sample rate")
local resampled = request(
	audio.handle_universal_route,
	ids.song,
	fixture.api_keys.desk,
	{ container = "ogg", maxAudioSampleRate = "44100" }
)
assert(resampled.options and resampled.options.sample_rate_hz == 44100, "over the sample rate")

-- Only the maximum streaming bitrate, or upstream's 8 Mbps default, limits direct play. The
-- fixture's file runs at 3 kbps.
assert(universal_direct({ container = "ogg", audioBitRate = "1000", maxStreamingBitrate = "3000" }), "audio bitrate")
assert(not universal_direct({ container = "ogg", maxStreamingBitrate = "2999" }), "over the maximum")
assert(universal_direct({ container = "ogg" }), "under the default maximum")
local resolve_source = media.resolve_playback_source_for_track
media.resolve_playback_source_for_track = function(song: any, include_entry: boolean?): any
	local source = resolve_source(song, include_entry)
	if source then
		source = table.clone(source)
		source.bitrate_bps = nil
	end
	return source
end
assert(not universal_direct({ container = "ogg" }), "an unknown bitrate counts as 40 Mbps, over the default")
assert(universal_direct({ container = "ogg", maxStreamingBitrate = "40000000" }), "40 Mbps allowed")
media.resolve_playback_source_for_track = resolve_source

-- The routes serve what upstream's transcoding profiles name: HLS in any codec the server
-- encodes, and a progressive stream in any name of its container.
local hls_master = request(audio.handle_hls_master_route, ids.song, fixture.api_keys.desk, { audioCodec = "opus" })
assert(hls_master.status == 200, `opus master status {hls_master.status}`)
assert(string.find(hls_master.body, 'CODECS="Opus"', 1, true), hls_master.body)
local mp3_master = request(audio.handle_hls_master_route, ids.song, fixture.api_keys.desk, { audioCodec = "mp3" })
assert(string.find(mp3_master.body, 'CODECS="mp4a.40.34"', 1, true), mp3_master.body)
local hls_main = request(audio.handle_hls_main_route, ids.song, fixture.api_keys.desk, { audioCodec = "opus" })
assert(hls_main.kind == "hls_playlist", `opus main kind {hls_main.kind} status {hls_main.status}`)
assert(hls_main.options.preferred_codecs[1] == "opus", "opus main codec")
local universal_hls = request(
	audio.handle_universal_route,
	ids.song,
	fixture.api_keys.desk,
	{ container = "mp3", transcodingProtocol = "hls", audioCodec = "opus" }
)
assert(
	universal_hls.kind == "hls_playlist",
	`universal opus hls kind {universal_hls.kind} status {universal_hls.status}`
)
-- HLS without a codec asks the server for AAC, the codec its master playlist names.
local default_main = request(audio.handle_hls_main_route, ids.song, fixture.api_keys.desk, {})
assert(default_main.kind == "hls_playlist", `default main kind {default_main.kind} status {default_main.status}`)
assert(default_main.options.preferred_codecs[1] == "aac", "default main codec")
local default_universal = request(
	audio.handle_universal_route,
	ids.song,
	fixture.api_keys.desk,
	{ container = "mp3", transcodingProtocol = "hls" }
)
assert(default_universal.kind == "hls_playlist", `default universal hls kind {default_universal.kind}`)
assert(default_universal.options.preferred_codecs[1] == "aac", "default universal hls codec")
assert(
	request(audio.handle_hls_master_route, ids.song, fixture.api_keys.desk, { audioCodec = "vorbis" }).status == 400,
	"vorbis has no HLS segments"
)
-- Audio Lyra can't decode, as WavPack, is only sent as it is, never segmented.
for _, route in { audio.handle_hls_master_route, audio.handle_hls_main_route } do
	local wavpack = request(route, ids.wavpack, fixture.api_keys.desk, {})
	assert(wavpack.status == 400, `WavPack playlist status {wavpack.status}`)
end

-- A container clients name another way serves as the server's format; a container or codec the
-- server doesn't deliver is a bad request.
local mp4 = request(audio.handle_stream_route, ids.song, nil, { container = "MP4" })
assert(mp4.kind == "stream_track", `mp4 kind {mp4.kind} status {mp4.status}`)
assert(mp4.options.format == "m4a" and mp4.options.preferred_codecs[1] == "aac", "mp4 delivers m4a")
assert(request(audio.handle_stream_route, ids.song, nil, { container = "mkv" }).status == 400, "mkv")
assert(
	request(audio.handle_stream_route, ids.song, nil, { container = "mp3", audioCodec = "ac3" }).status == 400,
	"ac3"
)
local ts = request(
	audio.handle_universal_route,
	ids.song,
	fixture.api_keys.desk,
	{ container = "mp3", maxStreamingBitrate = "50000000", transcodingContainer = "ts" }
)
assert(ts.status == 400, `ts status {ts.status}`)
assert(
	request(audio.handle_hls_main_route, ids.song, fixture.api_keys.desk, { audioCodec = "opus,ac3" }).status == 400,
	"an HLS codec the server doesn't encode"
)

-- `maxAudioBitDepth` caps the output at the deepest the server offers within it, on both routes; a
-- limit no source exceeds caps nothing.
local function capped(handler, api_key: string?, max: string?): number?
	local response = request(handler, ids.song, api_key, { container = "flac", maxAudioBitDepth = max })
	assert(response.kind == "stream_track", `depth {max} kind {response.kind} status {response.status}`)
	return response.options.bit_depth
end
for max, depth in { ["8"] = 16, ["16"] = 16, ["20"] = 16, ["24"] = 24 } do
	assert(capped(audio.handle_stream_route, nil, max) == depth, `stream depth for {max}`)
end
assert(capped(audio.handle_stream_route, nil, "32") == nil, "stream depth for 32")
assert(capped(audio.handle_stream_route, nil, nil) == nil, "stream depth unasked")
assert(capped(audio.handle_universal_route, fixture.api_keys.desk, "16") == 16, "universal depth")
for _, handler in { audio.handle_universal_route, audio.handle_hls_main_route } do
	local playlist = request(
		handler,
		ids.song,
		fixture.api_keys.desk,
		{ container = "mp3", transcodingProtocol = "hls", audioCodec = "flac", maxAudioBitDepth = "16" }
	)
	assert(playlist.kind == "hls_playlist", `HLS depth kind {playlist.kind} status {playlist.status}`)
	assert(playlist.options.bit_depth == 16, `HLS depth {playlist.options.bit_depth}`)
end
