local fixture, harness = ...

local item_ids = require("../../protocol/items/identifiers")
local session = require("../../protocol/session")

local ids = fixture.ids

local function request(handler, id: string, api_key: string?)
	return harness.plugin:call(
		handler,
		{
			plugin_id = "jellyfin",
			request = {
				method = "GET",
				path = `/Items/{item_ids.encode(id)}/File`,
				headers = {},
				query = { api_key = if api_key then { api_key } else nil },
				body_raw = "",
			},
			params = { itemId = item_ids.encode(id) },
		} :: any
	)
end

-- `/File` answers as a file does: a source that must be encoded is sent once whole, so its length
-- and byte ranges are known.
local file = request(session.handle_item_file_stream_request, ids.song, fixture.api_keys.desk)
assert(file.kind == "stream_track", `file kind {file.kind} status {file.status}`)
assert(file.track_id == ids.song, `file track {file.track_id}`)
assert(file.options and file.options.wait_for_transcode == true, "file doesn't wait for its encode")

local download = request(session.handle_item_download_request, ids.song, fixture.api_keys.desk)
assert(download.kind == "download_track", `download kind {download.kind} status {download.status}`)
assert(download.track_id == ids.song, `download track {download.track_id}`)

local anonymous = request(session.handle_item_file_stream_request, ids.song)
assert(anonymous.status == 401, `anonymous file status {anonymous.status}`)
