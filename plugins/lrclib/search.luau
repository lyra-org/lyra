--!strict
-- This Source Code Form is subject to the terms of the Lyra Public License,
-- v1.0. If a copy of the Lyra Public License was not distributed with this file,
-- You can obtain one here:
-- www.meshiplaw.com/lyra.

-- Reads LRCLIB's search results as Lyra's lyrics candidates.

local serde = require("@harmony/serde")
local json = serde.json
local lyrics_api = require("@lyra/lyrics")
local metadata = require("@lyra/metadata")

type JsonValue = serde.JsonValue
type JsonObject = { [string]: JsonValue }
type JsonArray = { JsonValue }

local DEFAULT_LANGUAGE = "und"
-- The longest duration a candidate can carry, in milliseconds: numbers hold every integer up to it.
local MAX_DURATION_MS = 2 ^ 53 - 1
local LRC_OPTIONS: lyrics_api.ParseLrcOptions = { language = DEFAULT_LANGUAGE }

local module = {}

-- The entries of a response body. The text tells an array from an object, as a table can't once
-- either is empty.
local function decode_entries(body: string?): JsonArray
	if body == nil or string.match(body, "^%s*%[") == nil then
		error("lrclib /search answered without an array of results")
	end
	return json.decode(body) :: any
end

local function json_string_field(value: JsonObject?, key: string): string?
	local field = if value then value[key] else nil
	if type(field) == "string" and field ~= "" then
		return field
	end
	return nil
end

local function json_number_field(value: JsonObject?, key: string): number?
	local field = if value then value[key] else nil
	if type(field) == "number" then
		return field
	end
	return nil
end

local function json_boolean_field(value: JsonObject?, key: string): boolean?
	local field = if value then value[key] else nil
	if type(field) == "boolean" then
		return field
	end
	return nil
end

local function json_id_field(value: JsonObject?, key: string): string?
	local field = if value then value[key] else nil
	if type(field) == "number" then
		return tostring(math.floor(field))
	end
	if type(field) == "string" and field ~= "" then
		return field
	end
	return nil
end

-- An entry's duration in milliseconds, unless it is missing or no length a track could have.
local function duration_ms_field(value: JsonObject?): number?
	local seconds = json_number_field(value, "duration")
	if seconds == nil then
		return nil
	end
	local ms = math.floor(seconds * 1000)
	return if ms >= 0 and ms <= MAX_DURATION_MS then ms else nil
end

local function build_plain_only_input(id: string, plain_text: string): metadata.ProviderLyricsInput
	return {
		id = id,
		language = DEFAULT_LANGUAGE,
		plain_text = plain_text,
		lines = {},
	}
end

local function candidate_from_response(response_object: JsonObject?): metadata.ProviderLyricsCandidate?
	if response_object == nil then
		return nil
	end

	local id = json_id_field(response_object, "id")
	if id == nil then
		return nil
	end

	local track_name = json_string_field(response_object, "trackName")
	local artist_name = json_string_field(response_object, "artistName")
	if track_name == nil or artist_name == nil then
		return nil
	end

	local duration_ms = duration_ms_field(response_object)
	if duration_ms == nil then
		return nil
	end

	local synced = json_string_field(response_object, "syncedLyrics")
	local plain = json_string_field(response_object, "plainLyrics")

	local lyrics_input: metadata.ProviderLyricsInput? = nil
	if synced ~= nil then
		local ok, parsed = pcall(lyrics_api.parse_lrc, synced, LRC_OPTIONS)
		-- Timed lines without words leave the plain version to use.
		if ok and type(parsed) == "table" and string.find(parsed.plain_text, "%S") ~= nil then
			lyrics_input = {
				id = id,
				language = parsed.language,
				plain_text = parsed.plain_text,
				lines = parsed.lines,
			}
		end
	end
	if lyrics_input == nil and plain ~= nil then
		lyrics_input = build_plain_only_input(id, plain)
	end
	if lyrics_input == nil then
		return nil
	end

	return {
		lyrics = lyrics_input,
		title = track_name,
		artist = artist_name,
		duration_ms = duration_ms,
		language = DEFAULT_LANGUAGE,
	}
end

-- What a search answered: every usable result, in LRCLIB's order, up to the most a hit may carry.
-- The track is instrumental when LRCLIB marks every result so. Raises on a body that isn't an array
-- of results, which says nothing about the track.
function module.result(body: string?): metadata.ProviderLyricsResult
	local candidates: { metadata.ProviderLyricsCandidate } = {}
	local entries = 0
	local instrumental_entries = 0
	for _, entry in decode_entries(body) do
		if type(entry) ~= "table" then
			continue
		end
		local entry_object = entry :: JsonObject
		entries += 1
		if json_boolean_field(entry_object, "instrumental") == true then
			instrumental_entries += 1
		elseif #candidates < metadata.MAX_LYRICS_CANDIDATES then
			local candidate = candidate_from_response(entry_object)
			if candidate ~= nil then
				table.insert(candidates, candidate)
			end
		end
	end
	if #candidates > 0 then
		return { kind = "hit", candidates = candidates }
	end
	if entries > 0 and instrumental_entries == entries then
		return { kind = "instrumental" }
	end
	return { kind = "miss" }
end

return module
