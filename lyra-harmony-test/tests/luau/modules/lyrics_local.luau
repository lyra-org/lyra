local fixture = ...
local lyrics = require("@lyra/lyrics")

local ids = fixture.ids
local song = ids.song

local function ranked(options: lyrics.LyricsByTrackOptions?): { string }
	local list = {}
	for _, summary in lyrics.by_track({ song }, options)[song] do
		table.insert(list, summary.id)
	end
	return list
end

local function same(actual: { string }, expected: { string }, label: string)
	assert(#actual == #expected, `{label}: {#actual} entries`)
	for index, id in expected do
		assert(actual[index] == id, `{label}: entry {index} is {actual[index]}`)
	end
end

-- Local entries rank with the providers', ahead of them once language and synced lines tie: a
-- provider's synced lines beat tagged plain text, and the `.lrc` file's beat the tags'.
same(ranked(), { ids.sidecar, ids.fetched_synced, ids.tagged, ids.fetched }, "default")
same(ranked({ require_synced = true }), { ids.sidecar, ids.fetched_synced }, "only synced")
same(ranked({ provider_id = "first" }), { ids.fetched }, "one provider leaves local entries out")

local summaries = lyrics.by_track({ song })[song]
local sidecar = summaries[1]
assert(sidecar.source == "local" and sidecar.scope == "shared", `{sidecar.source} {sidecar.scope}`)
assert(sidecar.synced == true and sidecar.language == "und")
assert(sidecar.provider_id == nil and sidecar.provider_lyrics_id == nil, "local entries have no provider")
local tagged = summaries[3]
assert(tagged.source == "local" and tagged.synced == false and tagged.language == "eng")

local info = lyrics.get({ ids.sidecar })[ids.sidecar]
assert(info.track_id == song and info.source == "local" and #info.lines == 2)
assert(info.lines[2].ts_ms == 150000 and info.lines[2].text == "Dos")

-- The caller's personal lyrics override local ones, which stay as they are.
local mine = lyrics.set_personal(song, { content_type = "text/plain", body = "My words" }) :: lyrics.LyricsInfo
same(ranked(), { mine.id, ids.sidecar, ids.fetched_synced, ids.tagged, ids.fetched }, "personal first")
assert(lyrics.remove_personal(song) == true)
same(ranked(), { ids.sidecar, ids.fetched_synced, ids.tagged, ids.fetched }, "local entries stay")
