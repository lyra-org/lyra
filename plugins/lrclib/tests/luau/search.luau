local json = require("@harmony/serde").json
local metadata = require("@lyra/metadata")

local search = require("../../search")

type Entry = { [string]: any }

local function entry(id: number, fields: Entry?): Entry
	local result: Entry = {
		id = id,
		trackName = "Song",
		artistName = "Artist",
		duration = 180.5,
		instrumental = false,
		plainLyrics = `Words {id}`,
	}
	for key, value in fields or {} do
		result[key] = value
	end
	return result
end

local function result_of(entries: { Entry }): metadata.ProviderLyricsResult
	return search.result(json.encode(entries :: any))
end

local function candidates(entries: { Entry }): { metadata.ProviderLyricsCandidate }
	local result = result_of(entries)
	assert(result.kind == "hit", `a hit, not {result.kind}`)
	return result.candidates
end

-- Every usable result comes back in LRCLIB's order, whatever its length.
local entries: { Entry } = {}
for id = 1, 8 do
	table.insert(entries, entry(id, { duration = 100 * id }))
end
local all = candidates(entries)
assert(#all == 8, `{#all} candidates`)
for id, candidate in all do
	assert(candidate.lyrics.id == tostring(id), "the upstream order")
	assert(candidate.duration_ms == 100_000 * id, "the length, in milliseconds")
end

-- Past the most a hit may carry, the rest is left out.
for id = 9, metadata.MAX_LYRICS_CANDIDATES + 5 do
	table.insert(entries, entry(id))
end
assert(#candidates(entries) == metadata.MAX_LYRICS_CANDIDATES, "no more than a hit may carry")

-- Synced lyrics become lines, plain ones only text; a result with neither, or without a name, is
-- skipped, as are instrumental ones.
local mixed = candidates({
	entry(1, { instrumental = true }),
	entry(2, { plainLyrics = "" }),
	entry(3, { artistName = "" }),
	entry(4, { syncedLyrics = "[00:01.00]One\n[00:02.50]Two" }),
	entry(5),
	entry(6, { syncedLyrics = "[00:01.00]\n[00:02.50] " }),
})
assert(#mixed == 3, `{#mixed} usable results`)
assert(mixed[1].lyrics.id == "4" and mixed[2].lyrics.id == "5")
assert(#mixed[1].lyrics.lines == 2 and mixed[1].lyrics.lines[2].ts_ms == 2500, "timed lines")
assert(#mixed[2].lyrics.lines == 0 and mixed[2].lyrics.plain_text == "Words 5", "plain text")
assert(#mixed[3].lyrics.lines == 0 and mixed[3].lyrics.plain_text == "Words 6", "words over blank lines")

-- A track is instrumental only when every result says so; anything else without lyrics is a miss.
local instrumental = entry(1, { instrumental = true })
assert(result_of({ instrumental, instrumental }).kind == "instrumental")
assert(result_of({ instrumental, entry(2, { plainLyrics = "" }) }).kind == "miss")
assert(search.result(" [] ").kind == "miss")

-- A body that isn't an array of results fails the lookup instead of passing for a miss.
local entry_text = json.encode(entry(1) :: any)
for _, body in { "", "null", "{}", "<html></html>", entry_text, `[{entry_text}`, `[{entry_text}] x` } do
	assert(not pcall(search.result, body), `no error for {body}`)
end
assert(not pcall(search.result, nil), "no error without a body")

-- A result without a length a track could have is unusable, and takes no other's place.
local bad_lengths: { Entry } = {}
for _, duration in { -1, -0.0001, 1e300 } do
	table.insert(bad_lengths, entry(1, { duration = duration }))
end
local without_length = entry(1)
without_length.duration = nil
table.insert(bad_lengths, without_length)
assert(result_of(bad_lengths).kind == "miss", "nothing usable")
for id = 1, metadata.MAX_LYRICS_CANDIDATES do
	table.insert(bad_lengths, entry(id))
end
local usable = candidates(bad_lengths)
assert(#usable == metadata.MAX_LYRICS_CANDIDATES, `{#usable} usable results`)
assert(usable[1].lyrics.id == "1" and usable[1].duration_ms == 180_500)
