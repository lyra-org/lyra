local local_release = require("../../resolution/local_release")
local musicbrainz_api = require("../../resolution/musicbrainz_api")
local refresh = require("./_refresh")
local release_search = require("../../resolution/release_search")

-- Two artists named Namesake, ranked by the search with the one the files
-- aren't by first. Neither has a country, so only their releases tell them apart.
local FIRST = "11111111-1111-4111-8111-111111111111"
local SECOND = "22222222-2222-4222-8222-222222222222"
local AIMER = "33333333-3333-4333-8333-333333333333"
local AI = "44444444-4444-4444-8444-444444444444"

local NAMESAKES = {
	count = 2,
	artists = {
		{ id = FIRST, name = "Namesake", score = 100 },
		{ id = SECOND, name = "Namesake", score = 99 },
	},
}

local function credit(id: string, name: string): any
	return { { name = name, artist = { id = id, name = name } } }
end

local function medium(position: number, titles: { string }, prefix: string, length: number?): any
	local tracks = {}
	for index, title in titles do
		table.insert(tracks, {
			id = `{prefix}-{position}-{index}`,
			title = title,
			position = index,
			length = length or 200000,
			recording = { id = `{prefix}-recording-{position}-{index}`, relations = {} },
		})
	end
	return { position = position, ["track-count"] = #tracks, tracks = tracks }
end

local function release(id: string, group: string, by: any, media: { any }): any
	local track_count = 0
	for _, entry in media do
		track_count += entry["track-count"]
	end
	return {
		id = id,
		title = "Album",
		status = "Official",
		["text-representation"] = { language = "eng" },
		["artist-credit"] = by,
		["release-group"] = { id = group, ["primary-type"] = "Album", ["secondary-types"] = {} },
		["track-count"] = track_count,
		media = media,
	}
end

local function context(artist_names: { string }, titles: { string }): any
	local artists = {}
	for index, name in artist_names do
		table.insert(artists, { id = `artist-{index}`, artist_name = name })
	end
	local tracks = {}
	for index, title in titles do
		table.insert(
			tracks,
			{ id = `t{index}`, track_title = title, track = index, duration_ms = 200000, artists = artists }
		)
	end
	return {
		id = "release",
		release_title = "Album",
		artists = artists,
		tracks = tracks,
		library = { language = "eng" },
	}
end

-- Runs the release search for `ctx` against `routes`, answering what else it
-- asks with nothing, and returns the release ID applied.
local function search(ctx: any, routes: { refresh.Route }): string?
	refresh.routes = table.clone(routes)
	for _, fallback in
		{
			{ pattern = "/ws/2/release?", body = { count = 0, releases = {} } },
			{ pattern = "/ws/2/recording?", body = { count = 0, recordings = {} } },
			{ pattern = "/ws/2/", body = refresh.UNAVAILABLE },
		}
	do
		table.insert(refresh.routes, fallback)
	end
	table.clear(refresh.events)
	table.clear(refresh.saved_ids)
	local thread = coroutine.create(function()
		musicbrainz_api.begin_refresh()
		release_search.search_and_fetch_release(local_release.from_context(ctx))
		musicbrainz_api.end_refresh()
	end)
	local resumed, err = coroutine.resume(thread)
	assert(resumed, tostring(err))
	assert(coroutine.status(thread) == "dead", "the search ends")
	local ids = refresh.saved_ids.release
	return ids and ids.release_id
end

-- The files are the two-track bonus disc of the second Namesake's album; the
-- first Namesake has a two-track album of the same title. The title search
-- lists both, but only the first fits the files' track count, and its songs
-- aren't theirs. The artist-filtered search then covers both namesakes.
local wrong =
	release("wrong", "wrong-group", credit(FIRST, "Namesake"), { medium(1, { "Other", "Another" }, "wrong", 120000) })
local bonus_titles = {}
for index = 1, 13 do
	table.insert(bonus_titles, `Track {index}`)
end
local right = release("right", "right-group", credit(SECOND, "Namesake"), {
	medium(1, bonus_titles, "right"),
	medium(2, { "Song A", "Song B" }, "right"),
})
local both = `(arid%3A{FIRST}%20OR%20arid%3A{SECOND})`
local applied = search(context({ "Namesake" }, { "Song A", "Song B" }), {
	{ pattern = "/ws/2/artist?query=", body = NAMESAKES },
	{ pattern = "/ws/2/release?query=release%3AAlbum", body = { count = 2, releases = { wrong, right } } },
	{ pattern = `/ws/2/release?query={both}`, body = { count = 1, releases = { right } } },
	{ pattern = "/ws/2/release?release-group=right-group", body = { count = 1, releases = { right } } },
	{ pattern = "/ws/2/release?release-group=wrong-group", body = { count = 1, releases = { wrong } } },
	{ pattern = "/ws/2/release/right?", body = right },
	{ pattern = "/ws/2/release/wrong?", body = wrong },
})
assert(#refresh.events_matching(both) > 0, "the artist-filtered search covers both namesakes")
assert(applied == "right", "the second namesake's album applies")

-- A single's first artist-filtered search covers the namesakes too.
local single = release("single", "single-group", credit(SECOND, "Namesake"), { medium(1, { "Song A" }, "single") })
single.title = "Song A"
local single_ctx = context({ "Namesake" }, { "Song A" })
single_ctx.release_title = "Song A"
applied = search(single_ctx, {
	{ pattern = "/ws/2/artist?query=", body = NAMESAKES },
	{ pattern = `/ws/2/release?query={both}%20AND`, body = { count = 1, releases = { single } } },
	{ pattern = "/ws/2/release?release-group=single-group", body = { count = 1, releases = { single } } },
	{ pattern = "/ws/2/release/single?", body = single },
})
local first_release_query = refresh.first_event("/ws/2/release?query=")
assert(
	first_release_query and string.find(refresh.events[first_release_query], both, 1, true),
	"the single's first release search is artist-filtered over both namesakes"
)
assert(applied == "single", "the single applies")

-- A shorter name inside the searched one isn't the same name: AI matches
-- Aimer's search, but searches filtered to Aimer leave AI out.
search(context({ "Aimer", "KAI" }, { "Song A" }), {
	{
		pattern = "/ws/2/artist?query=",
		body = {
			count = 2,
			artists = { { id = AIMER, name = "Aimer", score = 100 }, { id = AI, name = "AI", score = 90 } },
		},
	},
})
assert(#refresh.events_matching(`arid%3A{AIMER}%20AND`) > 0, "searches are filtered to Aimer alone")
assert(#refresh.events_matching(`arid%3A{AI}`) == 0, "AI is no namesake of Aimer")

-- Both namesakes have a single named Album in one artist-filtered response.
-- The best match's carries the file's song; the other namesake's has another
-- song, cover art and, in one variant, the file's length too. The best match's
-- release stands, whether the other one would be accepted or rejected.
for _, other_length in { 200000, 120000 } do
	local best_single = release("best-single", "best-group", credit(FIRST, "Namesake"), {
		medium(1, { "Real Song" }, "best"),
	})
	local other_single = release("other-single", "other-group", credit(SECOND, "Namesake"), {
		medium(1, { "Other Song" }, "other", other_length),
	})
	other_single["cover-art-archive"] = { front = true }
	applied = search(context({ "Namesake" }, { "Real Song" }), {
		{ pattern = "/ws/2/artist?query=", body = NAMESAKES },
		{
			pattern = `/ws/2/release?query={both}%20AND`,
			body = { count = 2, releases = { other_single, best_single } },
		},
		{ pattern = "/ws/2/release?release-group=best-group", body = { count = 1, releases = { best_single } } },
		{ pattern = "/ws/2/release?release-group=other-group", body = { count = 1, releases = { other_single } } },
		{ pattern = "/ws/2/release/best-single?", body = best_single },
		{ pattern = "/ws/2/release/other-single?", body = other_single },
	})
	assert(applied == "best-single", `the best match's single applies over a namesake's at {other_length} ms`)
end

-- A best match not carrying the searched name has no namesakes: two artists
-- named AI matching Aimer's search leave searches filtered to the first alone.
local AI_TOO = "55555555-5555-4555-8555-555555555555"
search(context({ "Aimer", "KAI" }, { "Song A" }), {
	{
		pattern = "/ws/2/artist?query=",
		body = {
			count = 2,
			artists = { { id = AI, name = "AI", score = 100 }, { id = AI_TOO, name = "AI", score = 99 } },
		},
	},
})
assert(#refresh.events_matching(`arid%3A{AI}%20AND`) > 0, "searches are filtered to the best match alone")
assert(#refresh.events_matching(`arid%3A{AI_TOO}`) == 0, "the other AI isn't searched")
