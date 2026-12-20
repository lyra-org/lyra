-- A local artist takes a MusicBrainz artist only by its own name, or by holding
-- it already; where it stands among a release's credits changes only that
-- release's credits.
local apply = require("../../resolution/apply")
local local_release = require("../../resolution/local_release")
local refresh = require("./_refresh")

local VARIOUS_ARTISTS = "89ad4ac3-39f7-470e-963a-56509c546377"
local UNKNOWN = "125ec42a-7229-4250-afc5-e057484327fe"

type Saved = {
	replace: boolean,
	ids: { [string]: string },
	reassign: { [string]: boolean },
	credits: { [string]: { any } },
	relations: { [string]: { any } },
}

-- Each saved node's layer, as of its last save.
local saved: { [string]: Saved } = {}
-- The MusicBrainz artists ensured, in order.
local ensured: { string } = {}
-- Nodes whose saves the server refuses, as one naming another unique ID.
local refused: { [string]: boolean } = {}
-- Local artists the server finds by name for an ensured artist, by lowercased
-- name, as it does for an untagged artist going by the name.
local adoptable: { [string]: string } = {}

local function noop() end
apply.set_provider(setmetatable({
	layer = function(_self: any, node_id: string, options: any): any
		local state: Saved = { ids = {}, reassign = {}, credits = {}, relations = {} }
		return setmetatable({
			set_id = function(_layer: any, id_type: string, value: string, options: any)
				state.ids[id_type] = value
				state.reassign[id_type] = options ~= nil and options.reassign == true
			end,
			set_credits = function(_layer: any, role: string, credits: { any })
				state.credits[role] = credits
			end,
			set_relations = function(_layer: any, relation_type: string, relations: { any })
				state.relations[relation_type] = relations
			end,
			save = function(): boolean
				if refused[node_id] then
					return false
				end
				saved[node_id] = {
					replace = options ~= nil and options.replace == true,
					ids = table.clone(state.ids),
					reassign = table.clone(state.reassign),
					credits = table.clone(state.credits),
					relations = table.clone(state.relations),
				}
				return true
			end,
		}, {
			__index = function()
				return noop
			end,
		})
	end,
	ensure_artist = function(_self: any, request: any): string
		table.insert(ensured, request.id_value)
		local by_name = adoptable[string.lower(request.artist_name or "")]
		if by_name ~= nil and request.match_by_name ~= false then
			return by_name
		end
		return `ensured:{request.id_value}`
	end,
}, {
	__index = function()
		return noop
	end,
}) :: any)
apply.set_artist_reader(function(_ids: { string }): { [string]: any }
	return {}
end)

local function credit(id: string, name: string, extra: any?): any
	local artist = { id = id, name = name }
	for key, value in extra or {} do
		artist[key] = value
	end
	return { name = name, artist = artist }
end

-- A MusicBrainz release crediting `credits`, whose tracks credit
-- `track_credits`, each by title.
local function mb_release(credits: { any }, track_credits: { [string]: { any } }, titles: { string }): any
	local tracks = {}
	for position, title in titles do
		table.insert(tracks, {
			id = `mb-track-{position}`,
			title = title,
			position = position,
			length = 200000,
			recording = { id = `mb-recording-{position}`, relations = {} },
			["artist-credit"] = track_credits[title] or credits,
		})
	end
	return {
		id = "mb-release",
		title = "Album",
		status = "Official",
		date = "2021-01-01",
		["artist-credit"] = credits,
		["release-group"] = {
			id = "mb-group",
			["first-release-date"] = "2021-01-01",
			["primary-type"] = "Album",
			["secondary-types"] = {},
		},
		media = { { position = 1, ["track-count"] = #tracks, tracks = tracks } },
	}
end

-- Applies `release` to a local release by `artists`, whose tracks are by
-- `track_artists` or else by `artists`, with nothing recorded yet.
local function apply_release(artists: { any }, release: any, titles: { string }, track_artists: { [string]: { any } }?)
	table.clear(saved)
	table.clear(ensured)
	local tracks = {}
	for position, title in titles do
		table.insert(tracks, {
			id = `t{position}`,
			track_title = title,
			disc = 1,
			track = position,
			duration_ms = 200000,
			artists = if track_artists then track_artists[title] or artists else artists,
		})
	end
	local info = local_release.from_context({
		id = "release",
		release_title = "Album",
		artists = artists,
		tracks = tracks,
		library = { language = "jpn", country = "JP" },
	} :: any)
	assert(apply.process_release(release, info), "the release applies")
end

local function artist_of(node_id: string): string?
	local layer = saved[node_id]
	return if layer then layer.ids.artist_id else nil
end

local function credited(node_id: string): { string }?
	local layer = saved[node_id]
	local credits = if layer then layer.credits.artist else nil
	if credits == nil then
		return nil
	end
	local ids = {}
	for _, entry in credits do
		table.insert(ids, entry.artist_id)
	end
	return ids
end

local function same(a: { string }?, b: { string }): boolean
	if a == nil or #a ~= #b then
		return false
	end
	for index, value in b do
		if a[index] ~= value then
			return false
		end
	end
	return true
end

-- Whether every artist ensured is `id`, and one was.
local function ensured_only(id: string): boolean
	if #ensured == 0 then
		return false
	end
	for _, ensured_id in ensured do
		if ensured_id ~= id then
			return false
		end
	end
	return true
end

local TITLES = { "One", "Two" }

-- The only artist a release credits is no evidence about the only local
-- artist: the bonus CD by 横山克 that MusicBrainz credits to Various Artists
-- leaves 横山克 alone, and the compilation's credit names no artist.
apply_release(
	{ { id = "yokoyama", artist_name = "横山克" } },
	mb_release({ credit(VARIOUS_ARTISTS, "Various Artists") }, {}, TITLES),
	TITLES
)
assert(artist_of("yokoyama") == nil, "横山克 doesn't take Various Artists")
assert(#ensured == 0, "Various Artists isn't ensured as an artist of its own")
assert(credited("release") == nil, "the match credits no artist")
assert(saved.release.replace, "the release's other sources give its credits, not an earlier match")

-- Nor does a local Various Artists take the one artist MusicBrainz credits.
for _, case in
	{
		{ id = "kankan-id", name = "缶缶" },
		{ id = "atlus-id", name = "ATLUS Sound Team" },
	}
do
	apply_release(
		{ { id = "various", artist_name = "Various Artists" } },
		mb_release({ credit(case.id, case.name) }, {}, TITLES),
		TITLES
	)
	assert(artist_of("various") == nil, `the local Various Artists doesn't take {case.name}`)
	assert(ensured_only(case.id), `{case.name} is ensured as an artist of its own`)
	assert(same(credited("release"), { `ensured:{case.id}` }), `the release credits {case.name}`)
end

-- A local artist named exactly as a special purpose artist takes none.
for _, special in
	{
		{ id = VARIOUS_ARTISTS, name = "Various Artists" },
		{ id = UNKNOWN, name = "[unknown]" },
		{ id = "eec63d3c-3b81-4ad4-b1e4-7c147d4d2b61", name = "[no artist]" },
		{ id = "9be7f096-97ec-4615-8957-8d40b5dcbc41", name = "[traditional]" },
		{ id = "f731ccc4-e22a-43af-a747-64213329e088", name = "[anonymous]" },
		{ id = "a0ef7e1d-44ff-4039-9435-7d5fefdeecc9", name = "[theatre]" },
	}
do
	apply_release(
		{ { id = "local", artist_name = special.name } },
		mb_release({ credit(special.id, special.name) }, {}, TITLES),
		TITLES
	)
	assert(artist_of("local") == nil, `{special.name} is no artist's identity`)
	assert(#ensured == 0, `{special.name} isn't ensured`)
end

-- A local name takes the artist its credit, name or sort name gives, however
-- cased, dashed, spaced or ordered.
for _, case in
	{
		{ local_name = "da-ice", credit = credit("daice", "Da‐iCE") },
		{
			local_name = "Sawano, Hiroyuki",
			credit = credit("sawano", "澤野弘之", { ["sort-name"] = "Sawano, Hiroyuki" }),
		},
		{
			local_name = "Hiroyuki Sawano",
			credit = credit("sawano", "澤野弘之", { ["sort-name"] = "Sawano, Hiroyuki" }),
		},
		{ local_name = "KanKan", credit = { name = "KanKan", artist = { id = "kankan-id", name = "缶缶" } } },
	}
do
	apply_release({ { id = "local", artist_name = case.local_name } }, mb_release({ case.credit }, {}, TITLES), TITLES)
	assert(artist_of("local") == case.credit.artist.id, `{case.local_name} takes its artist by name`)
	assert(saved["local"].reassign.artist_id == false, "a name match replaces no artist the local one holds")
	assert(#ensured == 0, `{case.local_name}'s artist isn't ensured apart`)
	assert(same(credited("release"), { "local" }), `the release credits the local {case.local_name}`)
end

-- Of credits a name gives by spelling alone, the one it gives exactly wins.
for _, case in { { local_name = "AB", expected = "ab" }, { local_name = "A.B.", expected = "a-b" } } do
	apply_release(
		{ { id = "local", artist_name = case.local_name } },
		mb_release({ credit("ab", "AB"), credit("a-b", "A.B.") }, {}, TITLES),
		TITLES
	)
	assert(artist_of("local") == case.expected, `{case.local_name} takes the artist it names exactly`)
end

-- A spelling giving several artists alike settles none of them.
apply_release(
	{ { id = "local", artist_name = "a b" } },
	mb_release({ credit("ab", "AB"), credit("a-b", "A.B.") }, {}, TITLES),
	TITLES
)
assert(artist_of("local") == nil, "an ambiguous spelling takes no artist")
assert(same(credited("release"), { "ensured:ab", "ensured:a-b" }), "the release credits both artists' own")

-- Two credited artists of the local artist's own name: neither takes it, on
-- the release or a track, though the server would find it by that name.
adoptable.amy = "amy"
local namesakes = { credit("amy-1", "Amy"), credit("amy-2", "Amy") }
apply_release({ { id = "amy", artist_name = "Amy" } }, mb_release(namesakes, {}, TITLES), TITLES)
assert(artist_of("amy") == nil, "an ambiguous name takes no artist")
assert(same(credited("release"), { "ensured:amy-1", "ensured:amy-2" }), "the release credits each Amy's own")
apply_release(
	{ { id = "band", artist_name = "Band" } },
	mb_release({ credit("mb-band", "Band") }, { One = namesakes }, TITLES),
	TITLES,
	{ One = { { id = "amy", artist_name = "Amy" } } }
)
assert(same(credited("t1"), { "ensured:amy-1", "ensured:amy-2" }), "the track credits each Amy's own")
adoptable.amy = nil

-- The same words in another order are another name, unless the artist's sort
-- name, turned back from "Last, First", gives them.
apply_release(
	{ { id = "local", artist_name = "Blue Red" } },
	mb_release({ credit("red-blue", "Red Blue", { ["sort-name"] = "Red Blue" }) }, {}, TITLES),
	TITLES
)
assert(artist_of("local") == nil, "reordered words take no artist")

-- A spelling that only contains the credited name, or differs from it, is no
-- evidence: the local artist stays apart, and the release credits the
-- MusicBrainz artist's own.
for _, local_name in { "Hiroyuki S.", "澤野弘之 Orchestra" } do
	apply_release(
		{ { id = "local", artist_name = local_name } },
		mb_release({ credit("sawano", "澤野弘之", { ["sort-name"] = "Sawano, Hiroyuki" }) }, {}, TITLES),
		TITLES
	)
	assert(artist_of("local") == nil, `{local_name} doesn't take 澤野弘之`)
	assert(
		same(credited("release"), { "ensured:sawano" }),
		`the release credits 澤野弘之's own artist over {local_name}`
	)
end

-- A namesake holding another MusicBrainz artist keeps it; the credit goes to
-- the credited artist's own.
apply_release(
	{ { id = "amy", artist_name = "Amy", external_ids = { ["musicbrainz:artist"] = "other-amy" } } },
	mb_release({ credit("mb-amy", "Amy") }, {}, TITLES),
	TITLES
)
assert(artist_of("amy") == nil, "an artist holding another MusicBrainz artist keeps it")
assert(ensured_only("mb-amy"), "the credited Amy is ensured")
assert(same(credited("release"), { "ensured:mb-amy" }), "the release credits the credited Amy")

-- One holding the credited artist keeps it, by whatever name.
apply_release(
	{ { id = "amy", artist_name = "Amy Lee", external_ids = { ["musicbrainz:artist"] = "mb-amy" } } },
	mb_release({ credit("mb-amy", "Amy") }, {}, TITLES),
	TITLES
)
assert(artist_of("amy") == "mb-amy", "an artist holding the credited one is paired with it")
assert(#ensured == 0, "the held artist isn't ensured apart")
assert(same(credited("release"), { "amy" }), "the release credits the artist holding it")

-- A character credited with its voice in brackets names the local artist
-- written that way; another bracket after a credit doesn't.
local function voiced(name: string, artist_type: string?): { any }
	return {
		{ name = name, joinphrase = " (CV: ", artist = { id = "ritsu", name = "Ritsu", ["type"] = artist_type } },
		{ name = "Actor", joinphrase = ")", artist = { id = "actor", name = "Actor" } },
	}
end
-- A character's relations are fetched once its match is saved.
refresh.routes = {
	{
		pattern = "/ws/2/artist/ritsu?",
		body = { id = "ritsu", name = "Ritsu", ["type"] = "Character", relations = {} },
	},
}
apply_release(
	{ { id = "local", artist_name = "Ritsu (CV: Actor)" } },
	mb_release(voiced("Ritsu", "Character"), {}, TITLES),
	TITLES
)
assert(artist_of("local") == "ritsu", "a character credited with its voice takes the character")
assert(saved["local"].replace, "the character's own record, read for its relations, replaces its layer")
assert(not saved["local"].reassign.artist_id, "a record read for relations replaces no artist the local one holds")
for _, case in
	{
		{ local_name = "Ritsu (Band)", credit_name = "Ritsu", artist_type = "Character", why = "another bracket" },
		{ local_name = "Ritsu (CV: Actor)", credit_name = "Ritsu", artist_type = "Person", why = "no character" },
		{ local_name = "(CV: Actor)", credit_name = "", artist_type = "Character", why = "an empty credit name" },
	}
do
	apply_release(
		{ { id = "local", artist_name = case.local_name } },
		mb_release(voiced(case.credit_name, case.artist_type), {}, TITLES),
		TITLES
	)
	assert(artist_of("local") == nil, `{case.local_name} takes no character from {case.why}`)
end
local featuring = {
	{ name = "Band", joinphrase = " (feat. ", artist = { id = "band", name = "Band" } },
	{ name = "Guest", joinphrase = ")", artist = { id = "guest", name = "Guest" } },
}
apply_release({ { id = "local", artist_name = "Band (feat. Guest)" } }, mb_release(featuring, {}, TITLES), TITLES)
assert(artist_of("local") == nil, "a featured credit in brackets names no local artist")

-- A save the server refuses, the local artist holding another artist by now,
-- leaves the credit to the credited artist's own.
refused.amy = true
apply_release({ { id = "amy", artist_name = "Amy" } }, mb_release({ credit("mb-amy", "Amy") }, {}, TITLES), TITLES)
refused.amy = nil
assert(ensured_only("mb-amy"), "the credited Amy is ensured")
assert(same(credited("release"), { "ensured:mb-amy" }), "the release credits the credited Amy's own")

-- A local artist named generically takes no artist, even by name.
apply_release(
	{ { id = "local", artist_name = "Unknown Artist" } },
	mb_release({ credit("mb-unknown-artist", "Unknown Artist") }, {}, TITLES),
	TITLES
)
assert(artist_of("local") == nil, "a placeholder name names no artist")

-- One track taken from a compilation: its artist takes the track's artist by
-- name, the local album artist takes nothing, and the release credits the
-- track's artists, not the compilation's.
local compilation = mb_release(
	{ credit(VARIOUS_ARTISTS, "Various Artists") },
	{ One = { credit("mb-amy", "Amy") } },
	TITLES
)
apply_release(
	{ { id = "various", artist_name = "Various Artists" } },
	compilation,
	{ "One" },
	{ One = { { id = "amy", artist_name = "Amy" } } }
)
assert(artist_of("amy") == "mb-amy", "the track's artist takes its artist by name")
assert(artist_of("various") == nil, "the local album artist takes nothing")
assert(same(credited("t1"), { "amy" }), "the track credits its artist")
assert(same(credited("release"), { "amy" }), "the release credits the track's artist")

-- Nor does the one artist the track credits name a local track artist of
-- another name.
apply_release(
	{ { id = "various", artist_name = "Various Artists" } },
	compilation,
	{ "One" },
	{ One = { { id = "someone", artist_name = "Someone Else" } } }
)
assert(artist_of("someone") == nil, "a track artist of another name takes nothing")
assert(same(credited("t1"), { "ensured:mb-amy" }), "the track credits the credited artist's own")
assert(same(credited("release"), { "ensured:mb-amy" }), "the release credits it too")

-- A release's and its tracks' own ids may move to another edition; an
-- artist's may not.
apply_release({ { id = "local", artist_name = "Amy" } }, mb_release({ credit("mb-amy", "Amy") }, {}, TITLES), TITLES)
assert(saved.release.reassign.release_id, "the release's id may move")
assert(saved.t1.reassign.recording_id and saved.t1.reassign.release_track_id, "a track's ids may move")
assert(not saved["local"].reassign.artist_id, "an artist credited on a release keeps what it holds")

-- Reading an artist's own record again may move it to the artist MusicBrainz
-- merged it into, but never to a special purpose artist.
table.clear(saved)
refresh.routes = {
	{ pattern = "/ws/2/artist/old-amy?", body = { id = "mb-amy", name = "Amy", relations = {} } },
	{
		pattern = "/ws/2/artist/old-various?",
		body = { id = VARIOUS_ARTISTS, name = "Various Artists", relations = {} },
	},
}
local thread = coroutine.create(function()
	assert(apply.refresh_artist_by_id("amy", "old-amy"), "the artist refreshes")
	assert(not apply.refresh_artist_by_id("various", "old-various"), "a special purpose artist saves nothing")
end)
local resumed, err = coroutine.resume(thread)
assert(resumed, tostring(err))
assert(saved.amy.ids.artist_id == "mb-amy" and saved.amy.reassign.artist_id, "the refreshed artist may move")
assert(saved.amy.replace, "the artist's own record replaces its layer")
assert(saved.various == nil, "nothing is saved for a special purpose artist")
