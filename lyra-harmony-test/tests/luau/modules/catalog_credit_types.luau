local fixture = ...
local genres = require("@lyra/genres")
local releases = require("@lyra/releases")
local tracks = require("@lyra/tracks")

local ids = fixture.ids
local ada = ids.ada

local function names(items: { any }, field: string): string
	local found = {}
	for _, item in items do
		table.insert(found, item[field])
	end
	table.sort(found)
	return table.concat(found, ",")
end

local function check(actual: string, expected: string, why: string)
	assert(actual == expected, `{why}: expected "{expected}", got "{actual}"`)
end

local function track_titles(query: tracks.TrackQuery): string
	return names(tracks.query(query).items, "track_title")
end

local function release_titles(query: releases.ReleaseQuery): string
	return names(releases.query(query).items, "release_title")
end

local function genre_names(query: genres.GenreQuery): string
	return names(genres.query(query).items, "name")
end

check(
	track_titles({ artist_ids = { ada }, credit_types = { "producer" } }),
	"Both,Produced,Shared",
	"only producer credits count"
)
check(
	track_titles({ artist_ids = { ada }, exclude_credit_types = { "producer" } }),
	"Both,Composed,Inherited,Own",
	"another credit keeps a track whose producer credit is left out"
)
check(
	track_titles({
		artist_ids = { ada },
		credit_role = "track",
		exclude_credit_role = "release",
		credit_types = { "artist" },
	}),
	"Both",
	"types apply to the excluded role too"
)
check(
	track_titles({ artist_ids = { ada }, credit_role = "release", credit_types = { "artist" } }),
	"Inherited,Own",
	"a credit on a hidden release counts for no track"
)
check(track_titles({ artist_ids = { ada }, credit_types = {} }), "", "no types leave no credit")

check(
	release_titles({ artist_ids = { ada }, credit_types = { "producer" } }),
	"Bea Album,Shared Produced",
	"releases holding a produced track or produced themselves"
)
check(
	release_titles({ artist_ids = { ada }, credit_role = "release", credit_types = { "producer" } }),
	"Shared Produced",
	"only the release Ada produced"
)
check(
	release_titles({ artist_ids = { ada }, exclude_credit_types = { "artist" } }),
	"Bea Album,Shared Produced",
	"the producer and composer credits remain"
)

-- A nested match reads credit types as the query it stands for does.
check(
	genre_names({ releases = { artist_ids = { ada }, credit_types = { "producer" } } }),
	"Blues,Jazz",
	"genres of the releases Ada produced on"
)
check(
	genre_names({ releases = { artist_ids = { ada }, exclude_credit_types = { "producer" } } }),
	"Jazz,Rock",
	"genres of the releases with another credit"
)
check(
	genre_names({ tracks = { artist_ids = { ada }, exclude_credit_types = { "artist", "producer" } } }),
	"Jazz",
	"genres of the track Ada composed"
)
local produced_release = { artist_ids = { ada }, credit_role = "release", credit_types = { "producer" } }
check(genre_names({ tracks = produced_release }), "Blues,Folk", "every visible release of the matched track")
check(
	genre_names({ tracks = { artist_ids = { ada }, credit_role = "release", credit_types = { "artist" } } }),
	"Rock",
	"a hidden release's credit matches no track"
)
for _, case in
	{
		{ scope = { release_ids = { ids.shared_produced } }, expected = "Blues" },
		{ scope = { release_ids = { ids.shared_plain } }, expected = "" },
		{ scope = { genre_ids = { ids.blues } }, expected = "Blues" },
		{ scope = { genre_ids = { ids.folk } }, expected = "" },
	}
do
	local match: any = table.clone(case.scope)
	for key, value in produced_release do
		match[key] = value
	end
	check(genre_names({ tracks = match }), case.expected, "a release credit counts only within the scope")
end

local ok, err = pcall(tracks.query, { credit_types = { "producer" } })
assert(not ok and string.find(tostring(err), "need artist_ids", 1, true), tostring(err))
ok, err = pcall(releases.query, { exclude_credit_types = { "producer" } })
assert(not ok and string.find(tostring(err), "need artist_ids", 1, true), tostring(err))
ok, err = pcall(genres.query, { tracks = { credit_types = { "producer" } } })
assert(not ok and string.find(tostring(err), "need artist_ids", 1, true), tostring(err))
ok, err = pcall(tracks.query, { artist_ids = { ada }, credit_types = { "drummer" } :: any })
assert(not ok and string.find(tostring(err), '"producer"', 1, true), tostring(err))
