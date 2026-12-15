local fixture = ...

local item_ids = require("../../protocol/items/identifiers")
local listing = require("../../protocol/items/listing")
local options = require("../../protocol/items/options")

-- Listed items of every kind carry the caller's own favorites, whichever items the page holds.

local ids = fixture.ids

local function list(params: { [string]: string }): { any }
	local raw: { [string]: { string } } = { Recursive = { "true" }, SortBy = { "SortName" } }
	for key, value in params do
		raw[key] = { value }
	end
	return listing.list_items(options.for_user(options.parse(raw :: any), fixture.users.listener)) :: any
end

local function check(params: { [string]: string }, expected: string, why: string)
	local listed = {}
	for _, item in list(params) do
		table.insert(listed, `{item.Name}={item.UserData.IsFavorite}`)
	end
	local actual = table.concat(listed, ",")
	assert(actual == expected, `{why}: expected "{expected}", got "{actual}"`)
end

-- A track doesn't take its album's favorite, nor an album its tracks'.
check({ IncludeItemTypes = "Audio" }, "Other=false,Song=true,Third=false", "tracks")
check({ IncludeItemTypes = "MusicAlbum" }, "Album=false,Second=true", "albums")
check({ IncludeItemTypes = "MusicArtist" }, "Amy=true,Bob=false", "artists")
check({ IncludeItemTypes = "Playlist" }, "Mix=true,Rest=false", "playlists")

local mixed = {}
for _, key in { "song", "plain", "album", "second", "amy", "bob", "mix", "rest" } do
	table.insert(mixed, item_ids.encode(ids[key]) :: string)
end
local favorite_by_name: { [string]: boolean } = {}
for _, item in list({ Ids = table.concat(mixed, ",") }) do
	favorite_by_name[item.Name] = item.UserData.IsFavorite
end
for name, expected in
	{ Song = true, Other = false, Album = false, Second = true, Amy = true, Bob = false, Mix = true, Rest = false }
do
	assert(favorite_by_name[name] == expected, `{name} on a mixed page: {favorite_by_name[name]}`)
end

-- The favorite filter agrees with what the items show, both ways.
for kind, names in
	{
		Audio = { "Song=true", "Other=false,Third=false" },
		MusicAlbum = { "Second=true", "Album=false" },
		MusicArtist = { "Amy=true", "Bob=false" },
		Playlist = { "Mix=true", "Rest=false" },
	}
do
	check({ IncludeItemTypes = kind, Filters = "IsFavorite" }, names[1], `favorite {kind}`)
	check({ IncludeItemTypes = kind, IsFavorite = "false" }, names[2], `{kind} without the favorites`)
end

for _, item in list({ IncludeItemTypes = "Audio", EnableUserData = "false" }) do
	assert(item.UserData == nil, "no user data when it is turned off")
end
