local fixture = ...
local artists = require("@lyra/artists")
local entities = require("@lyra/entities")
local metadata = require("@lyra/metadata")

local provider = metadata.Provider.new("identity-test")
provider:id({ id_type = "artist_id", entity = "artist", unique = true, scheme = "identity-test:artist" })
provider:id({ id_type = "note", entity = "artist", scheme = "identity-test:note" })

local amy = fixture.ids.amy

local function held(id: string, scheme: string): string?
	local projected = entities.get({ id }, { include = "external_ids" })[id] :: entities.ArtistProjectionInfo
	local external_ids = projected.includes.external_ids
	return if external_ids then external_ids[scheme] else nil
end

local function name_of(id: string): string
	return artists.get({ id })[id].artist_name
end

local function save(id_value: string, name: string, options: metadata.SetIdOptions?): boolean
	local layer = provider:layer(amy)
	layer:set_id("artist_id", id_value, options)
	layer:set_field("artist_name", name)
	return layer:save()
end

assert(save("amy", "Amy Lee") == true, "the first save reports it saved")
assert(held(amy, "identity-test:artist") == "amy", "the first value is saved")

-- A layer naming another value of a unique ID type describes another artist:
-- nothing of it is saved, and the save says so.
assert(save("various", "Various Artists") == false, "the refused save reports it")
assert(held(amy, "identity-test:artist") == "amy", "the stored value stays")
assert(name_of(amy) == "Amy Lee", `the layer's fields aren't saved: {name_of(amy)}`)

-- Reading the artist's own record again may move it.
assert(save("amy-merged", "Amy", { reassign = true }) == true, "a reassigning save reports it saved")
assert(held(amy, "identity-test:artist") == "amy-merged", "a reassigning save replaces the value")
assert(name_of(amy) == "Amy", `the reassigning layer saves: {name_of(amy)}`)

-- An ID type not declared unique moves freely.
for _, value in { "first", "second" } do
	local layer = provider:layer(amy)
	layer:set_id("note", value)
	layer:save()
end
assert(held(amy, "identity-test:note") == "second", "a value of a non-unique type is replaced")

local ok, err = pcall(function()
	provider:layer(amy):set_id("artist_id", "x", { reassigns = true } :: any)
end)
assert(not ok and string.find(tostring(err), "reassigns", 1, true), tostring(err))

-- An artist the provider found no match for isn't given an ID by name alone.
provider:mark_unmatched(fixture.ids.bea, { "artist_id" })
local found = provider:ensure_artist({ id_type = "artist_id", id_value = "bea", artist_name = "Bea" })
assert(found ~= fixture.ids.bea, "the unmatched artist isn't taken by name")

-- A layer giving a scanned character a person's type doesn't give it the
-- person's id either, and the save says so.
local chara = provider:layer(fixture.ids.chara)
chara:set_id("artist_id", "chara-person")
chara:set_field("artist_type", "person")
assert(chara:save() == false, "the conflicting save reports the artist took no identity")
assert(held(fixture.ids.chara, "identity-test:artist") == nil, "the person's id isn't saved")

-- A name several of the provider's artists share takes no artist by it.
local shared = provider:ensure_artist({
	id_type = "artist_id",
	id_value = "cleo-1",
	artist_name = "Cleo",
	match_by_name = false,
})
assert(shared ~= fixture.ids.cleo, "the artist going by the name isn't taken")
assert(held(fixture.ids.cleo, "identity-test:artist") == nil, "the local artist keeps no id")
local matched = provider:ensure_artist({ id_type = "artist_id", id_value = "cleo-2", artist_name = "Cleo" })
assert(matched == fixture.ids.cleo, "by default the artist going by the name takes the id")
