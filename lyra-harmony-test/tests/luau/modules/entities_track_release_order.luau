local fixture = ...

local entities = require("@lyra/entities")
local releases = require("@lyra/releases")

-- A track on several releases lists the ones the caller can see in name order, through either
-- module, whichever release holds it first.
local song = fixture.ids.song
local expected = { fixture.ids.alpha, fixture.ids.zebra }

local function ids(list: { { id: string } }): { string }
	local found = {}
	for _, release in list do
		table.insert(found, release.id)
	end
	return found
end

local function same(found: { string }, what: string)
	assert(#found == #expected, `{what}: {#found} releases`)
	for index, id in expected do
		assert(found[index] == id, `{what}: release {index} is {found[index]}`)
	end
end

same(ids(releases.by_track({ song })[song]), "releases.by_track")
local projected = entities.get({ song }, { include = "releases" })[song] :: entities.TrackProjectionInfo
same(ids(projected.includes.releases :: any), "entities.get")
