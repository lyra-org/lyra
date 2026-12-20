local fixture = ...
local artists = require("@lyra/artists")
local metadata = require("@lyra/metadata")

local provider = metadata.Provider.new("layer-writes-test")
provider:id({ id_type = "artist_id", entity = "artist", scheme = "layer-writes-test:artist" })

local amy = fixture.ids.amy

local function sort_name(): string?
	return artists.get({ amy })[amy].sort_name
end

local first = provider:layer(amy)
first:set_field("artist_name", "Amy Lee")
first:set_field("sort_name", "Lee, Amy")
first:save()
assert(sort_name() == "Lee, Amy", `the first save states the sort name: {sort_name()}`)

-- A save keeps the fields it doesn't set.
local renamed = provider:layer(amy)
renamed:set_field("artist_name", "Amy Lee")
renamed:save()
assert(sort_name() == "Lee, Amy", `an ordinary save keeps the sort name: {sort_name()}`)

-- A replacing save is the provider's whole account: what it leaves out goes.
local whole = provider:layer(amy, { replace = true })
whole:set_field("artist_name", "Amy Lee")
whole:save()
assert(sort_name() ~= "Lee, Amy", `a replacing save drops the sort name: {sort_name()}`)
