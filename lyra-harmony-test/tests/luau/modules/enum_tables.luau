-- Enumerated values are string unions, so no module exports a table of them.
local modules: { [string]: any } = {
	artists = require("@lyra/artists"),
	entities = require("@lyra/entities"),
	metadata = require("@lyra/metadata"),
}

local removed = {
	artists = { "CreditType", "ArtistType", "ArtistRelationType" },
	entities = { "CreditType", "ArtistCreditSource" },
	metadata = { "CreditType", "ArtistType", "ArtistRelationType", "EntityType" },
}

for module, names in removed do
	for _, name in names do
		assert(modules[module][name] == nil, `{module}.{name} is exported`)
	end
end
