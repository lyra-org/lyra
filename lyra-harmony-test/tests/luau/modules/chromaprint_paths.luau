local fixture = ...

local chromaprint = require("@lyra/chromaprint")
local entries = require("@lyra/entries")

-- A file that isn't on disk fails without naming where it was looked for.
local unresolved = 0
for _, entry in entries.by_track({ fixture.ids.s1 })[fixture.ids.s1] do
	local ok, err = pcall(chromaprint.compute, entry.id)
	local message = tostring(err)
	assert(ok or not string.find(message, "Private", 1, true), `the error names the path: {message}`)
	if not ok and string.find(message, "resolve", 1, true) then
		unresolved += 1
	end
end
assert(unresolved == 1, `{unresolved} entries failed to resolve`)
