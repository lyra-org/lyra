local fixture, harness = ...
local tracks = require("@lyra/tracks")

local ids = fixture.ids
local users = fixture.users
local MISSING = "missing"

local function check(actual: boolean, expected: boolean, why: string)
	assert(actual == expected, `{why}: expected {expected}, got {actual}`)
end

check(tracks.can_share({ users.friend }, { ids.song }), true, "users seeing every track")
check(tracks.can_share({ users.listener, users.friend }, { ids.song }), true, "the caller listed too")
check(tracks.can_share({ users.friend, users.outsider }, { ids.song }), false, "one user not seeing a track")
check(tracks.can_share({ users.friend }, { ids.song, ids.secret }), false, "the caller not seeing a track")
check(tracks.can_share({ users.admin }, { ids.song }), true, "an admin without grants")

check(tracks.can_share({ MISSING }, { ids.song }), false, "a missing user")
check(tracks.can_share({ users.friend }, { ids.song, MISSING }), false, "a missing track")

check(tracks.can_share({}, { ids.song }), true, "the caller alone")
check(tracks.can_share({}, { ids.secret }), false, "the caller alone, not seeing a track")
check(tracks.can_share({ users.outsider }, {}), true, "no tracks")
check(tracks.can_share({}, {}), true, "nothing at all")
check(tracks.can_share({ MISSING }, {}), false, "no tracks, with a missing user")

local ok = harness.plugin:call(function()
	return pcall(tracks.can_share, { users.friend }, { ids.song })
end)
assert(not ok, "an unauthenticated caller is refused")
