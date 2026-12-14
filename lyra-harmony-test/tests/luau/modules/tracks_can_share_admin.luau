local fixture = ...
local tracks = require("@lyra/tracks")

local ids = fixture.ids
local users = fixture.users

-- An admin caller sees every track, so only the listed users decide.
assert(tracks.can_share({}, { ids.secret, ids.song }), "an admin alone sees every track")
assert(tracks.can_share({ users.outsider }, { ids.secret }), "a user granted the track's library")
assert(not tracks.can_share({ users.outsider }, { ids.secret, ids.song }), "a user not granted one")
