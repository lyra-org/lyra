local fixture = ...
local lyrics = require("@lyra/lyrics")

local song = fixture.ids.song

assert(#lyrics.by_track({ song })[song] == 2, "the provider's entry and the tagged one")
assert(lyrics.remove_all(song) == true)
local left = lyrics.by_track({ song })[song]
assert(#left == 1 and left[1].id == fixture.ids.tagged, "local lyrics follow the files, not removals")
assert(lyrics.remove_all(song) == false, "nothing removable left")
