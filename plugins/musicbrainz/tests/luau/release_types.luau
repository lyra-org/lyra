local refresh = require("./_refresh")

local STORED_OFFICIAL = {
	external_ids = { ["musicbrainz:release"] = refresh.OFFICIAL, ["musicbrainz:release-group"] = refresh.GROUP },
}

local function group_of(edition: any): refresh.Route
	return { pattern = `/ws/2/release?release-group={refresh.GROUP}&`, body = { count = 1, releases = { edition } } }
end

local function same_list(actual: { string }?, expected: { string }): boolean
	if actual == nil or #actual ~= #expected then
		return false
	end
	for index, value in expected do
		if actual[index] ~= value then
			return false
		end
	end
	return true
end

-- The release group's types are saved with the match: the primary one, and the
-- secondary ones this plugin knows, in order and once each.
local dated = refresh.release(refresh.OFFICIAL, refresh.JAPANESE_TITLES, { country = "JP", date = "2024-11-23" })
dated["release-group"]["secondary-types"] = { "Mixtape/Street", "Live", "Something new", "Live", "DJ-mix" }
refresh.routes = {
	group_of(dated),
	{ pattern = "/ws/2/artist/", body = refresh.UNAVAILABLE },
}
refresh.refresh(refresh.monitoring(STORED_OFFICIAL))
local fields = refresh.saved_fields.release
assert(fields, "the match is saved")
assert(fields.release_type == "single", "the primary type is saved")
assert(same_list(fields.secondary_types, { "mixtape", "live", "dj_mix" }), "the secondary types are saved")

-- An edition whose group comes without its types takes them from the group
-- fetched to enrich it.
local undated = refresh.release(refresh.OFFICIAL, refresh.JAPANESE_TITLES, { country = "JP" })
undated["release-group"]["primary-type"] = nil
undated["release-group"]["secondary-types"] = nil
refresh.routes = {
	group_of(undated),
	{
		pattern = `/ws/2/release-group/{refresh.GROUP}?`,
		body = {
			["first-release-date"] = "2024-11-23",
			["primary-type"] = "Album",
			["secondary-types"] = { "Soundtrack", "Audio drama" },
		},
	},
	{ pattern = "/ws/2/artist/", body = refresh.UNAVAILABLE },
}
refresh.refresh(refresh.monitoring(STORED_OFFICIAL))
fields = refresh.saved_fields.release
assert(fields.release_type == "album", "the fetched group's primary type is saved")
assert(
	same_list(fields.secondary_types, { "soundtrack", "audio_drama" }),
	"the fetched group's secondary types are saved"
)

-- A primary type this plugin doesn't know is left out rather than failing the save, and a
-- group listing only unknown secondary types leaves them unset; an empty list clears them.
local unknown_types =
	refresh.release(refresh.OFFICIAL, refresh.JAPANESE_TITLES, { country = "JP", date = "2024-11-23" })
unknown_types["release-group"]["primary-type"] = "Unknown"
unknown_types["release-group"]["secondary-types"] = { "Something new" }
refresh.routes = {
	group_of(unknown_types),
	{ pattern = `/ws/2/release-group/{refresh.GROUP}?`, body = { ["primary-type"] = "Unknown" } },
	{ pattern = "/ws/2/artist/", body = refresh.UNAVAILABLE },
}
refresh.refresh(refresh.monitoring(STORED_OFFICIAL))
local supplied = refresh.saved_supplied.release
assert(supplied and supplied.release_title, "the match is saved")
assert(not supplied.release_type, "an unknown primary type is left out")
assert(not supplied.secondary_types, "only unknown secondary types leave the field unset")

local untyped = refresh.release(refresh.OFFICIAL, refresh.JAPANESE_TITLES, { country = "JP", date = "2024-11-23" })
untyped["release-group"]["secondary-types"] = {}
refresh.routes = {
	group_of(untyped),
	{ pattern = "/ws/2/artist/", body = refresh.UNAVAILABLE },
}
refresh.refresh(refresh.monitoring(STORED_OFFICIAL))
supplied = refresh.saved_supplied.release
assert(supplied.secondary_types and refresh.saved_fields.release.secondary_types == nil, "an empty list clears them")
assert(#refresh.events_matching("/ws/2/release-group/") == 0, "a dated, typed group needs no enrichment")

-- A dated edition whose group comes without its types takes them from the group fetched to
-- enrich it, keeping its own date.
local dated_untyped =
	refresh.release(refresh.OFFICIAL, refresh.JAPANESE_TITLES, { country = "JP", date = "2024-11-23" })
dated_untyped["release-group"]["primary-type"] = nil
dated_untyped["release-group"]["secondary-types"] = nil
refresh.routes = {
	group_of(dated_untyped),
	{
		pattern = `/ws/2/release-group/{refresh.GROUP}?`,
		body = { ["first-release-date"] = "2000-01-01", ["primary-type"] = "Album", ["secondary-types"] = { "Live" } },
	},
	{ pattern = "/ws/2/artist/", body = refresh.UNAVAILABLE },
}
refresh.refresh(refresh.monitoring(STORED_OFFICIAL))
fields = refresh.saved_fields.release
assert(fields.release_date == "2024-11-23", "the edition keeps its date")
assert(fields.release_type == "album", "the fetched group's primary type is saved")
assert(same_list(fields.secondary_types, { "live" }), "the fetched group's secondary types are saved")

-- An undated edition borrowing another edition's group date keeps its group's types.
local borrowing = refresh.release(refresh.OFFICIAL, refresh.JAPANESE_TITLES, { country = "JP" })
borrowing["release-group"]["primary-type"] = "Album"
borrowing["release-group"]["secondary-types"] = { "Compilation" }
local dated_sibling = refresh.release("sibling", refresh.ENGLISH_TITLES, { country = "US", track_count = 1 })
dated_sibling["release-group"]["first-release-date"] = "1999-01-01"
refresh.routes = {
	{
		pattern = `/ws/2/release?release-group={refresh.GROUP}&`,
		body = { count = 2, releases = { borrowing, dated_sibling } },
	},
	{ pattern = "/ws/2/artist/", body = refresh.UNAVAILABLE },
}
refresh.refresh(refresh.monitoring(STORED_OFFICIAL))
fields = refresh.saved_fields.release
assert(refresh.saved_ids.release.release_id == refresh.OFFICIAL, "the stored edition is applied")
assert(fields.release_date == "1999-01-01", `the sibling's group date is borrowed, got {fields.release_date}`)
assert(fields.release_type == "album", "the group's primary type is kept")
assert(same_list(fields.secondary_types, { "compilation" }), "the group's secondary types are kept")
