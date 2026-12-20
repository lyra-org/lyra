-- A track's MusicBrainz layer is the match's whole account of the track when
-- the save knows the recording's relations, so what the match leaves out falls
-- through to the other sources; a save that doesn't know them keeps what they
-- gave. A role without credits is left to the other sources rather than cleared.
local apply = require("../../resolution/apply")
local local_release = require("../../resolution/local_release")
local refresh = require("./_refresh")

local UNKNOWN = "125ec42a-7229-4250-afc5-e057484327fe"

type Save = { node_id: string, replace: boolean, credits: { [string]: { any } } }
type Stored = {
	fields: { [string]: any },
	ids: { [string]: string },
	credits: { [string]: { any } },
	relations: { [string]: { any } },
}

-- Every save, in order.
local saves: { Save } = {}
-- Each node's layer as the server keeps it: an ordinary save replaces the
-- fields, roles and relation types it sets and keeps the rest, a replacing one
-- replaces them all, and an ID set replaces that type, an empty one clearing
-- it, whether the save replaces or not.
local stored: { [string]: Stored } = {}

local function noop() end
apply.set_provider(setmetatable({
	layer = function(_self: any, node_id: string, options: any): any
		local replace = options ~= nil and options.replace == true
		local fields: { [string]: any } = {}
		local ids: { [string]: string } = {}
		local credits: { [string]: { any } } = {}
		local relations: { [string]: { any } } = {}
		return setmetatable({
			set_field = function(_layer: any, name: string, value: any)
				fields[name] = value
			end,
			set_id = function(_layer: any, id_type: string, value: string)
				ids[id_type] = value
			end,
			set_credits = function(_layer: any, role: string, role_credits: { any })
				credits[role] = role_credits
			end,
			set_relations = function(_layer: any, relation_type: string, related: { any })
				relations[relation_type] = related
			end,
			save = function(): boolean
				local layer = stored[node_id] or { fields = {}, ids = {}, credits = {}, relations = {} }
				if replace then
					layer.fields, layer.credits, layer.relations = {}, {}, {}
				end
				for name, value in fields do
					layer.fields[name] = value
				end
				for role, role_credits in credits do
					layer.credits[role] = role_credits
				end
				for relation_type, related in relations do
					layer.relations[relation_type] = related
				end
				for id_type, value in ids do
					layer.ids[id_type] = if value == "" then nil else value
				end
				stored[node_id] = layer
				table.insert(saves, {
					node_id = node_id,
					replace = replace,
					credits = table.clone(credits),
				})
				return true
			end,
		}, {
			__index = function()
				return noop
			end,
		})
	end,
	ensure_artist = function(_self: any, request: any): string
		return `ensured:{request.id_value}`
	end,
}, {
	__index = function()
		return noop
	end,
}) :: any)
apply.set_artist_reader(function(_ids: { string }): { [string]: any }
	return {}
end)

local function credit(id: string, name: string): any
	return { name = name, artist = { id = id, name = name } }
end

-- A MusicBrainz release of `titles`, each track credited to `track_credits`,
-- its recording's `relations` inline unless nil.
local function mb_release(titles: { string }, track_credits: { any }, relations: { any }?): any
	local tracks = {}
	for position, title in titles do
		table.insert(tracks, {
			id = `mb-track-{position}`,
			title = title,
			position = position,
			length = 200000,
			recording = { id = `mb-recording-{position}`, relations = relations },
			["artist-credit"] = track_credits,
		})
	end
	return {
		id = "mb-release",
		title = "Album",
		status = "Official",
		date = "2021-01-01",
		["artist-credit"] = { credit("mb-band", "Band") },
		["release-group"] = {
			id = "mb-group",
			["first-release-date"] = "2021-01-01",
			["primary-type"] = "Album",
			["secondary-types"] = {},
		},
		media = { { position = 1, ["track-count"] = #tracks, tracks = tracks } },
	}
end

-- Applies `release` to local tracks titled `titles`, by `artists` unless nil.
local function apply_release(release: any, titles: { string }, artists: { any }?)
	table.clear(saves)
	local tracks = {}
	for position, title in titles do
		table.insert(tracks, {
			id = `t{position}`,
			track_title = title,
			disc = 1,
			track = position,
			duration_ms = 200000,
			artists = artists,
		})
	end
	local info = local_release.from_context({
		id = "release",
		release_title = "Album",
		artists = artists,
		tracks = tracks,
		library = { language = "jpn", country = "JP" },
	} :: any)
	local thread = coroutine.create(function()
		assert(apply.process_release(release, info), "the release applies")
	end)
	local resumed, err = coroutine.resume(thread)
	assert(resumed, tostring(err))
end

local function saves_of(node_id: string): { Save }
	local found = {}
	for _, save in saves do
		if save.node_id == node_id then
			table.insert(found, save)
		end
	end
	return found
end

local function credited(save: Save, role: string): { string }?
	local credits = save.credits[role]
	if credits == nil then
		return nil
	end
	local ids = {}
	for _, entry in credits do
		table.insert(ids, entry.artist_id)
	end
	return ids
end

local AMY = { { id = "amy", artist_name = "Amy" } }
local TITLES = { "One", "Two" }

-- A save with the recording's relations at hand replaces the track's layer.
apply_release(mb_release(TITLES, { credit("mb-amy", "Amy") }, {}), TITLES, AMY)
local t1 = saves_of("t1")
assert(#t1 == 1 and t1[1].replace, "the whole account replaces the track's layer")

-- A recording crediting only a special purpose artist credits no artist, and
-- relations naming no one clear no role: both fall through to the other sources.
apply_release(mb_release(TITLES, { credit(UNKNOWN, "[unknown]") }, {}), TITLES, AMY)
t1 = saves_of("t1")
assert(t1[1].replace, "the track's layer is replaced")
assert(t1[1].credits.artist == nil, "no artist role is stated")
assert(next(t1[1].credits) == nil, `no role is cleared: {next(t1[1].credits)}`)

-- A track whose local artists aren't known still gets the recording's artists.
apply_release(mb_release(TITLES, { credit("mb-amy", "Amy") }, {}), TITLES, nil)
local credited_artists = credited(saves_of("t1")[1], "artist")
assert(
	credited_artists ~= nil and credited_artists[1] == "ensured:mb-amy" and #credited_artists == 1,
	"the recording's artist is credited"
)

-- The one track of a release whose recording's relations are still to fetch
-- saves what it has, and the fetch's save replaces the layer with it all.
local ONE = { "One" }
refresh.routes = {
	{
		pattern = "/ws/2/recording/mb-recording-1?",
		body = {
			id = "mb-recording-1",
			relations = {
				{ ["target-type"] = "artist", type = "composer", artist = { id = "mb-composer", name = "Composer" } },
			},
		},
	},
}
apply_release(mb_release(ONE, { credit("mb-amy", "Amy") }, nil), ONE, AMY)
t1 = saves_of("t1")
assert(#t1 == 2, `the track saves twice: {#t1}`)
assert(not t1[1].replace, "the first save keeps what it doesn't state")
assert(t1[2].replace, "the fetched relations complete the account")
local composers = credited(t1[2], "composer")
assert(composers ~= nil and composers[1] == "ensured:mb-composer", "the composer is credited")
local artists_after = credited(t1[2], "artist")
assert(artists_after ~= nil and artists_after[1] == "amy", "the artist credit stays")

-- A failed fetch writes nothing more.
refresh.routes = { { pattern = "/ws/2/recording/mb-recording-1?", body = refresh.UNAVAILABLE } }
apply_release(mb_release(ONE, { credit("mb-amy", "Amy") }, nil), ONE, AMY)
t1 = saves_of("t1")
assert(#t1 == 1 and not t1[1].replace, "only the first, partial save is written")

local function stored_credited(node_id: string, role: string): { string }
	local layer = stored[node_id]
	local ids = {}
	for _, entry in if layer then layer.credits[role] or {} else {} do
		table.insert(ids, entry.artist_id)
	end
	table.sort(ids)
	return ids
end

local function artist_relation(kind: string, id: string): any
	return { ["target-type"] = "artist", type = kind, artist = { id = id, name = id } }
end

local function same(found: { string }, wanted: { string }): boolean
	return table.concat(found, ",") == table.concat(wanted, ",")
end

-- A release whose recordings' relations aren't inline leaves the roles they
-- give as stored, when no fetch completes the account.
table.clear(stored)
refresh.routes = {}
local COMPOSED = { artist_relation("composer", "mb-composer") }
apply_release(mb_release(TITLES, { credit("mb-amy", "Amy") }, COMPOSED), TITLES, AMY)
assert(same(stored_credited("t1", "composer"), { "ensured:mb-composer" }), "the composer is stored")
apply_release(mb_release(TITLES, { credit("mb-amy", "Amy") }, nil), TITLES, AMY)
assert(same(stored_credited("t1", "composer"), { "ensured:mb-composer" }), "the stored composer stays")
assert(not saves_of("t1")[1].replace, "a save without the relations keeps what it doesn't state")

-- A character credited with its voice gives a vocalist, as a vocal relation
-- does. A save that doesn't know the relations leaves the role as stored, so
-- a failed fetch keeps the singer the relation gave.
local VOICED = {
	{ name = "Chara", joinphrase = " (CV: ", artist = { id = "mb-chara", name = "Chara", type = "Character" } },
	{ name = "Voice", joinphrase = ")", artist = { id = "mb-voice", name = "Voice" } },
}
local BOTH_VOCALISTS = { "ensured:mb-singer", "ensured:mb-voice" }
table.clear(stored)
refresh.routes = { { pattern = "/ws/2/artist/", body = refresh.UNAVAILABLE } }
apply_release(mb_release(ONE, VOICED, { artist_relation("vocal", "mb-singer") }), ONE, AMY)
assert(same(stored_credited("t1", "vocalist"), BOTH_VOCALISTS), "both vocalists are stored")
refresh.routes = {
	{ pattern = "/ws/2/recording/mb-recording-1?", body = refresh.UNAVAILABLE },
	{ pattern = "/ws/2/artist/", body = refresh.UNAVAILABLE },
}
apply_release(mb_release(ONE, VOICED, nil), ONE, AMY)
assert(same(stored_credited("t1", "vocalist"), BOTH_VOCALISTS), "a failed fetch keeps the singer")
assert(#saves_of("t1") == 1, "the fetch saves nothing")

-- The fetch that gives the relations states the whole role, with the voice.
table.clear(stored)
refresh.routes = {
	{
		pattern = "/ws/2/recording/mb-recording-1?",
		body = { id = "mb-recording-1", relations = { artist_relation("vocal", "mb-singer") } },
	},
	{ pattern = "/ws/2/artist/", body = refresh.UNAVAILABLE },
}
apply_release(mb_release(ONE, VOICED, nil), ONE, AMY)
assert(same(stored_credited("t1", "vocalist"), BOTH_VOCALISTS), "the fetched account has both vocalists")

-- A recording answered without relations leaves them unknown, so the track
-- keeps its stored work and the credits its relations gave.
local PERFORMED = {
	{ ["target-type"] = "work", type = "performance", work = { id = "mb-work", relations = {} } },
	artist_relation("composer", "mb-composer"),
}
table.clear(stored)
refresh.routes = {}
apply_release(mb_release(ONE, { credit("mb-amy", "Amy") }, PERFORMED), ONE, AMY)
local work_layer = stored.t1
assert(work_layer and work_layer.ids.work_id == "mb-work", "the work is stored")
refresh.routes = { { pattern = "/ws/2/recording/mb-recording-1?", body = { id = "mb-recording-1" } } }
apply_release(mb_release(ONE, { credit("mb-amy", "Amy") }, nil), ONE, AMY)
assert(stored.t1.ids.work_id == "mb-work", "the stored work stays")
assert(same(stored_credited("t1", "composer"), { "ensured:mb-composer" }), "the stored composer stays")
assert(#saves_of("t1") == 1, "a recording without relations saves nothing more")

-- An artist answered without relations leaves them unknown, so the artist
-- keeps the relations stored for it.
local GROUP = { { name = "Group", artist = { id = "mb-group", name = "Group", type = "Group" } } }
local function group_response(relations: { any }?): any
	return { id = "mb-group", name = "Group", type = "Group", relations = relations }
end
local MEMBER = {
	{
		["target-type"] = "artist",
		type = "member of band",
		direction = "backward",
		artist = { id = "mb-member", name = "Member" },
	},
}
table.clear(stored)
refresh.routes = { { pattern = "/ws/2/artist/mb-group?", body = group_response(MEMBER) } }
apply_release(mb_release(TITLES, GROUP, {}), TITLES, AMY)
local group_layer = stored["ensured:mb-group"]
local members = group_layer and group_layer.relations.member_of
assert(members and #members == 1 and members[1].artist_id == "ensured:mb-member", "the member is stored")
refresh.routes = { { pattern = "/ws/2/artist/mb-group?", body = group_response(nil) } }
apply_release(mb_release(TITLES, GROUP, {}), TITLES, AMY)
members = stored["ensured:mb-group"].relations.member_of
assert(members and #members == 1, "the stored member stays")
assert(not saves_of("ensured:mb-group")[1].replace, "an artist without relations doesn't replace its layer")
