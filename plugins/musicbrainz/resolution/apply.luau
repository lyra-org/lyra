--!strict
-- This Source Code Form is subject to the terms of the Lyra Public License,
-- v1.0. If a copy of the Lyra Public License was not distributed with this file,
-- You can obtain one here:
-- www.meshiplaw.com/lyra.

local artists = require("@lyra/artists")
local genres = require("@lyra/genres")
local metadata = require("@lyra/metadata")
local serde = require("@harmony/serde")

local local_release = require("./local_release")
local musicbrainz_api = require("./musicbrainz_api")
local text_helpers = require("./text_helpers")
local track_helpers = require("./track_helpers")

type JsonValue = serde.JsonValue
type JsonObject = { [string]: JsonValue }
type LocalRelease = local_release.LocalRelease
type ReleaseContext = local_release.ReleaseContext
type LocalArtist = track_helpers.LocalArtist
type LocalTrack = track_helpers.LocalTrack
type ReleaseArtist = track_helpers.ReleaseArtist
type ReleaseArtistCredit = track_helpers.ReleaseArtistCredit
type ReleaseGroup = track_helpers.ReleaseGroup
type ReleaseGenre = track_helpers.ReleaseGenre
type Release = track_helpers.Release
type Relation = musicbrainz_api.Relation
type RecordingResult = musicbrainz_api.RecordingResult
type EnsureArtistRequest = metadata.EnsureArtistRequest
type ArtistType = metadata.ArtistType
type Provider = metadata.Provider
type ArtistReader = (ids: { string }) -> { [string]: artists.Artist }

type ArtistRelationType = metadata.ArtistRelationType
type LayerRelationInput = metadata.LayerRelationInput
-- One relation type's whole set of artists relating to a layer's artist.
type RelationSet = { relation_type: ArtistRelationType, relations: { LayerRelationInput } }

local enrichment_get = musicbrainz_api.enrichment_get
local mb_get = musicbrainz_api.mb_get
local json_string_field = musicbrainz_api.json_string_field
local json_array_field = musicbrainz_api.json_array_field
local group_secondary_types = musicbrainz_api.secondary_types
local normalize_release_artist = musicbrainz_api.normalize_release_artist
local normalize_recording_result = musicbrainz_api.normalize_recording_result
local normalize_relations = musicbrainz_api.normalize_relations
local normalize_title = text_helpers.normalize_title
local trim_text = text_helpers.trim_text
local is_generic_artist = text_helpers.is_generic_artist
local is_placeholder_text = text_helpers.is_placeholder_text
local same_artist_name = text_helpers.same_artist_name
local names_sort_name = text_helpers.names_sort_name
local compute_track_count = track_helpers.compute_track_count
local assign_release_tracks = track_helpers.assign_release_tracks
local should_preserve_local_track_positions = track_helpers.should_preserve_local_track_positions
local created_before = track_helpers.created_before

local provider: Provider? = nil
local read_artists: ArtistReader = artists.get

local ARTIST_SCHEME = "musicbrainz:artist"

-- MusicBrainz's special purpose artists, which credit no one in particular: no
-- artist's identity, and no artist of their own.
local SPECIAL_PURPOSE_ARTIST_IDS: { [string]: true } = {
	["89ad4ac3-39f7-470e-963a-56509c546377"] = true, -- Various Artists
	["125ec42a-7229-4250-afc5-e057484327fe"] = true, -- [unknown]
	["314e1c25-dde7-4e4d-b2f4-0a7b9f7c56dc"] = true, -- [dialogue]
	["80a8851f-444c-4539-892b-ad2a49292aa9"] = true, -- [language instruction]
	["eec63d3c-3b81-4ad4-b1e4-7c147d4d2b61"] = true, -- [no artist]
	["9be7f096-97ec-4615-8957-8d40b5dcbc41"] = true, -- [traditional]
	["f731ccc4-e22a-43af-a747-64213329e088"] = true, -- [anonymous]
	["a0ef7e1d-44ff-4039-9435-7d5fefdeecc9"] = true, -- [theatre]
}

local function is_special_purpose(mb_artist: ReleaseArtist?): boolean
	local mb_artist_id = if mb_artist then mb_artist.id else nil
	return mb_artist_id ~= nil and SPECIAL_PURPOSE_ARTIST_IDS[mb_artist_id] == true
end

-- MusicBrainz's primary release group types, lowercased as layers spell them.
local PRIMARY_TYPES: { [string]: true } = {
	album = true,
	single = true,
	ep = true,
	broadcast = true,
	other = true,
}

-- A primary release group type as layers spell it, or nil for one this plugin doesn't know.
local function primary_type_value(name: string?): string?
	local lowered = if name then string.lower(name) else nil
	return if lowered and PRIMARY_TYPES[lowered] then lowered else nil
end

-- MusicBrainz's secondary release group types, as layers spell them.
local SECONDARY_TYPES: { [string]: string } = {
	["Compilation"] = "compilation",
	["Soundtrack"] = "soundtrack",
	["Spokenword"] = "spokenword",
	["Interview"] = "interview",
	["Audiobook"] = "audiobook",
	["Audio drama"] = "audio_drama",
	["Live"] = "live",
	["Remix"] = "remix",
	["DJ-mix"] = "dj_mix",
	["Mixtape/Street"] = "mixtape",
	["Demo"] = "demo",
	["Field recording"] = "field_recording",
}

-- Sets a release layer's secondary types to the release group's, clearing
-- them when it has none. Types this plugin doesn't know are left out, and a
-- group listing only those leaves the field unset.
local function set_secondary_types(release_layer: metadata.Layer, names: { string })
	if #names == 0 then
		release_layer:set_field("secondary_types", nil)
		return
	end
	local types: { JsonValue } = {}
	for _, name in names do
		local secondary_type = SECONDARY_TYPES[name]
		if secondary_type and not table.find(types, secondary_type) then
			table.insert(types, secondary_type)
		end
	end
	if #types > 0 then
		release_layer:set_field("secondary_types", types)
	end
end

local module = {}

function module.set_provider(provider_instance: Provider)
	provider = provider_instance
end

function module.set_artist_reader(reader: ArtistReader)
	read_artists = reader
end

-- Fills in the creation times `created_at_ms` lacks for `artist_ids`, read in
-- one batch.
local function read_artist_creation_times(created_at_ms: { [string]: number }, artist_ids: { string })
	local missing: { string } = {}
	for _, artist_id in artist_ids do
		if created_at_ms[artist_id] == nil and not table.find(missing, artist_id) then
			table.insert(missing, artist_id)
		end
	end
	if #missing == 0 then
		return
	end
	for artist_id, artist in read_artists(missing) do
		if artist.created_at_ms ~= nil then
			created_at_ms[artist_id] = artist.created_at_ms
		end
	end
end

function module.set_track_id(track_id: string, id_type: string, id_value: string)
	local current_provider = provider
	if current_provider ~= nil then
		local track_layer = current_provider:layer(track_id)
		track_layer:set_id(id_type, id_value)
		track_layer:save()
	end
end

local function unmatch(node_id: string, id_types: { string })
	local current_provider = provider
	if current_provider ~= nil then
		current_provider:mark_unmatched(node_id, id_types)
	end
end

local TRACK_ID_TYPES = { "recording_id", "release_track_id", "work_id" }

-- Unmatches the release, its tracks and its artists, once nothing matched it.
-- Does nothing after a failed request: an outage must not discard a match
-- that a later refresh would confirm.
function module.unmatch_release(release_context: ReleaseContext)
	if musicbrainz_api.request_failed() then
		return
	end
	local release_entity_id = release_context.id
	if release_entity_id ~= nil then
		unmatch(release_entity_id, { "release_id", "release_group_id" })
	end
	for _, track: LocalTrack in release_context.tracks do
		if track.id then
			unmatch(track.id, TRACK_ID_TYPES)
		end
	end
	local unmatched_artists: { [string]: boolean } = {}
	local_release.for_each_local_artist(release_context, function(artist: LocalArtist)
		if artist.id and not unmatched_artists[artist.id] then
			unmatched_artists[artist.id] = true
			unmatch(artist.id, { "artist_id" })
		end
	end)
end

local function artist_type_for_musicbrainz(mb_artist_type: string?): ArtistType?
	if mb_artist_type == nil then
		return nil
	end

	local normalized_type = string.lower(mb_artist_type)
	if normalized_type == "person" then
		return "person"
	elseif normalized_type == "group" then
		return "group"
	elseif normalized_type == "character" then
		return "character"
	elseif normalized_type == "orchestra" then
		return "orchestra"
	elseif normalized_type == "choir" then
		return "choir"
	end

	return nil
end

-- Local artist `artist_id`'s layer for `mb_artist`, unsaved. With `reassign`,
-- saving it may replace another MusicBrainz artist the local one held. With
-- `replace`, the layer is the artist record's whole account, so what it leaves
-- out falls through to the other sources.
local function artist_layer_for(
	artist_id: string?,
	mb_artist: ReleaseArtist?,
	relation_sets: { RelationSet }?,
	reassign: boolean,
	replace: boolean
): metadata.Layer?
	local current_provider = provider
	if
		not artist_id
		or mb_artist == nil
		or not mb_artist.id
		or is_special_purpose(mb_artist)
		or current_provider == nil
	then
		return nil
	end
	local artist_layer = current_provider:layer(artist_id, { replace = replace })
	artist_layer:set_field("artist_name", mb_artist.name)
	if mb_artist["sort-name"] then
		artist_layer:set_field("sort_name", mb_artist["sort-name"])
	end
	local mb_artist_type = mb_artist["type"]
	if mb_artist_type and artist_type_for_musicbrainz(mb_artist_type) then
		artist_layer:set_field("artist_type", string.lower(mb_artist_type))
	end
	artist_layer:set_id("artist_id", mb_artist.id, { reassign = reassign })
	for _, relation_set in relation_sets or {} do
		artist_layer:set_relations(relation_set.relation_type, relation_set.relations)
	end
	return artist_layer
end

-- The entity of MusicBrainz artist `mb_artist`. Unless `match_by_name` is
-- false, a local artist going by its name may become it.
local function ensure_artist_entity(mb_artist: ReleaseArtist?, match_by_name: boolean?): string?
	local current_provider = provider
	if mb_artist == nil or not mb_artist.id or is_special_purpose(mb_artist) or current_provider == nil then
		return nil
	end
	local artist_name = trim_text(mb_artist.name)
	if artist_name == "" or is_generic_artist(artist_name) then
		return nil
	end
	local request: EnsureArtistRequest = {
		id_type = "artist_id",
		id_value = mb_artist.id,
		artist_name = artist_name,
	}
	if mb_artist["sort-name"] then
		request.sort_name = mb_artist["sort-name"]
	end
	local artist_type = artist_type_for_musicbrainz(mb_artist["type"])
	if artist_type then
		request.artist_type = artist_type
	end
	if match_by_name == false then
		request.match_by_name = false
	end
	local ok, artist_id = pcall(current_provider.ensure_artist, current_provider, request)
	if not ok or not artist_id then
		return nil
	end
	return artist_id
end

-- The MusicBrainz artists among `credits` whose name another of them shares, a
-- name that can't tell them apart, so none may take a local artist by it.
local function artists_sharing_names(credits: { ReleaseArtistCredit }): { [string]: boolean }
	local first_by_name: { [string]: string } = {}
	local shared: { [string]: boolean } = {}
	for _, credit: ReleaseArtistCredit in credits do
		local mb_artist = credit.artist
		local mb_id = if mb_artist then mb_artist.id else nil
		if mb_artist == nil or mb_id == nil then
			continue
		end
		local name = string.lower(trim_text(mb_artist.name))
		local first: string? = first_by_name[name]
		if first == nil then
			first_by_name[name] = mb_id
		elseif first ~= mb_id then
			shared[first] = true
			shared[mb_id] = true
		end
	end
	return shared
end

local MB_ARTIST_RELATION_MAP: { [string]: ArtistRelationType? } = {
	["voice actor"] = "voice_actor",
	["member of band"] = "member_of",
}
local IMPORTED_RELATION_TYPES: { string } = { "voice actor", "member of band" }

type PendingArtistRelation = {
	artist_id: string,
	attributes: { [string]: string },
}

local function musicbrainz_artist_type_has_imported_relations(mb_artist_type: string?): boolean
	local normalized_type = if mb_artist_type then string.lower(mb_artist_type) else nil
	return normalized_type == "character" or normalized_type == "group"
end

local function collect_artist_relation_attributes(target: { [string]: string }, attributes: { string }?)
	if attributes == nil then
		return
	end
	for _, raw_attr in attributes do
		local attr = trim_text(raw_attr)
		if attr ~= "" then
			target[attr] = attr
		end
	end
end

local function artist_relation_attributes_string(attributes: { [string]: string }): string?
	local parts: { string } = {}
	for _, attr in attributes do
		table.insert(parts, attr)
	end
	table.sort(parts)
	if #parts == 0 then
		return nil
	end
	return table.concat(parts, ", ")
end

-- The relations into the artist a response describes, one set per imported
-- type it has any of; a type it has none of is left to the other sources. A
-- forward relation belongs to the related artist's own set, which this
-- response does not describe in full, so only backward ones count. One that
-- resolves to the artist itself is left out, since an artist cannot relate to
-- itself. Nil when the response has no relations, so they are unknown.
local function artist_relation_sets(artist_id: string, response: JsonObject): { RelationSet }?
	local raw_relations = json_array_field(response, "relations")
	if raw_relations == nil then
		return nil
	end
	local pending_by_type: { [string]: { [string]: PendingArtistRelation } } = {}
	for _, relation in normalize_relations(raw_relations) do
		if relation["target-type"] ~= "artist" or relation.direction ~= "backward" then
			continue
		end
		local relation_type_str = relation["type"]
		if type(relation_type_str) ~= "string" then
			continue
		end
		local mb_type = string.lower(relation_type_str)
		if MB_ARTIST_RELATION_MAP[mb_type] == nil then
			continue
		end

		local related_artist = relation.artist
		if related_artist == nil or not related_artist.id or not related_artist.name then
			continue
		end

		local related_artist_id = ensure_artist_entity({
			id = related_artist.id,
			name = related_artist.name,
			["sort-name"] = related_artist["sort-name"],
			["type"] = related_artist["type"],
		})
		if related_artist_id == nil or related_artist_id == artist_id then
			continue
		end

		local pending_by_artist = pending_by_type[mb_type]
		if pending_by_artist == nil then
			pending_by_artist = {}
			pending_by_type[mb_type] = pending_by_artist
		end
		local pending = pending_by_artist[related_artist_id]
		if pending == nil then
			pending = { artist_id = related_artist_id, attributes = {} }
			pending_by_artist[related_artist_id] = pending
		end
		collect_artist_relation_attributes(pending.attributes, relation.attributes)
	end

	local related_artist_ids: { string } = {}
	for _, pending_by_artist in pending_by_type do
		for related_artist_id in pending_by_artist do
			table.insert(related_artist_ids, related_artist_id)
		end
	end
	local created_at_ms: { [string]: number } = {}
	read_artist_creation_times(created_at_ms, related_artist_ids)

	local relation_sets: { RelationSet } = {}
	for _, mb_type in IMPORTED_RELATION_TYPES do
		local relation_type = MB_ARTIST_RELATION_MAP[mb_type]
		if relation_type == nil then
			continue
		end
		local pending_by_artist = pending_by_type[mb_type]
		if pending_by_artist == nil then
			continue
		end
		local relations: { LayerRelationInput } = {}
		for _, pending in pending_by_artist do
			local relation: LayerRelationInput = {
				artist_id = pending.artist_id,
				attributes = artist_relation_attributes_string(pending.attributes),
			}
			table.insert(relations, relation)
		end
		table.sort(relations, function(a: LayerRelationInput, b: LayerRelationInput): boolean
			return created_before(created_at_ms[a.artist_id], a.artist_id, created_at_ms[b.artist_id], b.artist_id)
		end)
		table.insert(relation_sets, { relation_type = relation_type, relations = relations })
	end
	return relation_sets
end

-- Local artist `artist_id`'s layer for the artist `response` describes, with
-- its relations, unsaved: the record's whole account, which replaces the
-- provider's layer on the artist. A response without relations leaves them
-- unknown, so its layer states only the record and keeps the rest as stored.
local function artist_layer_from_response(artist_id: string, response: JsonObject, reassign: boolean): metadata.Layer?
	local mb_artist = normalize_release_artist(response)
	if mb_artist == nil or not mb_artist.id or is_special_purpose(mb_artist) then
		return nil
	end
	local relation_sets = artist_relation_sets(artist_id, response)
	return artist_layer_for(artist_id, mb_artist, relation_sets, reassign, relation_sets ~= nil)
end

-- Reads the artist the local one holds again. MusicBrainz answers a merged
-- artist with the one it was merged into, which the local artist then holds.
local function refresh_artist_by_id(artist_id: string, mb_artist_id: string): boolean
	local response = mb_get(`/artist/{mb_artist_id}?inc=artist-rels`)
	local layer = if response then artist_layer_from_response(artist_id, response, true) else nil
	if layer == nil then
		return false
	end
	layer:save()
	return true
end

type Work = { id: string?, relations: { Relation }? }

-- The work a recording performs, preferring a performance relationship.
local function track_work_from_relations(relations: { Relation }?): Work?
	local fallback: Work? = nil
	if relations == nil then
		return nil
	end
	for _, relation: Relation in relations do
		if relation["target-type"] ~= "work" then
			continue
		end
		local work = relation.work
		if work == nil or type(work.id) ~= "string" or work.id == "" then
			continue
		end
		local relation_type = string.lower(relation.type or "")
		if relation_type == "performance" then
			return work
		end
		if not fallback then
			fallback = work
		end
	end
	return fallback
end

local function fetch_recording_result(recording_id: string): RecordingResult?
	local recording_response = enrichment_get(`/recording/{recording_id}?inc=work-rels+work-level-rels+artist-rels`)
	return if recording_response then normalize_recording_result(recording_response) else nil
end

type CreditType = metadata.CreditType

local MB_RELATION_TO_CREDIT: { [string]: { role: string, detail: string? }? } = {
	-- performance
	vocal = { role = "vocalist" },
	instrument = { role = "instrumentalist" },
	programming = { role = "instrumentalist", detail = "programming" },
	conductor = { role = "conductor" },
	-- composition
	arranger = { role = "arranger" },
	composer = { role = "composer" },
	lyricist = { role = "lyricist" },
	writer = { role = "writer" },
	-- production
	producer = { role = "producer" },
	engineer = { role = "engineer" },
	["audio engineer"] = { role = "engineer", detail = "audio" },
	["sound engineer"] = { role = "engineer", detail = "sound" },
	mix = { role = "mixer" },
	recording = { role = "engineer", detail = "recording" },
	["recording engineer"] = { role = "engineer", detail = "recording" },
	["balance engineer"] = { role = "engineer", detail = "balance" },
	["instrument technician"] = { role = "engineer", detail = "instrument technician" },
	editor = { role = "engineer", detail = "editor" },
	["instrument arranger"] = { role = "arranger", detail = "instrument" },
	-- remix
	remixer = { role = "remixer" },
	["dj-mixer"] = { role = "mixer", detail = "DJ mix" },
}

-- Every credit role, each the name its credit list is gathered under.
local CREDIT_ROLES: { CreditType } = {
	"artist",
	"vocalist",
	"instrumentalist",
	"composer",
	"lyricist",
	"arranger",
	"writer",
	"producer",
	"conductor",
	"engineer",
	"mixer",
	"remixer",
}

type LayerCreditInput = metadata.LayerCreditInput
-- Credits gathered for one release or track, by role name.
type CreditSets = { [string]: { LayerCreditInput } }

local function add_credit(sets: CreditSets, role_name: string, artist_id: string, detail: string?)
	local credits = sets[role_name]
	if credits == nil then
		credits = {}
		sets[role_name] = credits
	end
	for _, existing in credits do
		if existing.artist_id == artist_id and existing.detail == detail then
			return
		end
	end
	local credit: LayerCreditInput = { artist_id = artist_id, detail = detail }
	table.insert(credits, credit)
end

-- Sets each role with credits on the layer. A role without any is left unset
-- rather than cleared: MusicBrainz lacking a credit is no evidence that the
-- role is empty, so the other sources give it.
local function set_credit_roles(layer: metadata.Layer, sets: CreditSets)
	for _, role in CREDIT_ROLES do
		local credits = sets[role]
		if credits ~= nil and #credits > 0 then
			layer:set_credits(role, credits)
		end
	end
end

-- What a match states about one local track.
type TrackStatement = {
	fields: { [metadata.MetadataLayerField]: JsonValue },
	ids: { [string]: string },
	reassign: { [string]: boolean },
	credits: CreditSets,
}

-- Saves `statement` as the track's layer. A replacing save is the provider's
-- whole account of the track, so what it leaves out, or what an earlier match
-- gave, falls through to the other sources.
local function save_track_layer(track_id: string, statement: TrackStatement, replace: boolean)
	local current_provider = provider
	if current_provider == nil then
		return
	end
	local layer = current_provider:layer(track_id, { replace = replace })
	for name, value in statement.fields do
		layer:set_field(name, value)
	end
	for id_type, value in statement.ids do
		layer:set_id(id_type, value, { reassign = statement.reassign[id_type] == true })
	end
	set_credit_roles(layer, statement.credits)
	layer:save()
end

-- The roles relations give, some of which artist credits give too.
local RELATION_ROLES: { [string]: boolean } = {}
for _, mapping in MB_RELATION_TO_CREDIT do
	if mapping then
		RELATION_ROLES[mapping.role] = true
	end
end

-- What `statement` states while the track's relations are unknown. The roles
-- relations give are left as stored, since stating the part artist credits
-- give would drop the rest.
local function without_relation_roles(statement: TrackStatement): TrackStatement
	local credits: CreditSets = {}
	for role_name, role_credits in statement.credits do
		if not RELATION_ROLES[role_name] then
			credits[role_name] = role_credits
		end
	end
	return { fields = statement.fields, ids = statement.ids, reassign = statement.reassign, credits = credits }
end

-- The artist credits in the provider's order, each artist resolved to its
-- local entity: the one tagged with that MusicBrainz artist, or one ensured.
-- Of several tagged with the same MusicBrainz artist, the one created first
-- gets the credit. `created_at_ms` holds the creation times known so far, and
-- gains any read to settle such a tie.
local function artist_role_credits(
	mb_credits: { ReleaseArtistCredit },
	tagged_artist_mb_ids: { [string]: string },
	skipped_mb_ids: { [string]: boolean },
	created_at_ms: { [string]: number }
): { string }
	local candidates: { [string]: { string } } = {}
	local tied_artist_ids: { string } = {}
	for artist_id, mb_id in tagged_artist_mb_ids do
		local tagged = candidates[mb_id]
		if tagged == nil then
			candidates[mb_id] = { artist_id }
			continue
		end
		if #tagged == 1 then
			table.insert(tied_artist_ids, tagged[1])
		end
		table.insert(tagged, artist_id)
		table.insert(tied_artist_ids, artist_id)
	end
	read_artist_creation_times(created_at_ms, tied_artist_ids)
	local local_ids: { [string]: string } = {}
	for mb_id, tagged in candidates do
		local chosen = tagged[1]
		for index = 2, #tagged do
			local artist_id = tagged[index]
			if created_before(created_at_ms[artist_id], artist_id, created_at_ms[chosen], chosen) then
				chosen = artist_id
			end
		end
		local_ids[mb_id] = chosen
	end
	local artist_ids: { string } = {}
	local shared_names = artists_sharing_names(mb_credits)
	for _, credit in mb_credits do
		local mb_artist = credit.artist
		local mb_id = mb_artist and mb_artist.id
		if mb_id == nil or skipped_mb_ids[mb_id] then
			continue
		end
		local artist_id = local_ids[mb_id] or ensure_artist_entity(mb_artist, not shared_names[mb_id])
		if artist_id ~= nil and not table.find(artist_ids, artist_id) then
			table.insert(artist_ids, artist_id)
		end
	end
	return artist_ids
end

local function collect_relation_credits(sets: CreditSets, relations: { Relation })
	for _, relation: Relation in relations do
		if relation["target-type"] ~= "artist" then
			continue
		end
		local relation_type = string.lower(relation.type or "")
		local mapping = MB_RELATION_TO_CREDIT[relation_type]
		if mapping == nil then
			continue
		end
		local artist = relation.artist
		if artist == nil or not artist.id or not artist.name then
			continue
		end

		local artist_id = ensure_artist_entity({
			id = artist.id,
			name = artist.name,
			["sort-name"] = artist["sort-name"],
			["type"] = artist["type"],
		} :: ReleaseArtist)
		if not artist_id then
			continue
		end

		local detail = mapping.detail
		local attributes = relation.attributes
		if attributes and #attributes > 0 then
			detail = table.concat(attributes, ", ")
		end

		add_credit(sets, mapping.role, artist_id, detail)
	end
end

local function joinphrase_opens_character_voice(joinphrase: string?): boolean
	if joinphrase == nil then
		return false
	end
	local trimmed = string.gsub(joinphrase, "^%s+", "")
	return string.find(trimmed, "^%([cC][vV][:%.%s]") ~= nil or string.find(trimmed, "^（[cC][vV]：") ~= nil
end

local function joinphrase_closes_credit_group(joinphrase: string?): boolean
	if joinphrase == nil then
		return false
	end
	return string.find(joinphrase, ")", 1, true) ~= nil or string.find(joinphrase, "）", 1, true) ~= nil
end

local function collect_character_voice_credits(
	sets: CreditSets,
	credits: { ReleaseArtistCredit }
): { [string]: boolean }
	local linked_mb_artist_ids: { [string]: boolean } = {}
	local shared_names = artists_sharing_names(credits)

	local in_character_voice_credit = false
	for _, credit: ReleaseArtistCredit in credits do
		local artist = credit.artist
		if in_character_voice_credit and artist and artist.id and artist.name then
			local artist_id = ensure_artist_entity(artist, not shared_names[artist.id])
			if artist_id then
				add_credit(sets, "vocalist", artist_id, "character voice")
				linked_mb_artist_ids[artist.id] = true
			end
		end

		local joinphrase = credit.joinphrase
		if artist and artist["type"] == "Character" and joinphrase_opens_character_voice(joinphrase) then
			in_character_voice_credit = true
		elseif in_character_voice_credit and joinphrase_closes_credit_group(joinphrase) then
			in_character_voice_credit = false
		end
	end

	return linked_mb_artist_ids
end

type CreditMatcher = (local_name: string, credit: ReleaseArtistCredit, mb_artist: ReleaseArtist) -> boolean

local function lower_trimmed(text: string?): string
	return string.lower(trim_text(text))
end

local function names_credit_exactly(local_name: string, credit: ReleaseArtistCredit, mb_artist: ReleaseArtist): boolean
	local wanted = lower_trimmed(local_name)
	return wanted ~= "" and (wanted == lower_trimmed(credit.name) or wanted == lower_trimmed(mb_artist.name))
end

local function names_credit(local_name: string, credit: ReleaseArtistCredit, mb_artist: ReleaseArtist): boolean
	return same_artist_name(local_name, credit.name) or same_artist_name(local_name, mb_artist.name)
end

local function names_credited_sort_name(
	local_name: string,
	_credit: ReleaseArtistCredit,
	mb_artist: ReleaseArtist
): boolean
	return names_sort_name(local_name, mb_artist["sort-name"])
end

-- A character credited with its voice in brackets, which a local artist names
-- by the character's credited name followed by the same bracket.
local function names_voiced_character(
	local_name: string,
	credit: ReleaseArtistCredit,
	mb_artist: ReleaseArtist
): boolean
	local prefix = lower_trimmed(credit.name)
	if prefix == "" or mb_artist["type"] ~= "Character" or not joinphrase_opens_character_voice(credit.joinphrase) then
		return false
	end
	local wanted = string.lower(local_name)
	if string.sub(wanted, 1, #prefix) ~= prefix then
		return false
	end
	return joinphrase_opens_character_voice(string.sub(wanted, #prefix + 1))
end

-- Strictest first. A matcher naming several MusicBrainz artists settles none.
local CREDIT_MATCHERS: { CreditMatcher } = {
	names_credit_exactly,
	names_credit,
	names_credited_sort_name,
	names_voiced_character,
}

-- The MusicBrainz artist of the credit naming a local artist by its own name:
-- as credited or as the artist's name, exactly or ignoring spelling, else as
-- its sort name, else as a character credited with its voice in brackets.
local function match_credit(local_name: string?, credits: { ReleaseArtistCredit }): ReleaseArtist?
	if local_name == nil or trim_text(local_name) == "" then
		return nil
	end
	for _, matcher in CREDIT_MATCHERS do
		local found: ReleaseArtist? = nil
		for _, credit: ReleaseArtistCredit in credits do
			local mb_artist = credit.artist
			if mb_artist == nil or not mb_artist.id or not matcher(local_name, credit, mb_artist) then
				continue
			end
			if found ~= nil and found.id ~= mb_artist.id then
				return nil
			end
			found = mb_artist
		end
		if found ~= nil then
			return found
		end
	end
	return nil
end

-- The MusicBrainz artist a local artist already holds.
local function held_artist_id(local_artist: LocalArtist): string?
	local external_ids = local_artist.external_ids
	local held = if external_ids then external_ids[ARTIST_SCHEME] else nil
	return if held ~= nil and held ~= "" then held else nil
end

-- The MusicBrainz artist among `credits` a local artist is: the one it holds,
-- if credited, else the one its name names.
local function credited_artist_for(local_artist: LocalArtist, credits: { ReleaseArtistCredit }): ReleaseArtist?
	local held = held_artist_id(local_artist)
	if held == nil then
		return match_credit(local_artist.artist_name, credits)
	end
	for _, credit: ReleaseArtistCredit in credits do
		local mb_artist = credit.artist
		if mb_artist and mb_artist.id == held then
			return mb_artist
		end
	end
	return nil
end

-- Defers fetching the work a track's recording performs, with the recording's
-- relation credits, ahead of the credits `statement` already holds. Once
-- fetched, the track's layer is replaced with the whole account; a failed
-- fetch, or one that leaves the relations unknown, leaves the layer as the
-- first save left it.
local function track_work_enrichment(track_id: string, recording_id: string, statement: TrackStatement): () -> ()
	return function()
		local result = fetch_recording_result(recording_id)
		local relations = if result then result.relations else nil
		if relations == nil then
			return
		end
		local work = track_work_from_relations(relations)
		local ids = table.clone(statement.ids)
		local track_credits: CreditSets = {}
		if work and work.id then
			ids.work_id = work.id
			if work.relations then
				collect_relation_credits(track_credits, work.relations)
			end
		else
			ids.work_id = ""
		end
		collect_relation_credits(track_credits, relations)
		for role_name, role_credits in statement.credits do
			for _, credit in role_credits do
				add_credit(track_credits, role_name, credit.artist_id, credit.detail)
			end
		end
		save_track_layer(track_id, {
			fields = statement.fields,
			ids = ids,
			reassign = statement.reassign,
			credits = track_credits,
		}, true)
	end
end

local function process_release(
	release: Release,
	local_release_info: LocalRelease,
	release_group_id: string?,
	release_group_info: ReleaseGroup?
): boolean
	local release_context = local_release_info.context
	local current_provider = provider
	-- After a failed request the candidate may stand in for one that went
	-- unchecked, so nothing is applied.
	if current_provider == nil or musicbrainz_api.request_failed() then
		return false
	end
	local release_entity_id = release_context.id
	local release_id = release.id
	if release_entity_id == nil or release_id == nil then
		return false
	end
	-- Optional fetches for the applied release, run once its match is saved, so
	-- a slow or failed one can't hold back saving it.
	local enrichments: { () -> () } = {}

	local rg_info = release_group_info or release["release-group"]
	-- The match is the provider's whole account of the release: what it leaves
	-- out, such as credits naming only special purpose artists, or what an
	-- earlier match gave, falls through to the other sources.
	local release_layer = current_provider:layer(release_entity_id, { replace = true })
	local release_title = release.title
	local release_track_count = compute_track_count(release)

	if #release_context.tracks == 1 and release_track_count > 1 then
		local local_release_title = release_context.release_title
		local local_track_title = release_context.tracks[1] and release_context.tracks[1].track_title
		local norm_local_release = normalize_title(local_release_title)
		local norm_local_track = normalize_title(local_track_title)
		if
			norm_local_release ~= ""
			and norm_local_release == norm_local_track
			and normalize_title(release.title) ~= norm_local_release
		then
			release_title = local_release_title
		end
	end

	release_layer:set_field("release_title", release_title)

	local date_str = release.date or (rg_info and rg_info["first-release-date"])
	if date_str then
		release_layer:set_field("release_date", date_str)
	end

	local genre_names: { JsonValue } = {}
	local release_genres = release.genres
	if release_genres ~= nil then
		for _, genre: ReleaseGenre in release_genres do
			if genre.name then
				table.insert(genre_names, genre.name)
				genres.resolve({
					name = genre.name,
					external_id = if genre.id
						then {
							provider_id = "musicbrainz",
							id_type = "genre_id",
							id_value = genre.id,
						}
						else nil,
				})
			end
		end
	end
	if #genre_names > 0 then
		release_layer:set_field("genres", genre_names)
	end

	-- A group passed in may carry only some of its fields; the edition's own has them all.
	local edition_group = release["release-group"]
	local primary_type = primary_type_value(rg_info and rg_info["primary-type"])
		or primary_type_value(edition_group and edition_group["primary-type"])
	if primary_type then
		release_layer:set_field("release_type", primary_type)
	end
	local secondary_types: { string }? = (rg_info and rg_info["secondary-types"])
		or (edition_group and edition_group["secondary-types"])
	if secondary_types then
		set_secondary_types(release_layer, secondary_types)
	end

	-- A refresh matches the release itself, so its edition may move.
	release_layer:set_id("release_id", release_id, { reassign = true })
	local rg_id = release_group_id or (rg_info and rg_info.id)
	if rg_id then
		release_layer:set_id("release_group_id", rg_id)
	end
	if rg_id and (not date_str or not primary_type or not secondary_types) then
		local resolved_rg_id = rg_id
		table.insert(enrichments, function()
			local rg_url_data = enrichment_get(`/release-group/{resolved_rg_id}?inc=url-rels`)
			if rg_url_data == nil then
				return
			end
			local rg_date = json_string_field(rg_url_data, "first-release-date")
			if not date_str and rg_date then
				release_layer:set_field("release_date", rg_date)
			end
			local rg_primary_type = primary_type_value(json_string_field(rg_url_data, "primary-type"))
			if not primary_type and rg_primary_type then
				release_layer:set_field("release_type", rg_primary_type)
			end
			local rg_secondary_types = group_secondary_types(rg_url_data)
			if not secondary_types and rg_secondary_types then
				set_secondary_types(release_layer, rg_secondary_types)
			end
			release_layer:save()
		end)
	end
	local artist_credits = release["artist-credit"]
	local artist_created_at_ms: { [string]: number } = {}
	local_release.for_each_local_artist(release_context, function(artist: LocalArtist)
		if artist.id ~= nil and artist.created_at_ms ~= nil then
			artist_created_at_ms[artist.id] = artist.created_at_ms
		end
	end)
	local tagged_artist_ids: { [string]: boolean } = {}
	local tagged_artist_mb_ids: { [string]: string } = {}
	local fetched_relations_for: { [string]: boolean } = {}

	-- Fetches `mb_artist`'s relations for local artist `artist_id` once the
	-- match is saved, once per MusicBrainz artist in the release.
	local function maybe_fetch_artist_relations(artist_id: string, mb_artist: ReleaseArtist)
		local mb_artist_id = mb_artist.id
		if mb_artist_id == nil or fetched_relations_for[mb_artist_id] then
			return
		end
		fetched_relations_for[mb_artist_id] = true
		if not musicbrainz_artist_type_has_imported_relations(mb_artist["type"]) then
			return
		end
		table.insert(enrichments, function()
			local response = enrichment_get(`/artist/{mb_artist_id}?inc=artist-rels`)
			local layer = if response then artist_layer_from_response(artist_id, response, false) else nil
			if layer then
				layer:save()
			end
		end)
	end

	-- Gives local artist `local_artist` MusicBrainz artist `mb_artist`, which a
	-- credit names it by. An artist holding another MusicBrainz artist keeps it,
	-- and the credit goes to `mb_artist`'s own; a generic name names no one.
	local function tag_local_artist(local_artist: LocalArtist, mb_artist: ReleaseArtist): boolean
		local artist_id = local_artist.id
		local mb_artist_id = mb_artist.id
		if artist_id == nil or mb_artist_id == nil then
			return false
		end
		local held = held_artist_id(local_artist)
		if held ~= nil and held ~= mb_artist_id then
			return false
		end
		local local_name = local_artist.artist_name
		if is_generic_artist(local_name) or is_placeholder_text(local_name) then
			return false
		end
		local layer = artist_layer_for(artist_id, mb_artist, nil, false, false)
		if layer == nil then
			return false
		end
		-- A save refused for naming another artist than the one stored leaves the
		-- credit to `mb_artist`'s own entity.
		if layer:save() == false then
			return false
		end
		maybe_fetch_artist_relations(artist_id, mb_artist)
		tagged_artist_ids[artist_id] = true
		tagged_artist_mb_ids[artist_id] = mb_artist_id
		return true
	end

	if artist_credits and release_context.artists then
		local matched_release_mb_artist_ids: { [string]: boolean } = {}

		for _, local_artist: LocalArtist in release_context.artists do
			if local_artist.id and not tagged_artist_ids[local_artist.id] then
				local matched = credited_artist_for(local_artist, artist_credits)
				if matched and matched.id and tag_local_artist(local_artist, matched) then
					matched_release_mb_artist_ids[matched.id] = true
				end
			end
		end

		local shared_names = artists_sharing_names(artist_credits)
		for _, mb_credit: ReleaseArtistCredit in artist_credits do
			local mb_artist = mb_credit.artist
			if mb_artist and mb_artist.id and not matched_release_mb_artist_ids[mb_artist.id] then
				local ensured_artist_id = ensure_artist_entity(mb_artist, not shared_names[mb_artist.id])
				if ensured_artist_id then
					tagged_artist_ids[ensured_artist_id] = true
					tagged_artist_mb_ids[ensured_artist_id] = mb_artist.id
					matched_release_mb_artist_ids[mb_artist.id] = true
					maybe_fetch_artist_relations(ensured_artist_id, mb_artist)
				end
			end
		end
	end

	if artist_credits then
		local release_credits: CreditSets = {}
		for _, artist_id in artist_role_credits(artist_credits, tagged_artist_mb_ids, {}, artist_created_at_ms) do
			add_credit(release_credits, "artist", artist_id, nil)
		end
		set_credit_roles(release_layer, release_credits)
	end
	release_layer:save()

	if #release_context.tracks > 0 then
		local local_tracks, assignments = assign_release_tracks(release_context.tracks, release)
		local release_media = release.media
		local release_disc_total = if release_media ~= nil then #release_media else 0
		local inferred_disc_total = 0
		for i: number, local_track: LocalTrack in local_tracks do
			local mb_track = assignments[i]
			if mb_track and local_track.id then
				local assigned_disc = mb_track.disc
				if assigned_disc and assigned_disc > inferred_disc_total then
					inferred_disc_total = assigned_disc
				end
			end
		end

		local resolved_disc_total = if release_disc_total > 0 then release_disc_total else inferred_disc_total
		local first_local_track = local_tracks[1]
		local first_track_total = if first_local_track ~= nil then first_local_track.track_total else nil
		local preserve_single_track_position = #local_tracks == 1
			and first_track_total ~= nil
			and first_track_total <= 1
			and first_local_track ~= nil
			and first_local_track.track ~= nil
		local preserve_local_multidisc_position = should_preserve_local_track_positions(local_tracks, release)
		local preserve_local_position = preserve_single_track_position or preserve_local_multidisc_position
		local should_lookup_track_work = #local_tracks == 1
		-- The artist credits of the first local track, for a release of one.
		local first_track_artist_credits: { LayerCreditInput }? = nil

		for i: number, local_track: LocalTrack in local_tracks do
			local mb_track = assignments[i]
			local local_track_id = local_track.id
			if mb_track and local_track_id then
				local statement: TrackStatement = { fields = {}, ids = {}, reassign = {}, credits = {} }
				local fields = statement.fields
				fields.track_title = mb_track.title
				if preserve_local_position then
					fields.disc = if local_track.disc ~= nil then local_track.disc else mb_track.disc
					fields.track = if local_track.track ~= nil then local_track.track else mb_track.track
				else
					fields.disc = mb_track.disc
					fields.track = mb_track.track
				end
				if resolved_disc_total > 0 then
					fields.disc_total = resolved_disc_total
				end
				if mb_track.release_track_id then
					statement.ids.release_track_id = mb_track.release_track_id
					statement.reassign.release_track_id = true
				end
				local track_credits = statement.credits
				local recording_relations: { Relation }? = nil
				if mb_track.recording_id then
					statement.ids.recording_id = mb_track.recording_id
					statement.reassign.recording_id = true
					local inline_relations = mb_track.recording_relations
					if inline_relations then
						recording_relations = inline_relations :: { Relation }?
					end
					local work = track_work_from_relations(recording_relations)
					if should_lookup_track_work and work == nil and recording_relations == nil then
						table.insert(
							enrichments,
							track_work_enrichment(local_track_id, mb_track.recording_id, statement)
						)
					end
					if work and work.id then
						statement.ids.work_id = work.id
						if work.relations then
							collect_relation_credits(track_credits, work.relations)
						end
					elseif recording_relations ~= nil then
						statement.ids.work_id = ""
					end
				end
				if recording_relations then
					collect_relation_credits(track_credits, recording_relations)
				end

				if mb_track.artist_credits then
					local mb_credit_list = mb_track.artist_credits
					local matched_mb_artist_ids: { [string]: boolean } = {}
					local character_voice_artist_ids = collect_character_voice_credits(track_credits, mb_credit_list)
					for mb_artist_id in character_voice_artist_ids do
						matched_mb_artist_ids[mb_artist_id] = true
					end

					for _, track_artist: LocalArtist in local_track.artists or {} do
						local track_artist_id = track_artist.id
						if track_artist_id ~= nil then
							local previously_tagged_mb_id = tagged_artist_mb_ids[track_artist_id]
							if previously_tagged_mb_id then
								matched_mb_artist_ids[previously_tagged_mb_id] = true
							elseif not tagged_artist_ids[track_artist_id] then
								local matched_mb_artist = credited_artist_for(track_artist, mb_credit_list)
								if
									matched_mb_artist
									and matched_mb_artist.id
									and tag_local_artist(track_artist, matched_mb_artist)
								then
									matched_mb_artist_ids[matched_mb_artist.id] = true
								end
							end
						end
					end

					local unmatched_mb_artists: { ReleaseArtist } = {}
					for _, mb_credit: ReleaseArtistCredit in mb_credit_list do
						local mb_artist = mb_credit.artist
						if mb_artist and mb_artist.id and not matched_mb_artist_ids[mb_artist.id] then
							table.insert(unmatched_mb_artists, mb_artist)
						end
					end

					local shared_names = artists_sharing_names(mb_credit_list)
					for _, mb_artist: ReleaseArtist in unmatched_mb_artists do
						if mb_artist.id and not matched_mb_artist_ids[mb_artist.id] then
							local ensured_artist_id = ensure_artist_entity(mb_artist, not shared_names[mb_artist.id])
							if ensured_artist_id then
								tagged_artist_ids[ensured_artist_id] = true
								tagged_artist_mb_ids[ensured_artist_id] = mb_artist.id
								matched_mb_artist_ids[mb_artist.id] = true
								maybe_fetch_artist_relations(ensured_artist_id, mb_artist)
							end
						end
					end
					for _, artist_id in
						artist_role_credits(
							mb_credit_list,
							tagged_artist_mb_ids,
							character_voice_artist_ids,
							artist_created_at_ms
						)
					do
						add_credit(track_credits, "artist", artist_id, nil)
					end
					if i == 1 then
						first_track_artist_credits = track_credits.artist
					end
				end
				-- Only a save knowing the recording's relations is the track's
				-- whole account.
				if recording_relations ~= nil then
					save_track_layer(local_track_id, statement, true)
				else
					save_track_layer(local_track_id, without_relation_roles(statement), false)
				end
			elseif local_track_id then
				-- A track the release has no place for doesn't keep a match
				-- to another release.
				unmatch(local_track_id, TRACK_ID_TYPES)
			end
		end

		-- One track taken from a compilation is credited to its own artists
		-- rather than to the compilation's.
		local release_primary = artist_credits and artist_credits[1] and artist_credits[1].artist
		if
			#local_tracks == 1
			and release_track_count > 1
			and release_primary ~= nil
			and (is_special_purpose(release_primary) or is_generic_artist(release_primary.name))
			and first_track_artist_credits ~= nil
		then
			release_layer:set_credits("artist", first_track_artist_credits)
			release_layer:save()
		end
	end

	for _, enrich in enrichments do
		enrich()
	end
	return true
end

module.refresh_artist_by_id = refresh_artist_by_id
module.process_release = process_release

return module
