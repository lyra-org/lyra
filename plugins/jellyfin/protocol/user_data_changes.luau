--!strict
-- This Source Code Form is subject to the terms of the Lyra Public License,
-- v1.0. If a copy of the Lyra Public License was not distributed with this file,
-- You can obtain one here:
-- www.meshiplaw.com/lyra.

-- A user's data of an item as upstream's `UserItemDataDto`, and upstream's `UserDataChanged`
-- message, which tells every socket of a user that the user's data of an item changed.

local api = require("@lyra/api")
local bookmarks = require("@lyra/bookmarks")
local errors = require("@lyra/errors")
local favorites = require("@lyra/favorites")
local listens = require("@lyra/listens")
local ratings = require("@lyra/ratings")

local task = require("@harmony/task")

local active_sessions = require("./active_sessions")
local catalog = require("./items/catalog")
local constants = require("../constants")
local item_ids = require("./items/identifiers")
local options_module = require("./items/options")
local requests = require("./items/requests")
local user_data = require("./items/user_data")
local websocket = require("./websocket")

type ItemInfo = catalog.ItemInfo
type JsonObject = { [string]: api.JsonValue }

local module = {}

local function user_data_key(item: ItemInfo, item_hex_id: string?): string?
	local item_name = requests.trim(item.Name)
	local item_type = requests.trim(item.Type)
	if item_type == "MusicArtist" then
		return `Artist-{item_name or ""}`
	elseif item_type == "MusicAlbum" then
		return `{requests.trim(item.AlbumArtist) or ""}-{item_name or ""}`
	elseif item_type == "Audio" then
		return `{item.ParentIndexNumber or 0}-{item.IndexNumber or 0}{item_name or ""}`
	elseif item_type == "Playlist" then
		return `Playlist-{item_name or ""}`
	elseif item_type == "MusicGenre" then
		return `MusicGenre-{item_name or ""}`
	end
	return item_hex_id
end

-- The user's `UserItemDataDto`s of the items, by id, read afresh.
local function user_data_jsons(items: { [string]: ItemInfo }, user_id: string): { [string]: JsonObject }
	local ids: { string } = {}
	local track_ids: { string } = {}
	for id, item in items do
		table.insert(ids, id)
		if requests.trim(item.Type) == "Audio" then
			table.insert(track_ids, id)
		end
	end
	local jsons: { [string]: JsonObject } = {}
	if #ids == 0 then
		return jsons
	end

	local favorite_lookup: { [string]: boolean } = {}
	for id in favorites.get(ids) do
		favorite_lookup[id] = true
	end
	local rating_lookup = ratings.get(ids)
	local play_counts: { [string]: number } = {}
	local last_played: { [string]: number } = {}
	local positions: { [string]: number } = {}
	if #track_ids > 0 then
		local stats = listens.get(track_ids)
		for id, entry in stats do
			last_played[id] = entry.last_played_at_ms
		end
		local counted = if constants.RESOLVE_MERGE_TRACK_COUNT
			then listens.get(track_ids, { merge_unique_external_ids = true })
			else stats
		for _, id in track_ids do
			local entry = counted[id]
			play_counts[id] = if entry then entry.count else 0
		end
		for id, bookmark in bookmarks.get(track_ids) do
			positions[id] = bookmark.position_ms
		end
	end

	for id, item in items do
		local item_hex_id = item_ids.encode(id)
		local is_track = requests.trim(item.Type) == "Audio"
		jsons[id] = user_data.user_data_to_json(user_data.get_user_data({
			item_id = id,
			user_id = user_id,
			item_hex_id = item_hex_id,
			key = user_data_key(item, item_hex_id),
			include_favorite = true,
			include_play_count = is_track,
			include_position = is_track,
			include_rating = true,
			favorite_lookup = favorite_lookup,
			play_count_lookup = play_counts,
			last_played_lookup = last_played,
			position_lookup = positions,
			rating_lookup = rating_lookup,
			run_time_ticks = item.RunTimeTicks,
		}))
	end
	return jsons
end

-- The user's `UserItemDataDto` of the item, read afresh.
function module.user_data_json(item_id: string, item: ItemInfo, user_id: string): JsonObject
	return user_data_jsons({ [item_id] = item }, user_id)[item_id]
end

-- As upstream, which gathers the changes of half a second into one message.
local WINDOW_SECONDS = 0.5

-- The most `UserItemDataDto`s one message carries, and changed items one window reads, so a burst of
-- changes, such as a submitted batch of listens, is read a part at a time rather than holding the
-- plugin runtime for all of it. The rest follow in the next windows.
local MAX_MESSAGE_ITEMS = 50
-- Past this many changed items waiting on a socket, a few windows' worth, further ones are dropped.
local MAX_PENDING_ITEMS = 250

-- Notes that the user's data of the item changed, for each of the user's sockets to report.
local function changed(user_id: string, item_id: string)
	for _, entry in active_sessions.entries do
		local pending = entry.changed_items
		if
			entry.user_id == user_id
			and not entry.evicted
			and not entry.sender:is_closed()
			and not pending.queued[item_id]
			and #pending.queue < MAX_PENDING_ITEMS
		then
			pending.queued[item_id] = true
			table.insert(pending.queue, item_id)
		end
	end
end

-- Listens for the changes Lyra announces to a user's data of an item, wherever they were made:
-- through this plugin's routes, Lyra's own API or another plugin. Playback progress records
-- nothing, so as upstream it reports nothing; a play that counts as a listen does.
function module.subscribe()
	favorites.on_update(function(update: favorites.FavoriteUpdatePayload)
		changed(update.user_id, update.target_id)
	end)
	ratings.on_update(function(update: ratings.RatingUpdatePayload)
		changed(update.user_id, update.target_id)
	end)
	bookmarks.on_update(function(update: bookmarks.BookmarkUpdatePayload)
		changed(update.user_id, update.track_id)
	end)
	listens.on_update(function(update: listens.ListenUpdatePayload)
		for _, listen in update.listens do
			changed(update.user_id, listen.track_id)
		end
	end)
end

type Dto = { json: JsonObject, album_id: string? }

-- Whether the socket's user no longer verifies, which closes the socket.
local function lost_user(entry: active_sessions.SessionEntry, err: any): boolean
	if errors.kind(err) ~= "unauthenticated" then
		return false
	end
	entry.sender:close()
	return true
end

-- The user's data of each item the user can see, by id, with the album a track shows.
local function read(ids: { string }, user_id: string): { [string]: Dto }
	local options = options_module.parse(nil)
	options.user_id = user_id
	local items, album_ids = catalog.user_data_items(ids, options)
	local dtos: { [string]: Dto } = {}
	for id, json in user_data_jsons(items, user_id) do
		dtos[id] = { json = json, album_id = album_ids[id] }
	end
	return dtos
end

-- Reads the items together, or one by one when that fails, so that an item that fails to read is
-- left out alone. Raises when the user no longer verifies.
local function read_each(ids: { string }, user_id: string): { [string]: Dto }
	if #ids == 0 then
		return {}
	end
	local ok, result = pcall(read, ids, user_id)
	if ok then
		return result
	elseif errors.kind(result) == "unauthenticated" then
		error(result)
	end
	local dtos: { [string]: Dto } = {}
	for _, id in ids do
		local read_ok, found = pcall(read, { id }, user_id)
		if read_ok then
			dtos[id] = found[id]
		elseif errors.kind(found) == "unauthenticated" then
			error(found)
		else
			warn(`could not read user data of item {id} (user_id={user_id}): {found}`)
		end
	end
	return dtos
end

-- The user's data of the items and, as upstream goes up one level for the indicators a parent
-- shows, of the tracks' albums.
local function read_with_albums(ids: { string }, user_id: string): { [string]: Dto }
	local dtos = read_each(ids, user_id)
	local wanted: { [string]: boolean } = {}
	for _, id in ids do
		wanted[id] = true
	end
	local album_ids: { string } = {}
	for _, id in ids do
		local dto = dtos[id]
		local album_id = if dto then dto.album_id else nil
		if album_id and not wanted[album_id] then
			wanted[album_id] = true
			table.insert(album_ids, album_id)
		end
	end
	for id, dto in read_each(album_ids, user_id) do
		dtos[id] = dto
	end
	return dtos
end

-- Sends the socket upstream's `UserDataChanged` for the items waiting on it, the oldest first and
-- each once, a track followed by its album, up to `MAX_MESSAGE_ITEMS`; the rest keep waiting. Must
-- run in the socket's own dispatch: the handlers that note a change act for no user, and the data is
-- the socket's user's to read.
function module.flush(entry: active_sessions.SessionEntry)
	local pending = entry.changed_items
	if #pending.queue == 0 then
		return
	end

	-- Taken off the queue before they are read, so that a change made meanwhile queues its item again.
	local taken = table.move(pending.queue, 1, math.min(#pending.queue, MAX_MESSAGE_ITEMS), 1, {})
	pending.queue = table.move(pending.queue, #taken + 1, #pending.queue, 1, {})
	for _, item_id in taken do
		pending.queued[item_id] = nil
	end

	local user_id = entry.user_id
	local read_ok, result = pcall(read_with_albums, taken, user_id)
	if not read_ok then
		if not lost_user(entry, result) then
			warn(`could not read changed user data (user_id={user_id}): {result}`)
		end
		return
	end
	local dtos = result :: { [string]: Dto }

	local list: { api.JsonValue } = {}
	local listed: { [string]: boolean } = {}
	local waiting: { string } = {}
	for index, item_id in taken do
		local dto = dtos[item_id]
		local told: { string } = {}
		if dto and not listed[item_id] then
			table.insert(told, item_id)
			local album_id = dto.album_id
			if album_id and dtos[album_id] and not listed[album_id] then
				table.insert(told, album_id)
			end
		end
		if #list + #told > MAX_MESSAGE_ITEMS then
			table.move(taken, index, #taken, 1, waiting)
			break
		end
		for _, id in told do
			listed[id] = true
			table.insert(list, dtos[id].json :: api.JsonValue)
		end
	end

	-- What didn't fit goes back before what has queued since, unless it has queued again itself.
	local queue: { string } = {}
	for _, item_id in waiting do
		if not pending.queued[item_id] then
			pending.queued[item_id] = true
			table.insert(queue, item_id)
		end
	end
	pending.queue = table.move(pending.queue, 1, #pending.queue, #queue + 1, queue)

	if #list == 0 then
		return
	end
	local message = websocket.encode("UserDataChanged", {
		UserId = item_ids.encode(user_id),
		UserDataList = list,
	}, nil)
	local ok, err = pcall(entry.sender.send, entry.sender, message)
	if not ok and not lost_user(entry, err) then
		warn(`could not send UserDataChanged (user_id={user_id}): {err}`)
	end
end

-- Reports the socket's changed items once a window, upstream's unless `window_seconds` gives
-- another, until it closes. Must be spawned from the socket's own dispatch, as `flush` must run
-- there.
function module.watch(entry: active_sessions.SessionEntry, window_seconds: number?): thread
	return task.spawn(function()
		while not entry.sender:is_closed() do
			task.wait(window_seconds or WINDOW_SECONDS)
			if not entry.sender:is_closed() then
				module.flush(entry)
			end
		end
	end)
end

return module
