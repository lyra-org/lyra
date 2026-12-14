local fixture, harness = ...
local item_ids = require("../../protocol/items/identifiers")
local serde = require("@harmony/serde")
local syncplay = require("../../routes/syncplay")
local task = require("@harmony/task")

-- Each device's socket records the messages it is sent. The first armed socket sent a message
-- holds it until the test lets it through, as a socket under backpressure does, and disarms the
-- others.
local sessions: { [string]: any } = {}
local inboxes: { [string]: { any } } = {}
local raw: { [string]: { string } } = {}
local armed: { [string]: boolean } = {}
local held: { [string]: boolean } = {}
local held_device: string?
local held_message: any
local closed: { [string]: boolean } = {}
local entries: { [string]: any } = {}
local usernames: { [string]: string } = {}
local calling: string
syncplay.register(sessions, function(session_id: string, principal: any): any
	local entry = sessions[session_id]
	if not entry then
		local device = calling
		inboxes[device] = {}
		raw[device] = {}
		usernames[device] = principal.username
		entry = {
			session_id = session_id,
			user_id = principal.user_id,
			info = { UserName = principal.username },
			sender = {
				is_closed = function()
					return closed[device] == true
				end,
				send = function(_, message: string)
					if armed[device] then
						table.clear(armed)
						held_device = device
						held_message = serde.json.decode(message)
						held[device] = true
						while held[device] do
							task.wait(0.01)
						end
					end
					table.insert(raw[device], message)
					table.insert(inboxes[device], serde.json.decode(message))
				end,
			},
		}
		sessions[session_id] = entry
		entries[device] = entry
	end
	return entry
end)

local devices = {
	a = fixture.api_keys.owner_phone,
	b = fixture.api_keys.friend_phone,
	c = fixture.api_keys.owner_phone,
	d = fixture.api_keys.owner_phone,
	e = fixture.api_keys.friend_phone,
	f = fixture.api_keys.friend_phone,
	g = fixture.api_keys.friend_phone,
}

local function post(device: string, path: string, body: any?): any
	calling = device
	return harness.plugin:call(syncplay.handlers[`POST /SyncPlay/{path}`], {
		plugin_id = "jellyfin",
		request = {
			method = "POST",
			path = "/",
			headers = {
				authorization = `MediaBrowser Token="{devices[device]}", Client="Test", Device="{device}", DeviceId="{device}", Version="1"`,
			},
			query = {},
			body_raw = "",
			json = body or {},
		},
		params = {},
	})
end

-- Closes a device's socket as its handler does once the client goes away.
local function disconnect(device: string)
	closed[device] = true
	local entry = entries[device]
	if sessions[entry.session_id] == entry then
		syncplay.disconnect_entry(entry)
		sessions[entry.session_id] = nil
	end
end

-- The usernames of a group's members, as the owner's first device reads them.
local function members(id: string): { [string]: boolean }
	calling = "a"
	local response = harness.plugin:call(syncplay.handlers["GET /SyncPlay/{id}"], {
		plugin_id = "jellyfin",
		request = {
			method = "GET",
			path = "/",
			headers = {
				authorization = `MediaBrowser Token="{devices.a}", Client="Test", Device="a", DeviceId="a", Version="1"`,
			},
			query = {},
			body_raw = "",
		},
		params = { id = id },
	})
	local names = {}
	for _, name in response.body.Participants do
		names[name] = true
	end
	return names
end

-- Checks whether the friend is a member of the group.
local function check_member(id: string, expected: boolean, why: string)
	assert((members(id)[usernames.b] == true) == expected, why)
end

-- Waits for `ready` to hold, which the test's own steps make true; the bound only stops a hang.
local function wait_until(ready: () -> boolean, what: string)
	for _ = 1, 1000 do
		if ready() then
			return
		end
		task.wait(0.01)
	end
	error(`never happened: {what}`)
end

-- Posts in a thread of its own, returning a check of whether it has finished and its response.
local function post_in_background(device: string, path: string, body: any?): (() -> boolean, { response: any })
	local done = false
	local result = {}
	task.spawn(function()
		result.response = post(device, path, body)
		done = true
	end)
	return function()
		return done
	end, result
end

-- Holds the next message sent to `device` while `path` is posted from another thread, returning
-- the finished check and the response once the hold is reached.
local function post_held(device: string, path: string, body: any?): (() -> boolean, { response: any })
	held_device = nil
	armed[device] = true
	local finished, result = post_in_background(device, path, body)
	wait_until(function()
		return held_device == device
	end, `{path} is held`)
	return finished, result
end

local function release(finished: () -> boolean, what: string)
	held[held_device :: string] = false
	wait_until(finished, what)
end

local ids = fixture.ids
local secret_item = item_ids.encode(ids.secret)
local function items(...: string): { string }
	local result = {}
	for _, key in { ... } do
		table.insert(result, item_ids.encode(ids[key]))
	end
	return result
end

local function heard(device: string, update_type: string): boolean
	for _, message in inboxes[device] do
		if message.MessageType == "SyncPlayGroupUpdate" and message.Data.Type == update_type then
			return true
		end
	end
	return false
end

local function leaks_secret(device: string): boolean
	for _, message in raw[device] do
		if string.find(message, secret_item, 1, true) then
			return true
		end
	end
	return false
end

local group_id = post("a", "New", { GroupName = "Party" }).body.GroupId
post("a", "SetNewQueue", { PlayingQueue = items("song") })
post("b", "New", { GroupName = "Elsewhere" })

-- A member joining from another group is checked again after leaving it, as the queue it was
-- checked against can change while the leave is sent.
armed.b = true
local joined = post_in_background("b", "Join", { GroupId = group_id })
wait_until(function()
	return held.b == true
end, "the leave is held")
post("a", "SetNewQueue", { PlayingQueue = items("secret") })
held.b = false
wait_until(joined, "the join finishes")
assert(heard("b", "LibraryAccessDenied"), "the member is refused the changed queue")
assert(not leaks_secret("b"), "the member is never sent the item it can't see")

-- A message held for one member reaches no member that joined while it was held.
post("c", "Join", { GroupId = group_id })
post("a", "SetNewQueue", { PlayingQueue = items("song", "secret") })
local playlist_item_id: string
for _, message in inboxes.a do
	if message.MessageType == "SyncPlayGroupUpdate" and message.Data.Type == "PlayQueue" then
		for _, item in message.Data.Data.Playlist do
			if item.ItemId == secret_item then
				playlist_item_id = item.PlaylistItemId
			end
		end
	end
end
assert(playlist_item_id, "the secret item is queued")

armed.c = true
local queued = post_in_background("a", "Queue", { ItemIds = items("other") })
wait_until(function()
	return held.c == true
end, "the queue update is held")
post("a", "RemoveFromPlaylist", { PlaylistItemIds = { playlist_item_id } })
table.clear(raw.b)
table.clear(inboxes.b)
post("b", "Join", { GroupId = group_id })
assert(heard("b", "GroupJoined"), "the member joins the queue it can see")
held.c = false
wait_until(queued, "the queue update finishes")
assert(not leaks_secret("b"), "the member is never sent the queue from before it joined")

-- A member that leaves and joins again while a message is held for another isn't sent it: it
-- joined after the message was built.
group_id = post("a", "New", { GroupName = "Party" }).body.GroupId
post("c", "Join", { GroupId = group_id })
post("d", "Join", { GroupId = group_id })
held_device = nil
armed.a, armed.c, armed.d = true, true, true
queued = post_in_background("a", "Queue", { ItemIds = items("other") })
wait_until(function()
	return held_device ~= nil
end, "the queue update is held")
local held_update = held_message.Data
assert(
	held_message.MessageType == "SyncPlayGroupUpdate"
		and held_update.Type == "PlayQueue"
		and held_update.Data.Reason == "Queue",
	"the queue update is the message held"
)
local rejoining = if held_device == "c" then "d" else "c"
post(rejoining, "Leave")
post(rejoining, "Join", { GroupId = group_id })
table.clear(inboxes[rejoining])
held[held_device :: string] = false
wait_until(queued, "the queue update finishes")
for _, message in inboxes[rejoining] do
	local data = message.Data
	assert(
		not (message.MessageType == "SyncPlayGroupUpdate" and data.Type == "PlayQueue" and data.Data.Reason == "Queue"),
		"the member that joined again isn't sent the update built before it did"
	)
end

-- A session whose socket closes while it joins isn't added to the group.
local open_group = post("a", "New", { GroupName = "Open" }).body.GroupId
post("e", "New", { GroupName = "Away" })
local joining = post_held("e", "Join", { GroupId = open_group })
disconnect("e")
release(joining, "the join finishes")
assert(not members(open_group)[usernames.e], "a closed session never becomes a member")

-- A session making a group while it joins another ends up in only the group it made last.
local joined_group = post("c", "New", { GroupName = "Joined" }).body.GroupId
post("f", "New", { GroupName = "First" })
local making, made = post_held("f", "New", { GroupName = "Made" })
post("f", "Join", { GroupId = joined_group })
check_member(joined_group, true, "the join adds the member")
release(making, "the new group is made")
check_member(joined_group, false, "the member left the group it joined to make another")
check_member(made.response.body.GroupId, true, "the member is in the group it made")

-- A leave held while the session joins the same group again leaves the new membership.
post("g", "Join", { GroupId = joined_group })
local leaving = post_held("g", "Leave")
post("g", "Join", { GroupId = joined_group })
release(leaving, "the leave finishes")
check_member(joined_group, true, "the member that joined again stays")
