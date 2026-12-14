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
local calling: string
syncplay.register(sessions, function(session_id: string, principal: any): any
	local entry = sessions[session_id]
	if not entry then
		local device = calling
		inboxes[device] = {}
		raw[device] = {}
		entry = {
			session_id = session_id,
			user_id = principal.user_id,
			info = { UserName = principal.username },
			sender = {
				is_closed = function()
					return false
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
	end
	return entry
end)

local devices = {
	a = fixture.api_keys.owner_phone,
	b = fixture.api_keys.friend_phone,
	c = fixture.api_keys.owner_phone,
	d = fixture.api_keys.owner_phone,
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

-- Posts in a thread of its own, returning a check of whether it has finished.
local function post_in_background(device: string, path: string, body: any?): () -> boolean
	local done = false
	task.spawn(function()
		post(device, path, body)
		done = true
	end)
	return function()
		return done
	end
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
