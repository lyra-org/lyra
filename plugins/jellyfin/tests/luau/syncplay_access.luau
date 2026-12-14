local fixture, harness = ...
local item_ids = require("../../protocol/items/identifiers")
local serde = require("@harmony/serde")
local syncplay = require("../../routes/syncplay")

-- Each device's socket, which records the messages it is sent.
local sessions: { [string]: any } = {}
local inboxes: { [string]: { any } } = {}
local calling: string
syncplay.register(sessions, function(session_id: string, principal: any): any
	local entry = sessions[session_id]
	if not entry then
		local inbox = {}
		inboxes[calling] = inbox
		entry = {
			session_id = session_id,
			user_id = principal.user_id,
			info = { UserName = principal.username },
			sender = {
				is_closed = function()
					return false
				end,
				send = function(_, message: string)
					table.insert(inbox, serde.json.decode(message))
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

-- The queue updates a device was sent since the last look, each as its reason and item ids.
local function queue_updates(device: string): string
	local seen = {}
	for _, message in inboxes[device] do
		local data = message.Data
		if message.MessageType == "SyncPlayGroupUpdate" and data.Type == "PlayQueue" then
			local items = {}
			for _, item in data.Data.Playlist do
				table.insert(items, item_ids.decode(item.ItemId))
			end
			table.insert(seen, `{data.Data.Reason}:{table.concat(items, "+")}`)
		end
	end
	return table.concat(seen, ",")
end

-- Every message a device was sent since the last look, then forgets them.
local function drain(device: string): number
	local count = #inboxes[device]
	table.clear(inboxes[device])
	return count
end

local function check(actual: any, expected: any, why: string)
	assert(actual == expected, `{why}: expected "{expected}", got "{actual}"`)
end

local ids = fixture.ids
local function items(...: string): { string }
	local result = {}
	for _, key in { ... } do
		table.insert(result, item_ids.encode(ids[key]))
	end
	return result
end

local group_id = post("a", "New", { GroupName = "Party" }).body.GroupId
post("b", "Join", { GroupId = group_id })
drain("a")
drain("b")

-- A queue every member can see is set and sent to everyone.
check(post("a", "SetNewQueue", { PlayingQueue = items("song") }).status, 204, "an allowed new queue")
check(queue_updates("a"), `NewPlaylist:{ids.song}`, "the member setting it hears it")
check(queue_updates("b"), `NewPlaylist:{ids.song}`, "the other member hears it")
drain("a")
drain("b")

-- A queue holding an item one member can't see is refused without a word.
check(post("a", "SetNewQueue", { PlayingQueue = items("other", "secret") }).status, 204, "a refused new queue")
check(drain("a"), 0, "the member setting it hears nothing")
check(drain("b"), 0, "the member who can't see it hears nothing")

check(post("a", "Queue", { ItemIds = items("secret") }).status, 204, "a refused addition")
check(post("a", "Queue", { ItemIds = items("other", "secret"), Mode = "QueueNext" }).status, 204, "a refused next")
check(drain("a"), 0, "the member adding it hears nothing")
check(drain("b"), 0, "the member who can't see it hears nothing")

-- An item the member adding it can't see stays a bad request.
check(post("b", "Queue", { ItemIds = items("secret") }).status, 400, "an item hidden from the caller")
check(drain("a") + drain("b"), 0, "nobody hears of it")

-- Only the new items are checked, and the queue is as before the refusals.
check(post("a", "Queue", { ItemIds = items("other") }).status, 204, "an allowed addition")
check(queue_updates("b"), `Queue:{ids.song}+{ids.other}`, "the addition follows the first queue")
drain("a")
drain("b")

-- A device joining later is sent the same queue.
post("c", "Join", { GroupId = group_id })
check(queue_updates("c"), `NewPlaylist:{ids.song}+{ids.other}`, "the queue a new member loads")
drain("a")
drain("b")
drain("c")

-- Once the member who can't see it leaves, the item is allowed.
post("b", "Leave")
drain("a")
drain("c")
check(post("a", "Queue", { ItemIds = items("secret") }).status, 204, "an addition everyone left sees")
check(queue_updates("c"), `Queue:{ids.song}+{ids.other}+{ids.secret}`, "the remaining members hear it")

-- And a member who can't see the queue can't join it.
drain("b")
post("b", "Join", { GroupId = group_id })
local denied = false
for _, message in inboxes.b do
	if message.MessageType == "SyncPlayGroupUpdate" and message.Data.Type == "LibraryAccessDenied" then
		denied = true
	end
end
check(denied, true, "a member who can't see the queue is refused")
