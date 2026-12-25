local fixture, harness = ...
local task = require("@harmony/task")

local item_ids = require("../../protocol/items/identifiers")
local listing = require("../../protocol/items/listing")
local options = require("../../protocol/items/options")
local results = require("../../protocol/items/results")

-- A listing lets other work run whenever its turn is used up, between the reads and the items of a
-- batch. What that work changes meanwhile neither fails the listing nor misplaces another item.

local function options_for(params: { [string]: string }): options.ItemsQueryOptions
	local raw: { [string]: { string } } = {}
	for key, value in params do
		raw[key] = { value }
	end
	return options.for_user(options.parse(raw :: any), fixture.users.listener)
end

local PLAYLIST = { ParentId = item_ids.encode(fixture.ids.all) :: string }
local SONGS =
	{ Recursive = "true", IncludeItemTypes = "Audio", SortBy = "SortName", Fields = "People,ProviderIds,Tags" }

-- Lists while other work takes every turn it is given, calling `work` with how many it took;
-- returns the names listed and the turns taken before each batch and by the end.
local function list(params: { [string]: string }, work: ((turn: number) -> ())?): ({ string }, { number })
	local names: { string } = {}
	local turns: { number } = {}
	local taken = 0
	local listed = false
	task.spawn(function()
		while not listed do
			if work then
				work(taken)
			end
			task.wait(0)
			taken += 1
		end
	end)
	listing.each_item_batch(options_for(params), function(items)
		table.insert(turns, taken)
		for _, item in items do
			table.insert(names, item.Name :: string)
		end
	end)
	table.insert(turns, taken)
	listed = true
	return names, turns
end

local ALL: { string } = {}
for index = 1, 30 do
	table.insert(ALL, string.format("T%02d", index))
end
local everything = table.concat(ALL, ",")

local default_batch, default_turn = results.BATCH_SIZE, results.TURN_SECONDS

-- A listing that ends within its turn never waits for the others.
results.TURN_SECONDS = math.huge
local _, whole_turns = list(SONGS)
assert(#whole_turns == 2 and whole_turns[2] == 0, `one batch in one turn: {table.concat(whole_turns, ",")}`)

-- One whose turns are used up at once lets them run before its next read and its next item.
results.TURN_SECONDS = 0
for _, params in { PLAYLIST, SONGS } :: { { [string]: string } } do
	local names, turns = list(params)
	assert(table.concat(names, ",") == everything, table.concat(names, ","))
	assert(#turns == 2 and turns[1] >= 40, `others run during a listing: {table.concat(turns, ",")}`)
end

-- Items handed over in batches leave a turn between two of them, not before the first nor after the
-- last. Each lets all other work run once, though not always before the next batch.
results.BATCH_SIZE = 2
local taken = 0
local emitted = 0
local ticker = task.spawn(function()
	while true do
		task.wait(0)
		taken += 1
	end
end)
results.in_batches({ 1, 2 }, function()
	assert(taken == 0, "nothing runs before the only batch")
end)
assert(taken == 0, "nor after it")
results.in_batches({ 1, 2, 3, 4, 5, 6, 7 }, function(batch)
	emitted += 1
	assert(#batch == (if emitted == 4 then 1 else 2), `batch {emitted} holds {#batch}`)
	assert(taken >= emitted - 2 and taken < emitted, `{taken} turns before batch {emitted}`)
end)
assert(emitted == 4, `{emitted} batches`)
task.cancel(ticker)
results.BATCH_SIZE = default_batch

-- A track removed during any of those turns is listed or not; every other one is, in order.
local removed: { [string]: boolean } = {}
local function check_removing(params: { [string]: string }, turn: number)
	local name = ALL[turn + 1]
	local names = list(params, function(taken)
		if taken == turn and not removed[name] then
			removed[name] = true
			harness.catalog:remove(fixture.ids[string.lower(name)])
		end
	end)
	local position = 0
	for _, expected in ALL do
		if names[position + 1] == expected then
			position += 1
		else
			assert(removed[expected], `{expected} is missing after removing {name}: {table.concat(names, ",")}`)
		end
	end
	assert(position == #names, `an item out of order after removing {name}: {table.concat(names, ",")}`)
	assert(removed[name], `turn {turn} came`)
end
for turn = 0, 17 do
	check_removing(if turn % 2 == 0 then SONGS else PLAYLIST, turn)
end

-- So is one removed while a batch is on its way to the client.
results.BATCH_SIZE, results.TURN_SECONDS = 4, default_turn
for turn = 18, 19 do
	local name = ALL[turn + 1]
	local listed = 0
	listing.each_item_batch(options_for(if turn == 18 then SONGS else PLAYLIST), function(items)
		listed += #items
		if not removed[name] then
			removed[name] = true
			harness.catalog:remove(fixture.ids[string.lower(name)])
		end
	end)
	assert(listed >= 30 - turn - 1, `the rest lists after removing {name}, got {listed}`)
end
results.BATCH_SIZE = default_batch
