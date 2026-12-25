--!strict
-- This Source Code Form is subject to the terms of the Lyra Public License,
-- v1.0. If a copy of the Lyra Public License was not distributed with this file,
-- You can obtain one here:
-- www.meshiplaw.com/lyra.

local api = require("@lyra/api")

local task = require("@harmony/task")

local module = {}

function module.build_query_result<T>(items: { T }, total_count: number, start_index: number): api.JsonValue
	return {
		Items = items,
		TotalRecordCount = total_count,
		StartIndex = start_index,
	}
end

-- Items a streamed listing realizes and writes at a time, so a listing of any size streams in
-- bounded memory.
module.BATCH_SIZE = 250

-- Seconds a listing works before it lets other work run. Every plugin's work shares one thread, so
-- other requests wait this long behind a listing, and longer behind a single read that takes longer.
module.TURN_SECONDS = 0.005

-- Lets other work run when the turn that began at `started` is used up; returns when the current one
-- began. A short request ends within its turn, so it never waits for the others again.
function module.end_turn(started: number): number
	if os.clock() - started < module.TURN_SECONDS then
		return started
	end
	task.wait(0)
	return os.clock()
end

-- Hands `emit` the items a batch at a time, in order, letting other work run between two batches.
-- `size` sets how many a batch holds in place of `BATCH_SIZE`.
function module.in_batches<T>(items: { T }, emit: ({ T }) -> (), size: number?)
	local batch_size = size or module.BATCH_SIZE
	for start = 1, #items, batch_size do
		if start > 1 then
			task.wait(0)
		end
		emit(table.move(items, start, math.min(start + batch_size - 1, #items), 1, {}))
	end
end

function module.paginate_items<T>(items: { T }, start_index: number?, limit: number?): ({ T }, number, number)
	local total = #items
	local safe_start = start_index or 0
	if safe_start > total then
		safe_start = total
	end

	local finish_exclusive = total
	if limit ~= nil then
		finish_exclusive = math.min(total, safe_start + limit)
	end

	local paged: { T } = {}
	local output_index = 1
	for index = safe_start + 1, finish_exclusive do
		paged[output_index] = items[index]
		output_index += 1
	end

	return paged, total, safe_start
end

return module
