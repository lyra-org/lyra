local fixture = ...
local item_ids = require("../../protocol/items/identifiers")
local listing = require("../../protocol/items/listing")
local options = require("../../protocol/items/options")
local playlist_access = require("../../protocol/playlist_access")
local query = require("../../protocol/items/query")
local results = require("../../protocol/items/results")

-- Every page of a playlist is the same part of the whole, with the same total, however its tracks
-- are fetched, and reads only the tracks around it.

local function options_for(params: { [string]: string }): options.ItemsQueryOptions
	local raw: { [string]: { string } } = {}
	for key, value in params do
		raw[key] = { value }
	end
	return options.for_user(options.parse(raw :: any), fixture.users.listener)
end

type Page = { names: string, total: number, start: number }
type Listing = (params: { [string]: string }) -> Page

local function page_of(each_batch: (emit: ({ any }) -> ()) -> (number, number)): Page
	local names: { string } = {}
	local total, start = each_batch(function(items)
		for _, item in items do
			table.insert(names, item.Name)
		end
	end)
	return { names = table.concat(names), total = total, start = start }
end

-- The playlist's children, each once, as `/Items` lists them.
local function children(params: { [string]: string }): Page
	params.ParentId = item_ids.encode(fixture.ids.long) :: string
	return page_of(function(emit)
		return listing.each_item_batch(options_for(params), emit)
	end)
end

-- The playlist's entries, repeats included, as `/Playlists/{id}/Items` lists them.
local function entries(params: { [string]: string }): Page
	return page_of(function(emit)
		return listing.each_playlist_track_batch(playlist_access.find(fixture.ids.long), options_for(params), emit)
	end)
end

local default_batch = results.BATCH_SIZE
local function check(list: Listing, whole: string, label: string)
	for _, size in { default_batch, 1, 2, 3, 5 } do
		results.BATCH_SIZE = size
		local all = list({})
		assert(all.names == whole and all.total == #whole, `{label} by {size}: {all.names} of {all.total}`)
		for start = 0, #whole + 1 do
			for limit = 0, #whole + 1 do
				local page = list({ StartIndex = tostring(start), Limit = tostring(limit) })
				local expected = string.sub(whole, start + 1, start + limit)
				local at = `{label} by {size} from {start}, {limit} long`
				assert(page.names == expected, `{at}: expected "{expected}", got "{page.names}"`)
				assert(page.total == #whole, `{at}: total {page.total}`)
			end
		end
	end
	results.BATCH_SIZE = default_batch
end
check(children, "FABECD", "children")
check(entries, "FAAABECFD", "entries")

-- Filters, ids and sorts still decide what the pages hold.
local function named(params: { [string]: string }, names: string, total: number, label: string)
	for _, size in { default_batch, 2 } do
		results.BATCH_SIZE = size
		local page = children(table.clone(params))
		assert(page.names == names and page.total == total, `{label} by {size}: {page.names} of {page.total}`)
	end
	results.BATCH_SIZE = default_batch
end
named({ StartIndex = "1", Limit = "1", SearchTerm = "e" }, "", 1, "a search")
named({ SortBy = "SortName", StartIndex = "1", Limit = "3" }, "BCD", 6, "sorted by name")
named({ SortBy = "SortName", SortOrder = "Descending", Limit = "2" }, "FE", 6, "sorted by name, descending")
named({ SortBy = "ListItemOrder", StartIndex = "2", Limit = "2" }, "BE", 6, "a sort without a meaning")
named({ IncludeItemTypes = "MusicAlbum" }, "", 0, "another type")
named({
	Ids = `{item_ids.encode(fixture.ids.d)},{item_ids.encode(fixture.ids.a)},{item_ids.encode(fixture.ids.hidden)}`,
	StartIndex = "1",
}, "D", 2, "some of its ids")

-- Only the batches a page touches are read; the others are counted.
local real_tracks = query.tracks
local windows: { string } = {}
query.tracks = function(...)
	local built = real_tracks(...) :: any
	built.limit = nil
	return setmetatable(built, {
		__newindex = function(self, key, value)
			if key == "limit" then
				table.insert(windows, if value == 0 then "count" else "read")
			else
				rawset(self, key, value)
			end
		end,
	}) :: any
end
results.BATCH_SIZE = 2
local page = children({ StartIndex = "4", Limit = "1" })
query.tracks, results.BATCH_SIZE = real_tracks, default_batch
assert(page.names == "C" and page.total == 6, `{page.names} of {page.total}`)
local reads = table.concat(windows, ",")
assert(reads == "count,count,read,count", `the tracks around the page are read: {reads}`)
