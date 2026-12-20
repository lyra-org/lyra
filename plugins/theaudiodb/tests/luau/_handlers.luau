--!strict
-- Registers the plugin's handlers on a stand-in provider, runs them against the scripted
-- responses of `_audiodb`, and records what they save.

local audiodb = require("./_audiodb")
local handlers = require("../../handlers")

local module = {}

module.serve = audiodb.serve

-- Each request's `cache_ttl_ms` since the last `serve`, in order.
function module.cache_ttls(): { number? }
	return audiodb.cache_ttls
end

-- Each saved node's ids, as of its last save.
module.saved_ids = {} :: { [string]: { [string]: string } }
-- Each saved node's id types set to replace a value it holds, as of its last save.
module.saved_reassign = {} :: { [string]: { [string]: boolean } }

-- Each id type's declaration, as the plugin registered it.
module.declared_ids = {} :: { [string]: { entity: string, unique: boolean? } }

local covers: { [any]: (any) -> any } = {}
local refreshes: { [any]: (any) -> () } = {}
local function noop() end
local provider = setmetatable({
	id = function(_self: any, declaration: any, _url: any)
		module.declared_ids[declaration.id_type] = { entity = declaration.entity, unique = declaration.unique }
	end,
	cover = function(_self: any, entity_type: any, _config: any, handler: (any) -> any)
		covers[entity_type] = handler
	end,
	refresh = function(_self: any, entity_type: any, handler: (any) -> (), _filter: any)
		refreshes[entity_type] = handler
	end,
	layer = function(_self: any, node_id: string): any
		local ids: { [string]: string } = {}
		local reassign: { [string]: boolean } = {}
		return setmetatable({
			set_id = function(_layer: any, id_type: string, value: string, options: any)
				ids[id_type] = value
				reassign[id_type] = options ~= nil and options.reassign == true
			end,
			save = function()
				module.saved_ids[node_id] = table.clone(ids)
				module.saved_reassign[node_id] = table.clone(reassign)
			end,
		}, {
			__index = function()
				return noop
			end,
		})
	end,
}, {
	__index = function()
		return noop
	end,
})
handlers.register(provider :: any)

-- The URL of the cover the artist cover handler picks for `ctx`, if any.
function module.artist_cover(ctx: any): string?
	local result = covers["artist"](ctx)
	return if result then result.candidates[result.selected_index].url else nil
end

local function run(entity_type: any, ctx: any)
	table.clear(module.saved_ids)
	table.clear(module.saved_reassign)
	local handler = refreshes[entity_type]
	assert(handler, "the refresh handler is registered")
	local thread = coroutine.create(handler)
	local resumed, err = coroutine.resume(thread, ctx)
	assert(resumed, tostring(err))
end

-- Runs the artist refresh handler on `ctx` with nothing saved yet.
function module.refresh_artist(ctx: any)
	run("artist", ctx)
end

-- Runs the release refresh handler on `ctx` with nothing saved yet.
function module.refresh_release(ctx: any)
	run("release", ctx)
end

return module
