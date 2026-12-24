--!strict
-- This Source Code Form is subject to the terms of the Lyra Public License,
-- v1.0. If a copy of the Lyra Public License was not distributed with this file,
-- You can obtain one here:
-- www.meshiplaw.com/lyra.

local api = require("@lyra/api")

type CoverFormat = api.CoverFormat

local module = {}

function module.trim(value: string?): string?
	if type(value) ~= "string" then
		return nil
	end

	local trimmed = string.gsub(value, "^%s*(.-)%s*$", "%1")
	if trimmed == "" then
		return nil
	end

	return trimmed
end

function module.unquote(value: string?): string?
	local text = module.trim(value)
	if not text then
		return nil
	end

	if string.sub(text, 1, 1) == '"' and string.sub(text, -1) == '"' and #text >= 2 then
		return string.sub(text, 2, -2)
	end

	return text
end

function module.split_csv_preserving_quotes(raw: string): { string }
	local parts: { string } = {}
	local current_parts: { string } = {}
	local in_quotes = false

	for index = 1, #raw do
		local char = string.sub(raw, index, index)
		if char == '"' then
			in_quotes = not in_quotes
			table.insert(current_parts, char)
		elseif char == "," and not in_quotes then
			table.insert(parts, table.concat(current_parts))
			current_parts = {}
		else
			table.insert(current_parts, char)
		end
	end

	local final = table.concat(current_parts)
	if final ~= "" then
		table.insert(parts, final)
	end

	return parts
end

local function lower_or_empty(value: string | number | boolean?): string
	if value == nil then
		return ""
	end

	return string.lower(tostring(value))
end

local function parse_host_without_port(raw_host: string?): string?
	local host = module.trim(raw_host)
	if not host then
		return nil
	end

	if string.sub(host, 1, 1) == "[" then
		local close_bracket = string.find(host, "]", 1, true)
		if close_bracket then
			local ipv6 = string.sub(host, 2, close_bracket - 1)
			return lower_or_empty(ipv6)
		end
	end

	local ipv4_or_name = string.match(host, "^[^:]+")
	return lower_or_empty(ipv4_or_name or host)
end

local function is_private_ipv4(host: string): boolean
	local a, b = string.match(host, "^(%d+)%.(%d+)%.%d+%.%d+$")
	if not a or not b then
		return false
	end

	local first = tonumber(a)
	local second = tonumber(b)
	if not first or not second then
		return false
	end

	if first == 10 or first == 127 then
		return true
	end
	if first == 192 and second == 168 then
		return true
	end
	if first == 172 and second >= 16 and second <= 31 then
		return true
	end
	if first == 169 and second == 254 then
		return true
	end

	return false
end

function module.is_local_network_request(ctx: api.ApiContext?): boolean
	local request = if ctx then ctx.request else nil
	local headers = if request then request.headers else nil
	if type(headers) ~= "table" then
		return false
	end

	local host = parse_host_without_port(headers.host or headers.Host)
	if not host or host == "" then
		return false
	end

	if host == "localhost" or host == "::1" then
		return true
	end
	if is_private_ipv4(host) then
		return true
	end
	if string.sub(host, -6) == ".local" then
		return true
	end

	return false
end

local function split_csv(raw: string?): { string }
	local values: { string } = {}
	if type(raw) ~= "string" then
		return values
	end
	for _, part in module.split_csv_preserving_quotes(raw) do
		local item = module.trim(module.unquote(part))
		if item then
			table.insert(values, item)
		end
	end
	return values
end

-- The non-empty parts of `raw` between its pipes.
function module.split_pipes(raw: string?): { string }
	local values: { string } = {}
	if type(raw) ~= "string" then
		return values
	end
	for _, part in string.split(raw, "|") do
		local item = module.trim(part)
		if item then
			table.insert(values, item)
		end
	end
	return values
end

-- The values of the first of `keys` present, in any case, each split by `split`.
function module.parse_delimited(
	query: api.ApiQueryParams?,
	keys: { string },
	split: (string?) -> { string }
): { string }
	local results: { string } = {}
	if type(query) ~= "table" then
		return results
	end

	local seen_keys: { [string]: boolean } = {}
	local normalized_keys: { [string]: boolean } = {}
	for _, key in keys do
		normalized_keys[string.lower(key)] = true
	end
	local function consume(key: string, values: { string })
		if seen_keys[key] then
			return
		end
		seen_keys[key] = true
		for _, raw in values do
			for _, item in split(raw) do
				table.insert(results, item)
			end
		end
	end

	for _, key in keys do
		local values = query[key]
		if values ~= nil then
			consume(key, values)
		end
	end
	for query_key, values in query do
		local key = tostring(query_key)
		if normalized_keys[string.lower(key)] then
			consume(key, values)
		end
	end
	return results
end

-- The values of the first of `keys` present, in any case, each split at its commas outside quotes.
function module.parse_csv(query: api.ApiQueryParams?, keys: { string }): { string }
	return module.parse_delimited(query, keys, split_csv)
end

local function query_lookup(query: api.ApiQueryParams?, keys: { string }): string?
	if type(query) ~= "table" then
		return nil
	end

	for _, key in keys do
		local values = query[key]
		if values ~= nil and #values > 0 then
			return values[1]
		end
	end

	local normalized_keys: { [string]: boolean } = {}
	for _, key in keys do
		normalized_keys[string.lower(key)] = true
	end

	for key, values in query do
		if normalized_keys[string.lower(tostring(key))] and #values > 0 then
			return values[1]
		end
	end

	return nil
end

module.query_lookup = query_lookup

function module.parse_query_string(query: api.ApiQueryParams?, keys: { string }, default_value: string?): string?
	local value = query_lookup(query, keys)
	if value == nil then
		return default_value
	end

	return module.trim(tostring(value)) or default_value
end

-- A boolean query parameter as upstream's model binding reads one: `true` or `false` in any case.
-- Nil without the parameter; any other value comes back second, for a 400.
function module.parse_query_bool(query: api.ApiQueryParams?, key: string): (boolean?, string?)
	local raw = module.parse_query_string(query, { key })
	if raw == nil then
		return nil, nil
	end
	local lower = string.lower(raw)
	if lower == "true" then
		return true, nil
	elseif lower == "false" then
		return false, nil
	end
	return nil, raw
end

function module.parse_query_int(
	query: api.ApiQueryParams?,
	keys: { string },
	default_value: number?,
	min_value: number?,
	max_value: number?
): number?
	local value = query_lookup(query, keys)
	if value == nil then
		return default_value
	end

	local number: number? = nil
	if type(value) == "number" then
		number = value
	elseif type(value) == "string" then
		number = tonumber(module.trim(value) or "")
	end

	if number == nil or number ~= number or math.abs(number) == math.huge then
		return default_value
	end

	local integer = math.floor(number)
	if min_value ~= nil and integer < min_value then
		return default_value
	end
	if max_value ~= nil and integer > max_value then
		return default_value
	end

	return integer
end

-- An upstream `int` as its binding reads one: an optionally signed whole number, with surrounding
-- whitespace, in range.
function module.parse_int32(raw: string?): number?
	local text = module.trim(raw)
	local sign, digits = string.match(text or "", "^([+-]?)(%d+)$")
	if not digits then
		return nil
	end
	local magnitude = tonumber(digits) :: number
	local value = if sign == "-" then -magnitude else magnitude
	if value < -2147483648 or value > 2147483647 then
		return nil
	end
	return value
end

-- An upstream enum value as its model binding reads one: a member's name in any case, or an `int`,
-- either with surrounding whitespace. `members` are the names in declared order, numbered from 0.
-- Returns the member, nil for a number naming none, and whether the value parsed at all.
function module.parse_enum(raw: string?, members: { string }): (string?, boolean)
	local text = module.trim(raw)
	if not text then
		return nil, false
	end

	local number = module.parse_int32(text)
	if number then
		return members[number + 1], true
	end

	local lower = string.lower(text)
	for _, member in members do
		if string.lower(member) == lower then
			return member, true
		end
	end
	return nil, false
end

-- Upstream's `ImageFormat`, in declared order.
local IMAGE_FORMATS = { "Bmp", "Gif", "Jpg", "Png", "Webp", "Svg" }

local COVER_FORMATS: { [string]: CoverFormat } = { Jpg = "jpg", Png = "png", Webp = "webp" }

-- What an image request's `format` asks for: a cover format, or the stored image as it is.
export type RequestedImageFormat = CoverFormat | "original"

-- The image an image request's `format` names, nil for a value that doesn't parse. Upstream encodes
-- any format it can't produce as JPEG, and serves the stored image untouched when asked for SVG,
-- which it can't encode from one. A `strict` binding, the path's, refuses a number naming no format
-- where the query's encodes it as JPEG.
function module.image_format(raw: string?, strict: boolean?): RequestedImageFormat?
	local member, parsed = module.parse_enum(raw, IMAGE_FORMATS)
	if not parsed or (strict and member == nil) then
		return nil
	elseif member == "Svg" then
		return "original"
	end
	return if member then COVER_FORMATS[member] or "jpg" else "jpg"
end

return module
