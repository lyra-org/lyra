--!strict
-- This Source Code Form is subject to the terms of the Lyra Public License,
-- v1.0. If a copy of the Lyra Public License was not distributed with this file,
-- You can obtain one here:
-- www.meshiplaw.com/lyra.

local http = require("@harmony/http")
local metadata = require("@lyra/metadata")
local search = require("@self/search")

type HttpRequestOptions = http.HttpRequestOptions
type HttpResponse = http.HttpResponse
type ProviderLyricsContext = metadata.ProviderLyricsContext
type ProviderLyricsResult = metadata.ProviderLyricsResult

-- Lyra requires `provider:lyrics` registration to declare a rate limit on at
-- least one domain. LRCLIB itself documents no server-side limits, so 4 req/s
-- is a self-imposed politeness floor. A 429 isn't retried here: waiting out its
-- Retry-After could outlast the handler, while Lyra pauses for as long as
-- `rate_limited` says.
http.set_rate_limit({
	domain = "lrclib.net",
	requests_per_second = 4,
	max_retries = 1,
	retry_on = { 503 },
})

local API_BASE = "https://lrclib.net/api"

local function trim(value: string?): string
	if value == nil then
		return ""
	end
	local trimmed = string.gsub(value, "^%s+", "")
	trimmed = string.gsub(trimmed, "%s+$", "")
	return trimmed
end

local function build_query(params: { [string]: string? }): string
	local parts: { string } = {}
	for key, value in params do
		if value ~= nil and trim(value) ~= "" then
			table.insert(parts, `{http.encode_uri_component(key)}={http.encode_uri_component(value)}`)
		end
	end
	if #parts == 0 then
		return ""
	end
	table.sort(parts)
	return `?{table.concat(parts, "&")}`
end

local function request_search(ctx: ProviderLyricsContext): HttpResponse
	local query = build_query({
		track_name = ctx.track_name,
		artist_name = ctx.artist_name,
	})
	local request: HttpRequestOptions = {
		url = `{API_BASE}/search{query}`,
		method = http.HttpMethod.Get,
		headers = {
			Accept = "application/json",
		},
	}
	return http.request(request)
end

local function parse_retry_after_ms(response: HttpResponse): number?
	local headers = response.headers
	if type(headers) ~= "table" then
		return nil
	end
	local raw: string? = nil
	for key, value in headers do
		if string.lower(key) == "retry-after" and type(value) == "string" then
			raw = value
			break
		end
	end
	if raw == nil then
		return nil
	end
	local seconds = tonumber(trim(raw))
	if seconds == nil or seconds < 0 then
		return nil
	end
	return math.floor(seconds * 1000)
end

local function handle(ctx: ProviderLyricsContext): ProviderLyricsResult
	local response = request_search(ctx)
	if response.status_code == 429 then
		return { kind = "rate_limited", retry_after_ms = parse_retry_after_ms(response) }
	end
	if response.status_code ~= 200 then
		error(`lrclib /search failed with status {response.status_code}`)
	end
	return search.result(response.body)
end

local provider = metadata.Provider.new("lrclib", { display_name = "LRCLIB" })

provider:lyrics({
	require = { all_of = { "track_name", "artist_name" } },
	timeout_ms = 30000,
}, handle)
