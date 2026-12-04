local fixture = ...
local covers = require("@lyra/covers")

local item_ids = require("../../protocol/items/identifiers")
local session = require("../../protocol/session")

local album = fixture.ids.album
local cover = covers.get({ album })[album]

local function primary_image(query: { [string]: string }, headers: { [string]: string }?): any
	local params: { [string]: { string } } = {}
	for key, value in query do
		params[key] = { value }
	end
	return session.handle_primary_image_request({
		plugin_id = "jellyfin",
		request = { method = "GET", path = "/", headers = headers or {}, query = params, body_raw = "" },
		params = { imageId = item_ids.encode(album) },
	} :: any)
end

local function options(query: { [string]: string }): any
	local response = primary_image(query)
	assert(response.kind == "cover", `answered {response.kind}`)
	return response.options or {}
end

-- The host serves the stored image, in its own format, and fills in the defaults.
local stored = primary_image({})
assert(stored.kind == "cover" and stored.cover_id == cover.id, "serves the item's cover by its id")
assert(stored.options.format == nil and stored.options.quality == nil, "no format or quality filled in")
assert(stored.options.max_width == nil and stored.options.max_height == nil)
assert(stored.headers["cache-control"] == "public" and stored.headers["content-type"] == nil)

local asked = options({ format = "WEBP", quality = "80", maxwidth = "300", MaxHeight = "200" })
assert(asked.format == "webp" and asked.quality == 80, `format {asked.format}, quality {asked.quality}`)
assert(asked.max_width == 300 and asked.max_height == 200, "keys in any case")

-- An explicit maximum wins; otherwise the smallest of the fill and fixed sizes bounds the side.
local filled = options({ fillWidth = "400", width = "250", fillHeight = "180" })
assert(filled.max_width == 250 and filled.max_height == 180, `{filled.max_width}x{filled.max_height}`)
local capped = options({ MaxWidth = "500", fillWidth = "100", Height = "320" })
assert(capped.max_width == 500 and capped.max_height == 320, `{capped.max_width}x{capped.max_height}`)
local beyond = options({ fillWidth = "99999999999", width = "0", MaxHeight = "1e999" })
assert(beyond.max_width == 99999999999, "the host caps a size past its own bound")
assert(beyond.max_height == nil, "a size that isn't a number bounds nothing")

-- The format binds as upstream's does: a name in any case or a number, else as if none were given.
-- Formats Lyra doesn't encode, and numbers naming none, are JPEG; SVG is the stored image's own.
local NO_FORMAT = "none"
local FORMATS: { [string]: string } = {
	jpg = "jpg",
	JPG = "jpg",
	jpeg = NO_FORMAT,
	JPEG = NO_FORMAT,
	png = "png",
	[" png "] = "png",
	webp = "webp",
	bmp = "jpg",
	gif = "jpg",
	svg = NO_FORMAT,
	["0"] = "jpg",
	["1"] = "jpg",
	["2"] = "jpg",
	["3"] = "png",
	["4"] = "webp",
	["5"] = NO_FORMAT,
	["99"] = "jpg",
	["-1"] = "jpg",
	bogus = NO_FORMAT,
	[""] = NO_FORMAT,
	["  "] = NO_FORMAT,
	["jpg,png"] = NO_FORMAT,
	["2147483648"] = NO_FORMAT,
}
for raw, expected in FORMATS do
	local format = options({ format = raw }).format or NO_FORMAT
	assert(format == expected, `format "{raw}" gave {format}, not {expected}`)
end
local svg = options({ format = "svg", MaxWidth = "100", fillHeight = "80", quality = "50" })
assert(svg.max_width == nil and svg.max_height == nil and svg.quality == nil, "SVG serves the stored image untouched")

-- A tagged request is cached for good and validated by its tag.
local tagged = primary_image({ tag = cover.hash })
assert(tagged.headers.etag == `"{cover.hash}"`, tagged.headers.etag)
assert(tagged.headers["cache-control"] == "public, max-age=31536000, immutable")
local unchanged = primary_image({ tag = cover.hash }, { ["if-none-match"] = `"{cover.hash}"` })
assert(unchanged.kind == "empty" and unchanged.status == 304, "an unchanged image is not sent again")
local uncached = primary_image({}, { ["cache-control"] = "no-cache" })
assert(uncached.headers["cache-control"] == "no-cache, no-store, must-revalidate")
