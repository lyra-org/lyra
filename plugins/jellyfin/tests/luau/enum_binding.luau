local requests = require("../../protocol/items/requests")

local MEMBERS = { "Zero", "One", "Two" }

local function parse(raw: string?): string
	local member, parsed = requests.parse_enum(raw, MEMBERS)
	if not parsed then
		return "unparsed"
	end
	return member or "undefined"
end

-- A member's name in any case, trimmed.
assert(parse("One") == "One")
assert(parse("tWO") == "Two")
assert(parse("  zero\t") == "Zero")

-- A whole number, defined or not, within an int.
assert(parse("0") == "Zero")
assert(parse("+2") == "Two")
assert(parse("-0") == "Zero")
assert(parse("002") == "Two", "leading zeros")
assert(parse(" 1 ") == "One")
assert(parse("3") == "undefined")
assert(parse("-1") == "undefined")
assert(parse("2147483647") == "undefined", "the largest int")
assert(parse("-2147483648") == "undefined", "the smallest int")
assert(parse("2147483648") == "unparsed", "past the largest int")
assert(parse("-2147483649") == "unparsed", "past the smallest int")

-- Anything else doesn't parse.
assert(parse("uno") == "unparsed")
assert(parse(nil) == "unparsed")
assert(parse("") == "unparsed")
assert(parse("   ") == "unparsed")
assert(parse("1.0") == "unparsed")
assert(parse("+") == "unparsed")
assert(parse("One,Two") == "unparsed", "a comma-joined list")
