local plugins = require("@lyra/plugins")

local function refusal(groups: any): string
	local ok, err = pcall(plugins.declare_settings, groups)
	assert(not ok, "the declaration was accepted")
	return tostring(err)
end

local function contains(message: string, expected: string)
	assert(string.find(message, expected, 1, true), message)
end

contains(refusal({ "connection" }), "settings groups must be tables")
contains(
	refusal({ { id = "empty", label = "Empty", fields = {} } }),
	"settings group 'empty' must declare at least one setting"
)
contains(refusal({ { id = "none", label = "None" } }), "settings group 'none' requires a fields array")
contains(
	refusal({ { id = "odd", label = "Odd", fields = { { kind = "colour", key = "tint", label = "Tint" } } } }),
	"setting 'tint': kind must be one of"
)
contains(
	refusal({
		{ id = "a", label = "A", fields = { { kind = "bool", key = "on", label = "On" } } },
		{ id = "b", label = "B", fields = { { kind = "bool", key = "on", label = "On again" } } },
	}),
	"setting key 'on' is already declared"
)
contains(
	refusal({
		{ id = "a", label = "A", fields = { { kind = "bool", key = "one", label = "One" } } },
		{ id = "a", label = "A again", fields = { { kind = "bool", key = "two", label = "Two" } } },
	}),
	"settings group 'a' is already declared"
)
contains(
	refusal({
		{
			id = "limits",
			label = "Limits",
			fields = { { kind = "number", key = "depth", label = "Depth", default = 9, max = 5 } },
		},
	}),
	"setting 'depth': default value must be less than or equal to max"
)
contains(
	refusal({
		{
			id = "modes",
			label = "Modes",
			fields = {
				{
					kind = "choice",
					key = "mode",
					label = "Mode",
					default = "slow",
					options = { { value = "fast", label = "Fast" } },
				},
			},
		},
	}),
	"setting 'mode': default value must match one of the declared choice options"
)

local config = plugins.declare_settings({
	{ id = "limits", label = "Limits", fields = { { kind = "number", key = "depth", label = "Depth", default = 2 } } },
})
assert(config.depth == 2)
