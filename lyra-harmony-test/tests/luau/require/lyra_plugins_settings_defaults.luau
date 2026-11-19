local plugins = require("@lyra/plugins")

local config = plugins.declare_settings({
	{
		id = "connection",
		label = "Connection",
		fields = {
			{ kind = "string", key = "token", label = "Token", default = "global-token" },
			{ kind = "bool", key = "enabled", label = "Enabled", default = true },
			{
				kind = "choice",
				key = "mode",
				label = "Mode",
				default = "fast",
				options = {
					{ value = "fast", label = "Fast" },
					{ value = "safe", label = "Safe" },
				},
			},
		},
	},
})

assert(config.token == "global-token")
assert(config.enabled == true)
assert(config.mode == "fast")
