local constants = require("../../constants")
local discovery = require("../../protocol/discovery")
local serde = require("@harmony/serde")
local server = require("@lyra/server")

local function check(actual: any, expected: any, why: string)
	if actual ~= expected then
		error(`{why}: expected {expected}, got {actual}`)
	end
end

local info = server.info()
local reply = serde.json.decode(discovery.reply("192.168.1.20"))

check(reply.Name, info.name, "the reply names the server by its name")
check(type(reply.Name) == "string" and reply.Name ~= "", true, "the server has a name")
local scheme = if info.tls then "https" else "http"
check(
	reply.Address,
	`{scheme}://192.168.1.20:{info.port}{constants.ROUTE_PREFIX}`,
	"the reply gives the address it was reached at"
)
check(reply.Id, constants.SERVER_ID, "the reply gives the server id")
