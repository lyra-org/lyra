local serde = require("@harmony/serde")

local function refused(ok: boolean, message: unknown)
	assert(not ok and string.find(tostring(message), "XML encode failed", 1, true), tostring(message))
end

refused(pcall(serde.xml.encode, "root", { ["@"] = "value" }))
refused(pcall(serde.xml.encode, "root", { [""] = "value" }))
refused(pcall(serde.xml.encode, "", "value"))

local xml = serde.xml.encoder()
refused(pcall(xml.begin_element, xml, ""))

local attributes = serde.xml.encoder()
refused(pcall(attributes.begin_element, attributes, "root", { [""] = "value" }))
