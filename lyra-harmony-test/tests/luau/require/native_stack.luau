-- Each module in the chain requires the next from beneath nested coroutines, which together nest
-- far deeper than the native stack holds. The chain fails as a catchable error instead, at Luau's
-- C-call limit or the host's native stack reserve.
local ok, message = pcall(require, "./native_stack/_1")
assert(not ok, "the require chain loaded")
assert(string.find(tostring(message), "stack overflow", 1, true), tostring(message))

assert(require("./native_stack/_nest")(function()
	return "done"
end) == "done")
