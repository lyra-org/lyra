-- Calls `inner` beneath 150 nested coroutines.
local function nest(depth: number, inner: () -> any): any
	if depth == 0 then
		return inner()
	end
	return coroutine.wrap(nest)(depth - 1, inner)
end

return function(inner: () -> any): any
	return nest(150, inner)
end
