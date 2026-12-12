local title = "月の光"
assert(utf8.len(title) == 3)
assert(utf8.char(utf8.codepoint(title, 1, -1)) == title)
