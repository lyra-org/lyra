local fixture = ...
local libraries = require("@lyra/libraries")
local metadata = require("@lyra/metadata")
local task = require("@harmony/task")

type SyncRun = libraries.SyncRun

local shown = fixture.libraries.shown
local hidden = fixture.libraries.hidden

-- A refresh of the album waits while `held` is set, keeping its run going.
local held = false
local holding = 0
local provider = metadata.Provider.new("held-refresh")
provider:refresh("release", function(_ctx: metadata.ReleaseRefreshContext)
	holding += 1
	while held do
		task.wait(0.02)
	end
	return nil
end)

local function wait_for(done: () -> boolean, what: string)
	for _ = 1, 200 do
		if done() then
			return
		end
		task.wait(0.05)
	end
	error(`timed out waiting for {what}`)
end

local function running(run: SyncRun): boolean
	local status = run.status
	if status == "queued" or status == "planning" or status == "running" or status == "cancelling" then
		return true
	elseif status == "idle" or status == "cancelled" or status == "succeeded" or status == "failed" then
		return false
	else
		local _: never = status
		return false
	end
end

-- Waits for the library's run to end and returns it.
local function ended(): SyncRun
	for _ = 1, 200 do
		local run = libraries.sync_status({ shown })[shown]
		if not running(run) then
			return run
		end
		task.wait(0.05)
	end
	error("the library's run did not end")
end

-- A library that never ran reports an idle run without an id; others are absent.
local statuses = libraries.sync_status({ shown, hidden, "missing" })
assert(statuses[hidden] == nil and statuses.missing == nil, "missing and hidden libraries are absent")
local idle = statuses[shown]
assert(idle.id == nil and idle.status == "idle" and idle.kind == "library_sync")
assert(idle.started_at_ms == nil and idle.finished_at_ms == nil)
assert(
	idle.total_units == 0
		and idle.failure_count == 0
		and idle.skipped_file_count == 0
		and idle.cancellation_requested == false
)
local cancelled_idle = libraries.cancel_sync(shown)
assert(cancelled_idle ~= nil and cancelled_idle.status == "idle", "cancelling nothing returns the idle run")

-- A sync starts once; asking again while it runs returns the same run.
local first = libraries.sync(shown)
assert(first ~= nil and first.started, "the sync started")
assert(first.run.kind == "library_sync" and type(first.run.id) == "string")
assert(type(first.run.started_at_ms) == "number")
local again = libraries.sync(shown)
assert(again ~= nil)
if not again.started then
	assert(again.run.id == first.run.id, "the running sync is returned")
end
-- The first sync may have ended before the second was asked for.
local last_sync = again.run.id
local synced = ended()
assert(synced.finished_at_ms ~= nil and synced.finished_at_ms >= (synced.started_at_ms :: number))
assert(synced.stage == nil, "a finished run has no stage")

-- A refresh is a run of its own kind. While it runs, a sync starts nothing, its options ignored,
-- and cancelling returns the refresh, which ends cancelled.
held = true
local refresh = libraries.refresh(shown, { covers = "replace", bypass_cover_cache = true })
assert(refresh ~= nil and refresh.started and refresh.run.kind == "library_refresh")
wait_for(function()
	return holding == 1
end, "the refresh reaching the provider")
local refreshing = libraries.sync_status({ shown })[shown]
assert(refreshing.stage == "provider_refresh", `stage {refreshing.stage}`)
assert(refreshing.subject == "Album", `a manager sees what the run works on, not {refreshing.subject}`)
local ignored = libraries.sync(shown, { releases = "all", covers = "skip" })
assert(ignored ~= nil and not ignored.started, "a sync starts nothing while the refresh runs")
assert(ignored.run.id == refresh.run.id, "the running refresh is returned")
local cancelled = libraries.cancel_sync(shown)
assert(cancelled ~= nil and cancelled.id == refresh.run.id, "the running refresh is cancelled")
assert(cancelled.status == "cancelling")
held = false
local refreshed = ended()
assert(refreshed.id == refresh.run.id and refreshed.kind == "library_refresh")
assert(refreshed.status == "cancelled", `the cancelled refresh ended {refreshed.status}`)

-- With nothing running, cancelling returns the latest run.
local latest = libraries.cancel_sync(shown)
assert(latest ~= nil and latest.id == refresh.run.id and not running(latest))

-- The options narrow the runs a status reports.
assert(libraries.sync_status({ shown }, { kind = "library_sync" })[shown].id == last_sync)
assert(libraries.sync_status({ shown }, { kind = "library_refresh", finished = true })[shown].id == refresh.run.id)
assert(libraries.sync_status({ shown }, { finished = true })[shown].id == refresh.run.id)
local never = libraries.sync_status({ shown, hidden }, { kind = "library_sync", finished = false })
assert(never[hidden] == nil and never[shown].kind == "library_sync")

-- A refresh without covers runs the providers alone.
local metadata_only = libraries.refresh(shown, { covers = "skip" })
assert(metadata_only ~= nil and metadata_only.started)
local finished = ended()
assert(finished.id == metadata_only.run.id)
local running_sync = libraries.sync(shown)
assert(running_sync ~= nil and running_sync.started)
local previous = libraries.sync_status({ shown }, { finished = true })[shown]
assert(not running(previous), "a finished read passes over the running sync")
ended()

-- A sync of every release is a sync too, with or without covers.
local every = libraries.sync(shown, { releases = "all", covers = "replace", bypass_cover_cache = true })
assert(every ~= nil and every.started and every.run.kind == "library_sync")
assert(ended().id == every.run.id)
local changed = libraries.sync(shown, { releases = "changed", covers = "skip" })
assert(changed ~= nil and changed.started)
assert(ended().id == changed.run.id)

-- Missing and hidden libraries are nil; bad options raise.
assert(libraries.sync(hidden) == nil)
assert(libraries.refresh("missing") == nil)
assert(libraries.cancel_sync(hidden) == nil)
assert(not pcall(libraries.refresh, shown, { replace = true } :: any), "an unknown option is refused")
assert(not pcall(libraries.refresh, shown, { bypass_cover_cache = 1 } :: any))
assert(not pcall(libraries.refresh, shown, { covers = false } :: any), "covers is a string")
assert(not pcall(libraries.refresh, shown, { covers = "all" } :: any), "an unknown covers value is refused")
assert(
	not pcall(libraries.refresh, shown, { covers = "skip", bypass_cover_cache = true }),
	"bypassing the cache needs covers"
)
assert(not pcall(libraries.sync, shown, { releases = "new" } :: any), "an unknown releases value is refused")
assert(not pcall(libraries.sync, shown, { covers = "skip", bypass_cover_cache = true }))
assert(not pcall(libraries.sync, shown, { replace_cover = true } :: any), "an unknown sync option is refused")
assert(not pcall(libraries.sync_status, { shown }, { kind = "scan" } :: any), "an unknown kind is refused")
