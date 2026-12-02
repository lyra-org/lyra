# Plugin Repositories

Lyra installs plugins from Git repositories hosted on GitHub, GitLab, or
Gitea/Forgejo (including self-hosted instances). A repository is either a
single plugin or an index of plugins. To install and manage plugins, see
[Plugins](https://lyra.pub/guides/plugins/); this page covers the formats
and how the server resolves them.

Lyra includes its [own plugin catalog](https://git.lyra.pub/lyra/lyra?forge=gitlab)
by default. Docker images start without installed plugins. Removing the
subscription persists across restarts.

## Plugin Manifest

Every plugin directory contains a `plugin.json`:

```json
{
  "schema_version": 1,
  "id": "musicbrainz",
  "name": "MusicBrainz Provider",
  "version": "0.4.0",
  "lyra": "0.0.1",
  "description": "Matches local albums to MusicBrainz releases",
  "entrypoint": "init.luau",
  "scopes": [
    "harmony.serde",
    {
      "id": "harmony.http",
      "reason": "Looks up your albums on MusicBrainz.",
      "hosts": ["musicbrainz.org", "coverartarchive.org", "archive.org", "*.archive.org"]
    }
  ],
  "dependencies": {
    "shared-helper": "0.2",
    "fanart": { "version": "0.1", "optional": true }
  }
}
```

`id` names the plugin and its installed directory. It uses ASCII letters,
digits, `_`, and `-`, and must not be `self` or one of the fixed segments of
the plugin API: `settings`, `resolve`, `install`, `update`, `reload`, and
`repositories`. A plugin with a reserved id fails to load, and previews list
it with the reason.

`version` is the plugin's own [semantic version](https://semver.org/).
`lyra` is a Cargo-style version requirement on the server: a bare version
is a caret requirement, so `"0.0.1"` accepts only 0.0.1 and `"0.3"` accepts
0.3.0 up to, but excluding, 0.4.0. A plugin whose requirement excludes the
running server fails to load.

`dependencies` maps plugin ids to version requirements in the same syntax,
either directly or as an object with a required `version` and an optional
`optional` flag. A plugin fails to load when a required dependency is
missing, or when any installed dependency, optional or not, has a version
outside its requirement. Installed dependencies load first, and a plugin can
only `require` plugins it lists that loaded. Each id may appear once, and up
to 32 dependencies are allowed.

`scopes` lists the modules the plugin may `require`, each by the scope that
gates it, such as `lyra.metadata` for `@lyra/metadata`. A plugin naming a
scope the server doesn't know fails to load. A few functions reach every
user's data rather than that of the users the plugin acts for, and need a
narrow scope on top of their module's: `lyra.listens.all` for
`listens.on_update`, likewise `lyra.favorites.all`, `lyra.ratings.all` and
`lyra.bookmarks.all` for those modules' `on_update`,
`lyra.playback_sessions.all` for `playback_sessions.on_update`, and
`lyra.lyrics.all` for `lyrics.remove_all`. The catalog modules' scopes only read the library;
changing it needs the module's `.manage` scope, such as
`lyra.genres.manage` for `genres.resolve` and `lyra.releases.manage` for
`releases.replace_chains`. A privileged action has a narrow scope of its
own, such as `lyra.libraries.manage` for `libraries.sync`. A plugin
declaring only the module's scope gets each such function as a stub
raising an error that names the scope it lacks. Declaring a narrow scope
without its module's fails to load. Each scope may be listed once.

An entry of `scopes` is either a scope id, or an object with `id` and
`reason` saying why the plugin needs that scope; only `harmony.http` takes
another key, `hosts`. A scope without a reason is written as a plain id. A
reason is one line of plain text of up to 200 characters, without control
characters; a manifest breaking any of these rules fails to load. A reason
changes nothing about what a plugin can do and never causes an update to be
held. Previews and held updates show it only on the effects a scope gives,
so a reason on a scope with no effect is not returned.

### HTTP Hosts

A plugin declaring `harmony.http` lists the hosts it sends requests to in
the `hosts` of that scope's entry, which therefore takes the object form. A
plugin declaring the scope without `hosts` fails to load. Up to 32 entries
are allowed, each listed once:

- `"musicbrainz.org"`: that host alone.
- `"*.archive.org"`: every name under `archive.org` at any depth, but not
  `archive.org` itself.
- `"*"`: any host.
- `{ "setting": "base_url" }`: the host of the URL, or bare host, stored as
  the plugin's own server-level setting `base_url`, for a destination an
  admin types in. It allows nothing while the setting is unset or holds no
  host. A default the plugin declares for the setting does not count, nor
  does a user's setting, and a saved setting applies from the plugin's next
  start.

A host is written as requests match it: lowercase, without a scheme, port,
path or trailing dot, and an internationalized name in its `xn--` form. An
IP address is allowed only by an entry naming it, never by a `*.` entry:
IPv4 in dotted decimal, IPv6 in brackets in its shortest form, such as
`[2001:db8::1]`. A manifest writing a host any other way fails to load.

The server refuses a request from the plugin's code to any other host, with
the response's `error_kind` set to `host_not_allowed`, and likewise every
redirect a request is sent to, so list the hosts a listed one redirects to.
The same holds for the requests the server makes for the plugin, such as
downloading a cover from a URL the plugin returned. The list is the
plugin's own: a dependency's code is bound by the dependency's list, even
when the plugin calls it.

The list says which named destinations an admin approved, nothing more. It
does not keep a plugin away from private or local addresses: a listed name
can resolve to any address, and any port of a listed host is allowed. It
does not bound `harmony.net`, whose sockets reach any address.

## Releases

A repository is installable only through the releases listed in the
`versions.json` at its root, newest first:

```json
[
  { "commit": "9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d3e2f1a0b", "lyra": "0.0.2" },
  { "commit": "3f1c2a9e8b7d6c5f4e3a2b1c0d9e8f7a6b5c4d3e", "lyra": "0.0.1" }
]
```

`commit` is the full 40-character commit id of a release, each listed once,
and `lyra` the server versions it is offered to, in the same syntax as
`plugin.json`. Unknown fields are rejected, and the file is capped at
64 KiB. An entry may point at any commit the forge has.

Lyra reads `versions.json` at the subscribed ref and takes the first entry
whose `lyra` accepts the running server; everything else is read at that
release commit, never at the branch tip: the root `plugin.json` or
`repository.json`, the index's entries, and each plugin's `plugin.json`.
Plugin versions live only in `plugin.json`. A repository without a
`versions.json`, or without a release for the running server, has nothing
installable. A requirement naming a pre-release, such as `"0.0.6-dev"`,
matches development builds of 0.0.6 and the 0.0.6 release, but nothing
older. A pre-release server matches only such requirements; `"*"` does
not match it.

`versions.json` decides what is offered, and each `plugin.json` at the
release commit decides what loads: it goes through every check above, its
own `lyra` included, and previews show its name, description, and scopes.
An entry can narrow the servers a release is offered to, but never widen
them. To withdraw a release, remove its entry.

Offers read each `plugin.json` as the forge's raw file, and installs
download the release as an archive; a plugin whose archived `plugin.json`
has other bytes than the raw file fails to install. Keep `.gitattributes`
rules that rewrite files on export, such as `export-subst` or line-ending
conversion, off `plugin.json`.

To make a release:

1. Bump `version`, and `lyra` when the supported servers change, in every
   plugin whose files changed since the previous release. A change to `lyra`
   alone needs no bump: a server refusing an installed plugin for its
   `lyra` replaces it with a release of the same version that runs on it.
2. Commit.
3. In a follow-up commit, add an entry with that commit's id at the top of
   `versions.json`.

To ship a hotfix while the default branch holds unfinished work, release a
commit on a branch cut from the last release commit.

All plugins of a repository are released together and share their
release's `lyra` entry; a plugin that fails at the release commit does not
fall back to an older release.

Previews list a plugin without an installable release with the reason,
and installing or updating it fails on its own without affecting the
repository's other plugins, as do plugins sharing an id. Without a release,
plugins are named by the `plugin.json` files at the subscribed ref. A
`plugin.json` without a readable, valid `id` fails the whole repository.

## Single-Plugin Repository

A repository whose root contains a `plugin.json` is a single plugin. The
whole repository tree at the release commit is installed as the plugin
directory, named by the manifest `id`.

## Multi-Plugin Repository

A repository whose root contains a `repository.json` is an index:

```json
{
  "schema_version": 1,
  "name": "Lyra Official Plugins",
  "description": "Plugins maintained alongside the Lyra server",
  "plugins": [
    { "path": "plugins/musicbrainz" },
    { "path": "plugins/theaudiodb" },
    { "url": "https://codeberg.org/someone/lyra-foo" },
    { "url": "https://github.com/someone/lyra-bar", "ref": "v2" }
  ]
}
```

`name` is required; `description` is optional. Each entry sets exactly one of:

- `path`: a directory inside the same repository containing a
  `plugin.json` directly, released with the index. Relative, forward
  slashes, no `..`, and no entry may live inside another entry's
  directory.
- `url`: another Git repository whose root contains a `plugin.json`,
  released by its own root `versions.json` while the index has a release
  for the running server; otherwise it carries the index's reason. An
  optional `ref` names the branch, tag, or commit that file is read at;
  `path` entries cannot set one.

A repository root may not contain both `plugin.json` and
`repository.json`, and a `url` entry may never point at another
`repository.json` repository — references are one level deep by
construction, so indexes cannot nest or form cycles. Duplicate entries,
entries pointing at the index itself, and unknown fields are rejected.
Entries are capped at 64 and the manifest at 64 KiB.

## Excluding Files

Lyra downloads the forge's archive of the repository, so paths marked
`export-ignore` in `.gitattributes` are neither downloaded nor installed.
Mark test fixtures and other development-only files this way:

```gitattributes
tests export-ignore
```

This repository excludes `plugins/*/tests`.

## Repository URLs

Plain repository URLs and browser URLs both work:

- `https://github.com/owner/repo`
- `https://github.com/owner/repo/tree/develop` (ref from the URL)
- `https://gitlab.example.org/group/subgroup/repo` (nested namespaces)
- `https://codeberg.org/owner/repo/src/branch/develop`
- `https://gitlab.example.org/group/repo/-/tree/develop`

Query parameters refine resolution:

- `?ref=<branch|tag|commit>` selects a ref; use this for refs containing
  slashes, such as `release/v2`. A ref in the URL path takes precedence,
  and an explicitly requested ref overrides both.
- `?forge=github|gitlab|gitea|forgejo` overrides forge detection.
  Self-hosted hosts are treated as Gitea unless their name contains
  `gitlab`, or starts with `ghe.` or contains `.github.` for GitHub.

Only `http`/`https` URLs are supported.

## Refs, Pinning, and Updates

Without a ref, Lyra reads the releases at the repository's default branch.
Lyra resolves refs with one Git protocol v2 ref listing
from the repository's Git endpoint, and through the forge API when the
forge does not answer it; abbreviated commits and revision expressions
such as `main~1` always go through the API. Full ref names such as
`refs/heads/main` work too; only `refs/heads/` names track.
When neither is reachable, Lyra tries `main`, `master`, and `trunk`
instead, downloading the branch's archive to read its files.
When the forge rate-limits any of these requests, or a download, the
operation stops and reports how long the forge asked to wait; it never
falls back to other requests. Update checks report the affected plugins
as failed rather than as having an update. Once a host rate-limits an
update check, plugins from its other repositories are reported as failed
too, without being checked; refreshing every repository at once reports
that host's other repositories as failed in the same way.
A tag and a branch with the same name resolve to the tag's commit, but
the ref tracks like a branch. A branch ref tracks new releases and is
re-read on update; a tag or commit ref is pinned and never changes. When
the forge cannot classify a ref, it is treated as a tracking branch.

An installed plugin has an update available when its subscribed
repository, at its last refresh or update check, offered a higher version
for the running server, or, while the server refuses the installed plugin
because its `lyra` excludes the server, the same version from another
release. It is incompatible when the repository offers no release of it
that runs on the server: no `versions.json` entry accepts the server, or
the plugin's `plugin.json` at the release does not; the status names the
requirement that excludes the server, and updating the plugin reports the
same without downloading anything. It is up to date when the offered
release runs on the server but is no update, such as a lower version. Its
status is unknown, and names the reason, when no subscription with the same origin and ref lists it, or
when the repository has no offer for it for another reason, such as a
missing `versions.json`; updating it then fails with the reason. Pinned plugins are always up to
date.

A plugin can use what its dependencies `require`, so it reaches its own
scopes and those of every plugin it depends on, directly or not, optional
dependencies included, and the HTTP hosts any of them lists. An update is
held, and waits for an admin, when the release would let the updated
plugin, or an installed plugin depending on it, reach a scope it could not
before, a host that none it reached before covers, or a dependency whose
scopes are unknown because it is not installed. `*.example.org` covers the
names under it and narrower `*.` entries, `*` covers everything, and an
entry naming a setting is covered only by `*` or by the same plugin's entry
of that name: each plugin's setting is its own, so a dependency naming
`base_url` does not cover the plugin naming it too. An installed plugin
whose manifest predates `hosts` counts as reaching any host, so the update
that lists them is not held for them, and an update that newly depends on
such a plugin is held as reaching any host. It is also held when an
installed plugin's dependency on it excludes the new version, or when the
release needs a plugin that would be missing or at another version. Holds
are judged against the plugins as they would be with the other available
updates installed. An update request names each plugin with the release
commit and `plugin.json` digest its status offered; naming a release grants
the scopes and hosts it lets plugins reach, while one with a dependency
problem is not applied until the plugins involved change. Approving one
release grants nothing another release would reach through it.

No one grants more than they hold. Approving growth that leaves a plugin
at `high` risk, by installing it or by naming an update, takes the `admin`
permission from a signed-in session: the request is refused, before
anything is downloaded, for anyone else, and for an API key even of an
admin. Below `high`, the `manage_plugins` permission is enough, with
either credential. The request is judged as a whole: what each plugin
reaches over the installed plugins is compared with what it reaches with
every release the request names installed, so releases that are harmless
one at a time but not together count, as does a plugin reaching a
high-risk dependency through the same request. A release of a plugin
installed from another origin, or installed without a source record, is
new code from another publisher, so the installed copy is left out of the
comparison and the plugin counts as installed fresh. The releases that
download are judged again right before they are written: when some failed
and the rest go beyond the approver, the rest fail together. Installs from
the command line run as the host's operator and are not judged. An update
or reinstall that lets no plugin reach anything new grants nothing,
whoever asks for it, and plugins already installed are not judged again.

### Automatic Updates

The server checks each subscription about once a day, spread over a few
hours and one at a time, and stores what it offers as a refresh would.
With the `plugins.auto_update` setting on, the default, it then installs
the updates that are not held; pinned, incompatible, and unknown
plugins are never updated. The runtime reloads to apply them once nothing
is playing: no audio is being streamed, no HLS session is open, and no
live playback session is playing or buffering. A playing session stays
live until five minutes after the later of its last report and its
planned end, when its reported position reaches the track's duration; a
buffering one until five minutes after its last report. With the
setting off, updates are only reported.

Updates from a repository reached over plain HTTP are only reported, whatever
the setting, unless it is on this machine (`localhost` or a loopback address).
Anyone on the network could replace what such a repository serves. Installing
them by hand still works.

Releases are not signed, and the server does not verify what it downloads
beyond the TLS connection to the forge. Automatic updates therefore trust the
repository and its forge: whoever can publish there can run code with the
scopes the plugin already reaches, to the hosts it already reaches, on every
server that has it installed. A release needing more scopes or hosts is
still held. Pin a plugin to a tag or commit, or
turn the setting off, to install new code only when an admin chooses to.

A subscription is checked ahead of its day while the server refuses to
load an unpinned plugin installed from it because the plugin's `lyra`
requirement excludes the server, or because it declares `harmony.http`
without `hosts`, as after a server upgrade: once at
startup, without delaying it, or within minutes of a reload that refuses
such a plugin. The check is the daily one, so the setting, holds, and the
wait for nothing to be playing apply as they do there. Each such install
is checked early once; a check that fails, or that fails to update the
plugin, is tried again after five minutes, doubling up to a day.

Plugins without a repository source are local: bundled or hand-copied.
Repository installs, updates, and uninstalls never touch them. A plugin
whose source record cannot be read is reported as invalid; reinstalling
or uninstalling it repairs the record.

Removing a repository subscription keeps its installed plugins on disk.

## Managing Plugins

Plugins and repositories are managed from the server, which requires the
`manage_plugins` permission, and an admin's session to approve what leaves
a plugin at `high` risk. The HTTP API is described by the OpenAPI
document, which `cargo run -p lyra-docgen -- print openapi` prints. The
server keeps what each subscription offered at its last refresh, update
check, or daily check, and shows subscribed repositories and their
plugins from it without contacting the forge, judging each plugin's
status against the plugins installed at the time. Every repository can be
refreshed in one request, one at a time as the daily check does, which
stores what each offers and installs nothing. A release of a plugin
declaring `harmony.http` that was stored before releases listed hosts
cannot be read, and shows as unknown until its repository is refreshed. An
install names each plugin with the repository holding it, the release
commit and the `plugin.json` digest its preview showed, so the scopes
approved are the scopes granted: a plugin held elsewhere, or whose offered
release or its `plugin.json` has changed since, fails to install. The
digest covers `plugin.json` alone: a forge that serves other code for the
same commit and `plugin.json` still runs it, with the scopes approved.

Offered plugins, in previews and subscription listings, and installed
plugins with a repository source carry `official`: true when the plugin's
own code comes from the [official catalog](https://git.lyra.pub/lyra/lyra?forge=gitlab)'s
default branch and is held in that repository itself. Any explicit ref, even
the default branch's name, makes it false, as does an index entry pointing
at another repository, and it does not cover the plugin's dependencies. The
server computes it on read from the plugin's source, never from
`repository.json`, `plugin.json`, a plugin id or a name. For an installed
plugin it depends only on the source record, so removing or re-adding the
subscription doesn't change it.

Previews, and updates held for what they reach, describe what the
scopes reached let a plugin do, and which scopes, declared by the plugin
or its dependencies, each effect comes through: send data off the server, add endpoints or listen on the
network, sign users in and manage their sessions, read or change personal
data, either of the users it acts for or of every user, or change the
shared library. Each effect names its kind, the data it concerns by a
stable id such as `listening_history`, and whose data it reaches, and
carries a `description` in English generated from those, such as "Reads
every user's listening history". A risk level summarises them: `high` for
plugins that add endpoints, sign users in, or can send data off the server
and touch every user's personal data, `elevated` for plugins that can send
data off the server and touch personal or library data, and `standard`
otherwise. The risk lists the reasons that set its level, none at
`standard`, each named like an effect, with a `description` such as "Can
send every user's listening history off the server". A plugin's gain in a
hold or preview gives its risk both before and after. A narrow scope lists
the effects of its functions alone, so its module's scope doesn't carry
them. Descriptions are for display; clients act on the kinds, data ids and
levels. Where the plugin's author gave a scope a reason, that effect source
carries it as `author_reason`, the author's own unverified text from the
version the effect was worked out from. A preview omits it for a dependency
whose installed and offered versions don't give the same reason. The source
of an effect given by `harmony.http` also carries `hosts`, the hosts that
plugin lists, each tagged by `kind`: `host`, `subdomains`, `setting`, or
`any` for `*`; a dependency's are those of its installed and offered
versions together. An installed plugin from before hosts were listed
shows as `any`. A gain lists the `hosts` the plugin would newly reach in
the same form, an entry of kind `setting` also naming the `plugin` whose
setting it is. A hold for what a release reaches has the reason
`adds_reach`, whether it adds scopes, hosts or both. The effect's description does not name hosts, since
`harmony.net` gives the same effect unbounded by any list. Filtering or
sorting the catalog by a user's favorites, listens or ratings needs the
scope that gates that data. A preview counts a dependency both as installed and
as the repository offers it, since installing them together replaces the
installed one. A preview also lists installed plugins that depend on the
plugin, optionally or not, and what installing it would let them newly
reach.

From the command line:

```sh
lyra plugins add https://github.com/owner/repo
lyra plugins add https://github.com/owner/repo --ref v2
```

The CLI installs every plugin at the release offered now, prints each
one's version, scopes and HTTP hosts, and installs to disk only; the next server start
or a plugin reload loads the plugins.
