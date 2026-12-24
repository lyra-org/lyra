# API Conventions

These are the conventions REST endpoints follow: where a path goes, how requests and responses
are shaped, and how routes are composed. What an endpoint does, including its fields, limits,
permissions and errors, belongs in its OpenAPI description, not here.

## Caller-Private Resources Live Under `/api/me`

A REST path says whose data it touches:

- `/api/me/*` holds data private to the authenticated caller, which the API exposes to no
  other user.
- Top-level paths hold shared resources and cross-user admin views.

| Path | Kind |
|---|---|
| `/api/me`, `/api/me/api-keys`, `/api/me/plugins` | Caller's account and settings |
| `/api/me/favorites`, `/api/me/ratings`, `/api/me/bookmarks`, `/api/me/tags`, `/api/me/playbacks` | Caller-private collections |
| `/api/me/listens` | Caller-private views |
| `/api/me/connections` | Caller's open WebSocket connections |
| `/api/releases`, `/api/tracks`, `/api/playlists`, ... | Shared resources |
| `/api/mix` | Shared tracks picked for the caller |
| `/api/ratings` | Aggregates across users about shared resources |
| `/api/users`, `/api/listens` | Cross-user admin views |

### Choosing a Path

- If only the caller can ever see or change the data, put it under `/api/me`.
- If other users can see it, keep it top-level even when it has an owner. Playlists are
  top-level because they have an `owner_id`, can be public, and admins can delete them.
- A caller's data about a shared entity stays attached to that entity, such as personal
  lyrics under `/api/tracks/{id}/...`.
- Aggregates across users about shared entities, such as average ratings, are shared data
  and take a top-level path.
- Admin views across users take the top-level path. The caller's own view of the same data
  goes under `/api/me`, as with `/api/listens` and `/api/me/listens`.
- Auth actions on the caller's session, such as `/api/users/login` and
  `/api/users/logout`, stay with the rest of the auth routes.

### Caller State in Responses

A shared resource looks the same to every caller. The caller's state about it, such as
their rating or whether they favorited it, and aggregates such as average ratings come from
batch lookups by ID (`POST /api/me/ratings/check`, `POST /api/ratings/averages`), not from
fields on the resource. `inc` only includes related resources.

Browsing by the caller's state goes through the shared list endpoints, which filter and sort
by it, as in `GET /api/tracks?favorite=true&sort_by=favorited_at`. `/api/me` holds no second
list of the same entities.

### Routing

- Handlers stay in their domain module (`routes/favorites.rs`, `routes/playbacks/`, ...).
  The module exposes `me_<domain>_routes()` and `me_<domain>_openapi_routes()`.
- `routes/app.rs` composes `/api/me` from those routers, keeping the axum router and the
  OpenAPI router in sync.
- Each endpoint has one path. Moving an endpoint removes the old path rather than leaving
  an alias.

## Lists

A paged list endpoint takes `offset` and `limit` beside its filters and sort, and returns
`{ items, total, offset }`, as plugin queries do (`docs/plugin-api.md`):

- Every page is read from the data as it is at that request. The server keeps nothing between
  pages, so any page can be requested at any time, and a change between two requests can shift
  the items by as many as it added or removed.
- A catalog list and the plugin query for the same entities page through the same service call
  (`services::catalog::page`), so both order and count alike. The totals a list item carries, such
  as an artist's `track_count`, are the values its sort keys read (`services::catalog::counts`)
  under the list's filter, read for the page at once; an entity inside another resource carries
  none.
- An entity's open-ended related lists are filters on the list endpoints, not includes: an
  artist's tracks are `GET /api/tracks?artist_id=` and its releases `GET /api/releases?artist_id=`.
  On catalog entities (tracks, releases, artists, genres), `inc` adds only related items bounded per
  item, holding only what the caller can see; a new one reads them through the catalog lookups
  plugins use (`services::catalog::lookups`).
- A response references catalog entities it doesn't own by id, such as a playback queue's
  `track_ids`, rather than adding an `inc` for their details. Clients resolve them in batches
  through the `ids` filter of the entity's list endpoint, `GET /api/tracks?ids=`, which takes as
  many ids as a default page holds, so one request returns every match.
- Name order compares names first ignoring case, accents, apostrophes, and whether kana are
  hiragana, katakana or voiced, so `Édith` sorts among names starting with `e` and `バス` among
  names starting with `は`; names equal there keep a fixed order among themselves. Name ranges,
  such as a plugin query's `sort_name_prefix`, compare at that first level alone. An entity with
  a sort name, an artist's `sort_name` or a release's or track's `sort_title`, is ordered by it in
  place of its name. A library scan takes them from the files' sort tags, such as `ARTISTSORT`,
  each applying only to the name it sorts.

## Secrets in Responses

An endpoint that creates a secret, such as a token, is not a `GET`, and a `GET` that returns one
answers `Cache-Control: no-store`. Responses that clients may keep are compressed, so this also
keeps secrets out of compressed bodies, whose size would help someone watching the network guess
them (`routes/compression.rs`). It holds for plugin routes too.

## Previews

A preview is a POST to `<mutation path>/preview`. It takes the mutation's input, changes
nothing, and binds nothing: the mutation checks everything again when it runs. A value a
mutation compares against what the preview saw goes in the input as `expected`, which a preview
ignores. A mismatch is a 409 with a `code` and `current`, what a new preview would report in place
of `expected`. `POST /api/users/device-logins/approve/preview` is the exception to changing
nothing: a code it doesn't find counts against the caller's limit on guessing codes.

## Metadata Change Sets

Hand curation of metadata goes through one ordered set of operations, `POST /api/metadata/changes`
and its preview. A new curation operation joins the set rather than taking a mutation path of its
own. Work that can't join a transaction, such as a mapping change's background reingest, keeps its
own endpoint, as do covers, lyrics and track remaps.

## Discovery

While the `discovery.enabled` setting is on, the server announces itself over mDNS (DNS-SD) as
`_lyra._tcp.local.`, on interfaces with a private or link-local IPv4 address. The instance name
is `lyra-` and the first eight letters and digits of the server id, lowercased, and so is the host
label of the SRV and A records, which carry the port and the IPv4 addresses. A client displays the
TXT `name`, not the instance name. The TXT record holds:

| Key | Value |
|---|---|
| `id` | The server id, as `GET /api/server/public` returns it in `server_id`. |
| `name` | The server name, as `GET /api/server/public` returns it in `name`. |
| `tls` | `1` when the port serves HTTPS, `0` when it serves plain HTTP. |
| `url` | The `published_url` setting; absent when it isn't set or doesn't fit a TXT entry. |

A client treats an advert as a lead, not as proof:

1. With `tls=0`, it connects to `http://<address>:<port>`. With `tls=1`, it connects through
   `url`, as a certificate rarely covers a LAN address; without a `url`, it lists the server but
   has the user enter its address.
2. It calls `GET /api/server/public` there and keeps the server only if `server_id` equals the
   TXT `id`.
