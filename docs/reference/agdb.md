# agdb Pitfalls

What trips up code using agdb in Lyra. For the API, read the
[agdb documentation](https://agdb.agnesoft.com/docs) and the agdb source at the version in
`Cargo.lock`.

## Ids

- Nodes have positive ids, edges negative ones, in separate spaces: node `3` and edge `-3` can
  both exist.
- Ids of removed elements are reused, and converting a database from an older agdb format
  renumbers them. Never store a `DbId` (in values, keys, aliases or file names) or infer order or
  age from one; store public ids instead.
- A node's edges are listed newest first.

## Queries

- A bare `search()` returns elements without values; use `select().search()` (or
  `select().elements::<T>().search()`) to read them.
- Searches return nodes and edges alike; add `where_().node()` or `where_().edge()`.
- `order_by` sorts after the full search; it does not short-circuit.
- A search filtered by edge key still scans the node's edges in the search direction.
  An unbounded collection of edges can slow unrelated queries in that direction.
- `select().search()` doesn't fail on missing keys; filter with conditions.
- Keys and values are type-strict: `"1"` is not `1`. `bool` is stored as `u64`.
- Derived `DbType`s omit `Option` fields that are `None`, and inserting an element only sets the
  keys it has. Clearing an optional field needs its key removed
  (`replace_element`).

## Aliases and indexes

- Aliases are for nodes. Inserting aliases for search ids needs exactly one alias per result.
  Selecting the aliases of explicit ids errors if one has none.
- Index lookups are exact matches on key and value. `insert().index(key)` errors if the index
  exists.
- Opening a database creates any index in `bootstrap::CORE_INDEXES` it lacks, filled from the
  stored values, so adding an index needs no migration step.
- A Lyra root alias exists only for a collection something enumerates in full. Collections that
  grow with the catalog are reached through `lyra_db::roots`.

## Transactions

- In Lyra, `lyra_db::DbAsync` runs every read and write: `read(|db| ...)` on a snapshot of the last
  commit, `write(|db| ...).await` as one `transaction_mut` after the writes queued before it.
  Closures cannot await, and nothing reaches the database outside them.
- A write commits only when its closure returns `Ok`. An `Err` or a panic rolls back everything it
  wrote, so a state that must persist alongside an error is returned as `Ok` and turned into the
  error after the write.
- After a failed `exec_mut`, every later query in the same transaction fails and so does the
  commit. Never tolerate a failed write and carry on; check before writing.
- Readers see a write only once it commits: notify others (events, sockets, plugins, journals)
  after the write returns. Bookkeeping later writers must find with the write runs while still
  holding the `Writer` (`db.writer().await`) that wrote it; the next write waits until it drops.
- Ids and values read in one transaction may be stale in the next. Read again inside the write
  whatever decides what it writes.
- A write holds agdb's writer lock until it returns. Long runs write in chunks, one write per
  chunk.
- The first write through a `DbWrite` (from `write`) counts a change of the catalog in the
  database stamp, which keys the catalog index. `write_outside_catalog` hands out an
  `OutsideCatalogWrite`, which counts nothing and can only call the lyra-db functions that take
  `OutsideCatalogMut` (playbacks, track sessions, listens, favorites, ratings, bookmarks, tags,
  playlists, lyrics, sessions, API keys, passwords, settings, datastores, plugin repositories, sync
  runs, cover discards and display covers). A lyra-db function writes the catalog through
  `DbAccessMut`; one that only writes outside it takes `OutsideCatalogMut` and writes with the
  crate's `exec_outside`. Accounts, roles and library access count as catalog writes, although the
  index keeps no viewer's access.
- A database is poisoned when restoring it after a failed transaction fails; queries then fail
  with `Poisoned`, and Lyra stops the server so it restarts against a reopened database.

## Storage

- The write-ahead log is `.{name}` beside the database file.
- `SyncMode::None` (agdb's default) survives process crashes but may lose recent commits, or
  corrupt the file on filesystems that reorder writes, after an OS crash or power loss. `Commit`
  syncs the write-ahead log protocol; `Strict` also keeps every commit through an OS crash. Lyra
  takes the mode from `db.sync_mode` in `config.json` (`none` by default).
- agdb compacts nothing on its own; Lyra runs `optimize_storage()` on every open of a file. It
  rebuilds the file into `{name}.rebuild`, needs the free space of a full copy, and blocks writes
  while it runs. A failed rebuild can leave the open database on the rebuild file, so it fails the
  open.
- Opening a file in an older agdb format converts it for good. Lyra first copies the file and its
  write-ahead log beside them as `<name>.before-<version>`.
