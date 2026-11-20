// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! A library's directory may no longer hold another library's, and what lies under a library's
//! root is that library's alone. Where one stored `path_key` lies under another, the outer library
//! hands what it held under the inner one's roots to the deepest library holding each path:
//!
//! - An entry the inner library has at the same path is the inner one's from then on. Each outer
//!   track playing it folds into the inner track playing the same part, which keeps its id and
//!   gains what users attached to the outer one, a user's own on the inner track staying where
//!   they have one on both; listen totals add up. An outer track with no such inner track plays
//!   the inner entries instead, under the identity the inner library's reads give them.
//! - An entry the inner library lacks moves into its tree, keeping its id and so its tracks'.
//!
//! No outer track plays an entry under an inner root afterwards, so no sync of the outer library
//! finds one missing. Every library holding a file a track plays holds the track's release, and
//! the outer library keeps a release only while it holds one of its tracks. Only stored paths are
//! compared, component by component; nothing is read from the disk.
//!
//! The artists a removed track or its layers referenced become candidates for collection. A
//! release whose every track folded away is left without tracks.

use std::{
    collections::{
        BTreeSet,
        HashMap,
        HashSet,
    },
    path::{
        Path,
        PathBuf,
    },
};

use agdb::{
    CountComparison,
    DbAnyTransactionMut,
    DbElement,
    DbId,
    DbKeyValue,
    DbValue,
    QueryBuilder,
    QueryId,
};

type Db<'a, 'b> = &'a mut DbAnyTransactionMut<'b>;

/// The keys marking the edges users attach to a track that the inner track keeps its own of.
const USER_EDGE_MARKERS: [&str; 4] = [
    "favorite_kind",
    "rating_value",
    "bookmark_position_ms",
    "tag_edge",
];

/// The nodes whose edges to a track move to the inner one as they are.
const MOVED_REFERENCES: [&str; 3] = ["Listen", "Playlist", "PlaybackSession"];

pub(super) fn run(t: &mut DbAnyTransactionMut<'_>) -> anyhow::Result<()> {
    let mut libraries = libraries(t)?;
    libraries.sort_by_key(|library| library.key.components().count());
    let mut shared = Shared {
        artists: HashSet::new(),
        queues: Queues::read(t)?,
        releases: HashMap::new(),
    };
    for outer in &libraries {
        let inners = libraries
            .iter()
            .filter(|inner| inner.key != outer.key && inner.key.starts_with(&outer.key))
            .map(|inner| Inner::read(t, inner))
            .collect::<anyhow::Result<Vec<_>>>()?;
        if inners.is_empty() {
            continue;
        }
        let mut pass = Pass {
            outer,
            inners,
            outer_dirs: HashMap::new(),
            replaced: HashMap::new(),
            moved: Vec::new(),
            emptied: Vec::new(),
            left_cue_tracks: Vec::new(),
            shared: &mut shared,
        };
        pass.place_entries(t)?;
        pass.settle_tracks(t)?;
        pass.clean_up(t)?;
    }
    mark_artists(t, shared.artists)
}

/// What every pass reads and keeps up to date.
struct Shared {
    /// The artists a removed track or layer referenced.
    artists: HashSet<DbId>,
    queues: Queues,
    /// The releases each library read so far holds.
    releases: HashMap<DbId, HashSet<DbId>>,
}

impl Shared {
    /// Has `library` hold `release`.
    fn hold(&mut self, t: Db<'_, '_>, library: DbId, release: DbId) -> anyhow::Result<()> {
        let held = match self.releases.entry(library) {
            std::collections::hash_map::Entry::Occupied(held) => held.into_mut(),
            std::collections::hash_map::Entry::Vacant(vacant) => {
                vacant.insert(kinds_from(t, library, "Release")?.into_iter().collect())
            }
        };
        if held.insert(release) {
            insert_edge(t, library, release, vec![("owned", 1).into()])?;
        }
        Ok(())
    }
}

/// The saved queues, by the public ids of the tracks they hold.
struct Queues(HashMap<String, BTreeSet<DbId>>);

impl Queues {
    fn read(t: Db<'_, '_>) -> anyhow::Result<Self> {
        let mut by_track: HashMap<String, BTreeSet<DbId>> = HashMap::new();
        let records = t.exec(
            QueryBuilder::select()
                .values(["queue_track_ids"])
                .search()
                .from("playbacks")
                .where_()
                .distance(CountComparison::Equal(2))
                .and()
                .keys(["queue_track_ids"])
                .query(),
        )?;
        for record in records.elements {
            if let Some(DbValue::VecString(ids)) = value(&record.values, "queue_track_ids") {
                for id in ids {
                    by_track.entry(id.clone()).or_default().insert(record.id);
                }
            }
        }
        Ok(Self(by_track))
    }

    /// Puts the track `to` in `from`'s place in every saved queue, as a new revision.
    fn swap(&mut self, t: Db<'_, '_>, from: &str, to: &str) -> anyhow::Result<()> {
        let Some(records) = self.0.remove(from) else {
            return Ok(());
        };
        for record in records {
            let values = values(t, record)?;
            let (Some(DbValue::VecString(ids)), Some(revision)) = (
                value(&values, "queue_track_ids").cloned(),
                number(&values, "queue_revision"),
            ) else {
                continue;
            };
            let ids = ids
                .into_iter()
                .map(|id| if id == from { to.to_string() } else { id })
                .collect::<Vec<_>>();
            t.exec_mut(
                QueryBuilder::insert()
                    .values_uniform([
                        ("queue_track_ids", ids).into(),
                        ("queue_revision", revision.saturating_add(1)).into(),
                    ])
                    .ids(record)
                    .query(),
            )?;
            self.0.entry(to.to_string()).or_default().insert(record);
        }
        Ok(())
    }
}

// Reading the graph.

fn kinds_from(t: Db<'_, '_>, from: impl Into<QueryId>, kind: &str) -> anyhow::Result<Vec<DbId>> {
    Ok(t.exec(
        QueryBuilder::search()
            .from(from)
            .where_()
            .distance(CountComparison::Equal(2))
            .and()
            .key("db_element_id")
            .value(kind)
            .query(),
    )?
    .ids())
}

fn kinds_to(t: Db<'_, '_>, to: DbId, kind: &str) -> anyhow::Result<Vec<DbId>> {
    Ok(t.exec(
        QueryBuilder::search()
            .to(to)
            .where_()
            .distance(CountComparison::Equal(2))
            .and()
            .key("db_element_id")
            .value(kind)
            .query(),
    )?
    .ids())
}

fn edges_to(t: Db<'_, '_>, to: DbId) -> anyhow::Result<Vec<DbElement>> {
    Ok(t.exec(
        QueryBuilder::select()
            .search()
            .to(to)
            .where_()
            .edge()
            .and()
            .distance(CountComparison::Equal(1))
            .query(),
    )?
    .elements
    .into_iter()
    .filter(|edge| edge.to == to)
    .collect())
}

fn edges_from(t: Db<'_, '_>, from: DbId) -> anyhow::Result<Vec<DbElement>> {
    Ok(t.exec(
        QueryBuilder::select()
            .search()
            .from(from)
            .where_()
            .edge()
            .and()
            .distance(CountComparison::Equal(1))
            .query(),
    )?
    .elements
    .into_iter()
    .filter(|edge| edge.from == from)
    .collect())
}

/// The element's values, none for one removed meanwhile.
fn values(t: Db<'_, '_>, id: DbId) -> anyhow::Result<Vec<DbKeyValue>> {
    Ok(match t.exec(QueryBuilder::select().ids(id).query()) {
        Ok(mut found) => found
            .elements
            .pop()
            .map(|element| element.values)
            .unwrap_or_default(),
        Err(_) => Vec::new(),
    })
}

fn value<'a>(values: &'a [DbKeyValue], key: &str) -> Option<&'a DbValue> {
    values
        .iter()
        .find(|kv| matches!(&kv.key, DbValue::String(k) if k == key))
        .map(|kv| &kv.value)
}

fn string(values: &[DbKeyValue], key: &str) -> Option<String> {
    match value(values, key)? {
        DbValue::String(value) => Some(value.clone()),
        _ => None,
    }
}

fn number(values: &[DbKeyValue], key: &str) -> Option<u64> {
    match value(values, key)? {
        DbValue::U64(value) => Some(*value),
        _ => None,
    }
}

fn kind_of(t: Db<'_, '_>, id: DbId) -> anyhow::Result<Option<String>> {
    Ok(string(&values(t, id)?, "db_element_id"))
}

// Writing it.

fn remove(t: Db<'_, '_>, ids: &[DbId]) -> anyhow::Result<()> {
    if !ids.is_empty() {
        t.exec_mut(QueryBuilder::remove().ids(ids).query())?;
    }
    Ok(())
}

fn insert_edge(t: Db<'_, '_>, from: DbId, to: DbId, values: Vec<DbKeyValue>) -> anyhow::Result<()> {
    if values.is_empty() {
        t.exec_mut(QueryBuilder::insert().edges().from(from).to(to).query())?;
    } else {
        t.exec_mut(
            QueryBuilder::insert()
                .edges()
                .from(from)
                .to(to)
                .values(vec![values])
                .query(),
        )?;
    }
    Ok(())
}

/// Moves `edge` to end at `to`, with its values.
fn retarget_edge(t: Db<'_, '_>, edge: DbElement, to: DbId) -> anyhow::Result<()> {
    remove(t, &[edge.id])?;
    insert_edge(t, edge.from, to, edge.values)
}

fn edges_between(t: Db<'_, '_>, from: DbId, to: DbId) -> anyhow::Result<Vec<DbId>> {
    Ok(edges_from(t, from)?
        .into_iter()
        .filter(|edge| edge.to == to)
        .map(|edge| edge.id)
        .collect())
}

fn ensure_owned_edge(t: Db<'_, '_>, from: DbId, to: DbId) -> anyhow::Result<()> {
    if edges_between(t, from, to)?.is_empty() {
        insert_edge(t, from, to, vec![("owned", 1).into()])?;
    }
    Ok(())
}

// Libraries and their entries.

/// A library's root: its node, the path its entries start from, and its stored `path_key`.
struct Library {
    db_id: DbId,
    path: PathBuf,
    key: PathBuf,
}

impl Library {
    /// `path`, an entry's path under this root, as it lies under the root's `path_key`.
    fn keyed(&self, path: &Path) -> Option<PathBuf> {
        Some(self.key.join(path.strip_prefix(&self.path).ok()?))
    }
}

fn libraries(t: Db<'_, '_>) -> anyhow::Result<Vec<Library>> {
    let mut libraries = Vec::new();
    for db_id in kinds_from(t, "libraries", "Library")? {
        let values = values(t, db_id)?;
        let (Some(path), Some(key)) = (string(&values, "path"), string(&values, "path_key")) else {
            anyhow::bail!("library {} has no path or path_key", db_id.0);
        };
        libraries.push(Library {
            db_id,
            path: path.into(),
            key: key.into(),
        });
    }
    Ok(libraries)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    File,
    Dir,
}

#[derive(Clone)]
struct Entry {
    db_id: DbId,
    path: PathBuf,
    kind: Kind,
}

fn entry(t: Db<'_, '_>, db_id: DbId) -> anyhow::Result<Option<Entry>> {
    let values = values(t, db_id)?;
    if string(&values, "db_element_id").as_deref() != Some("Entry") {
        return Ok(None);
    }
    let (Some(path), Some(kind)) = (string(&values, "full_path"), string(&values, "kind")) else {
        anyhow::bail!("entry {} has no full_path or kind", db_id.0);
    };
    let kind = match kind.as_str() {
        "file" => Kind::File,
        "dir" => Kind::Dir,
        other => anyhow::bail!("entry {} has kind '{other}'", db_id.0),
    };
    Ok(Some(Entry {
        db_id,
        path: path.into(),
        kind,
    }))
}

/// The entries directly under `parent`, a library or a directory entry.
fn children(t: Db<'_, '_>, parent: DbId) -> anyhow::Result<Vec<Entry>> {
    let mut children = Vec::new();
    for id in kinds_from(t, parent, "Entry")? {
        children.extend(entry(t, id)?);
    }
    Ok(children)
}

/// The library's whole tree of entries.
fn tree(t: Db<'_, '_>, library: DbId) -> anyhow::Result<Vec<Entry>> {
    let mut entries = Vec::new();
    let mut parents = vec![library];
    while let Some(parent) = parents.pop() {
        for child in children(t, parent)? {
            if child.kind == Kind::Dir {
                parents.push(child.db_id);
            }
            entries.push(child);
        }
    }
    Ok(entries)
}

/// The library or directory entry holding `entry`.
fn parent_of(t: Db<'_, '_>, entry: DbId) -> anyhow::Result<Option<DbId>> {
    if let Some(dir) = kinds_to(t, entry, "Entry")?.into_iter().next() {
        return Ok(Some(dir));
    }
    Ok(kinds_to(t, entry, "Library")?.into_iter().next())
}

/// The library whose tree holds `entry`.
fn library_of(t: Db<'_, '_>, entry: DbId) -> anyhow::Result<Option<DbId>> {
    let mut current = entry;
    for _ in 0..4096 {
        if let Some(library) = kinds_to(t, current, "Library")?.into_iter().next() {
            return Ok(Some(library));
        }
        match kinds_to(t, current, "Entry")?.into_iter().next() {
            Some(parent) => current = parent,
            None => return Ok(None),
        }
    }
    Ok(None)
}

/// Moves `entry` under `parent`, out of whatever held it.
fn reparent(t: Db<'_, '_>, entry: DbId, parent: DbId) -> anyhow::Result<()> {
    if let Some(old) = parent_of(t, entry)? {
        if old == parent {
            return Ok(());
        }
        let edges = edges_between(t, old, entry)?;
        remove(t, &edges)?;
    }
    insert_edge(t, parent, entry, vec![("owned", 1).into()])
}

fn set_path(t: Db<'_, '_>, entry: DbId, path: &Path) -> anyhow::Result<()> {
    t.exec_mut(
        QueryBuilder::insert()
            .values_uniform([("full_path", path.to_string_lossy().as_ref()).into()])
            .ids(entry)
            .query(),
    )?;
    Ok(())
}

// Track sources.

/// The track sources playing `entry`, and, for a cue sheet, those of its segments.
fn depending_on(t: Db<'_, '_>, entry: DbId) -> anyhow::Result<Vec<DbId>> {
    let mut sources = kinds_to(t, entry, "TrackSource")?;
    for sheet in kinds_to(t, entry, "CueSheet")? {
        for cue_track in kinds_from(t, sheet, "CueTrack")? {
            sources.extend(kinds_to(t, cue_track, "TrackSource")?);
        }
    }
    sources.sort_unstable();
    sources.dedup();
    Ok(sources)
}

/// The cue sheet a cue track belongs to, and the cue sheet's entry.
fn sheet_of(t: Db<'_, '_>, cue_track: DbId) -> anyhow::Result<Option<(DbId, DbId)>> {
    for sheet in kinds_to(t, cue_track, "CueSheet")? {
        if let Some(entry) = kinds_from(t, sheet, "Entry")?.into_iter().next() {
            return Ok(Some((sheet, entry)));
        }
    }
    Ok(None)
}

/// The entries `source` plays from: its audio file, and its segment's cue sheet, if any.
fn depended(t: Db<'_, '_>, source: DbId) -> anyhow::Result<HashSet<DbId>> {
    let mut entries = kinds_from(t, source, "Entry")?
        .into_iter()
        .collect::<HashSet<_>>();
    for cue_track in kinds_from(t, source, "CueTrack")? {
        entries.extend(sheet_of(t, cue_track)?.map(|(_, entry)| entry));
    }
    Ok(entries)
}

/// What part of its files a source plays.
fn part(t: Db<'_, '_>, source: DbId) -> anyhow::Result<(Option<String>, Option<u64>, Option<u64>)> {
    let values = values(t, source)?;
    Ok((
        string(&values, "source_kind"),
        number(&values, "start_ms"),
        number(&values, "end_ms"),
    ))
}

fn public_id(t: Db<'_, '_>, id: DbId) -> anyhow::Result<String> {
    string(&values(t, id)?, "id").ok_or_else(|| anyhow::anyhow!("node {} has no public id", id.0))
}

/// The identity a read of the files `source` plays gives it: by its cue sheet's entry and track
/// number for a cue segment, else by its audio entry.
fn identity_of(t: Db<'_, '_>, audio: DbId, cue: Option<(DbId, u64)>) -> anyhow::Result<String> {
    Ok(match cue {
        Some((cue_entry, track_no)) => {
            format!("cue:{}:track:{track_no}", public_id(t, cue_entry)?)
        }
        None => format!("entry:{}:embedded", public_id(t, audio)?),
    })
}

struct Inner<'a> {
    root: &'a Library,
    /// The inner library's entries by path.
    entries: HashMap<PathBuf, Entry>,
}

impl<'a> Inner<'a> {
    fn read(t: Db<'_, '_>, root: &'a Library) -> anyhow::Result<Self> {
        let entries = tree(t, root.db_id)?
            .into_iter()
            .map(|entry| (entry.path.clone(), entry))
            .collect();
        Ok(Self { root, entries })
    }
}

/// Where an outer entry lands in an inner library.
enum Counterpart {
    /// The inner library's root, held by the library node.
    Root,
    Entry(DbId, Kind),
    Nothing,
}

/// What becomes of one source of an outer track.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Fate {
    /// It plays nothing under an inner root, and stays as it is.
    Kept,
    /// An inner track plays the same part; the source goes.
    Dropped,
    /// The track plays the same part from the inner entries already; the source goes.
    Redundant,
    /// It plays inner entries from now on.
    Repointed,
}

/// What becomes of an outer track playing an entry the inner library has.
struct Plan {
    track: DbId,
    /// The inner track it folds into, if any.
    survivor: Option<DbId>,
    sources: Vec<(DbId, Fate)>,
}

/// Handing what one outer library holds under inner roots to the inner libraries.
struct Pass<'a, 'b> {
    outer: &'a Library,
    inners: Vec<Inner<'a>>,
    /// The outer library's directories still in its tree, by path.
    outer_dirs: HashMap<PathBuf, DbId>,
    /// The outer entries an inner library has at their path, with the inner entry.
    replaced: HashMap<DbId, DbId>,
    /// The entries moved into an inner library.
    moved: Vec<DbId>,
    /// The outer directories under inner roots, to remove once nothing is left in them.
    emptied: Vec<Entry>,
    /// The cue tracks sources left, to remove when no source plays them any more.
    left_cue_tracks: Vec<DbId>,
    shared: &'b mut Shared,
}

impl Pass<'_, '_> {
    /// The deepest inner library whose `path_key` holds `keyed`, by its place in `inners`.
    fn inner_holding(&self, keyed: &Path) -> Option<usize> {
        self.inners
            .iter()
            .enumerate()
            .filter(|(_, inner)| keyed.starts_with(&inner.root.key))
            .max_by_key(|(_, inner)| inner.root.key.components().count())
            .map(|(index, _)| index)
    }

    /// The inner library's path for `keyed`, an outer path under its `path_key`.
    fn mapped(&self, inner: usize, keyed: &Path) -> Option<PathBuf> {
        let root = self.inners[inner].root;
        Some(root.path.join(keyed.strip_prefix(&root.key).ok()?))
    }

    fn counterpart(&self, inner: usize, mapped: &Path) -> Counterpart {
        let inner = &self.inners[inner];
        if mapped == inner.root.path {
            return Counterpart::Root;
        }
        match inner.entries.get(mapped) {
            Some(entry) => Counterpart::Entry(entry.db_id, entry.kind),
            None => Counterpart::Nothing,
        }
    }

    /// Decides where each outer entry belongs by its own path, shallowest first: one under an
    /// inner root moves into the deepest library holding it or is replaced by the entry that
    /// library has there, and one under none stays with the outer library.
    fn place_entries(&mut self, t: Db<'_, '_>) -> anyhow::Result<()> {
        let mut entries = tree(t, self.outer.db_id)?;
        entries.sort_by_key(|entry| entry.path.components().count());
        for entry in &entries {
            if entry.kind == Kind::Dir {
                self.outer_dirs.insert(entry.path.clone(), entry.db_id);
            }
        }
        for entry in entries {
            let destination = self
                .outer
                .keyed(&entry.path)
                .and_then(|keyed| Some((self.inner_holding(&keyed)?, keyed)));
            let Some((inner, keyed)) = destination else {
                self.keep_in_outer(t, &entry)?;
                continue;
            };
            let Some(mapped) = self.mapped(inner, &keyed) else {
                continue;
            };
            match (entry.kind, self.counterpart(inner, &mapped)) {
                (Kind::Dir, Counterpart::Root | Counterpart::Entry(..)) => {
                    self.emptied.push(entry);
                }
                (Kind::File, Counterpart::Entry(file, Kind::File)) => {
                    self.replaced.insert(entry.db_id, file);
                }
                (_, Counterpart::Nothing) => self.move_in(t, inner, entry, &mapped)?,
                // A file the inner library holds as a folder stays where it is; the outer
                // library's next sync finds it gone.
                (Kind::File, Counterpart::Root | Counterpart::Entry(_, Kind::Dir)) => {}
            }
        }
        Ok(())
    }

    /// Keeps `entry` in the outer library's tree, under the deepest outer directory holding it,
    /// should a directory moved into an inner library have taken it along.
    fn keep_in_outer(&mut self, t: Db<'_, '_>, entry: &Entry) -> anyhow::Result<()> {
        let home = entry
            .path
            .ancestors()
            .skip(1)
            .find_map(|ancestor| self.outer_dirs.get(ancestor).copied())
            .unwrap_or(self.outer.db_id);
        reparent(t, entry.db_id, home)
    }

    /// Moves the outer entry into the inner library, at `mapped`, with what lies under it until
    /// each of those is placed by its own path in turn.
    fn move_in(
        &mut self,
        t: Db<'_, '_>,
        inner: usize,
        entry: Entry,
        mapped: &Path,
    ) -> anyhow::Result<()> {
        let Some(parent_path) = mapped.parent() else {
            return Ok(());
        };
        let parent = match self.counterpart(inner, parent_path) {
            Counterpart::Root => self.inners[inner].root.db_id,
            Counterpart::Entry(dir, Kind::Dir) => dir,
            _ => return Ok(()),
        };
        reparent(t, entry.db_id, parent)?;
        if mapped != entry.path {
            set_path(t, entry.db_id, mapped)?;
        }
        self.outer_dirs.remove(&entry.path);
        self.moved.push(entry.db_id);
        self.inners[inner].entries.insert(
            mapped.to_path_buf(),
            Entry {
                path: mapped.to_path_buf(),
                ..entry
            },
        );
        Ok(())
    }

    /// Decides the fate of every outer track playing a replaced entry from all its sources, then
    /// carries the chains over and folds or repoints the tracks.
    fn settle_tracks(&mut self, t: Db<'_, '_>) -> anyhow::Result<()> {
        let mut tracks = BTreeSet::new();
        for &outer in self.replaced.keys() {
            for source in depending_on(t, outer)? {
                tracks.extend(kinds_to(t, source, "Track")?);
            }
        }
        let mut claimed = HashMap::new();
        let mut plans = Vec::new();
        for &track in &tracks {
            plans.push(self.plan(t, track, &mut claimed)?);
        }
        settle_survivors(&mut plans);
        let survivors = plans
            .iter()
            .filter_map(|plan| Some((plan.track, plan.survivor?)))
            .collect::<HashMap<_, _>>();
        carry_chains(t, &survivors)?;
        for plan in plans {
            self.execute(t, plan)?;
        }
        Ok(())
    }

    /// The entries `source` would play once the replaced ones give way to their inner entries.
    fn mapped_dependencies(&self, t: Db<'_, '_>, source: DbId) -> anyhow::Result<HashSet<DbId>> {
        Ok(depended(t, source)?
            .into_iter()
            .map(|entry| self.replaced.get(&entry).copied().unwrap_or(entry))
            .collect())
    }

    /// The plan for `track`. A source with no inner counterpart plays the inner entries under
    /// the identity their reads give it, unless a source holds that identity already, or one
    /// planned before is to: it plays the same part then, and the track folds into that one's.
    fn plan(
        &self,
        t: Db<'_, '_>,
        track: DbId,
        claimed: &mut HashMap<String, DbId>,
    ) -> anyhow::Result<Plan> {
        let mut sources = Vec::new();
        let mut matched = Vec::new();
        for source in kinds_from(t, track, "TrackSource")? {
            let dependencies = depended(t, source)?;
            if dependencies
                .iter()
                .all(|entry| !self.replaced.contains_key(entry))
            {
                sources.push((source, Fate::Kept));
                continue;
            }
            let mapped = self.mapped_dependencies(t, source)?;
            let wanted = part(t, source)?;
            let mut found = None;
            'entries: for &entry in &mapped {
                for candidate in depending_on(t, entry)? {
                    if candidate == source {
                        continue;
                    }
                    let Some(owner) = kinds_to(t, candidate, "Track")?.into_iter().next() else {
                        continue;
                    };
                    if part(t, candidate)? == wanted && depended(t, candidate)? == mapped {
                        found = Some(owner);
                        break 'entries;
                    }
                }
            }
            if found.is_none()
                && let Some(identity) = self.future_identity(t, source)?
            {
                found = match claimed.get(&identity) {
                    Some(&holder) => Some(holder),
                    None => holder_of(t, &identity, source)?,
                };
                if found.is_none() {
                    claimed.insert(identity, track);
                }
            }
            match found {
                Some(owner) if owner == track => sources.push((source, Fate::Redundant)),
                Some(owner) => {
                    let primary =
                        value(&values(t, source)?, "is_primary") == Some(&DbValue::from(true));
                    matched.push((primary, owner));
                    sources.push((source, Fate::Dropped));
                }
                None => sources.push((source, Fate::Repointed)),
            }
        }
        let survivor = matched
            .iter()
            .find(|(primary, _)| *primary)
            .or_else(|| matched.iter().min_by_key(|(_, owner)| owner.0))
            .map(|&(_, owner)| owner);
        Ok(Plan {
            track,
            survivor,
            sources,
        })
    }

    /// The identity `source` takes once it plays the inner entries in place of the replaced ones.
    fn future_identity(&self, t: Db<'_, '_>, source: DbId) -> anyhow::Result<Option<String>> {
        let mapped = |entry: DbId| self.replaced.get(&entry).copied().unwrap_or(entry);
        let Some(audio) = kinds_from(t, source, "Entry")?.into_iter().next() else {
            return Ok(None);
        };
        let mut cue = None;
        for cue_track in kinds_from(t, source, "CueTrack")? {
            let track_no = number(&values(t, cue_track)?, "track_no").unwrap_or_default();
            if let Some((_, cue_entry)) = sheet_of(t, cue_track)? {
                cue = Some((mapped(cue_entry), track_no));
            }
        }
        identity_of(t, mapped(audio), cue).map(Some)
    }

    fn execute(&mut self, t: Db<'_, '_>, plan: Plan) -> anyhow::Result<()> {
        let Plan {
            track,
            survivor,
            sources,
        } = plan;
        for (source, fate) in sources {
            match fate {
                Fate::Dropped | Fate::Redundant => {
                    self.left_cue_tracks
                        .extend(kinds_from(t, source, "CueTrack")?);
                    remove(t, &[source])?;
                    continue;
                }
                Fate::Repointed => self.repoint(t, source)?,
                Fate::Kept => {}
            }
            if let Some(survivor) = survivor {
                let edges = edges_between(t, track, source)?;
                remove(t, &edges)?;
                insert_edge(t, survivor, source, Vec::new())?;
                t.exec_mut(
                    QueryBuilder::insert()
                        .values_uniform([("is_primary", false).into()])
                        .ids(source)
                        .query(),
                )?;
            }
        }
        if let Some(survivor) = survivor {
            fold_track(t, track, survivor, &mut self.shared.queues)?;
            remove_track(t, track, &mut self.shared.artists)?;
        }
        Ok(())
    }

    /// Has `source` play the inner entries in place of the replaced ones, its cue segment going
    /// with it to the inner cue sheet, under the identity an inner read gives it.
    fn repoint(&mut self, t: Db<'_, '_>, source: DbId) -> anyhow::Result<()> {
        for audio in kinds_from(t, source, "Entry")? {
            if let Some(&inner) = self.replaced.get(&audio) {
                let edges = edges_between(t, source, audio)?;
                remove(t, &edges)?;
                insert_edge(t, source, inner, Vec::new())?;
            }
        }
        let audio = kinds_from(t, source, "Entry")?.into_iter().next();
        let mut cue = None;
        for cue_track in kinds_from(t, source, "CueTrack")? {
            let track_no = number(&values(t, cue_track)?, "track_no").unwrap_or_default();
            let Some((sheet, cue_entry)) = sheet_of(t, cue_track)? else {
                continue;
            };
            let Some(&inner_cue) = self.replaced.get(&cue_entry) else {
                self.repoint_cue_audio(t, cue_track)?;
                cue = Some((cue_entry, track_no));
                continue;
            };
            let inner_sheet = kinds_to(t, inner_cue, "CueSheet")?.into_iter().next();
            let inner_cue_track = match inner_sheet {
                Some(inner_sheet) => {
                    let mut found = None;
                    for candidate in kinds_from(t, inner_sheet, "CueTrack")? {
                        if number(&values(t, candidate)?, "track_no") == Some(track_no) {
                            found = Some(candidate);
                        }
                    }
                    found
                }
                None => None,
            };
            let inner_cue_public = public_id(t, inner_cue)?;
            match (inner_sheet, inner_cue_track) {
                (_, Some(inner_cue_track)) => {
                    let edges = edges_between(t, source, cue_track)?;
                    remove(t, &edges)?;
                    insert_edge(t, source, inner_cue_track, Vec::new())?;
                    self.left_cue_tracks.push(cue_track);
                }
                (Some(inner_sheet), None) => {
                    let edges = edges_between(t, sheet, cue_track)?;
                    remove(t, &edges)?;
                    insert_edge(t, inner_sheet, cue_track, Vec::new())?;
                    set_identity(
                        t,
                        cue_track,
                        &format!("cue_entry:{inner_cue_public}#track:{track_no}"),
                    )?;
                    self.repoint_cue_audio(t, cue_track)?;
                }
                (None, None) => {
                    let edges = edges_between(t, sheet, cue_entry)?;
                    remove(t, &edges)?;
                    insert_edge(t, sheet, inner_cue, Vec::new())?;
                    set_identity(t, sheet, &format!("cue_entry:{inner_cue_public}"))?;
                    for sibling in kinds_from(t, sheet, "CueTrack")? {
                        let number = number(&values(t, sibling)?, "track_no").unwrap_or_default();
                        set_identity(
                            t,
                            sibling,
                            &format!("cue_entry:{inner_cue_public}#track:{number}"),
                        )?;
                        self.repoint_cue_audio(t, sibling)?;
                    }
                }
            }
            cue = Some((inner_cue, track_no));
        }
        if let Some(audio) = audio {
            let identity = identity_of(t, audio, cue)?;
            set_identity(t, source, &identity)?;
        }
        Ok(())
    }

    /// Has the cue track point at the inner audio entry in place of a replaced one.
    fn repoint_cue_audio(&self, t: Db<'_, '_>, cue_track: DbId) -> anyhow::Result<()> {
        for audio in kinds_from(t, cue_track, "Entry")? {
            if let Some(&inner) = self.replaced.get(&audio) {
                let edges = edges_between(t, cue_track, audio)?;
                remove(t, &edges)?;
                insert_edge(t, cue_track, inner, Vec::new())?;
            }
        }
        Ok(())
    }

    /// Removes the replaced entries nothing plays any more, the outer directories left empty,
    /// and the cue records no source plays, then links the releases of the tracks whose files
    /// changed hands to every library holding them, has the next sync read those files again, and
    /// drops the outer library's releases it no longer holds a track of.
    fn clean_up(&mut self, t: Db<'_, '_>) -> anyhow::Result<()> {
        let mut affected = BTreeSet::new();
        for (&outer, &inner) in &self.replaced.clone() {
            for source in depending_on(t, inner)? {
                affected.extend(kinds_to(t, source, "Track")?);
            }
            if depending_on(t, outer)?.is_empty() {
                remove_file(t, outer)?;
            }
        }
        for &moved in &self.moved {
            for source in depending_on(t, moved)? {
                affected.extend(kinds_to(t, source, "Track")?);
            }
        }
        remove_unplayed_cue_tracks(t, std::mem::take(&mut self.left_cue_tracks))?;
        let mut emptied = std::mem::take(&mut self.emptied);
        emptied.sort_by_key(|dir| std::cmp::Reverse(dir.path.components().count()));
        for dir in emptied {
            if kinds_from(t, dir.db_id, "Entry")?.is_empty() {
                remove(t, &[dir.db_id])?;
            }
        }
        let mut touched = self.moved.iter().copied().collect::<HashSet<_>>();
        for &track in &affected {
            for source in kinds_from(t, track, "TrackSource")? {
                touched.extend(depended(t, source)?);
            }
            link_releases(t, track, self.shared)?;
        }
        unsync(t, touched)?;
        drop_releases_not_held(t, self.outer.db_id)?;
        self.shared.releases.remove(&self.outer.db_id);
        Ok(())
    }
}

/// The track of a source other than `except` holding `identity`.
fn holder_of(t: Db<'_, '_>, identity: &str, except: DbId) -> anyhow::Result<Option<DbId>> {
    let holders = t
        .exec(
            QueryBuilder::search()
                .index("identity")
                .value(identity)
                .query(),
        )?
        .ids();
    for holder in holders {
        if holder != except && kind_of(t, holder)?.as_deref() == Some("TrackSource") {
            return Ok(kinds_to(t, holder, "Track")?.into_iter().next());
        }
    }
    Ok(None)
}

/// Has each plan fold into the track its survivor ends up in, past survivors that fold in turn.
/// Of tracks that would fold into each other, the earliest stored stays and keeps its sources.
fn settle_survivors(plans: &mut [Plan]) {
    let direct = plans
        .iter()
        .filter_map(|plan| Some((plan.track, plan.survivor?)))
        .collect::<HashMap<_, _>>();
    let settled = |track: DbId| -> Option<DbId> {
        let mut walked = vec![track];
        let mut current = track;
        while let Some(&next) = direct.get(&current) {
            if let Some(start) = walked.iter().position(|&seen| seen == next) {
                let keeper = walked[start..].iter().min_by_key(|id| id.0).copied()?;
                return (keeper != track).then_some(keeper);
            }
            walked.push(next);
            current = next;
        }
        (current != track).then_some(current)
    };
    for plan in plans.iter_mut() {
        plan.survivor = settled(plan.track);
        if plan.survivor.is_none() {
            for (_, fate) in &mut plan.sources {
                if *fate == Fate::Dropped {
                    *fate = Fate::Repointed;
                }
            }
        }
    }
}

/// Has the next sync read the files `entries` again, so the tracks playing them take their
/// metadata anew.
fn unsync(t: Db<'_, '_>, entries: HashSet<DbId>) -> anyhow::Result<()> {
    let entries = entries.into_iter().collect::<Vec<_>>();
    if !entries.is_empty() {
        t.exec_mut(
            QueryBuilder::remove()
                .values(["synced_at_ms"])
                .ids(entries)
                .query(),
        )?;
    }
    Ok(())
}

fn set_identity(t: Db<'_, '_>, id: DbId, identity: &str) -> anyhow::Result<()> {
    t.exec_mut(
        QueryBuilder::insert()
            .values_uniform([("identity", identity).into()])
            .ids(id)
            .query(),
    )?;
    Ok(())
}

// Chains.

/// Carries each chain holding a track that folds into another over to the tracks they fold
/// into, at the same places, when the chain's rules allow it: every track on one release, no two
/// the same, none chained elsewhere. A chain they don't allow goes with the folded track.
fn carry_chains(t: Db<'_, '_>, survivors: &HashMap<DbId, DbId>) -> anyhow::Result<()> {
    let mut chains = BTreeSet::new();
    for &track in survivors.keys() {
        chains.extend(kinds_to(t, track, "Chain")?);
    }
    for chain in chains {
        let mut members = edges_from(t, chain)?
            .into_iter()
            .filter_map(|edge| Some((number(&edge.values, "chain_position")?, edge)))
            .collect::<Vec<_>>();
        members.sort_by_key(|(position, _)| *position);
        let mapped = members
            .iter()
            .map(|(_, edge)| survivors.get(&edge.to).copied().unwrap_or(edge.to))
            .collect::<Vec<_>>();
        if mapped.iter().collect::<HashSet<_>>().len() != mapped.len() {
            continue;
        }
        let mut chained_elsewhere = false;
        for (&track, (_, edge)) in mapped.iter().zip(&members) {
            if track != edge.to
                && kinds_to(t, track, "Chain")?
                    .iter()
                    .any(|other| *other != chain)
            {
                chained_elsewhere = true;
            }
        }
        if chained_elsewhere {
            continue;
        }
        let mut releases: Option<BTreeSet<DbId>> = None;
        for &track in &mapped {
            let holding = kinds_to(t, track, "Release")?
                .into_iter()
                .collect::<BTreeSet<_>>();
            releases = Some(match releases {
                Some(common) => common.intersection(&holding).copied().collect(),
                None => holding,
            });
        }
        let releases = releases.unwrap_or_default();
        let current = kinds_to(t, chain, "Release")?.into_iter().next();
        let Some(release) = current
            .filter(|release| releases.contains(release))
            .or_else(|| releases.iter().next().copied())
        else {
            continue;
        };
        for ((_, edge), &track) in members.into_iter().zip(&mapped) {
            if edge.to != track {
                retarget_edge(t, edge, track)?;
            }
        }
        if current != Some(release) {
            if let Some(current) = current {
                let edges = edges_between(t, current, chain)?;
                remove(t, &edges)?;
            }
            ensure_owned_edge(t, release, chain)?;
        }
    }
    Ok(())
}

// Folding a track into another.

/// Moves what users attached to `absorbed` onto `survivor`, which keeps its own where both have
/// one.
fn fold_track(
    t: Db<'_, '_>,
    absorbed: DbId,
    survivor: DbId,
    queues: &mut Queues,
) -> anyhow::Result<()> {
    for marker in USER_EDGE_MARKERS {
        move_user_edges(t, absorbed, survivor, marker)?;
    }
    add_listen_totals(t, absorbed, survivor)?;
    for edge in edges_to(t, absorbed)? {
        if let Some(kind) = kind_of(t, edge.from)?
            && MOVED_REFERENCES.contains(&kind.as_str())
        {
            retarget_edge(t, edge, survivor)?;
        }
    }
    move_lyrics(t, absorbed, survivor)?;
    let (from, to) = (public_id(t, absorbed)?, public_id(t, survivor)?);
    queues.swap(t, &from, &to)?;
    merge_manual_layer(t, absorbed, survivor)?;
    merge_external_ids(t, absorbed, survivor)
}

/// The edges marked by `marker` reaching `absorbed` move to `survivor`, but for those from a
/// node with one so marked reaching `survivor` already.
fn move_user_edges(
    t: Db<'_, '_>,
    absorbed: DbId,
    survivor: DbId,
    marker: &str,
) -> anyhow::Result<()> {
    let kept = edges_to(t, survivor)?
        .into_iter()
        .filter(|edge| value(&edge.values, marker).is_some())
        .map(|edge| edge.from)
        .collect::<HashSet<_>>();
    for edge in edges_to(t, absorbed)? {
        if value(&edge.values, marker).is_some() && !kept.contains(&edge.from) {
            retarget_edge(t, edge, survivor)?;
        }
    }
    Ok(())
}

/// Each user's listen total of `absorbed` adds to theirs of `survivor`, the later last play
/// kept.
fn add_listen_totals(t: Db<'_, '_>, absorbed: DbId, survivor: DbId) -> anyhow::Result<()> {
    let total = |edge: &DbElement| {
        Some((
            number(&edge.values, "listen_count")?,
            number(&edge.values, "last_played_at_ms")?,
        ))
    };
    let kept = edges_to(t, survivor)?
        .into_iter()
        .filter_map(|edge| Some((edge.from, (edge.id, total(&edge)?))))
        .collect::<HashMap<_, _>>();
    for edge in edges_to(t, absorbed)? {
        let Some((count, last)) = total(&edge) else {
            continue;
        };
        match kept.get(&edge.from) {
            Some(&(kept_edge, (kept_count, kept_last))) => {
                t.exec_mut(
                    QueryBuilder::insert()
                        .values_uniform([
                            ("listen_count", kept_count.saturating_add(count)).into(),
                            ("last_played_at_ms", kept_last.max(last)).into(),
                        ])
                        .ids(kept_edge)
                        .query(),
                )?;
                remove(t, &[edge.id])?;
            }
            None => retarget_edge(t, edge, survivor)?,
        }
    }
    Ok(())
}

#[derive(Hash, PartialEq, Eq)]
enum LyricsSlot {
    Provider(String),
    Shared,
    Personal(DbId),
}

fn lyrics_slot(t: Db<'_, '_>, lyrics: DbId) -> anyhow::Result<Option<LyricsSlot>> {
    let values = values(t, lyrics)?;
    Ok(match string(&values, "kind").as_deref() {
        Some("provider") => string(&values, "provider_id").map(LyricsSlot::Provider),
        Some("shared") => Some(LyricsSlot::Shared),
        Some("personal") => edges_to(t, lyrics)?
            .into_iter()
            .find(|edge| value(&edge.values, "lyrics_owner").is_some())
            .map(|edge| LyricsSlot::Personal(edge.from)),
        _ => None,
    })
}

/// Moves the lyrics of `absorbed` to `survivor` for the slots it has none of.
fn move_lyrics(t: Db<'_, '_>, absorbed: DbId, survivor: DbId) -> anyhow::Result<()> {
    let mut taken = HashSet::new();
    for lyrics in kinds_from(t, survivor, "Lyrics")? {
        taken.extend(lyrics_slot(t, lyrics)?);
    }
    for lyrics in kinds_from(t, absorbed, "Lyrics")? {
        let Some(slot) = lyrics_slot(t, lyrics)? else {
            continue;
        };
        if taken.insert(slot) {
            let edges = edges_between(t, absorbed, lyrics)?;
            remove(t, &edges)?;
            insert_edge(t, survivor, lyrics, Vec::new())?;
        }
    }
    Ok(())
}

/// The track's layer from `source_id`, if any.
fn layer_of(t: Db<'_, '_>, track: DbId, source_id: &str) -> anyhow::Result<Option<DbId>> {
    for layer in kinds_from(t, track, "TrackLayer")? {
        if string(&values(t, layer)?, "source_id").as_deref() == Some(source_id) {
            return Ok(Some(layer));
        }
    }
    Ok(None)
}

fn names(values: &[DbKeyValue], key: &str) -> Vec<String> {
    match value(values, key) {
        Some(DbValue::VecString(names)) => names.clone(),
        _ => Vec::new(),
    }
}

/// Gives `survivor` the manual edits of `absorbed` it has none of, field by field and credit
/// role by credit role. A field supplied with no value is a clear, and carries over as one.
fn merge_manual_layer(t: Db<'_, '_>, absorbed: DbId, survivor: DbId) -> anyhow::Result<()> {
    let Some(from) = layer_of(t, absorbed, "manual")? else {
        return Ok(());
    };
    let Some(to) = layer_of(t, survivor, "manual")? else {
        let edges = edges_between(t, absorbed, from)?;
        remove(t, &edges)?;
        insert_edge(t, survivor, from, Vec::new())?;
        return Ok(());
    };
    let (from_values, to_values) = (values(t, from)?, values(t, to)?);
    let mut supplied = names(&to_values, "supplied");
    let supplied_before = supplied.len();
    let mut filled = Vec::new();
    for field in names(&from_values, "supplied") {
        if supplied.contains(&field) {
            continue;
        }
        if let Some(stored) = value(&from_values, &field) {
            filled.push(DbKeyValue::from((field.as_str(), stored.clone())));
        }
        supplied.push(field);
    }
    let mut credits = names(&to_values, "supplied_credits");
    let mut credited = false;
    for credit_type in names(&from_values, "supplied_credits") {
        if credits.contains(&credit_type) {
            continue;
        }
        for edge in edges_to(t, from)? {
            if string(&edge.values, "credit_type").as_deref() == Some(credit_type.as_str()) {
                retarget_edge(t, edge, to)?;
            }
        }
        credits.push(credit_type);
        credited = true;
    }
    if supplied.len() == supplied_before && !credited {
        return Ok(());
    }
    let updated = number(&to_values, "updated_at_ms")
        .unwrap_or_default()
        .max(number(&from_values, "updated_at_ms").unwrap_or_default());
    filled.push(("supplied", supplied).into());
    filled.push(("supplied_credits", credits).into());
    filled.push(("updated_at_ms", updated).into());
    t.exec_mut(
        QueryBuilder::insert()
            .values_uniform(filled)
            .ids(to)
            .query(),
    )?;
    Ok(())
}

/// One ID type's values, as a merge weighs them: the value a provider resolved, and the one a
/// user set over it. Blank values say nothing.
#[derive(Clone, Default, PartialEq, Eq)]
struct IdValues {
    resolved: Option<String>,
    manual: Option<String>,
}

impl IdValues {
    fn of(values: &[DbKeyValue]) -> Self {
        let present = |key: &str| {
            string(values, key)
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
        };
        match string(values, "source").as_deref() {
            Some("user") => Self {
                resolved: present("resolved_value"),
                manual: present("id_value"),
            },
            _ => Self {
                resolved: present("id_value"),
                manual: None,
            },
        }
    }

    fn effective(&self) -> Option<&str> {
        self.manual.as_deref().or(self.resolved.as_deref())
    }
}

fn id_type(values: &[DbKeyValue]) -> Option<(String, String)> {
    string(values, "provider_id").zip(string(values, "id_type"))
}

/// Merges the external ids of `absorbed` into `survivor`'s: a type it has none of moves over
/// whole, and one it has keeps its values, a manual one over a resolved one, with `absorbed`'s
/// filling what it lacks. Every value either was found by that no longer leads, and every alias
/// of `absorbed`, becomes an alias of `survivor`, so that each still finds the track.
fn merge_external_ids(t: Db<'_, '_>, absorbed: DbId, survivor: DbId) -> anyhow::Result<()> {
    let mut held = HashMap::new();
    for id in kinds_from(t, survivor, "ExternalId")? {
        if let Some(typed) = id_type(&values(t, id)?) {
            held.insert(typed, id);
        }
    }
    let mut aliases = HashSet::new();
    for alias in kinds_from(t, survivor, "ExternalIdAlias")? {
        let values = values(t, alias)?;
        if let (Some(typed), Some(value)) = (id_type(&values), string(&values, "id_value")) {
            aliases.insert((typed, value));
        }
    }
    let mut leftover = Vec::new();
    for id in kinds_from(t, absorbed, "ExternalId")? {
        let from_values = values(t, id)?;
        let Some(typed) = id_type(&from_values) else {
            continue;
        };
        let Some(&kept) = held.get(&typed) else {
            let edges = edges_between(t, absorbed, id)?;
            remove(t, &edges)?;
            insert_edge(t, survivor, id, Vec::new())?;
            held.insert(typed, id);
            continue;
        };
        let incoming = IdValues::of(&from_values);
        let current = IdValues::of(&values(t, kept)?);
        let merged = IdValues {
            resolved: current.resolved.clone().or(incoming.resolved.clone()),
            manual: current.manual.clone().or(incoming.manual.clone()),
        };
        if merged != current {
            match &merged.manual {
                Some(manual) => {
                    let mut written = vec![
                        DbKeyValue::from(("id_value", manual.as_str())),
                        ("source", "user").into(),
                    ];
                    if let Some(resolved) = &merged.resolved {
                        written.push(("resolved_value", resolved.as_str()).into());
                    }
                    t.exec_mut(
                        QueryBuilder::insert()
                            .values_uniform(written)
                            .ids(kept)
                            .query(),
                    )?;
                }
                None => {
                    if let Some(resolved) = &merged.resolved {
                        t.exec_mut(
                            QueryBuilder::insert()
                                .values_uniform([
                                    ("id_value", resolved.as_str()).into(),
                                    ("source", "plugin").into(),
                                ])
                                .ids(kept)
                                .query(),
                        )?;
                    }
                }
            }
        }
        // The value each was found by stays one an alias finds when it no longer leads.
        for value in [current.effective(), incoming.effective()]
            .into_iter()
            .flatten()
        {
            if Some(value) != merged.effective() {
                leftover.push((typed.clone(), value.to_string()));
            }
        }
    }
    for alias in kinds_from(t, absorbed, "ExternalIdAlias")? {
        let values = values(t, alias)?;
        if let (Some(typed), Some(value)) = (id_type(&values), string(&values, "id_value")) {
            leftover.push((typed, value));
        }
    }
    for ((provider_id, id_type), value) in leftover {
        let typed = (provider_id, id_type);
        let effective = match held.get(&typed) {
            Some(&kept) => IdValues::of(&values(t, kept)?)
                .effective()
                .map(str::to_string),
            None => None,
        };
        if effective.as_deref() == Some(value.as_str())
            || !aliases.insert((typed.clone(), value.clone()))
        {
            continue;
        }
        let (provider_id, id_type) = typed;
        let alias = t
            .exec_mut(
                QueryBuilder::insert()
                    .nodes()
                    .values([vec![
                        DbKeyValue::from(("db_element_id", "ExternalIdAlias")),
                        ("provider_id", provider_id.as_str()).into(),
                        ("id_type", id_type.as_str()).into(),
                        ("id_value", value.as_str()).into(),
                    ]])
                    .query(),
            )?
            .ids()[0];
        insert_edge(t, survivor, alias, Vec::new())?;
    }
    Ok(())
}

// Removing.

/// Removes `track` with what is its alone: its layers, custom fields, external ids, lyrics,
/// chains and sources, and the cue tracks and cue sheets left without a source. The artists it
/// and its layers referenced join `artists`.
fn remove_track(t: Db<'_, '_>, track: DbId, artists: &mut HashSet<DbId>) -> anyhow::Result<()> {
    let mut owned = Vec::new();
    for layer in kinds_from(t, track, "TrackLayer")? {
        artists.extend(kinds_to(t, layer, "Artist")?);
        owned.push(layer);
    }
    for kind in ["ProviderCustomFields", "ExternalId", "ExternalIdAlias"] {
        owned.extend(kinds_from(t, track, kind)?);
    }
    for lyrics in kinds_from(t, track, "Lyrics")? {
        for line in kinds_from(t, lyrics, "LyricLine")? {
            owned.extend(kinds_from(t, line, "LyricWord")?);
            owned.push(line);
        }
        owned.push(lyrics);
    }
    owned.extend(kinds_to(t, track, "Chain")?);
    artists.extend(kinds_from(t, track, "Artist")?);
    let sources = kinds_from(t, track, "TrackSource")?;
    let mut cue_tracks = Vec::new();
    for &source in &sources {
        cue_tracks.extend(kinds_from(t, source, "CueTrack")?);
    }
    owned.extend(sources);
    owned.sort_unstable();
    owned.dedup();
    remove(t, &owned)?;
    remove(t, &[track])?;
    remove_unplayed_cue_tracks(t, cue_tracks)
}

/// Has every library holding a file `track` plays hold the track's releases.
fn link_releases(t: Db<'_, '_>, track: DbId, shared: &mut Shared) -> anyhow::Result<()> {
    let releases = kinds_to(t, track, "Release")?;
    let mut libraries = HashSet::new();
    for source in kinds_from(t, track, "TrackSource")? {
        for entry in depended(t, source)? {
            libraries.extend(library_of(t, entry)?);
        }
    }
    for library in libraries {
        for &release in &releases {
            shared.hold(t, library, release)?;
        }
    }
    Ok(())
}

/// Removes the cue tracks no source plays any more, and the cue sheets left without one.
fn remove_unplayed_cue_tracks(t: Db<'_, '_>, mut cue_tracks: Vec<DbId>) -> anyhow::Result<()> {
    cue_tracks.sort_unstable();
    cue_tracks.dedup();
    let mut sheets = Vec::new();
    let mut unplayed = Vec::new();
    for cue_track in cue_tracks {
        if kind_of(t, cue_track)?.as_deref() == Some("CueTrack")
            && kinds_to(t, cue_track, "TrackSource")?.is_empty()
        {
            sheets.extend(kinds_to(t, cue_track, "CueSheet")?);
            unplayed.push(cue_track);
        }
    }
    remove(t, &unplayed)?;
    sheets.sort_unstable();
    sheets.dedup();
    let mut empty = Vec::new();
    for sheet in sheets {
        if kinds_from(t, sheet, "CueTrack")?.is_empty() {
            empty.push(sheet);
        }
    }
    remove(t, &empty)
}

/// Removes the file entry with the sources still playing it and its cue sheets, and the cue
/// tracks of other sheets left unplayed.
fn remove_file(t: Db<'_, '_>, file: DbId) -> anyhow::Result<()> {
    let sources = depending_on(t, file)?;
    let mut cue_tracks = Vec::new();
    for &source in &sources {
        cue_tracks.extend(kinds_from(t, source, "CueTrack")?);
    }
    let mut owned = sources;
    for sheet in kinds_to(t, file, "CueSheet")? {
        owned.extend(kinds_from(t, sheet, "CueTrack")?);
        owned.push(sheet);
    }
    owned.sort_unstable();
    owned.dedup();
    remove(t, &owned)?;
    remove(t, &[file])?;
    cue_tracks.retain(|cue_track| !owned.contains(cue_track));
    remove_unplayed_cue_tracks(t, cue_tracks)
}

/// Unlinks the releases of which `library` no longer holds a track.
fn drop_releases_not_held(t: Db<'_, '_>, library: DbId) -> anyhow::Result<()> {
    let entries = tree(t, library)?
        .into_iter()
        .map(|entry| entry.db_id)
        .collect::<HashSet<_>>();
    for release in kinds_from(t, library, "Release")? {
        let mut held = false;
        'tracks: for track in kinds_from(t, release, "Track")? {
            for source in kinds_from(t, track, "TrackSource")? {
                if !depended(t, source)?.is_disjoint(&entries) {
                    held = true;
                    break 'tracks;
                }
            }
        }
        if !held {
            let edges = edges_between(t, library, release)?;
            remove(t, &edges)?;
        }
    }
    Ok(())
}

/// Makes the artists still stored candidates for collection, once each, and marks whether a
/// credit still reaches each.
fn mark_artists(t: Db<'_, '_>, artists: HashSet<DbId>) -> anyhow::Result<()> {
    if artists.is_empty() {
        return Ok(());
    }
    let root = t
        .exec(QueryBuilder::select().ids("artist_candidates").query())?
        .elements
        .first()
        .map(|root| root.id)
        .ok_or_else(|| anyhow::anyhow!("the artist_candidates root is missing"))?;
    for artist in artists {
        if kind_of(t, artist)?.as_deref() != Some("Artist") {
            continue;
        }
        let edges = edges_to(t, artist)?;
        if !edges.iter().any(|edge| edge.from == root) {
            insert_edge(t, root, artist, Vec::new())?;
        }
        let credited = edges
            .iter()
            .any(|edge| string(&edge.values, "db_element_id").as_deref() == Some("Credit"));
        t.exec_mut(
            QueryBuilder::insert()
                .values_uniform([("credited", credited).into()])
                .ids(artist)
                .query(),
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashSet,
        path::PathBuf,
    };

    use agdb::{
        DbAny,
        DbId,
        DbKeyValue,
        QueryBuilder,
    };

    use crate::{
        MetadataField,
        external_ids::IdSource,
        favorites::FavoriteKind,
        graph::{
            inbound_neighbor_ids,
            neighbor_ids,
        },
        lookup::find_id_by_db_id,
        metadata::layers::FieldValue,
        test_db::{
            insert_user,
            new_test_db,
        },
    };

    /// A `kind` node with `values` and a public id, a member of `root` when given.
    fn node(
        db: &mut DbAny,
        kind: &str,
        mut values: Vec<DbKeyValue>,
        root: Option<&str>,
    ) -> anyhow::Result<DbId> {
        values.push(("db_element_id", kind).into());
        values.push(("id", crate::nanoid()).into());
        let id = db
            .exec_mut(QueryBuilder::insert().nodes().values([values]).query())?
            .ids()[0];
        if let Some(root) = root {
            db.exec_mut(QueryBuilder::insert().edges().from(root).to(id).query())?;
        }
        Ok(id)
    }

    fn edge(db: &mut DbAny, from: DbId, to: DbId, values: Vec<DbKeyValue>) -> anyhow::Result<()> {
        if values.is_empty() {
            db.exec_mut(QueryBuilder::insert().edges().from(from).to(to).query())?;
        } else {
            db.exec_mut(
                QueryBuilder::insert()
                    .edges()
                    .from(from)
                    .to(to)
                    .values([values])
                    .query(),
            )?;
        }
        Ok(())
    }

    fn owned(db: &mut DbAny, from: DbId, to: DbId) -> anyhow::Result<()> {
        edge(db, from, to, vec![("owned", 1).into()])
    }

    fn public_id(db: &DbAny, id: DbId) -> anyhow::Result<String> {
        Ok(find_id_by_db_id(db, id)?.expect("public id"))
    }

    fn library(db: &mut DbAny, name: &str, path: &str, key: &str) -> anyhow::Result<DbId> {
        node(
            db,
            "Library",
            vec![
                ("name", name).into(),
                ("name_key", name.to_lowercase()).into(),
                ("path", path).into(),
                ("path_key", key).into(),
            ],
            Some("libraries"),
        )
    }

    fn entry(db: &mut DbAny, parent: DbId, path: &str, kind: &str) -> anyhow::Result<DbId> {
        let mut values: Vec<DbKeyValue> = vec![
            ("full_path", path).into(),
            ("kind", kind).into(),
            ("name", path.rsplit('/').next().unwrap_or(path)).into(),
            ("size", 1_u64).into(),
            ("file_modified_at_ms", 1_u64).into(),
            ("file_created_at_ms", 1_u64).into(),
        ];
        if kind == "file" {
            let file_kind = if path.ends_with(".cue") {
                "cue"
            } else {
                "audio"
            };
            values.push(("file_kind", file_kind).into());
            values.push(("synced_at_ms", 1_u64).into());
        }
        let id = node(db, "Entry", values, None)?;
        owned(db, parent, id)?;
        Ok(id)
    }

    fn release(db: &mut DbAny, title: &str) -> anyhow::Result<DbId> {
        node(
            db,
            "Release",
            vec![("release_title", title).into()],
            Some("releases"),
        )
    }

    fn track(db: &mut DbAny, release: DbId, title: &str) -> anyhow::Result<DbId> {
        let track = node(
            db,
            "Track",
            vec![("track_title", title).into()],
            Some("tracks"),
        )?;
        owned(db, release, track)?;
        Ok(track)
    }

    fn source(
        db: &mut DbAny,
        track: DbId,
        audio: DbId,
        values: Vec<DbKeyValue>,
    ) -> anyhow::Result<DbId> {
        let source = node(db, "TrackSource", values, None)?;
        edge(db, track, source, Vec::new())?;
        edge(db, source, audio, Vec::new())?;
        Ok(source)
    }

    /// A track of `release` playing the whole file `audio`, as a scan stores one.
    fn track_on(db: &mut DbAny, release: DbId, audio: DbId, title: &str) -> anyhow::Result<DbId> {
        let track = track(db, release, title)?;
        let identity = format!("entry:{}:embedded", public_id(db, audio)?);
        source(
            db,
            track,
            audio,
            vec![
                ("source_kind", "embedded_tags").into(),
                ("identity", identity).into(),
                ("is_primary", true).into(),
            ],
        )?;
        Ok(track)
    }

    /// The cue sheet stored for the cue file `cue`.
    fn cue_sheet(db: &mut DbAny, cue: DbId) -> anyhow::Result<DbId> {
        let identity = format!("cue_entry:{}", public_id(db, cue)?);
        let sheet = node(
            db,
            "CueSheet",
            vec![
                ("source_hash", "hash").into(),
                ("identity", identity).into(),
            ],
            Some("cue_sheets"),
        )?;
        edge(db, sheet, cue, Vec::new())?;
        Ok(sheet)
    }

    /// A track of `release` playing segment `number` of `sheet`, the sheet of `cue`, from `audio`.
    fn cue_track_on(
        db: &mut DbAny,
        release: DbId,
        (sheet, cue): (DbId, DbId),
        (number, end_ms): (u32, u64),
        audio: DbId,
    ) -> anyhow::Result<DbId> {
        let cue_public = public_id(db, cue)?;
        let cue_track = node(
            db,
            "CueTrack",
            vec![
                ("track_no", number).into(),
                ("index01_frames", 0_u32).into(),
                ("identity", format!("cue_entry:{cue_public}#track:{number}")).into(),
            ],
            Some("cue_tracks"),
        )?;
        edge(db, sheet, cue_track, Vec::new())?;
        edge(db, cue_track, audio, Vec::new())?;
        let track = track(db, release, &format!("Segment {number}"))?;
        let source = source(
            db,
            track,
            audio,
            vec![
                ("source_kind", "cue").into(),
                ("identity", format!("cue:{cue_public}:track:{number}")).into(),
                ("is_primary", true).into(),
                ("start_ms", 0_u64).into(),
                ("end_ms", end_ms).into(),
            ],
        )?;
        edge(db, source, cue_track, Vec::new())?;
        Ok(track)
    }

    fn rate(db: &mut DbAny, user: DbId, track: DbId, value: u64) -> anyhow::Result<()> {
        edge(
            db,
            user,
            track,
            vec![
                ("rating_value", value).into(),
                ("rating_created_at_ms", 1_i64).into(),
                ("rating_updated_at_ms", 1_i64).into(),
            ],
        )
    }

    fn favorite(db: &mut DbAny, user: DbId, track: DbId) -> anyhow::Result<()> {
        edge(
            db,
            user,
            track,
            vec![
                ("favorite_kind", "track").into(),
                ("first_favorited_at_ms", 1_i64).into(),
                ("last_refreshed_at_ms", 1_i64).into(),
            ],
        )
    }

    /// A listen of the track, the user's first of it, counted in their totals node.
    fn listen(db: &mut DbAny, user: DbId, track: DbId, at: u64) -> anyhow::Result<DbId> {
        let listen = node(
            db,
            "Listen",
            vec![
                ("play_id", crate::nanoid()).into(),
                ("started_at_ms", at).into(),
                ("played_ms", 180_000_u64).into(),
                ("created_at_ms", at).into(),
            ],
            None,
        )?;
        edge(db, listen, track, Vec::new())?;
        edge(db, listen, user, Vec::new())?;
        let totals = match neighbor_ids(db, user, "ListenTotals")?.first() {
            Some(&totals) => totals,
            None => {
                let totals = db
                    .exec_mut(
                        QueryBuilder::insert()
                            .nodes()
                            .values([[("db_element_id", "ListenTotals").into()]])
                            .query(),
                    )?
                    .ids()[0];
                edge(db, user, totals, Vec::new())?;
                totals
            }
        };
        edge(
            db,
            totals,
            track,
            vec![
                ("listen_count", 1_u64).into(),
                ("last_played_at_ms", at).into(),
            ],
        )?;
        Ok(listen)
    }

    /// The track's manual layer with `fields`, and a credit of `artist` in each of `credits`.
    fn manual_layer(
        db: &mut DbAny,
        track: DbId,
        fields: Vec<(&str, Option<DbKeyValue>)>,
        credits: &[(&str, DbId)],
        updated_at_ms: u64,
    ) -> anyhow::Result<DbId> {
        let supplied = fields
            .iter()
            .map(|(name, _)| name.to_string())
            .collect::<Vec<_>>();
        let supplied_credits = credits
            .iter()
            .map(|(credit_type, _)| credit_type.to_string())
            .collect::<Vec<_>>();
        let mut values = vec![
            DbKeyValue::from(("db_element_id", "TrackLayer")),
            ("source_id", "manual").into(),
            ("updated_at_ms", updated_at_ms).into(),
            ("supplied", supplied).into(),
            ("supplied_credits", supplied_credits).into(),
        ];
        values.extend(fields.into_iter().filter_map(|(_, value)| value));
        let layer = db
            .exec_mut(QueryBuilder::insert().nodes().values([values]).query())?
            .ids()[0];
        edge(db, track, layer, Vec::new())?;
        for (order, &(credit_type, artist)) in credits.iter().enumerate() {
            edge(
                db,
                artist,
                layer,
                vec![
                    ("db_element_id", "LayerCredit").into(),
                    ("credit_type", credit_type).into(),
                    ("artist_order", order as u64).into(),
                ],
            )?;
        }
        Ok(layer)
    }

    fn external_id(
        db: &mut DbAny,
        owner: DbId,
        id_type: &str,
        values: Vec<DbKeyValue>,
    ) -> anyhow::Result<()> {
        let mut values = values;
        values.push(("db_element_id", "ExternalId").into());
        values.push(("provider_id", "example").into());
        values.push(("id_type", id_type).into());
        let id = db
            .exec_mut(QueryBuilder::insert().nodes().values([values]).query())?
            .ids()[0];
        edge(db, owner, id, Vec::new())
    }

    fn paths(db: &DbAny, library: DbId) -> anyhow::Result<Vec<(String, PathBuf)>> {
        let mut paths = crate::entries::load_existing(db, library)?
            .into_iter()
            .map(|entry| (entry.id, entry.full_path))
            .collect::<Vec<_>>();
        paths.sort();
        Ok(paths)
    }

    fn source_identities(db: &DbAny, track: DbId) -> anyhow::Result<Vec<String>> {
        let mut identities = Vec::new();
        for source in neighbor_ids(db, track, "TrackSource")? {
            let source = crate::track_sources::get_by_id(db, source)?.expect("source");
            identities.push(source.identity);
        }
        identities.sort();
        Ok(identities)
    }

    /// An outer library at `/m` holding `/m/inner`, a legacy inner library there, and a release
    /// both hold a track of.
    struct Overlap {
        db: DbAny,
        outer: DbId,
        inner: DbId,
        shared: DbId,
        outer_dir: DbId,
    }

    fn overlap(inner_path: &str) -> anyhow::Result<Overlap> {
        let mut db = new_test_db()?;
        let outer = library(&mut db, "Outer", "/m", "/m")?;
        let inner = library(&mut db, "Inner", inner_path, "/m/inner")?;
        let shared = release(&mut db, "Shared")?;
        for library in [outer, inner] {
            owned(&mut db, library, shared)?;
        }
        let outer_dir = entry(&mut db, outer, "/m/inner", "dir")?;
        Ok(Overlap {
            db,
            outer,
            inner,
            shared,
            outer_dir,
        })
    }

    #[test]
    fn a_file_both_hold_folds_the_outer_track_into_the_inner_one() -> anyhow::Result<()> {
        let Overlap {
            mut db,
            outer,
            inner,
            shared,
            outer_dir,
        } = overlap("/m/inner")?;
        let outer_file = entry(&mut db, outer_dir, "/m/inner/a.flac", "file")?;
        let inner_file = entry(&mut db, inner, "/m/inner/a.flac", "file")?;
        let absorbed = track_on(&mut db, shared, outer_file, "A (outer)")?;
        let survivor = track_on(&mut db, shared, inner_file, "A (inner)")?;
        let survivor_id = public_id(&db, survivor)?;
        let (both, outer_only) = (
            insert_user(&mut db, "both")?,
            insert_user(&mut db, "outer")?,
        );
        rate(&mut db, both, absorbed, 5)?;
        rate(&mut db, both, survivor, 3)?;
        rate(&mut db, outer_only, absorbed, 4)?;
        favorite(&mut db, outer_only, absorbed)?;
        listen(&mut db, outer_only, absorbed, 7_000)?;
        listen(&mut db, both, absorbed, 9_000)?;
        listen(&mut db, both, survivor, 2_000)?;

        db.transaction_mut(super::run)?;

        assert!(crate::tracks::get_by_id(&db, absorbed)?.is_none());
        assert_eq!(public_id(&db, survivor)?, survivor_id);
        let rating = |user| -> anyhow::Result<Option<u8>> {
            Ok(crate::ratings::get(&db, user, survivor)?.map(|edge| edge.value.get()))
        };
        assert_eq!(rating(both)?, Some(3), "the inner track's own rating stays");
        assert_eq!(rating(outer_only)?, Some(4));
        assert_eq!(
            crate::favorites::list_ids(&db, outer_only, FavoriteKind::Track)?,
            vec![survivor]
        );
        let total = |user| crate::listens::total(&db, user, survivor);
        assert_eq!(
            total(outer_only)?.map(|total| (total.count, total.last_played_at_ms)),
            Some((1, 7_000))
        );
        assert_eq!(
            total(both)?.map(|total| (total.count, total.last_played_at_ms)),
            Some((2, 9_000))
        );
        assert!(crate::entries::get_by_id(&db, outer_file)?.is_none());
        assert!(crate::entries::get_by_id(&db, outer_dir)?.is_none());
        assert!(paths(&db, outer)?.is_empty());
        assert_eq!(
            crate::tracks::get_by_entry(&db, inner_file)?
                .into_iter()
                .map(|track| track.id)
                .collect::<Vec<_>>(),
            vec![survivor_id]
        );
        Ok(())
    }

    #[test]
    fn manual_edits_merge_field_by_field_with_the_inner_ones_winning() -> anyhow::Result<()> {
        let Overlap {
            mut db,
            inner,
            shared,
            outer_dir,
            ..
        } = overlap("/m/inner")?;
        let outer_file = entry(&mut db, outer_dir, "/m/inner/a.flac", "file")?;
        let inner_file = entry(&mut db, inner, "/m/inner/a.flac", "file")?;
        let absorbed = track_on(&mut db, shared, outer_file, "A (outer)")?;
        let survivor = track_on(&mut db, shared, inner_file, "A (inner)")?;
        let composer = node(
            &mut db,
            "Artist",
            vec![("name", "C").into()],
            Some("artists"),
        )?;
        manual_layer(
            &mut db,
            absorbed,
            vec![
                ("track_title", Some(("track_title", "Outer title").into())),
                ("year", Some(("year", 1999_u32).into())),
            ],
            &[("composer", composer)],
            5,
        )?;
        manual_layer(
            &mut db,
            survivor,
            vec![("track_title", Some(("track_title", "Inner title").into()))],
            &[],
            7,
        )?;

        db.transaction_mut(super::run)?;

        let layers = crate::metadata::layers::get_for_entity(&db, survivor)?;
        let manual = layers
            .iter()
            .find(|layer| layer.source_id == "manual")
            .expect("manual layer");
        assert_eq!(
            manual.fields.get(&MetadataField::TrackTitle),
            Some(&Some(FieldValue::Text("Inner title".into())))
        );
        assert_eq!(
            manual.fields.get(&MetadataField::Year),
            Some(&Some(FieldValue::Number(1999)))
        );
        assert_eq!(manual.updated_at_ms, 7);
        assert_eq!(
            manual
                .credits
                .values()
                .flatten()
                .map(|credit| credit.artist_id)
                .collect::<Vec<_>>(),
            vec![composer]
        );
        let inner_entry = crate::entries::get_by_id(&db, inner_file)?.expect("entry");
        assert_eq!(
            inner_entry.synced_at_ms, None,
            "read again by the next sync"
        );
        Ok(())
    }

    #[test]
    fn external_ids_merge_and_keep_what_they_dont_hold_as_aliases() -> anyhow::Result<()> {
        let Overlap {
            mut db,
            inner,
            shared,
            outer_dir,
            ..
        } = overlap("/m/inner")?;
        let outer_file = entry(&mut db, outer_dir, "/m/inner/a.flac", "file")?;
        let inner_file = entry(&mut db, inner, "/m/inner/a.flac", "file")?;
        let absorbed = track_on(&mut db, shared, outer_file, "A (outer)")?;
        let survivor = track_on(&mut db, shared, inner_file, "A (inner)")?;
        external_id(
            &mut db,
            absorbed,
            "recording",
            vec![
                ("id_value", "set-by-user").into(),
                ("source", "user").into(),
                ("resolved_value", "outer-resolved").into(),
            ],
        )?;
        external_id(
            &mut db,
            survivor,
            "recording",
            vec![
                ("id_value", "inner-resolved").into(),
                ("source", "plugin").into(),
            ],
        )?;
        external_id(
            &mut db,
            absorbed,
            "work",
            vec![("id_value", "work-1").into(), ("source", "plugin").into()],
        )?;
        let alias = node(
            &mut db,
            "ExternalIdAlias",
            vec![
                ("provider_id", "example").into(),
                ("id_type", "recording").into(),
                ("id_value", "older").into(),
            ],
            None,
        )?;
        edge(&mut db, absorbed, alias, Vec::new())?;

        db.transaction_mut(super::run)?;

        let ids = crate::external_ids::get_for_entity_inside_tx(&db, survivor)?;
        let recording = ids
            .iter()
            .find(|id| id.id_type == "recording")
            .expect("recording id");
        assert_eq!(recording.id_value, "set-by-user");
        assert_eq!(recording.source, IdSource::Manual);
        assert_eq!(recording.resolved_value.as_deref(), Some("inner-resolved"));
        assert!(
            ids.iter()
                .any(|id| id.id_type == "work" && id.id_value == "work-1")
        );
        let mut aliases = crate::external_ids::get_aliases_for_entity(&db, survivor)?
            .into_iter()
            .map(|alias| alias.id_value)
            .collect::<Vec<_>>();
        aliases.sort();
        assert_eq!(aliases, vec!["inner-resolved", "older"]);
        for value in ["set-by-user", "inner-resolved", "older", "work-1"] {
            let id_type = if value == "work-1" {
                "work"
            } else {
                "recording"
            };
            assert_eq!(
                crate::external_ids::get_owners(&db, "example", id_type, value, None)?,
                vec![survivor],
                "{value} still finds the track"
            );
        }
        Ok(())
    }

    #[test]
    fn a_resolved_value_under_an_inner_manual_one_still_finds_the_track() -> anyhow::Result<()> {
        let Overlap {
            mut db,
            inner,
            shared,
            outer_dir,
            ..
        } = overlap("/m/inner")?;
        let outer_file = entry(&mut db, outer_dir, "/m/inner/a.flac", "file")?;
        let inner_file = entry(&mut db, inner, "/m/inner/a.flac", "file")?;
        let absorbed = track_on(&mut db, shared, outer_file, "A (outer)")?;
        let survivor = track_on(&mut db, shared, inner_file, "A (inner)")?;
        external_id(
            &mut db,
            survivor,
            "recording",
            vec![("id_value", "M").into(), ("source", "user").into()],
        )?;
        external_id(
            &mut db,
            absorbed,
            "recording",
            vec![("id_value", "R").into(), ("source", "plugin").into()],
        )?;

        db.transaction_mut(super::run)?;

        let ids = crate::external_ids::get_for_entity_inside_tx(&db, survivor)?;
        assert_eq!(ids.len(), 1);
        assert_eq!(ids[0].id_value, "M");
        assert_eq!(ids[0].resolved_value.as_deref(), Some("R"));
        for value in ["M", "R"] {
            assert_eq!(
                crate::external_ids::get_owners(&db, "example", "recording", value, None)?,
                vec![survivor],
                "{value} still finds the track"
            );
        }
        Ok(())
    }

    #[test]
    fn an_outer_track_with_no_inner_counterpart_plays_the_inner_file() -> anyhow::Result<()> {
        let Overlap {
            mut db,
            outer,
            inner,
            shared,
            outer_dir,
        } = overlap("/m/inner")?;
        let outer_file = entry(&mut db, outer_dir, "/m/inner/a.flac", "file")?;
        let inner_file = entry(&mut db, inner, "/m/inner/a.flac", "file")?;
        let kept = track_on(&mut db, shared, outer_file, "A")?;
        let kept_id = public_id(&db, kept)?;

        db.transaction_mut(super::run)?;

        assert_eq!(public_id(&db, kept)?, kept_id);
        assert!(paths(&db, outer)?.is_empty());
        assert_eq!(
            crate::tracks::get_by_entry(&db, inner_file)?
                .into_iter()
                .map(|track| track.id)
                .collect::<Vec<_>>(),
            vec![kept_id]
        );
        assert_eq!(
            source_identities(&db, kept)?,
            vec![format!("entry:{}:embedded", public_id(&db, inner_file)?)],
            "the identity the inner library's reads give it"
        );
        let inner_entry = crate::entries::get_by_id(&db, inner_file)?.expect("entry");
        assert_eq!(
            inner_entry.synced_at_ms, None,
            "read again by the next sync"
        );
        Ok(())
    }

    #[test]
    fn a_track_playing_files_on_both_sides_folds_and_keeps_its_other_file() -> anyhow::Result<()> {
        let Overlap {
            mut db,
            outer,
            inner,
            shared,
            outer_dir,
        } = overlap("/m/inner")?;
        let outer_file = entry(&mut db, outer_dir, "/m/inner/a.flac", "file")?;
        let inner_file = entry(&mut db, inner, "/m/inner/a.flac", "file")?;
        let own_file = entry(&mut db, outer, "/m/own.flac", "file")?;
        let absorbed = track_on(&mut db, shared, outer_file, "A (outer)")?;
        let own_identity = format!("entry:{}:embedded", public_id(&db, own_file)?);
        source(
            &mut db,
            absorbed,
            own_file,
            vec![
                ("source_kind", "embedded_tags").into(),
                ("identity", own_identity.as_str()).into(),
                ("is_primary", false).into(),
            ],
        )?;
        let inner_release = release(&mut db, "Inner release")?;
        owned(&mut db, inner, inner_release)?;
        let survivor = track_on(&mut db, inner_release, inner_file, "A (inner)")?;

        db.transaction_mut(super::run)?;

        assert!(crate::tracks::get_by_id(&db, absorbed)?.is_none());
        let mut expected = vec![
            format!("entry:{}:embedded", public_id(&db, inner_file)?),
            own_identity,
        ];
        expected.sort();
        assert_eq!(source_identities(&db, survivor)?, expected);
        assert_eq!(
            paths(&db, outer)?
                .into_iter()
                .map(|(_, path)| path)
                .collect::<Vec<_>>(),
            vec![PathBuf::from("/m/own.flac")]
        );
        assert!(
            crate::releases::get(&db, outer)?
                .iter()
                .any(|release| release.db_id.clone().map(DbId::from) == Some(inner_release)),
            "the outer library holds a file of the inner release's track"
        );
        Ok(())
    }

    #[test]
    fn cue_segments_follow_the_cue_sheet_the_inner_library_has() -> anyhow::Result<()> {
        let Overlap {
            mut db,
            outer,
            inner,
            shared,
            outer_dir,
        } = overlap("/m/inner")?;
        let outer_cue = entry(&mut db, outer_dir, "/m/inner/album.cue", "file")?;
        let outer_a = entry(&mut db, outer_dir, "/m/inner/a.flac", "file")?;
        let outer_b = entry(&mut db, outer_dir, "/m/inner/b.flac", "file")?;
        let inner_cue = entry(&mut db, inner, "/m/inner/album.cue", "file")?;
        let inner_a = entry(&mut db, inner, "/m/inner/a.flac", "file")?;
        let outer_sheet = cue_sheet(&mut db, outer_cue)?;
        let inner_sheet = cue_sheet(&mut db, inner_cue)?;
        let folded = cue_track_on(
            &mut db,
            shared,
            (outer_sheet, outer_cue),
            (1, 60_000),
            outer_a,
        )?;
        let kept = cue_track_on(
            &mut db,
            shared,
            (outer_sheet, outer_cue),
            (2, 60_000),
            outer_b,
        )?;
        let survivor = cue_track_on(
            &mut db,
            shared,
            (inner_sheet, inner_cue),
            (1, 60_000),
            inner_a,
        )?;
        let kept_id = public_id(&db, kept)?;

        db.transaction_mut(super::run)?;

        assert!(crate::tracks::get_by_id(&db, folded)?.is_none());
        assert!(crate::tracks::get_by_id(&db, survivor)?.is_some());
        assert_eq!(public_id(&db, kept)?, kept_id);
        assert!(paths(&db, outer)?.is_empty(), "nothing outer stays played");
        assert_eq!(crate::entries::parent_id(&db, outer_b)?, Some(inner));
        assert_eq!(
            source_identities(&db, kept)?,
            vec![format!("cue:{}:track:2", public_id(&db, inner_cue)?)]
        );
        let kept_source = neighbor_ids(&db, kept, "TrackSource")?[0];
        assert_eq!(
            crate::track_sources::depended_entries(&db, kept_source)?
                .into_iter()
                .collect::<HashSet<_>>(),
            HashSet::from([outer_b, inner_cue])
        );
        assert!(crate::entries::get_by_id(&db, outer_cue)?.is_none());
        Ok(())
    }

    #[test]
    fn three_nested_libraries_give_each_entry_to_the_deepest_holding_it() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let outer = library(&mut db, "Outer", "/m", "/m")?;
        let middle = library(&mut db, "Middle", "/m/b", "/m/b")?;
        let deepest = library(&mut db, "Deepest", "/m/b/album.mp3/c", "/m/b/album.mp3/c")?;
        let middle_file = entry(&mut db, middle, "/m/b/album.mp3", "file")?;
        let shared = release(&mut db, "Release")?;
        owned(&mut db, outer, shared)?;
        let b = entry(&mut db, outer, "/m/b", "dir")?;
        let album = entry(&mut db, b, "/m/b/album.mp3", "dir")?;
        let c = entry(&mut db, album, "/m/b/album.mp3/c", "dir")?;
        let x = entry(&mut db, c, "/m/b/album.mp3/c/x.flac", "file")?;
        let x_track = track_on(&mut db, shared, x, "X")?;
        let x_id = public_id(&db, x_track)?;

        db.transaction_mut(super::run)?;

        assert!(paths(&db, outer)?.is_empty());
        assert_eq!(crate::entries::parent_id(&db, x)?, Some(deepest));
        assert_eq!(public_id(&db, x_track)?, x_id);
        assert_eq!(
            paths(&db, middle)?
                .into_iter()
                .map(|(_, path)| path)
                .collect::<Vec<_>>(),
            vec![PathBuf::from("/m/b/album.mp3")]
        );
        assert!(crate::entries::get_by_id(&db, middle_file)?.is_some());
        assert!(
            crate::releases::get(&db, deepest)?
                .iter()
                .any(|release| release.db_id.clone().map(DbId::from) == Some(shared))
        );
        Ok(())
    }

    #[test]
    fn a_chain_of_folded_tracks_moves_to_the_inner_release() -> anyhow::Result<()> {
        let Overlap {
            mut db,
            inner,
            outer_dir,
            ..
        } = overlap("/m/inner")?;
        let outer_release = release(&mut db, "Outer release")?;
        let inner_release = release(&mut db, "Inner release")?;
        owned(&mut db, inner, inner_release)?;
        let mut outer_tracks = Vec::new();
        let mut inner_tracks = Vec::new();
        for name in ["a.flac", "b.flac"] {
            let path = format!("/m/inner/{name}");
            let outer_file = entry(&mut db, outer_dir, &path, "file")?;
            let inner_file = entry(&mut db, inner, &path, "file")?;
            outer_tracks.push(track_on(&mut db, outer_release, outer_file, name)?);
            inner_tracks.push(track_on(&mut db, inner_release, inner_file, name)?);
        }
        let chain = node(&mut db, "Chain", Vec::new(), Some("chains"))?;
        owned(&mut db, outer_release, chain)?;
        for (position, &track) in outer_tracks.iter().enumerate() {
            edge(
                &mut db,
                chain,
                track,
                vec![("chain_position", position as u64).into()],
            )?;
        }

        db.transaction_mut(super::run)?;

        let chains = crate::chains::get_for_release(&db, inner_release)?;
        assert_eq!(chains.len(), 1);
        assert_eq!(chains[0].track_db_ids, inner_tracks);
        Ok(())
    }

    #[test]
    fn chains_queues_lyrics_and_manual_edits_follow_the_folded_track() -> anyhow::Result<()> {
        let Overlap {
            mut db,
            inner,
            shared,
            outer_dir,
            ..
        } = overlap("/m/inner")?;
        let outer_file = entry(&mut db, outer_dir, "/m/inner/a.flac", "file")?;
        let inner_file = entry(&mut db, inner, "/m/inner/a.flac", "file")?;
        let next_file = entry(&mut db, inner, "/m/inner/b.flac", "file")?;
        let absorbed = track_on(&mut db, shared, outer_file, "A (outer)")?;
        let survivor = track_on(&mut db, shared, inner_file, "A (inner)")?;
        let next = track_on(&mut db, shared, next_file, "B")?;

        let chain = node(&mut db, "Chain", Vec::new(), Some("chains"))?;
        owned(&mut db, shared, chain)?;
        edge(
            &mut db,
            chain,
            absorbed,
            vec![("chain_position", 0_u64).into()],
        )?;
        edge(&mut db, chain, next, vec![("chain_position", 1_u64).into()])?;

        let user = insert_user(&mut db, "listener")?;
        let queued = vec![public_id(&db, absorbed)?, public_id(&db, next)?];
        let playback = node(
            &mut db,
            "Playback",
            vec![
                ("queue_revision", 3_u64).into(),
                ("queue_track_ids", queued).into(),
                ("queue_current_index", 0_u64).into(),
                ("queue_repeat_mode", "none").into(),
                ("queue_shuffle_enabled", false).into(),
                ("created_at_ms", 1_u64).into(),
                ("updated_at_ms", 1_u64).into(),
            ],
            Some("playbacks"),
        )?;
        edge(&mut db, playback, user, vec![("owner", 1_u64).into()])?;

        let shared_lyrics = node(
            &mut db,
            "Lyrics",
            vec![
                ("language", "und").into(),
                ("kind", "shared").into(),
                ("plain_text", "La").into(),
                ("line_count", 1_u32).into(),
                ("synced_line_count", 0_u32).into(),
                ("max_synced_ts_ms", 0_u64).into(),
                ("has_word_cues", false).into(),
                ("content_hash", "hash").into(),
                ("last_checked_at_ms", 1_u64).into(),
                ("updated_at_ms", 1_u64).into(),
            ],
            None,
        )?;
        edge(&mut db, absorbed, shared_lyrics, Vec::new())?;
        let manual = manual_layer(
            &mut db,
            absorbed,
            vec![("year", Some(("year", 2001_u32).into()))],
            &[],
            1,
        )?;
        let artist = node(
            &mut db,
            "Artist",
            vec![("name", "A").into(), ("credited", true).into()],
            Some("artists"),
        )?;
        edge(
            &mut db,
            absorbed,
            artist,
            vec![
                ("db_element_id", "Credit").into(),
                ("credit_type", "artist").into(),
                ("artist_order", 0_u64).into(),
            ],
        )?;

        db.transaction_mut(super::run)?;

        assert_eq!(inbound_neighbor_ids(&db, survivor, "Chain")?, vec![chain]);
        let queue = crate::playbacks::get_by_id(&db, playback)?
            .expect("playback")
            .queue()
            .cloned()
            .expect("queue");
        assert_eq!(
            queue.track_ids,
            vec![public_id(&db, survivor)?, public_id(&db, next)?]
        );
        assert_eq!(queue.revision, 4);
        assert_eq!(neighbor_ids(&db, survivor, "Lyrics")?, vec![shared_lyrics]);
        assert_eq!(neighbor_ids(&db, survivor, "TrackLayer")?, vec![manual]);
        assert!(crate::orphans::is_artist_candidate(&db, artist)?);
        let credited = db
            .exec(
                QueryBuilder::select()
                    .values(["credited"])
                    .ids(artist)
                    .query(),
            )?
            .elements
            .remove(0)
            .values;
        assert_eq!(credited[0].value, false.into(), "its only credit went");
        Ok(())
    }

    #[test]
    fn a_fold_carries_bookmarks_tags_playlist_entries_sessions_and_listens() -> anyhow::Result<()> {
        use crate::playback_sessions::{
            PlaybackSession,
            PlaybackState,
        };

        let Overlap {
            mut db,
            inner,
            shared,
            outer_dir,
            ..
        } = overlap("/m/inner")?;
        let outer_file = entry(&mut db, outer_dir, "/m/inner/a.flac", "file")?;
        let inner_file = entry(&mut db, inner, "/m/inner/a.flac", "file")?;
        let absorbed = track_on(&mut db, shared, outer_file, "A (outer)")?;
        let survivor = track_on(&mut db, shared, inner_file, "A (inner)")?;
        let user = insert_user(&mut db, "listener")?;
        crate::bookmarks::upsert(&mut db, user, absorbed, 42_000, Some("Chorus"), 1)?;
        db.transaction_mut(|t| crate::tags::create(t, user, absorbed, "Vinyl", "#ffffff", 1))?;
        let playlist = crate::playlists::create(
            &mut db,
            &crate::playlists::Playlist {
                db_id: None,
                id: crate::nanoid(),
                name: "Mix".to_string(),
                description: None,
                is_public: None,
                created_at_ms: None,
                updated_at_ms: None,
            },
            user,
        )?;
        crate::playlists::add_track(&mut db, playlist, absorbed)?;
        let session = crate::playback_sessions::create(
            &mut db,
            &PlaybackSession {
                db_id: None,
                id: crate::nanoid(),
                play_id: crate::nanoid(),
                client_name: None,
                plugin_id: None,
                position_ms: 0,
                duration_ms: Some(300_000),
                played_ms: 0,
                last_position_ms: 0,
                state: PlaybackState::Playing,
                latency_allowance_used_ms: 0,
                rate_permille: 1000,
                counts_as_listen: true,
                last_position_at_ms: 1,
                updated_at_ms: 1,
                live_until_ms: 1,
                created_at_ms: 1,
            },
            absorbed,
            user,
        )?;
        let played = listen(&mut db, user, absorbed, 5_000)?;

        db.transaction_mut(super::run)?;

        let bookmark = crate::bookmarks::get(&db, user, survivor)?.expect("bookmark");
        assert_eq!(bookmark.position_ms, 42_000);
        assert_eq!(bookmark.comment.as_deref(), Some("Chorus"));
        assert_eq!(
            crate::tags::get_for_target(&db, user, survivor)?
                .into_iter()
                .map(|tag| tag.tag)
                .collect::<Vec<_>>(),
            vec!["Vinyl"]
        );
        let entries = crate::playlists::get_tracks(&db, playlist)?
            .into_iter()
            .map(|entry| entry.edge_id)
            .collect::<Vec<_>>();
        assert_eq!(
            crate::playlists::resolve_edge_targets(&db, &entries)?,
            vec![survivor]
        );
        assert_eq!(
            crate::playback_sessions::get_track_id(&db, session)?,
            Some(survivor)
        );
        assert_eq!(crate::listens::track_of(&db, played)?, Some(survivor));
        Ok(())
    }

    #[test]
    fn a_cue_segment_keyed_as_an_inner_one_folds_into_it_whatever_its_span() -> anyhow::Result<()> {
        let Overlap {
            mut db,
            inner,
            shared,
            outer_dir,
            ..
        } = overlap("/m/inner")?;
        let outer_cue = entry(&mut db, outer_dir, "/m/inner/album.cue", "file")?;
        let outer_a = entry(&mut db, outer_dir, "/m/inner/a.flac", "file")?;
        let inner_cue = entry(&mut db, inner, "/m/inner/album.cue", "file")?;
        let inner_a = entry(&mut db, inner, "/m/inner/a.flac", "file")?;
        let outer_sheet = cue_sheet(&mut db, outer_cue)?;
        let inner_sheet = cue_sheet(&mut db, inner_cue)?;
        let folded = cue_track_on(
            &mut db,
            shared,
            (outer_sheet, outer_cue),
            (2, 180_000),
            outer_a,
        )?;
        let survivor = cue_track_on(
            &mut db,
            shared,
            (inner_sheet, inner_cue),
            (2, 181_000),
            inner_a,
        )?;

        db.transaction_mut(super::run)?;

        assert!(crate::tracks::get_by_id(&db, folded)?.is_none());
        let identity = format!("cue:{}:track:2", public_id(&db, inner_cue)?);
        let holders = db
            .exec(
                QueryBuilder::search()
                    .index("identity")
                    .value(identity.as_str())
                    .query(),
            )?
            .ids();
        assert_eq!(holders.len(), 1, "one source holds {identity}");
        assert_eq!(source_identities(&db, survivor)?, vec![identity]);
        Ok(())
    }

    #[test]
    fn an_inner_track_also_playing_the_outer_copy_takes_in_the_outer_track() -> anyhow::Result<()> {
        let Overlap {
            mut db,
            inner,
            shared,
            outer_dir,
            ..
        } = overlap("/m/inner")?;
        let outer_file = entry(&mut db, outer_dir, "/m/inner/a.flac", "file")?;
        let inner_file = entry(&mut db, inner, "/m/inner/a.flac", "file")?;
        let both = track_on(&mut db, shared, inner_file, "A (both)")?;
        let outer_identity = format!("entry:{}:embedded", public_id(&db, outer_file)?);
        source(
            &mut db,
            both,
            outer_file,
            vec![
                ("source_kind", "embedded_tags").into(),
                ("identity", outer_identity).into(),
                ("is_primary", false).into(),
            ],
        )?;
        let outer_only = track(&mut db, shared, "A (outer)")?;
        source(
            &mut db,
            outer_only,
            outer_file,
            vec![
                ("source_kind", "embedded_tags").into(),
                ("identity", "entry:legacy:embedded").into(),
                ("is_primary", true).into(),
            ],
        )?;

        db.transaction_mut(super::run)?;

        assert!(crate::tracks::get_by_id(&db, outer_only)?.is_none());
        assert_eq!(
            source_identities(&db, both)?,
            vec![format!("entry:{}:embedded", public_id(&db, inner_file)?)]
        );
        assert!(crate::entries::get_by_id(&db, outer_file)?.is_none());
        Ok(())
    }

    #[test]
    fn a_manual_clear_carries_over() -> anyhow::Result<()> {
        let Overlap {
            mut db,
            inner,
            shared,
            outer_dir,
            ..
        } = overlap("/m/inner")?;
        let outer_file = entry(&mut db, outer_dir, "/m/inner/a.flac", "file")?;
        let inner_file = entry(&mut db, inner, "/m/inner/a.flac", "file")?;
        let absorbed = track_on(&mut db, shared, outer_file, "A (outer)")?;
        let survivor = track_on(&mut db, shared, inner_file, "A (inner)")?;
        manual_layer(&mut db, absorbed, vec![("year", None)], &[], 1)?;
        manual_layer(
            &mut db,
            survivor,
            vec![("track_title", Some(("track_title", "Inner title").into()))],
            &[],
            2,
        )?;

        db.transaction_mut(super::run)?;

        let layers = crate::metadata::layers::get_for_entity(&db, survivor)?;
        let manual = layers
            .iter()
            .find(|layer| layer.source_id == "manual")
            .expect("manual layer");
        assert_eq!(manual.fields.get(&MetadataField::Year), Some(&None));
        assert_eq!(
            manual.fields.get(&MetadataField::TrackTitle),
            Some(&Some(FieldValue::Text("Inner title".into())))
        );
        Ok(())
    }

    #[test]
    fn what_only_the_outer_library_holds_moves_in_with_its_ids() -> anyhow::Result<()> {
        let Overlap {
            mut db,
            outer,
            inner,
            shared,
            outer_dir,
        } = overlap("/m/inner")?;
        let file = entry(&mut db, outer_dir, "/m/inner/b.flac", "file")?;
        let folder = entry(&mut db, outer_dir, "/m/inner/sub", "dir")?;
        let nested = entry(&mut db, folder, "/m/inner/sub/c.flac", "file")?;
        let tracks = [
            track_on(&mut db, shared, file, "B")?,
            track_on(&mut db, shared, nested, "C")?,
        ];
        let before = tracks
            .iter()
            .map(|&track| public_id(&db, track))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let entry_ids = [file, folder, nested]
            .iter()
            .map(|&id| public_id(&db, id))
            .collect::<anyhow::Result<Vec<_>>>()?;

        db.transaction_mut(super::run)?;

        assert!(paths(&db, outer)?.is_empty());
        let mut expected = entry_ids
            .into_iter()
            .zip(["/m/inner/b.flac", "/m/inner/sub", "/m/inner/sub/c.flac"])
            .map(|(id, path)| (id, path.into()))
            .collect::<Vec<_>>();
        expected.sort();
        assert_eq!(paths(&db, inner)?, expected);
        assert_eq!(crate::entries::parent_id(&db, file)?, Some(inner));
        assert_eq!(crate::entries::parent_id(&db, nested)?, Some(folder));
        for moved in [file, nested] {
            let moved = crate::entries::get_by_id(&db, moved)?.expect("entry");
            assert_eq!(moved.synced_at_ms, None, "read again by the next sync");
        }
        for (&track, id) in tracks.iter().zip(&before) {
            assert_eq!(&public_id(&db, track)?, id);
        }
        Ok(())
    }

    #[test]
    fn a_moved_entry_takes_the_inner_librarys_path() -> anyhow::Result<()> {
        let Overlap {
            mut db,
            inner,
            outer_dir,
            ..
        } = overlap("/alias")?;
        let file = entry(&mut db, outer_dir, "/m/inner/d.flac", "file")?;

        db.transaction_mut(super::run)?;

        assert_eq!(crate::entries::parent_id(&db, file)?, Some(inner));
        assert_eq!(
            crate::entries::get_by_id(&db, file)?
                .expect("entry")
                .full_path,
            PathBuf::from("/alias/d.flac")
        );
        Ok(())
    }

    #[test]
    fn a_viewer_of_the_outer_library_alone_sees_only_what_it_still_holds() -> anyhow::Result<()> {
        let Overlap {
            mut db,
            outer,
            inner,
            shared,
            outer_dir,
        } = overlap("/m/inner")?;
        let outer_file = entry(&mut db, outer_dir, "/m/inner/a.flac", "file")?;
        let inner_file = entry(&mut db, inner, "/m/inner/a.flac", "file")?;
        let moved_file = entry(&mut db, outer_dir, "/m/inner/b.flac", "file")?;
        let own_file = entry(&mut db, outer, "/m/own.flac", "file")?;
        track_on(&mut db, shared, outer_file, "A (outer)")?;
        let survivor = track_on(&mut db, shared, inner_file, "A (inner)")?;
        let moved = track_on(&mut db, shared, moved_file, "B")?;
        let own_release = release(&mut db, "Own")?;
        owned(&mut db, outer, own_release)?;
        let own = track_on(&mut db, own_release, own_file, "Own")?;
        let viewer = insert_user(&mut db, "viewer")?;
        edge(
            &mut db,
            viewer,
            outer,
            vec![("library_access_kind", "read_write").into()],
        )?;

        db.transaction_mut(super::run)?;

        assert_eq!(
            crate::libraries::accessible_track_ids(&db, viewer, &[survivor, moved, own])?,
            HashSet::from([own])
        );
        let releases = |library| -> anyhow::Result<Vec<DbId>> {
            Ok(crate::releases::get(&db, library)?
                .into_iter()
                .filter_map(|release| release.db_id.map(Into::into))
                .collect())
        };
        assert_eq!(
            releases(outer)?,
            vec![own_release],
            "covers come through releases"
        );
        assert_eq!(releases(inner)?, vec![shared]);
        assert_eq!(
            paths(&db, outer)?
                .into_iter()
                .map(|(_, path)| path)
                .collect::<Vec<_>>(),
            vec![PathBuf::from("/m/own.flac")]
        );
        Ok(())
    }

    #[test]
    fn libraries_apart_are_left_as_they_are() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let first = library(&mut db, "Music", "/m", "/m")?;
        let second = library(&mut db, "Music 2", "/m2", "/m2")?;
        let shared = release(&mut db, "Release")?;
        for (library, path) in [(first, "/m/a"), (second, "/m2/a")] {
            owned(&mut db, library, shared)?;
            let dir = entry(&mut db, library, path, "dir")?;
            let file = entry(&mut db, dir, &format!("{path}/a.flac"), "file")?;
            track_on(&mut db, shared, file, path)?;
        }
        let state = |db: &DbAny| -> anyhow::Result<_> {
            let mut state = Vec::new();
            for library in [first, second] {
                state.push((
                    paths(db, library)?,
                    crate::releases::get(db, library)?
                        .into_iter()
                        .map(|release| release.id)
                        .collect::<Vec<_>>(),
                ));
            }
            anyhow::Ok((state, crate::tracks::get_direct(db, shared)?.len()))
        };
        let before = state(&db)?;

        db.transaction_mut(super::run)?;

        assert_eq!(state(&db)?, before);
        Ok(())
    }
}
