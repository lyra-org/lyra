// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use crate::{
    DbAccessMut,
    ExecOutside,
    OutsideCatalogMut,
};

use std::collections::{
    HashMap,
    HashSet,
};

use agdb::{
    CountComparison,
    DbElement,
    DbId,
    DbKeyValue,
    DbType,
    DbValue,
    QueryBuilder,
    QueryId,
};

use super::DbAccess;

pub(crate) fn direct_edges_from(
    db: &impl DbAccess,
    from_id: DbId,
) -> anyhow::Result<Vec<DbElement>> {
    let result = db.exec(
        QueryBuilder::search()
            .from(from_id)
            .where_()
            .edge()
            .and()
            .distance(CountComparison::Equal(1))
            .query(),
    )?;

    Ok(result
        .elements
        .into_iter()
        .filter(|element| element.from == from_id)
        .collect())
}

/// The node's outgoing edges with their values, newest first.
pub(crate) fn select_edges_from(
    db: &impl DbAccess,
    from_id: DbId,
) -> anyhow::Result<Vec<DbElement>> {
    Ok(db
        .exec(
            QueryBuilder::select()
                .search()
                .from(from_id)
                .where_()
                .edge()
                .and()
                .distance(CountComparison::Equal(1))
                .query(),
        )?
        .elements)
}

/// What reading one of a node's outgoing edges with its values costs, in inbound edges of a
/// target gone through.
const EDGE_READ_COST: u64 = 6;
/// What looking at one target costs before any of its inbound edges, in the same unit.
const TARGET_READ_COST: u64 = 50;

/// A node's outgoing edges as [`select_edges_to`] read them.
pub(crate) struct EdgesTo {
    pub(crate) edges: Vec<DbElement>,
    /// The targets `edges` are to, or `None` when they are all of the node's edges.
    pub(crate) targets: Option<HashSet<DbId>>,
}

/// The node's edges to `targets` with their values, read from whichever side has fewer edges to
/// go through: the targets' or the node's, which then gives all of the node's edges. A missing
/// target has none.
pub(crate) fn select_edges_to(
    db: &impl DbAccess,
    from_id: DbId,
    targets: impl IntoIterator<Item = DbId>,
) -> anyhow::Result<EdgesTo> {
    let Some(targets) = cheaper_targets(db, from_id, targets)? else {
        return Ok(EdgesTo {
            edges: select_edges_from(db, from_id)?,
            targets: None,
        });
    };
    let mut ids = Vec::new();
    for &target in &targets {
        ids.extend(
            db.exec(
                QueryBuilder::search()
                    .to(target)
                    .where_()
                    .edge()
                    .and()
                    .distance(CountComparison::Equal(1))
                    .query(),
            )?
            .elements
            .into_iter()
            .filter(|edge| edge.from == from_id)
            .map(|edge| edge.id),
        );
    }
    let edges = if ids.is_empty() {
        Vec::new()
    } else {
        db.exec(QueryBuilder::select().ids(ids).query())?.elements
    };
    Ok(EdgesTo {
        edges,
        targets: Some(targets),
    })
}

/// The node's edge to `target` with its values, as [`select_edges_to`] reads it.
pub(crate) fn select_edge_to(
    db: &impl DbAccess,
    from_id: DbId,
    target: DbId,
) -> anyhow::Result<Option<DbElement>> {
    Ok(select_edges_to(db, from_id, [target])?
        .edges
        .into_iter()
        .find(|edge| edge.to == target))
}

/// The distinct `targets`, if they all exist and going through their inbound edges costs less
/// than reading every outgoing edge of `from_id`.
fn cheaper_targets(
    db: &impl DbAccess,
    from_id: DbId,
    targets: impl IntoIterator<Item = DbId>,
) -> anyhow::Result<Option<HashSet<DbId>>> {
    let every_edge = edge_count(db, &[from_id])?.saturating_mul(EDGE_READ_COST);
    let mut distinct = HashSet::new();
    let mut cost = 0;
    for target in targets {
        if distinct.insert(target) {
            cost += TARGET_READ_COST;
            if cost >= every_edge {
                return Ok(None);
            }
        }
    }
    cost += match edge_count(db, &distinct.iter().copied().collect::<Vec<_>>()) {
        Ok(count) => count,
        Err(error) if error.ty == agdb::DbErrorType::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    Ok((cost < every_edge).then_some(distinct))
}

/// How many edges the nodes have together, in both directions.
fn edge_count(db: &impl DbAccess, ids: &[DbId]) -> Result<u64, agdb::DbError> {
    let counts = db.exec(QueryBuilder::select().edge_count().ids(ids).query())?;
    Ok(counts.result)
}

pub fn direct_edge_ids(db: &impl DbAccess, from: DbId, to: DbId) -> anyhow::Result<Vec<DbId>> {
    Ok(direct_edges_from(db, from)?
        .into_iter()
        .filter_map(|element| (element.to == to).then_some(element.id))
        .collect())
}

pub fn edge_exists(db: &impl DbAccess, from: DbId, to: DbId) -> anyhow::Result<bool> {
    Ok(select_edge_to(db, from, to)?.is_some())
}

pub fn remove_edges_between(
    db: &mut impl DbAccessMut,
    from: DbId,
    to: DbId,
) -> anyhow::Result<bool> {
    let edge_ids = direct_edge_ids(db, from, to)?;
    if edge_ids.is_empty() {
        return Ok(false);
    }

    db.exec_mut(QueryBuilder::remove().ids(&edge_ids).query())?;
    Ok(true)
}

/// Where a retarget finds the edges its new target already holds: for each owner (a user, or a
/// tag) on its own, or all at once among the new target's inbound edges. The target is the
/// cheaper place when it has few inbound edges, like a release, and the owners when it has many,
/// like an artist with its credits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetargetLookup {
    Owners,
    Target,
}

/// Moves the edges reaching `from` out of `kind` nodes onto `to`, with their values.
pub fn retarget_inbound(
    db: &mut impl DbAccessMut,
    kind: &str,
    from: DbId,
    to: DbId,
) -> anyhow::Result<()> {
    let mut moved = Vec::new();
    for edge in db
        .exec(
            QueryBuilder::select()
                .search()
                .to(from)
                .where_()
                .edge()
                .and()
                .distance(CountComparison::Equal(1))
                .query(),
        )?
        .elements
    {
        if edge.to == from && is_kind(db, edge.from, kind)? {
            moved.push(edge);
        }
    }
    if moved.is_empty() {
        return Ok(());
    }
    db.exec_mut(
        QueryBuilder::remove()
            .ids(moved.iter().map(|edge| edge.id).collect::<Vec<_>>())
            .query(),
    )?;
    db.exec_mut(
        QueryBuilder::insert()
            .edges()
            .from(moved.iter().map(|edge| edge.from).collect::<Vec<_>>())
            .to(vec![to; moved.len()])
            .values(
                moved
                    .into_iter()
                    .map(|edge| edge.values)
                    .collect::<Vec<_>>(),
            )
            .query(),
    )?;
    Ok(())
}

pub fn ensure_owned_edge(db: &mut impl DbAccessMut, from: DbId, to: DbId) -> anyhow::Result<bool> {
    if edge_exists(db, from, to)? {
        return Ok(false);
    }

    db.exec_mut(
        QueryBuilder::insert()
            .edges()
            .from(from)
            .to(to)
            .values_uniform([("owned", 1).into()])
            .query(),
    )?;
    Ok(true)
}

pub fn edge_count_map(db: &impl DbAccess, ids: &[DbId]) -> anyhow::Result<HashMap<DbId, u64>> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }

    let result = db.exec(QueryBuilder::select().edge_count().ids(ids).query())?;
    let mut counts = HashMap::new();
    for element in result.elements {
        let count = element
            .values
            .iter()
            .find_map(|kv| {
                if matches!(&kv.key, DbValue::String(key) if key == "edge_count") {
                    match &kv.value {
                        DbValue::U64(value) => Some(*value),
                        DbValue::I64(value) => Some((*value).max(0) as u64),
                        _ => None,
                    }
                } else {
                    None
                }
            })
            .unwrap_or(0);
        counts.insert(element.id, count);
    }

    Ok(counts)
}

/// The `kind` nodes one outgoing edge from `from`.
pub fn neighbor_ids(
    db: &impl DbAccess,
    from: impl Into<QueryId>,
    kind: &str,
) -> anyhow::Result<Vec<DbId>> {
    Ok(db
        .exec(
            QueryBuilder::search()
                .from(from)
                .where_()
                .neighbor()
                .and()
                .key("db_element_id")
                .value(kind)
                .query(),
        )?
        .ids())
}

/// The `kind` nodes one incoming edge from `to`.
pub fn inbound_neighbor_ids(db: &impl DbAccess, to: DbId, kind: &str) -> anyhow::Result<Vec<DbId>> {
    Ok(db
        .exec(
            QueryBuilder::search()
                .to(to)
                .where_()
                .neighbor()
                .and()
                .key("db_element_id")
                .value(kind)
                .query(),
        )?
        .ids())
}

/// The user's `kind` node, which keeps their edges of one sort apart from the user's own. A user
/// has one from their first such edge on.
pub(crate) fn user_node(
    db: &impl DbAccess,
    user_db_id: DbId,
    kind: &str,
) -> anyhow::Result<Option<DbId>> {
    Ok(neighbor_ids(db, user_db_id, kind)?.into_iter().next())
}

/// The edges to `targets` of the user's `kind` node, with their values.
pub(crate) fn user_edges_to(
    db: &impl DbAccess,
    user_db_id: DbId,
    kind: &str,
    targets: &[DbId],
) -> anyhow::Result<Vec<DbElement>> {
    if targets.is_empty() {
        return Ok(Vec::new());
    }
    let Some(node) = user_node(db, user_db_id, kind)? else {
        return Ok(Vec::new());
    };
    let read = select_edges_to(db, node, targets.iter().copied())?;
    if read.targets.is_some() {
        return Ok(read.edges);
    }
    let requested = targets.iter().copied().collect::<HashSet<_>>();
    Ok(read
        .edges
        .into_iter()
        .filter(|edge| requested.contains(&edge.to))
        .collect())
}

/// The edge to `target` of the user's `kind` node, with its values.
pub(crate) fn user_edge_to(
    db: &impl DbAccess,
    user_db_id: DbId,
    kind: &str,
    target: DbId,
) -> anyhow::Result<Option<DbElement>> {
    match user_node(db, user_db_id, kind)? {
        Some(node) => select_edge_to(db, node, target),
        None => Ok(None),
    }
}

pub(crate) fn ensure_user_node(
    db: &mut impl OutsideCatalogMut,
    user_db_id: DbId,
    kind: &str,
) -> anyhow::Result<DbId> {
    if let Some(node) = user_node(db, user_db_id, kind)? {
        return Ok(node);
    }
    let node = db
        .exec_outside(
            QueryBuilder::insert()
                .nodes()
                .values([[("db_element_id", kind).into()]])
                .query(),
        )?
        .ids()[0];
    db.exec_outside(
        QueryBuilder::insert()
            .edges()
            .from(user_db_id)
            .to(node)
            .query(),
    )?;
    Ok(node)
}

/// The user whose `kind` node, as [`ensure_user_node`] keeps it, has an edge to `id`.
pub(crate) fn node_user_id(
    db: &impl DbAccess,
    id: DbId,
    kind: &str,
) -> anyhow::Result<Option<DbId>> {
    let Some(node) = inbound_neighbor_ids(db, id, kind)?.into_iter().next() else {
        return Ok(None);
    };
    Ok(db
        .exec(QueryBuilder::search().to(node).where_().neighbor().query())?
        .ids()
        .into_iter()
        .next())
}

/// Removes the user's `kind` node with its edges.
pub(crate) fn remove_user_node(
    db: &mut impl OutsideCatalogMut,
    user_db_id: DbId,
    kind: &str,
) -> anyhow::Result<()> {
    if let Some(node) = user_node(db, user_db_id, kind)? {
        db.exec_outside(QueryBuilder::remove().ids(node).query())?;
    }
    Ok(())
}

/// The `DbElement` type of the node `id`, or `None` when it is missing or untyped.
pub fn element_kind(db: &impl DbAccess, id: DbId) -> anyhow::Result<Option<String>> {
    if id.0 <= 0 {
        return Ok(None);
    }
    match db.exec(
        QueryBuilder::select()
            .values(["db_element_id"])
            .ids(id)
            .query(),
    ) {
        Ok(result) => Ok(result
            .elements
            .into_iter()
            .next()
            .and_then(|element| element.values.into_iter().next())
            .and_then(|kv| kv.value.string().ok().cloned())),
        Err(error) if error.ty == agdb::DbErrorType::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// Whether `id` names an existing `kind` node.
pub fn is_kind(db: &impl DbAccess, id: DbId, kind: &str) -> anyhow::Result<bool> {
    Ok(element_kind(db, id)?.as_deref() == Some(kind))
}

/// The ids that name an existing `kind` node, in order.
pub fn existing_ids(db: &impl DbAccess, ids: &[DbId], kind: &str) -> anyhow::Result<Vec<DbId>> {
    let nodes = ids
        .iter()
        .copied()
        .filter(|id| id.0 > 0)
        .collect::<Vec<_>>();
    if nodes.is_empty() {
        return Ok(Vec::new());
    }
    let elements = match db.exec(
        QueryBuilder::select()
            .values(["db_element_id"])
            .ids(&nodes)
            .query(),
    ) {
        Ok(result) => result.elements,
        Err(error) if error.ty == agdb::DbErrorType::NotFound => {
            let mut elements = Vec::new();
            for id in nodes {
                match db.exec(
                    QueryBuilder::select()
                        .values(["db_element_id"])
                        .ids(id)
                        .query(),
                ) {
                    Ok(result) => elements.extend(result.elements),
                    Err(error) if error.ty == agdb::DbErrorType::NotFound => {}
                    Err(error) => return Err(error.into()),
                }
            }
            elements
        }
        Err(error) => return Err(error.into()),
    };
    Ok(elements
        .into_iter()
        .filter(|element| is_element_type(element, kind))
        .map(|element| element.id)
        .collect())
}

/// Some stored values of one element.
pub struct Fields(Vec<DbKeyValue>);

impl Fields {
    fn get(&self, key: &str) -> Option<&DbValue> {
        self.0
            .iter()
            .find(|kv| kv.key.string().is_ok_and(|stored| stored == key))
            .map(|kv| &kv.value)
    }

    pub fn text(&self, key: &str) -> Option<&str> {
        self.get(key)?.string().ok().map(String::as_str)
    }

    /// Moves the text out of `key`, leaving a default value behind.
    pub fn take_text(&mut self, key: &str) -> Option<String> {
        let kv = self
            .0
            .iter_mut()
            .find(|kv| kv.key.string().is_ok_and(|stored| stored == key))?;
        match std::mem::take(&mut kv.value) {
            DbValue::String(text) => Some(text),
            other => {
                kv.value = other;
                None
            }
        }
    }

    pub fn number(&self, key: &str) -> Option<u64> {
        self.get(key)?.to_u64().ok()
    }
}

/// The values `keys` hold on each of the existing `ids`, leaving out any key an element lacks.
///
/// agdb rejects an explicit-id select of keys an element lacks, so every value is read in one
/// pass and the unwanted ones dropped; a pass costs about the same whatever it reads. Reading
/// in id order keeps the reads close together in storage.
pub fn select_fields(
    db: &impl DbAccess,
    ids: &[DbId],
    keys: &[&str],
) -> anyhow::Result<HashMap<DbId, Fields>> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let mut ids = ids.to_vec();
    ids.sort_unstable();
    Ok(db
        .exec(QueryBuilder::select().ids(ids).query())?
        .elements
        .into_iter()
        .map(|mut element| {
            element.values.retain(|kv| {
                kv.key
                    .string()
                    .is_ok_and(|stored| keys.contains(&stored.as_str()))
            });
            (element.id, Fields(element.values))
        })
        .collect())
}

/// Result of [`collect_related_ids_by_owner`]: per-owner related IDs and a
/// deduplicated list of all related IDs across all owners (for bulk fetch).
pub(crate) struct RelatedIdsByOwner {
    pub(crate) per_owner: HashMap<DbId, Vec<DbId>>,
    pub(crate) all_ids: Vec<DbId>,
}

/// Walk outgoing edges from each owner and collect the target node IDs.
///
/// `edge_filter` is called for each edge element and should return `true` if
/// the edge qualifies (e.g. checking for an `owned` key). This lets callers
/// apply different edge predicates without duplicating the traversal logic.
pub(crate) fn collect_related_ids_by_owner(
    db: &impl DbAccess,
    owner_ids: &[DbId],
    edge_filter: impl Fn(&DbElement) -> bool,
) -> anyhow::Result<RelatedIdsByOwner> {
    let mut per_owner: HashMap<DbId, Vec<DbId>> = owner_ids
        .iter()
        .copied()
        .map(|id| (id, Vec::new()))
        .collect();
    let mut all_ids = Vec::new();
    let mut seen_all = HashSet::new();

    for owner_id in owner_ids {
        let edges = db.exec(
            QueryBuilder::select()
                .search()
                .from(*owner_id)
                .where_()
                .edge()
                .and()
                .distance(CountComparison::Equal(1))
                .query(),
        )?;
        let Some(owner_related) = per_owner.get_mut(owner_id) else {
            continue;
        };
        let mut seen_owner = HashSet::new();
        for edge in edges.elements {
            if !edge_filter(&edge) {
                continue;
            }
            let related_id = match (edge.from, edge.to) {
                (from, to) if from.0 != 0 && to.0 != 0 && from == *owner_id => Some(to),
                (from, to) if from.0 != 0 && to.0 != 0 && to == *owner_id => Some(from),
                _ => None,
            };
            let Some(related_id) = related_id else {
                continue;
            };
            if related_id.0 <= 0 || related_id == *owner_id || !seen_owner.insert(related_id) {
                continue;
            }
            owner_related.push(related_id);
            if seen_all.insert(related_id) {
                all_ids.push(related_id);
            }
        }
    }

    Ok(RelatedIdsByOwner { per_owner, all_ids })
}

fn element_has_discriminator(element: &DbElement, key: &DbValue, value: &DbValue) -> bool {
    element
        .values
        .iter()
        .any(|kv| kv.key == *key && kv.value == *value)
}

pub(crate) fn is_element_type(element: &DbElement, discriminator: &str) -> bool {
    element_has_discriminator(
        element,
        &DbValue::from("db_element_id"),
        &DbValue::from(discriminator),
    )
}

/// Fetch a single node by ID, returning `None` if the ID does not exist or the
/// node is not of the expected `DbElement` discriminator type.
pub(crate) fn fetch_typed_by_id<T: DbType<ValueType = T>>(
    db: &impl DbAccess,
    id: DbId,
    discriminator: &str,
) -> anyhow::Result<Option<T>> {
    let result = match db.exec(QueryBuilder::select().ids(id).query()) {
        Ok(result) => result,
        Err(err) if err.ty == agdb::DbErrorType::NotFound => return Ok(None),
        Err(err) => return Err(err.into()),
    };
    let Some(element) = result.elements.into_iter().next() else {
        return Ok(None);
    };
    if !is_element_type(&element, discriminator) {
        return Ok(None);
    }
    Ok(Some(T::from_db_element(element)?))
}

/// Nodes of the expected `DbElement` discriminator type whose `index` key holds `value`, up to
/// `limit` (0 for all).
fn select_typed_by_index(
    db: &impl DbAccess,
    index: &str,
    value: &str,
    discriminator: &str,
    limit: u64,
) -> anyhow::Result<Vec<DbElement>> {
    Ok(db
        .exec(
            QueryBuilder::select()
                .search()
                .index(index)
                .value(value)
                .limit(limit)
                .where_()
                .node()
                .and()
                .key("db_element_id")
                .value(discriminator)
                .query(),
        )?
        .elements)
}

/// The nodes of the expected `DbElement` discriminator type whose `index` key holds `value`.
pub(crate) fn ids_by_index(
    db: &impl DbAccess,
    index: &str,
    value: &str,
    discriminator: &str,
) -> anyhow::Result<Vec<DbId>> {
    Ok(db
        .exec(
            QueryBuilder::search()
                .index(index)
                .value(value)
                .where_()
                .node()
                .and()
                .key("db_element_id")
                .value(discriminator)
                .query(),
        )?
        .ids())
}

/// The node of the expected `DbElement` discriminator type whose `index` key holds `value` and that
/// links directly to `owner`.
pub(crate) fn find_owned_by_index(
    db: &impl DbAccess,
    index: &str,
    value: &str,
    discriminator: &str,
    owner: DbId,
) -> anyhow::Result<Option<DbId>> {
    for candidate in ids_by_index(db, index, value, discriminator)? {
        if edge_exists(db, candidate, owner)? {
            return Ok(Some(candidate));
        }
    }
    Ok(None)
}

/// Fetch the first node of the expected `DbElement` discriminator type whose `index` key holds
/// `value`, or `None` when no such node exists.
pub(crate) fn fetch_typed_by_index<T: DbType<ValueType = T>>(
    db: &impl DbAccess,
    index: &str,
    value: &str,
    discriminator: &str,
) -> anyhow::Result<Option<T>> {
    select_typed_by_index(db, index, value, discriminator, 1)?
        .into_iter()
        .next()
        .map(T::from_db_element)
        .transpose()
        .map_err(Into::into)
}

/// Fetch every node of the expected `DbElement` discriminator type whose `index` key holds
/// `value`.
pub(crate) fn fetch_all_typed_by_index<T: DbType<ValueType = T>>(
    db: &impl DbAccess,
    index: &str,
    value: &str,
    discriminator: &str,
) -> anyhow::Result<Vec<T>> {
    select_typed_by_index(db, index, value, discriminator, 0)?
        .into_iter()
        .map(|element| T::from_db_element(element).map_err(Into::into))
        .collect()
}

/// Bulk-fetch nodes by ID, filter to a single `DbElement` discriminator type,
/// and deserialize using `from_db_element`. Returns a map from `DbId` to the
/// deserialized value.
pub fn bulk_fetch_typed<T: DbType<ValueType = T>>(
    db: &impl DbAccess,
    ids: Vec<DbId>,
    discriminator: &str,
) -> anyhow::Result<HashMap<DbId, T>> {
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let key = DbValue::from("db_element_id");
    let value = DbValue::from(discriminator);
    let elements = db.exec(QueryBuilder::select().ids(ids).query())?.elements;
    let mut map: HashMap<DbId, T> = HashMap::new();
    for element in elements {
        if !element_has_discriminator(&element, &key, &value) {
            continue;
        }
        map.insert(element.id, T::from_db_element(element)?);
    }
    Ok(map)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct FailingDb(agdb::DbErrorType);

    impl DbAccess for FailingDb {
        fn exec_wrapped(
            &self,
            _query: &mut dyn crate::WrappedQuery,
        ) -> Result<agdb::QueryResult, agdb::DbError> {
            Err(agdb::DbError::db(self.0, "lookup failed"))
        }
    }

    #[derive(agdb::DbType)]
    struct TestNode {
        name: String,
    }

    /// Counts the elements its queries return.
    struct CountingDb<'a> {
        db: &'a agdb::DbAny,
        elements: std::sync::atomic::AtomicUsize,
    }

    impl DbAccess for CountingDb<'_> {
        fn exec_wrapped(
            &self,
            query: &mut dyn crate::WrappedQuery,
        ) -> Result<agdb::QueryResult, agdb::DbError> {
            let result = self.db.exec_wrapped(query)?;
            self.elements
                .fetch_add(result.elements.len(), std::sync::atomic::Ordering::Relaxed);
            Ok(result)
        }
    }

    #[test]
    fn an_edge_of_a_node_with_many_is_found_without_reading_them_all() -> anyhow::Result<()> {
        let mut db = crate::test_db::new_test_db()?;
        let library = crate::test_db::insert_library(&mut db, "Music", "/music")?;
        let mut releases = Vec::new();
        for index in 0..300 {
            let release = crate::fixtures::insert_release(&mut db, &format!("Release {index}"))?;
            assert!(ensure_owned_edge(&mut db, library, release)?);
            assert!(!ensure_owned_edge(&mut db, library, release)?);
            releases.push(release);
        }
        let unowned = crate::fixtures::insert_release(&mut db, "Unowned")?;

        let counting = CountingDb {
            db: &db,
            elements: Default::default(),
        };
        for &release in &releases {
            assert!(edge_exists(&counting, library, release)?);
            assert!(!edge_exists(&counting, release, library)?);
        }
        assert!(!edge_exists(&counting, library, unowned)?);
        assert!(counting.elements.into_inner() < 20 * releases.len());
        assert_eq!(direct_edges_from(&db, library)?.len(), releases.len());
        Ok(())
    }

    #[test]
    fn edges_to_targets_are_the_same_read_from_either_side() -> anyhow::Result<()> {
        let mut db = crate::test_db::new_test_db()?;
        let user = crate::test_db::insert_user(&mut db, "user")?;
        let other = crate::test_db::insert_user(&mut db, "other")?;
        let node = ensure_user_node(&mut db, user, "Entries")?;
        let other_node = ensure_user_node(&mut db, other, "Entries")?;
        let connect = |db: &mut agdb::DbAny, from: DbId, to: DbId, value: u64| {
            db.exec_mut(
                QueryBuilder::insert()
                    .edges()
                    .from(from)
                    .to(to)
                    .values_uniform([("value", value).into()])
                    .query(),
            )
        };
        let mut targets = Vec::new();
        for value in 0..60 {
            let target = crate::fixtures::insert_track(&mut db, &format!("Track {value}"))?;
            connect(&mut db, node, target, value)?;
            connect(&mut db, other_node, target, 1_000)?;
            targets.push(target);
        }
        let unconnected = crate::fixtures::insert_track(&mut db, "Unconnected")?;
        connect(&mut db, other_node, unconnected, 1_000)?;
        let deleted = crate::fixtures::insert_track(&mut db, "Deleted")?;
        db.exec_mut(QueryBuilder::remove().ids(deleted).query())?;
        let every = select_edges_from(&db, node)?;
        let edge_to = |target: DbId| every.iter().find(|edge| edge.to == target).cloned();

        let few = [targets[3], unconnected, targets[3]];
        let read = select_edges_to(&db, node, few)?;
        assert_eq!(read.targets, Some(HashSet::from(few)));
        assert_eq!(read.edges, vec![edge_to(targets[3]).expect("edge")]);

        let mut many = targets.clone();
        many.push(unconnected);
        let read = select_edges_to(&db, node, many)?;
        assert_eq!(read.targets, None, "every edge is cheaper to read");
        assert_eq!(read.edges, every);

        for value in 0..400 {
            connect(&mut db, other_node, targets[5], value)?;
        }
        for (asked, from_targets) in [
            (vec![targets[4]], true),
            (vec![targets[4], targets[5]], false),
            (vec![targets[4], deleted], false),
        ] {
            let read = select_edges_to(&db, node, asked.iter().copied())?;
            assert_eq!(read.targets.is_some(), from_targets, "{asked:?}");
            let found = user_edges_to(&db, user, "Entries", &asked)?;
            for target in asked {
                let found = found.iter().find(|edge| edge.to == target).cloned();
                assert_eq!(found, edge_to(target));
                assert_eq!(user_edge_to(&db, user, "Entries", target)?, edge_to(target));
            }
            assert!(found.len() <= 2, "only the edges asked for");
        }
        Ok(())
    }

    #[test]
    fn typed_lookup_only_treats_not_found_as_missing() {
        assert!(
            fetch_typed_by_id::<TestNode>(
                &FailingDb(agdb::DbErrorType::NotFound),
                DbId(1),
                "TestNode"
            )
            .unwrap()
            .is_none()
        );
        let error = fetch_typed_by_id::<TestNode>(
            &FailingDb(agdb::DbErrorType::TypeError),
            DbId(1),
            "TestNode",
        )
        .err()
        .expect("non-missing error must propagate");
        assert_eq!(
            error.downcast_ref::<agdb::DbError>().unwrap().ty,
            agdb::DbErrorType::TypeError
        );
    }

    #[derive(agdb::DbElement)]
    struct IndexedNode {
        db_id: Option<DbId>,
        lookup_key: String,
    }

    #[derive(agdb::DbElement)]
    struct OtherNode {
        lookup_key: String,
    }

    #[test]
    fn typed_index_lookup_skips_edges_and_other_types() -> anyhow::Result<()> {
        let db = super::super::test_db::new_test_db()?;
        db.exec_mut(QueryBuilder::insert().index("lookup_key").query())?;
        let other = db
            .exec_mut(
                QueryBuilder::insert()
                    .element(&OtherNode {
                        lookup_key: "shared".to_string(),
                    })
                    .query(),
            )?
            .ids()[0];
        let wanted = db
            .exec_mut(
                QueryBuilder::insert()
                    .element(&IndexedNode {
                        db_id: None,
                        lookup_key: "shared".to_string(),
                    })
                    .query(),
            )?
            .ids()[0];
        db.exec_mut(
            QueryBuilder::insert()
                .edges()
                .from(other)
                .to(wanted)
                .values_uniform([("lookup_key", "shared").into()])
                .query(),
        )?;

        let found: Option<IndexedNode> =
            fetch_typed_by_index(&db, "lookup_key", "shared", "IndexedNode")?;
        assert_eq!(found.and_then(|node| node.db_id), Some(wanted));

        let all: Vec<IndexedNode> =
            fetch_all_typed_by_index(&db, "lookup_key", "shared", "IndexedNode")?;
        assert_eq!(
            all.into_iter().map(|node| node.db_id).collect::<Vec<_>>(),
            vec![Some(wanted)]
        );
        Ok(())
    }
}
