// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use crate::DbAccessMut;

use std::collections::{
    HashMap,
    HashSet,
};

use agdb::{
    CountComparison,
    DbElement,
    DbId,
    DbValue,
    QueryBuilder,
};

use serde::{
    Deserialize,
    Serialize,
};

use super::DbAccess;

/// Each user has one node of this type, with the edges to what they bookmarked.
const NODE_KIND: &str = "Bookmarks";
const POSITION_KEY: &str = "bookmark_position_ms";
const COMMENT_KEY: &str = "bookmark_comment";
const CREATED_AT_KEY: &str = "bookmark_created_at_ms";
const UPDATED_AT_KEY: &str = "bookmark_updated_at_ms";

/// The most characters a bookmark comment holds.
pub const MAX_COMMENT_CHARS: usize = 1000;

/// A user's saved place in a track.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bookmark {
    pub position_ms: u64,
    pub comment: Option<String>,
    pub created_at_ms: i64,
    /// When the bookmark was last set.
    pub updated_at_ms: i64,
}

/// Sets the user's bookmark of the target, keeping when it was first created, and returns it as
/// stored. An empty comment is stored as none.
pub fn upsert(
    db: &mut impl DbAccessMut,
    user_db_id: DbId,
    target_db_id: DbId,
    position_ms: u64,
    comment: Option<&str>,
    now_ms: i64,
) -> anyhow::Result<Bookmark> {
    let comment = comment.filter(|comment| !comment.is_empty());
    if comment.is_some_and(|comment| comment.chars().count() > MAX_COMMENT_CHARS) {
        anyhow::bail!(
            "db::bookmarks::upsert invariant: comment exceeds {MAX_COMMENT_CHARS} characters"
        );
    }
    let node = super::graph::ensure_user_node(db, user_db_id, NODE_KIND)?;
    let (edge_id, created_at_ms) = match find_bookmark_edge(db, node, target_db_id)? {
        Some(element) => {
            let created_at_ms = parse_bookmark(&element).map_or(now_ms, |b| b.created_at_ms);
            (element.id, created_at_ms)
        }
        None => (
            db.exec_mut(
                QueryBuilder::insert()
                    .edges()
                    .from(node)
                    .to(target_db_id)
                    .query(),
            )?
            .ids()[0],
            now_ms,
        ),
    };
    let bookmark = Bookmark {
        position_ms,
        comment: comment.map(str::to_string),
        created_at_ms,
        updated_at_ms: now_ms,
    };
    write_values(db, edge_id, &bookmark)?;
    Ok(bookmark)
}

fn write_values(
    db: &mut impl DbAccessMut,
    edge_id: DbId,
    bookmark: &Bookmark,
) -> anyhow::Result<()> {
    let mut values = vec![
        (POSITION_KEY, bookmark.position_ms).into(),
        (CREATED_AT_KEY, bookmark.created_at_ms).into(),
        (UPDATED_AT_KEY, bookmark.updated_at_ms).into(),
    ];
    match &bookmark.comment {
        Some(comment) => values.push((COMMENT_KEY, comment.as_str()).into()),
        None => {
            db.exec_mut(
                QueryBuilder::remove()
                    .values([COMMENT_KEY])
                    .ids(edge_id)
                    .query(),
            )?;
        }
    }
    db.exec_mut(
        QueryBuilder::insert()
            .values_uniform(values)
            .ids(edge_id)
            .query(),
    )?;
    Ok(())
}

pub fn get(
    db: &impl DbAccess,
    user_db_id: DbId,
    target_db_id: DbId,
) -> anyhow::Result<Option<Bookmark>> {
    Ok(read_user_bookmark_edges(db, user_db_id)?
        .iter()
        .find(|element| element.to == target_db_id)
        .and_then(parse_bookmark))
}

/// The user's bookmarks of the targets; targets without one are absent.
pub fn for_targets(
    db: &impl DbAccess,
    user_db_id: DbId,
    target_db_ids: &[DbId],
) -> anyhow::Result<HashMap<DbId, Bookmark>> {
    if target_db_ids.is_empty() {
        return Ok(HashMap::new());
    }
    let requested: HashSet<DbId> = target_db_ids.iter().copied().collect();
    Ok(read_user_bookmark_edges(db, user_db_id)?
        .into_iter()
        .filter(|element| requested.contains(&element.to))
        .filter_map(|element| Some((element.to, parse_bookmark(&element)?)))
        .collect())
}

/// When the user last changed each of their bookmarks, keyed by target.
pub fn updated_at(db: &impl DbAccess, user_db_id: DbId) -> anyhow::Result<HashMap<DbId, i64>> {
    Ok(read_user_bookmark_edges(db, user_db_id)?
        .into_iter()
        .filter_map(|element| Some((element.to, parse_bookmark(&element)?.updated_at_ms)))
        .collect())
}

/// The targets the user bookmarked.
pub fn target_ids(db: &impl DbAccess, user_db_id: DbId) -> anyhow::Result<HashSet<DbId>> {
    Ok(updated_at(db, user_db_id)?.into_keys().collect())
}

/// Idempotent.
pub fn remove(
    db: &mut impl DbAccessMut,
    user_db_id: DbId,
    target_db_id: DbId,
) -> anyhow::Result<bool> {
    let Some(node) = super::graph::user_node(db, user_db_id, NODE_KIND)? else {
        return Ok(false);
    };
    let Some(element) = find_bookmark_edge(db, node, target_db_id)? else {
        return Ok(false);
    };
    db.exec_mut(QueryBuilder::remove().ids(element.id).query())?;
    Ok(true)
}

/// Moves the bookmarks of `from` onto `to`. A user who bookmarked both keeps the bookmark they
/// changed last, created at the earlier of the two times.
pub fn retarget(db: &mut impl DbAccessMut, from: DbId, to: DbId) -> anyhow::Result<()> {
    for element in read_inbound_bookmark_edges(db, from)? {
        let Some(moved) = parse_bookmark(&element) else {
            continue;
        };
        let node = element.from;
        let kept = find_bookmark_edge(db, node, to)?;
        db.exec_mut(QueryBuilder::remove().ids(element.id).query())?;
        let (edge_id, bookmark) = match kept {
            Some(kept) => {
                let Some(existing) = parse_bookmark(&kept) else {
                    continue;
                };
                let created_at_ms = existing.created_at_ms.min(moved.created_at_ms);
                let newest = if moved.updated_at_ms > existing.updated_at_ms {
                    moved
                } else {
                    existing
                };
                (
                    kept.id,
                    Bookmark {
                        created_at_ms,
                        ..newest
                    },
                )
            }
            None => (
                db.exec_mut(QueryBuilder::insert().edges().from(node).to(to).query())?
                    .ids()[0],
                moved,
            ),
        };
        write_values(db, edge_id, &bookmark)?;
    }
    Ok(())
}

pub(crate) fn remove_for_user(db: &mut impl DbAccessMut, user_db_id: DbId) -> anyhow::Result<()> {
    super::graph::remove_user_node(db, user_db_id, NODE_KIND)
}

pub(crate) fn remove_inbound_for_target(
    db: &mut impl DbAccessMut,
    target_db_id: DbId,
) -> anyhow::Result<()> {
    let edge_ids: Vec<DbId> = read_inbound_bookmark_edges(db, target_db_id)?
        .into_iter()
        .map(|element| element.id)
        .collect();
    if !edge_ids.is_empty() {
        db.exec_mut(QueryBuilder::remove().ids(edge_ids).query())?;
    }
    Ok(())
}

fn find_bookmark_edge(
    db: &impl DbAccess,
    node: DbId,
    target_db_id: DbId,
) -> anyhow::Result<Option<DbElement>> {
    Ok(super::graph::select_edges_from(db, node)?
        .into_iter()
        .find(|element| element.to == target_db_id))
}

fn read_user_bookmark_edges(
    db: &impl DbAccess,
    user_db_id: DbId,
) -> anyhow::Result<Vec<DbElement>> {
    match super::graph::user_node(db, user_db_id, NODE_KIND)? {
        Some(node) => super::graph::select_edges_from(db, node),
        None => Ok(Vec::new()),
    }
}

fn read_inbound_bookmark_edges(
    db: &impl DbAccess,
    target_db_id: DbId,
) -> anyhow::Result<Vec<DbElement>> {
    let result = db.exec(
        QueryBuilder::select()
            .search()
            .to(target_db_id)
            .where_()
            .edge()
            .and()
            .distance(CountComparison::Equal(1))
            .end_where()
            .query(),
    )?;
    Ok(result
        .elements
        .into_iter()
        .filter(|element| element.to == target_db_id && element_is_bookmark(element))
        .collect())
}

fn element_is_bookmark(element: &DbElement) -> bool {
    element.id.0 < 0
        && element
            .values
            .iter()
            .any(|kv| matches!(&kv.key, DbValue::String(key) if key == POSITION_KEY))
}

fn parse_bookmark(element: &DbElement) -> Option<Bookmark> {
    let mut position_ms = None;
    let mut comment = None;
    let mut created_at_ms = None;
    let mut updated_at_ms = None;
    for kv in &element.values {
        let DbValue::String(key) = &kv.key else {
            continue;
        };
        match (key.as_str(), &kv.value) {
            (POSITION_KEY, DbValue::U64(value)) => position_ms = Some(*value),
            (COMMENT_KEY, DbValue::String(value)) => comment = Some(value.clone()),
            (CREATED_AT_KEY, DbValue::I64(value)) => created_at_ms = Some(*value),
            (UPDATED_AT_KEY, DbValue::I64(value)) => updated_at_ms = Some(*value),
            _ => {}
        }
    }
    Some(Bookmark {
        position_ms: position_ms?,
        comment,
        created_at_ms: created_at_ms?,
        updated_at_ms: updated_at_ms?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_db::new_test_db;

    fn create_node(db: &mut impl DbAccessMut) -> anyhow::Result<DbId> {
        Ok(db
            .exec_mut(QueryBuilder::insert().nodes().count(1).query())?
            .ids()[0])
    }

    #[test]
    fn upsert_keeps_created_at_and_replaces_position_and_comment() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user = create_node(&mut db)?;
        let target = create_node(&mut db)?;

        upsert(&mut db, user, target, 1_000, Some("intro"), 100)?;
        let stored = upsert(&mut db, user, target, 2_000, None, 200)?;

        assert_eq!(
            stored,
            Bookmark {
                position_ms: 2_000,
                comment: None,
                created_at_ms: 100,
                updated_at_ms: 200,
            }
        );
        assert_eq!(get(&db, user, target)?, Some(stored));
        assert_eq!(target_ids(&db, user)?, HashSet::from([target]));
        Ok(())
    }

    #[test]
    fn comment_past_the_cap_is_refused() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user = create_node(&mut db)?;
        let target = create_node(&mut db)?;
        let at_cap = "é".repeat(MAX_COMMENT_CHARS);

        upsert(&mut db, user, target, 0, Some(&at_cap), 100)?;
        assert!(upsert(&mut db, user, target, 0, Some(&format!("{at_cap}a")), 200).is_err());
        assert_eq!(get(&db, user, target)?.unwrap().comment, Some(at_cap));
        Ok(())
    }

    #[test]
    fn for_targets_returns_only_the_users_requested_bookmarks() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_a = create_node(&mut db)?;
        let user_b = create_node(&mut db)?;
        let first = create_node(&mut db)?;
        let second = create_node(&mut db)?;
        let unrequested = create_node(&mut db)?;
        upsert(&mut db, user_a, first, 10, None, 100)?;
        upsert(&mut db, user_a, unrequested, 20, None, 100)?;
        upsert(&mut db, user_b, second, 30, None, 100)?;
        db.exec_mut(
            QueryBuilder::insert()
                .edges()
                .from(user_a)
                .to(second)
                .query(),
        )?;

        assert!(for_targets(&db, user_a, &[])?.is_empty());
        let found = for_targets(&db, user_a, &[first, second])?;
        assert_eq!(found.keys().copied().collect::<Vec<_>>(), vec![first]);
        assert_eq!(found[&first].position_ms, 10);
        Ok(())
    }

    #[test]
    fn remove_is_idempotent_and_cleanup_only_removes_bookmark_edges() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user = create_node(&mut db)?;
        let other = create_node(&mut db)?;
        let target = create_node(&mut db)?;
        upsert(&mut db, user, target, 10, None, 100)?;

        assert!(remove(&mut db, user, target)?);
        assert!(!remove(&mut db, user, target)?);

        upsert(&mut db, user, target, 10, None, 100)?;
        upsert(&mut db, other, target, 10, None, 100)?;
        let unrelated_edge = db
            .exec_mut(QueryBuilder::insert().edges().from(user).to(target).query())?
            .ids()[0];
        remove_for_user(&mut db, user)?;
        assert!(get(&db, user, target)?.is_none());
        assert!(get(&db, other, target)?.is_some());
        remove_inbound_for_target(&mut db, target)?;
        assert!(get(&db, other, target)?.is_none());
        assert_eq!(
            db.exec(QueryBuilder::select().ids(unrelated_edge).query())?
                .elements
                .len(),
            1,
        );
        Ok(())
    }

    #[test]
    fn retargeting_moves_bookmarks_and_keeps_one_of_a_user_with_both() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let both = create_node(&mut db)?;
        let from_only = create_node(&mut db)?;
        let to_only = create_node(&mut db)?;
        let from = create_node(&mut db)?;
        let to = create_node(&mut db)?;
        upsert(&mut db, both, to, 1_000, Some("older"), 10)?;
        upsert(&mut db, both, from, 2_000, None, 20)?;
        upsert(&mut db, from_only, from, 3_000, Some("moved"), 7)?;
        upsert(&mut db, to_only, to, 4_000, None, 8)?;

        db.transaction_mut(|t| retarget(t, from, to))?;

        let bookmark =
            |position_ms, comment: Option<&str>, created_at_ms, updated_at_ms| Bookmark {
                position_ms,
                comment: comment.map(str::to_string),
                created_at_ms,
                updated_at_ms,
            };
        for (user, expected) in [
            (both, bookmark(2_000, None, 10, 20)),
            (from_only, bookmark(3_000, Some("moved"), 7, 7)),
            (to_only, bookmark(4_000, None, 8, 8)),
        ] {
            assert_eq!(read_user_bookmark_edges(&db, user)?.len(), 1);
            assert_eq!(get(&db, user, to)?, Some(expected));
        }
        assert!(read_inbound_bookmark_edges(&db, from)?.is_empty());
        assert_eq!(read_inbound_bookmark_edges(&db, to)?.len(), 3);
        Ok(())
    }
}
