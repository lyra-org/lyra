// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! A user's word that entities are distinct: releases a suggested merge named, or the copies a
//! split took apart. A `Dismissal` node reaches each of its members by an edge, and nothing merges
//! or folds the members of one by itself again. A dismissal left with fewer than two members says
//! nothing, so the write removing a member collects it.

use crate::DbAccessMut;

use std::collections::BTreeSet;

use agdb::{
    DbElement,
    DbId,
    QueryBuilder,
};

use super::DbAccess;

#[derive(DbElement, Clone, Debug)]
pub struct Dismissal {
    pub db_id: Option<DbId>,
    pub dismissed_at_ms: u64,
}

/// The dismissals naming `member`.
pub fn of_member(db: &impl DbAccess, member: DbId) -> anyhow::Result<Vec<DbId>> {
    super::graph::inbound_neighbor_ids(db, member, "Dismissal")
}

/// The members of `dismissal`.
pub fn members(db: &impl DbAccess, dismissal: DbId) -> anyhow::Result<BTreeSet<DbId>> {
    Ok(super::graph::direct_edges_from(db, dismissal)?
        .into_iter()
        .map(|edge| edge.to)
        .collect())
}

/// The dismissals naming every one of `members`.
pub fn covering(db: &impl DbAccess, members: &[DbId]) -> anyhow::Result<Vec<DbId>> {
    let Some((&first, rest)) = members.split_first() else {
        return Ok(Vec::new());
    };
    let mut covering = Vec::new();
    for dismissal in of_member(db, first)? {
        let named = self::members(db, dismissal)?;
        if rest.iter().all(|member| named.contains(member)) {
            covering.push(dismissal);
        }
    }
    Ok(covering)
}

/// Whether a dismissal names every one of `members`.
pub fn dismissed(db: &impl DbAccess, members: &[DbId]) -> anyhow::Result<bool> {
    Ok(!covering(db, members)?.is_empty())
}

/// Records that `members`, two or more, are distinct, unless a dismissal already names them all.
pub fn dismiss(db: &mut impl DbAccessMut, members: &[DbId], now_ms: u64) -> anyhow::Result<()> {
    let members = members.iter().copied().collect::<BTreeSet<_>>();
    anyhow::ensure!(members.len() > 1, "a dismissal names at least two entities");
    let members = members.into_iter().collect::<Vec<_>>();
    if dismissed(db, &members)? {
        return Ok(());
    }
    let dismissal = db
        .exec_mut(
            QueryBuilder::insert()
                .element(&Dismissal {
                    db_id: None,
                    dismissed_at_ms: now_ms,
                })
                .query(),
        )?
        .ids()[0];
    db.exec_mut(
        QueryBuilder::insert()
            .edges()
            .from(dismissal)
            .to(members.as_slice())
            .query(),
    )?;
    Ok(())
}

/// Removes the dismissals naming every one of `members`. Returns whether there was one.
pub fn restore(db: &mut impl DbAccessMut, members: &[DbId]) -> anyhow::Result<bool> {
    let covering = covering(db, members)?;
    if covering.is_empty() {
        return Ok(false);
    }
    db.exec_mut(QueryBuilder::remove().ids(covering).query())?;
    Ok(true)
}

/// Hands the dismissals naming `from` to `to`, as `from` merges into it: each names `to` in its
/// place, but one naming both, which the merge overrides, only loses `from`, and one naming what
/// another already names goes.
pub fn hand_over(db: &mut impl DbAccessMut, from: DbId, to: DbId) -> anyhow::Result<()> {
    let mut dismissals = of_member(db, from)?;
    let mut repeated = Vec::new();
    for &dismissal in &dismissals {
        let mut named = members(db, dismissal)?;
        named.remove(&from);
        let named_to = !named.insert(to);
        let mut alike = false;
        for other in of_member(db, to)? {
            if other != dismissal && members(db, other)? == named {
                alike = true;
                break;
            }
        }
        if alike {
            repeated.push(dismissal);
            continue;
        }
        super::graph::remove_edges_between(db, dismissal, from)?;
        if !named_to {
            db.exec_mut(
                QueryBuilder::insert()
                    .edges()
                    .from(dismissal)
                    .to(to)
                    .query(),
            )?;
        }
    }
    if !repeated.is_empty() {
        dismissals.retain(|dismissal| !repeated.contains(dismissal));
        db.exec_mut(QueryBuilder::remove().ids(repeated).query())?;
    }
    collect(db, &dismissals)
}

/// The dismissals naming any of `ids`, for [`collect`] once they are removed.
pub(crate) fn around(db: &impl DbAccess, ids: &[DbId]) -> anyhow::Result<Vec<DbId>> {
    let mut dismissals = Vec::new();
    for &id in ids {
        dismissals.extend(of_member(db, id)?);
    }
    dismissals.sort_unstable();
    dismissals.dedup();
    Ok(dismissals)
}

/// Removes the dismissals among `dismissals` left naming fewer than two members.
pub(crate) fn collect(db: &mut impl DbAccessMut, dismissals: &[DbId]) -> anyhow::Result<()> {
    let mut emptied = Vec::new();
    for &dismissal in dismissals {
        if !super::graph::is_kind(db, dismissal, "Dismissal")? {
            continue;
        }
        if members(db, dismissal)?.len() < 2 {
            emptied.push(dismissal);
        }
    }
    if !emptied.is_empty() {
        db.exec_mut(QueryBuilder::remove().ids(emptied).query())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::insert_release;
    use crate::test_db::new_test_db;

    #[test]
    fn a_dismissal_covers_its_members_until_one_goes() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let [first, second, third] = [
            insert_release(&mut db, "One")?,
            insert_release(&mut db, "Two")?,
            insert_release(&mut db, "Three")?,
        ];
        db.transaction_mut(|t| dismiss(t, &[first, second], 1))?;
        db.transaction_mut(|t| dismiss(t, &[second, first], 2))?;

        assert!(dismissed(&db, &[second, first])?);
        assert!(!dismissed(&db, &[first, second, third])?, "a third is new");
        assert_eq!(
            of_member(&db, first)?.len(),
            1,
            "dismissing again adds none"
        );

        db.transaction_mut(|t| crate::metadata::cascade_remove_entities(t, &[second]))?;
        assert!(of_member(&db, first)?.is_empty(), "one member says nothing");

        db.transaction_mut(|t| dismiss(t, &[first, third], 3))?;
        assert!(db.transaction_mut(|t| restore(t, &[third, first]))?);
        assert!(!dismissed(&db, &[first, third])?);
        Ok(())
    }

    #[test]
    fn a_merged_members_dismissals_pass_to_what_it_merged_into() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let [kept, merged, other] = [
            insert_release(&mut db, "Kept")?,
            insert_release(&mut db, "Merged")?,
            insert_release(&mut db, "Other")?,
        ];
        db.transaction_mut(|t| dismiss(t, &[merged, other], 1))?;
        db.transaction_mut(|t| dismiss(t, &[merged, kept], 2))?;

        db.transaction_mut(|t| hand_over(t, merged, kept))?;

        assert!(dismissed(&db, &[kept, other])?);
        assert!(of_member(&db, merged)?.is_empty());
        assert_eq!(
            of_member(&db, kept)?.len(),
            1,
            "the dismissal the merge overrode went"
        );
        Ok(())
    }

    #[test]
    fn dismissals_a_merge_makes_alike_become_one() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let [kept, merged, other] = [
            insert_release(&mut db, "Kept")?,
            insert_release(&mut db, "Merged")?,
            insert_release(&mut db, "Other")?,
        ];
        db.transaction_mut(|t| dismiss(t, &[kept, other], 1))?;
        db.transaction_mut(|t| dismiss(t, &[merged, other], 2))?;

        db.transaction_mut(|t| hand_over(t, merged, kept))?;

        assert!(dismissed(&db, &[kept, other])?);
        assert_eq!(of_member(&db, other)?.len(), 1);
        Ok(())
    }
}
