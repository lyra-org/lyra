// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Which entities external IDs link as duplicates of one another.

use std::collections::{
    BTreeMap,
    BTreeSet,
    HashMap,
    HashSet,
};
use std::fmt;

use agdb::DbId;
use lyra_db::IdSource;
use lyra_db::external_ids::{
    ExternalId,
    ExternalIdAlias,
};

/// One external ID value, as a provider names it.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct IdKey {
    pub(crate) provider_id: String,
    pub(crate) id_type: String,
    value: String,
}

impl fmt::Debug for IdKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}:{}", self.provider_id, self.id_type, self.value)
    }
}

/// Entities linked through any chain of shared external IDs.
#[derive(Default)]
pub(crate) struct LinkedComponent<'a> {
    pub(crate) ids: Vec<DbId>,
    pub(crate) keys: Vec<&'a IdKey>,
}

/// The values entities hold for one ID type that names exactly one entity.
#[derive(Clone, Debug, Default)]
struct IdValues {
    values: BTreeSet<String>,
    /// The values a user set, which outrank every provider.
    manual: BTreeSet<String>,
}

impl IdValues {
    fn extend(&mut self, other: IdValues) {
        self.values.extend(other.values);
        self.manual.extend(other.manual);
    }

    /// Whether these values and the ones `others` hold together name different entities, so the
    /// entities holding them cannot be one: they share no value, or a manual value on one side is
    /// none of the other side's values.
    fn conflicts_with(&self, others: &[&IdValues]) -> bool {
        let none_shares = |own: &BTreeSet<String>, theirs: fn(&IdValues) -> &BTreeSet<String>| {
            others.iter().all(|other| own.is_disjoint(theirs(other)))
        };
        let others_manual = others.iter().any(|other| !other.manual.is_empty());
        let manual_differs = others_manual
            && !self.manual.is_empty()
            && none_shares(&self.manual, |other| &other.manual);
        manual_differs
            || (others_manual && none_shares(&self.values, |other| &other.manual))
            || (!self.manual.is_empty() && none_shares(&self.manual, |other| &other.values))
            || none_shares(&self.values, |other| &other.values)
    }
}

/// The `(provider_id, id_type)` pairs the loaded providers declare for one
/// entity type.
#[derive(Default)]
pub(crate) struct DeclaredIds {
    /// The pairs whose value names exactly one entity.
    unique: HashSet<(String, String)>,
    /// Every declared pair, unique or not.
    all: HashSet<(String, String)>,
}

impl DeclaredIds {
    pub(crate) fn new(unique: HashSet<(String, String)>, all: HashSet<(String, String)>) -> Self {
        let all = all.union(&unique).cloned().collect();
        Self { unique, all }
    }

    /// Only `pairs`, each declared unique.
    #[cfg(test)]
    pub(crate) fn unique<'a>(pairs: impl IntoIterator<Item = (&'a str, &'a str)>) -> Self {
        let unique: HashSet<(String, String)> = pairs
            .into_iter()
            .map(|(provider_id, id_type)| (provider_id.to_string(), id_type.to_string()))
            .collect();
        Self::new(unique, HashSet::new())
    }

    /// These pairs and `pairs`, declared but not unique.
    #[cfg(test)]
    pub(crate) fn and_non_unique<'a>(
        mut self,
        pairs: impl IntoIterator<Item = (&'a str, &'a str)>,
    ) -> Self {
        self.all.extend(
            pairs
                .into_iter()
                .map(|(provider_id, id_type)| (provider_id.to_string(), id_type.to_string())),
        );
        self
    }

    pub(crate) fn has_unique(&self) -> bool {
        !self.unique.is_empty()
    }
}

/// The external IDs of the entities a dedup run considers.
#[derive(Default)]
pub(crate) struct LinkedIds {
    groups: BTreeMap<IdKey, Vec<DbId>>,
    /// Each entity's values for the ID types that name exactly one entity.
    identities: HashMap<DbId, BTreeMap<(String, String), IdValues>>,
}

impl LinkedIds {
    /// Records an ID that names exactly one entity, by its effective value:
    /// a resolved value beneath a manual one is what the user overrode, so it
    /// neither links nor conflicts. Entities holding the same value link when
    /// `links` is set; different values can keep them apart. Empty values say
    /// nothing.
    pub(crate) fn add(
        &mut self,
        entity: DbId,
        provider_id: &str,
        id_type: &str,
        value: &str,
        source: IdSource,
        links: bool,
    ) {
        let value = value.trim();
        if value.is_empty() {
            return;
        }
        let values = self
            .identities
            .entry(entity)
            .or_default()
            .entry((provider_id.to_string(), id_type.to_string()))
            .or_default();
        values.values.insert(value.to_string());
        if source == IdSource::Manual {
            values.manual.insert(value.to_string());
        }
        if links {
            self.groups
                .entry(IdKey {
                    provider_id: provider_id.to_string(),
                    id_type: id_type.to_string(),
                    value: value.to_string(),
                })
                .or_default()
                .push(entity);
        }
    }

    /// Records `external_id` when it tells which entity holds it: a value of a
    /// unique pair, which links when `links` is set, or a manual value of a
    /// pair no loaded provider declares. That provider may only be missing,
    /// so its manual value keeps entities apart but links none.
    pub(crate) fn add_external_id(
        &mut self,
        entity: DbId,
        external_id: &ExternalId,
        declared: &DeclaredIds,
        links: bool,
    ) {
        let pair = (external_id.provider_id.clone(), external_id.id_type.clone());
        let unique = declared.unique.contains(&pair);
        if !unique && (external_id.source != IdSource::Manual || declared.all.contains(&pair)) {
            return;
        }
        self.add(
            entity,
            &external_id.provider_id,
            &external_id.id_type,
            &external_id.id_value,
            external_id.source,
            unique && links,
        );
    }

    /// Records a kept value as a resolved one of the pair it was kept for, when that pair names
    /// exactly one entity, so its holder links with a new entity holding the value.
    pub(crate) fn add_alias(
        &mut self,
        entity: DbId,
        alias: &ExternalIdAlias,
        declared: &DeclaredIds,
        links: bool,
    ) {
        let pair = (alias.provider_id.clone(), alias.id_type.clone());
        if declared.unique.contains(&pair) {
            self.add(
                entity,
                &alias.provider_id,
                &alias.id_type,
                &alias.id_value,
                IdSource::Resolved,
                links,
            );
        }
    }

    /// Joins the entities that share an ID into components, so each component
    /// picks one winner however its IDs are ordered. A join is skipped when
    /// the two sides hold different values of any ID type naming exactly one
    /// entity, whichever provider declares it and however it ranks, or when a
    /// manual value on one side is none of the other's values of its type: a
    /// merge cannot be undone, while a missed one leaves a visible duplicate,
    /// which a merge suggestion offers. Single-member components are left out.
    pub(crate) fn components(&self) -> Vec<LinkedComponent<'_>> {
        self.components_of(&self.join(true).0)
    }

    /// Joins the entities that share an ID into components whatever their other IDs say, for a
    /// caller that keeps the ones that conflict apart as it pairs them, by [`Self::conflict`].
    pub(crate) fn linked_components(&self) -> Vec<LinkedComponent<'_>> {
        self.components_of(&self.join(false).0)
    }

    /// Whether `entity` holds values naming another entity than the ones `group`, entities that
    /// are one, hold together, as [`Self::components`] tells for a join.
    pub(crate) fn conflict(&self, group: &[DbId], entity: DbId) -> bool {
        let Some(own) = self.identities.get(&entity) else {
            return false;
        };
        own.iter().any(|(id_type, values)| {
            let held: Vec<&IdValues> = group
                .iter()
                .filter_map(|member| self.identities.get(member)?.get(id_type))
                .collect();
            !held.is_empty() && values.conflicts_with(&held)
        })
    }

    /// The IDs among `keys` that link `entity` directly to any of `group`.
    pub(crate) fn shared<'a>(
        &'a self,
        keys: &'a [&'a IdKey],
        group: &'a [DbId],
        entity: DbId,
    ) -> impl Iterator<Item = &'a IdKey> + 'a {
        keys.iter().copied().filter(move |&key| {
            self.groups.get(key).is_some_and(|ids| {
                ids.contains(&entity) && group.iter().any(|member| ids.contains(member))
            })
        })
    }

    fn components_of(&self, parents: &HashMap<DbId, DbId>) -> Vec<LinkedComponent<'_>> {
        let mut components: BTreeMap<DbId, LinkedComponent<'_>> = BTreeMap::new();
        for (key, ids) in &self.groups {
            for &id in ids {
                let component = components.entry(root(parents, id)).or_default();
                if component.keys.last() != Some(&key) {
                    component.keys.push(key);
                }
                component.ids.push(id);
            }
        }
        components
            .into_values()
            .filter_map(|mut component| {
                component.ids.sort();
                component.ids.dedup();
                (component.ids.len() > 1).then_some(component)
            })
            .collect()
    }

    /// The pairs of entities that share an ID but that [`Self::components`] keeps apart, as other
    /// IDs of theirs conflict. Each pair comes once, its lower ID first.
    pub(crate) fn conflicting_pairs(&self) -> BTreeSet<(DbId, DbId)> {
        self.join(true).1
    }

    /// The union-find of [`Self::components`], and the pairs it refused to join, or, without
    /// `apart`, of [`Self::linked_components`].
    fn join(&self, apart: bool) -> (HashMap<DbId, DbId>, BTreeSet<(DbId, DbId)>) {
        let mut conflicts = BTreeSet::new();
        let mut parents: HashMap<DbId, DbId> = HashMap::new();
        let mut root_identities = self.identities.clone();
        for (key, ids) in &self.groups {
            // Every pair, so members that conflict with one another can each
            // still join the rest.
            let pairs = ids
                .iter()
                .enumerate()
                .flat_map(|(index, &first)| ids[index + 1..].iter().map(move |&id| (first, id)));
            for (first, id) in pairs {
                let (first_root, id_root) = (root(&parents, first), root(&parents, id));
                if first_root == id_root {
                    continue;
                }
                let conflict = root_identities.get(&first_root).and_then(|first_ids| {
                    root_identities
                        .get(&id_root)?
                        .iter()
                        .find_map(|(id_type, values)| {
                            let first_values = first_ids.get(id_type)?;
                            values.conflicts_with(&[first_values]).then_some((
                                id_type,
                                first_values,
                                values,
                            ))
                        })
                });
                if apart && let Some(((provider_id, id_type), first_values, values)) = conflict {
                    conflicts.insert((first.min(id), first.max(id)));
                    tracing::debug!(
                        external_id = ?key,
                        first = first.0,
                        other = id.0,
                        provider_id = %provider_id,
                        id_type = %id_type,
                        first_values = ?first_values,
                        other_values = ?values,
                        "not merging entities whose external ids conflict"
                    );
                    continue;
                }
                let (kept, joined) = (first_root.min(id_root), first_root.max(id_root));
                if let Some(joined_ids) = root_identities.remove(&joined) {
                    let kept_ids = root_identities.entry(kept).or_default();
                    for (id_type, values) in joined_ids {
                        kept_ids.entry(id_type).or_default().extend(values);
                    }
                }
                parents.insert(joined, kept);
            }
        }
        (parents, conflicts)
    }
}

fn root(parents: &HashMap<DbId, DbId>, mut id: DbId) -> DbId {
    while let Some(&parent) = parents.get(&id) {
        id = parent;
    }
    id
}

#[cfg(test)]
mod tests {
    use super::*;

    fn joined(links: &LinkedIds) -> bool {
        !links.components().is_empty()
    }

    #[test]
    fn a_conflicting_unique_value_blocks_whichever_provider_links() {
        let pair = |link: &str, conflict: &str| {
            let mut links = LinkedIds::default();
            for (entity, value) in [(DbId(1), "one"), (DbId(2), "two")] {
                links.add(entity, link, "id", "shared", IdSource::Resolved, true);
                links.add(entity, conflict, "id", value, IdSource::Resolved, false);
            }
            links
        };

        assert!(
            !joined(&pair("first", "second")),
            "a conflict blocks the link"
        );
        assert!(
            !joined(&pair("second", "first")),
            "whichever of the two links"
        );
    }

    #[test]
    fn entities_one_provider_links_stay_apart_when_another_names_them_apart() {
        let mut links = LinkedIds::default();
        for (entity, provider_id, value) in [
            (DbId(1), "provider-a", "m"),
            (DbId(1), "provider-b", "x"),
            (DbId(2), "provider-a", "m"),
            (DbId(2), "provider-b", "y"),
            (DbId(3), "provider-b", "x"),
        ] {
            links.add(entity, provider_id, "id", value, IdSource::Resolved, true);
        }

        let components = links.components();
        assert_eq!(components.len(), 1);
        assert_eq!(components[0].ids, [DbId(1), DbId(3)]);
    }

    #[test]
    fn members_that_conflict_with_the_first_still_join_each_other() {
        let mut links = LinkedIds::default();
        for (entity, value) in [(DbId(1), "one"), (DbId(2), "two"), (DbId(3), "two")] {
            links.add(entity, "provider", "id", "shared", IdSource::Resolved, true);
            links.add(entity, "other", "id", value, IdSource::Resolved, false);
        }

        let components = links.components();
        assert_eq!(components.len(), 1);
        assert_eq!(components[0].ids, [DbId(2), DbId(3)]);
    }

    #[test]
    fn a_manual_value_blocks_unless_the_other_side_holds_it() {
        let pair = |first: IdSource, second: IdSource| {
            let mut links = LinkedIds::default();
            for (entity, value, source) in [(DbId(1), "one", first), (DbId(2), "two", second)] {
                links.add(entity, "link", "id", "shared", IdSource::Resolved, true);
                links.add(entity, "pinned", "id", value, source, false);
            }
            links
        };

        assert!(
            !joined(&pair(IdSource::Manual, IdSource::Manual)),
            "differing manual values block"
        );
        assert!(
            !joined(&pair(IdSource::Manual, IdSource::Resolved)),
            "as does a manual value against a resolved one"
        );
        let mut overridden = LinkedIds::default();
        overridden.add(DbId(1), "link", "id", "shared", IdSource::Resolved, true);
        overridden.add(DbId(2), "link", "id", "shared", IdSource::Resolved, true);
        overridden.add(DbId(1), "pinned", "id", "one", IdSource::Manual, false);
        overridden.add(DbId(2), "pinned", "id", "one", IdSource::Resolved, false);
        overridden.add(DbId(2), "pinned", "id", "two", IdSource::Resolved, false);
        assert!(
            joined(&overridden),
            "a manual value the other side holds among its values links"
        );
    }

    #[test]
    fn differing_manual_values_block_components_that_gathered_both() {
        let mut links = LinkedIds::default();
        for (entities, link, pinned) in [
            ([DbId(1), DbId(2), DbId(3)], "first", "x"),
            ([DbId(4), DbId(5), DbId(6)], "second", "y"),
        ] {
            for &entity in &entities {
                links.add(entity, "low", "id", link, IdSource::Resolved, true);
            }
            links.add(entities[2], "pinned", "id", pinned, IdSource::Manual, false);
            links.add(entities[0], "top", "id", "shared", IdSource::Resolved, true);
        }

        let components = links.components();
        let ids: Vec<_> = components.iter().map(|c| c.ids.clone()).collect();
        assert_eq!(
            ids,
            [
                vec![DbId(1), DbId(2), DbId(3)],
                vec![DbId(4), DbId(5), DbId(6)]
            ]
        );
    }

    #[test]
    fn only_unique_ids_and_undeclared_manual_ones_are_recorded() {
        let declared = DeclaredIds::unique([("link", "id")]).and_non_unique([("declared", "id")]);
        let external_id = |provider_id: &str, value: &str, source| ExternalId {
            db_id: None,
            provider_id: provider_id.to_string(),
            id_type: "id".to_string(),
            id_value: value.to_string(),
            source,
            resolved_value: None,
        };
        let pair = |provider_id: &str, source| {
            let mut links = LinkedIds::default();
            for (entity, value) in [(DbId(1), "one"), (DbId(2), "two")] {
                for id in [
                    external_id("link", "shared", IdSource::Resolved),
                    external_id(provider_id, value, source),
                ] {
                    links.add_external_id(entity, &id, &declared, true);
                }
            }
            links
        };
        assert!(
            !joined(&pair("undeclared", IdSource::Manual)),
            "an undeclared provider's manual values keep entities apart"
        );
        assert!(
            joined(&pair("undeclared", IdSource::Resolved)),
            "its resolved ones say nothing"
        );
        assert!(
            joined(&pair("declared", IdSource::Manual)),
            "nor do a non-unique type's manual ones"
        );
        let mut undeclared_shared = LinkedIds::default();
        for entity in [DbId(1), DbId(2)] {
            undeclared_shared.add_external_id(
                entity,
                &external_id("undeclared", "shared", IdSource::Manual),
                &declared,
                true,
            );
        }
        assert!(
            !joined(&undeclared_shared),
            "an undeclared value never links"
        );
    }

    #[test]
    fn a_shared_manual_value_links_like_a_resolved_one() {
        let mut links = LinkedIds::default();
        links.add(DbId(1), "provider", "id", "shared", IdSource::Manual, true);
        links.add(
            DbId(2),
            "provider",
            "id",
            "shared",
            IdSource::Resolved,
            true,
        );

        assert!(joined(&links));
    }
}
