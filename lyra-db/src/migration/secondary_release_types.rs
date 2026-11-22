// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! `release_type` held MusicBrainz's secondary types alongside its primary ones, and `unknown`
//! for none. A release now keeps a secondary type in the list `secondary_types`, and no
//! `release_type` for an unknown one.
//!
//! Where any of a release's `ReleaseLayer`s held a secondary type, each of its layers that
//! supplied `release_type` supplies both fields after, so they resolve to what the release held:
//! one with a primary type clears `secondary_types`, one with a secondary type holds it in
//! `secondary_types` and clears `release_type`, and one with a clear or `unknown` clears both.
//! Elsewhere a layer's `unknown` becomes a clear of `release_type` alone.

use std::collections::HashMap;

use agdb::{
    CountComparison,
    DbAnyTransactionMut,
    DbId,
    DbKeyValue,
    DbValue,
    QueryBuilder,
};

const SECONDARY: [&str; 4] = ["compilation", "soundtrack", "live", "remix"];

type Db<'a, 'b> = &'a mut DbAnyTransactionMut<'b>;

struct Layer {
    id: DbId,
    release_type: Option<String>,
    supplied: Vec<String>,
}

impl Layer {
    fn secondary(&self) -> Option<&str> {
        self.release_type
            .as_deref()
            .filter(|value| SECONDARY.contains(value))
    }

    fn supplies_release_type(&self) -> bool {
        self.supplied.iter().any(|field| field == "release_type")
    }
}

pub(super) fn run(t: &mut DbAnyTransactionMut<'_>) -> anyhow::Result<()> {
    rewrite_releases(t)?;
    let mut by_release: HashMap<DbId, Vec<Layer>> = HashMap::new();
    for layer in layers(t)? {
        if layer.supplies_release_type() || layer.release_type.is_some() {
            let release = owner(t, layer.id)?;
            by_release.entry(release).or_default().push(layer);
        }
    }
    for layers in by_release.values() {
        let split = layers
            .iter()
            .any(|layer| layer.supplies_release_type() && layer.secondary().is_some());
        for layer in layers {
            rewrite_layer(t, layer, split)?;
        }
    }
    Ok(())
}

fn value<'a>(values: &'a [DbKeyValue], key: &str) -> Option<&'a DbValue> {
    values
        .iter()
        .find(|kv| kv.key.string().is_ok_and(|stored| stored == key))
        .map(|kv| &kv.value)
}

fn string(id: DbId, values: &[DbKeyValue]) -> anyhow::Result<Option<String>> {
    match value(values, "release_type") {
        None => Ok(None),
        Some(DbValue::String(release_type)) => Ok(Some(release_type.clone())),
        Some(_) => anyhow::bail!("{} has a release_type that is not a string", id.0),
    }
}

/// Moves a release's secondary type into `secondary_types`, and drops `unknown`.
fn rewrite_releases(t: Db<'_, '_>) -> anyhow::Result<()> {
    let found = t.exec(
        QueryBuilder::select()
            .values(["release_type"])
            .search()
            .from("releases")
            .where_()
            .distance(CountComparison::Equal(2))
            .and()
            .key("db_element_id")
            .value("Release")
            .and()
            .keys("release_type")
            .query(),
    )?;
    for release in found.elements {
        let Some(release_type) = string(release.id, &release.values)? else {
            continue;
        };
        if SECONDARY.contains(&release_type.as_str()) {
            remove_release_type(t, release.id)?;
            insert(
                t,
                release.id,
                vec![("secondary_types", vec![release_type]).into()],
            )?;
        } else if release_type == "unknown" {
            remove_release_type(t, release.id)?;
        }
    }
    Ok(())
}

fn layers(t: Db<'_, '_>) -> anyhow::Result<Vec<Layer>> {
    let found = t.exec(
        QueryBuilder::select()
            .values(["release_type", "supplied"])
            .search()
            .from("releases")
            .where_()
            .distance(CountComparison::Equal(4))
            .and()
            .key("db_element_id")
            .value("ReleaseLayer")
            .query(),
    )?;
    found
        .elements
        .into_iter()
        .map(|layer| {
            Ok(Layer {
                id: layer.id,
                release_type: string(layer.id, &layer.values)?,
                supplied: match value(&layer.values, "supplied") {
                    Some(DbValue::VecString(supplied)) => supplied.clone(),
                    _ => Vec::new(),
                },
            })
        })
        .collect()
}

/// The release a layer hangs off by its untyped edge.
fn owner(t: Db<'_, '_>, layer: DbId) -> anyhow::Result<DbId> {
    t.exec(
        QueryBuilder::search()
            .to(layer)
            .where_()
            .edge()
            .and()
            .distance(CountComparison::Equal(1))
            .and()
            .not()
            .keys("db_element_id")
            .query(),
    )?
    .elements
    .first()
    .map(|edge| edge.from)
    .ok_or_else(|| anyhow::anyhow!("release layer {} has no release", layer.0))
}

/// Rewrites a layer of a release; `split` when one of the release's layers held a secondary type.
fn rewrite_layer(t: Db<'_, '_>, layer: &Layer, split: bool) -> anyhow::Result<()> {
    let primary = layer
        .release_type
        .as_deref()
        .is_some_and(|value| value != "unknown" && layer.secondary().is_none());
    if !layer.supplies_release_type() || !split {
        if layer.release_type.is_some() && !primary {
            remove_release_type(t, layer.id)?;
        }
        return Ok(());
    }
    let mut updated: Vec<DbKeyValue> = Vec::new();
    if let Some(secondary) = layer.secondary() {
        updated.push(("secondary_types", vec![secondary.to_string()]).into());
    }
    if layer.release_type.is_some() && !primary {
        remove_release_type(t, layer.id)?;
    }
    let mut supplied = Vec::with_capacity(layer.supplied.len() + 1);
    for field in &layer.supplied {
        supplied.push(field.clone());
        if field == "release_type" {
            supplied.push("secondary_types".to_string());
        }
    }
    updated.push(("supplied", supplied).into());
    insert(t, layer.id, updated)
}

fn remove_release_type(t: Db<'_, '_>, id: DbId) -> anyhow::Result<()> {
    t.exec_mut(
        QueryBuilder::remove()
            .values(["release_type"])
            .ids(id)
            .query(),
    )?;
    Ok(())
}

fn insert(t: Db<'_, '_>, id: DbId, values: Vec<DbKeyValue>) -> anyhow::Result<()> {
    t.exec_mut(
        QueryBuilder::insert()
            .values_uniform(values)
            .ids(id)
            .query(),
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use agdb::{
        DbAny,
        DbId,
        DbKeyValue,
        QueryBuilder,
    };

    use crate::{
        MetadataField,
        fixtures::insert_release,
        metadata::layers::{
            FieldValue,
            LayerFields,
            get_for_entity,
        },
        releases::{
            ReleaseType,
            SecondaryReleaseType,
            get_by_id,
        },
        test_db::{
            new_test_db,
            stored_keys,
        },
    };

    fn set_release_type(db: &mut DbAny, release: DbId, release_type: &str) -> anyhow::Result<()> {
        db.exec_mut(
            QueryBuilder::insert()
                .values_uniform([("release_type", release_type).into()])
                .ids(release)
                .query(),
        )?;
        Ok(())
    }

    fn seed_layer(
        db: &mut DbAny,
        release: DbId,
        source_id: &str,
        supplied: &[&str],
        values: Vec<DbKeyValue>,
    ) -> anyhow::Result<DbId> {
        let mut stored: Vec<DbKeyValue> = vec![
            ("db_element_id", "ReleaseLayer").into(),
            ("source_id", source_id).into(),
            ("updated_at_ms", 1_u64).into(),
            (
                "supplied",
                supplied
                    .iter()
                    .map(|field| field.to_string())
                    .collect::<Vec<_>>(),
            )
                .into(),
            ("supplied_credits", Vec::<String>::new()).into(),
        ];
        stored.extend(values);
        let layer = db
            .exec_mut(QueryBuilder::insert().nodes().values([stored]).query())?
            .ids()[0];
        db.exec_mut(
            QueryBuilder::insert()
                .edges()
                .from(release)
                .to(layer)
                .query(),
        )?;
        Ok(layer)
    }

    fn layer_fields(db: &DbAny, release: DbId, source_id: &str) -> anyhow::Result<LayerFields> {
        Ok(get_for_entity(db, release)?
            .into_iter()
            .find(|layer| layer.source_id == source_id)
            .expect("layer survives")
            .fields)
    }

    type Types = (Option<ReleaseType>, Option<Vec<SecondaryReleaseType>>);

    /// Both fields as the first of `sources` supplying each resolves them.
    fn resolved(db: &DbAny, release: DbId, sources: &[&str]) -> anyhow::Result<Types> {
        let layers = sources
            .iter()
            .map(|source| layer_fields(db, release, source))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let field = |field: MetadataField| {
            layers
                .iter()
                .find_map(|fields| fields.get(&field).cloned())
                .flatten()
        };
        Ok((
            field(MetadataField::ReleaseType).map(|value| match value {
                FieldValue::ReleaseType(primary) => primary,
                other => panic!("not a primary type: {other:?}"),
            }),
            field(MetadataField::SecondaryTypes).map(|value| match value {
                FieldValue::SecondaryTypes(types) => types,
                other => panic!("not secondary types: {other:?}"),
            }),
        ))
    }

    fn stored(db: &DbAny, release: DbId) -> anyhow::Result<Types> {
        let release = get_by_id(db, release)?.expect("release");
        Ok((release.release_type, release.secondary_types))
    }

    /// A release holding `node` whose manual layer supplies `manual` over a provider's `provider`;
    /// `None` supplies `release_type` as a clear.
    fn seed(
        db: &mut DbAny,
        node: Option<&str>,
        manual: Option<&str>,
        provider: &str,
    ) -> anyhow::Result<DbId> {
        let release = insert_release(db, "Release")?;
        if let Some(node) = node {
            set_release_type(db, release, node)?;
        }
        seed_layer(
            db,
            release,
            "manual",
            &["release_title", "release_type"],
            [("release_title", "Release").into()]
                .into_iter()
                .chain(manual.map(|manual| ("release_type", manual).into()))
                .collect(),
        )?;
        seed_layer(
            db,
            release,
            "provider",
            &["release_type"],
            vec![("release_type", provider).into()],
        )?;
        Ok(release)
    }

    #[test]
    fn a_release_resolves_to_what_it_held() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let live_over_album = seed(&mut db, Some("live"), Some("live"), "album")?;
        let album_over_live = seed(&mut db, Some("album"), Some("album"), "live")?;
        let unknown_over_live = seed(&mut db, Some("unknown"), Some("unknown"), "live")?;
        let clear_over_live = seed(&mut db, None, None, "live")?;

        db.transaction_mut(super::run)?;

        let live = Some(vec![SecondaryReleaseType::Live]);
        for (release, expected) in [
            (live_over_album, (None, live.clone())),
            (album_over_live, (Some(ReleaseType::Album), None)),
            (unknown_over_live, (None, None)),
            (clear_over_live, (None, None)),
        ] {
            assert_eq!(stored(&db, release)?, expected);
            assert_eq!(
                resolved(&db, release, &["manual", "provider"])?,
                expected,
                "the layers resolve to the stored release"
            );
            for source in ["manual", "provider"] {
                let fields = layer_fields(&db, release, source)?;
                assert!(
                    fields.contains_key(&MetadataField::ReleaseType)
                        && fields.contains_key(&MetadataField::SecondaryTypes),
                    "{source} supplies both fields"
                );
            }
        }
        assert_eq!(
            layer_fields(&db, live_over_album, "manual")?.get(&MetadataField::ReleaseTitle),
            Some(&Some(FieldValue::Text("Release".to_string())))
        );
        assert_eq!(resolved(&db, album_over_live, &["provider"])?, (None, live));
        Ok(())
    }

    #[test]
    fn a_release_without_secondary_types_keeps_its_primary_layers() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let release = insert_release(&mut db, "Album")?;
        set_release_type(&mut db, release, "album")?;
        seed_layer(
            &mut db,
            release,
            "provider",
            &["release_type"],
            vec![("release_type", "album").into()],
        )?;
        let unknown = insert_release(&mut db, "Unknown")?;
        set_release_type(&mut db, unknown, "unknown")?;
        let unknown_layer = seed_layer(
            &mut db,
            unknown,
            "manual",
            &["release_type"],
            vec![("release_type", "unknown").into()],
        )?;

        db.transaction_mut(super::run)?;

        assert_eq!(stored(&db, release)?, (Some(ReleaseType::Album), None));
        let provider = layer_fields(&db, release, "provider")?;
        assert_eq!(
            provider.get(&MetadataField::ReleaseType),
            Some(&Some(FieldValue::ReleaseType(ReleaseType::Album)))
        );
        assert!(!provider.contains_key(&MetadataField::SecondaryTypes));

        assert_eq!(stored(&db, unknown)?, (None, None));
        assert!(!stored_keys(&db, unknown)?.contains("release_type"));
        assert!(!stored_keys(&db, unknown_layer)?.contains("release_type"));
        let manual = layer_fields(&db, unknown, "manual")?;
        assert_eq!(manual.get(&MetadataField::ReleaseType), Some(&None));
        assert!(!manual.contains_key(&MetadataField::SecondaryTypes));
        Ok(())
    }
}
