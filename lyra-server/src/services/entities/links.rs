// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::collections::HashMap;

use agdb::{
    DbAny,
    DbId,
};

use super::EntityProjectionInfo;
use crate::services::EntityType;
use crate::services::auth::access;
use crate::services::catalog::Viewer;
use crate::services::providers::{
    IdLink,
    IdLinkGenerators,
    IdLinkLocale,
    IdLinkTarget,
};
use lyra_db::{
    NodeId,
    external_ids::ExternalId,
};

/// ID rows of each projected entity whose `links` include was requested,
/// gathered while projecting so they are loaded once.
#[derive(Debug, Default)]
pub(crate) struct IdLinkRows(HashMap<DbId, (EntityType, Vec<ExternalId>)>);

impl IdLinkRows {
    pub(super) fn insert(&mut self, db_id: DbId, entity: EntityType, rows: Vec<ExternalId>) {
        self.0.insert(db_id, (entity, rows));
    }
}

/// Link targets with their library locale: the `library_id` library when
/// given, otherwise the entity's library with the lowest db id that `viewer`
/// sees, as provider refresh picks among all of them.
pub(crate) fn id_link_targets(
    db: &DbAny,
    viewer: &Viewer,
    rows: IdLinkRows,
    library_id: Option<DbId>,
    generators: &IdLinkGenerators,
) -> anyhow::Result<Vec<IdLinkTarget>> {
    let request_locale = library_id
        .map(|library_id| {
            lyra_db::libraries::get_by_id(db, library_id)
                .map(|library| library.as_ref().map(IdLinkLocale::from).unwrap_or_default())
        })
        .transpose()?;
    let mut targets = Vec::with_capacity(rows.0.len());
    for (entity_db_id, (entity, rows)) in rows.0 {
        let library = if !generators.needs_context(entity, &rows) {
            IdLinkLocale::default()
        } else if let Some(locale) = &request_locale {
            locale.clone()
        } else {
            match viewer.restricted() {
                Some(principal) => access::libraries_for_entity(db, principal, entity_db_id)?,
                None => lyra_db::libraries::get_for_entity(db, entity_db_id)?,
            }
            .first()
            .map(IdLinkLocale::from)
            .unwrap_or_default()
        };
        targets.push(IdLinkTarget {
            entity_db_id,
            entity,
            library,
            rows,
        });
    }
    Ok(targets)
}

/// Fills the `links` include of every projected entity, including release tracks.
pub(crate) fn apply_id_links(
    projections: &mut [EntityProjectionInfo],
    links: &HashMap<DbId, Vec<IdLink>>,
) {
    let resolve = |db_id: &Option<NodeId>| {
        Some(
            db_id
                .as_ref()
                .and_then(|db_id| links.get(&DbId::from(db_id.clone())))
                .cloned()
                .unwrap_or_default(),
        )
    };
    for projection in projections {
        match projection {
            EntityProjectionInfo::Release(release) => {
                release.includes.links = resolve(&release.entity.db_id);
                for track in release.includes.tracks.iter_mut().flatten() {
                    track.links = resolve(&track.db_id);
                }
            }
            EntityProjectionInfo::Track(track) => {
                track.includes.links = resolve(&track.entity.db_id);
            }
            EntityProjectionInfo::Artist(artist) => {
                artist.includes.links = resolve(&artist.entity.db_id);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use agdb::QueryBuilder;
    use lyra_db::IdSource;

    use super::*;
    use crate::services::auth::Principal;
    use crate::services::plugin_dispatch::PluginCallbackHandle;
    use crate::services::providers::{
        IdLinkGenerator,
        ProviderIdUrlGenerator,
    };

    fn library(db: &mut DbAny, name: &str, language: &str) -> anyhow::Result<DbId> {
        let library = lyra_db::test_db::insert_library(db, name, &format!("/{name}"))?;
        db.exec_mut(
            QueryBuilder::insert()
                .values_uniform([("language", language).into()])
                .ids(library)
                .query(),
        )?;
        Ok(library)
    }

    #[test]
    fn the_fallback_locale_is_the_first_library_the_viewer_sees() -> anyhow::Result<()> {
        let mut db = lyra_db::test_db::new_test_db()?;
        let hidden = library(&mut db, "hidden", "jpn")?;
        let shown = library(&mut db, "shown", "eng")?;
        let release = lyra_db::fixtures::insert_release(&mut db, "Release")?;
        for library in [hidden, shown] {
            lyra_db::fixtures::connect(&mut db, library, release)?;
        }
        lyra_db::external_ids::upsert(
            &mut db,
            release,
            "demo",
            "thing_id",
            "1",
            IdSource::Resolved,
        )?;
        let user = lyra_db::users::create(&mut db, &lyra_db::fixtures::test_user("viewer")?)?;
        let shown_id = lyra_db::lookup::find_id_by_db_id(&db, shown)?.expect("public id");
        let principal = Principal::for_user(&db, user, Vec::new(), HashSet::from([shown_id]));
        let mut generators = IdLinkGenerators::default();
        generators.insert(
            "demo",
            EntityType::Release,
            "thing_id",
            IdLinkGenerator {
                scheme: None,
                label: "Demo".to_string(),
                generator: ProviderIdUrlGenerator::Function(PluginCallbackHandle {
                    vm_id: 1,
                    handler_id: 1,
                }),
            },
        );
        let language = |viewer: &Viewer| -> anyhow::Result<Option<String>> {
            let mut rows = IdLinkRows::default();
            rows.insert(
                release,
                EntityType::Release,
                lyra_db::external_ids::get_for_entity(&db, release)?,
            );
            let targets = id_link_targets(&db, viewer, rows, None, &generators)?;
            Ok(targets[0].library.language.clone())
        };

        assert_eq!(
            language(&Viewer::user(&db, principal)?)?.as_deref(),
            Some("eng")
        );
        assert_eq!(language(&Viewer::System)?.as_deref(), Some("jpn"));
        Ok(())
    }
}
