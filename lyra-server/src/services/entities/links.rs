// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::{
    collections::{
        HashMap,
        HashSet,
        hash_map::Entry,
    },
    sync::Arc,
    time::Duration,
};

use agdb::{
    DbAny,
    DbId,
};

use super::EntityProjectionInfo;
use crate::services::{
    EntityType,
    STATE,
    auth::{
        AuthError,
        Principal,
        access::{
            self,
            AccessError,
        },
    },
    catalog::Viewer,
    plugin_dispatch::{
        CallSource,
        DispatchNotStarted,
        IdLinksRequest,
        RuntimeCalls,
    },
    providers::{
        ID_LINK_BATCH_TIMEOUT,
        IdLink,
        IdLinkCallError,
        IdLinkCallResult,
        IdLinkGenerators,
        IdLinkLocale,
        IdLinkTarget,
        IdSchemes,
        resolve_id_links,
    },
};
use lyra_db::{
    NodeId,
    external_ids::ExternalId,
};

/// How long past the batch deadline a resolution still waits for a runtime's answer, which
/// follows the stopping of the generators the deadline cut off.
const ID_LINK_ANSWER_GRACE: Duration = Duration::from_millis(250);

/// ID rows of each projected entity whose `links` include was requested,
/// gathered while projecting so they are loaded once. Entities keep the order they were first
/// inserted in, which their generator calls follow, so a batch that runs out of time leaves out
/// the latest.
#[derive(Debug, Default)]
pub(crate) struct IdLinkRows {
    inserted: HashSet<DbId>,
    rows: Vec<(DbId, EntityType, Vec<ExternalId>)>,
}

impl IdLinkRows {
    pub(super) fn insert(&mut self, db_id: DbId, entity: EntityType, rows: Vec<ExternalId>) {
        if self.inserted.insert(db_id) {
            self.rows.push((db_id, entity, rows));
        }
    }
}

/// The link generators of the runtime a [`CallSource`] reaches as it stands, which resolve the
/// links of entities read under one DB read once that read is released, since generators may
/// read the database. Template links need no runtime call; a generator function's call is left
/// out when its provider is in a transition or its batch doesn't answer within the batch budget,
/// and only answered calls are cached. A cached result needs no call, so a transition doesn't
/// hide it.
pub(crate) struct IdLinkResolver<'a, S: CallSource> {
    source: &'a S,
    calls: Option<S::Calls>,
    schemes: Arc<IdSchemes>,
    generators: Arc<IdLinkGenerators>,
}

impl<'a, S: CallSource> IdLinkResolver<'a, S> {
    pub(crate) async fn new(source: &'a S) -> Self {
        let calls = source.current();
        let (schemes, generators) = match &calls {
            Some(calls) => {
                let registry = calls.providers().await;
                let registry = registry.read().await;
                (registry.id_schemes(), registry.id_link_generators())
            }
            None => Default::default(),
        };
        Self {
            source,
            calls,
            schemes,
            generators,
        }
    }

    /// The schemes registered beside the generators.
    pub(crate) fn schemes(&self) -> &IdSchemes {
        &self.schemes
    }

    /// [`id_link_targets`] for these generators.
    pub(crate) fn targets(
        &self,
        db: &DbAny,
        viewer: &Viewer,
        rows: IdLinkRows,
        library_id: Option<DbId>,
    ) -> anyhow::Result<Vec<IdLinkTarget>> {
        id_link_targets(db, viewer, rows, library_id, &self.generators)
    }

    /// The links of every target, by entity, each entity's sorted by provider, then id type.
    pub(crate) async fn resolve(&self, targets: Vec<IdLinkTarget>) -> HashMap<DbId, Vec<IdLink>> {
        let Some(calls) = &self.calls else {
            return HashMap::new();
        };
        let deadline = tokio::time::Instant::now() + ID_LINK_BATCH_TIMEOUT;
        let not_run = |count| -> anyhow::Result<Vec<IdLinkCallResult>> {
            Ok(vec![Err(IdLinkCallError::NotRun); count])
        };
        resolve_id_links(
            &calls.id_link_cache(),
            targets,
            &self.generators,
            |provider_id, batch| async move {
                let count = batch.len();
                if self.source.in_transition(&provider_id) {
                    return not_run(count);
                }
                let request = IdLinksRequest {
                    provider_id,
                    calls: batch,
                    deadline,
                };
                match tokio::time::timeout_at(
                    deadline + ID_LINK_ANSWER_GRACE,
                    calls.id_links(request),
                )
                .await
                {
                    Ok(Err(error)) if DispatchNotStarted::caused(&error) => not_run(count),
                    Ok(results) => results,
                    Err(_) => not_run(count),
                }
            },
        )
        .await
    }
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum EntityLinksError {
    #[error(transparent)]
    Access(#[from] AccessError),
    #[error(transparent)]
    Auth(#[from] AuthError),
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

/// The links of each of `entity_ids`, by id: those of a release, track or artist `principal`
/// sees as the database has it now, and none for anything else. They are in the locale of the
/// `library_id` library, which `principal` must see too. Generator calls follow the order of
/// `entity_ids`.
pub(crate) async fn entities_links<S: CallSource>(
    source: &S,
    principal: &Principal,
    entity_ids: &[String],
    library_id: Option<&str>,
) -> Result<HashMap<String, Vec<IdLink>>, EntityLinksError> {
    let mut submitted = HashSet::with_capacity(entity_ids.len());
    let entity_ids: Vec<&str> = entity_ids
        .iter()
        .map(String::as_str)
        .filter(|entity_id| submitted.insert(*entity_id))
        .collect();
    let resolver = IdLinkResolver::new(source).await;
    let (entities, targets) = {
        let db = STATE.db.read().await;
        let principal = principal.current(&db)?;
        let library_id = access::resolve_optional_library_filter(&*db, &principal, library_id)?;
        let viewer = Viewer::user(&*db, principal)?;
        let mut entities = HashMap::with_capacity(entity_ids.len());
        let mut seen = HashMap::new();
        let mut rows = IdLinkRows::default();
        for &entity_id in &entity_ids {
            let Some(entity_db_id) = lyra_db::lookup::find_node_id_by_id(&*db, entity_id)? else {
                continue;
            };
            let visible = match seen.entry(entity_db_id) {
                Entry::Occupied(entry) => *entry.get(),
                Entry::Vacant(entry) => {
                    let visible = match linked_kind(&db, entity_db_id)? {
                        Some(entity) if viewer.sees(&db, entity_db_id)? => {
                            rows.insert(
                                entity_db_id,
                                entity,
                                lyra_db::external_ids::get_for_entity(&db, entity_db_id)?,
                            );
                            true
                        }
                        _ => false,
                    };
                    *entry.insert(visible)
                }
            };
            if visible {
                entities.insert(entity_id, entity_db_id);
            }
        }
        let targets = resolver.targets(&db, &viewer, rows, library_id)?;
        (entities, targets)
    };
    let links = resolver.resolve(targets).await;
    Ok(entity_ids
        .into_iter()
        .map(|entity_id| {
            let links = entities
                .get(entity_id)
                .and_then(|entity_db_id| links.get(entity_db_id))
                .cloned()
                .unwrap_or_default();
            (entity_id.to_string(), links)
        })
        .collect())
}

/// The kind of a node that has links: a release, track or artist.
fn linked_kind(db: &DbAny, db_id: DbId) -> anyhow::Result<Option<EntityType>> {
    Ok(match lyra_db::graph::element_kind(db, db_id)?.as_deref() {
        Some("Release") => Some(EntityType::Release),
        Some("Track") => Some(EntityType::Track),
        Some("Artist") => Some(EntityType::Artist),
        _ => None,
    })
}

/// Link targets with their library locale: the `library_id` library when
/// given, otherwise the entity's library with the lowest db id that `viewer`
/// sees, as provider refresh picks among all of them.
fn id_link_targets(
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
    let mut targets = Vec::with_capacity(rows.rows.len());
    for (entity_db_id, entity, rows) in rows.rows {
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

    #[test]
    fn targets_keep_the_order_entities_were_first_inserted_in() -> anyhow::Result<()> {
        let db = lyra_db::test_db::new_test_db()?;
        let mut rows = IdLinkRows::default();
        for id in [3, 1, 2, 1] {
            rows.insert(DbId(id), EntityType::Release, Vec::new());
        }
        let targets = id_link_targets(
            &db,
            &Viewer::System,
            rows,
            None,
            &IdLinkGenerators::default(),
        )?;
        assert_eq!(
            targets
                .iter()
                .map(|target| target.entity_db_id)
                .collect::<Vec<_>>(),
            [DbId(3), DbId(1), DbId(2)]
        );
        Ok(())
    }

    /// Registers the `demo` provider with a release template for `template_id` and `function`
    /// for `function_id`, returning a release target holding one id of each.
    async fn demo_provider(function: PluginCallbackHandle) -> anyhow::Result<IdLinkTarget> {
        use crate::services::plugin_scope::PluginId;
        use crate::services::providers::{
            IdLinkTemplate,
            ProviderIdSpec,
        };

        let registry = crate::services::providers::provider_registry();
        let mut registry = registry.write().await;
        registry.register(PluginId::new("demo_plugin")?, "demo".to_string(), None)?;
        let spec = |id_type: &str| ProviderIdSpec {
            id_type: id_type.to_string(),
            entity: EntityType::Release,
            unique: false,
            scheme: format!("test:{id_type}"),
            label: None,
        };
        let template =
            IdLinkTemplate::parse("https://example.test/t/{id}").map_err(anyhow::Error::msg)?;
        registry
            .set_id_registration("demo", spec("template_id"), || {
                Some(ProviderIdUrlGenerator::Template(template))
            })
            .map_err(anyhow::Error::msg)?;
        registry
            .set_id_registration("demo", spec("function_id"), || {
                Some(ProviderIdUrlGenerator::Function(function))
            })
            .map_err(anyhow::Error::msg)?;
        let row = |id_type: &str, id_value: &str| ExternalId {
            db_id: None,
            provider_id: "demo".to_string(),
            id_type: id_type.to_string(),
            id_value: id_value.to_string(),
            source: IdSource::Resolved,
            resolved_value: None,
        };
        Ok(IdLinkTarget {
            entity_db_id: DbId(1),
            entity: EntityType::Release,
            library: IdLinkLocale::default(),
            rows: vec![row("function_id", "b"), row("template_id", "a")],
        })
    }

    fn urls(links: &HashMap<DbId, Vec<IdLink>>) -> Vec<&str> {
        links[&DbId(1)]
            .iter()
            .map(|link| link.url.as_str())
            .collect()
    }

    #[tokio::test(start_paused = true)]
    async fn a_batch_that_never_answers_is_left_out_at_its_deadline_and_not_cached()
    -> anyhow::Result<()> {
        use crate::services::testing::{
            FakePluginDispatch,
            FakeResponse,
        };

        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;
        let dispatch = FakePluginDispatch::install();
        let stalled = dispatch.add(FakeResponse::Stall);
        let target = demo_provider(stalled).await?;
        let source = crate::services::plugin_dispatch::Published::interactive();
        let resolver = IdLinkResolver::new(&source).await;

        for calls in 1..=2 {
            let started = tokio::time::Instant::now();
            let links = resolver.resolve(vec![target.clone()]).await;
            assert_eq!(
                started.elapsed(),
                ID_LINK_BATCH_TIMEOUT + ID_LINK_ANSWER_GRACE
            );
            assert_eq!(urls(&links), vec!["https://example.test/t/a"]);
            assert_eq!(dispatch.calls(stalled).len(), calls);
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_provider_in_a_transition_gets_no_call_and_nothing_is_cached() -> anyhow::Result<()> {
        use crate::services::plugin_scope::PluginId;
        use crate::services::state::Transition;
        use crate::services::testing::{
            FakePluginDispatch,
            FakeResponse,
        };

        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;
        let dispatch = FakePluginDispatch::install();
        let function = dispatch.add(FakeResponse::Value(serde_json::json!(
            "https://example.test/f/b"
        )));
        let target = demo_provider(function).await?;
        let source = crate::services::plugin_dispatch::Published::interactive();
        let resolver = IdLinkResolver::new(&source).await;

        let transition = crate::services::STATE
            .generation()
            .begin_transition(Transition::Plugin {
                plugin: PluginId::new("demo_plugin")?,
                targets: Arc::new(std::collections::HashSet::from(["demo".to_string()])),
            });
        let links = resolver.resolve(vec![target.clone()]).await;
        assert_eq!(urls(&links), vec!["https://example.test/t/a"]);
        assert!(dispatch.calls(function).is_empty());

        drop(transition);
        let links = resolver.resolve(vec![target]).await;
        assert_eq!(
            urls(&links),
            vec!["https://example.test/f/b", "https://example.test/t/a"]
        );
        assert_eq!(dispatch.calls(function).len(), 1);
        Ok(())
    }
}
