// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_db::DbAccess;

use crate::services::plugin_dispatch::CallSource;
use crate::services::{
    STATE,
    auth::{
        Principal,
        Recheck,
        access,
    },
    catalog::Viewer,
};
use agdb::DbId;
use lyra_db::{
    Permission,
    ProviderConfig,
};

use super::{
    EntityRefreshOptions,
    EntityRefreshResult,
    ProviderServiceError,
    RefreshTarget,
    refresh_entity_metadata,
};

#[derive(Debug, thiserror::Error)]
pub(crate) enum ProviderAdminError {
    #[error("Provider not found: {0}")]
    ProviderNotFound(String),
    #[error("Entity not found: {0}")]
    EntityNotFound(String),
    #[error("{0}")]
    Forbidden(String),
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

impl From<agdb::DbError> for ProviderAdminError {
    fn from(error: agdb::DbError) -> Self {
        Self::Internal(error.into())
    }
}

impl From<Recheck> for ProviderAdminError {
    fn from(error: Recheck) -> Self {
        match error {
            Recheck::Internal(error) => Self::Internal(error),
            other => Self::Forbidden(other.to_string()),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct EntityExternalIdRecord {
    pub(crate) provider_id: String,
    pub(crate) id_type: String,
    pub(crate) id_value: String,
    pub(crate) source: String,
    pub(crate) resolved_value: Option<String>,
}

impl From<lyra_db::external_ids::ExternalId> for EntityExternalIdRecord {
    fn from(id: lyra_db::external_ids::ExternalId) -> Self {
        Self {
            provider_id: id.provider_id,
            id_type: id.id_type,
            id_value: id.id_value,
            source: id.source.to_string(),
            resolved_value: id.resolved_value,
        }
    }
}

impl From<lyra_db::external_ids::ExternalIdAlias> for EntityExternalIdRecord {
    fn from(alias: lyra_db::external_ids::ExternalIdAlias) -> Self {
        Self {
            provider_id: alias.provider_id,
            id_type: alias.id_type,
            id_value: alias.id_value,
            source: "alias".to_string(),
            resolved_value: None,
        }
    }
}

pub(crate) async fn list_provider_configs() -> Result<Vec<ProviderConfig>, ProviderAdminError> {
    Ok(STATE.db.read(|db| lyra_db::providers::get(db))?)
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ProviderUpdate {
    pub(crate) position: Option<u32>,
    pub(crate) enabled: Option<bool>,
}

/// Applies the update and returns every provider in priority order.
///
/// Moving or toggling one provider only changes how its layers rank against
/// the others, so only entities carrying its layers need their merge reapplied.
pub(crate) async fn update_provider(
    provider_id: &str,
    update: ProviderUpdate,
) -> Result<Vec<ProviderConfig>, ProviderAdminError> {
    STATE
        .db
        .write(|db| -> Result<_, ProviderAdminError> {
            if lyra_db::providers::get_by_provider_id(db, provider_id)?.is_none() {
                return Err(ProviderAdminError::ProviderNotFound(
                    provider_id.to_string(),
                ));
            }
            if let Some(position) = update.position {
                lyra_db::providers::move_to(db, provider_id, position)?;
            }
            if let Some(enabled) = update.enabled {
                lyra_db::providers::set_enabled(db, provider_id, enabled)?;
            }
            for entity_id in lyra_db::metadata::layers::entity_ids_for_source(db, provider_id)? {
                crate::services::metadata::merging::apply_merged_metadata_to_entity(db, entity_id)?;
            }
            Ok(lyra_db::providers::get(db)?)
        })
        .await
}

/// The entity `entity_id` names, which `principal` must hold `ManageMetadata` for and reach
/// through at least one library. A hidden entity reads as a missing one.
fn managed_entity(
    db: &impl DbAccess,
    principal: &Principal,
    entity_id: &str,
) -> Result<DbId, ProviderAdminError> {
    let current = principal.current_with(db, Permission::ManageMetadata)?;
    access::reachable_entity(db, &current, entity_id)?
        .map(|(entity, _)| entity)
        .ok_or_else(|| ProviderAdminError::EntityNotFound(entity_id.to_string()))
}

pub(crate) async fn list_entity_external_ids(
    principal: &Principal,
    entity_id: &str,
) -> Result<Vec<EntityExternalIdRecord>, ProviderAdminError> {
    let (ids, aliases) = STATE.db.read(|db| -> Result<_, ProviderAdminError> {
        let entity_db_id = managed_entity(db, principal, entity_id)?;
        let ids = lyra_db::external_ids::get_for_entity(db, entity_db_id)?;
        let aliases = lyra_db::external_ids::get_aliases_for_entity(db, entity_db_id)?;
        Ok((ids, aliases))
    })?;

    Ok(ids
        .into_iter()
        .map(Into::into)
        .chain(aliases.into_iter().map(Into::into))
        .collect())
}

pub(crate) async fn set_entity_locked(
    principal: &Principal,
    entity_id: &str,
    locked: bool,
) -> Result<(), ProviderAdminError> {
    STATE
        .db
        .write(|db| -> Result<_, ProviderAdminError> {
            let entity_db_id = managed_entity(db, principal, entity_id)?;
            if !lyra_db::entities::set_locked(db, entity_db_id, locked)? {
                return Err(ProviderAdminError::EntityNotFound(entity_id.to_string()));
            }
            if !locked {
                crate::services::metadata::merging::apply_merged_metadata_to_entity(
                    db,
                    entity_db_id,
                )?;
            }
            Ok(())
        })
        .await
}

/// Refreshes the metadata of the release, artist or track `entity_id` names from every enabled
/// provider, once they have answered, for a principal holding `SyncMetadata`, as the database
/// has it now. An entity that is missing, hidden from the principal, or of another type is not
/// found.
pub(crate) async fn refresh_entity<S: CallSource>(
    source: &S,
    principal: &Principal,
    entity_id: &str,
    options: EntityRefreshOptions,
) -> Result<EntityRefreshResult, ProviderAdminError> {
    let not_found = || ProviderAdminError::EntityNotFound(entity_id.to_string());
    let target = STATE.db.read(|db| -> Result<_, ProviderAdminError> {
        let current = principal.current_with(db, Permission::SyncMetadata)?;
        let entity_db_id =
            lyra_db::lookup::find_node_id_by_id(db, entity_id)?.ok_or_else(not_found)?;
        if !matches!(
            lyra_db::graph::element_kind(db, entity_db_id)?.as_deref(),
            Some("Release" | "Artist" | "Track")
        ) {
            return Err(not_found());
        }
        let viewer = Viewer::user(db, current).map_err(|_| {
            ProviderAdminError::Forbidden("the caller is no longer authorized".to_string())
        })?;
        if !viewer.sees(db, entity_db_id)? {
            return Err(not_found());
        }
        Ok(RefreshTarget {
            db_id: entity_db_id,
            public_id: entity_id.to_string(),
            viewer,
        })
    })?;

    refresh_entity_metadata(source, target, options)
        .await
        .map_err(|error| match error {
            ProviderServiceError::EntityNotFound(_) => not_found(),
            ProviderServiceError::Internal(error) => ProviderAdminError::Internal(error),
            other => ProviderAdminError::Internal(anyhow::Error::new(other)),
        })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;
    use lyra_db::fixtures::insert_track;

    async fn admin() -> anyhow::Result<Principal> {
        let user = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::roles::ensure_builtin_roles(db)?;
                let user =
                    lyra_db::users::create(db, &lyra_db::fixtures::test_user("provider-admin")?)?;
                lyra_db::roles::ensure_user_has_role(db, user, lyra_db::roles::BUILTIN_ADMIN_ROLE)?;
                Ok(user)
            })
            .await?;
        crate::services::testing::user_principal(user).await
    }

    #[tokio::test]
    async fn unlocking_applies_layers_recorded_while_locked() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;

        let track_id = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let track_db_id = insert_track(db, "Curated Title")?;
                let mut track = lyra_db::tracks::get_by_id(db, track_db_id)?
                    .ok_or_else(|| anyhow::anyhow!("track missing"))?;
                track.locked = Some(true);
                lyra_db::tracks::update(db, &track)?;
                lyra_db::providers::upsert(
                    db,
                    &ProviderConfig {
                        db_id: None,
                        provider_id: "test".to_string(),
                        position: 0,
                        enabled: true,
                    },
                )?;
                crate::services::metadata::layers::save_provider_layer(
                    db,
                    track_db_id,
                    "test",
                    &crate::services::metadata::layers::ProviderValues {
                        fields: crate::services::metadata::layers::json::inputs_from_json(
                            serde_json::json!({"track_title": "Provider Title"}),
                        ),
                        ..Default::default()
                    },
                    &HashMap::new(),
                    &Default::default(),
                )?;
                assert_eq!(
                    lyra_db::tracks::get_by_id(db, track_db_id)?
                        .ok_or_else(|| anyhow::anyhow!("track missing"))?
                        .track_title,
                    "Curated Title"
                );
                Ok(track.id)
            })
            .await?;

        set_entity_locked(&admin().await?, &track_id, false).await?;

        STATE.db.read(|db| {
            let track_db_id = lyra_db::lookup::find_node_id_by_id(db, &track_id)?
                .ok_or_else(|| anyhow::anyhow!("track node missing"))?;
            assert_eq!(
                lyra_db::tracks::get_by_id(db, track_db_id)?
                    .ok_or_else(|| anyhow::anyhow!("track missing"))?
                    .track_title,
                "Provider Title"
            );
            Ok(())
        })
    }

    #[tokio::test]
    async fn updating_a_provider_reapplies_affected_entities() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;

        let track_id = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let track_db_id = insert_track(db, "Local Title")?;
                for (provider_id, position, title) in
                    [("low", 1, "Low Title"), ("high", 0, "High Title")]
                {
                    lyra_db::providers::upsert(
                        db,
                        &ProviderConfig {
                            db_id: None,
                            provider_id: provider_id.to_string(),
                            position,
                            enabled: true,
                        },
                    )?;
                    crate::services::metadata::layers::save_provider_layer(
                        db,
                        track_db_id,
                        provider_id,
                        &crate::services::metadata::layers::ProviderValues {
                            fields: crate::services::metadata::layers::json::inputs_from_json(
                                serde_json::json!({"track_title": title}),
                            ),
                            ..Default::default()
                        },
                        &HashMap::new(),
                        &Default::default(),
                    )?;
                }
                assert_eq!(
                    lyra_db::tracks::get_by_id(db, track_db_id)?
                        .ok_or_else(|| anyhow::anyhow!("track missing"))?
                        .track_title,
                    "High Title"
                );
                Ok(lyra_db::tracks::get_by_id(db, track_db_id)?
                    .ok_or_else(|| anyhow::anyhow!("track missing"))?
                    .id)
            })
            .await?;

        let track_title = || {
            STATE.db.read(|db| {
                let track_db_id = lyra_db::lookup::find_node_id_by_id(db, &track_id)?
                    .ok_or_else(|| anyhow::anyhow!("track node missing"))?;
                anyhow::Ok(
                    lyra_db::tracks::get_by_id(db, track_db_id)?
                        .ok_or_else(|| anyhow::anyhow!("track missing"))?
                        .track_title,
                )
            })
        };

        let providers = update_provider(
            "low",
            ProviderUpdate {
                position: Some(0),
                enabled: None,
            },
        )
        .await?;
        let order = providers
            .iter()
            .map(|provider| (provider.provider_id.as_str(), provider.position))
            .collect::<Vec<_>>();
        assert_eq!(order, [("low", 0), ("high", 1)]);
        assert_eq!(track_title()?, "Low Title");

        update_provider(
            "low",
            ProviderUpdate {
                position: None,
                enabled: Some(false),
            },
        )
        .await?;
        assert_eq!(track_title()?, "High Title");
        Ok(())
    }
}
