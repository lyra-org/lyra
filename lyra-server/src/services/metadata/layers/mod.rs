// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_db::{
    DbAccess,
    DbAccessMut,
};

pub(crate) mod json;

use std::collections::{
    HashMap,
    HashSet,
};
use std::time::{
    SystemTime,
    UNIX_EPOCH,
};

use agdb::DbId;

use crate::services::EntityType;
use lyra_db::{
    ArtistRelationType,
    ArtistType,
    CreditType,
    IdSource,
    MetadataField,
    MetadataLayer,
    ProviderCustomFields,
    metadata::layers::{
        FieldInput,
        FieldInputs,
        FieldValue,
        LayerCredits,
        LayerRelations,
        edges::{
            LayerCreditInput,
            LayerRelationInput,
        },
        resolve_inputs,
    },
};

/// Reserved source for file-derived metadata; plugin registration rejects it.
pub(crate) const LOCAL_SOURCE_ID: &str = "local";

/// Reserved source for manual edits, ranked above every provider; plugin
/// registration rejects it.
pub(crate) const MANUAL_SOURCE_ID: &str = "manual";

/// File-derived metadata; omitted fields express no opinion, while `None`
/// clears.
#[derive(Default)]
pub(crate) struct LocalLayer {
    fields: FieldInputs,
    relations: LayerRelations,
    credits: LayerCredits,
}

impl LocalLayer {
    pub(crate) fn supply(&mut self, field: MetadataField, value: Option<impl Into<FieldValue>>) {
        if let Some(value) = value {
            self.fields
                .insert(field, Some(FieldInput::Value(value.into())));
        }
    }

    /// Supplies an input that may name genres or labels, found or created on
    /// save; `Some(None)` clears the field.
    pub(crate) fn supply_input(&mut self, field: MetadataField, input: Option<Option<FieldInput>>) {
        if let Some(input) = input {
            self.fields.insert(field, input);
        }
    }

    /// Supplies the primary artist credits the tags name, in order. Tags only
    /// yield primary credits; the other roles belong to providers and manual edits.
    pub(crate) fn supply_artists(&mut self, artist_ids: &[DbId]) {
        self.supply_credits(
            CreditType::Artist,
            artist_ids
                .iter()
                .map(|&artist_id| LayerCreditInput {
                    artist_id,
                    detail: None,
                })
                .collect(),
        );
    }

    pub(crate) fn supply_credits(
        &mut self,
        credit_type: CreditType,
        inputs: Vec<LayerCreditInput>,
    ) {
        self.credits.insert(credit_type, inputs);
    }

    pub(crate) fn supply_relations(
        &mut self,
        relation_type: ArtistRelationType,
        inputs: Vec<LayerRelationInput>,
    ) {
        self.relations.insert(relation_type, inputs);
    }

    /// Takes the fields `stored` holds that this layer doesn't supply.
    pub(crate) fn fill_fields_from(&mut self, stored: &MetadataLayer) {
        for (field, value) in &stored.fields {
            self.fields
                .entry(*field)
                .or_insert_with(|| value.clone().map(FieldInput::Value));
        }
    }

    pub(crate) fn save(self, db: &mut impl DbAccessMut, node_id: DbId) -> anyhow::Result<()> {
        let fields = resolve_inputs(db, self.fields)?;
        let layer = MetadataLayer::new(LOCAL_SOURCE_ID, fields, now_ms())
            .with_relations(self.relations)
            .with_credits(self.credits);
        lyra_db::metadata::layers::upsert(db, node_id, &layer)?;
        super::merging::apply_merged_metadata_to_entity(db, node_id)
    }
}

/// Checks that the entity holds every field a provider supplies.
fn ensure_supported(db: &impl DbAccess, node_id: DbId, fields: &FieldInputs) -> anyhow::Result<()> {
    let entity_type = lyra_db::entities::metadata_entity_type(db, node_id)?
        .ok_or_else(|| anyhow::anyhow!("Entity not found: {}", node_id.0))?;
    for &field in fields.keys() {
        anyhow::ensure!(
            entity_type.supports(field),
            "a {} has no '{field}' field",
            entity_type.as_str()
        );
    }
    Ok(())
}

pub(super) fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// The type the scanned files give an artist: its identity evidence, which
/// providers must agree with.
pub(crate) fn scanned_artist_type(
    db: &impl DbAccess,
    artist_id: DbId,
) -> anyhow::Result<Option<ArtistType>> {
    let Some(local_layer) = lyra_db::metadata::layers::get_for_entity(db, artist_id)?
        .into_iter()
        .find(|layer| layer.source_id == LOCAL_SOURCE_ID)
    else {
        return Ok(None);
    };
    lyra_db::metadata::layers::field_value(&local_layer.fields, MetadataField::ArtistType)
}

/// Whether a provider names a different type than the scanned files; its own
/// earlier type and manual edits do not conflict.
fn artist_type_conflicts_with_layer(
    db: &impl DbAccess,
    node_id: DbId,
    fields: &FieldInputs,
    provider_id: &str,
) -> anyhow::Result<bool> {
    let Some(Some(FieldInput::Value(FieldValue::ArtistType(incoming_type)))) =
        fields.get(&MetadataField::ArtistType)
    else {
        return Ok(false);
    };
    let Some(scanned_type) = scanned_artist_type(db, node_id)? else {
        return Ok(false);
    };
    if scanned_type == *incoming_type {
        return Ok(false);
    }

    tracing::warn!(
        node_id = node_id.0,
        provider_id,
        scanned_artist_type = %scanned_type,
        incoming_artist_type = %incoming_type,
        "skipping provider artist identity update with conflicting artist_type"
    );
    Ok(true)
}

/// What a provider supplies for one entity in a layer save.
#[derive(Clone, Default)]
pub(crate) struct ProviderValues {
    pub(crate) fields: FieldInputs,
    pub(crate) relations: LayerRelations,
    pub(crate) credits: LayerCredits,
}

/// The external IDs a provider sets in one layer save.
#[derive(Clone, Default)]
pub(crate) struct ProviderIds {
    /// Values by ID type; an empty value records that the provider found no match.
    pub(crate) values: HashMap<String, String>,
    /// The ID types the provider declares unique for the entity's kind, whose value is the
    /// entity's identity.
    pub(crate) unique: HashSet<String>,
    /// Unique ID types whose value may replace a different one the provider stored before.
    pub(crate) reassign: HashSet<String>,
}

impl ProviderIds {
    /// `values`, none of them guarded as unique.
    pub(crate) fn new(values: HashMap<String, String>) -> Self {
        Self {
            values,
            ..Default::default()
        }
    }

    /// The unique ID types whose value would name the entity as another one, without the save
    /// asking to reassign them, with the values that name it now: the effective value the
    /// provider holds for it, which a manual value sets, and the aliases it kept from merged
    /// duplicates. An entity holding none of them may take any value.
    fn refused_reassignments(
        &self,
        db: &impl DbAccess,
        node_id: DbId,
        provider_id: &str,
    ) -> anyhow::Result<Vec<(&str, Vec<String>)>> {
        let mut refused = Vec::new();
        for (id_type, id_value) in &self.values {
            let id_value = id_value.trim();
            if id_value.is_empty()
                || !self.unique.contains(id_type)
                || self.reassign.contains(id_type)
            {
                continue;
            }
            let mut held = lyra_db::external_ids::alias_values(db, node_id, provider_id, id_type)?;
            if let Some(row) = lyra_db::external_ids::get(db, node_id, provider_id, id_type)? {
                held.push(row.id_value.trim().to_string());
            }
            held.retain(|value| !value.is_empty());
            if !held.is_empty() && !held.iter().any(|value| value == id_value) {
                refused.push((id_type.as_str(), held));
            }
        }
        Ok(refused)
    }
}

/// Custom field versions a provider sets or removes on one entity.
#[derive(Clone, Default)]
pub(crate) struct CustomFieldChanges {
    pub(crate) set: HashMap<u64, HashMap<String, serde_json::Value>>,
    pub(crate) remove: HashSet<u64>,
}

fn save_provider_custom_fields(
    db: &mut impl DbAccessMut,
    node_id: DbId,
    provider_id: &str,
    changes: &CustomFieldChanges,
) -> anyhow::Result<()> {
    let custom_fields = &changes.set;
    let mut sorted_remove_versions: Vec<u64> = changes.remove.iter().copied().collect();
    sorted_remove_versions.sort_unstable();
    for version in sorted_remove_versions {
        lyra_db::metadata::custom_fields::remove(db, node_id, provider_id, version)?;
    }

    if custom_fields.is_empty() {
        return Ok(());
    }

    let now = now_ms();
    let mut sorted_versions: Vec<u64> = custom_fields.keys().copied().collect();
    sorted_versions.sort_unstable();
    for version in sorted_versions {
        let Some(fields) = custom_fields.get(&version) else {
            continue;
        };
        let fields_json = serde_json::to_string(fields)?;
        let row = ProviderCustomFields {
            db_id: None,
            provider_id: provider_id.to_string(),
            version,
            fields: fields_json,
            updated_at_ms: now,
        };
        lyra_db::metadata::custom_fields::upsert(db, node_id, &row)?;
    }

    Ok(())
}

/// Saves the values a provider supplies for `node_id` into its layer: each field, credit role and
/// relation type supplied replaces the stored one, and those left out stay as stored, where
/// [`replace_provider_layer`] lets them fall through. Returns false when the entity doesn't take
/// the layer's identity: saving nothing when the layer names the entity as another by a unique
/// external ID, and only its relations and custom fields when the artist type it gives conflicts
/// with the scanned one.
pub(crate) fn save_provider_layer(
    db: &mut impl DbAccessMut,
    node_id: DbId,
    provider_id: &str,
    values: &ProviderValues,
    external_ids: &ProviderIds,
    custom_fields: &CustomFieldChanges,
) -> anyhow::Result<bool> {
    write_provider_layer(
        db,
        node_id,
        provider_id,
        values,
        external_ids,
        custom_fields,
        LayerWrite::Update,
    )
}

/// Saves `values` as the provider's whole layer: unlike [`save_provider_layer`],
/// what they leave out falls through to the other layers, and values that
/// supply nothing remove the layer.
pub(crate) fn replace_provider_layer(
    db: &mut impl DbAccessMut,
    node_id: DbId,
    provider_id: &str,
    values: &ProviderValues,
    external_ids: &ProviderIds,
    custom_fields: &CustomFieldChanges,
) -> anyhow::Result<bool> {
    write_provider_layer(
        db,
        node_id,
        provider_id,
        values,
        external_ids,
        custom_fields,
        LayerWrite::Replace,
    )
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LayerWrite {
    /// Supplied fields, relation types and credit roles replace the stored
    /// ones, and the ones left out stay as stored; a save that supplies none
    /// leaves the layer as stored.
    Update,
    Replace,
}

fn write_provider_layer(
    db: &mut impl DbAccessMut,
    node_id: DbId,
    provider_id: &str,
    values: &ProviderValues,
    external_ids: &ProviderIds,
    custom_fields: &CustomFieldChanges,
    write: LayerWrite,
) -> anyhow::Result<bool> {
    ensure_supported(db, node_id, &values.fields)?;
    // A layer identifying the entity as another describes that other entity, so none of it is
    // saved: its fields would rename this one, and a unique value it took would merge the two.
    let refused = external_ids.refused_reassignments(db, node_id, provider_id)?;
    if !refused.is_empty() {
        for (id_type, held) in refused {
            tracing::warn!(
                node_id = node_id.0,
                provider_id,
                id_type,
                ?held,
                incoming = external_ids.values.get(id_type).map(String::as_str),
                "skipping provider layer that would replace the entity's unique external id"
            );
        }
        return Ok(false);
    }
    let artist_type_conflict = lyra_db::artists::get_by_id(db, node_id)?.is_some()
        && artist_type_conflicts_with_layer(db, node_id, &values.fields, provider_id)?;

    let has_content = write == LayerWrite::Replace
        || !values.relations.is_empty()
        || !values.credits.is_empty()
        || (!artist_type_conflict && !values.fields.is_empty());
    if has_content {
        // A conflicting artist type keeps the source's stored fields, but
        // its relations still save. Layers save while locked; only
        // application is suppressed.
        let stored_fields = lyra_db::metadata::layers::get_for_entity(db, node_id)?
            .into_iter()
            .find(|stored| stored.source_id == provider_id)
            .map(|stored| stored.fields)
            .unwrap_or_default();
        let fields = if artist_type_conflict {
            stored_fields
        } else {
            let mut fields = resolve_inputs(db, values.fields.clone())?;
            if write == LayerWrite::Update {
                for (field, value) in stored_fields {
                    fields.entry(field).or_insert(value);
                }
            }
            fields
        };
        let layer = MetadataLayer::new(provider_id, fields, now_ms())
            .with_relations(values.relations.clone())
            .with_credits(values.credits.clone());
        let changed = match write {
            LayerWrite::Update => lyra_db::metadata::layers::upsert(db, node_id, &layer)?,
            LayerWrite::Replace => {
                lyra_db::metadata::layers::replace(db, node_id, &layer)?;
                true
            }
        };
        if changed {
            super::merging::apply_merged_metadata_to_entity(db, node_id)?;
        }
    }

    save_provider_custom_fields(db, node_id, provider_id, custom_fields)?;

    if artist_type_conflict {
        return Ok(false);
    }

    for (id_type, id_value) in &external_ids.values {
        let existing_id = lyra_db::external_ids::get(db, node_id, provider_id, id_type)?;
        let external_id_changed = existing_id
            .as_ref()
            .is_none_or(|existing| existing.resolved_value() != Some(id_value.as_str()));
        if !external_id_changed {
            continue;
        }

        lyra_db::external_ids::upsert(
            db,
            node_id,
            provider_id,
            id_type,
            id_value,
            IdSource::Resolved,
        )?;
    }

    // Every layer a plugin saves comes through here.
    #[cfg(test)]
    lyra_db::orphans::testing::assert_artists_tracked(db)?;

    Ok(true)
}

/// An artist a provider names by one of its external IDs.
pub(crate) struct ProviderArtist {
    pub(crate) id_type: String,
    pub(crate) id_value: String,
    pub(crate) artist_name: Option<String>,
    pub(crate) sort_name: Option<String>,
    pub(crate) artist_type: Option<ArtistType>,
    pub(crate) description: Option<String>,
    /// Whether an artist found by `artist_name` alone may take the ID.
    pub(crate) match_by_name: bool,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum EnsureArtistError {
    #[error(
        "{id_type} '{id_value}' is already attached to scanned artist type '{scanned_type}', not '{incoming_type}'"
    )]
    ScannedTypeConflict {
        id_type: String,
        id_value: String,
        scanned_type: ArtistType,
        incoming_type: ArtistType,
    },
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

/// Whether an artist found by name alone may take `id_value` as its `provider_id` `id_type`: not
/// when it holds another value, or kept one from a merged duplicate, since a name can't outweigh
/// an identity, and not when the provider recorded no match for it, which a later match of the
/// artist's own releases settles instead.
fn takes_provider_id_by_name(
    db: &impl DbAccess,
    artist_id: DbId,
    provider_id: &str,
    id_type: &str,
    id_value: &str,
) -> anyhow::Result<bool> {
    if let Some(existing) = lyra_db::external_ids::get(db, artist_id, provider_id, id_type)?
        && existing.id_value.trim() != id_value
    {
        return Ok(false);
    }
    Ok(
        lyra_db::external_ids::alias_values(db, artist_id, provider_id, id_type)?
            .iter()
            .all(|alias| alias == id_value),
    )
}

/// Resolves the artist `provider_id` names, by its external ID or else, when the request allows
/// it, by scan name, creating one when neither matches, and saves the provider's layer on it. A
/// scan name matches an artist's own or, when no artist goes by it, one a merge gave a single
/// artist, since that merge already took the name to name it; [`takes_provider_id_by_name`]
/// decides whether the artist found may take the ID.
pub(crate) fn ensure_provider_artist(
    db: &mut impl DbAccessMut,
    provider_id: &str,
    artist: ProviderArtist,
) -> Result<DbId, EnsureArtistError> {
    let ProviderArtist {
        id_type,
        id_value,
        artist_name,
        sort_name,
        artist_type,
        description,
        match_by_name,
    } = artist;
    // Scanned names are NFC, so a provider's spelling matches them only as NFC.
    let artist_name = artist_name.map(|name| lyra_metadata::normalize_unicode_nfc(&name));
    let scanned_type_conflicts =
        |db: &dyn lyra_db::DbAccess, artist_id: DbId| -> anyhow::Result<_> {
            Ok(match (scanned_artist_type(&db, artist_id)?, artist_type) {
                (Some(scanned_type), Some(incoming_type)) if scanned_type != incoming_type => {
                    Some((scanned_type, incoming_type))
                }
                _ => None,
            })
        };

    let mut resolved_artist_id = None;
    if let Some(owner_id) =
        lyra_db::external_ids::get_owner(db, provider_id, &id_type, &id_value, Some("Artist"))?
        && lyra_db::artists::get_by_id(db, owner_id)?.is_some()
    {
        if let Some((scanned_type, incoming_type)) = scanned_type_conflicts(&*db, owner_id)? {
            return Err(EnsureArtistError::ScannedTypeConflict {
                id_type,
                id_value,
                scanned_type,
                incoming_type,
            });
        }
        resolved_artist_id = Some(owner_id);
    }

    if resolved_artist_id.is_none()
        && match_by_name
        && let Some(scan_name) = artist_name.as_deref()
    {
        let mut candidates = lyra_db::artists::with_scan_name(db, scan_name)?
            .into_iter()
            .filter_map(|artist| artist.db_id.map(DbId::from))
            .collect::<Vec<_>>();
        candidates.sort_by_key(|id| id.0);

        for candidate_id in candidates {
            if scanned_type_conflicts(&*db, candidate_id)?.is_some() {
                continue;
            }

            if !takes_provider_id_by_name(&*db, candidate_id, provider_id, &id_type, &id_value)? {
                continue;
            }

            resolved_artist_id = Some(candidate_id);
            break;
        }
    }

    let artist_db_id = match resolved_artist_id {
        Some(existing) => existing,
        None => {
            lyra_db::artists::create(db, artist_name.as_deref().unwrap_or(&id_value), artist_type)?
        }
    };

    // Ensuring adds to what the provider knows of the artist: a field the
    // request supplies replaces the provider's own, and one it leaves out keeps
    // the stored value, so a partial credit doesn't erase a fuller match.
    let mut fields = lyra_db::metadata::layers::get_for_entity(db, artist_db_id)?
        .into_iter()
        .find(|layer| layer.source_id == provider_id)
        .map(|layer| {
            layer
                .fields
                .into_iter()
                .map(|(field, value)| (field, value.map(FieldInput::Value)))
                .collect::<FieldInputs>()
        })
        .unwrap_or_default();
    fields.extend(
        [
            (MetadataField::ArtistName, artist_name.map(Into::into)),
            (MetadataField::ArtistType, artist_type.map(Into::into)),
            (MetadataField::SortName, sort_name.map(Into::into)),
            (MetadataField::Description, description.map(Into::into)),
        ]
        .into_iter()
        .filter_map(|(field, value): (_, Option<FieldValue>)| {
            Some((field, Some(FieldInput::Value(value?))))
        }),
    );

    save_provider_layer(
        db,
        artist_db_id,
        provider_id,
        &ProviderValues {
            fields,
            ..Default::default()
        },
        &ProviderIds::new(HashMap::from([(id_type, id_value)])),
        &Default::default(),
    )?;

    Ok(artist_db_id)
}

/// Records that `provider_id` found no match for an entity: blanks `id_types`
/// and clears the provider's layer. Artists are shared across releases, so one
/// release failing to match says nothing about them: an artist keeps its layer
/// and any ID the provider already set.
pub(crate) fn mark_unmatched(
    db: &mut impl DbAccessMut,
    node_id: DbId,
    provider_id: &str,
    entity_type: EntityType,
    id_types: Vec<String>,
) -> anyhow::Result<()> {
    let is_artist = entity_type == EntityType::Artist;
    let mut external_ids = HashMap::new();
    for id_type in id_types {
        if is_artist
            && lyra_db::external_ids::get(db, node_id, provider_id, &id_type)?
                .is_some_and(|id| id.resolved_value().is_some_and(|value| !value.is_empty()))
        {
            continue;
        }
        external_ids.insert(id_type, String::new());
    }
    save_provider_layer(
        db,
        node_id,
        provider_id,
        &ProviderValues::default(),
        &ProviderIds::new(external_ids),
        &Default::default(),
    )?;
    if !is_artist {
        clear_provider_layer(db, node_id, provider_id)?;
    }
    Ok(())
}

/// Removes everything `provider_id` contributed to an entity's metadata, its
/// layer and custom fields, and re-applies what the other layers resolve to.
/// External IDs are left to the caller.
pub(crate) fn clear_provider_layer(
    db: &mut impl DbAccessMut,
    node_id: DbId,
    provider_id: &str,
) -> anyhow::Result<()> {
    let removed_layer = lyra_db::metadata::layers::remove(db, node_id, provider_id)?;
    let mut removed_custom_fields = false;
    for row in lyra_db::metadata::custom_fields::get_for_entity(db, node_id)? {
        if row.provider_id == provider_id {
            removed_custom_fields |=
                lyra_db::metadata::custom_fields::remove(db, node_id, provider_id, row.version)?;
        }
    }
    if removed_layer || removed_custom_fields {
        super::merging::apply_merged_metadata_to_entity(db, node_id)?;
    }
    Ok(())
}

#[cfg(test)]
mod replace_tests;

#[cfg(test)]
mod tests {
    use agdb::DbAny;
    use std::collections::{
        HashMap,
        HashSet,
    };

    use serde_json::json;

    use super::*;
    use crate::services::metadata::layers::json::inputs_from_json;
    use lyra_db::fixtures::{
        insert_artist,
        insert_release,
    };
    use lyra_db::test_db::new_test_db;

    fn ensured(db: &mut impl DbAccessMut, id_value: &str, name: &str) -> anyhow::Result<DbId> {
        ensured_matching(db, id_value, name, true)
    }

    fn ensured_matching(
        db: &mut impl DbAccessMut,
        id_value: &str,
        name: &str,
        match_by_name: bool,
    ) -> anyhow::Result<DbId> {
        Ok(ensure_provider_artist(
            db,
            "provider",
            ProviderArtist {
                id_type: "artist_id".to_string(),
                id_value: id_value.to_string(),
                artist_name: Some(name.to_string()),
                sort_name: None,
                artist_type: None,
                description: None,
                match_by_name,
            },
        )?)
    }

    #[test]
    fn an_ensured_artist_stays_until_a_collection_finds_it_unreferenced() -> anyhow::Result<()> {
        use lyra_db::orphans::testing::{
            assert_artists_tracked,
            drain_artists,
        };

        let mut db = new_test_db()?;
        lyra_db::providers::upsert(
            &mut db,
            &lyra_db::ProviderConfig {
                db_id: None,
                provider_id: "provider".to_string(),
                position: 0,
                enabled: true,
            },
        )?;
        let release_id = insert_release(&mut db, "Release")?;
        let credited = ensured(&mut db, "a-1", "Credited")?;
        let never_referenced = ensured(&mut db, "a-2", "Never Referenced")?;
        let credits = |artist_ids: &[DbId]| ProviderValues {
            credits: LayerCredits::from([(
                CreditType::Artist,
                artist_ids
                    .iter()
                    .map(|&artist_id| LayerCreditInput {
                        artist_id,
                        detail: None,
                    })
                    .collect(),
            )]),
            ..Default::default()
        };
        let none = ProviderIds::default();
        let no_custom = CustomFieldChanges::default();
        for artist in [credited, never_referenced] {
            assert!(lyra_db::artists::get_by_id(&db, artist)?.is_some());
        }
        assert_artists_tracked(&db)?;

        // The provider's later write references one of them.
        save_provider_layer(
            &mut db,
            release_id,
            "provider",
            &credits(&[credited]),
            &none,
            &no_custom,
        )?;
        assert_eq!(drain_artists(&mut db)?, 1);
        assert!(lyra_db::artists::get_by_id(&db, credited)?.is_some());
        assert!(lyra_db::artists::get_by_id(&db, never_referenced)?.is_none());

        // A refresh drops the credit in one write and names the artist again in a later one.
        save_provider_layer(
            &mut db,
            release_id,
            "provider",
            &credits(&[]),
            &none,
            &no_custom,
        )?;
        assert!(lyra_db::artists::get_by_id(&db, credited)?.is_some());
        assert_artists_tracked(&db)?;
        save_provider_layer(
            &mut db,
            release_id,
            "provider",
            &credits(&[credited]),
            &none,
            &no_custom,
        )?;
        assert_eq!(drain_artists(&mut db)?, 0);
        assert!(lyra_db::artists::get_by_id(&db, credited)?.is_some());

        save_provider_layer(
            &mut db,
            release_id,
            "provider",
            &credits(&[]),
            &none,
            &no_custom,
        )?;
        assert_eq!(drain_artists(&mut db)?, 1);
        assert!(lyra_db::artists::get_by_id(&db, credited)?.is_none());
        Ok(())
    }

    #[test]
    fn an_ordinary_save_keeps_the_fields_it_leaves_out() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        insert_provider(&mut db)?;
        let release_id = insert_release(&mut db, "Release")?;
        let values = |fields| ProviderValues {
            fields: inputs_from_json(fields),
            ..Default::default()
        };
        let dated = |db: &DbAny| -> anyhow::Result<_> {
            let release = lyra_db::releases::get_by_id(db, release_id)?.expect("release exists");
            Ok((release.description, release.release_date))
        };
        let none = ProviderIds::default();
        save_provider_layer(
            &mut db,
            release_id,
            "provider",
            &values(json!({"description": "Described", "release_date": "1999"})),
            &none,
            &Default::default(),
        )?;

        save_provider_layer(
            &mut db,
            release_id,
            "provider",
            &values(json!({"release_date": "2001"})),
            &none,
            &Default::default(),
        )?;
        assert_eq!(
            dated(&db)?,
            (Some("Described".to_string()), Some("2001".to_string())),
            "the field the save leaves out stays as stored"
        );

        replace_provider_layer(
            &mut db,
            release_id,
            "provider",
            &values(json!({"release_date": "2001"})),
            &none,
            &Default::default(),
        )?;
        assert_eq!(dated(&db)?, (None, Some("2001".to_string())));
        Ok(())
    }

    #[test]
    fn a_replacing_save_lets_what_it_leaves_out_fall_through() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let release_id = insert_release(&mut db, "Release")?;
        for (provider_id, position) in [("high", 0), ("low", 1)] {
            lyra_db::providers::upsert(
                &mut db,
                &lyra_db::ProviderConfig {
                    db_id: None,
                    provider_id: provider_id.to_string(),
                    position,
                    enabled: true,
                },
            )?;
        }
        let values = |fields| ProviderValues {
            fields: inputs_from_json(fields),
            ..Default::default()
        };
        let none = ProviderIds::default();
        let no_custom = CustomFieldChanges::default();
        let description = |db: &DbAny| -> anyhow::Result<_> {
            let release = lyra_db::releases::get_by_id(db, release_id)?.expect("release exists");
            Ok((release.description, release.release_date))
        };
        let high_layers = |db: &DbAny| -> anyhow::Result<usize> {
            Ok(lyra_db::metadata::layers::get_for_entity(db, release_id)?
                .iter()
                .filter(|layer| layer.source_id == "high")
                .count())
        };

        save_provider_layer(
            &mut db,
            release_id,
            "low",
            &values(json!({"description": "Low", "release_date": "1999"})),
            &none,
            &no_custom,
        )?;
        replace_provider_layer(
            &mut db,
            release_id,
            "high",
            &values(json!({"description": "High", "release_date": "2001"})),
            &none,
            &no_custom,
        )?;
        assert_eq!(
            description(&db)?,
            (Some("High".to_string()), Some("2001".to_string()))
        );

        // An updating save that supplies nothing keeps the stored layer.
        save_provider_layer(
            &mut db,
            release_id,
            "high",
            &values(json!({})),
            &none,
            &no_custom,
        )?;
        assert_eq!(
            description(&db)?,
            (Some("High".to_string()), Some("2001".to_string()))
        );

        replace_provider_layer(
            &mut db,
            release_id,
            "high",
            &values(json!({"release_date": "2001"})),
            &none,
            &no_custom,
        )?;
        assert_eq!(
            description(&db)?,
            (Some("Low".to_string()), Some("2001".to_string()))
        );

        replace_provider_layer(
            &mut db,
            release_id,
            "high",
            &values(json!({})),
            &none,
            &no_custom,
        )?;
        assert_eq!(
            description(&db)?,
            (Some("Low".to_string()), Some("1999".to_string()))
        );
        assert_eq!(
            high_layers(&db)?,
            0,
            "an empty replacing save removes the layer"
        );
        Ok(())
    }

    #[test]
    fn clearing_a_provider_layer_drops_its_fields_and_custom_fields() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let release_id = insert_release(&mut db, "Local Title")?;
        lyra_db::providers::upsert(
            &mut db,
            &lyra_db::ProviderConfig {
                db_id: None,
                provider_id: "provider".to_string(),
                position: 0,
                enabled: true,
            },
        )?;
        let mut local = LocalLayer::default();
        local.supply(MetadataField::ReleaseTitle, Some("Local Title"));
        db.transaction_mut(|t| local.save(t, release_id))?;
        save_provider_layer(
            &mut db,
            release_id,
            "provider",
            &ProviderValues {
                fields: inputs_from_json(json!({
                    "release_title": "Wrong Title",
                    "release_date": "1999",
                })),
                ..Default::default()
            },
            &Default::default(),
            &CustomFieldChanges {
                set: HashMap::from([(1, HashMap::from([("barcode".to_string(), json!("123"))]))]),
                ..Default::default()
            },
        )?;
        let matched = lyra_db::releases::get_by_id(&db, release_id)?.expect("release exists");
        assert_eq!(matched.release_title, "Wrong Title");
        assert_eq!(matched.release_date.as_deref(), Some("1999"));

        clear_provider_layer(&mut db, release_id, "provider")?;

        let cleared = lyra_db::releases::get_by_id(&db, release_id)?.expect("release exists");
        assert_eq!(cleared.release_title, "Local Title");
        assert_eq!(cleared.release_date, None);
        assert!(
            lyra_db::metadata::layers::get_for_entity(&db, release_id)?
                .iter()
                .all(|layer| layer.source_id != "provider")
        );
        assert!(lyra_db::metadata::custom_fields::get_for_entity(&db, release_id)?.is_empty());
        Ok(())
    }

    #[test]
    fn a_failed_apply_does_not_keep_the_saved_layer() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let release_id = insert_release(&mut db, "Release")?;
        // A stored value of the wrong type makes the release unreadable, so applying fails.
        db.exec_mut(
            agdb::QueryBuilder::insert()
                .values_uniform([("release_type", 7_i64).into()])
                .ids(release_id)
                .query(),
        )?;
        let save = |db: &mut DbAny| {
            db.transaction_mut(|t| {
                save_provider_layer(
                    t,
                    release_id,
                    "provider",
                    &ProviderValues {
                        fields: inputs_from_json(json!({"release_title": "Title"})),
                        ..Default::default()
                    },
                    &Default::default(),
                    &CustomFieldChanges::default(),
                )
            })
        };

        assert!(save(&mut db).is_err());
        assert!(lyra_db::metadata::layers::layer_id(&db, release_id, "provider")?.is_none());
        assert!(save(&mut db).is_err(), "a repeated save applies again");
        Ok(())
    }

    #[test]
    fn a_conflicting_artist_type_still_saves_relations() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let character = insert_artist(&mut db, "Character")?;
        let actor = insert_artist(&mut db, "Actor")?;
        let mut local = LocalLayer::default();
        local.supply(MetadataField::ArtistName, Some("Character"));
        local.supply(
            MetadataField::ArtistType,
            Some(lyra_db::ArtistType::Character),
        );
        db.transaction_mut(|t| local.save(t, character))?;
        lyra_db::providers::upsert(
            &mut db,
            &lyra_db::ProviderConfig {
                db_id: None,
                provider_id: "provider".to_string(),
                position: 0,
                enabled: true,
            },
        )?;

        let saved = save_provider_layer(
            &mut db,
            character,
            "provider",
            &ProviderValues {
                fields: inputs_from_json(json!({
                    "artist_name": "Renamed",
                    "artist_type": "person",
                })),
                relations: LayerRelations::from([(
                    lyra_db::ArtistRelationType::VoiceActor,
                    vec![LayerRelationInput {
                        artist_id: actor,
                        attributes: None,
                    }],
                )]),
                ..Default::default()
            },
            &ProviderIds::new(HashMap::from([(
                "artist_id".to_string(),
                "person-id".to_string(),
            )])),
            &Default::default(),
        )?;

        assert!(!saved, "the save reports that the artist took no identity");
        let artist = lyra_db::artists::get_by_id(&db, character)?.expect("artist exists");
        assert_eq!(artist.artist_type, Some(lyra_db::ArtistType::Character));
        assert_eq!(
            artist.artist_name, "Character",
            "conflicting fields are skipped"
        );
        assert!(
            lyra_db::external_ids::get(&db, character, "provider", "artist_id")?.is_none(),
            "a conflicting provider's ids are skipped"
        );
        let relations = lyra_db::artists::relations::get_relations_to(
            &db,
            character,
            Some(lyra_db::ArtistRelationType::VoiceActor),
        )?;
        assert_eq!(relations.len(), 1);
        assert_eq!(relations[0].1, actor);
        Ok(())
    }

    fn save_typed_provider_layer(
        db: &mut impl DbAccessMut,
        artist_id: DbId,
        artist_type: &str,
        provider_artist_id: &str,
    ) -> anyhow::Result<bool> {
        save_provider_layer(
            db,
            artist_id,
            "provider",
            &ProviderValues {
                fields: inputs_from_json(json!({"artist_type": artist_type})),
                ..Default::default()
            },
            &ProviderIds::new(HashMap::from([(
                "artist_id".to_string(),
                provider_artist_id.to_string(),
            )])),
            &Default::default(),
        )
    }

    fn provider_artist_id(db: &impl DbAccess, artist_id: DbId) -> anyhow::Result<Option<String>> {
        Ok(
            lyra_db::external_ids::get(db, artist_id, "provider", "artist_id")?
                .map(|id| id.id_value),
        )
    }

    fn insert_provider(db: &mut impl DbAccessMut) -> anyhow::Result<()> {
        lyra_db::providers::upsert(
            db,
            &lyra_db::ProviderConfig {
                db_id: None,
                provider_id: "provider".to_string(),
                position: 0,
                enabled: true,
            },
        )?;
        Ok(())
    }

    #[test]
    fn a_provider_corrects_the_artist_type_it_supplied() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        insert_provider(&mut db)?;
        let artist_id = insert_artist(&mut db, "Artist")?;
        save_typed_provider_layer(&mut db, artist_id, "person", "first-id")?;

        save_typed_provider_layer(&mut db, artist_id, "group", "second-id")?;

        let artist = lyra_db::artists::get_by_id(&db, artist_id)?.expect("artist exists");
        assert_eq!(artist.artist_type, Some(lyra_db::ArtistType::Group));
        assert_eq!(
            provider_artist_id(&db, artist_id)?.as_deref(),
            Some("second-id")
        );
        Ok(())
    }

    #[test]
    fn a_manual_artist_type_does_not_block_providers() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        insert_provider(&mut db)?;
        let artist_id = insert_artist(&mut db, "Artist")?;
        lyra_db::metadata::layers::upsert(
            &mut db,
            artist_id,
            &MetadataLayer::new(
                MANUAL_SOURCE_ID,
                json::fields_from_json(json!({"artist_type": "character"})),
                1,
            ),
        )?;
        crate::services::metadata::merging::apply_merged_metadata_to_entity(&mut db, artist_id)?;

        save_typed_provider_layer(&mut db, artist_id, "person", "provider-id")?;

        let artist = lyra_db::artists::get_by_id(&db, artist_id)?.expect("artist exists");
        assert_eq!(
            artist.artist_type,
            Some(lyra_db::ArtistType::Character),
            "the manual type still wins"
        );
        assert!(lyra_db::metadata::layers::layer_id(&db, artist_id, "provider")?.is_some());
        assert_eq!(
            provider_artist_id(&db, artist_id)?.as_deref(),
            Some("provider-id")
        );
        Ok(())
    }

    #[test]
    fn a_provider_id_leaves_the_user_set_id_effective() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        insert_provider(&mut db)?;
        let artist_id = insert_artist(&mut db, "Artist")?;
        lyra_db::external_ids::upsert(
            &mut db,
            artist_id,
            "provider",
            "artist_id",
            "user-id",
            lyra_db::IdSource::Manual,
        )?;

        save_typed_provider_layer(&mut db, artist_id, "person", "provider-id")?;

        let id = lyra_db::external_ids::get(&db, artist_id, "provider", "artist_id")?
            .expect("the id is kept");
        assert_eq!(id.id_value, "user-id", "the user's id stays effective");
        assert_eq!(id.source, lyra_db::IdSource::Manual);
        assert_eq!(
            id.resolved_value(),
            Some("provider-id"),
            "the provider's id is kept beneath"
        );
        Ok(())
    }

    fn musicbrainz_id(
        db: &impl DbAccess,
        node_id: DbId,
        id_type: &str,
    ) -> anyhow::Result<Option<String>> {
        Ok(lyra_db::external_ids::get(db, node_id, "musicbrainz", id_type)?.map(|id| id.id_value))
    }

    #[test]
    fn unmatching_an_artist_keeps_the_id_the_provider_set() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let matched = insert_artist(&mut db, "Matched")?;
        let unknown = insert_artist(&mut db, "Unknown")?;
        save_provider_layer(
            &mut db,
            matched,
            "musicbrainz",
            &ProviderValues {
                fields: inputs_from_json(json!({"artist_name": "Matched"})),
                ..Default::default()
            },
            &ProviderIds::new(HashMap::from([(
                "artist_id".to_string(),
                "artist-1".to_string(),
            )])),
            &Default::default(),
        )?;

        for artist in [matched, unknown] {
            mark_unmatched(
                &mut db,
                artist,
                "musicbrainz",
                EntityType::Artist,
                vec!["artist_id".to_string()],
            )?;
        }

        assert_eq!(
            musicbrainz_id(&db, matched, "artist_id")?.as_deref(),
            Some("artist-1")
        );
        assert!(
            lyra_db::metadata::layers::get_for_entity(&db, matched)?
                .iter()
                .any(|layer| layer.source_id == "musicbrainz")
        );
        assert_eq!(
            musicbrainz_id(&db, unknown, "artist_id")?.as_deref(),
            Some("")
        );
        Ok(())
    }

    #[test]
    fn unmatching_a_release_blanks_its_ids() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let release_id = insert_release(&mut db, "Release")?;
        save_provider_layer(
            &mut db,
            release_id,
            "musicbrainz",
            &ProviderValues::default(),
            &ProviderIds::new(HashMap::from([(
                "release_id".to_string(),
                "release-1".to_string(),
            )])),
            &Default::default(),
        )?;

        mark_unmatched(
            &mut db,
            release_id,
            "musicbrainz",
            EntityType::Release,
            vec!["release_id".to_string()],
        )?;

        assert_eq!(
            musicbrainz_id(&db, release_id, "release_id")?.as_deref(),
            Some("")
        );
        Ok(())
    }

    /// Saves `name` as the provider's artist name with `id_value` as its `artist_id`, declared
    /// unique, which may replace another value when `reassign` is set.
    fn save_identity(
        db: &mut impl DbAccessMut,
        artist_id: DbId,
        name: &str,
        id_value: &str,
        reassign: bool,
    ) -> anyhow::Result<bool> {
        let artist_id_type = HashSet::from(["artist_id".to_string()]);
        save_provider_layer(
            db,
            artist_id,
            "provider",
            &ProviderValues {
                fields: inputs_from_json(json!({ "artist_name": name })),
                ..Default::default()
            },
            &ProviderIds {
                values: HashMap::from([("artist_id".to_string(), id_value.to_string())]),
                unique: artist_id_type.clone(),
                reassign: if reassign {
                    artist_id_type
                } else {
                    HashSet::new()
                },
            },
            &Default::default(),
        )
    }

    fn artist_name(db: &impl DbAccess, artist_id: DbId) -> anyhow::Result<String> {
        Ok(lyra_db::artists::get_by_id(db, artist_id)?
            .ok_or_else(|| anyhow::anyhow!("artist missing"))?
            .artist_name)
    }

    #[test]
    fn a_layer_naming_another_unique_id_saves_nothing() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        insert_provider(&mut db)?;
        let artist_id = insert_artist(&mut db, "Amy")?;
        save_identity(&mut db, artist_id, "Amy Lee", "amy", false)?;

        save_identity(&mut db, artist_id, "Various Artists", "various", false)?;

        assert_eq!(provider_artist_id(&db, artist_id)?.as_deref(), Some("amy"));
        assert_eq!(
            artist_name(&db, artist_id)?,
            "Amy Lee",
            "the layer's fields are not saved"
        );

        save_identity(&mut db, artist_id, "Amy", "amy", false)?;
        assert_eq!(
            artist_name(&db, artist_id)?,
            "Amy",
            "the same identity saves"
        );
        Ok(())
    }

    #[test]
    fn a_reassigning_save_replaces_the_unique_id() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        insert_provider(&mut db)?;
        let artist_id = insert_artist(&mut db, "Amy")?;
        save_identity(&mut db, artist_id, "Amy", "old-amy", false)?;

        save_identity(&mut db, artist_id, "Amy Lee", "amy", true)?;

        assert_eq!(provider_artist_id(&db, artist_id)?.as_deref(), Some("amy"));
        assert_eq!(artist_name(&db, artist_id)?, "Amy Lee");
        Ok(())
    }

    #[test]
    fn only_a_different_unique_value_is_refused() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        insert_provider(&mut db)?;
        let winner = insert_artist(&mut db, "Amy")?;
        let loser = insert_artist(&mut db, "Amy Lee")?;
        save_identity(&mut db, winner, "Amy", "amy", false)?;
        save_identity(&mut db, loser, "Amy Lee", "amy-lee", false)?;
        lyra_db::external_ids::absorb(&mut db, winner, loser)?;

        // A value the entity kept from a merged duplicate names it already.
        save_identity(&mut db, winner, "Amy Lee", "amy-lee", false)?;
        assert_eq!(provider_artist_id(&db, winner)?.as_deref(), Some("amy"));
        assert_eq!(artist_name(&db, winner)?, "Amy Lee");

        // A blank value records no match rather than another identity.
        save_identity(&mut db, winner, "Amy", "", false)?;
        assert_eq!(provider_artist_id(&db, winner)?.as_deref(), Some(""));

        // An ID type not declared unique moves freely.
        let note = |value: &str| {
            ProviderIds::new(HashMap::from([("note".to_string(), value.to_string())]))
        };
        save_provider_layer(
            &mut db,
            winner,
            "provider",
            &ProviderValues::default(),
            &note("a"),
            &Default::default(),
        )?;
        save_provider_layer(
            &mut db,
            winner,
            "provider",
            &ProviderValues::default(),
            &note("b"),
            &Default::default(),
        )?;
        assert_eq!(
            lyra_db::external_ids::get(&db, winner, "provider", "note")?
                .map(|id| id.id_value)
                .as_deref(),
            Some("b")
        );
        Ok(())
    }

    #[test]
    fn a_manual_value_is_the_identity_a_layer_must_name() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        insert_provider(&mut db)?;
        let artist_id = insert_artist(&mut db, "Amy")?;
        save_identity(&mut db, artist_id, "Amy", "found-amy", false)?;
        lyra_db::external_ids::upsert(
            &mut db,
            artist_id,
            "provider",
            "artist_id",
            "chosen-amy",
            IdSource::Manual,
        )?;

        assert!(
            !save_identity(&mut db, artist_id, "Found Amy", "found-amy", false)?,
            "the value the user replaced names another artist"
        );
        assert_eq!(artist_name(&db, artist_id)?, "Amy");

        assert!(save_identity(
            &mut db,
            artist_id,
            "Chosen Amy",
            "chosen-amy",
            false
        )?);
        assert_eq!(artist_name(&db, artist_id)?, "Chosen Amy");
        assert_eq!(
            provider_artist_id(&db, artist_id)?.as_deref(),
            Some("chosen-amy")
        );
        Ok(())
    }

    /// An artist "Amy" holding the provider's `artist_id` only as "amy-lee", a value it kept
    /// from a merged-away duplicate.
    fn holding_only_a_merged_value(db: &mut DbAny) -> anyhow::Result<DbId> {
        let winner = insert_artist(db, "Amy")?;
        let loser = insert_artist(db, "Amy Lee")?;
        save_identity(db, winner, "Amy", "amy", false)?;
        save_identity(db, loser, "Amy Lee", "amy-lee", false)?;
        lyra_db::external_ids::absorb(db, winner, loser)?;
        let mut removed = vec![loser];
        for artist in [winner, loser] {
            removed.extend(
                lyra_db::external_ids::get_for_entity(db, artist)?
                    .into_iter()
                    .filter_map(|row| row.db_id.map(DbId::from)),
            );
        }
        db.exec_mut(agdb::QueryBuilder::remove().ids(removed).query())?;
        Ok(winner)
    }

    #[test]
    fn a_value_kept_from_a_merge_alone_is_an_identity() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        insert_provider(&mut db)?;
        let artist_id = holding_only_a_merged_value(&mut db)?;
        assert_eq!(provider_artist_id(&db, artist_id)?, None);

        assert!(!save_identity(
            &mut db,
            artist_id,
            "Other Amy",
            "other-amy",
            false
        )?);
        assert_eq!(artist_name(&db, artist_id)?, "Amy");
        assert_eq!(provider_artist_id(&db, artist_id)?, None);

        assert!(save_identity(
            &mut db, artist_id, "Amy Lee", "amy-lee", false
        )?);
        assert_eq!(artist_name(&db, artist_id)?, "Amy Lee");
        Ok(())
    }

    #[test]
    fn ensuring_without_name_matching_creates_an_artist() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        insert_provider(&mut db)?;
        let amy = insert_artist(&mut db, "Amy")?;

        let first = ensured_matching(&mut db, "amy-1", "amy", false)?;
        assert_ne!(first, amy, "the artist going by the name isn't taken");
        assert_eq!(provider_artist_id(&db, amy)?, None);
        assert_eq!(
            ensured_matching(&mut db, "amy-1", "amy", false)?,
            first,
            "the ID still finds its artist"
        );
        assert_ne!(ensured_matching(&mut db, "amy-2", "amy", false)?, first);
        Ok(())
    }

    #[test]
    fn ensuring_by_name_skips_an_artist_found_unmatched() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        insert_provider(&mut db)?;
        let unmatched = insert_artist(&mut db, "Amy")?;
        mark_unmatched(
            &mut db,
            unmatched,
            "provider",
            EntityType::Artist,
            vec!["artist_id".to_string()],
        )?;

        let unknown = insert_artist(&mut db, "Bea")?;

        assert_ne!(ensured(&mut db, "amy", "amy")?, unmatched);
        assert_eq!(provider_artist_id(&db, unmatched)?.as_deref(), Some(""));
        assert_eq!(
            ensured(&mut db, "bea", "bea")?,
            unknown,
            "one never looked at is found"
        );
        Ok(())
    }

    #[test]
    fn ensuring_by_name_skips_an_artist_keeping_another_value() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        insert_provider(&mut db)?;
        let winner = holding_only_a_merged_value(&mut db)?;

        assert_ne!(ensured(&mut db, "other-amy", "amy")?, winner);
        assert_eq!(
            ensured(&mut db, "amy-lee", "amy")?,
            winner,
            "the kept value finds it"
        );
        Ok(())
    }

    #[test]
    fn ensuring_by_name_finds_a_name_a_merge_kept() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        insert_provider(&mut db)?;
        let winner = insert_artist(&mut db, "Mr.Children")?;
        let loser = insert_artist(&mut db, "Mr Children")?;
        lyra_db::artists::absorb_scan_names(&mut db, winner, loser)?;
        db.exec_mut(agdb::QueryBuilder::remove().ids(loser).query())?;

        assert_eq!(ensured(&mut db, "mr-children", "mr children")?, winner);
        Ok(())
    }
}
