// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Merging one release into another, and which of several a merge keeps.

use std::{
    cmp::Ordering,
    collections::{
        BTreeSet,
        HashMap,
    },
};

use agdb::{
    DbAny,
    DbAnyTransactionMut,
    DbId,
};
use lyra_db::graph::RetargetLookup;

use crate::services::metadata::{
    layers::MANUAL_SOURCE_ID,
    merge_journal::Merge,
};

pub(crate) fn select_release_merge_winner(
    db: &DbAny,
    release_ids: &[DbId],
) -> anyhow::Result<DbId> {
    let mut winner = release_ids
        .first()
        .copied()
        .ok_or_else(|| anyhow::anyhow!("select_release_merge_winner called with empty list"))?;

    let mut winner_release = lyra_db::releases::get_by_id(db, winner)?
        .ok_or_else(|| anyhow::anyhow!("winner release {} missing", winner.0))?;
    let mut winner_tracks = lyra_db::tracks::get(db, winner)?;
    let mut winner_min_disc = winner_tracks.iter().filter_map(|track| track.disc).min();
    let mut winner_track_count = winner_tracks.len();
    let mut winner_created_at = winner_release.created_at_ms.unwrap_or(u64::MAX);

    for candidate in release_ids.iter().copied().skip(1) {
        let Some(candidate_release) = lyra_db::releases::get_by_id(db, candidate)? else {
            continue;
        };
        let candidate_tracks = lyra_db::tracks::get(db, candidate)?;
        let candidate_min_disc = candidate_tracks.iter().filter_map(|track| track.disc).min();
        let candidate_track_count = candidate_tracks.len();
        let candidate_created_at = candidate_release.created_at_ms.unwrap_or(u64::MAX);

        let ordering = lyra_db::compare_option(&candidate_min_disc, &winner_min_disc)
            .then_with(|| winner_track_count.cmp(&candidate_track_count))
            .then_with(|| candidate_created_at.cmp(&winner_created_at))
            .then_with(|| candidate.0.cmp(&winner.0));

        if ordering == Ordering::Less {
            winner = candidate;
            winner_release = candidate_release;
            winner_tracks = candidate_tracks;
            winner_min_disc = candidate_min_disc;
            winner_track_count = winner_tracks.len();
            winner_created_at = winner_release.created_at_ms.unwrap_or(u64::MAX);
        }
    }

    Ok(winner)
}

/// Merges `loser` into `winner`, returning the merge for the transaction's owner to record once
/// it has committed; `None` when they are one release. The dismissals naming `loser` name `winner`
/// in its place.
pub(crate) fn merge_release_into_inside_tx(
    db: &mut DbAnyTransactionMut<'_>,
    winner: DbId,
    loser: DbId,
) -> anyhow::Result<Option<Merge>> {
    if winner == loser {
        return Ok(None);
    }
    let merge = Merge::of(db, winner, loser)?;

    for library in lyra_db::libraries::get_by_release(db, loser)? {
        let Some(library_db_id) = library.db_id else {
            continue;
        };
        lyra_db::graph::ensure_owned_edge(db, library_db_id, winner)?;
    }

    // Every loser track moves to the winner, so its chains stay whole there.
    lyra_db::chains::move_release_chains(db, loser, winner)?;
    for track in lyra_db::tracks::get_direct(db, loser)? {
        let Some(track_db_id) = track.db_id.map(Into::into) else {
            continue;
        };
        lyra_db::releases::link_track(db, winner, track_db_id)?;
        // The loser goes below, with or without tracks.
        let _ = lyra_db::releases::unlink_track(db, loser, track_db_id)?;
    }

    lyra_db::external_ids::absorb_inside_tx(db, winner, loser)?;
    // A barcode links and separates releases as their IDs do, so the winner keeps the loser's.
    if let Some(barcode) = lyra_db::releases::get_by_id(db, loser)?.and_then(|loser| loser.barcode)
        && let Some(mut kept) = lyra_db::releases::get_by_id(db, winner)?
        && kept.barcode.is_none()
    {
        kept.barcode = Some(barcode);
        lyra_db::releases::update_in_transaction(db, &kept)?;
    }

    let mut winner_layers_by_source = HashMap::new();
    for layer in lyra_db::metadata::layers::get_for_entity(db, winner)? {
        winner_layers_by_source.insert(layer.source_id.clone(), layer);
    }
    for layer in lyra_db::metadata::layers::get_for_entity(db, loser)? {
        if layer.source_id == MANUAL_SOURCE_ID {
            // The winner's manual edits win; the loser's fill what they leave out.
            lyra_db::metadata::layers::fill_inside_tx(db, loser, winner, MANUAL_SOURCE_ID)?;
            continue;
        }
        let should_upsert = winner_layers_by_source
            .get(&layer.source_id)
            .is_none_or(|existing| layer.updated_at_ms > existing.updated_at_ms);
        if !should_upsert {
            continue;
        }

        lyra_db::metadata::layers::copy_inside_tx(db, loser, winner, &layer.source_id)?;
        winner_layers_by_source.insert(layer.source_id.clone(), layer);
    }
    lyra_db::labels::migrate_release_labels_inside_tx(db, winner, loser)?;
    crate::services::metadata::merging::apply_merged_metadata_to_entity_inside_tx(db, winner)?;

    lyra_db::metadata::custom_fields::copy_between_entities(db, loser, winner)?;
    lyra_db::favorites::retarget(db, loser, winner, RetargetLookup::Target)?;
    lyra_db::ratings::retarget(db, loser, winner, RetargetLookup::Target)?;
    lyra_db::tags::retarget(db, loser, winner, RetargetLookup::Target)?;
    lyra_db::playbacks::retarget_sources(db, loser, winner)?;

    lyra_db::dismissals::hand_over(db, loser, winner)?;

    // The winner keeps its own covers and takes the loser's for the sources it lacks.
    lyra_db::covers::adopt_missing(db, winner, loser)?;
    lyra_db::metadata::cascade_remove_entities_in_txn(db, &[loser])?;
    crate::services::covers::discard_listed_cover_files(db);

    Ok(Some(merge))
}

/// The libraries holding a release.
pub(crate) fn release_library_ids(
    db: &impl lyra_db::DbAccess,
    release_db_id: DbId,
) -> anyhow::Result<BTreeSet<String>> {
    Ok(lyra_db::libraries::get_by_release(db, release_db_id)?
        .into_iter()
        .map(|library| library.id)
        .collect())
}

#[cfg(test)]
mod tests {
    use agdb::DbAny;
    use serde_json::json;

    use super::*;
    use lyra_db::fixtures::{
        insert_artist,
        insert_release,
    };
    use lyra_db::test_db::new_test_db;

    fn merge_release_into(db: &mut DbAny, winner: DbId, loser: DbId) -> anyhow::Result<()> {
        db.transaction_mut(|transaction| {
            merge_release_into_inside_tx(transaction, winner, loser).map(|_| ())
        })?;
        lyra_db::orphans::testing::assert_artists_tracked(db)
    }

    #[test]
    fn release_merge_combines_manual_layers() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let winner = insert_release(&mut db, "Winner")?;
        let loser = insert_release(&mut db, "Loser")?;
        for (release, fields) in [
            (winner, json!({"labels": [{"name": "Manual"}]})),
            (
                loser,
                json!({"labels": [{"name": "Loser Manual"}], "genres": ["Loser Genre"]}),
            ),
        ] {
            let fields =
                crate::services::metadata::layers::json::resolved_fields_from_json(&mut db, fields);
            lyra_db::metadata::layers::upsert(
                &mut db,
                release,
                &lyra_db::MetadataLayer::new(MANUAL_SOURCE_ID, fields, 1),
            )?;
        }
        let layer = lyra_db::MetadataLayer::new(
            "local",
            crate::services::metadata::layers::json::resolved_fields_from_json(
                &mut db,
                json!({"labels": [{"name": "Provider"}]}),
            ),
            1,
        );
        lyra_db::metadata::layers::upsert(&mut db, loser, &layer)?;
        for release in [winner, loser] {
            crate::services::metadata::merging::apply_merged_metadata_to_entity(&mut db, release)?;
        }

        merge_release_into(&mut db, winner, loser)?;

        let labels = lyra_db::labels::get_for_release(&db, winner)?;
        assert_eq!(labels.len(), 1);
        assert_eq!(labels[0].label.name, "Manual");
        let genres = lyra_db::genres::get_for_release(&db, winner)?;
        assert_eq!(genres.len(), 1);
        assert_eq!(genres[0].name, "Loser Genre");
        Ok(())
    }

    #[test]
    fn release_merge_carries_the_newer_layers_relationship_edges() -> anyhow::Result<()> {
        use lyra_db::metadata::layers::{
            self,
            edges,
        };

        let mut db = new_test_db()?;
        let winner = insert_release(&mut db, "Winner")?;
        let loser = insert_release(&mut db, "Loser")?;
        let stale = insert_artist(&mut db, "Stale")?;
        let artist = insert_artist(&mut db, "Artist")?;
        let label_id = lyra_db::labels::resolve(
            &mut db,
            &lyra_db::labels::ResolveLabel {
                name: "Blue Note",
                external_id: None,
            },
        )?;
        let credit = |artist_id| edges::LayerCreditInput {
            artist_id,
            detail: None,
        };
        lyra_db::providers::upsert(
            &mut db,
            &lyra_db::ProviderConfig {
                db_id: None,
                provider_id: "provider".to_string(),
                position: 0,
                enabled: true,
            },
        )?;
        layers::upsert(
            &mut db,
            winner,
            &lyra_db::MetadataLayer::new("provider", Default::default(), 1).with_credits(
                std::collections::BTreeMap::from([(
                    lyra_db::CreditType::Artist,
                    vec![credit(stale)],
                )]),
            ),
        )?;
        let layer = lyra_db::MetadataLayer::new(
            "provider",
            crate::services::metadata::layers::json::resolved_fields_from_json(
                &mut db,
                serde_json::json!({
                    "genres": ["Jazz"],
                    "labels": [{"name": "Blue Note", "catalog_number": "BN-1"}],
                }),
            ),
            2,
        )
        .with_credits(std::collections::BTreeMap::from([(
            lyra_db::CreditType::Artist,
            vec![credit(artist)],
        )]));
        layers::upsert(&mut db, loser, &layer)?;

        merge_release_into(&mut db, winner, loser)?;

        let winner_layer = layers::layer_id(&db, winner, "provider")?.expect("winner layer");
        let credited: Vec<DbId> = edges::credits(&db, winner_layer)?
            .into_iter()
            .map(|link| link.target_id)
            .collect();
        assert_eq!(credited, vec![artist]);
        let labels = edges::labels(&db, winner_layer)?;
        assert_eq!(labels.len(), 1);
        assert_eq!(labels[0].target_id, label_id);
        assert_eq!(labels[0].edge.catalog_number.as_deref(), Some("BN-1"));
        assert!(lyra_db::labels::get_by_id(&db, label_id)?.is_some());
        assert!(!edges::is_referenced(&db, stale)?);
        let effective = lyra_db::labels::get_for_release(&db, winner)?;
        assert_eq!(effective.len(), 1);
        assert_eq!(effective[0].catalog_number.as_deref(), Some("BN-1"));
        let genres = lyra_db::genres::get_for_release(&db, winner)?;
        assert_eq!(genres.len(), 1);
        assert_eq!(genres[0].name, "Jazz");
        assert_eq!(lyra_db::credits::links_for_owner(&db, winner)?.len(), 1);
        assert_eq!(
            lyra_db::credits::links_for_owner(&db, winner)?[0].artist_id,
            artist,
            "the effective credits follow the carried layer"
        );
        Ok(())
    }

    #[test]
    fn release_merge_keeps_loser_credits_in_other_roles() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let winner = insert_release(&mut db, "Winner")?;
        let loser = insert_release(&mut db, "Loser")?;
        let artist = insert_artist(&mut db, "Artist")?;
        let credits = |roles: &[lyra_db::CreditType]| -> lyra_db::metadata::layers::LayerCredits {
            roles
                .iter()
                .map(|&role| {
                    (
                        role,
                        vec![lyra_db::metadata::layers::edges::LayerCreditInput {
                            artist_id: artist,
                            detail: None,
                        }],
                    )
                })
                .collect()
        };
        for (release, roles, updated_at_ms) in [
            (winner, &[lyra_db::CreditType::Artist][..], 1),
            (
                loser,
                &[lyra_db::CreditType::Artist, lyra_db::CreditType::Producer][..],
                2,
            ),
        ] {
            lyra_db::metadata::layers::upsert(
                &mut db,
                release,
                &lyra_db::MetadataLayer::new("local", Default::default(), updated_at_ms)
                    .with_credits(credits(roles)),
            )?;
        }

        merge_release_into(&mut db, winner, loser)?;

        let mut roles: Vec<lyra_db::CreditType> = lyra_db::credits::links_for_owner(&db, winner)?
            .into_iter()
            .map(|link| link.credit.credit_type)
            .collect();
        roles.sort_by_key(ToString::to_string);
        assert_eq!(
            roles,
            [lyra_db::CreditType::Artist, lyra_db::CreditType::Producer]
        );
        Ok(())
    }

    #[test]
    fn a_release_merge_keeps_the_losers_barcode_where_the_winner_has_none() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let winner = insert_release(&mut db, "Winner")?;
        let loser = insert_release(&mut db, "Loser")?;
        let mut stored = lyra_db::releases::get_by_id(&db, loser)?.expect("loser");
        stored.barcode = Some("012345678905".to_string());
        lyra_db::releases::update(&mut db, &stored)?;

        merge_release_into(&mut db, winner, loser)?;

        let merged = lyra_db::releases::get_by_id(&db, winner)?.expect("winner");
        assert_eq!(merged.barcode.as_deref(), Some("012345678905"));
        Ok(())
    }

    #[test]
    fn tied_releases_merge_into_the_older_then_the_lower_id() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let mut insert = |created_at_ms: Option<u64>| -> anyhow::Result<DbId> {
            let release_id = insert_release(&mut db, "Release")?;
            let mut release = lyra_db::releases::get_by_id(&db, release_id)?.expect("release");
            release.created_at_ms = created_at_ms;
            lyra_db::releases::update(&mut db, &release)?;
            Ok(release_id)
        };
        let undated = insert(None)?;
        let newer = insert(Some(200))?;
        let older = insert(Some(100))?;
        let also_older = insert(Some(100))?;

        assert_eq!(select_release_merge_winner(&db, &[newer, older])?, older);
        assert_eq!(select_release_merge_winner(&db, &[undated, newer])?, newer);
        assert_eq!(
            select_release_merge_winner(&db, &[also_older, older])?,
            older
        );
        Ok(())
    }
}
