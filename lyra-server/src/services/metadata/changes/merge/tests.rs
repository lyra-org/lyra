// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_db::DbAccessMut;

use std::collections::BTreeMap;
use std::path::Path;

use lyra_db::nanoid;
use lyra_db::{
    CreditType,
    IdSource,
    MetadataLayer,
    fixtures::{
        insert_artist,
        insert_release,
        insert_track,
    },
    genres::{
        ResolveExternalId,
        ResolveGenre,
    },
    labels::ResolveLabel,
    metadata::layers::edges::LayerCreditInput,
    playbacks::QueueSource,
    roots::{
        self,
        Root,
    },
    test_db::{
        insert_library,
        insert_user,
    },
};
use serde_json::{
    Value,
    json,
};

use super::*;
use crate::services::{
    STATE,
    auth::Principal,
    libraries::sync::sync_library,
    metadata::{
        changes::{
            ChangeSetError,
            model::{
                ChangePreview,
                ChangeResult,
                MetadataChange,
            },
        },
        cleanup::deduplicate_artists_by_external_id,
        folding::{
            FoldedTrack,
            MovedDisc,
        },
        id_links::DeclaredIds,
        layers::{
            ProviderArtist,
            ensure_provider_artist,
            json::resolved_fields_from_json,
        },
        merging::apply_merged_metadata_to_entity,
    },
    testing::{
        for_each_db_gap,
        init_default_test_state,
        run_with_recycle_at,
        runtime_test_lock,
        user_principal,
    },
};

async fn admin() -> anyhow::Result<Principal> {
    let user = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            lyra_db::roles::ensure_builtin_roles(db)?;
            let user = insert_user(db, &format!("merge-admin-{}", nanoid()))?;
            lyra_db::roles::ensure_user_has_role(db, user, lyra_db::roles::BUILTIN_ADMIN_ROLE)?;
            Ok(user)
        })
        .await?;
    user_principal(user).await
}

fn public_id(db: &impl DbAccess, id: DbId) -> String {
    lyra_db::lookup::find_id_by_db_id(db, id)
        .expect("lookup")
        .expect("public id")
}

fn public_ids(db: &impl DbAccess, ids: &[DbId]) -> Vec<String> {
    ids.iter().map(|&id| public_id(db, id)).collect()
}

/// A playback for each of `entities`, whose queue plays from it as `source` names it.
fn playbacks_from(
    db: &mut impl DbAccessMut,
    entities: &[DbId],
    source: fn(String) -> QueueSource,
) -> anyhow::Result<Vec<DbId>> {
    let user = insert_user(db, &format!("listener-{}", nanoid()))?;
    entities
        .iter()
        .map(|&entity| {
            let id = public_id(db, entity);
            lyra_db::fixtures::insert_sourced_playback(db, user, source(id))
        })
        .collect()
}

/// That each of the playbacks plays from `winner`, as `source` names it, the merges having moved
/// their sources onto it.
fn assert_sources_moved_to(
    db: &impl DbAccess,
    playbacks: &[DbId],
    winner: DbId,
    source: fn(String) -> QueueSource,
) -> anyhow::Result<()> {
    for &playback in playbacks {
        assert_eq!(
            lyra_db::fixtures::queue_source(db, playback)?,
            Some(source(public_id(db, winner)))
        );
    }
    assert_eq!(
        lyra_db::playbacks::count_sources_naming(db, winner)?,
        playbacks.len() as u64
    );
    Ok(())
}

fn operation_error(error: ChangeSetError) -> ChangeError {
    match error {
        ChangeSetError::Failed { error, .. } => error,
        other => panic!("not an operation's failure: {other:?}"),
    }
}

fn merge_change(
    winner_id: &str,
    loser_ids: &[String],
    expected: Option<Vec<ManualFill>>,
) -> MetadataChange {
    MetadataChange::Merge {
        winner_id: winner_id.to_string(),
        loser_ids: loser_ids.to_vec(),
        expected,
    }
}

async fn preview(
    principal: &Principal,
    winner_id: &str,
    loser_ids: &[String],
) -> Result<MergePreview, ChangeError> {
    let change = merge_change(winner_id, loser_ids, None);
    let mut results = super::super::preview(principal, &[change])
        .await
        .map_err(operation_error)?;
    match results.remove(0) {
        ChangePreview::Merge(preview) => Ok(preview),
        other => panic!("not a merge's preview: {other:?}"),
    }
}

async fn apply_merge(
    principal: &Principal,
    winner_id: &str,
    loser_ids: &[String],
    expected: Vec<ManualFill>,
) -> Result<MergeOutcome, ChangeError> {
    let change = merge_change(winner_id, loser_ids, Some(expected));
    let mut results = super::super::apply(principal, &[change])
        .await
        .map_err(operation_error)?;
    match results.remove(0) {
        ChangeResult::Merge(outcome) => Ok(outcome),
        other => panic!("not a merge's result: {other:?}"),
    }
}

/// Merges as a client does: with what a preview reported.
async fn merge(
    principal: &Principal,
    winner_id: &str,
    loser_ids: &[String],
) -> Result<MergeOutcome, ChangeError> {
    let expected = preview(principal, winner_id, loser_ids).await?.manual_fills;
    apply_merge(principal, winner_id, loser_ids, expected).await
}

async fn rename_genre(principal: &Principal, id: &str, name: &str) -> Result<String, ChangeError> {
    let change = |expected| MetadataChange::RenameGenre {
        genre_id: id.to_string(),
        name: name.to_string(),
        expected,
    };
    let previewed = super::super::preview(principal, &[change(None)])
        .await
        .map_err(operation_error)?;
    let [ChangePreview::RenameGenre { current_name, .. }] = previewed.as_slice() else {
        panic!("not a rename's preview: {previewed:?}");
    };
    let applied = super::super::apply(principal, &[change(Some(current_name.clone()))])
        .await
        .map_err(operation_error)?;
    let [ChangeResult::RenameGenre { name, .. }] = applied.as_slice() else {
        panic!("not a rename's result: {applied:?}");
    };
    Ok(name.clone())
}

async fn merge_ids(
    principal: &Principal,
    winner: DbId,
    losers: &[DbId],
) -> Result<MergeOutcome, ChangeError> {
    let (winner_id, loser_ids) = STATE
        .db
        .read(|db| -> anyhow::Result<_> { Ok((public_id(db, winner), public_ids(db, losers))) })?;
    merge(principal, &winner_id, &loser_ids).await
}

fn save_layer(
    db: &mut impl DbAccessMut,
    entity: DbId,
    source_id: &str,
    fields: Value,
) -> anyhow::Result<()> {
    let fields = resolved_fields_from_json(db, fields);
    lyra_db::metadata::layers::upsert(db, entity, &MetadataLayer::new(source_id, fields, 1))?;
    apply_merged_metadata_to_entity(db, entity)
}

fn insert_provider(
    db: &mut impl DbAccessMut,
    provider_id: &str,
    position: u32,
) -> anyhow::Result<()> {
    lyra_db::providers::upsert(
        db,
        &lyra_db::ProviderConfig {
            db_id: None,
            provider_id: provider_id.to_string(),
            position,
            enabled: true,
        },
    )?;
    Ok(())
}

fn genre_names(db: &impl DbAccess, release: DbId) -> anyhow::Result<Vec<String>> {
    let mut names: Vec<String> = lyra_db::genres::get_for_release(db, release)?
        .into_iter()
        .map(|genre| genre.name)
        .collect();
    names.sort();
    Ok(names)
}

fn genre_count(db: &impl DbAccess) -> anyhow::Result<usize> {
    Ok(roots::member_ids(db, Root::Genres)?.len())
}

fn label_count(db: &impl DbAccess) -> anyhow::Result<usize> {
    Ok(roots::member_ids(db, Root::Labels)?.len())
}

fn nodes_of_kind(db: &impl DbAccess, kind: &str) -> anyhow::Result<usize> {
    Ok(db
        .exec(
            agdb::QueryBuilder::search()
                .elements()
                .where_()
                .key("db_element_id")
                .value(kind)
                .query(),
        )?
        .elements
        .len())
}

/// Genres by the given names, each on a release of its own.
fn genres_on_releases(db: &mut impl DbAccessMut, names: &[&str]) -> anyhow::Result<Vec<DbId>> {
    let mut genres = Vec::new();
    for name in names {
        let release = insert_release(db, name)?;
        save_layer(db, release, "local", json!({ "genres": [name] }))?;
        genres.push(
            lyra_db::genres::find_by_name(db, name)?
                .ok_or_else(|| anyhow::anyhow!("genre {name} missing"))?,
        );
    }
    Ok(genres)
}

/// Both the scan's and a provider's way in find the winner under `name`, and create nothing.
fn assert_name_lands(db: &mut impl DbAccessMut, name: &str, winner: DbId) -> anyhow::Result<()> {
    let before = genre_count(db)?;
    assert_eq!(
        lyra_db::genres::resolve_by_name(db, name)?,
        winner,
        "{name}"
    );
    assert_eq!(
        lyra_db::genres::resolve(
            db,
            &ResolveGenre {
                name,
                aliases: &[],
                external_id: None,
            },
        )?,
        winner,
        "{name}"
    );
    assert_eq!(genre_count(db)?, before, "{name} created a genre");
    Ok(())
}

#[tokio::test]
async fn japanese_pop_spellings_merge_into_one_genre() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let names = [
        "J-pop",
        "Jpop",
        "Japanese Pop",
        "ジェイポップ",
        "ジェーポップ",
    ];
    let genres = STATE
        .db
        .write(|db| -> anyhow::Result<_> { genres_on_releases(db, &names) })
        .await?;

    let outcome = merge_ids(&admin, genres[0], &genres[1..]).await?;

    assert_eq!(outcome.kind, MergeKind::Genre);
    assert_eq!(outcome.counts.losers, 4);
    assert_eq!(outcome.counts.releases, 4);
    STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            assert_eq!(genre_count(db)?, 1);
            for name in names {
                assert_name_lands(db, name, genres[0])?;
            }
            assert_eq!(lyra_db::genres::get_releases(db, genres[0])?.len(), 5);
            Ok(())
        })
        .await
}

#[tokio::test]
async fn hip_hop_variants_merge_and_take_a_new_name() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let names = ["Hip-Hop/Rap", "Rap/Hip Hop", "hip hop"];
    let genres = STATE
        .db
        .write(|db| -> anyhow::Result<_> { genres_on_releases(db, &names) })
        .await?;
    merge_ids(&admin, genres[0], &genres[1..]).await?;
    let id = STATE.db.read(|db| public_id(db, genres[0]));

    let name = rename_genre(&admin, &id, " Hip Hop ").await?;

    assert_eq!(name, "Hip Hop");
    STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            assert_eq!(
                lyra_db::genres::get_by_id(db, genres[0])?
                    .expect("genre")
                    .name,
                "Hip Hop"
            );
            for name in names {
                assert_name_lands(db, name, genres[0])?;
            }
            Ok(())
        })
        .await
}

fn resolve_with_id(db: &mut impl DbAccessMut, name: &str, id_value: &str) -> anyhow::Result<DbId> {
    lyra_db::genres::resolve(
        db,
        &ResolveGenre {
            name,
            aliases: &[],
            external_id: Some(ResolveExternalId {
                provider_id: "provider",
                id_type: "genre_id",
                id_value,
            }),
        },
    )
}

#[tokio::test]
async fn provider_sourced_genres_keep_both_ids() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (winner, loser) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            Ok((
                resolve_with_id(db, "pop punk", "a")?,
                resolve_with_id(db, "pop-punk", "b")?,
            ))
        })
        .await?;

    merge_ids(&admin, winner, &[loser]).await?;

    STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            assert_name_lands(db, "pop-punk", winner)?;
            for (name, value) in [
                ("pop-punk", "b"),
                ("pop punk", "a"),
                ("other", "b"),
                ("x", "a"),
            ] {
                assert_eq!(resolve_with_id(db, name, value)?, winner, "{value}");
                assert_eq!(
                    lyra_db::external_ids::get(db, winner, "provider", "genre_id")?
                        .expect("row")
                        .id_value,
                    "a"
                );
            }
            assert_eq!(genre_count(db)?, 1);
            assert_eq!(nodes_of_kind(db, "ExternalIdAlias")?, 1);
            Ok(())
        })
        .await
}

#[tokio::test]
async fn a_genre_merges_into_its_own_parent_and_child() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let [top, middle, bottom] = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let [top, middle, bottom] = ["Top", "Middle", "Bottom"]
                .map(|name| lyra_db::genres::resolve_by_name(db, name).expect("genre"));
            lyra_db::genres::link_to_parent(db, middle, top)?;
            lyra_db::genres::link_to_parent(db, bottom, middle)?;
            Ok([top, middle, bottom])
        })
        .await?;
    let parents = |db: &lyra_db::DbRead<'_, '_>, genre| -> anyhow::Result<Vec<String>> {
        Ok(lyra_db::genres::get_parents(db, genre)?
            .into_iter()
            .map(|genre| genre.name)
            .collect())
    };

    merge_ids(&admin, middle, &[top]).await?;
    STATE.db.read(|db| -> anyhow::Result<()> {
        assert!(parents(db, middle)?.is_empty(), "its parent became itself");
        assert_eq!(parents(db, bottom)?, ["Middle"]);
        Ok(())
    })?;

    merge_ids(&admin, bottom, &[middle]).await?;
    STATE.db.read(|db| -> anyhow::Result<_> {
        assert!(parents(db, bottom)?.is_empty());
        assert!(lyra_db::genres::get_children(db, bottom)?.is_empty());
        Ok(())
    })
}

#[tokio::test]
async fn a_merge_closes_no_cycle_of_three() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let [a, b, c, loser] = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let genres = ["A", "B", "C", "L"]
                .map(|name| lyra_db::genres::resolve_by_name(db, name).expect("genre"));
            let [a, b, c, loser] = genres;
            // A → B → C, and C is a child of the loser: moved, it would close C → A.
            lyra_db::genres::link_to_parent(db, a, b)?;
            lyra_db::genres::link_to_parent(db, b, c)?;
            lyra_db::genres::link_to_parent(db, c, loser)?;
            Ok(genres)
        })
        .await?;

    merge_ids(&admin, a, &[loser]).await?;

    STATE.db.read(|db| -> anyhow::Result<_> {
        assert!(lyra_db::genres::get_parents(db, c)?.is_empty());
        assert_eq!(lyra_db::genres::get_parents(db, a)?.len(), 1);
        assert_eq!(lyra_db::genres::get_parents(db, b)?.len(), 1);
        Ok(())
    })
}

#[tokio::test]
async fn every_layer_moves_and_one_holding_both_keeps_the_winner_once() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (release, winner, loser, other) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            insert_provider(db, "provider", 0)?;
            let release = insert_release(db, "Release")?;
            save_layer(
                db,
                release,
                "local",
                json!({ "genres": ["Jpop", "Other", "J-pop"] }),
            )?;
            // This layer wins, which leaves the loser in the layer below alone.
            save_layer(db, release, "provider", json!({ "genres": ["Other"] }))?;
            let winner = lyra_db::genres::find_by_name(db, "J-pop")?.expect("winner");
            let loser = lyra_db::genres::find_by_name(db, "Jpop")?.expect("loser");
            let other = lyra_db::genres::find_by_name(db, "Other")?.expect("other");
            Ok((release, winner, loser, other))
        })
        .await?;

    merge_ids(&admin, winner, &[loser]).await?;

    STATE.db.read(|db| -> anyhow::Result<_> {
        let layer = lyra_db::metadata::layers::layer_id(db, release, "local")?.expect("layer");
        let ids: Vec<DbId> = lyra_db::metadata::layers::edges::genres(db, layer)?
            .into_iter()
            .map(|link| link.target_id)
            .collect();
        assert_eq!(ids, [other, winner]);
        assert_eq!(genre_names(db, release)?, ["Other"]);
        Ok(())
    })
}

#[tokio::test]
async fn a_locked_release_keeps_its_genre_through_the_winner() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (release, genres) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let genres = genres_on_releases(db, &["J-pop", "Jpop"])?;
            let release = lyra_db::genres::get_releases(db, genres[1])?[0];
            lyra_db::entities::set_locked(db, release, true)?;
            Ok((release, genres))
        })
        .await?;

    merge_ids(&admin, genres[0], &genres[1..]).await?;

    STATE.db.read(|db| -> anyhow::Result<_> {
        assert_eq!(genre_names(db, release)?, ["J-pop"]);
        Ok(())
    })
}

#[tokio::test]
async fn a_blank_winner_is_refused_and_a_blank_loser_leaves_no_alias() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (named, blank) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            Ok((
                lyra_db::genres::resolve_by_name(db, "Soundtrack")?,
                lyra_db::genres::resolve_by_name(db, "  ")?,
            ))
        })
        .await?;

    assert!(matches!(
        merge_ids(&admin, blank, &[named]).await,
        Err(ChangeError::Invalid(_))
    ));

    merge_ids(&admin, named, &[blank]).await?;
    STATE.db.read(|db| -> anyhow::Result<_> {
        assert_eq!(nodes_of_kind(db, "GenreAlias")?, 0);
        assert_eq!(genre_count(db)?, 1);
        Ok(())
    })
}

#[tokio::test]
async fn renames_follow_the_name_rules() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (genre, other, id) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let genres = genres_on_releases(db, &["Rock", "Pop"])?;
            lyra_db::genres::resolve(
                db,
                &ResolveGenre {
                    name: "Pop",
                    aliases: &[("Popular", None)],
                    external_id: None,
                },
            )?;
            let id = public_id(db, genres[0]);
            Ok((genres[0], genres[1], id))
        })
        .await?;

    for blank in ["", "   "] {
        assert!(matches!(
            rename_genre(&admin, &id, blank).await,
            Err(ChangeError::Invalid(_))
        ));
    }
    for taken in ["pop", "POPULAR"] {
        assert!(matches!(
            rename_genre(&admin, &id, taken).await,
            Err(ChangeError::Conflict(_))
        ));
    }
    assert_eq!(rename_genre(&admin, &id, "ROCK").await?, "ROCK");
    assert_eq!(STATE.db.read(|db| nodes_of_kind(db, "GenreAlias"))?, 1);

    assert_eq!(rename_genre(&admin, &id, "Rock Music").await?, "Rock Music");
    STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            assert_eq!(lyra_db::genres::resolve_by_name(db, "rock")?, genre);
            assert_eq!(lyra_db::genres::resolve_by_name(db, "popular")?, other);
            Ok(())
        })
        .await
}

fn credited_release(db: &mut impl DbAccessMut, title: &str, artist: DbId) -> anyhow::Result<DbId> {
    let release = insert_release(db, title)?;
    lyra_db::metadata::layers::upsert(
        db,
        release,
        &MetadataLayer::new("local", Default::default(), 1).with_credits(BTreeMap::from([(
            CreditType::Artist,
            vec![LayerCreditInput {
                artist_id: artist,
                detail: None,
            }],
        )])),
    )?;
    apply_merged_metadata_to_entity(db, release)?;
    Ok(release)
}

fn provider_artist(id_value: &str, name: &str) -> ProviderArtist {
    ProviderArtist {
        id_type: "artist_id".to_string(),
        id_value: id_value.to_string(),
        artist_name: Some(name.to_string()),
        sort_name: None,
        artist_type: None,
        description: None,
        match_by_name: true,
    }
}

#[tokio::test]
async fn artists_merge_with_their_credits_and_both_ids() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (winner, loser, release) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            insert_provider(db, "provider", 0)?;
            let winner = insert_artist(db, "Winner")?;
            let loser = insert_artist(db, "Loser")?;
            credited_release(db, "Kept", winner)?;
            let release = credited_release(db, "Moved", loser)?;
            for (artist, value) in [(winner, "a"), (loser, "b")] {
                lyra_db::external_ids::upsert(
                    db,
                    artist,
                    "provider",
                    "artist_id",
                    value,
                    IdSource::Resolved,
                )?;
            }
            Ok((winner, loser, release))
        })
        .await?;

    let outcome = merge_ids(&admin, winner, &[loser]).await?;

    assert_eq!(outcome.counts.releases, 1);
    STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            assert!(lyra_db::artists::get_by_id(db, loser)?.is_none());
            let credited: Vec<DbId> = lyra_db::artists::get(db, release)?
                .into_iter()
                .filter_map(|artist| artist.db_id.map(DbId::from))
                .collect();
            assert_eq!(credited, [winner]);
            // A provider naming either ID finds the winner, whose own ID stays.
            for value in ["b", "a", "b"] {
                assert_eq!(
                    ensure_provider_artist(db, "provider", provider_artist(value, "Loser"))
                        .expect("artist"),
                    winner
                );
                assert_eq!(
                    lyra_db::external_ids::get(db, winner, "provider", "artist_id")?
                        .expect("row")
                        .id_value,
                    "a"
                );
            }
            assert_eq!(roots::member_ids(db, Root::Artists)?.len(), 1);
            Ok(())
        })
        .await
}

#[tokio::test]
async fn chained_artist_merges_leave_one_of_each_row() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let [first, second, third] = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let artists =
                ["First", "Second", "Third"].map(|name| insert_artist(db, name).expect("artist"));
            for (artist, value) in artists.iter().zip(["a", "b", "c"]) {
                lyra_db::external_ids::upsert(
                    db,
                    *artist,
                    "provider",
                    "artist_id",
                    value,
                    IdSource::Resolved,
                )?;
            }
            Ok(artists)
        })
        .await?;
    let artist = |id| QueueSource::Artist { id };
    let playbacks = STATE
        .db
        .write(|db| playbacks_from(db, &[second, third], artist))
        .await?;

    merge_ids(&admin, second, &[third]).await?;
    merge_ids(&admin, first, &[second]).await?;

    STATE.db.read(|db| -> anyhow::Result<_> {
        assert_sources_moved_to(db, &playbacks, first, artist)?;
        assert_eq!(nodes_of_kind(db, "ExternalId")?, 1);
        assert_eq!(nodes_of_kind(db, "ExternalIdAlias")?, 2);
        for value in ["a", "b", "c"] {
            assert_eq!(
                lyra_db::external_ids::get_owner(
                    db,
                    "provider",
                    "artist_id",
                    value,
                    Some("Artist")
                )?,
                Some(first)
            );
        }
        Ok(())
    })
}

#[tokio::test]
async fn chained_genre_merges_leave_one_of_each_row() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let [first, second, third] = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let first = resolve_with_id(db, "First", "a")?;
            let second = resolve_with_id(db, "Second", "b")?;
            let third = resolve_with_id(db, "Third", "c")?;
            Ok([first, second, third])
        })
        .await?;
    let genre = |id| QueueSource::Genre { id };
    let playbacks = STATE
        .db
        .write(|db| playbacks_from(db, &[second, third], genre))
        .await?;

    merge_ids(&admin, second, &[third]).await?;
    merge_ids(&admin, first, &[second]).await?;

    STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            assert_sources_moved_to(db, &playbacks, first, genre)?;
            assert_eq!(genre_count(db)?, 1);
            assert_eq!(nodes_of_kind(db, "GenreAlias")?, 2);
            assert_eq!(nodes_of_kind(db, "ExternalId")?, 1);
            assert_eq!(nodes_of_kind(db, "ExternalIdAlias")?, 2);
            for (name, value) in [("Second", "b"), ("Third", "c")] {
                assert_name_lands(db, name, first)?;
                assert_eq!(resolve_with_id(db, "x", value)?, first);
            }
            Ok(())
        })
        .await
}

#[tokio::test]
async fn chained_label_merges_leave_one_of_each_row() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let [first, second, third] = STATE.db.write(|db| -> anyhow::Result<_> {
        let mut labels = Vec::new();
        for (name, value) in [("First", "a"), ("Second", "b"), ("Third", "c")] {
            let release = insert_release(db, name)?;
            save_layer(
                db,
                release,
                "local",
                json!({"labels": [{
                    "name": name,
                    "external_id": {"provider_id": "provider", "id_type": "label_id", "id_value": value},
                }]}),
            )?;
            labels.push(lyra_db::labels::find_by_name(db, name)?.expect("label"));
        }
        Ok(<[DbId; 3]>::try_from(labels).expect("three labels"))
    }).await?;
    let label = |id| QueueSource::Label { id };
    let playbacks = STATE
        .db
        .write(|db| playbacks_from(db, &[second, third], label))
        .await?;

    merge_ids(&admin, second, &[third]).await?;
    merge_ids(&admin, first, &[second]).await?;

    STATE.db.read(|db| -> anyhow::Result<_> {
        assert_sources_moved_to(db, &playbacks, first, label)?;
        assert_eq!(label_count(db)?, 1);
        assert_eq!(nodes_of_kind(db, "LabelAlias")?, 2);
        assert_eq!(nodes_of_kind(db, "ExternalId")?, 1);
        assert_eq!(nodes_of_kind(db, "ExternalIdAlias")?, 2);
        assert_eq!(lyra_db::labels::get_releases(db, first)?.len(), 3);
        Ok(())
    })
}

#[tokio::test]
async fn chained_release_merges_leave_one_of_each_row() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let [first, second, third] = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let library = insert_library(db, "Music", "/music")?;
            let releases = ["First", "Second", "Third"]
                .map(|title| insert_release(db, title).expect("release"));
            for (release, value) in releases.iter().zip(["a", "b", "c"]) {
                lyra_db::graph::ensure_owned_edge(db, library, *release)?;
                let track = insert_track(db, value)?;
                lyra_db::releases::link_track(db, *release, track)?;
                lyra_db::external_ids::upsert(
                    db,
                    *release,
                    "provider",
                    "release_id",
                    value,
                    IdSource::Resolved,
                )?;
            }
            Ok(releases)
        })
        .await?;
    let release = |id| QueueSource::Release { id };
    let playbacks = STATE
        .db
        .write(|db| playbacks_from(db, &[second, third], release))
        .await?;

    merge_ids(&admin, second, &[third]).await?;
    merge_ids(&admin, first, &[second]).await?;

    STATE.db.read(|db| -> anyhow::Result<_> {
        assert_sources_moved_to(db, &playbacks, first, release)?;
        assert_eq!(roots::member_ids(db, Root::Releases)?, [first]);
        assert_eq!(lyra_db::tracks::get_direct(db, first)?.len(), 3);
        assert_eq!(nodes_of_kind(db, "ExternalId")?, 1);
        assert_eq!(nodes_of_kind(db, "ExternalIdAlias")?, 2);
        Ok(())
    })
}

/// Gives `release` a cover of its own.
fn insert_cover(db: &mut impl DbAccessMut, release: DbId) -> anyhow::Result<()> {
    let id = nanoid();
    lyra_db::covers::upsert(
        db,
        release,
        lyra_db::covers::CoverSource::Local,
        lyra_db::Cover {
            db_id: None,
            path: format!("/covers/{id}.png"),
            id,
            mime_type: "image/png".to_string(),
            hash: "a".repeat(64),
            blurhash: None,
            provider_id: None,
        },
    )?;
    Ok(())
}

/// However many releases and tracks a change set merges, each playlist holding them recomputes its
/// cover once, and ends on the one its final entries call for.
#[tokio::test]
async fn release_merges_sync_each_playlist_cover_once() -> anyhow::Result<()> {
    use lyra_db::covers::display;

    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (releases, playlists) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let library = insert_library(db, "Music", "/music")?;
            let owner = insert_user(db, "playlist-owner")?;
            let mut playlists = Vec::new();
            for name in ["One", "Two"] {
                playlists.push(lyra_db::playlists::create(
                    db,
                    &lyra_db::Playlist {
                        db_id: None,
                        id: nanoid(),
                        name: name.to_string(),
                        description: None,
                        is_public: Some(false),
                        created_at_ms: None,
                        updated_at_ms: None,
                        revision: 1,
                        created_request_id: None,
                    },
                    owner,
                    &[],
                )?);
            }
            let mut releases = Vec::new();
            for index in 0..6 {
                let release = insert_release(db, &format!("Release {index}"))?;
                lyra_db::graph::ensure_owned_edge(db, library, release)?;
                // Both winners start without a cover, so every playlist shows a loser's.
                if index >= 2 {
                    insert_cover(db, release)?;
                }
                for place in 0..3 {
                    let track = insert_track(db, &format!("Track {index}.{place}"))?;
                    lyra_db::releases::link_track(db, release, track)?;
                    for &playlist in &playlists {
                        lyra_db::playlists::add_track(db, playlist, track)?;
                    }
                }
                releases.push(release);
            }
            display::sync_playlist_covers(db, &playlists)?;
            Ok((releases, playlists))
        })
        .await?;
    let ids = STATE.db.read(|db| public_ids(db, &releases));

    display::reset_playlist_cover_sync_count();
    super::super::apply(
        &admin,
        &[
            merge_change(&ids[0], &ids[2..4], Some(Vec::new())),
            merge_change(&ids[1], &ids[4..6], Some(Vec::new())),
        ],
    )
    .await
    .map_err(operation_error)?;
    assert_eq!(display::playlist_cover_sync_count(), playlists.len());

    STATE.db.read(|db| -> anyhow::Result<_> {
        for playlist_db_id in playlists {
            let playlist = lyra_db::playlists::get_by_id(db, playlist_db_id)?.expect("playlist");
            let sources = display::playlist_cover_sources(db, playlist_db_id)?;
            assert_eq!(sources.len(), 2, "each winner took a loser's cover");
            let (_, profile) = display::get_profile(
                db,
                display::DisplayCoverScope::Instance,
                display::DisplayCoverTargetKind::Playlist,
                None,
                &playlist.id,
            )?
            .expect("profile");
            let winner =
                display::get_winner(db, &profile, display::DisplayCoverWinnerKind::Random)?;
            assert_eq!(
                winner.map(|winner| winner.release_db_id),
                Some(sources[0].1)
            );
        }
        Ok(())
    })
}

#[tokio::test]
async fn a_locked_winner_takes_loser_manual_values_for_its_empty_keys() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (winner, loser, library) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let library = insert_library(db, "Music", "/music")?;
            let winner = insert_release(db, "Winner")?;
            let loser = insert_release(db, "Loser")?;
            for release in [winner, loser] {
                lyra_db::graph::ensure_owned_edge(db, library, release)?;
            }
            save_layer(
                db,
                winner,
                MANUAL_SOURCE_ID,
                json!({"release_title": "Edited"}),
            )?;
            save_layer(
                db,
                loser,
                MANUAL_SOURCE_ID,
                json!({"release_title": "Other", "description": "From the loser"}),
            )?;
            save_layer(db, loser, "local", json!({"release_type": "single"}))?;
            lyra_db::entities::set_locked(db, winner, true)?;
            Ok((winner, loser, library))
        })
        .await?;
    let (winner_id, loser_id) = STATE
        .db
        .read(|db| -> anyhow::Result<_> { Ok((public_id(db, winner), public_id(db, loser))) })?;

    let preview = preview(&admin, &winner_id, std::slice::from_ref(&loser_id)).await?;
    assert_eq!(preview.locked_ids, std::slice::from_ref(&winner_id));
    assert_eq!(
        preview.manual_fills,
        [ManualFill {
            key: "description".to_string(),
            value: json!("From the loser"),
        }]
    );

    merge(&admin, &winner_id, &[loser_id]).await?;

    STATE.db.read(|db| -> anyhow::Result<_> {
        let release = lyra_db::releases::get_by_id(db, winner)?.expect("release");
        assert_eq!(release.release_title, "Edited");
        assert_eq!(release.description.as_deref(), Some("From the loser"));
        assert!(release.release_type.is_none(), "provider data stays out");
        assert_eq!(lyra_db::releases::get_direct(db, library)?.len(), 1);
        Ok(())
    })
}

#[tokio::test]
async fn a_merge_overrides_a_losers_lock() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (winner, loser) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let winner = insert_artist(db, "Winner")?;
            let loser = insert_artist(db, "Loser")?;
            lyra_db::entities::set_locked(db, loser, true)?;
            Ok((winner, loser))
        })
        .await?;

    merge_ids(&admin, winner, &[loser]).await?;

    assert!(
        STATE
            .db
            .read(|db| lyra_db::artists::get_by_id(db, loser))?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn releases_merge_in_one_library_and_preview_reports_shared_numbers() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (winner, loser, library) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let library = insert_library(db, "Music", "/music")?;
            let winner = insert_release(db, "Winner")?;
            let loser = insert_release(db, "Loser")?;
            for (release, number) in [(winner, 1), (loser, 1), (loser, 2)] {
                lyra_db::graph::ensure_owned_edge(db, library, release)?;
                let track = insert_track(db, "Track")?;
                save_layer(db, track, "local", json!({"track": number, "disc": 1}))?;
                lyra_db::releases::link_track(db, release, track)?;
            }
            for (release, value) in [(winner, "a"), (loser, "b")] {
                lyra_db::external_ids::upsert(
                    db,
                    release,
                    "provider",
                    "release_id",
                    value,
                    IdSource::Resolved,
                )?;
            }
            Ok((winner, loser, library))
        })
        .await?;
    let (winner_id, loser_id) = STATE
        .db
        .read(|db| -> anyhow::Result<_> { Ok((public_id(db, winner), public_id(db, loser))) })?;

    let preview = preview(&admin, &winner_id, std::slice::from_ref(&loser_id)).await?;
    assert_eq!(
        preview.release_plans,
        [ReleaseMergePlan {
            loser_id: loser_id.clone(),
            folded_tracks: Vec::new(),
            moved_discs: vec![MovedDisc {
                from: 1,
                to: 2,
                new: true
            }],
            kept_apart: Vec::new(),
        }],
        "the loser's disc holds other tracks, so it becomes a disc of its own"
    );
    assert_eq!(preview.outcome.counts.tracks, 2);
    assert_eq!(preview.kept_external_ids.len(), 1);
    assert_eq!(preview.kept_external_ids[0].id_value, "b");
    assert!(
        STATE
            .db
            .read(|db| lyra_db::releases::get_by_id(db, loser))?
            .is_some(),
        "a preview changes nothing"
    );

    let outcome = merge(&admin, &winner_id, &[loser_id]).await?;

    assert_eq!(outcome.counts, preview.outcome.counts);
    STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            assert_eq!(lyra_db::tracks::get_direct(db, winner)?.len(), 3);
            assert_eq!(lyra_db::releases::get_direct(db, library)?.len(), 1);
            // A provider writing the loser's ID leaves the winner's alone.
            lyra_db::external_ids::upsert(
                db,
                winner,
                "provider",
                "release_id",
                "b",
                IdSource::Resolved,
            )?;
            assert_eq!(
                lyra_db::external_ids::get(db, winner, "provider", "release_id")?
                    .expect("row")
                    .id_value,
                "a"
            );
            assert_eq!(
                lyra_db::external_ids::get_owner(
                    db,
                    "provider",
                    "release_id",
                    "b",
                    Some("Release")
                )?,
                Some(winner)
            );
            Ok(())
        })
        .await
}

#[tokio::test]
async fn releases_in_different_libraries_stay_apart_and_the_same_track_folds() -> anyhow::Result<()>
{
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (winner, elsewhere, both, same_track, tracks) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let a = insert_library(db, "A", "/a")?;
            let b = insert_library(db, "B", "/b")?;
            let release =
                |db: &mut lyra_db::DbWrite<'_, '_>, libraries: &[DbId]| -> anyhow::Result<DbId> {
                    let release = insert_release(db, "Release")?;
                    for &library in libraries {
                        lyra_db::graph::ensure_owned_edge(db, library, release)?;
                    }
                    Ok(release)
                };
            let winner = release(db, &[a])?;
            let elsewhere = release(db, &[b])?;
            let both = release(db, &[a, b])?;
            let same_track = release(db, &[a])?;
            let mut tracks = Vec::new();
            for (owner, title) in [(winner, "Track"), (same_track, "Track (Remaster)")] {
                let track = insert_track(db, title)?;
                save_layer(db, track, "local", json!({"track": 1}))?;
                lyra_db::releases::link_track(db, owner, track)?;
                lyra_db::external_ids::upsert(
                    db,
                    track,
                    "provider",
                    "recording_id",
                    "shared",
                    IdSource::Resolved,
                )?;
                tracks.push(track);
            }
            Ok((winner, elsewhere, both, same_track, tracks))
        })
        .await?;

    for loser in [elsewhere, both] {
        assert!(matches!(
            merge_ids(&admin, winner, &[loser]).await,
            Err(ChangeError::Conflict(_))
        ));
    }

    STATE.db.read(|db| -> anyhow::Result<_> {
        let context = ChangeContext {
            principal: admin.clone(),
            unique_track_ids: HashSet::from([("provider".to_string(), "recording_id".to_string())]),
            runs: None,
        };
        let targets = Targets {
            kind: MergeKind::Release,
            winner,
            losers: vec![same_track],
        };
        let plans = release_plans(db, &context, &targets)?;
        assert_eq!(
            plans[0].folded_tracks,
            [FoldedTrack {
                track_id: public_id(db, tracks[0]),
                folded_track_id: public_id(db, tracks[1]),
                disc: 1,
                track: 1,
            }],
            "a shared unique track ID folds the tracks into one"
        );
        Ok(())
    })
}

#[tokio::test]
async fn labels_merge_with_catalog_numbers_ids_and_names() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let label = |name: &str, catalog: &str, id: &str| {
        json!({
            "name": name,
            "catalog_number": catalog,
            "external_id": {"provider_id": "provider", "id_type": "label_id", "id_value": id},
        })
    };
    let (winner, loser, both, moved) = STATE.db.write(|db| -> anyhow::Result<_> {
        let both = insert_release(db, "Both")?;
        save_layer(
            db,
            both,
            "local",
            json!({"labels": [label("Blue Note", "W-1", "a"), label("Blue Note Records", "L-1", "b")]}),
        )?;
        let moved = insert_release(db, "Moved")?;
        save_layer(
            db,
            moved,
            "local",
            json!({"labels": [label("Blue Note Records", "L-2", "b")]}),
        )?;
        Ok((
            lyra_db::labels::find_by_name(db, "Blue Note")?.expect("winner"),
            lyra_db::labels::find_by_name(db, "Blue Note Records")?.expect("loser"),
            both,
            moved,
        ))
    }).await?;

    let outcome = merge_ids(&admin, winner, &[loser]).await?;

    assert_eq!(outcome.kind, MergeKind::Label);
    assert_eq!(outcome.counts.releases, 2);
    STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            assert_eq!(label_count(db)?, 1);
            let catalogs = |db: &lyra_db::DbWrite<'_, '_>,
                            release|
             -> anyhow::Result<Vec<(String, Option<String>)>> {
                Ok(lyra_db::labels::get_for_release(db, release)?
                    .into_iter()
                    .map(|entry| (entry.label.name, entry.catalog_number))
                    .collect())
            };
            assert_eq!(
                catalogs(db, both)?,
                [("Blue Note".to_string(), Some("W-1".to_string()))]
            );
            assert_eq!(
                catalogs(db, moved)?,
                [("Blue Note".to_string(), Some("L-2".to_string()))]
            );

            let resolve = |db: &mut lyra_db::DbWrite<'_, '_>,
                           name,
                           id_value: Option<&'static str>| {
                lyra_db::labels::resolve(
                    db,
                    &ResolveLabel {
                        name,
                        external_id: id_value.map(|id_value| lyra_db::labels::ResolveExternalId {
                            provider_id: "provider",
                            id_type: "label_id",
                            id_value,
                        }),
                    },
                )
            };
            assert_eq!(resolve(db, "Blue Note Records", None)?, winner);
            for value in ["b", "a", "b"] {
                assert_eq!(resolve(db, "Anything", Some(value))?, winner);
                assert_eq!(
                    lyra_db::external_ids::get(db, winner, "provider", "label_id")?
                        .expect("row")
                        .id_value,
                    "a"
                );
            }
            assert_eq!(label_count(db)?, 1);
            Ok(())
        })
        .await
}

#[tokio::test]
async fn a_locked_release_keeps_its_label_through_the_winner() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (winner, loser, locked) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let kept = insert_release(db, "Kept")?;
            save_layer(db, kept, "local", json!({"labels": [{"name": "Winner"}]}))?;
            let locked = insert_release(db, "Locked")?;
            save_layer(
                db,
                locked,
                "local",
                json!({"labels": [{"name": "Loser", "catalog_number": "L-1"}]}),
            )?;
            lyra_db::entities::set_locked(db, locked, true)?;
            Ok((
                lyra_db::labels::find_by_name(db, "Winner")?.expect("winner"),
                lyra_db::labels::find_by_name(db, "Loser")?.expect("loser"),
                locked,
            ))
        })
        .await?;

    merge_ids(&admin, winner, &[loser]).await?;

    STATE.db.read(|db| -> anyhow::Result<_> {
        let labels = lyra_db::labels::get_for_release(db, locked)?;
        assert_eq!(labels.len(), 1);
        assert_eq!(labels[0].label.name, "Winner");
        assert_eq!(labels[0].catalog_number.as_deref(), Some("L-1"));
        assert!(lyra_db::labels::get_by_id(db, loser)?.is_none());
        Ok(())
    })
}

#[tokio::test]
async fn a_failing_loser_rolls_back_every_loser() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let (winner, first, second) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let genres = genres_on_releases(db, &["W", "L1", "L2"])?;
            Ok((genres[0], genres[1], genres[2]))
        })
        .await?;

    let failed = STATE
        .db
        .write(|db| -> anyhow::Result<()> {
            merge_into(db, MergeKind::Genre, winner, first)?;
            merge_into(db, MergeKind::Genre, winner, second)?;
            anyhow::bail!("stopped")
        })
        .await;

    assert!(failed.is_err());
    STATE.db.read(|db| -> anyhow::Result<()> {
        assert_eq!(genre_count(db)?, 3);
        assert_eq!(nodes_of_kind(db, "GenreAlias")?, 0);
        Ok(())
    })
}

#[test]
fn a_track_merge_forgets_what_providers_resolved_a_release_it_reshapes() -> anyhow::Result<()> {
    let mut db = lyra_db::test_db::new_test_db()?;
    let release = insert_release(&mut db, "Album")?;
    let mut tracks = Vec::new();
    for _ in 0..2 {
        let track = insert_track(&mut db, "Song")?;
        let mut stored = lyra_db::tracks::get_by_id(&db, track)?.expect("track");
        stored.track = Some(1);
        lyra_db::tracks::update(&mut db, &stored)?;
        lyra_db::fixtures::link_track(&mut db, release, track)?;
        tracks.push(track);
    }
    lyra_db::external_ids::upsert(
        &mut db,
        release,
        "provider",
        "release_id",
        "edition",
        IdSource::Resolved,
    )?;

    db.transaction_mut(|t| merge_into(t, MergeKind::Track, tracks[0], tracks[1]))?;

    assert!(lyra_db::external_ids::get_for_entity(&db, release)?.is_empty());
    Ok(())
}

#[tokio::test]
async fn the_request_is_checked_before_anything_else() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (genre, artist, track) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let genre = lyra_db::genres::resolve_by_name(db, "Genre")?;
            let artist = insert_artist(db, "Artist")?;
            let track = insert_track(db, "Track")?;
            Ok((
                public_id(db, genre),
                public_id(db, artist),
                public_id(db, track),
            ))
        })
        .await?;
    let invalid = |result: Result<MergeOutcome, ChangeError>| {
        assert!(matches!(result, Err(ChangeError::Invalid(_))), "{result:?}");
    };

    invalid(merge(&admin, &genre, &[]).await);
    invalid(merge(&admin, &genre, std::slice::from_ref(&genre)).await);
    invalid(merge(&admin, &genre, std::slice::from_ref(&artist)).await);
    invalid(merge(&admin, &track, std::slice::from_ref(&genre)).await);
    assert!(matches!(
        merge(&admin, &genre, &["missing".to_string()]).await,
        Err(ChangeError::NotFound(_))
    ));
    Ok(())
}

#[tokio::test]
async fn repeated_losers_merge_once() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let genres = STATE
        .db
        .write(|db| -> anyhow::Result<_> { genres_on_releases(db, &["W", "L"]) })
        .await?;

    let outcome = merge_ids(&admin, genres[0], &[genres[1], genres[1]]).await?;

    assert_eq!(outcome.counts.losers, 1);
    Ok(())
}

#[tokio::test]
async fn a_library_the_entities_reach_after_the_run_check_is_a_conflict() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    for_each_db_gap(
        async |gap| {
            init_default_test_state()?;
            let admin = admin().await?;
            let (winner, loser, other_release) = STATE
                .db
                .write(|db| -> anyhow::Result<_> {
                    let library = insert_library(db, "A", "/a")?;
                    let other = insert_library(db, "B", "/b")?;
                    let genres = genres_on_releases(db, &["W", "L"])?;
                    let release = lyra_db::genres::get_releases(db, genres[1])?[0];
                    lyra_db::graph::ensure_owned_edge(db, library, release)?;
                    let other_release = insert_release(db, "Other")?;
                    lyra_db::graph::ensure_owned_edge(db, other, other_release)?;
                    Ok((
                        public_id(db, genres[0]),
                        public_id(db, genres[1]),
                        other_release,
                    ))
                })
                .await?;
            let losers = [loser.clone()];
            let merge = apply_merge(&admin, &winner, &losers, Vec::new());
            Ok(run_with_recycle_at(gap, merge, move |db| {
                let genre = lyra_db::lookup::find_node_id_by_id(&*db, &loser)
                    .expect("lookup")
                    .expect("loser");
                lyra_db::genres::link_to_release(db, genre, other_release).expect("link");
            })
            .await)
        },
        async |gap, result| {
            // Gap 0 comes before the run check, which then covers the library.
            if gap == 0 {
                assert!(result.is_ok(), "{result:?}");
                return Ok(());
            }
            assert!(
                matches!(result, Err(ChangeError::Conflict(_))),
                "gap {gap}: {result:?}"
            );
            STATE.db.read(|db| -> anyhow::Result<_> {
                assert_eq!(genre_count(db)?, 2, "gap {gap}: nothing merged");
                Ok(())
            })
        },
    )
    .await
}

fn artist_ids_declared() -> DeclaredIds {
    DeclaredIds::unique([("provider", "artist_id")])
}

#[tokio::test]
async fn a_new_artist_holding_a_kept_id_links_to_its_holder() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (winner, loser) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            insert_provider(db, "provider", 0)?;
            let winner = insert_artist(db, "Winner")?;
            let loser = insert_artist(db, "Loser")?;
            for (artist, value) in [(winner, "a"), (loser, "b")] {
                lyra_db::external_ids::upsert(
                    db,
                    artist,
                    "provider",
                    "artist_id",
                    value,
                    IdSource::Resolved,
                )?;
            }
            Ok((winner, loser))
        })
        .await?;
    merge_ids(&admin, winner, &[loser]).await?;

    STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let newcomer = insert_artist(db, "Newcomer")?;
            lyra_db::external_ids::upsert(
                db,
                newcomer,
                "provider",
                "artist_id",
                "b",
                IdSource::Resolved,
            )?;

            assert_eq!(
                deduplicate_artists_by_external_id(db, &artist_ids_declared())?.len(),
                1
            );

            assert_eq!(roots::member_ids(db, Root::Artists)?.len(), 1);
            Ok(())
        })
        .await
}

#[tokio::test]
async fn a_manual_value_still_keeps_a_new_artist_from_a_kept_id() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (winner, loser) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            insert_provider(db, "provider", 0)?;
            let winner = insert_artist(db, "Winner")?;
            let loser = insert_artist(db, "Loser")?;
            lyra_db::external_ids::upsert(
                db,
                winner,
                "provider",
                "artist_id",
                "a",
                IdSource::Manual,
            )?;
            lyra_db::external_ids::upsert(
                db,
                loser,
                "provider",
                "artist_id",
                "b",
                IdSource::Resolved,
            )?;
            Ok((winner, loser))
        })
        .await?;
    merge_ids(&admin, winner, &[loser]).await?;

    STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let newcomer = insert_artist(db, "Newcomer")?;
            lyra_db::external_ids::upsert(
                db,
                newcomer,
                "provider",
                "artist_id",
                "c",
                IdSource::Manual,
            )?;
            lyra_db::external_ids::upsert(
                db,
                newcomer,
                "provider",
                "artist_id",
                "b",
                IdSource::Resolved,
            )?;

            assert_eq!(
                deduplicate_artists_by_external_id(db, &artist_ids_declared())?.len(),
                0
            );
            Ok(())
        })
        .await
}

struct Tags<'a> {
    album: &'a str,
    artist: &'a str,
    genre: &'a str,
    label: &'a str,
    track: u32,
}

fn write_tagged(path: &Path, tags: &Tags<'_>) -> anyhow::Result<()> {
    use lofty::{
        config::WriteOptions,
        prelude::*,
        tag::ItemKey,
    };

    std::fs::create_dir_all(path.parent().expect("parent"))?;
    let fixture =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/assets/metadata/integration_track.flac");
    std::fs::copy(fixture, path)?;
    let mut tagged = lofty::read_from_path(path)?;
    let tag = tagged
        .primary_tag_mut()
        .ok_or_else(|| anyhow::anyhow!("fixture has no primary tag"))?;
    tag.set_album(tags.album.to_string());
    tag.set_artist(tags.artist.to_string());
    tag.insert_text(ItemKey::AlbumArtist, tags.artist.to_string());
    tag.set_genre(tags.genre.to_string());
    tag.insert_text(ItemKey::Label, tags.label.to_string());
    tag.set_track(tags.track);
    tag.save_to_path(path, WriteOptions::default())?;
    Ok(())
}

async fn scanned_library(root: &Path) -> anyhow::Result<lyra_db::libraries::Library> {
    let library = STATE
        .db
        .write(|db| {
            lyra_db::libraries::create_system(
                db,
                lyra_db::libraries::LibraryInsert {
                    id: nanoid(),
                    name: "Music".to_string(),
                    path: root.to_path_buf(),
                    path_key: lyra_db::libraries::path_key_for(root),
                    language: None,
                    country: None,
                    follow_links: false,
                },
            )
        })
        .await?;
    sync_library(&STATE.db.get(), &library).await?;
    Ok(library)
}

const WINNER_TAGS: Tags<'static> = Tags {
    album: "Winner Album",
    artist: "Winner Artist",
    genre: "J-pop",
    label: "Blue Note",
    track: 1,
};
const LOSER_TAGS: Tags<'static> = Tags {
    album: "Loser Album",
    artist: "Loser Artist",
    genre: "Jpop",
    label: "Blue Note Records",
    track: 2,
};

/// A scanned library of an album tagged [`WINNER_TAGS`] and one tagged [`LOSER_TAGS`].
async fn library_of_duplicates(root: &Path) -> anyhow::Result<lyra_db::libraries::Library> {
    write_tagged(&root.join("Winner/01.flac"), &WINNER_TAGS)?;
    write_tagged(&root.join("Loser/02.flac"), &LOSER_TAGS)?;
    scanned_library(root).await
}

async fn rescan_with_loser_names(
    root: &Path,
    library: &lyra_db::libraries::Library,
) -> anyhow::Result<()> {
    write_tagged(
        &root.join("Third/03.flac"),
        &Tags {
            album: "Third Album",
            track: 3,
            ..LOSER_TAGS
        },
    )?;
    sync_library(&STATE.db.get(), library).await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rescan_under_a_losers_genre_name_lands_on_the_winner() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let root = tempfile::tempdir()?;
    let library = library_of_duplicates(root.path()).await?;
    let (winner, loser) = STATE.db.read(|db| -> anyhow::Result<_> {
        Ok((
            lyra_db::genres::find_by_name(db, "J-pop")?.expect("winner"),
            lyra_db::genres::find_by_name(db, "Jpop")?.expect("loser"),
        ))
    })?;

    merge_ids(&admin, winner, &[loser]).await?;
    rescan_with_loser_names(root.path(), &library).await?;

    STATE.db.read(|db| -> anyhow::Result<_> {
        assert_eq!(genre_count(db)?, 1);
        assert_eq!(lyra_db::genres::get_releases(db, winner)?.len(), 3);
        Ok(())
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rescan_under_a_losers_label_name_lands_on_the_winner() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let root = tempfile::tempdir()?;
    let library = library_of_duplicates(root.path()).await?;
    let (winner, loser) = STATE.db.read(|db| -> anyhow::Result<_> {
        Ok((
            lyra_db::labels::find_by_name(db, "Blue Note")?.expect("winner"),
            lyra_db::labels::find_by_name(db, "Blue Note Records")?.expect("loser"),
        ))
    })?;

    merge_ids(&admin, winner, &[loser]).await?;
    rescan_with_loser_names(root.path(), &library).await?;

    STATE.db.read(|db| -> anyhow::Result<_> {
        assert_eq!(label_count(db)?, 1);
        assert_eq!(lyra_db::labels::get_releases(db, winner)?.len(), 3);
        Ok(())
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rescan_under_a_losers_artist_name_lands_on_the_winner() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let root = tempfile::tempdir()?;
    let library = library_of_duplicates(root.path()).await?;
    let artist = |db: &lyra_db::DbRead<'_, '_>, name: &str| -> anyhow::Result<DbId> {
        lyra_db::artists::with_scan_name(db, name)?
            .into_iter()
            .next()
            .and_then(|artist| artist.db_id.map(DbId::from))
            .ok_or_else(|| anyhow::anyhow!("no artist {name}"))
    };
    let (winner, loser) = STATE.db.read(|db| -> anyhow::Result<_> {
        Ok((artist(db, "Winner Artist")?, artist(db, "Loser Artist")?))
    })?;

    merge_ids(&admin, winner, &[loser]).await?;
    rescan_with_loser_names(root.path(), &library).await?;

    STATE.db.read(|db| -> anyhow::Result<_> {
        assert_eq!(roots::member_ids(db, Root::Artists)?.len(), 1);
        assert_eq!(lyra_db::releases::get_by_artist(db, winner)?.len(), 3);
        Ok(())
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_rescan_of_a_retagged_file_keeps_a_merged_release_whole() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let root = tempfile::tempdir()?;
    let library = library_of_duplicates(root.path()).await?;
    let library_db_id = library.db_id.expect("library");
    let (winner, loser) = STATE.db.read(|db| -> anyhow::Result<_> {
        let release = |title: &str| -> anyhow::Result<DbId> {
            lyra_db::releases::get_direct(db, library_db_id)?
                .into_iter()
                .find(|release| release.release_title == title)
                .and_then(|release| release.db_id.map(DbId::from))
                .ok_or_else(|| anyhow::anyhow!("no release {title}"))
        };
        Ok((release("Winner Album")?, release("Loser Album")?))
    })?;

    merge_ids(&admin, winner, &[loser]).await?;
    sync_library(&STATE.db.get(), &library).await?;
    write_tagged(
        &root.path().join("Loser/02.flac"),
        &Tags {
            track: 4,
            ..LOSER_TAGS
        },
    )?;
    sync_library(&STATE.db.get(), &library).await?;

    STATE.db.read(|db| -> anyhow::Result<_> {
        let releases = lyra_db::releases::get_direct(db, library_db_id)?;
        assert_eq!(releases.len(), 1, "the merge came undone");
        assert_eq!(DbId::from(releases[0].db_id.clone().expect("id")), winner);
        assert_eq!(lyra_db::tracks::get_direct(db, winner)?.len(), 2);
        Ok(())
    })
}
