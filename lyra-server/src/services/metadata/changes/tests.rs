// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_db::DbAccessMut;

use lyra_db::nanoid;
use lyra_db::{
    IdSource,
    MetadataField,
    MetadataLayer,
    fixtures::{
        insert_release,
        insert_track,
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

use super::{
    model::{
        ExternalIdState,
        ManualFill,
    },
    *,
};
use crate::services::{
    EntityType,
    metadata::{
        editing::model::{
            MetadataChangeRequest,
            MetadataEditOperation,
        },
        layers::{
            MANUAL_SOURCE_ID,
            json::resolved_fields_from_json,
        },
        merging::apply_merged_metadata_to_entity,
    },
    plugin_scope::PluginId,
    providers::ProviderIdSpec,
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
            let user = insert_user(db, &format!("changes-admin-{}", nanoid()))?;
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

fn title(entity_id: &str, value: &str, expected: Option<Value>) -> MetadataChange {
    MetadataChange::EditMetadata {
        entity_id: entity_id.to_string(),
        edits: vec![MetadataChangeRequest {
            field: MetadataField::ReleaseTitle,
            edit: MetadataEditOperation::Set {
                value: json!(value),
            },
        }],
        expected: expected.map(|expected| serde_json::from_value(expected).expect("diff")),
    }
}

fn title_diff(before: &str, source: &str, after: &str) -> Value {
    json!([{
        "field": "release_title",
        "before": {"value": before, "source": source},
        "after": {"value": after, "source": "manual"},
    }])
}

fn rename(genre_id: &str, name: &str, expected: &str) -> MetadataChange {
    MetadataChange::RenameGenre {
        genre_id: genre_id.to_string(),
        name: name.to_string(),
        expected: Some(expected.to_string()),
    }
}

fn merge(winner_id: &str, loser_ids: &[&str], expected: Vec<ManualFill>) -> MetadataChange {
    MetadataChange::Merge {
        winner_id: winner_id.to_string(),
        loser_ids: loser_ids.iter().map(ToString::to_string).collect(),
        expected: Some(expected),
    }
}

fn set_id(entity_id: &str, id_value: &str, expected: Option<ExternalIdState>) -> MetadataChange {
    MetadataChange::SetExternalId {
        entity_id: entity_id.to_string(),
        provider_id: "provider".to_string(),
        id_type: "recording_id".to_string(),
        id_value: id_value.to_string(),
        expected: Some(expected),
    }
}

fn inherit_id(entity_id: &str, expected: ExternalIdState) -> MetadataChange {
    MetadataChange::InheritExternalId {
        entity_id: entity_id.to_string(),
        provider_id: "provider".to_string(),
        id_type: "recording_id".to_string(),
        expected: Some(expected),
    }
}

fn state(id_value: &str, source: IdSource) -> ExternalIdState {
    ExternalIdState {
        id_value: id_value.to_string(),
        source,
        resolved_value: None,
    }
}

fn failure(result: Result<Vec<ChangeResult>, ChangeSetError>) -> (usize, ChangeError) {
    match result {
        Err(ChangeSetError::Failed { index, error }) => (index, error),
        other => panic!("not an operation's failure: {other:?}"),
    }
}

fn assert_stale(result: Result<Vec<ChangeResult>, ChangeSetError>, current: Value) {
    match failure(result) {
        (
            0,
            ChangeError::Stale {
                current: reported, ..
            },
        ) => assert_eq!(reported, current),
        other => panic!("not stale: {other:?}"),
    }
}

async fn release_title(release: DbId) -> anyhow::Result<String> {
    STATE.db.read(|db| -> anyhow::Result<_> {
        Ok(lyra_db::releases::get_by_id(db, release)?
            .ok_or_else(|| anyhow::anyhow!("release missing"))?
            .release_title)
    })
}

fn save_manual(db: &mut impl DbAccessMut, entity: DbId, fields: Value) -> anyhow::Result<()> {
    let fields = resolved_fields_from_json(db, fields);
    lyra_db::metadata::layers::upsert(
        db,
        entity,
        &MetadataLayer::new(MANUAL_SOURCE_ID, fields, 1),
    )?;
    apply_merged_metadata_to_entity(db, entity)
}

/// Two genres on a release each, of one library, with public IDs.
async fn genres(names: [&str; 2]) -> anyhow::Result<[String; 2]> {
    STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let library = insert_library(db, "Music", "/changes-genres")?;
            let mut ids = Vec::new();
            for name in names {
                let genre = lyra_db::genres::resolve_by_name(db, name)?;
                let release = insert_release(db, "Release")?;
                lyra_db::graph::ensure_owned_edge(db, library, release)?;
                lyra_db::genres::link_to_release(db, genre, release)?;
                ids.push(public_id(db, genre));
            }
            Ok([ids[0].clone(), ids[1].clone()])
        })
        .await
}

#[tokio::test]
async fn a_later_failure_rolls_back_the_whole_set() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (release, track, id, track_id) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let release = insert_release(db, "Before")?;
            let track = insert_track(db, "Track")?;
            Ok((release, track, public_id(db, release), public_id(db, track)))
        })
        .await?;
    let [first, second] = genres(["First", "Second"]).await?;

    let (index, error) = failure(
        apply(
            &admin,
            &[
                title(
                    &id,
                    "After",
                    Some(title_diff("Before", "resolved", "After")),
                ),
                set_id(&track_id, "value", None),
                merge(&first, &[&second], Vec::new()),
                rename("missing", "Name", "Old"),
            ],
        )
        .await,
    );

    assert_eq!(index, 3);
    assert!(matches!(error, ChangeError::NotFound(_)), "{error:?}");
    assert_eq!(release_title(release).await?, "Before");
    STATE.db.read(|db| -> anyhow::Result<_> {
        assert!(lyra_db::external_ids::get(db, track, "provider", "recording_id")?.is_none());
        assert!(lyra_db::lookup::find_node_id_by_id(db, &second)?.is_some());
        assert!(lyra_db::genres::find_by_name(db, "Second")?.is_some());
        Ok(())
    })
}

#[tokio::test]
async fn a_set_applies_in_order_and_later_operations_see_earlier_ones() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (release, id) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let release = insert_release(db, "Before")?;
            Ok((release, public_id(db, release)))
        })
        .await?;

    let results = apply(
        &admin,
        &[
            title(&id, "One", Some(title_diff("Before", "resolved", "One"))),
            title(&id, "Two", Some(title_diff("One", "manual", "Two"))),
        ],
    )
    .await?;

    assert_eq!(results.len(), 2);
    assert_eq!(release_title(release).await?, "Two");
    Ok(())
}

#[tokio::test]
async fn two_renames_to_one_unused_name_are_rejected() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let [first, second] = genres(["First", "Second"]).await?;

    let (index, error) = failure(
        apply(
            &admin,
            &[
                rename(&first, "Same", "First"),
                rename(&second, "same", "Second"),
            ],
        )
        .await,
    );

    assert_eq!(index, 1);
    assert!(matches!(error, ChangeError::Conflict(_)), "{error:?}");
    STATE.db.read(|db| -> anyhow::Result<_> {
        assert!(lyra_db::genres::find_by_name(db, "First")?.is_some());
        assert!(lyra_db::genres::find_by_name(db, "Same")?.is_none());
        Ok(())
    })
}

#[tokio::test]
async fn tracks_given_one_unique_id_in_the_set_fold_as_their_releases_merge() -> anyhow::Result<()>
{
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (first_release, second_release, first_track, second_track) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let library = insert_library(db, "Music", "/changes-unique")?;
            let mut ids = Vec::new();
            for _ in 0..2 {
                let release = insert_release(db, "Release")?;
                lyra_db::graph::ensure_owned_edge(db, library, release)?;
                let track = insert_track(db, "Track")?;
                lyra_db::releases::link_track(db, release, track)?;
                ids.push(public_id(db, release));
                ids.push(public_id(db, track));
            }
            Ok((
                ids[0].clone(),
                ids[2].clone(),
                ids[1].clone(),
                ids[3].clone(),
            ))
        })
        .await?;
    {
        let mut registry = provider_registry().write_owned().await;
        registry.register(
            PluginId::new("demo").expect("plugin id"),
            "provider".to_string(),
            None,
        )?;
        registry
            .set_id_registration(
                "provider",
                ProviderIdSpec {
                    id_type: "recording_id".to_string(),
                    entity: EntityType::Track,
                    unique: true,
                    scheme: "example:recording".to_string(),
                    label: None,
                },
                || None,
            )
            .map_err(anyhow::Error::msg)?;
    }
    let set = [
        set_id(&first_track, "shared", None),
        set_id(&second_track, "shared", None),
        merge(&first_release, &[&second_release], Vec::new()),
    ];

    apply(&admin, &set).await?;

    STATE.db.read(|db| -> anyhow::Result<_> {
        let release = lyra_db::lookup::find_node_id_by_id(db, &first_release)?
            .expect("the first release stays");
        let tracks = lyra_db::tracks::get_direct(db, release)?;
        assert_eq!(tracks.len(), 1);
        assert!(lyra_db::lookup::find_node_id_by_id(db, &second_track)?.is_none());
        let _ = first_track;
        Ok(())
    })
}

#[tokio::test]
async fn an_entity_merged_away_earlier_in_the_set_reads_as_missing() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let [winner, loser] = genres(["Winner", "Loser"]).await?;
    let third = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let third = lyra_db::genres::resolve_by_name(db, "Third")?;
            Ok(public_id(db, third))
        })
        .await?;
    let merged = merge(&winner, &[&loser], Vec::new());

    for naming_it in [
        rename(&loser, "Name", "Loser"),
        merge(&third, &[&loser], Vec::new()),
        merge(&loser, &[&third], Vec::new()),
        set_id(&loser, "value", None),
        title(
            &loser,
            "Title",
            Some(title_diff("Loser", "resolved", "Title")),
        ),
        MetadataChange::RemoveExternalIdAlias {
            entity_id: loser.clone(),
            provider_id: "provider".to_string(),
            id_type: "genre_id".to_string(),
            id_value: "value".to_string(),
        },
    ] {
        let (index, error) = failure(apply(&admin, &[merged.clone(), naming_it]).await);
        assert_eq!(index, 1);
        assert!(matches!(error, ChangeError::NotFound(_)), "{error:?}");
    }

    STATE.db.read(|db| -> anyhow::Result<_> {
        assert!(
            lyra_db::lookup::find_node_id_by_id(db, &loser)?.is_some(),
            "every failed set rolled the merge back"
        );
        Ok(())
    })
}

#[tokio::test]
async fn a_changed_field_stops_an_edit() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (release, id) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let release = insert_release(db, "Moved")?;
            Ok((release, public_id(db, release)))
        })
        .await?;

    assert_stale(
        apply(
            &admin,
            &[title(
                &id,
                "After",
                Some(title_diff("Before", "resolved", "After")),
            )],
        )
        .await,
        title_diff("Moved", "resolved", "After"),
    );
    assert_eq!(release_title(release).await?, "Moved");
    Ok(())
}

#[tokio::test]
async fn a_changed_record_stops_an_external_id_edit() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (track, id) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let track = insert_track(db, "Track")?;
            lyra_db::external_ids::upsert(
                db,
                track,
                "provider",
                "recording_id",
                "found",
                IdSource::Resolved,
            )?;
            Ok((track, public_id(db, track)))
        })
        .await?;

    let found = json!({"id_value": "found", "source": "resolved"});
    assert_stale(
        apply(&admin, &[set_id(&id, "typed", None)]).await,
        found.clone(),
    );
    assert_stale(
        apply(
            &admin,
            &[set_id(
                &id,
                "typed",
                Some(state("older", IdSource::Resolved)),
            )],
        )
        .await,
        found,
    );

    apply(
        &admin,
        &[set_id(
            &id,
            " typed ",
            Some(state("found", IdSource::Resolved)),
        )],
    )
    .await?;
    let typed = ExternalIdState {
        id_value: "typed".to_string(),
        source: IdSource::Manual,
        resolved_value: Some("found".to_string()),
    };
    assert_stale(
        apply(&admin, &[inherit_id(&id, state("typed", IdSource::Manual))]).await,
        serde_json::to_value(&typed)?,
    );

    let (index, error) = failure(apply(&admin, &[set_id(&id, "typed", Some(typed.clone()))]).await);
    assert_eq!(index, 0);
    assert!(matches!(error, ChangeError::Invalid(_)), "no effect fails");

    apply(&admin, &[inherit_id(&id, typed)]).await?;
    STATE.db.read(|db| -> anyhow::Result<_> {
        assert_eq!(
            lyra_db::external_ids::get(db, track, "provider", "recording_id")?
                .ok_or_else(|| anyhow::anyhow!("id missing"))?
                .id_value,
            "found"
        );
        Ok(())
    })
}

#[tokio::test]
async fn a_changed_loser_value_stops_a_merge() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (winner, loser, loser_db_id) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let library = insert_library(db, "Music", "/changes-fills")?;
            let winner = insert_release(db, "Winner")?;
            let loser = insert_release(db, "Loser")?;
            for release in [winner, loser] {
                lyra_db::graph::ensure_owned_edge(db, library, release)?;
            }
            save_manual(db, loser, json!({"description": "Reviewed"}))?;
            Ok((public_id(db, winner), public_id(db, loser), loser))
        })
        .await?;
    let previewed = preview(
        &admin,
        &[MetadataChange::Merge {
            winner_id: winner.clone(),
            loser_ids: vec![loser.clone()],
            expected: None,
        }],
    )
    .await?;
    let [ChangePreview::Merge(report)] = previewed.as_slice() else {
        panic!("not a merge's preview: {previewed:?}");
    };
    let reviewed = report.manual_fills.clone();
    assert_eq!(
        reviewed,
        [ManualFill {
            key: "description".to_string(),
            value: json!("Reviewed"),
        }]
    );

    STATE
        .db
        .write(|db| save_manual(db, loser_db_id, json!({"description": "Changed"})))
        .await?;

    assert_stale(
        apply(&admin, &[merge(&winner, &[&loser], reviewed)]).await,
        json!([{"key": "description", "value": "Changed"}]),
    );
    assert!(
        STATE
            .db
            .read(|db| lyra_db::lookup::find_node_id_by_id(db, &loser))?
            .is_some(),
        "the loser survived"
    );
    Ok(())
}

#[tokio::test]
async fn a_changed_name_stops_a_rename() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let [genre, _] = genres(["Current", "Other"]).await?;

    assert_stale(
        apply(&admin, &[rename(&genre, "New", "Former")]).await,
        json!("Current"),
    );
    Ok(())
}

#[tokio::test]
async fn an_operation_without_effect_or_expected_is_invalid() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let [genre, loser] = genres(["Same", "Loser"]).await?;
    let id = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let release = insert_release(db, "Before")?;
            save_manual(db, release, json!({"release_title": "Same"}))?;
            Ok(public_id(db, release))
        })
        .await?;

    let no_effect = [rename(&genre, " Same ", "Same"), title(&id, "Same", None)];
    for change in no_effect {
        let (index, error) = match preview(&admin, std::slice::from_ref(&change)).await {
            Err(ChangeSetError::Failed { index, error }) => (index, error),
            other => panic!("not an operation's failure: {other:?}"),
        };
        assert_eq!(index, 0);
        assert!(matches!(error, ChangeError::Invalid(_)), "{error:?}");
    }

    for change in [
        title(&id, "After", None),
        MetadataChange::SetExternalId {
            entity_id: id.clone(),
            provider_id: "provider".to_string(),
            id_type: "release_id".to_string(),
            id_value: "x".to_string(),
            expected: None,
        },
        MetadataChange::InheritExternalId {
            entity_id: id.clone(),
            provider_id: "provider".to_string(),
            id_type: "release_id".to_string(),
            expected: None,
        },
        MetadataChange::Merge {
            winner_id: genre.clone(),
            loser_ids: vec![loser.clone()],
            expected: None,
        },
        MetadataChange::RenameGenre {
            genre_id: genre.clone(),
            name: "New".to_string(),
            expected: None,
        },
    ] {
        let (_, error) = failure(apply(&admin, &[change]).await);
        assert!(matches!(error, ChangeError::Invalid(_)), "{error:?}");
    }
    Ok(())
}

#[test]
fn set_external_id_tells_a_null_expected_from_a_missing_one() {
    let change = |extra: Value| -> MetadataChange {
        let mut change = json!({
            "action": "set_external_id",
            "entity_id": "e",
            "provider_id": "p",
            "id_type": "t",
            "id_value": "v",
        });
        if let (Some(change), Value::Object(extra)) = (change.as_object_mut(), extra) {
            change.extend(extra);
        }
        serde_json::from_value(change).expect("change")
    };

    let MetadataChange::SetExternalId { expected, .. } = change(json!({})) else {
        panic!("not a set");
    };
    assert_eq!(expected, None);
    let MetadataChange::SetExternalId { expected, .. } = change(json!({"expected": null})) else {
        panic!("not a set");
    };
    assert_eq!(expected, Some(None));
}

#[tokio::test]
async fn a_preview_writes_nothing_and_leaves_the_change_count() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let [winner, loser] = genres(["Winner", "Loser"]).await?;
    let (id, track_id) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let release = insert_release(db, "Before")?;
            let track = insert_track(db, "Track")?;
            Ok((public_id(db, release), public_id(db, track)))
        })
        .await?;
    let set = [
        title(&id, "After", None),
        set_id(&track_id, "value", None),
        rename(&winner, "New", "Winner"),
        merge(&winner, &[&loser], Vec::new()),
    ];
    let stamp = STATE.db.read(|db| db.catalog_stamp());

    let results = preview(&admin, &set).await?;

    assert_eq!(results.len(), 4);
    assert_eq!(
        STATE.db.read(|db| db.catalog_stamp()),
        stamp,
        "a preview is no write"
    );
    STATE.db.read(|db| -> anyhow::Result<_> {
        assert!(lyra_db::lookup::find_node_id_by_id(db, &loser)?.is_some());
        assert!(lyra_db::genres::find_by_name(db, "Winner")?.is_some());
        Ok(())
    })
}

#[tokio::test]
async fn a_preview_does_not_model_earlier_operations() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let [winner, loser] = genres(["Winner", "Loser"]).await?;

    let set = [
        merge(&winner, &[&loser], Vec::new()),
        rename(&loser, "New", "Loser"),
    ];

    assert_eq!(preview(&admin, &set).await?.len(), 2);
    let (index, error) = failure(apply(&admin, &set).await);
    assert_eq!(index, 1);
    assert!(matches!(error, ChangeError::NotFound(_)), "{error:?}");
    Ok(())
}

#[tokio::test]
async fn a_library_reached_after_the_run_check_stops_the_operation_there() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    for_each_db_gap(
        async |gap| {
            init_default_test_state()?;
            let admin = admin().await?;
            let [first, second] = genres(["First", "Second"]).await?;
            let (genre, other_release) = STATE
                .db
                .write(|db| -> anyhow::Result<_> {
                    let other = insert_library(db, "Other", "/changes-other")?;
                    let release = insert_release(db, "Other")?;
                    lyra_db::graph::ensure_owned_edge(db, other, release)?;
                    let genre = lyra_db::lookup::find_node_id_by_id(db, &second)?
                        .ok_or_else(|| anyhow::anyhow!("genre missing"))?;
                    Ok((genre, release))
                })
                .await?;
            let set = [
                rename(&first, "Renamed", "First"),
                rename(&second, "Moved", "Second"),
            ];
            Ok(run_with_recycle_at(gap, apply(&admin, &set), move |db| {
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
            let (index, error) = failure(result);
            assert_eq!(index, 1, "gap {gap}");
            assert!(
                matches!(error, ChangeError::Conflict(_)),
                "gap {gap}: {error:?}"
            );
            assert!(
                STATE
                    .db
                    .read(|db| lyra_db::genres::find_by_name(db, "First"))?
                    .is_some(),
                "gap {gap}: the first rename rolled back"
            );
            Ok(())
        },
    )
    .await
}

fn insert_running_run(db: &mut impl DbAccessMut, library_id: &str) -> anyhow::Result<()> {
    lyra_db::sync_runs::create(
        db,
        &lyra_db::sync_runs::SyncRunRecord {
            db_id: None,
            id: nanoid(),
            library_id: library_id.to_string(),
            kind: "library_sync".to_string(),
            status: "running".to_string(),
            started_at_ms: 1,
            updated_at_ms: 1,
            finished_at_ms: None,
            error: None,
            cancellation_requested: false,
            sequence: 1,
            progress_mode: "indeterminate".to_string(),
            total_state: "discovering".to_string(),
            completed_units: 0,
            failed_units: 0,
            skipped_units: 0,
            total_units: 0,
            current_stage: None,
            current_subject: None,
            active_units: 0,
            failure_count: 0,
            skipped_file_count: 0,
        },
    )?;
    Ok(())
}

/// A release of a library with a run on it, and a genre of another library with none.
async fn running_scene() -> anyhow::Result<(String, String)> {
    let [genre, _] = genres(["Idle", "Other"]).await?;
    STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let library = insert_library(db, "Busy", "/changes-busy")?;
            let library_id = public_id(db, library);
            let release = insert_release(db, "Before")?;
            lyra_db::graph::ensure_owned_edge(db, library, release)?;
            insert_running_run(db, &library_id)?;
            Ok((public_id(db, release), genre))
        })
        .await
}

#[tokio::test]
async fn edits_alone_apply_during_a_run_and_a_set_with_a_rename_does_not() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (release, genre) = running_scene().await?;
    let edit = title(
        &release,
        "After",
        Some(title_diff("Before", "resolved", "After")),
    );

    let (index, error) =
        failure(apply(&admin, &[rename(&genre, "New", "Idle"), edit.clone()]).await);
    assert_eq!(index, 1);
    assert!(matches!(error, ChangeError::Conflict(_)), "{error:?}");
    assert!(
        STATE
            .db
            .read(|db| lyra_db::genres::find_by_name(db, "Idle"))?
            .is_some(),
        "the rename rolled back"
    );

    assert_eq!(apply(&admin, &[edit]).await?.len(), 1);
    Ok(())
}

#[tokio::test]
async fn an_earlier_edit_brings_a_running_library_under_a_rename() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (release, genre) = running_scene().await?;
    let edit = MetadataChange::EditMetadata {
        entity_id: release,
        edits: vec![MetadataChangeRequest {
            field: MetadataField::Genres,
            edit: MetadataEditOperation::Set {
                value: json!(["Idle"]),
            },
        }],
        expected: Some(serde_json::from_value(json!([{
            "field": "genres",
            "before": {"value": [], "source": "resolved"},
            "after": {"value": ["Idle"], "source": "manual"},
        }]))?),
    };

    let (index, error) = failure(apply(&admin, &[edit, rename(&genre, "New", "Idle")]).await);

    assert_eq!(index, 0, "the set's run check covers the edit too");
    assert!(matches!(error, ChangeError::Conflict(_)), "{error:?}");
    Ok(())
}

#[tokio::test]
async fn a_set_is_refused_whole_past_its_cap() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let change = rename("missing", "Name", "Old");

    for result in [
        apply(&admin, &[]).await,
        apply(&admin, &vec![change; MAX_CHANGES + 1]).await,
    ] {
        assert!(
            matches!(result, Err(ChangeSetError::Invalid(_))),
            "{result:?}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn access_lost_mid_apply_is_read_in_its_write() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    for_each_db_gap(
        async |gap| {
            init_default_test_state()?;
            let [genre, _] = genres(["Current", "Other"]).await?;
            let (user, library) = STATE
                .db
                .write(|db| -> anyhow::Result<_> {
                    lyra_db::roles::ensure_builtin_roles(db)?;
                    let user = insert_user(db, &format!("changes-manager-{}", nanoid()))?;
                    let role = format!("changes-role-{}", nanoid());
                    lyra_db::roles::create(
                        db,
                        &lyra_db::roles::Role {
                            db_id: None,
                            id: nanoid(),
                            name: role.clone(),
                            permissions: vec![Permission::ManageMetadata],
                        },
                    )?;
                    lyra_db::roles::ensure_user_has_role(db, user, &role)?;
                    let genre_id = lyra_db::lookup::find_node_id_by_id(db, &genre)?
                        .ok_or_else(|| anyhow::anyhow!("genre missing"))?;
                    let library = access::affected_libraries(db, genre_id)?
                        .remove(0)
                        .db_id
                        .ok_or_else(|| anyhow::anyhow!("library missing"))?;
                    lyra_db::libraries::grant_access(
                        db,
                        user,
                        library,
                        lyra_db::libraries::AccessKind::ReadWrite,
                    )?;
                    Ok((user, library))
                })
                .await?;
            let manager = user_principal(user).await?;
            let set = [rename(&genre, "New", "Current")];
            Ok(run_with_recycle_at(gap, apply(&manager, &set), move |db| {
                lyra_db::libraries::revoke_access(db, user, library).expect("revoke");
            })
            .await)
        },
        async |gap, result| {
            let (index, error) = failure(result);
            assert_eq!(index, 0, "gap {gap}");
            assert!(
                matches!(error, ChangeError::NotFound(_)),
                "gap {gap}: {error:?}"
            );
            Ok(())
        },
    )
    .await
}

#[tokio::test]
async fn someone_elses_finished_change_reads_as_stale() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let [genre, _] = genres(["Done", "Other"]).await?;
    let (track, id) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let track = insert_track(db, "Track")?;
            lyra_db::external_ids::upsert(
                db,
                track,
                "provider",
                "recording_id",
                "b",
                IdSource::Manual,
            )?;
            Ok((track, public_id(db, track)))
        })
        .await?;
    let manual_b = json!({"id_value": "b", "source": "manual"});

    // Previewed a set from `a` to `b`, which someone else then set.
    assert_stale(
        apply(
            &admin,
            &[set_id(&id, "b", Some(state("a", IdSource::Resolved)))],
        )
        .await,
        manual_b,
    );

    // Previewed a rename, which someone else then finished.
    assert_stale(
        apply(&admin, &[rename(&genre, "Done", "Before")]).await,
        json!("Done"),
    );

    // Previewed an inherit of the manual value, which someone else then inherited.
    let stored = STATE
        .db
        .write(|db| lyra_db::external_ids::remove_manual(db, track, "provider", "recording_id"))
        .await?;
    assert!(stored);
    assert_stale(
        apply(&admin, &[inherit_id(&id, state("b", IdSource::Manual))]).await,
        Value::Null,
    );
    Ok(())
}

#[tokio::test]
async fn an_expected_that_still_holds_leaves_the_operations_own_checks() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let [genre, other] = genres(["Mine", "Taken"]).await?;
    let id = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let track = insert_track(db, "Track")?;
            lyra_db::external_ids::upsert(
                db,
                track,
                "provider",
                "recording_id",
                "found",
                IdSource::Resolved,
            )?;
            Ok(public_id(db, track))
        })
        .await?;

    let (_, error) = failure(
        apply(
            &admin,
            &[inherit_id(&id, state("found", IdSource::Resolved))],
        )
        .await,
    );
    assert!(matches!(error, ChangeError::NotFound(_)), "{error:?}");
    let (_, error) = failure(apply(&admin, &[rename(&genre, "Mine", "Mine")]).await);
    assert!(matches!(error, ChangeError::Invalid(_)), "{error:?}");
    let (_, error) = failure(apply(&admin, &[rename(&genre, "Taken", "Mine")]).await);
    assert!(matches!(error, ChangeError::Conflict(_)), "{error:?}");
    let (_, error) = failure(apply(&admin, &[rename(&other, "Mine", "Former")]).await);
    assert!(matches!(error, ChangeError::Stale { .. }), "{error:?}");
    Ok(())
}

#[tokio::test]
async fn a_changed_fill_reads_as_stale_ahead_of_what_the_merge_would_refuse() -> anyhow::Result<()>
{
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (winner, loser) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let library = insert_library(db, "One", "/changes-stale-one")?;
            let other = insert_library(db, "Two", "/changes-stale-two")?;
            let winner = insert_release(db, "Winner")?;
            let loser = insert_release(db, "Loser")?;
            lyra_db::graph::ensure_owned_edge(db, library, winner)?;
            lyra_db::graph::ensure_owned_edge(db, other, loser)?;
            save_manual(db, loser, json!({"description": "Now"}))?;
            Ok((public_id(db, winner), public_id(db, loser)))
        })
        .await?;

    assert_stale(
        apply(&admin, &[merge(&winner, &[&loser], Vec::new())]).await,
        json!([{"key": "description", "value": "Now"}]),
    );
    Ok(())
}

#[tokio::test]
async fn a_set_over_the_loser_cap_is_refused_whole() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let losers = |count: usize| -> Vec<String> { vec!["missing".to_string(); count] };
    let merging = |count: usize| MetadataChange::Merge {
        winner_id: "winner".to_string(),
        loser_ids: losers(count),
        expected: Some(Vec::new()),
    };
    let over = [merging(MAX_LOSERS - 1), merging(2)];

    assert!(matches!(
        apply(&admin, &over).await,
        Err(ChangeSetError::Invalid(_))
    ));
    assert!(matches!(
        preview(&admin, &over).await,
        Err(ChangeSetError::Invalid(_))
    ));
    let at_the_cap = [merging(MAX_LOSERS - 1), merging(1)];
    let (index, error) = failure(apply(&admin, &at_the_cap).await);
    assert_eq!(index, 0);
    assert!(matches!(error, ChangeError::NotFound(_)), "{error:?}");
    Ok(())
}

#[tokio::test]
async fn only_a_set_checking_runs_waits_for_the_library_mutation_guard() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let [genre, _] = genres(["Genre", "Other"]).await?;
    let (edited, identified) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let release = insert_release(db, "Before")?;
            let track = insert_track(db, "Track")?;
            Ok((public_id(db, release), public_id(db, track)))
        })
        .await?;
    let wait = std::time::Duration::from_millis(200);
    let held = library_mutation_guard().await;

    let edits = [
        title(
            &edited,
            "After",
            Some(title_diff("Before", "resolved", "After")),
        ),
        set_id(&identified, "value", None),
    ];
    let result = tokio::time::timeout(wait, apply(&admin, &edits)).await?;
    assert_eq!(result?.len(), 2);

    let rename = [rename(&genre, "New", "Genre")];
    assert!(
        tokio::time::timeout(wait, apply(&admin, &rename))
            .await
            .is_err(),
        "a rename waits for the guard"
    );
    drop(held);
    Ok(())
}

#[tokio::test]
async fn a_set_without_a_merge_leaves_the_provider_registry_alone() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let id = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let release = insert_release(db, "Before")?;
            Ok(public_id(db, release))
        })
        .await?;
    let held = provider_registry().write_owned().await;

    let edit = [title(
        &id,
        "After",
        Some(title_diff("Before", "resolved", "After")),
    )];
    let wait = std::time::Duration::from_millis(200);
    let result = tokio::time::timeout(wait, apply(&admin, &edit)).await?;

    assert_eq!(result?.len(), 1);
    drop(held);
    Ok(())
}

async fn insert_artists(names: [&str; 2]) -> anyhow::Result<[String; 2]> {
    STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let [first, second] = names;
            let first = lyra_db::fixtures::insert_artist(db, first)?;
            let second = lyra_db::fixtures::insert_artist(db, second)?;
            Ok([public_id(db, first), public_id(db, second)])
        })
        .await
}

#[tokio::test]
async fn a_committed_merge_records_the_loser_for_late_writes() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let [winner, loser] = insert_artists(["Winner", "Loser"]).await?;

    apply(&admin, &[merge(&winner, &[&loser], Vec::new())])
        .await
        .map_err(|error| anyhow::anyhow!("{error:?}"))?;

    assert_eq!(
        STATE.generation().merge_journal.resolve(&loser).as_deref(),
        Some(winner.as_str())
    );
    STATE.db.read(|db| -> anyhow::Result<_> {
        assert_eq!(
            lyra_db::lookup::find_node_id_by_id(db, &loser)?,
            None,
            "lookups stay exact"
        );
        Ok(())
    })
}

#[tokio::test]
async fn a_rolled_back_merge_records_nothing() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let [winner, loser] = insert_artists(["Winner", "Loser"]).await?;

    let failed = apply(
        &admin,
        &[
            merge(&winner, &[&loser], Vec::new()),
            merge("no-such-winner", &[&winner], Vec::new()),
        ],
    )
    .await;

    assert!(failed.is_err(), "the set fails on its second change");
    assert_eq!(STATE.generation().merge_journal.resolve(&loser), None);
    STATE.db.read(|db| -> anyhow::Result<_> {
        assert!(
            lyra_db::lookup::find_node_id_by_id(db, &loser)?.is_some(),
            "the merge rolled back"
        );
        Ok(())
    })
}

/// A release in a library of its own holding a track per codec, each with a file source.
async fn copies_scene(
    codecs: &[lyra_db::track_sources::SourceCodec],
) -> anyhow::Result<(Vec<String>, Vec<String>)> {
    STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let library = insert_library(db, "Music", &format!("/changes-copies-{}", nanoid()))?;
            let release = insert_release(db, "Release")?;
            lyra_db::graph::ensure_owned_edge(db, library, release)?;
            let (mut tracks, mut sources) = (Vec::new(), Vec::new());
            for &codec in codecs {
                let track = insert_track(db, "Track")?;
                lyra_db::releases::link_track(db, release, track)?;
                let name = format!("{}.{codec:?}", nanoid());
                let entry = lyra_db::fixtures::insert_file_entry(db, library, &name)?;
                let source = lyra_db::track_sources::upsert(
                    db,
                    track,
                    entry,
                    lyra_db::track_sources::TrackSourceUpsert {
                        source_kind: "embedded_tags".to_string(),
                        source_key: name.clone(),
                        is_primary: true,
                        start_ms: None,
                        end_ms: None,
                        format: lyra_db::track_sources::SourceFormat {
                            codec: Some(codec),
                            ..Default::default()
                        },
                        gain: Default::default(),
                    },
                    None,
                )?;
                tracks.push(public_id(db, track));
                sources.push(public_id(db, source));
            }
            Ok((tracks, sources))
        })
        .await
}

#[tokio::test]
async fn copies_of_a_track_merge_change_primary_and_split_through_a_set() -> anyhow::Result<()> {
    use lyra_db::track_sources::SourceCodec;

    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (tracks, sources) = copies_scene(&[SourceCodec::Mp3, SourceCodec::Flac]).await?;

    let results = apply(
        &admin,
        &[
            merge(&tracks[0], &[&tracks[1]], Vec::new()),
            MetadataChange::SetPrimarySource {
                track_id: tracks[0].clone(),
                source_id: Some(sources[0].clone()),
            },
        ],
    )
    .await?;
    let ChangeResult::SetPrimarySource {
        source_id, pinned, ..
    } = &results[1]
    else {
        panic!("{results:?}");
    };
    assert_eq!(source_id.as_deref(), Some(sources[0].as_str()));
    assert!(pinned);

    let unpinned = apply(
        &admin,
        &[MetadataChange::SetPrimarySource {
            track_id: tracks[0].clone(),
            source_id: None,
        }],
    )
    .await?;
    let ChangeResult::SetPrimarySource {
        source_id, pinned, ..
    } = &unpinned[0]
    else {
        panic!("{unpinned:?}");
    };
    assert_eq!(
        source_id.as_deref(),
        Some(sources[1].as_str()),
        "lossless first"
    );
    assert!(!pinned);

    let split = apply(
        &admin,
        &[MetadataChange::SplitSource {
            track_id: tracks[0].clone(),
            source_id: sources[1].clone(),
        }],
    )
    .await?;
    let ChangeResult::SplitSource { new_track_id, .. } = &split[0] else {
        panic!("{split:?}");
    };
    STATE.db.read(|db| -> anyhow::Result<()> {
        let new_track = lyra_db::lookup::find_node_id_by_id(db, new_track_id)?.expect("split");
        let primary = lyra_db::track_sources::primary::get(db, new_track)?.expect("primary");
        assert_eq!(primary.id, sources[1]);
        Ok(())
    })?;

    let (index, error) = failure(
        apply(
            &admin,
            &[MetadataChange::SplitSource {
                track_id: tracks[0].clone(),
                source_id: sources[0].clone(),
            }],
        )
        .await,
    );
    assert_eq!(index, 0);
    assert!(matches!(error, ChangeError::Conflict(_)), "{error:?}");
    Ok(())
}

#[tokio::test]
async fn a_track_merge_reports_the_release_its_loser_leaves_empty() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (tracks, emptied) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let library = insert_library(db, "Music", &format!("/changes-emptied-{}", nanoid()))?;
            let (mut tracks, mut releases) = (Vec::new(), Vec::new());
            for title in ["Album", "Single"] {
                let release = insert_release(db, title)?;
                lyra_db::graph::ensure_owned_edge(db, library, release)?;
                let track = insert_track(db, "Song")?;
                lyra_db::releases::link_track(db, release, track)?;
                tracks.push(public_id(db, track));
                releases.push(release);
            }
            Ok((tracks, releases[1]))
        })
        .await?;
    let change = merge(&tracks[0], &[&tracks[1]], Vec::new());

    let previewed = preview(&admin, std::slice::from_ref(&change)).await?;
    let [ChangePreview::Merge(report)] = previewed.as_slice() else {
        panic!("not a merge's preview: {previewed:?}");
    };
    let emptied_id = STATE.db.read(|db| public_id(db, emptied));
    assert_eq!(report.removed_release_ids, [emptied_id]);

    apply(&admin, &[change]).await?;
    assert!(
        STATE
            .db
            .read(|db| lyra_db::releases::get_by_id(db, emptied))?
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn a_dismissed_suggestion_holds_until_restored() -> anyhow::Result<()> {
    let _guard = runtime_test_lock().await;
    init_default_test_state()?;
    let admin = admin().await?;
    let (releases, db_ids) = STATE
        .db
        .write(|db| -> anyhow::Result<_> {
            let library = insert_library(db, "Music", &format!("/changes-dismiss-{}", nanoid()))?;
            let mut releases = Vec::new();
            let mut db_ids = Vec::new();
            for _ in 0..2 {
                let release = insert_release(db, "Release")?;
                lyra_db::graph::ensure_owned_edge(db, library, release)?;
                releases.push(public_id(db, release));
                db_ids.push(release);
            }
            Ok((releases, db_ids))
        })
        .await?;
    let dismiss = MetadataChange::DismissMergeSuggestion {
        release_ids: releases.clone(),
    };
    let restore = MetadataChange::RestoreMergeSuggestion {
        release_ids: releases.iter().rev().cloned().collect(),
    };

    apply(&admin, std::slice::from_ref(&dismiss)).await?;
    assert!(
        STATE
            .db
            .read(|db| lyra_db::dismissals::dismissed(db, &db_ids))?
    );
    let previewed = preview(&admin, std::slice::from_ref(&restore)).await?;
    assert!(
        matches!(
            previewed[0],
            ChangePreview::RestoreMergeSuggestion {
                dismissed: true,
                ..
            }
        ),
        "{previewed:?}"
    );

    let restored = apply(&admin, std::slice::from_ref(&restore)).await?;
    assert!(
        matches!(
            restored[0],
            ChangeResult::RestoreMergeSuggestion { restored: true, .. }
        ),
        "{restored:?}"
    );
    assert!(
        !STATE
            .db
            .read(|db| lyra_db::dismissals::dismissed(db, &db_ids))?
    );

    let (index, error) = failure(
        apply(
            &admin,
            &[MetadataChange::DismissMergeSuggestion {
                release_ids: vec![releases[0].clone()],
            }],
        )
        .await,
    );
    assert_eq!(index, 0);
    assert!(matches!(error, ChangeError::Invalid(_)), "{error:?}");
    Ok(())
}
