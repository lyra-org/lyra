// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_db::{
    DbAccess,
    OutsideCatalogMut,
};

use std::{
    collections::HashMap,
    time::{
        SystemTime,
        UNIX_EPOCH,
    },
};

use agdb::DbId;

use serde::Serialize;

use crate::services::{
    STATE,
    auth::Principal,
    plugin_dispatch::send_update,
    remote::{
        channels,
        messages::{
            EventMessage,
            RatingChanged,
        },
    },
};
use lyra_db::{
    entities::MetadataEntityType,
    ratings::RatingValue,
};

/// One change to a user's ratings, as plugins see it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(crate) struct RatingUpdatePayload {
    pub event: RatingEvent,
    pub user_id: String,
    pub target_id: String,
    pub target_type: MetadataEntityType,
    /// The rating a `set` left.
    pub rating: Option<u8>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RatingEvent {
    Set,
    Removed,
}

fn update(
    db: &impl lyra_db::DbAccess,
    principal: &Principal,
    target_db_id: DbId,
    kind: MetadataEntityType,
    rating: Option<RatingValue>,
) -> anyhow::Result<Option<RatingUpdatePayload>> {
    Ok(
        lyra_db::lookup::find_id_by_db_id(db, target_db_id)?.map(|target_id| RatingUpdatePayload {
            event: if rating.is_some() {
                RatingEvent::Set
            } else {
                RatingEvent::Removed
            },
            user_id: principal.user_public_id.clone(),
            target_id,
            target_type: kind,
            rating: rating.map(RatingValue::get),
        }),
    )
}

/// What a write did, to announce once it committed.
#[must_use = "announce the change once its write committed"]
pub(crate) struct Written {
    outcome: MutationOutcome,
    update: Option<RatingUpdatePayload>,
}

impl Written {
    /// Announces the change the committed write made, if it made one, to plugins, and to the
    /// user's sockets when the caller may see the target.
    pub(crate) fn announce(self) -> MutationOutcome {
        let Self { outcome, update } = self;
        if let Some(update) = update {
            if outcome == MutationOutcome::Applied {
                channels::publish_event(
                    &update.user_id,
                    EventMessage::RatingChanged(RatingChanged {
                        target_id: update.target_id.clone(),
                        target_type: update.target_type,
                        rating: update.rating,
                    }),
                );
            }
            send_update("rating", |dispatch| dispatch.dispatch_rating_update(update));
        }
        outcome
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MutationOutcome {
    Applied,
    NotTargetable,
}

/// Sets the caller's rating of a target it can see, to announce to plugins.
pub(crate) fn set_for_principal(
    db: &mut impl OutsideCatalogMut,
    principal: &Principal,
    target_db_id: DbId,
    value: RatingValue,
) -> anyhow::Result<Written> {
    let now_ms = now_ms()?;
    let Some(kind) = targetable_kind(db, principal, target_db_id)? else {
        return Ok(Written {
            outcome: MutationOutcome::NotTargetable,
            update: None,
        });
    };
    lyra_db::ratings::upsert(db, principal.require(db)?, target_db_id, value, now_ms)?;
    let update = update(db, principal, target_db_id, kind, Some(value))?;
    Ok(Written {
        outcome: MutationOutcome::Applied,
        update,
    })
}

/// Clears the caller's rating even of a target it can no longer see, so stored state can be
/// removed after access changes. A hidden target still answers `NotTargetable`, so removal does
/// not reveal that it exists. A rating that was cleared is to announce to plugins.
pub(crate) fn remove_for_principal(
    db: &mut impl OutsideCatalogMut,
    principal: &Principal,
    target_db_id: DbId,
) -> anyhow::Result<Written> {
    let Some(kind) = target_kind(db, target_db_id)? else {
        return Ok(Written {
            outcome: MutationOutcome::NotTargetable,
            update: None,
        });
    };
    let update = if lyra_db::ratings::remove(db, principal.require(db)?, target_db_id)? {
        update(db, principal, target_db_id, kind, None)?
    } else {
        None
    };
    let outcome = if targetable_by_principal(db, principal, target_db_id)? {
        MutationOutcome::Applied
    } else {
        MutationOutcome::NotTargetable
    };
    Ok(Written { outcome, update })
}

pub(crate) fn get_for_principal(
    db: &impl DbAccess,
    principal: &Principal,
    target_db_id: DbId,
) -> anyhow::Result<Option<RatingValue>> {
    if !targetable_by_principal(db, principal, target_db_id)? {
        return Ok(None);
    }
    Ok(lyra_db::ratings::get(db, principal.require(db)?, target_db_id)?.map(|edge| edge.value))
}

/// The caller's ratings of the targets it can see; unrated targets are absent.
pub(crate) fn values_for_principal(
    db: &impl DbAccess,
    principal: &Principal,
    target_db_ids: &[DbId],
) -> anyhow::Result<HashMap<DbId, RatingValue>> {
    let mut values = HashMap::new();
    for (target_db_id, edge) in
        lyra_db::ratings::values_for_targets(db, principal.require(db)?, target_db_ids)?
    {
        if targetable_by_principal(db, principal, target_db_id)? {
            values.insert(target_db_id, edge.value);
        }
    }
    Ok(values)
}

/// Every user's average rating of the targets the caller can see, or nothing while the
/// `instance_stats` setting is off; unrated targets are absent.
pub(crate) fn averages_for_principal(
    db: &impl DbAccess,
    principal: &Principal,
    target_db_ids: &[DbId],
) -> anyhow::Result<HashMap<DbId, f64>> {
    if !STATE.config().instance_stats {
        return Ok(HashMap::new());
    }
    let existing: Vec<DbId> = lyra_db::lookup::find_ids_by_db_ids(db, target_db_ids)?
        .into_keys()
        .collect();
    let mut averages = HashMap::new();
    for (target_db_id, average) in lyra_db::ratings::averages_for_targets(db, &existing)? {
        if targetable_by_principal(db, principal, target_db_id)? {
            averages.insert(target_db_id, average);
        }
    }
    Ok(averages)
}

fn targetable_by_principal(
    db: &impl lyra_db::DbAccess,
    principal: &Principal,
    target_db_id: DbId,
) -> anyhow::Result<bool> {
    Ok(targetable_kind(db, principal, target_db_id)?.is_some())
}

/// What the target is, when the caller can rate it.
fn targetable_kind(
    db: &impl lyra_db::DbAccess,
    principal: &Principal,
    target_db_id: DbId,
) -> anyhow::Result<Option<MetadataEntityType>> {
    let Some(kind) = target_kind(db, target_db_id)? else {
        return Ok(None);
    };
    let accessible = match kind {
        MetadataEntityType::Artist => {
            crate::services::auth::access::artist_accessible(db, principal, target_db_id)?
        }
        MetadataEntityType::Track | MetadataEntityType::Release => {
            crate::services::auth::access::entity_accessible(db, principal, target_db_id)?
        }
    };
    Ok(accessible.then_some(kind))
}

/// Plugins pass raw ids, so an id naming no node is untargetable rather than an error.
fn target_kind(
    db: &impl lyra_db::DbAccess,
    target_db_id: DbId,
) -> anyhow::Result<Option<MetadataEntityType>> {
    if lyra_db::lookup::find_id_by_db_id(db, target_db_id)?.is_none() {
        return Ok(None);
    }
    lyra_db::entities::metadata_entity_type(db, target_db_id)
}

fn now_ms() -> anyhow::Result<i64> {
    Ok(SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis() as i64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    use lyra_db::{
        fixtures::{
            connect,
            insert_release,
            insert_track,
            place_track,
            test_user,
        },
        test_db::insert_library,
        users,
    };

    fn principal(
        db: &impl DbAccess,
        user_db_id: DbId,
        accessible_library_ids: HashSet<String>,
    ) -> Principal {
        Principal::for_user(db, user_db_id, Vec::new(), accessible_library_ids)
    }

    #[test]
    fn every_change_to_a_rating_is_announced_once() -> anyhow::Result<()> {
        let (mut db, _state) = crate::services::testing::publishing_test_db()?;
        let dispatch = crate::services::testing::record_plugin_dispatch();
        let user = users::create(&mut db, &test_user("alice")?)?;
        let library = insert_library(&mut db, "Music", "/tmp/lyra-ratings-announced")?;
        let library_id = lyra_db::lookup::find_id_by_db_id(&db, library)?.unwrap();
        let release = insert_release(&mut db, "Release")?;
        connect(&mut db, library, release)?;
        let release_id = lyra_db::lookup::find_id_by_db_id(&db, release)?.unwrap();
        let hidden = insert_track(&mut db, "Hidden")?;
        place_track(&mut db, library, hidden)?;
        let principal = principal(&db, user, HashSet::from([library_id]));
        let without_access = Principal::for_user(&db, user, Vec::new(), HashSet::new());
        let other = users::create(&mut db, &test_user("bob")?)?;
        let other_id = lyra_db::lookup::find_id_by_db_id(&db, other)?.unwrap();
        let mut sockets = channels::subscribe_events(&principal.user_public_id);
        let mut other_sockets = channels::subscribe_events(&other_id);
        let announced = || dispatch.rating_updates();

        // Nothing changes: a target that can't be rated, and no rating to clear.
        set_for_principal(
            &mut db,
            &without_access,
            hidden,
            RatingValue::new(3).unwrap(),
        )?
        .announce();
        remove_for_principal(&mut db, &principal, release)?.announce();
        assert_eq!(announced(), vec![]);

        set_for_principal(&mut db, &principal, release, RatingValue::new(2).unwrap())?.announce();
        set_for_principal(&mut db, &principal, release, RatingValue::new(5).unwrap())?.announce();
        remove_for_principal(&mut db, &principal, release)?.announce();
        // A rating of a track the user no longer sees is still cleared, and announced to plugins.
        set_for_principal(&mut db, &principal, hidden, RatingValue::new(1).unwrap())?.announce();
        assert_eq!(
            remove_for_principal(&mut db, &without_access, hidden)?.announce(),
            MutationOutcome::NotTargetable
        );
        let hidden_id = lyra_db::lookup::find_id_by_db_id(&db, hidden)?.unwrap();

        let update = |event, target_id: &str, target_type, rating| RatingUpdatePayload {
            event,
            user_id: principal.user_public_id.clone(),
            target_id: target_id.to_string(),
            target_type,
            rating,
        };
        let release_type = MetadataEntityType::Release;
        let track_type = MetadataEntityType::Track;
        assert_eq!(
            announced(),
            vec![
                update(RatingEvent::Set, &release_id, release_type, Some(2)),
                update(RatingEvent::Set, &release_id, release_type, Some(5)),
                update(RatingEvent::Removed, &release_id, release_type, None),
                update(RatingEvent::Set, &hidden_id, track_type, Some(1)),
                update(RatingEvent::Removed, &hidden_id, track_type, None),
            ]
        );
        // The user's sockets hear only of the targets they see, so a removal answered
        // `NotTargetable` doesn't reveal that the hidden track exists.
        let changed = |target_id: &str, target_type, rating| {
            EventMessage::RatingChanged(RatingChanged {
                target_id: target_id.to_string(),
                target_type,
                rating,
            })
        };
        assert_eq!(
            crate::services::remote::testing::received_events(&mut sockets),
            vec![
                changed(&release_id, release_type, Some(2)),
                changed(&release_id, release_type, Some(5)),
                changed(&release_id, release_type, None),
                changed(&hidden_id, track_type, Some(1)),
            ]
        );
        assert_eq!(
            crate::services::remote::testing::received_events(&mut other_sockets),
            vec![]
        );
        Ok(())
    }

    #[test]
    fn inaccessible_media_is_opaque_but_its_rating_is_still_cleared() -> anyhow::Result<()> {
        let (mut db, _state) = crate::services::testing::publishing_test_db()?;
        let user = users::create(&mut db, &test_user("alice")?)?;
        let library = insert_library(&mut db, "Music", "/tmp/lyra-ratings-hidden")?;
        let library_public_id = lyra_db::lookup::find_id_by_db_id(&db, library)?.unwrap();
        let track = insert_track(&mut db, "Track")?;
        place_track(&mut db, library, track)?;
        let visible = principal(&db, user, HashSet::from([library_public_id]));
        set_for_principal(&mut db, &visible, track, RatingValue::new(4).unwrap())?.announce();

        let hidden = principal(&db, user, HashSet::new());
        assert!(get_for_principal(&db, &hidden, track)?.is_none());
        assert_eq!(
            remove_for_principal(&mut db, &hidden, track)?.announce(),
            MutationOutcome::NotTargetable
        );
        assert!(get_for_principal(&db, &visible, track)?.is_none());
        Ok(())
    }
}
