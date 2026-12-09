// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! The playback a plugin's client saves its queue to, found by an alias of the user, the plugin
//! and the client.

use crate::{
    ExecOutside,
    OutsideCatalogMut,
};

use agdb::{
    DbId,
    QueryBuilder,
};

use super::{
    DbAccess,
    Playback,
    get_by_id,
    get_owner_id,
};

/// The alias of the playback the user's `client` of the plugin saves to, by the user's public id,
/// which outlives the user's `DbId`; `None` once the user is gone.
fn saved_alias(
    db: &impl DbAccess,
    user_db_id: DbId,
    plugin_id: &str,
    client: &str,
) -> anyhow::Result<Option<String>> {
    Ok(crate::lookup::find_id_by_db_id(db, user_db_id)?
        .map(|user_id| alias(&user_id, plugin_id, client)))
}

fn alias(user_id: &str, plugin_id: &str, client: &str) -> String {
    format!(
        "{}:{client}:{}:{user_id}:{plugin_id}:saved-playback",
        client.len(),
        user_id.len()
    )
}

/// The queue-backed playback the user's `client` of the plugin saved its queue to.
pub fn get_saved(
    db: &impl DbAccess,
    user_db_id: DbId,
    plugin_id: &str,
    client: &str,
) -> anyhow::Result<Option<Playback>> {
    let Some(alias) = saved_alias(db, user_db_id, plugin_id, client)? else {
        return Ok(None);
    };
    let result = match db.exec(QueryBuilder::select().ids(alias).query()) {
        Ok(result) => result,
        Err(error) if error.ty == agdb::DbErrorType::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    let Some(element) = result.elements.first() else {
        return Ok(None);
    };
    let Some(playback) = get_by_id(db, element.id)? else {
        anyhow::bail!("invalid saved playback binding")
    };
    anyhow::ensure!(
        get_owner_id(db, element.id)? == Some(user_db_id) && playback.queue().is_some(),
        "saved playback binding identity mismatch"
    );
    Ok(Some(playback))
}

/// Makes `playback_db_id` the playback the user's `client` of the plugin saves to, while none is.
pub fn claim(
    db: &mut impl OutsideCatalogMut,
    user_db_id: DbId,
    plugin_id: &str,
    client: &str,
    playback_db_id: DbId,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        get_saved(db, user_db_id, plugin_id, client)?.is_none(),
        "saved playback binding already exists"
    );
    let alias = saved_alias(db, user_db_id, plugin_id, client)?
        .ok_or_else(|| anyhow::anyhow!("user {} does not exist", user_db_id.0))?;
    db.exec_outside(
        QueryBuilder::insert()
            .aliases(alias)
            .ids(playback_db_id)
            .query(),
    )?;
    Ok(())
}

/// Releases the playback the user's `client` of the plugin saves to, leaving the playback.
pub fn unclaim(
    db: &mut impl OutsideCatalogMut,
    user_db_id: DbId,
    plugin_id: &str,
    client: &str,
) -> anyhow::Result<()> {
    if let Some(alias) = saved_alias(db, user_db_id, plugin_id, client)? {
        db.exec_outside(QueryBuilder::remove().aliases(alias).query())?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::nanoid;

    use super::*;
    use crate::{
        PlaybackSession,
        PlaybackState,
        fixtures::{
            insert_track,
            test_user,
        },
        playbacks::{
            PlaybackSource,
            Queue,
            RepeatMode,
            create,
            delete,
        },
        test_db::new_test_db,
    };

    fn session() -> PlaybackSession {
        PlaybackSession {
            db_id: None,
            id: nanoid(),
            play_id: nanoid(),
            client_name: None,
            plugin_id: None,
            position_ms: 0,
            duration_ms: None,
            played_ms: 0,
            last_position_ms: 0,
            last_position_at_ms: 1,
            latency_allowance_used_ms: 0,
            rate_permille: 1000,
            counts_as_listen: false,
            state: PlaybackState::Stopped,
            updated_at_ms: 1,
            live_until_ms: 1,
            created_at_ms: 1,
        }
    }

    fn queue_playback() -> Playback {
        Playback {
            db_id: None,
            id: nanoid(),
            source: PlaybackSource::Queue(Queue {
                revision: 1,
                track_ids: vec!["track".to_string()],
                current_index: 0,
                repeat_mode: RepeatMode::None,
                unshuffled_track_ids: None,
                source: None,
            }),
            created_at_ms: 1,
            updated_at_ms: 1,
            created_play_id: None,
        }
    }

    #[test]
    fn a_claim_is_found_by_user_plugin_and_client_until_released() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user = crate::users::create(&mut db, &test_user("saver")?)?;
        let other = crate::users::create(&mut db, &test_user("other")?)?;
        let track = insert_track(&mut db, "Track")?;
        let session = crate::playback_sessions::create(&mut db, &session(), track, user)?;
        let playback = create(&mut db, &queue_playback(), user, session)?;

        db.transaction_mut(|t| claim(t, user, "subsonic", "Phone", playback))?;
        let found = |db: &agdb::DbAny, user, plugin, client| {
            get_saved(db, user, plugin, client).map(|saved| saved.and_then(|p| p.db_id))
        };
        assert_eq!(found(&db, user, "subsonic", "Phone")?, Some(playback));
        assert_eq!(found(&db, user, "subsonic", "")?, None);
        assert_eq!(found(&db, user, "subsonic", "Phone2")?, None);
        assert_eq!(found(&db, user, "other", "Phone")?, None);
        assert_eq!(found(&db, other, "subsonic", "Phone")?, None);
        assert!(
            db.transaction_mut(|t| claim(t, user, "subsonic", "Phone", playback))
                .is_err(),
            "a claimed alias is not free"
        );

        db.transaction_mut(|t| unclaim(t, user, "subsonic", "Phone"))?;
        assert_eq!(found(&db, user, "subsonic", "Phone")?, None);
        assert!(get_by_id(&db, playback)?.is_some(), "the playback stays");

        db.transaction_mut(|t| claim(t, user, "subsonic", "", playback))?;
        delete(&mut db, playback)?;
        assert_eq!(found(&db, user, "subsonic", "")?, None);
        Ok(())
    }
}
