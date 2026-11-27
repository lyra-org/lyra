// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! A queue is shuffled exactly when it keeps its order before shuffling, under
//! `queue_unshuffled_track_ids`, in place of the flag `queue_shuffle_enabled`.
//! Shuffled queues kept no such order, so their play order stands in for it.

use agdb::{
    DbAnyTransactionMut,
    DbValue,
    QueryBuilder,
};

pub(super) fn run(t: &mut DbAnyTransactionMut<'_>) -> anyhow::Result<()> {
    let playbacks = t.exec(
        QueryBuilder::select()
            .values(["queue_shuffle_enabled", "queue_track_ids"])
            .search()
            .from("playbacks")
            .where_()
            .neighbor()
            .and()
            .key("db_element_id")
            .value("Playback")
            .and()
            .keys("queue_shuffle_enabled")
            .query(),
    )?;
    let mut flagged = Vec::with_capacity(playbacks.elements.len());
    for playback in playbacks.elements {
        let value = |key: &str| {
            playback
                .values
                .iter()
                .find(|kv| kv.key == DbValue::from(key))
                .map(|kv| &kv.value)
        };
        let shuffled = value("queue_shuffle_enabled")
            .map(DbValue::to_bool)
            .transpose()?
            .unwrap_or(false);
        if shuffled {
            let Some(DbValue::VecString(track_ids)) = value("queue_track_ids") else {
                anyhow::bail!("shuffled playback {} has no queue_track_ids", playback.id.0);
            };
            t.exec_mut(
                QueryBuilder::insert()
                    .values_uniform([("queue_unshuffled_track_ids", track_ids.clone()).into()])
                    .ids(playback.id)
                    .query(),
            )?;
        }
        flagged.push(playback.id);
    }
    if !flagged.is_empty() {
        t.exec_mut(
            QueryBuilder::remove()
                .values(["queue_shuffle_enabled"])
                .ids(flagged)
                .query(),
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use agdb::{
        DbAny,
        DbId,
        QueryBuilder,
    };

    use crate::{
        playbacks::get_by_id,
        test_db::{
            new_test_db,
            stored_keys,
        },
    };

    fn seed(db: &mut DbAny, track_ids: &[&str], shuffled: bool) -> anyhow::Result<DbId> {
        let track_ids = track_ids
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        let playback = db
            .exec_mut(
                QueryBuilder::insert()
                    .nodes()
                    .values([[
                        ("db_element_id", "Playback").into(),
                        ("id", crate::nanoid()).into(),
                        ("queue_revision", 1_u64).into(),
                        ("queue_track_ids", track_ids).into(),
                        ("queue_current_index", 0_u64).into(),
                        ("queue_repeat_mode", "none").into(),
                        ("queue_shuffle_enabled", shuffled).into(),
                        ("created_at_ms", 1_u64).into(),
                        ("updated_at_ms", 1_u64).into(),
                    ]])
                    .query(),
            )?
            .ids()[0];
        db.exec_mut(
            QueryBuilder::insert()
                .edges()
                .from("playbacks")
                .to(playback)
                .query(),
        )?;
        Ok(playback)
    }

    #[test]
    fn a_shuffled_queue_keeps_its_play_order_as_its_unshuffled_one() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let shuffled = seed(&mut db, &["b", "a", "b"], true)?;
        let unshuffled = seed(&mut db, &["a", "b"], false)?;

        db.transaction_mut(super::run)?;

        for playback in [shuffled, unshuffled] {
            assert!(!stored_keys(&db, playback)?.contains("queue_shuffle_enabled"));
        }
        let queue = get_by_id(&db, shuffled)?
            .expect("shuffled playback")
            .queue()
            .expect("queue")
            .clone();
        assert_eq!(queue.track_ids, vec!["b", "a", "b"]);
        assert_eq!(
            queue.unshuffled_track_ids,
            Some(vec!["b".to_string(), "a".to_string(), "b".to_string()])
        );
        let queue = get_by_id(&db, unshuffled)?
            .expect("unshuffled playback")
            .queue()
            .expect("queue")
            .clone();
        assert_eq!(queue.track_ids, vec!["a", "b"]);
        assert_eq!(queue.unshuffled_track_ids, None);
        assert!(!stored_keys(&db, unshuffled)?.contains("queue_unshuffled_track_ids"));
        Ok(())
    }
}
