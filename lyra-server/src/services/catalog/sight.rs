// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::sync::Arc;

use agdb::DbId;
use lyra_db::DbAccess;

use super::{
    Viewer,
    genres::Genres,
    index::{
        self,
        Scope,
        Snapshot,
        Table,
        bits::Bits,
    },
    lookups,
    pipeline::Context,
};
use crate::services::auth::access;

/// What a viewer sees in one read or write, for checking many nodes. Releases, tracks and artists
/// are looked up in the catalog index while a current one is kept, and checked in the graph
/// otherwise, so a check never builds the index.
pub(crate) struct Sight<'a, D> {
    db: &'a D,
    viewer: &'a Viewer,
    /// The index `db` reads and the scope of a viewer limited to some libraries.
    indexed: Option<(Arc<Snapshot>, Arc<Scope>)>,
}

impl Viewer {
    pub(crate) fn sight<'a, D: DbAccess>(&'a self, db: &'a D) -> Sight<'a, D> {
        let indexed = self.restricted().and_then(|principal| {
            let index = index::current(db)?;
            let scope = index.scope_with(Some(&principal.accessible_library_ids), None);
            Some((index, scope))
        });
        Sight {
            db,
            viewer: self,
            indexed,
        }
    }
}

impl<'a> Context<'a> {
    /// The viewer's sight through the index the context reads.
    pub(crate) fn sight(&self) -> Sight<'_, &'a dyn DbAccess> {
        let indexed = self.viewer.restricted().map(|principal| {
            let scope = self
                .index
                .scope_with(Some(&principal.accessible_library_ids), None);
            (Arc::clone(&self.index), scope)
        });
        Sight {
            db: &self.db,
            viewer: self.viewer,
            indexed,
        }
    }
}

impl<D: DbAccess> Sight<'_, D> {
    /// Whether the viewer can see `node_db_id`, by the rule for its type. A missing node is
    /// unseen; a graph search from it would fail.
    pub(crate) fn sees(&self, node_db_id: DbId) -> anyhow::Result<bool> {
        if let Some(seen) = self
            .entity_indexed(node_db_id)
            .or_else(|| self.artist_indexed(node_db_id))
        {
            return Ok(seen);
        }
        match lyra_db::graph::element_kind(self.db, node_db_id)?.as_deref() {
            None => Ok(false),
            Some("Artist") => self.sees_artist(node_db_id),
            Some("Playlist") => self.viewer.sees_playlist(self.db, node_db_id),
            Some("Entry") => {
                Ok(
                    crate::services::entries::visible_entry(self.db, self.viewer, node_db_id)?
                        .is_some(),
                )
            }
            Some("Genre") => Ok(self.viewer.sees_everything()
                || lookups::visible::<Genres>(self.db, self.viewer, &[node_db_id])?
                    .contains(&node_db_id)),
            Some(_) => self.sees_entity(node_db_id),
        }
    }

    /// Whether the viewer can see `entity_db_id`, which is visible through the libraries it
    /// belongs to.
    pub(crate) fn sees_entity(&self, entity_db_id: DbId) -> anyhow::Result<bool> {
        let Some(principal) = self.viewer.restricted() else {
            return Ok(true);
        };
        match self.entity_indexed(entity_db_id) {
            Some(seen) => Ok(seen),
            None => access::entity_accessible(self.db, principal, entity_db_id),
        }
    }

    /// Whether the viewer can see `artist_db_id`, which is visible through its releases.
    pub(crate) fn sees_artist(&self, artist_db_id: DbId) -> anyhow::Result<bool> {
        let Some(principal) = self.viewer.restricted() else {
            return Ok(true);
        };
        match self.artist_indexed(artist_db_id) {
            Some(seen) => Ok(seen),
            None => access::artist_accessible(self.db, principal, artist_db_id),
        }
    }

    /// Whether the index shows the release or track, or `None` when it doesn't hold the node.
    fn entity_indexed(&self, entity_db_id: DbId) -> Option<bool> {
        let (index, scope) = self.indexed.as_ref()?;
        seen_in(&index.tracks, &scope.tracks, entity_db_id)
            .or_else(|| seen_in(&index.releases, &scope.releases, entity_db_id))
    }

    fn artist_indexed(&self, artist_db_id: DbId) -> Option<bool> {
        let (index, scope) = self.indexed.as_ref()?;
        seen_in(&index.artists, &scope.artists, artist_db_id)
    }
}

fn seen_in(table: &Table, seen: &Bits, id: DbId) -> Option<bool> {
    table.slot(id).map(|slot| seen.contains(slot))
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use lyra_db::{
        CreditType,
        artists::relations::{
            self,
            ArtistRelationType,
        },
        fixtures::{
            connect,
            connect_credit,
            insert_artist,
            insert_release,
            insert_track,
            link_track,
            place_track,
        },
        test_db::{
            insert_library,
            insert_user,
        },
    };

    use super::*;
    use crate::services::{
        STATE,
        auth::Principal,
        testing::{
            init_default_test_state,
            runtime_test_lock,
        },
    };

    struct Seeded {
        viewers: Vec<Viewer>,
        entities: Vec<DbId>,
        artists: Vec<DbId>,
        /// On a release both libraries hold, so every viewer with a library sees it.
        shared_track: DbId,
        missing: DbId,
    }

    fn seed(db: &mut impl lyra_db::DbAccessMut) -> anyhow::Result<Seeded> {
        let first = insert_library(db, "First", "/sight/first")?;
        let second = insert_library(db, "Second", "/sight/second")?;
        let shared_track = insert_track(db, "Shared")?;
        let shared = place_track(db, first, shared_track)?;
        connect(db, second, shared)?;
        let own_track = insert_track(db, "Own")?;
        let own = place_track(db, first, own_track)?;
        let other_track = insert_track(db, "Other")?;
        let other = place_track(db, second, other_track)?;
        let everywhere = insert_track(db, "On all three")?;
        for release in [shared, own, other] {
            link_track(db, release, everywhere)?;
        }
        let unplaced = insert_release(db, "In no library")?;
        let loose = insert_track(db, "On no release")?;

        let mut artists = Vec::new();
        for owner in [shared, own, other, own_track, other_track, unplaced, loose] {
            let artist = insert_artist(db, &format!("Credited on {}", owner.0))?;
            connect_credit(db, owner, artist, CreditType::Artist, None, 0)?;
            artists.push(artist);
        }
        let uncredited = insert_artist(db, "Uncredited")?;
        for actor in artists.clone() {
            relations::link(db, actor, uncredited, ArtistRelationType::VoiceActor, None)?;
        }
        artists.push(uncredited);

        let removed = insert_track(db, "Removed")?;
        db.exec_mut(agdb::QueryBuilder::remove().ids(removed).query())?;

        let user = insert_user(db, "listener")?;
        let public_id = |library| -> anyhow::Result<String> {
            Ok(lyra_db::libraries::get_by_id(db, library)?
                .expect("library exists")
                .id)
        };
        let (first, second) = (public_id(first)?, public_id(second)?);
        let mut viewers = Vec::new();
        for libraries in [
            vec![],
            vec![first.clone()],
            vec![second.clone()],
            vec![first, second],
        ] {
            viewers.push(Viewer::user(
                db,
                Principal::for_user(db, user, Vec::new(), HashSet::from_iter(libraries)),
            )?);
        }
        Ok(Seeded {
            viewers,
            entities: vec![
                shared,
                own,
                other,
                unplaced,
                shared_track,
                own_track,
                other_track,
                everywhere,
                loose,
            ],
            artists,
            shared_track,
            missing: removed,
        })
    }

    fn assert_sees_as_the_graph_tells(
        db: &impl DbAccess,
        seeded: &Seeded,
        indexed: bool,
    ) -> anyhow::Result<()> {
        for viewer in &seeded.viewers {
            let principal = viewer.restricted().expect("a limited viewer");
            let sight = viewer.sight(db);
            assert_eq!(sight.indexed.is_some(), indexed);
            for &id in &seeded.entities {
                let seen = access::entity_accessible(db, principal, id)?;
                assert_eq!(sight.sees_entity(id)?, seen, "entity {}", id.0);
                assert_eq!(sight.sees(id)?, seen, "entity {}", id.0);
            }
            for &id in &seeded.artists {
                let seen = access::artist_accessible(db, principal, id)?;
                assert_eq!(sight.sees_artist(id)?, seen, "artist {}", id.0);
                assert_eq!(sight.sees(id)?, seen, "artist {}", id.0);
            }
            assert!(!sight.sees(seeded.missing)?);
        }
        Ok(())
    }

    #[tokio::test]
    async fn the_index_and_the_graph_show_a_viewer_the_same() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let seeded = STATE.db.write(|db| seed(db)).await?;

        STATE
            .db
            .read(|db| assert_sees_as_the_graph_tells(db, &seeded, false))?;
        STATE.db.read(|db| -> anyhow::Result<()> {
            index::snapshot(db)?;
            assert_sees_as_the_graph_tells(db, &seeded, true)
        })
    }

    #[tokio::test]
    async fn a_change_to_the_catalog_is_seen_before_the_index_is_rebuilt() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let seeded = STATE.db.write(|db| seed(db)).await?;
        STATE.db.read(|db| index::snapshot(db).map(drop))?;

        let track = seeded.shared_track;
        let viewer = seeded.viewers.last().expect("a viewer of both libraries");
        STATE
            .db
            .write(|db| -> anyhow::Result<()> {
                assert!(viewer.sight(db).indexed.is_some());
                assert!(viewer.sees(db, track)?);
                for release in lyra_db::graph::inbound_neighbor_ids(db, track, "Release")? {
                    let _ = lyra_db::releases::unlink_track(db, release, track)?;
                }
                assert!(!viewer.sees(db, track)?, "in the write that hid it");
                Ok(())
            })
            .await?;
        STATE.db.read(|db| -> anyhow::Result<()> {
            assert!(viewer.sight(db).indexed.is_none());
            assert!(!viewer.sees(db, track)?, "in a later read");
            Ok(())
        })
    }
}
