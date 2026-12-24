// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::{
    collections::HashSet,
    sync::Arc,
};

use agdb::DbId;
use lyra_db::DbAccess;

use super::{
    Viewer,
    index::{
        self,
        Scope,
        Snapshot,
        Table,
        bits::Bits,
    },
    pipeline::Context,
};
use crate::services::auth::{
    Principal,
    access,
};

/// What a viewer sees in one read or write, for checking many nodes. The catalog's entities are
/// looked up in the catalog index while a current one is kept, and checked in the graph
/// otherwise, so a check never builds the index.
pub(crate) struct Sight<'a, D> {
    db: &'a D,
    viewer: &'a Viewer,
    /// The index `db` reads, for a viewer limited to some libraries.
    indexed: Option<Indexed>,
}

/// What an index shows of some libraries.
struct Indexed {
    index: Arc<Snapshot>,
    scope: Arc<Scope>,
}

impl Indexed {
    fn new(index: Arc<Snapshot>, libraries: &HashSet<String>) -> Self {
        let scope = index.scope_with(Some(libraries), None);
        Self { index, scope }
    }

    /// Whether the release or track is shown, or `None` when the index doesn't hold the node.
    fn entity(&self, entity_db_id: DbId) -> Option<bool> {
        let Self { index, scope } = self;
        seen_in(&index.tracks, &scope.tracks, entity_db_id)
            .or_else(|| seen_in(&index.releases, &scope.releases, entity_db_id))
    }

    /// [`Self::entity`] for an artist.
    fn artist(&self, artist_db_id: DbId) -> Option<bool> {
        seen_in(&self.index.artists, &self.scope.artists, artist_db_id)
    }

    /// [`Self::entity`] for a genre.
    fn genre(&self, genre_db_id: DbId) -> Option<bool> {
        seen_in(&self.index.genres, &self.scope.genres, genre_db_id)
    }
}

/// The releases and tracks among `entity_db_ids` the principal can see, looked up as a [`Sight`]
/// does.
pub(crate) fn accessible_entities(
    db: &impl DbAccess,
    principal: &Principal,
    entity_db_ids: &[DbId],
) -> anyhow::Result<HashSet<DbId>> {
    if principal.permissions.contains(&lyra_db::Permission::Admin) {
        return Ok(lyra_db::dedup_positive_ids(entity_db_ids)
            .into_iter()
            .collect());
    }
    entities_in_libraries(db, &principal.accessible_library_ids, entity_db_ids)
}

/// The releases and tracks among `entity_db_ids` that any of `libraries`, given by public id,
/// holds, looked up as a [`Sight`] does.
pub(crate) fn entities_in_libraries(
    db: &impl DbAccess,
    libraries: &HashSet<String>,
    entity_db_ids: &[DbId],
) -> anyhow::Result<HashSet<DbId>> {
    let ids = lyra_db::dedup_positive_ids(entity_db_ids);
    if ids.is_empty() || libraries.is_empty() {
        return Ok(HashSet::new());
    }
    let indexed = index::current(db).map(|index| Indexed::new(index, libraries));
    let mut held = HashSet::new();
    for id in ids {
        let seen = match indexed.as_ref().and_then(|indexed| indexed.entity(id)) {
            Some(seen) => seen,
            None => access::entity_in_libraries(db, libraries, id)?,
        };
        if seen {
            held.insert(id);
        }
    }
    Ok(held)
}

impl Viewer {
    pub(crate) fn sight<'a, D: DbAccess>(&'a self, db: &'a D) -> Sight<'a, D> {
        let indexed = self.restricted().and_then(|principal| {
            Some(Indexed::new(
                index::current(db)?,
                &principal.accessible_library_ids,
            ))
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
            Indexed::new(Arc::clone(&self.index), &principal.accessible_library_ids)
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
        if let Some(indexed) = &self.indexed
            && let Some(seen) = indexed
                .entity(node_db_id)
                .or_else(|| indexed.artist(node_db_id))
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
            Some("Genre") => self.sees_genre(node_db_id),
            Some(_) => self.sees_entity(node_db_id),
        }
    }

    /// Whether the viewer can see `entity_db_id`, which is visible through the libraries it
    /// belongs to.
    pub(crate) fn sees_entity(&self, entity_db_id: DbId) -> anyhow::Result<bool> {
        let Some(principal) = self.viewer.restricted() else {
            return Ok(true);
        };
        match self
            .indexed
            .as_ref()
            .and_then(|indexed| indexed.entity(entity_db_id))
        {
            Some(seen) => Ok(seen),
            None => access::entity_accessible(self.db, principal, entity_db_id),
        }
    }

    /// Whether the viewer can see `genre_db_id`, which is visible through its releases.
    fn sees_genre(&self, genre_db_id: DbId) -> anyhow::Result<bool> {
        if self.viewer.sees_everything() {
            return Ok(true);
        }
        if let Some(indexed) = &self.indexed
            && let Some(seen) = indexed.genre(genre_db_id)
        {
            return Ok(seen);
        }
        for release_db_id in lyra_db::genres::get_releases(self.db, genre_db_id)? {
            if self.sees_entity(release_db_id)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Whether the viewer can see `artist_db_id`, which is visible through its releases.
    pub(crate) fn sees_artist(&self, artist_db_id: DbId) -> anyhow::Result<bool> {
        let Some(principal) = self.viewer.restricted() else {
            return Ok(true);
        };
        match self
            .indexed
            .as_ref()
            .and_then(|indexed| indexed.artist(artist_db_id))
        {
            Some(seen) => Ok(seen),
            None => access::artist_accessible(self.db, principal, artist_db_id),
        }
    }
}

fn seen_in(table: &Table, seen: &Bits, id: DbId) -> Option<bool> {
    table.slot(id).map(|slot| seen.contains(slot))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{
        AtomicUsize,
        Ordering,
    };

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

    use super::{
        super::{
            genres::Genres,
            lookups,
        },
        *,
    };
    use crate::services::{
        STATE,
        testing::{
            init_default_test_state,
            runtime_test_lock,
        },
    };

    struct Seeded {
        viewers: Vec<Viewer>,
        entities: Vec<DbId>,
        artists: Vec<DbId>,
        genres: Vec<DbId>,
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

        let mut genres = Vec::new();
        for (releases, name) in [
            (vec![shared], "Shared"),
            (vec![own, unplaced], "Own"),
            (vec![other], "Other"),
            (vec![unplaced], "In no library"),
        ] {
            for &release in &releases {
                let mut names = lyra_db::genres::get_for_release(db, release)?
                    .into_iter()
                    .map(|genre| genre.name)
                    .collect::<Vec<_>>();
                names.push(name.to_string());
                lyra_db::genres::sync_release_genres(db, release, &names)?;
            }
            let genre = lyra_db::genres::get_for_release(db, releases[0])?
                .into_iter()
                .find(|genre| genre.name == name)
                .and_then(|genre| genre.db_id)
                .expect("the genre just linked");
            genres.push(genre.into());
        }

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
            genres,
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
            for &id in &seeded.genres {
                let mut seen = false;
                for release in lyra_db::genres::get_releases(db, id)? {
                    seen |= access::entity_accessible(db, principal, release)?;
                }
                assert_eq!(sight.sees(id)?, seen, "genre {}", id.0);
                // Building the index here would hide a check that builds it.
                if indexed {
                    let listed = lookups::visible::<Genres>(db, viewer, &[id])?;
                    assert_eq!(listed.contains(&id), seen, "listed genre {}", id.0);
                }
            }
            assert!(!sight.sees(seeded.missing)?);
            assert_eq!(
                index::current(db).is_some(),
                indexed,
                "a check builds no index"
            );
            let mut entities = HashSet::new();
            for &id in &seeded.entities {
                if access::entity_accessible(db, principal, id)? {
                    entities.insert(id);
                }
            }
            assert_eq!(
                accessible_entities(db, principal, &seeded.entities)?,
                entities
            );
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

    /// Counts the queries of what reads through it.
    struct Counted<'a, D> {
        db: &'a D,
        queries: AtomicUsize,
    }

    impl<D: DbAccess> DbAccess for Counted<'_, D> {
        fn exec_wrapped(
            &self,
            query: &mut dyn lyra_db::WrappedQuery,
        ) -> Result<agdb::QueryResult, agdb::DbError> {
            self.queries.fetch_add(1, Ordering::Relaxed);
            self.db.exec_wrapped(query)
        }

        fn catalog_stamp(&self) -> Option<lyra_db::CatalogStamp> {
            self.db.catalog_stamp()
        }

        fn shared_serial(&self) -> Option<u64> {
            self.db.shared_serial()
        }
    }

    #[tokio::test]
    async fn checking_entities_queries_each_once_or_not_at_all() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let seeded = STATE.db.write(|db| seed(db)).await?;
        let principal = seeded
            .viewers
            .last()
            .and_then(Viewer::restricted)
            .expect("a viewer of both libraries");
        let checked = [seeded.entities.clone(), seeded.entities.clone()].concat();
        let queries = |db: &dyn DbAccess| -> anyhow::Result<usize> {
            let counted = Counted {
                db: &db,
                queries: AtomicUsize::new(0),
            };
            accessible_entities(&counted, principal, &checked)?;
            Ok(counted.queries.into_inner())
        };

        STATE.db.read(|db| -> anyhow::Result<()> {
            assert_eq!(queries(db)?, seeded.entities.len());
            index::snapshot(db)?;
            assert_eq!(queries(db)?, 0, "the index answers");
            Ok(())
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
