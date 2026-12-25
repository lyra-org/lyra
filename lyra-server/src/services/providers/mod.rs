// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_db::DbAccess;

use super::EntityType;

/// Enabled providers in position order, built only by [`active_providers`].
#[derive(Debug)]
pub(crate) struct ActiveProviders(Vec<lyra_db::ProviderConfig>);

impl ActiveProviders {
    #[cfg(test)]
    pub(crate) fn from_configs(configs: Vec<lyra_db::ProviderConfig>) -> Self {
        Self(configs)
    }

    pub(crate) fn iter(&self) -> std::slice::Iter<'_, lyra_db::ProviderConfig> {
        self.0.iter()
    }

    /// The active providers narrowed to `provider_filter` when set. The result
    /// is a plain list so a subset never ranks or merges as the active set.
    pub(crate) fn only(self, provider_filter: Option<&str>) -> Vec<lyra_db::ProviderConfig> {
        self.0
            .into_iter()
            .filter(|provider| provider_filter.is_none_or(|id| provider.provider_id == id))
            .collect()
    }

    pub(crate) fn contains(&self, provider_id: &str) -> bool {
        self.0
            .iter()
            .any(|provider| provider.provider_id == provider_id)
    }

    /// The stored position of `provider_id`, or `None` when it is not active.
    pub(crate) fn position(&self, provider_id: &str) -> Option<u32> {
        self.0
            .iter()
            .find(|provider| provider.provider_id == provider_id)
            .map(|provider| provider.position)
    }
}

impl IntoIterator for ActiveProviders {
    type Item = lyra_db::ProviderConfig;
    type IntoIter = std::vec::IntoIter<lyra_db::ProviderConfig>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl<'a> IntoIterator for &'a ActiveProviders {
    type Item = &'a lyra_db::ProviderConfig;
    type IntoIter = std::slice::Iter<'a, lyra_db::ProviderConfig>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// Enabled providers in position order.
pub(crate) fn active_providers(db: &impl lyra_db::DbAccess) -> anyhow::Result<ActiveProviders> {
    Ok(ActiveProviders(
        lyra_db::providers::get(db)?
            .into_iter()
            .filter(|provider| provider.enabled)
            .collect(),
    ))
}

mod admin;
mod dedup;
mod links;
mod refresh;
mod registry;
mod requirements;
mod schemes;
mod sync;

mod capture {
    use agdb::DbId;

    pub(crate) async fn run_capture(
        _library_db_id: DbId,
        _output_path: &str,
    ) -> anyhow::Result<()> {
        Ok(())
    }
}

pub(crate) use admin::{
    EntityExternalIdRecord,
    ProviderAdminError,
    ProviderUpdate,
    list_entity_external_ids,
    list_provider_configs,
    refresh_entity,
    set_entity_locked,
    update_provider,
};
pub(crate) use capture::run_capture;
pub(crate) use dedup::ScanDedup;
#[cfg(test)]
pub(crate) use links::IdLinkGenerator;
pub(crate) use links::{
    ID_LINK_BATCH_TIMEOUT,
    ID_LINK_CALL_BUDGET,
    IdLink,
    IdLinkCache,
    IdLinkCall,
    IdLinkCallError,
    IdLinkCallResult,
    IdLinkGenerators,
    IdLinkLocale,
    IdLinkTarget,
    IdLinkTemplate,
    resolve_id_links,
};
#[cfg(test)]
pub(crate) use refresh::LIBRARY_REFRESH_LOCK_WAITS;
pub(crate) use refresh::{
    LibraryRefreshOptions,
    ListedArtist,
    ReleaseDedupDeclarations,
    ScanRefreshPlan,
    deduplicate_after_providers,
    refresh_entity_metadata,
    refresh_library_metadata,
    refresh_library_metadata_after_others,
    refresh_release_metadata_for_scan,
    sync_artist_covers,
};
#[cfg(test)]
pub(crate) use registry::teardown_plugin_providers;
#[cfg(test)]
pub(crate) use registry::tests as registry_tests;
pub(crate) use registry::{
    DEFAULT_SIMILAR_RELEASES_HANDLER_TIMEOUT,
    LyricsInFlight,
    LyricsInFlightKey,
    MAX_SIMILAR_RELEASES_HANDLER_TIMEOUT,
    ProviderCallError,
    ProviderCallStage,
    ProviderCoverSpec,
    ProviderIdSpec,
    ProviderIdUrlGenerator,
    ProviderLocks,
    ProviderLookup,
    ProviderLyricsSpec,
    ProviderRegistry,
    ProviderRequireSpec,
    ProviderRuntimeState,
    ProviderSimilarReleasesSpec,
    declared_artist_ids,
    id_schemes,
    library_refresh_locks,
    lyrics_in_flight,
    provider_registry,
    registry_for,
    sync_locks,
    with_provider_call,
    with_provider_call_on,
};
pub(crate) use requirements::{
    requirements_match,
    requirements_match_with,
};
pub(crate) use schemes::{
    ExternalIdsByScheme,
    IdSchemes,
    validate_id_scheme,
};
pub(crate) use sync::{
    run_provider_sync,
    run_provider_sync_loop,
};

#[derive(Debug, thiserror::Error)]
pub(crate) enum ProviderServiceError {
    #[error("Entity not found: {0}")]
    EntityNotFound(i64),
    #[error("Library not found: {0}")]
    LibraryNotFound(i64),
    #[error("Sync already running for provider '{0}'")]
    SyncAlreadyRunning(String),
    #[error("Refresh already running for library {0}")]
    RefreshAlreadyRunning(i64),
    #[error("No refresh handler for provider '{0}'")]
    NoRefreshHandler(String),
    #[error("{0}")]
    InvalidOption(String),
    #[error("server is shutting down")]
    ShuttingDown,
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

impl ProviderServiceError {
    /// Whether the work ended because it was cancelled, not because anything went wrong.
    pub(crate) fn is_cancellation(&self) -> bool {
        matches!(
            self,
            Self::Internal(err) if err.is::<super::libraries::SyncRunControlError>()
        )
    }

    /// The error as an [`anyhow::Error`], an internal one unwrapped so what it holds, such as a
    /// run's cancellation, can still be downcast to.
    pub(crate) fn into_anyhow(self) -> anyhow::Error {
        match self {
            Self::Internal(err) => err,
            other => anyhow::Error::new(other),
        }
    }
}

pub(crate) struct EntityRefreshResult {
    pub(crate) entity_type: EntityType,
    pub(crate) providers_called: Vec<String>,
}

/// Whether the node is still the entity `public_id` names. agdb reuses ids, so a node id held
/// across an await can come to name another entity.
pub(crate) fn node_is_entity(
    db: &impl lyra_db::DbAccess,
    db_id: agdb::DbId,
    public_id: &str,
) -> anyhow::Result<bool> {
    Ok(lyra_db::lookup::find_id_by_db_id(db, db_id)?.as_deref() == Some(public_id))
}

/// The entity a refresh runs for: the node the caller named by `public_id` and `viewer` saw.
/// The refresh checks it again in each read it reads the entity with.
pub(crate) struct RefreshTarget {
    pub(crate) db_id: agdb::DbId,
    pub(crate) public_id: String,
    pub(crate) viewer: crate::services::catalog::Viewer,
}

impl RefreshTarget {
    /// Whether the node is still the entity named and the viewer still sees it.
    pub(crate) fn holds(&self, db: &impl DbAccess) -> anyhow::Result<bool> {
        Ok(node_is_entity(db, self.db_id, &self.public_id)? && self.viewer.sees(db, self.db_id)?)
    }
}

#[derive(Clone, Default)]
pub(crate) struct EntityRefreshOptions {
    /// The covers a refreshed release or artist fetches once the providers answered.
    pub(crate) covers: crate::services::covers::CoverSyncOptions,
    /// Provider options, keyed `<provider_id>.<option>`.
    pub(crate) provider_options: std::collections::HashMap<String, String>,
}

#[cfg(test)]
mod tests {
    use super::dedup::{
        DedupPass,
        ScanDedup,
        deduplicate_releases_by_external_id,
    };
    use super::refresh::resolve_library_id_for_entity;
    use crate::services::metadata::folding::merge_release_into;
    use crate::services::metadata::id_links::DeclaredIds;
    use agdb::{
        DbAny,
        DbId,
    };
    use lyra_db::fixtures::{
        connect,
        insert_artist,
        insert_release,
        insert_track,
    };
    use lyra_db::test_db::{
        insert_library,
        new_test_db,
    };
    use lyra_db::{
        DbAccess,
        DbAccessMut,
    };
    use lyra_db::{
        IdSource,
        external_ids,
        releases,
        tracks,
    };
    use std::collections::HashSet;

    fn release_ids_for_library(
        db: &impl DbAccess,
        library_db_id: DbId,
    ) -> anyhow::Result<Vec<DbId>> {
        Ok(releases::get_direct(db, library_db_id)?
            .into_iter()
            .filter_map(|release| release.db_id.map(Into::into))
            .collect())
    }

    #[test]
    fn active_providers_are_enabled_and_in_position_order() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        for provider_id in ["first", "off", "second"] {
            lyra_db::providers::register(&mut db, provider_id)?;
        }
        lyra_db::providers::move_to(&mut db, "second", 0)?;
        lyra_db::providers::set_enabled(&mut db, "off", false)?;

        let ids = |filter| -> anyhow::Result<Vec<String>> {
            Ok(super::active_providers(&db)?
                .only(filter)
                .into_iter()
                .map(|provider| provider.provider_id)
                .collect())
        };
        assert_eq!(ids(None)?, ["second", "first"]);
        assert_eq!(ids(Some("first"))?, ["first"]);
        assert!(ids(Some(" first "))?.is_empty());
        assert!(ids(Some("off"))?.is_empty());
        Ok(())
    }

    #[test]
    fn resolve_library_id_for_release_track_and_artist() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let library_db_id = insert_library(&mut db, "Music", "/music")?;
        let release_db_id = insert_release(&mut db, "Release")?;
        let track_db_id = insert_track(&mut db, "Track")?;
        let artist_db_id = insert_artist(&mut db, "Artist")?;

        connect(&mut db, library_db_id, release_db_id)?;
        lyra_db::fixtures::link_track(&mut db, release_db_id, track_db_id)?;
        connect(&mut db, track_db_id, artist_db_id)?;
        connect(&mut db, release_db_id, artist_db_id)?;

        assert_eq!(
            resolve_library_id_for_entity(&db, release_db_id)?,
            Some(library_db_id)
        );
        assert_eq!(
            resolve_library_id_for_entity(&db, track_db_id)?,
            Some(library_db_id)
        );
        assert_eq!(
            resolve_library_id_for_entity(&db, artist_db_id)?,
            Some(library_db_id)
        );

        Ok(())
    }

    #[test]
    fn resolve_library_id_is_stable_when_release_is_in_multiple_libraries() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let library_a = insert_library(&mut db, "A", "/a")?;
        let library_b = insert_library(&mut db, "B", "/b")?;
        let release_db_id = insert_release(&mut db, "Release")?;

        connect(&mut db, library_a, release_db_id)?;
        connect(&mut db, library_b, release_db_id)?;

        let resolved = resolve_library_id_for_entity(&db, release_db_id)?
            .ok_or_else(|| anyhow::anyhow!("expected resolved library id"))?;
        assert_eq!(resolved.0, library_a.0.min(library_b.0));

        Ok(())
    }

    #[test]
    fn deduplicate_releases_by_external_id_merges_within_library() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let library_db_id = insert_library(&mut db, "Music", "/music")?;
        let release_a = insert_release(&mut db, "Release A")?;
        let release_b = insert_release(&mut db, "Release B")?;
        let track_a = insert_track(&mut db, "Track A")?;
        let track_b = insert_track(&mut db, "Track B")?;

        connect(&mut db, library_db_id, release_a)?;
        connect(&mut db, library_db_id, release_b)?;
        lyra_db::fixtures::link_track(&mut db, release_a, track_a)?;
        lyra_db::fixtures::link_track(&mut db, release_b, track_b)?;

        external_ids::upsert(
            &mut db,
            release_a,
            "musicbrainz",
            "release_id",
            "same-release",
            IdSource::Resolved,
        )?;
        external_ids::upsert(
            &mut db,
            release_b,
            "musicbrainz",
            "release_id",
            "same-release",
            IdSource::Resolved,
        )?;

        let unique_pairs = DeclaredIds::unique([("musicbrainz", "release_id")]);
        let merged = deduplicate_releases_by_external_id(
            &mut db,
            library_db_id,
            &unique_pairs,
            &HashSet::new(),
            None,
            &mut Vec::new(),
        )?;
        assert_eq!(merged, 1);

        let releases = release_ids_for_library(&db, library_db_id)?;
        assert_eq!(releases.len(), 1);
        let merged_tracks = tracks::get_direct(&db, releases[0])?;
        assert_eq!(merged_tracks.len(), 2);

        Ok(())
    }

    #[test]
    fn deduplicating_releases_syncs_each_playlist_cover_once() -> anyhow::Result<()> {
        use lyra_db::covers::display;

        let mut db = new_test_db()?;
        let library_db_id = insert_library(&mut db, "Music", "/music")?;
        let owner = lyra_db::test_db::insert_user(&mut db, "owner")?;
        let playlist = lyra_db::playlists::create(
            &mut db,
            &lyra_db::Playlist {
                db_id: None,
                id: lyra_db::nanoid(),
                name: "Mix".to_string(),
                description: None,
                is_public: Some(false),
                created_at_ms: None,
                updated_at_ms: None,
                revision: 1,
                created_request_id: None,
            },
            owner,
            &[],
        )?;
        for (index, id) in ["a", "a", "a", "b", "b"].into_iter().enumerate() {
            let release = insert_release(&mut db, &format!("Release {index}"))?;
            connect(&mut db, library_db_id, release)?;
            for place in 0..2 {
                let track = insert_track(&mut db, &format!("Track {index}.{place}"))?;
                lyra_db::fixtures::link_track(&mut db, release, track)?;
                lyra_db::playlists::add_track(&mut db, playlist, track)?;
            }
            external_ids::upsert(
                &mut db,
                release,
                "musicbrainz",
                "release_id",
                id,
                IdSource::Resolved,
            )?;
        }

        display::reset_playlist_cover_sync_count();
        let merged = deduplicate_releases_by_external_id(
            &mut db,
            library_db_id,
            &DeclaredIds::unique([("musicbrainz", "release_id")]),
            &HashSet::new(),
            None,
            &mut Vec::new(),
        )?;
        assert_eq!(merged, 3);
        assert_eq!(display::playlist_cover_sync_count(), 1);
        Ok(())
    }

    #[test]
    fn a_merged_releases_favorites_ratings_and_tags_move_to_the_winner() -> anyhow::Result<()> {
        use lyra_db::{
            favorites::FavoriteKind,
            ratings::RatingValue,
            test_db::insert_user,
        };
        let mut db = new_test_db()?;
        let alice = insert_user(&mut db, "alice")?;
        let bob = insert_user(&mut db, "bob")?;
        let library_db_id = insert_library(&mut db, "Music", "/music")?;
        let mut candidates = Vec::new();
        for title in ["Release A", "Release B"] {
            let release = insert_release(&mut db, title)?;
            connect(&mut db, library_db_id, release)?;
            external_ids::upsert(
                &mut db,
                release,
                "musicbrainz",
                "release_id",
                "same-release",
                IdSource::Resolved,
            )?;
            candidates.push(release);
        }
        let (first, second) = (candidates[0], candidates[1]);
        let rating = |value| RatingValue::new(value).expect("rating");

        lyra_db::favorites::add(&mut db, alice, first, FavoriteKind::Release, 10)?;
        lyra_db::favorites::add(&mut db, alice, second, FavoriteKind::Release, 5)?;
        lyra_db::favorites::add(&mut db, bob, second, FavoriteKind::Release, 7)?;
        lyra_db::ratings::upsert(&mut db, alice, first, rating(2), 10)?;
        lyra_db::ratings::upsert(&mut db, alice, second, rating(5), 20)?;
        lyra_db::ratings::upsert(&mut db, bob, second, rating(3), 8)?;
        for (user, target, name) in [
            (alice, first, "kept"),
            (alice, second, "kept"),
            (alice, second, "moved"),
            (bob, second, "bob"),
        ] {
            lyra_db::tags::create(&mut db, user, target, name, "blue", 1)?;
        }

        let merged = deduplicate_releases_by_external_id(
            &mut db,
            library_db_id,
            &DeclaredIds::unique([("musicbrainz", "release_id")]),
            &HashSet::new(),
            None,
            &mut Vec::new(),
        )?;
        assert_eq!(merged, 1);
        let [winner] = release_ids_for_library(&db, library_db_id)?[..] else {
            panic!("expected one release");
        };

        let favorited = |db: &DbAny, user| -> anyhow::Result<Option<i64>> {
            Ok(
                lyra_db::favorites::first_favorited_at(db, user, FavoriteKind::Release)?
                    .get(&winner)
                    .copied(),
            )
        };
        assert_eq!(favorited(&db, alice)?, Some(5), "the earlier favorite wins");
        assert_eq!(favorited(&db, bob)?, Some(7));

        let alice_rating = lyra_db::ratings::get(&db, alice, winner)?.expect("alice's rating");
        assert_eq!(
            (alice_rating.value.get(), alice_rating.updated_at_ms),
            (5, 20),
            "the rating changed last wins"
        );
        let bob_rating = lyra_db::ratings::get(&db, bob, winner)?.expect("bob's rating");
        assert_eq!(bob_rating.value.get(), 3);

        let tags = |db: &DbAny, user| -> anyhow::Result<Vec<String>> {
            let mut names: Vec<String> = lyra_db::tags::get_for_target(db, user, winner)?
                .into_iter()
                .map(|tag| tag.tag)
                .collect();
            names.sort();
            Ok(names)
        };
        assert_eq!(tags(&db, alice)?, ["kept", "moved"]);
        assert_eq!(tags(&db, bob)?, ["bob"]);
        Ok(())
    }

    /// Two releases of one library that hold `release_id`s, written in order,
    /// deduplicated with no provider ranked. Returns the winner and the
    /// number merged.
    fn dedup_releases_holding(
        declared: &DeclaredIds,
        winner_ids: &[(&str, &str, IdSource)],
        loser_ids: &[(&str, &str, IdSource)],
    ) -> anyhow::Result<(DbAny, DbId, u32)> {
        let mut db = new_test_db()?;
        let library_db_id = insert_library(&mut db, "Music", "/music")?;
        let mut releases = Vec::new();
        for ids in [winner_ids, loser_ids] {
            let release = insert_release(&mut db, "Release")?;
            connect(&mut db, library_db_id, release)?;
            for &(provider_id, value, source) in ids {
                external_ids::upsert(&mut db, release, provider_id, "release_id", value, source)?;
            }
            releases.push(release);
        }
        let merged = deduplicate_releases_by_external_id(
            &mut db,
            library_db_id,
            declared,
            &HashSet::new(),
            None,
            &mut Vec::new(),
        )?;
        Ok((db, releases[0], merged))
    }

    #[test]
    fn a_manual_id_keeps_releases_apart_from_a_differing_one() -> anyhow::Result<()> {
        let unique = DeclaredIds::unique(
            ["musicbrainz", "provider-a"].map(|provider_id| (provider_id, "release_id")),
        );
        let unloaded = DeclaredIds::unique([("provider-a", "release_id")]);
        let loser_ids = [
            ("musicbrainz", "mbid-2", IdSource::Manual),
            ("provider-a", "shared", IdSource::Resolved),
        ];
        for (declared, winner_source) in [
            (&unique, IdSource::Resolved),
            (&unique, IdSource::Manual),
            (&unloaded, IdSource::Manual),
        ] {
            let winner_ids = [
                ("musicbrainz", "mbid-1", winner_source),
                ("provider-a", "shared", IdSource::Resolved),
            ];
            let (_, _, merged) = dedup_releases_holding(declared, &winner_ids, &loser_ids)?;
            assert_eq!(merged, 0, "{winner_ids:?}");
        }
        Ok(())
    }

    #[test]
    fn a_losing_releases_manual_id_of_a_non_unique_type_overrides_the_winners_resolved_one()
    -> anyhow::Result<()> {
        let declared = DeclaredIds::unique([("provider-a", "release_id")])
            .and_non_unique([("musicbrainz", "release_id")]);
        let (db, winner, merged) = dedup_releases_holding(
            &declared,
            &[
                ("musicbrainz", "mbid-1", IdSource::Resolved),
                ("provider-a", "shared", IdSource::Resolved),
            ],
            &[
                ("musicbrainz", "mbid-2", IdSource::Manual),
                ("provider-a", "shared", IdSource::Resolved),
            ],
        )?;
        assert_eq!(merged, 1);
        let id =
            external_ids::get(&db, winner, "musicbrainz", "release_id")?.expect("musicbrainz id");
        assert_eq!(
            (id.id_value.as_str(), id.source, id.resolved_value()),
            ("mbid-2", IdSource::Manual, Some("mbid-1"))
        );
        Ok(())
    }

    #[test]
    fn merging_releases_moves_the_losers_chains_to_the_winner() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let library_db_id = insert_library(&mut db, "Music", "/music")?;
        let mut chains = Vec::new();
        for title in ["Urn", "Urn (Disc 2)"] {
            let release = insert_release(&mut db, title)?;
            connect(&mut db, library_db_id, release)?;
            let mut chain = Vec::new();
            for part in ["Part I", "Part II"] {
                let track = insert_track(&mut db, &format!("{title} {part}"))?;
                lyra_db::fixtures::link_track(&mut db, release, track)?;
                chain.push(track);
            }
            lyra_db::chains::replace_for_release(&mut db, release, std::slice::from_ref(&chain))??;
            external_ids::upsert(
                &mut db,
                release,
                "musicbrainz",
                "release_id",
                "same-release",
                IdSource::Resolved,
            )?;
            chains.push((release, chain));
        }

        let unique_pairs = DeclaredIds::unique([("musicbrainz", "release_id")]);
        assert_eq!(
            deduplicate_releases_by_external_id(
                &mut db,
                library_db_id,
                &unique_pairs,
                &HashSet::new(),
                None,
                &mut Vec::new(),
            )?,
            1
        );

        let releases = release_ids_for_library(&db, library_db_id)?;
        assert_eq!(releases.len(), 1);
        let mut stored = lyra_db::chains::get_for_release(&db, releases[0])?
            .into_iter()
            .map(|chain| chain.track_db_ids)
            .collect::<Vec<_>>();
        stored.sort();
        let mut expected = chains
            .iter()
            .map(|(_, chain)| chain.clone())
            .collect::<Vec<_>>();
        expected.sort();
        assert_eq!(
            stored, expected,
            "both chains, members in order, on the winner"
        );
        assert_eq!(
            lyra_db::graph::neighbor_ids(&db, "chains", "Chain")?.len(),
            2,
            "no chain node is left behind"
        );
        Ok(())
    }

    #[test]
    fn deduplicate_releases_by_external_id_does_not_merge_across_libraries() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let library_a = insert_library(&mut db, "A", "/a")?;
        let library_b = insert_library(&mut db, "B", "/b")?;
        let release_a = insert_release(&mut db, "Release A")?;
        let release_b = insert_release(&mut db, "Release B")?;

        connect(&mut db, library_a, release_a)?;
        connect(&mut db, library_b, release_b)?;

        external_ids::upsert(
            &mut db,
            release_a,
            "musicbrainz",
            "release_id",
            "shared-release",
            IdSource::Resolved,
        )?;
        external_ids::upsert(
            &mut db,
            release_b,
            "musicbrainz",
            "release_id",
            "shared-release",
            IdSource::Resolved,
        )?;

        let unique_pairs = DeclaredIds::unique([("musicbrainz", "release_id")]);
        assert_eq!(
            deduplicate_releases_by_external_id(
                &mut db,
                library_a,
                &unique_pairs,
                &HashSet::new(),
                None,
                &mut Vec::new(),
            )?,
            0
        );
        assert_eq!(
            deduplicate_releases_by_external_id(
                &mut db,
                library_b,
                &unique_pairs,
                &HashSet::new(),
                None,
                &mut Vec::new(),
            )?,
            0
        );

        assert_eq!(release_ids_for_library(&db, library_a)?.len(), 1);
        assert_eq!(release_ids_for_library(&db, library_b)?.len(), 1);

        Ok(())
    }

    #[test]
    fn deduplicate_releases_skips_a_pair_in_different_sets_of_libraries() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let library_a = insert_library(&mut db, "A", "/a")?;
        let library_b = insert_library(&mut db, "B", "/b")?;
        let in_both = insert_release(&mut db, "In Both")?;
        let in_one = insert_release(&mut db, "In One")?;
        connect(&mut db, library_a, in_both)?;
        connect(&mut db, library_b, in_both)?;
        connect(&mut db, library_a, in_one)?;
        for release in [in_both, in_one] {
            external_ids::upsert(
                &mut db,
                release,
                "provider",
                "release_id",
                "shared-release",
                IdSource::Resolved,
            )?;
        }

        for library in [library_a, library_b] {
            assert_eq!(
                deduplicate_releases_by_external_id(
                    &mut db,
                    library,
                    &DeclaredIds::unique([("provider", "release_id")]),
                    &HashSet::new(),
                    None,
                    &mut Vec::new(),
                )?,
                0
            );
        }

        assert_eq!(release_ids_for_library(&db, library_a)?.len(), 2);
        assert_eq!(release_ids_for_library(&db, library_b)?.len(), 1);
        Ok(())
    }

    #[test]
    fn releases_of_one_library_set_merge_past_a_release_in_more_libraries() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let library_x = insert_library(&mut db, "X", "/x")?;
        let library_y = insert_library(&mut db, "Y", "/y")?;
        let in_both = insert_release(&mut db, "In Both")?;
        let first = insert_release(&mut db, "First")?;
        let second = insert_release(&mut db, "Second")?;
        connect(&mut db, library_x, in_both)?;
        connect(&mut db, library_y, in_both)?;
        connect(&mut db, library_x, first)?;
        connect(&mut db, library_x, second)?;
        // The most tracks win, so one component of all three would pick this release.
        for title in ["One", "Two"] {
            let track = insert_track(&mut db, title)?;
            releases::link_track(&mut db, in_both, track)?;
        }
        for release in [in_both, first, second] {
            external_ids::upsert(
                &mut db,
                release,
                "provider",
                "release_id",
                "shared-release",
                IdSource::Resolved,
            )?;
        }
        let unique = DeclaredIds::unique([("provider", "release_id")]);
        assert_eq!(
            crate::services::metadata::folding::select_release_merge_winner(
                &db,
                &[in_both, first, second]
            )?,
            in_both
        );

        assert_eq!(
            deduplicate_releases_by_external_id(
                &mut db,
                library_x,
                &unique,
                &HashSet::new(),
                None,
                &mut Vec::new(),
            )?,
            1
        );
        assert_eq!(
            deduplicate_releases_by_external_id(
                &mut db,
                library_y,
                &unique,
                &HashSet::new(),
                None,
                &mut Vec::new(),
            )?,
            0
        );

        assert_eq!(release_ids_for_library(&db, library_x)?.len(), 2);
        assert_eq!(release_ids_for_library(&db, library_y)?, [in_both]);
        Ok(())
    }

    #[test]
    fn a_new_release_holding_a_kept_id_links_to_its_holder() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let library = insert_library(&mut db, "Music", "/music")?;
        let holder = insert_release(&mut db, "Holder")?;
        let merged = insert_release(&mut db, "Merged")?;
        let newcomer = insert_release(&mut db, "Newcomer")?;
        for (release, value) in [(holder, "a"), (merged, "b"), (newcomer, "b")] {
            connect(&mut db, library, release)?;
            external_ids::upsert(
                &mut db,
                release,
                "provider",
                "release_id",
                value,
                IdSource::Resolved,
            )?;
        }
        db.transaction_mut(|t| merge_release_into(t, holder, merged, &mut Default::default()))?;

        assert_eq!(
            deduplicate_releases_by_external_id(
                &mut db,
                library,
                &DeclaredIds::unique([("provider", "release_id")]),
                &HashSet::new(),
                None,
                &mut Vec::new(),
            )?,
            1
        );

        assert_eq!(release_ids_for_library(&db, library)?.len(), 1);
        Ok(())
    }

    #[test]
    fn deduplicate_releases_folds_tracks_sharing_a_unique_id() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let library_db_id = insert_library(&mut db, "Music", "/music")?;
        let release_a = insert_release(&mut db, "Full Release")?;
        let release_b = insert_release(&mut db, "Bonus Disc")?;
        let track_a1 = insert_track(&mut db, "Track 1")?;
        let track_a2 = insert_track(&mut db, "Track 2")?;
        let track_b1 = insert_track(&mut db, "Track 2 copy")?;

        connect(&mut db, library_db_id, release_a)?;
        connect(&mut db, library_db_id, release_b)?;
        lyra_db::fixtures::link_track(&mut db, release_a, track_a1)?;
        lyra_db::fixtures::link_track(&mut db, release_a, track_a2)?;
        lyra_db::fixtures::link_track(&mut db, release_b, track_b1)?;

        for release in [release_a, release_b] {
            external_ids::upsert(
                &mut db,
                release,
                "musicbrainz",
                "release_id",
                "same-release",
                IdSource::Resolved,
            )?;
        }

        external_ids::upsert(
            &mut db,
            track_a1,
            "musicbrainz",
            "recording_id",
            "rec-1",
            IdSource::Resolved,
        )?;
        external_ids::upsert(
            &mut db,
            track_a2,
            "musicbrainz",
            "recording_id",
            "rec-2",
            IdSource::Resolved,
        )?;
        external_ids::upsert(
            &mut db,
            track_b1,
            "musicbrainz",
            "recording_id",
            "rec-2",
            IdSource::Resolved,
        )?;

        let release_pairs = DeclaredIds::unique([("musicbrainz", "release_id")]);
        let track_pairs = HashSet::from([("musicbrainz".to_string(), "recording_id".to_string())]);
        let merged = deduplicate_releases_by_external_id(
            &mut db,
            library_db_id,
            &release_pairs,
            &track_pairs,
            None,
            &mut Vec::new(),
        )?;
        assert_eq!(merged, 1);
        assert_eq!(release_ids_for_library(&db, library_db_id)?, [release_a]);
        let tracks: HashSet<DbId> = lyra_db::tracks::get_direct(&db, release_a)?
            .into_iter()
            .filter_map(|track| track.db_id.map(DbId::from))
            .collect();
        assert_eq!(tracks, HashSet::from([track_a1, track_a2]));

        Ok(())
    }

    #[test]
    fn deduplicate_releases_merges_when_tracks_have_no_overlapping_unique_ids() -> anyhow::Result<()>
    {
        let mut db = new_test_db()?;
        let library_db_id = insert_library(&mut db, "Music", "/music")?;
        let release_a = insert_release(&mut db, "Release A")?;
        let release_b = insert_release(&mut db, "Release B")?;
        let track_a = insert_track(&mut db, "Track A")?;
        let track_b = insert_track(&mut db, "Track B")?;

        connect(&mut db, library_db_id, release_a)?;
        connect(&mut db, library_db_id, release_b)?;
        lyra_db::fixtures::link_track(&mut db, release_a, track_a)?;
        lyra_db::fixtures::link_track(&mut db, release_b, track_b)?;

        for release in [release_a, release_b] {
            external_ids::upsert(
                &mut db,
                release,
                "musicbrainz",
                "release_id",
                "same-release",
                IdSource::Resolved,
            )?;
        }

        external_ids::upsert(
            &mut db,
            track_a,
            "musicbrainz",
            "recording_id",
            "rec-1",
            IdSource::Resolved,
        )?;
        external_ids::upsert(
            &mut db,
            track_b,
            "musicbrainz",
            "recording_id",
            "rec-2",
            IdSource::Resolved,
        )?;

        let release_pairs = DeclaredIds::unique([("musicbrainz", "release_id")]);
        let track_pairs = HashSet::from([("musicbrainz".to_string(), "recording_id".to_string())]);
        let merged = deduplicate_releases_by_external_id(
            &mut db,
            library_db_id,
            &release_pairs,
            &track_pairs,
            None,
            &mut Vec::new(),
        )?;
        assert_eq!(merged, 1);
        assert_eq!(release_ids_for_library(&db, library_db_id)?.len(), 1);

        Ok(())
    }

    /// Both orders in which the two linking providers' groups can run.
    const LINK_ORDERS: [(&str, &str); 2] =
        [("provider-a", "provider-b"), ("provider-b", "provider-a")];

    /// Three releases in one library, the middle one sharing a release ID from
    /// each linking provider with one neighbour, plus the release IDs
    /// `other_ids` lists by index; each release gets a track per recording ID.
    /// MusicBrainz ranks above `provider-a`, which ranks above `provider-b`.
    fn insert_bridged_releases(
        db: &mut impl DbAccessMut,
        library_db_id: DbId,
        (first, second): (&str, &str),
        recordings: [&[&str]; 3],
        other_ids: &[(usize, &str, &str)],
    ) -> anyhow::Result<Vec<DbId>> {
        for (position, provider_id) in ["musicbrainz", "provider-a", "provider-b"]
            .into_iter()
            .enumerate()
        {
            lyra_db::providers::upsert(
                db,
                &lyra_db::ProviderConfig {
                    db_id: None,
                    provider_id: provider_id.to_string(),
                    position: position as u32,
                    enabled: true,
                },
            )?;
        }
        let mut releases = Vec::new();
        for (title, recordings) in ["Left", "Bridge", "Right"].into_iter().zip(recordings) {
            let release = insert_release(db, title)?;
            connect(db, library_db_id, release)?;
            for &recording in recordings {
                let track = insert_track(db, recording)?;
                lyra_db::fixtures::link_track(db, release, track)?;
                external_ids::upsert(
                    db,
                    track,
                    "musicbrainz",
                    "recording_id",
                    recording,
                    IdSource::Resolved,
                )?;
            }
            releases.push(release);
        }
        let links = [
            (0, first, "left"),
            (1, first, "left"),
            (1, second, "right"),
            (2, second, "right"),
        ];
        for &(index, provider_id, id_value) in links.iter().chain(other_ids) {
            external_ids::upsert(
                db,
                releases[index],
                provider_id,
                "release_id",
                id_value,
                IdSource::Resolved,
            )?;
        }
        Ok(releases)
    }

    fn deduplicate_bridged_releases(
        db: &mut impl DbAccessMut,
        library_db_id: DbId,
    ) -> anyhow::Result<u32> {
        let release_pairs = DeclaredIds::unique(
            ["musicbrainz", "provider-a", "provider-b"]
                .map(|provider_id| (provider_id, "release_id")),
        );
        let track_pairs = HashSet::from([("musicbrainz".to_string(), "recording_id".to_string())]);
        deduplicate_releases_by_external_id(
            db,
            library_db_id,
            &release_pairs,
            &track_pairs,
            None,
            &mut Vec::new(),
        )
    }

    #[test]
    fn deduplicate_releases_merges_a_release_sharing_ids_with_two_others() -> anyhow::Result<()> {
        // The bridging release is merged away by whichever of its groups runs first.
        for order in LINK_ORDERS {
            let mut db = new_test_db()?;
            let library_db_id = insert_library(&mut db, "Music", "/music")?;
            insert_bridged_releases(
                &mut db,
                library_db_id,
                order,
                [&["r1"], &["r2"], &["r3"]],
                &[],
            )?;

            let merged = deduplicate_bridged_releases(&mut db, library_db_id)?;
            assert_eq!(merged, 2, "{order:?}");
            assert_eq!(release_ids_for_library(&db, library_db_id)?.len(), 1);
        }
        Ok(())
    }

    #[test]
    fn deduplicate_releases_folds_a_track_a_winner_absorbed_into_its_return() -> anyhow::Result<()>
    {
        for order in LINK_ORDERS {
            let mut db = new_test_db()?;
            let library_db_id = insert_library(&mut db, "Music", "/music")?;
            // The left release wins ties; the bridge's recording returns on the right one.
            let releases = insert_bridged_releases(
                &mut db,
                library_db_id,
                order,
                [&["r1"], &["r2"], &["r2"]],
                &[],
            )?;

            let merged = deduplicate_bridged_releases(&mut db, library_db_id)?;
            assert_eq!(merged, 2, "{order:?}");
            assert_eq!(release_ids_for_library(&db, library_db_id)?, [releases[0]]);
            assert_eq!(lyra_db::tracks::get_direct(&db, releases[0])?.len(), 2);
        }
        Ok(())
    }

    #[test]
    fn deduplicate_releases_merges_into_the_one_ranked_first_across_all_of_them()
    -> anyhow::Result<()> {
        // Merging the first pair alone would lift its winner above the right
        // release, which has the most tracks of all three.
        for order in LINK_ORDERS {
            let mut db = new_test_db()?;
            let library_db_id = insert_library(&mut db, "Music", "/music")?;
            let releases = insert_bridged_releases(
                &mut db,
                library_db_id,
                order,
                [&["l1", "l2"], &["b1", "b2"], &["r1", "r2", "r3"]],
                &[],
            )?;

            assert_eq!(deduplicate_bridged_releases(&mut db, library_db_id)?, 2);
            assert_eq!(
                release_ids_for_library(&db, library_db_id)?,
                [releases[2]],
                "{order:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn deduplicate_releases_keeps_releases_with_other_musicbrainz_ids_apart() -> anyhow::Result<()>
    {
        for order in LINK_ORDERS {
            let mut db = new_test_db()?;
            let library_db_id = insert_library(&mut db, "Music", "/music")?;
            insert_bridged_releases(
                &mut db,
                library_db_id,
                order,
                [&["r1"], &["r2"], &["r3"]],
                &[
                    (0, "musicbrainz", "one"),
                    (1, "musicbrainz", "two"),
                    (2, "musicbrainz", "three"),
                ],
            )?;

            assert_eq!(deduplicate_bridged_releases(&mut db, library_db_id)?, 0);
            assert_eq!(release_ids_for_library(&db, library_db_id)?.len(), 3);
        }
        Ok(())
    }

    #[test]
    fn deduplicate_releases_does_not_merge_a_chain_across_a_conflict() -> anyhow::Result<()> {
        // The bridge may join either end, but never both ends together.
        for order in LINK_ORDERS {
            let mut db = new_test_db()?;
            let library_db_id = insert_library(&mut db, "Music", "/music")?;
            let releases = insert_bridged_releases(
                &mut db,
                library_db_id,
                order,
                [&["l1", "l2"], &["b1"], &["r1", "r2"]],
                &[(0, "musicbrainz", "one"), (2, "musicbrainz", "two")],
            )?;

            assert_eq!(
                deduplicate_bridged_releases(&mut db, library_db_id)?,
                1,
                "{order:?}"
            );
            let mut remaining = release_ids_for_library(&db, library_db_id)?;
            remaining.sort();
            assert_eq!(remaining, [releases[0], releases[2]], "{order:?}");
        }
        Ok(())
    }

    #[test]
    fn deduplicate_releases_keeps_apart_a_lower_ranked_conflicting_id() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let library_db_id = insert_library(&mut db, "Music", "/music")?;
        // The left pair shares the top provider's ID, but provider-a, ranked lower, matched each
        // to its own album: a merge can't be undone, so the conflict keeps them apart.
        let releases = insert_bridged_releases(
            &mut db,
            library_db_id,
            ("musicbrainz", "provider-b"),
            [&["r1"], &["r2"], &["r3"]],
            &[(0, "provider-a", "one"), (1, "provider-a", "two")],
        )?;

        assert_eq!(deduplicate_bridged_releases(&mut db, library_db_id)?, 1);
        let remaining = release_ids_for_library(&db, library_db_id)?;
        assert_eq!(remaining.len(), 2);
        assert!(
            remaining.contains(&releases[0]),
            "the left release stays apart"
        );
        Ok(())
    }

    #[test]
    fn a_scoped_dedup_merges_releases_that_conflict_only_with_a_third() -> anyhow::Result<()> {
        // The out-of-scope MusicBrainz IDs keep the odd release apart without
        // linking the other two. It takes every place, so it is first in its
        // group in one of them.
        for odd in 0..3 {
            let mut db = new_test_db()?;
            let library_db_id = insert_library(&mut db, "Music", "/music")?;
            for (position, provider_id) in ["musicbrainz", "provider"].into_iter().enumerate() {
                lyra_db::providers::upsert(
                    &mut db,
                    &lyra_db::ProviderConfig {
                        db_id: None,
                        provider_id: provider_id.to_string(),
                        position: position as u32,
                        enabled: true,
                    },
                )?;
            }
            let mut releases = Vec::new();
            for index in 0..3 {
                let release = insert_release(&mut db, "Release")?;
                connect(&mut db, library_db_id, release)?;
                let musicbrainz_id = if index == odd { "one" } else { "two" };
                for (provider_id, id_value) in
                    [("provider", "shared"), ("musicbrainz", musicbrainz_id)]
                {
                    external_ids::upsert(
                        &mut db,
                        release,
                        provider_id,
                        "release_id",
                        id_value,
                        IdSource::Resolved,
                    )?;
                }
                releases.push(release);
            }
            let release_pairs = DeclaredIds::unique(
                ["musicbrainz", "provider"].map(|provider_id| (provider_id, "release_id")),
            );
            let scope = HashSet::from(["provider".to_string()]);

            let merged = deduplicate_releases_by_external_id(
                &mut db,
                library_db_id,
                &release_pairs,
                &HashSet::new(),
                Some(&scope),
                &mut Vec::new(),
            )?;

            assert_eq!(merged, 1, "{odd}");
            let remaining = release_ids_for_library(&db, library_db_id)?;
            assert_eq!(remaining.len(), 2, "{odd}");
            assert!(remaining.contains(&releases[odd]), "{odd}");
        }
        Ok(())
    }

    /// A release of `library` holding, on each disc `discs` names, tracks titled as it says, each
    /// with a file source of its own. Returns the release and its tracks, in order.
    fn numbered_release(
        db: &mut impl DbAccessMut,
        library: DbId,
        title: &str,
        discs: &[(u32, &[&str])],
    ) -> anyhow::Result<(DbId, Vec<DbId>)> {
        let release = insert_release(db, title)?;
        connect(db, library, release)?;
        let mut held = Vec::new();
        for &(disc, titles) in discs {
            for (number, track_title) in (1..).zip(titles) {
                let track = insert_track(db, track_title)?;
                let mut stored = tracks::get_by_id(&*db, track)?.expect("track");
                stored.disc = Some(disc);
                stored.track = Some(number);
                stored.duration_ms = Some(180_000 + track_title.len() as u64 * 7_000);
                tracks::update(db, &stored)?;
                lyra_db::fixtures::link_track(db, release, track)?;
                let name = format!("{title}-{}/{disc}-{number}.flac", release.0);
                let entry = lyra_db::fixtures::insert_file_entry(db, library, &name)?;
                lyra_db::fixtures::insert_track_source(db, track, entry, &name)?;
                held.push(track);
            }
        }
        Ok((release, held))
    }

    fn set_release_id(db: &mut impl DbAccessMut, release: DbId, value: &str) -> anyhow::Result<()> {
        external_ids::upsert(
            db,
            release,
            "provider",
            "release_id",
            value,
            IdSource::Resolved,
        )?;
        Ok(())
    }

    fn set_barcode(db: &mut impl DbAccessMut, release: DbId, barcode: &str) -> anyhow::Result<()> {
        let mut stored = releases::get_by_id(&*db, release)?.expect("release");
        stored.barcode = Some(barcode.to_string());
        releases::update(db, &stored)
    }

    fn dedup(db: &mut impl DbAccessMut, library: DbId) -> anyhow::Result<u32> {
        deduplicate_releases_by_external_id(
            db,
            library,
            &DeclaredIds::unique([("provider", "release_id")]),
            &HashSet::new(),
            None,
            &mut Vec::new(),
        )
    }

    /// A library's releases in scan chunks, and the providers' IDs each chunk's refreshes bring.
    struct ScannedLibrary {
        db: DbAny,
        library: DbId,
        chunks: Vec<Vec<DbId>>,
        refreshes: Vec<Vec<(DbId, &'static str, String)>>,
        public_ids: std::collections::HashMap<String, DbId>,
    }

    /// The library of `seed`; building it again gives every node the same `DbId`.
    fn scanned_library(seed: u64) -> anyhow::Result<ScannedLibrary> {
        use rand::{
            RngExt,
            SeedableRng,
            seq::IndexedRandom,
        };
        const BARCODES: [&str; 7] = [
            "602455505934",
            "0602455505934",
            "00602455505934",
            "602 455-505934",
            "4547366000001",
            "4547366000002",
            "no barcode",
        ];
        const TRACKLISTS: [&[(u32, &[&str])]; 6] = [
            &[(1, &["One", "Two"])],
            &[(1, &["One", "Two", "Three"])],
            &[(2, &["One", "Two"])],
            &[(1, &["One", "Two"]), (2, &["\u{591c}", "\u{c9}t\u{e9}"])],
            &[(1, &["\u{591c}", "\u{c9}t\u{e9}"])],
            &[(1, &["Live", "Encore"])],
        ];
        let mut random = rand::rngs::StdRng::seed_from_u64(seed);
        let mut db = new_test_db()?;
        let library = insert_library(&mut db, "Music", "/music")?;
        let mut held = Vec::new();
        let mut public_ids = std::collections::HashMap::new();
        for _ in 0..random.random_range(2..16) {
            let tracklist = TRACKLISTS.choose(&mut random).expect("a tracklist");
            let title = ["Album", "Caf\u{e9}", "Greatest Hits"]
                .choose(&mut random)
                .expect("a title");
            let (release, _) = numbered_release(&mut db, library, title, tracklist)?;
            let mut stored = releases::get_by_id(&db, release)?.expect("release");
            stored.created_at_ms = random
                .random_bool(0.8)
                .then(|| 1_000 + random.random_range(0..3));
            stored.barcode = random.random_bool(0.7).then(|| {
                let barcode = BARCODES.choose(&mut random).expect("a barcode");
                barcode.to_string()
            });
            releases::update(&mut db, &stored)?;
            public_ids.insert(stored.id, release);
            held.push(release);
        }
        if random.random_bool(0.3) {
            lyra_db::dismissals::dismiss(&mut db, &[held[0], held[1]], 1)?;
        }
        let chunks: Vec<Vec<DbId>> = held
            .iter()
            .copied()
            .filter(|_| random.random_bool(0.9))
            .collect::<Vec<_>>()
            .chunks(2)
            .map(<[DbId]>::to_vec)
            .collect();
        let refreshed = [0.0, 0.3, 1.0]
            .choose(&mut random)
            .copied()
            .expect("a share of chunks");
        let refreshes = chunks
            .iter()
            .map(|chunk| {
                chunk
                    .iter()
                    .flat_map(|&release| {
                        let id = format!("id-{}", random.random_range(0..4));
                        let provider = ["provider", "other"].choose(&mut random);
                        let refreshed = random.random_bool(refreshed);
                        provider
                            .filter(|_| refreshed)
                            .map(|&provider| (release, provider, id))
                    })
                    .collect()
            })
            .collect();
        Ok(ScannedLibrary {
            db,
            library,
            chunks,
            refreshes,
            public_ids,
        })
    }

    /// Runs the chunks' passes where `due` says so, given whether a chunk was refreshed and holds
    /// a barcode, and one after them when `due` is asked with `None`. Returns how many passes ran,
    /// and what they merged, in order, with what the library holds after.
    fn deduplicate_scan(
        ScannedLibrary {
            mut db,
            library,
            chunks,
            refreshes,
            public_ids,
        }: ScannedLibrary,
        mut due: impl FnMut(Option<(bool, bool)>, Option<DedupPass>) -> bool,
    ) -> anyhow::Result<(usize, Vec<String>)> {
        let declared = DeclaredIds::unique([("provider", "release_id"), ("other", "release_id")]);
        let mut merges = Vec::new();
        let mut passes = 0;
        let mut last = None;
        let steps = chunks.iter().zip(refreshes).map(Some).chain([None]);
        for step in steps {
            let mut scope = HashSet::new();
            let mut holds_barcode = false;
            let mut refreshed = false;
            if let Some((chunk, refreshes)) = &step {
                for (release, provider, value) in refreshes {
                    if releases::get_by_id(&db, *release)?.is_some() {
                        let resolved = IdSource::Resolved;
                        external_ids::upsert(
                            &mut db,
                            *release,
                            provider,
                            "release_id",
                            value,
                            resolved,
                        )?;
                        scope.insert(provider.to_string());
                    }
                }
                refreshed = !scope.is_empty();
                for &release in *chunk {
                    holds_barcode |= releases::get_by_id(&db, release)?
                        .is_some_and(|release| release.barcode.is_some());
                }
            }
            if !due(step.map(|_| (refreshed, holds_barcode)), last.take()) {
                continue;
            }
            passes += 1;
            let merged = deduplicate_releases_by_external_id(
                &mut db,
                library,
                &declared,
                &HashSet::new(),
                Some(&scope),
                &mut merges,
            )?;
            last = Some(DedupPass {
                merged: merged > 0,
                settled: merged == 0,
            });
        }

        // The releases' merges alone: the tracks' follow from them.
        let mut outcome: Vec<String> = merges
            .iter()
            .map(|merge| format!("{merge:?}"))
            .filter(|merge| public_ids.keys().any(|id| merge.contains(id)))
            .map(|merge| {
                public_ids.iter().fold(merge, |merge, (id, release)| {
                    merge.replace(id, &release.0.to_string())
                })
            })
            .collect();
        for release in releases::get_direct(&db, library)? {
            let id: DbId = release.db_id.clone().expect("release").into();
            let ids: Vec<_> = external_ids::get_for_entity(&db, id)?
                .into_iter()
                .map(|id| (id.provider_id, id.id_value))
                .collect();
            let mut held = Vec::new();
            for track in tracks::get_direct(&db, id)? {
                let track_id: DbId = track.db_id.expect("track").into();
                let sources = source_count(&db, track_id)?;
                held.push((track_id, track.disc, track.track, sources));
            }
            outcome.push(format!(
                "{id:?} {} {:?} {ids:?} {held:?}",
                release.release_title, release.barcode
            ));
        }
        Ok((passes, outcome))
    }

    #[test]
    fn a_scan_merges_what_a_pass_for_each_chunk_does() -> anyhow::Result<()> {
        let (mut every, mut few, mut merging) = (0, 0, 0);
        for seed in 0..400 {
            let (passes, expected) = deduplicate_scan(scanned_library(seed)?, |chunk, _| {
                chunk.is_some_and(|(refreshed, holds_barcode)| refreshed || holds_barcode)
            })?;
            every += passes;
            merging += usize::from(expected.iter().any(|line| line.starts_with("Merge")));

            let mut dedup = ScanDedup::default();
            let (passes, outcome) = deduplicate_scan(scanned_library(seed)?, |chunk, last| {
                if let Some(last) = last {
                    dedup.ran(last);
                }
                match chunk {
                    Some((refreshed, holds_barcode)) => dedup.due(refreshed, holds_barcode),
                    None => dedup.owed(),
                }
            })?;
            few += passes;
            assert_eq!(outcome, expected, "seed {seed}");
        }
        assert!(merging > 100, "{merging} of the libraries merged releases");
        assert!(few < every, "{few} passes rather than {every}");
        Ok(())
    }

    #[test]
    fn chunks_holding_barcodes_share_a_pass() {
        let mut dedup = ScanDedup::default();
        let mut passes = 0;
        for _ in 0..1_000 {
            if dedup.due(false, true) {
                passes += 1;
                dedup.ran(DedupPass {
                    merged: false,
                    settled: true,
                });
            }
        }
        assert_eq!(passes, 1);
        assert!(dedup.owed(), "for what others changed beside the scan");

        dedup.ran(DedupPass {
            merged: true,
            settled: false,
        });
        assert!(!dedup.owed());
        assert!(
            dedup.due(false, true),
            "a pass that merged can lead to more"
        );
        assert!(!dedup.due(false, false), "not a chunk with nothing to link");
        assert!(dedup.due(true, false), "a refresh can");
    }

    fn source_count(db: &impl DbAccess, track: DbId) -> anyhow::Result<usize> {
        Ok(lyra_db::graph::neighbor_ids(db, track, "TrackSource")?.len())
    }

    const REGULAR: [&str; 11] = [
        "Opening", "Second", "Third", "Fourth", "Fifth", "Sixth", "Seventh", "Eighth", "Ninth",
        "Tenth", "Closing",
    ];
    const BONUS: [&str; 2] = ["Bonus Song", "Hidden Song"];

    #[test]
    fn a_separately_ripped_bonus_disc_folds_into_the_disc_it_repeats() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let library = insert_library(&mut db, "Music", "/music")?;
        let (album, album_tracks) =
            numbered_release(&mut db, library, "Album", &[(1, &REGULAR), (2, &BONUS)])?;
        let (bonus, _) = numbered_release(&mut db, library, "Album Bonus", &[(1, &BONUS)])?;
        set_release_id(&mut db, album, "same-release")?;
        set_release_id(&mut db, bonus, "same-release")?;

        assert_eq!(dedup(&mut db, library)?, 1);

        assert_eq!(release_ids_for_library(&db, library)?, [album]);
        assert_eq!(tracks::get_direct(&db, album)?.len(), 13);
        for &track in &album_tracks[..11] {
            assert_eq!(source_count(&db, track)?, 1);
        }
        for &track in &album_tracks[11..] {
            assert_eq!(source_count(&db, track)?, 2);
        }
        Ok(())
    }

    #[test]
    fn releases_sharing_an_id_stay_apart_when_a_track_differs() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let library = insert_library(&mut db, "Music", "/music")?;
        let (album, _) = numbered_release(&mut db, library, "Album", &[(1, &["Song", "Other"])])?;
        let (instrumental, _) = numbered_release(
            &mut db,
            library,
            "Album",
            &[(1, &["Song (Instrumental)", "Other (Instrumental)"])],
        )?;
        set_release_id(&mut db, album, "same-release")?;
        set_release_id(&mut db, instrumental, "same-release")?;

        assert_eq!(dedup(&mut db, library)?, 0);
        assert_eq!(release_ids_for_library(&db, library)?.len(), 2);
        Ok(())
    }

    #[test]
    fn copies_sharing_a_barcode_fold_only_with_one_tracklist() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let library = insert_library(&mut db, "Music", "/music")?;
        let (flac, flac_tracks) =
            numbered_release(&mut db, library, "Album", &[(1, &["One", "Two"])])?;
        let (copy, _) = numbered_release(&mut db, library, "Album", &[(1, &["One", "Two"])])?;
        let (longer, _) =
            numbered_release(&mut db, library, "Album", &[(1, &["One", "Two", "Three"])])?;
        for release in [flac, copy] {
            set_barcode(&mut db, release, "0 12345 67890 5")?;
        }
        set_barcode(&mut db, longer, "012345678905")?;

        assert_eq!(dedup(&mut db, library)?, 1);

        let remaining = release_ids_for_library(&db, library)?;
        assert_eq!(remaining.len(), 2);
        assert!(remaining.contains(&longer));
        let kept = remaining
            .into_iter()
            .find(|&id| id != longer)
            .expect("kept");
        assert_eq!(tracks::get_direct(&db, kept)?.len(), 2);
        let kept_tracks: Vec<DbId> = tracks::get_direct(&db, kept)?
            .into_iter()
            .filter_map(|track| track.db_id.map(Into::into))
            .collect();
        for track in kept_tracks {
            assert_eq!(source_count(&db, track)?, 2);
        }
        let _ = flac_tracks;
        Ok(())
    }

    #[test]
    fn differing_barcodes_keep_releases_sharing_an_id_apart() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let library = insert_library(&mut db, "Music", "/music")?;
        let (first, _) = numbered_release(&mut db, library, "Album", &[(1, &["One"])])?;
        let (second, _) = numbered_release(&mut db, library, "Album", &[(1, &["One"])])?;
        set_release_id(&mut db, first, "same-release")?;
        set_release_id(&mut db, second, "same-release")?;
        set_barcode(&mut db, first, "012345678905")?;
        set_barcode(&mut db, second, "098765432109")?;

        assert_eq!(dedup(&mut db, library)?, 0);
        Ok(())
    }

    #[test]
    fn a_release_another_barcode_keeps_from_the_winner_still_pairs_with_the_rest()
    -> anyhow::Result<()> {
        // Each order, so the album is first in its group in one of them.
        for album_first in [true, false] {
            let mut db = new_test_db()?;
            let library = insert_library(&mut db, "Music", "/music")?;
            let album_tracks: &[&str] = &["One", "Two", "Three"];
            let mut insert = |tracks: &[&str]| -> anyhow::Result<DbId> {
                Ok(numbered_release(&mut db, library, "Album", &[(1, tracks)])?.0)
            };
            let (album, copy, barcoded) = if album_first {
                let album = insert(album_tracks)?;
                (
                    album,
                    insert(&["One", "Other"])?,
                    insert(&["One", "Other"])?,
                )
            } else {
                let barcoded = insert(&["One", "Other"])?;
                let copy = insert(&["One", "Other"])?;
                (insert(album_tracks)?, copy, barcoded)
            };
            for release in [album, copy, barcoded] {
                set_release_id(&mut db, release, "same-release")?;
            }
            set_barcode(&mut db, album, "012345678905")?;
            set_barcode(&mut db, barcoded, "098765432109")?;

            assert_eq!(dedup(&mut db, library)?, 1, "{album_first}");
            let remaining = release_ids_for_library(&db, library)?;
            assert_eq!(remaining.len(), 2, "{album_first}");
            assert!(remaining.contains(&album), "{album_first}");
        }
        Ok(())
    }

    #[test]
    fn a_dismissed_pair_stays_apart() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let library = insert_library(&mut db, "Music", "/music")?;
        let (first, _) = numbered_release(&mut db, library, "Album", &[(1, &["One"])])?;
        let (second, _) = numbered_release(&mut db, library, "Album", &[(1, &["One"])])?;
        set_release_id(&mut db, first, "same-release")?;
        set_release_id(&mut db, second, "same-release")?;
        lyra_db::dismissals::dismiss(&mut db, &[first, second], 1)?;

        assert_eq!(dedup(&mut db, library)?, 0);

        lyra_db::dismissals::restore(&mut db, &[first, second])?;
        assert_eq!(dedup(&mut db, library)?, 1);
        Ok(())
    }

    fn set_id(
        db: &mut impl DbAccessMut,
        release: DbId,
        id_type: &str,
        value: &str,
    ) -> anyhow::Result<()> {
        external_ids::upsert(db, release, "provider", id_type, value, IdSource::Resolved)?;
        Ok(())
    }

    fn dedup_both_types(db: &mut impl DbAccessMut, library: DbId) -> anyhow::Result<u32> {
        deduplicate_releases_by_external_id(
            db,
            library,
            &DeclaredIds::unique([("provider", "release_id"), ("provider", "catalog_id")]),
            &HashSet::new(),
            None,
            &mut Vec::new(),
        )
    }

    #[test]
    fn a_blank_id_links_nothing() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let library = insert_library(&mut db, "Music", "/music")?;
        let (album, _) = numbered_release(&mut db, library, "Album", &[(1, &["One", "Two"])])?;
        let (longer, _) =
            numbered_release(&mut db, library, "Album", &[(1, &["One", "Two", "Three"])])?;
        for release in [album, longer] {
            set_release_id(&mut db, release, " ")?;
            set_barcode(&mut db, release, "012345678905")?;
        }

        assert_eq!(
            dedup(&mut db, library)?,
            0,
            "only the barcode links them, and their tracklists differ"
        );
        Ok(())
    }

    #[test]
    fn a_release_links_the_winner_only_by_what_they_share() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let library = insert_library(&mut db, "Music", "/music")?;
        let (album, _) =
            numbered_release(&mut db, library, "Album", &[(1, &["One", "Two", "Three"])])?;
        let (live, _) = numbered_release(&mut db, library, "Live", &[(1, &["Live 1", "Live 2"])])?;
        let (shorter, _) = numbered_release(&mut db, library, "Album", &[(1, &["One", "Two"])])?;
        set_id(&mut db, album, "release_id", "album")?;
        set_id(&mut db, live, "release_id", "album")?;
        set_id(&mut db, live, "catalog_id", "live")?;
        set_id(&mut db, shorter, "catalog_id", "live")?;
        for release in [album, shorter] {
            set_barcode(&mut db, release, "012345678905")?;
        }

        assert_eq!(
            dedup_both_types(&mut db, library)?,
            0,
            "the album and the shorter copy share only a barcode, whatever links them through the \
             live release"
        );
        Ok(())
    }

    #[test]
    fn a_release_bringing_an_id_links_the_ones_waiting_on_it() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let library = insert_library(&mut db, "Music", "/music")?;
        let tracks: &[&str] = &["One", "Two"];
        let (first, _) = numbered_release(&mut db, library, "Album", &[(1, tracks)])?;
        let (second, _) = numbered_release(&mut db, library, "Album", &[(1, tracks)])?;
        let (third, _) = numbered_release(&mut db, library, "Album", &[(1, tracks)])?;
        set_id(&mut db, first, "release_id", "one")?;
        set_id(&mut db, second, "release_id", "one")?;
        set_id(&mut db, second, "catalog_id", "two")?;
        set_id(&mut db, third, "catalog_id", "two")?;

        assert_eq!(dedup_both_types(&mut db, library)?, 2);
        assert_eq!(release_ids_for_library(&db, library)?.len(), 1);
        Ok(())
    }

    #[test]
    fn a_dismissal_holds_against_what_its_release_merges_into() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let library = insert_library(&mut db, "Music", "/music")?;
        let mut releases = Vec::new();
        for _ in 0..3 {
            let (release, _) = numbered_release(&mut db, library, "Album", &[(1, &["One"])])?;
            set_release_id(&mut db, release, "same-release")?;
            releases.push(release);
        }
        lyra_db::dismissals::dismiss(&mut db, &releases[1..], 1)?;

        assert_eq!(dedup(&mut db, library)?, 1);
        assert_eq!(release_ids_for_library(&db, library)?.len(), 2);
        Ok(())
    }
}
