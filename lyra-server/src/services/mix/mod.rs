// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_db::DbAccess;

use std::collections::{
    HashMap,
    HashSet,
};

use agdb::DbId;

use crate::services::STATE;
use crate::services::auth::{
    Principal,
    access::PlaylistView,
};
use lyra_db::{
    Permission,
    Track,
    chains::ChainLink,
};

mod admin;
mod builtin;
mod dispatch;
mod registry;
mod request;

use crate::services::plugin_dispatch::{
    CallSource,
    Published,
    RuntimeCalls,
    TransitionWait,
};
pub(crate) use admin::{
    MixerAdminError,
    MixerUpdate,
    MixersListing,
    list_mixers,
    update_mixer,
};
pub(crate) use registry::{
    MixHandlerRegistration,
    MixHandlerSpec,
    MixRegistries,
    MixRegistry,
    MixRequirements,
    MixSeedType,
    MixShape,
    mix_registry,
};
use request::ResolvedSeeds;
pub(crate) use request::{
    MAX_QUERY_LEN,
    MAX_SEEDS,
    MixError,
    MixRequest,
    MixRequestFields,
    MixSeed,
};

const DEFAULT_LIMIT: usize = 200;
pub(crate) const MAX_LIMIT: usize = 2000;
/// Per-request budget across all plugin handlers, and so the most one handler may take.
pub(crate) const MIX_DISPATCH_BUDGET: std::time::Duration = std::time::Duration::from_secs(15);
/// A handler's timeout unless its spec sets one.
pub(crate) const DEFAULT_MIXER_HANDLER_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(10);

/// Who a mix is for.
#[derive(Clone, Debug, Default)]
pub(crate) struct MixViewer {
    /// Every seed's access check goes by this user, as do the history seeds and the built-in
    /// mixer's unheard-first order.
    pub(crate) principal: Option<Principal>,
    /// The libraries the user can see, or `None` for every one. History seeds, built-in
    /// candidates and mixer results keep to them.
    pub(crate) accessible_library_ids: Option<HashSet<String>>,
    /// Which playlists the user can seed from.
    pub(crate) playlists: PlaylistView,
}

impl MixViewer {
    pub(crate) fn for_principal(principal: &Principal) -> Self {
        Self {
            principal: Some(principal.clone()),
            accessible_library_ids: (!principal.permissions.contains(&Permission::Admin))
                .then(|| principal.accessible_library_ids.clone()),
            playlists: PlaylistView::Role,
        }
    }

    fn principal(&self) -> anyhow::Result<&Principal> {
        self.principal
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("mixes need a viewer"))
    }

    /// The viewer's `DbId`, verified in `db`'s read or write.
    fn require(&self, db: &impl DbAccess) -> anyhow::Result<DbId> {
        Ok(self.principal()?.require(db)?)
    }
}

/// A mixed track, with the score the mixer gave it.
#[derive(Clone, Debug)]
pub(crate) struct MixedTrack {
    pub(crate) track: Track,
    /// Relevance to the request in `0..=1`, higher being more relevant, comparable only within one
    /// mix. `None` when the mixer gave none, for a pinned seed the mixer didn't return, and for
    /// tracks the built-in mixer chose.
    pub(crate) score: Option<f64>,
    /// Whether the track can play: false only for a pinned seed whose files are missing.
    pub(crate) available: bool,
}

/// Mixes `request` for `viewer`. Seeds are resolved by public id in each read taken, so a
/// dispatch that outlives a seed's `DbId` fails with [`MixError::SeedNotFound`] as a missing or
/// hidden seed does.
///
/// Blends keep each chain together, truncate to the limit and, with `pin_seed`, lead with the
/// seed unless none of its files is there, since a mix holds only tracks that can play. Paths keep the mixer's order and length up to [`MAX_LIMIT`] tracks, dropping only the
/// tracks the viewer can't see.
pub(crate) async fn mix(
    request: &MixRequest,
    viewer: &MixViewer,
) -> Result<Vec<MixedTrack>, MixError> {
    let deadline = tokio::time::Instant::now() + MIX_DISPATCH_BUDGET;
    mix_on(
        &Published::new(TransitionWait::Until(deadline)),
        deadline,
        request,
        viewer,
    )
    .await
}

/// [`mix`], reaching mixers through `source`.
pub(crate) async fn mix_on<S: CallSource>(
    source: &S,
    deadline: tokio::time::Instant,
    request: &MixRequest,
    viewer: &MixViewer,
) -> Result<Vec<MixedTrack>, MixError> {
    request.validate()?;
    let resolved = STATE
        .db
        .read(|db| ResolvedSeeds::resolve(db, request, viewer))?;
    let requirements = request::requirements(request, &resolved.explicit);
    let builtin = (request.mixer.is_none() && request.shape == MixShape::Blend)
        .then(builtin::spec)
        .filter(|spec| spec.covers(&requirements));
    let mixers = match source.current() {
        Some(calls) => calls.mixers().await,
        None => Default::default(),
    };
    let choice = dispatch::choose_mixers(&mixers, request, &requirements).await?;
    if choice.candidates.is_empty() && builtin.is_none() {
        return Err(dispatch::unsupported(request, &requirements, &choice));
    }
    if resolved.is_empty() && request.query().is_none() {
        return Ok(Vec::new());
    }

    let dispatched = dispatch::dispatch(
        source,
        deadline,
        &choice.candidates,
        request,
        &requirements,
        &resolved,
        viewer,
    )
    .await?;
    STATE.db.read(|db| {
        resolved.verify(db, request, viewer)?;
        // Read first, so the visibility checks below find the catalog index current.
        let availability = crate::services::catalog::Availability::of(db)?;
        let limit = request.limit.unwrap_or(DEFAULT_LIMIT);
        let (tracks, scores) = match dispatched {
            Some(dispatched) => (
                filter_tracks_by_library_visibility(
                    db,
                    filter_existing_tracks(db, dispatched.tracks)?,
                    viewer.accessible_library_ids.as_ref(),
                )?,
                dispatched.scores,
            ),
            None if builtin.is_some() => (
                filter_existing_tracks(db, builtin::mix(db, &resolved, viewer, limit)?)?,
                HashMap::new(),
            ),
            None => (Vec::new(), HashMap::new()),
        };
        let tracks = if request.shape == MixShape::Path {
            tracks
        } else {
            let seed = resolved.explicit.first().map(|seed| seed.db_id);
            let pinned = match seed {
                Some(seed)
                    if request.pin_seed && lyra_db::track_sources::track_available(db, seed)? =>
                {
                    Some(seed)
                }
                _ => None,
            };
            let links = chain_links(db, &tracks, pinned)?;
            match pinned {
                Some(pinned) => {
                    let seed = lyra_db::tracks::get_by_id(db, pinned)?
                        .ok_or_else(|| MixError::SeedNotFound(request.seeds[0].id.clone()))?;
                    pin_seed_and_truncate(seed, tracks, &links, limit)
                }
                None => keep_chains_together(tracks, &links),
            }
        };
        Ok(with_scores(tracks, &scores, &availability))
    })
}

fn with_scores(
    tracks: Vec<Track>,
    scores: &HashMap<String, f64>,
    availability: &crate::services::catalog::Availability,
) -> Vec<MixedTrack> {
    tracks
        .into_iter()
        .map(|track| MixedTrack {
            score: scores.get(&track.id).copied(),
            available: track
                .db_id
                .clone()
                .map(DbId::from)
                .is_none_or(|id| availability.track(id)),
            track,
        })
        .collect()
}

/// Drops missing or wrong-type tracks, and those that can't play, since a mix is for playing,
/// keeping the rest in provider order for the chain regrouping that follows.
fn filter_existing_tracks(db: &impl DbAccess, tracks: Vec<Track>) -> anyhow::Result<Vec<Track>> {
    if tracks.is_empty() {
        return Ok(tracks);
    }
    let availability = crate::services::catalog::Availability::of(db)?;
    let track_ids: Vec<DbId> = tracks
        .iter()
        .filter_map(|t| t.db_id.clone().map(DbId::from))
        .collect();
    if track_ids.is_empty() {
        return Ok(Vec::new());
    }
    let existing = lyra_db::tracks::get_existing_by_ids(db, &track_ids)?;
    Ok(tracks
        .into_iter()
        .filter_map(|track| {
            let track_db_id = track.db_id.clone().map(DbId::from)?;
            existing
                .get(&track_db_id)
                .filter(|current| current.id == track.id && availability.track(track_db_id))
                .cloned()
        })
        .collect())
}

/// Applies server-owned mixer result policy while preserving provider order. Blends truncate to
/// the limit; paths keep every visible step of the handler's at most [`MAX_LIMIT`].
fn finalize_mixer_tracks(
    db: &impl DbAccess,
    tracks: Vec<Track>,
    shape: MixShape,
    viewer: &MixViewer,
    limit: usize,
) -> anyhow::Result<Vec<Track>> {
    let tracks = filter_existing_tracks(db, tracks)?;
    let mut tracks =
        filter_tracks_by_library_visibility(db, tracks, viewer.accessible_library_ids.as_ref())?;
    if shape == MixShape::Blend {
        tracks.truncate(limit);
    }
    Ok(tracks)
}

fn filter_tracks_by_library_visibility(
    db: &impl DbAccess,
    mut tracks: Vec<Track>,
    accessible_library_ids: Option<&HashSet<String>>,
) -> anyhow::Result<Vec<Track>> {
    if accessible_library_ids.is_none() {
        return Ok(tracks);
    }
    let track_ids = tracks
        .iter()
        .filter_map(|track| track.db_id.clone().map(DbId::from))
        .collect::<Vec<_>>();
    let visible = visible_track_ids(db, &track_ids, accessible_library_ids)?;
    tracks.retain(|track| {
        track
            .db_id
            .clone()
            .map(DbId::from)
            .is_some_and(|id| visible.contains(&id))
    });
    Ok(tracks)
}

/// The tracks among `track_ids` in the libraries, or all of them without a limit to some.
fn visible_track_ids(
    db: &impl DbAccess,
    track_ids: &[DbId],
    accessible_library_ids: Option<&HashSet<String>>,
) -> anyhow::Result<HashSet<DbId>> {
    match accessible_library_ids {
        Some(libraries) => {
            crate::services::catalog::sight::entities_in_libraries(db, libraries, track_ids)
        }
        None => Ok(track_ids.iter().copied().collect()),
    }
}

/// The chain place of each chained track among `tracks` and `extra`.
fn chain_links(
    db: &impl DbAccess,
    tracks: &[Track],
    extra: Option<DbId>,
) -> anyhow::Result<HashMap<DbId, ChainLink>> {
    let track_ids = tracks
        .iter()
        .filter_map(|track| track.db_id.clone().map(DbId::from))
        .chain(extra)
        .collect::<Vec<_>>();
    lyra_db::chains::links_for_tracks(db, &track_ids)
}

/// Gather the nth occurrence of each chain member at the first of those occurrences.
/// Missing members leave the group incomplete.
fn keep_chains_together(tracks: Vec<Track>, links: &HashMap<DbId, ChainLink>) -> Vec<Track> {
    if links.is_empty() {
        return tracks;
    }

    let mut occurrences = HashMap::with_capacity(links.len());
    let mut chain_starts = HashMap::new();
    let mut keyed = tracks
        .into_iter()
        .enumerate()
        .map(|(index, track)| {
            let link = track
                .db_id
                .clone()
                .map(DbId::from)
                .and_then(|track_db_id| links.get(&track_db_id));
            let key = match link {
                Some(link) => {
                    let occurrence = occurrences
                        .entry((link.chain_db_id, link.position))
                        .or_insert(0usize);
                    let start = chain_starts
                        .entry((link.chain_db_id, *occurrence))
                        .or_insert(index);
                    *occurrence += 1;
                    (*start, link.position)
                }
                None => (index, 0),
            };
            (key, track)
        })
        .collect::<Vec<_>>();
    keyed.sort_unstable_by_key(|(key, _)| *key);
    keyed.into_iter().map(|(_, track)| track).collect()
}

/// Pins `seed` at index 0 (moves if already in `tracks`), then truncates. The seed's later chain
/// members in `tracks` follow it in chain order; its earlier ones are dropped, as playing them
/// after the seed would reverse the chain.
fn pin_seed_and_truncate(
    seed: Track,
    tracks: Vec<Track>,
    links: &HashMap<DbId, ChainLink>,
    limit: usize,
) -> Vec<Track> {
    let seed_db_id = seed.db_id.clone().map(DbId::from);
    let seed_link = seed_db_id.and_then(|seed_db_id| links.get(&seed_db_id));
    let mut pinned = Vec::with_capacity(tracks.len() + 1);
    pinned.push(seed);
    pinned.extend(tracks.into_iter().filter(|track| {
        let id = track.db_id.clone().map(DbId::from);
        if id.is_some() && id == seed_db_id {
            return false;
        }
        match (seed_link, id.and_then(|id| links.get(&id))) {
            (Some(seed), Some(link)) if link.chain_db_id == seed.chain_db_id => {
                link.position > seed.position
            }
            _ => true,
        }
    }));
    let mut pinned = keep_chains_together(pinned, links);
    pinned.truncate(limit);
    pinned
}

#[cfg(test)]
mod tests {
    use agdb::QueryBuilder;
    use lyra_db::DbAccessMut;

    use super::*;
    use lyra_db::{
        fixtures::{
            connect,
            insert_release,
            insert_track,
            place_track,
        },
        genres,
        test_db::{
            insert_library,
            new_test_db,
        },
    };

    #[test]
    fn viewers_keep_to_their_libraries_unless_admin() {
        let principal = |permissions| {
            Principal::from_parts(
                DbId(7),
                "viewer".to_string(),
                "viewer".to_string(),
                permissions,
                None,
                HashSet::from(["visible-library".to_string()]),
            )
        };
        let viewer = MixViewer::for_principal(&principal(Vec::new()));
        assert_eq!(
            viewer.principal.map(|viewer| viewer.user_public_id),
            Some("viewer".to_string())
        );
        assert_eq!(
            viewer.accessible_library_ids,
            Some(HashSet::from(["visible-library".to_string()]))
        );
        let admin = MixViewer::for_principal(&principal(vec![Permission::Admin]));
        assert!(admin.principal.is_some());
        assert_eq!(admin.accessible_library_ids, None);
    }

    /// A blend of the seed with public id `seed`.
    fn blend_of(seed: String) -> MixRequest {
        MixRequest {
            seeds: vec![request::MixSeedRequest::new(seed)],
            ..MixRequest::default()
        }
    }

    /// Mixes from a track seed while, at gap `gap`, the seed is deleted and a new track takes
    /// its `DbId`. Returns whether the gap ran and whether a mix came back.
    async fn mix_with_recycled_seed(gap: Option<usize>) -> anyhow::Result<(bool, bool)> {
        crate::services::testing::init_default_test_state()?;
        let (viewer, seed_db_id, seed_id, library) = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let viewer_id = lyra_db::test_db::insert_user(db, "mix-recycle-viewer")?;
                let library = insert_library(db, "Recycle Mix", "/tmp/lyra-recycle-mix")?;
                let seed = insert_track(db, "Seed")?;
                place_track(db, library, seed)?;
                let seed_id = lyra_db::lookup::find_id_by_db_id(db, seed)?.expect("seed public id");
                Ok((
                    Principal::for_user(db, viewer_id, vec![Permission::Admin], HashSet::new()),
                    seed,
                    seed_id,
                    library,
                ))
            })
            .await?;
        let viewer = MixViewer::for_principal(&viewer);
        let request = blend_of(seed_id);
        let (reached, mix) =
            crate::services::testing::run_with_recycle_at(gap, mix(&request, &viewer), move |db| {
                db.exec_mut(QueryBuilder::remove().ids(seed_db_id).query())
                    .expect("remove seed");
                let recycled = insert_track(db, "Replacement").expect("insert replacement");
                assert_eq!(recycled, seed_db_id, "agdb must reuse the seed DbId");
                place_track(db, library, recycled).expect("connect replacement");
            })
            .await;
        match mix {
            Ok(_) => Ok((reached, true)),
            Err(MixError::SeedNotFound(_)) => Ok((reached, false)),
            Err(error) => Err(error.into()),
        }
    }

    #[tokio::test]
    async fn mixes_drop_a_seed_whose_id_was_recycled_mid_mix() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        assert_eq!(mix_with_recycled_seed(None).await?, (false, true));
        crate::services::testing::for_each_db_gap(mix_with_recycled_seed, async |gap, mixed| {
            assert!(!mixed, "mixed a recycled seed at gap {gap}");
            Ok(())
        })
        .await
    }

    #[tokio::test]
    async fn a_built_in_blend_holds_the_genres_tracks_the_viewer_sees() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;
        let (user, genre, library_ids) = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let user = lyra_db::test_db::insert_user(db, "blend-viewer")?;
                let first = insert_library(db, "First", "/tmp/lyra-blend-first")?;
                let second = insert_library(db, "Second", "/tmp/lyra-blend-second")?;
                let rock = genres::resolve_by_name(db, "Rock")?;
                let mut place = |libraries: &[DbId], titles: &[&str]| -> anyhow::Result<()> {
                    let release = insert_release(db, "Release")?;
                    for &library in libraries {
                        connect(db, library, release)?;
                    }
                    genres::link_to_release(db, rock, release)?;
                    for title in titles {
                        let track = insert_track(db, title)?;
                        lyra_db::fixtures::link_track(db, release, track)?;
                    }
                    Ok(())
                };
                place(&[first], &["First 1", "First 2"])?;
                place(&[second], &["Second"])?;
                place(&[first, second], &["Shared"])?;
                place(&[], &["In no library"])?;
                let id = |db_id| -> anyhow::Result<String> {
                    Ok(lyra_db::lookup::find_id_by_db_id(db, db_id)?.expect("public id"))
                };
                Ok((user, id(rock)?, [id(first)?, id(second)?]))
            })
            .await?;
        let [first, second] = library_ids;
        for (permissions, libraries, expected) in [
            (vec![], vec![], vec![]),
            (
                vec![],
                vec![first.clone()],
                vec!["First 1", "First 2", "Shared"],
            ),
            (vec![], vec![second.clone()], vec!["Second", "Shared"]),
            (
                vec![],
                vec![first, second],
                vec!["First 1", "First 2", "Second", "Shared"],
            ),
            (
                vec![Permission::Admin],
                vec![],
                vec!["First 1", "First 2", "In no library", "Second", "Shared"],
            ),
        ] {
            let viewer = STATE.db.read(|db| {
                Principal::for_user(db, user, permissions, HashSet::from_iter(libraries))
            });
            let mixed = mix(&blend_of(genre.clone()), &MixViewer::for_principal(&viewer)).await?;
            let mut titles = mixed
                .iter()
                .map(|mixed| mixed.track.track_title.as_str())
                .collect::<Vec<_>>();
            titles.sort_unstable();
            assert_eq!(titles, expected);
        }
        Ok(())
    }

    // --- pin_seed_and_truncate ---

    #[test]
    fn plugin_candidates_filter_before_limit_and_preserve_instant_pin() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let visible_library = insert_library(&mut db, "Visible", "/music/visible-plugin-mix")?;
        let hidden_library = insert_library(&mut db, "Hidden", "/music/hidden-plugin-mix")?;
        let visible_library_public_id = lyra_db::libraries::get_by_id(&db, visible_library)?
            .expect("visible library exists")
            .id;
        let visible_release = insert_release(&mut db, "Visible Release")?;
        let hidden_release = insert_release(&mut db, "Hidden Release")?;
        connect(&mut db, visible_library, visible_release)?;
        connect(&mut db, hidden_library, hidden_release)?;

        let hidden_a = insert_track(&mut db, "Hidden A")?;
        let hidden_b = insert_track(&mut db, "Hidden B")?;
        let visible_a = insert_track(&mut db, "Visible A")?;
        let visible_b = insert_track(&mut db, "Visible B")?;
        let seed_id = insert_track(&mut db, "Visible Seed")?;
        lyra_db::fixtures::link_track(&mut db, hidden_release, hidden_a)?;
        lyra_db::fixtures::link_track(&mut db, hidden_release, hidden_b)?;
        lyra_db::fixtures::link_track(&mut db, visible_release, visible_a)?;
        lyra_db::fixtures::link_track(&mut db, visible_release, visible_b)?;
        lyra_db::fixtures::link_track(&mut db, visible_release, seed_id)?;

        let replaced_id = insert_track(&mut db, "Replaced Candidate")?;
        lyra_db::fixtures::link_track(&mut db, visible_release, replaced_id)?;
        let replaced = lyra_db::tracks::get_by_id(&db, replaced_id)?.expect("candidate exists");
        let mut replacement = replaced.clone();
        replacement.id = lyra_db::nanoid();
        replacement.track_title = "Replacement Track".to_string();
        lyra_db::tracks::update(&mut db, &replacement)?;

        let missing_id = insert_track(&mut db, "Deleted Candidate")?;
        let missing = lyra_db::tracks::get_by_id(&db, missing_id)?.expect("candidate exists");
        db.exec_mut(QueryBuilder::remove().ids(missing_id).query())?;
        let hidden_a = lyra_db::tracks::get_by_id(&db, hidden_a)?.expect("hidden A exists");
        let hidden_b = lyra_db::tracks::get_by_id(&db, hidden_b)?.expect("hidden B exists");
        let visible_a = lyra_db::tracks::get_by_id(&db, visible_a)?.expect("visible A exists");
        let visible_b = lyra_db::tracks::get_by_id(&db, visible_b)?.expect("visible B exists");
        let seed = lyra_db::tracks::get_by_id(&db, seed_id)?.expect("seed exists");
        let provider_candidates = vec![
            hidden_a.clone(),
            missing.clone(),
            hidden_b.clone(),
            replaced,
            visible_b.clone(),
            visible_a.clone(),
            seed.clone(),
        ];

        let restricted = finalize_mixer_tracks(
            &db,
            provider_candidates.clone(),
            MixShape::Blend,
            &MixViewer {
                accessible_library_ids: Some(HashSet::from([visible_library_public_id.clone()])),
                ..MixViewer::default()
            },
            2,
        )?;
        assert_eq!(
            restricted
                .iter()
                .map(|track| track.track_title.as_str())
                .collect::<Vec<_>>(),
            vec!["Visible B", "Visible A"],
        );

        let unrestricted = finalize_mixer_tracks(
            &db,
            provider_candidates.clone(),
            MixShape::Blend,
            &MixViewer::default(),
            2,
        )?;
        assert_eq!(
            unrestricted
                .iter()
                .map(|track| track.track_title.as_str())
                .collect::<Vec<_>>(),
            vec!["Hidden A", "Hidden B"],
        );

        let path = finalize_mixer_tracks(
            &db,
            provider_candidates,
            MixShape::Path,
            &MixViewer {
                accessible_library_ids: Some(HashSet::from([visible_library_public_id])),
                ..MixViewer::default()
            },
            2,
        )?;
        assert_eq!(
            path.iter()
                .map(|track| track.track_title.as_str())
                .collect::<Vec<_>>(),
            vec!["Visible B", "Visible A", "Visible Seed"],
            "a path keeps every visible step in order, past the limit",
        );

        let instant = pin_seed_and_truncate(seed, restricted, &HashMap::new(), 2);
        assert_eq!(
            instant
                .iter()
                .map(|track| track.track_title.as_str())
                .collect::<Vec<_>>(),
            vec!["Visible Seed", "Visible B"],
        );
        Ok(())
    }

    /// Urn: "Libera (Part I) – Saturnine Spheres" → "Libera (Part II) – Ascent of Burning Moths"
    /// → "Eyrie", among songs from another release.
    fn urn_with_others(db: &mut impl DbAccessMut) -> anyhow::Result<(DbId, Vec<DbId>, Vec<DbId>)> {
        let metal = genres::resolve_by_name(db, "Metal")?;
        let urn = insert_release(db, "Urn")?;
        let portal = insert_release(db, "Portal of I")?;
        genres::link_to_release(db, metal, urn)?;
        genres::link_to_release(db, metal, portal)?;
        let mut chain = Vec::new();
        for title in [
            "Libera (Part I) – Saturnine Spheres",
            "Libera (Part II) – Ascent of Burning Moths",
            "Eyrie",
        ] {
            let track = insert_track(db, title)?;
            lyra_db::fixtures::link_track(db, urn, track)?;
            chain.push(track);
        }
        let mut others = Vec::new();
        for number in 0..8 {
            let track = insert_track(db, &format!("Portal {number}"))?;
            lyra_db::fixtures::link_track(db, portal, track)?;
            others.push(track);
        }
        lyra_db::chains::replace_for_release(db, urn, std::slice::from_ref(&chain))??;
        Ok((metal, chain, others))
    }

    fn ids_of(tracks: &[Track]) -> Vec<DbId> {
        tracks
            .iter()
            .filter_map(|track| track.db_id.clone().map(DbId::from))
            .collect()
    }

    #[test]
    fn chained_tracks_gather_at_the_first_in_chain_order() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let (_, chain, others) = urn_with_others(&mut db)?;
        let tracks = lyra_db::tracks::get_by_ids(&db, &[chain[0], chain[2]])?;
        let others_by_id = lyra_db::tracks::get_by_ids(&db, &others)?;
        let mix = vec![
            others_by_id[&others[0]].clone(),
            tracks[&chain[2]].clone(),
            others_by_id[&others[1]].clone(),
            tracks[&chain[0]].clone(),
            others_by_id[&others[2]].clone(),
        ];

        let links = chain_links(&db, &mix, None)?;
        let kept = keep_chains_together(mix, &links);

        assert_eq!(
            ids_of(&kept),
            vec![others[0], chain[0], chain[2], others[1], others[2]]
        );
        Ok(())
    }

    #[test]
    fn repeated_chain_members_pair_by_occurrence_even_when_counts_differ() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let (_, chain, others) = urn_with_others(&mut db)?;
        let (a, b, c) = (chain[0], chain[1], chain[2]);
        let (x, y) = (others[0], others[1]);
        let input = [c, x, c, b, y, a, b, b];
        let tracks = lyra_db::tracks::get_by_ids(&db, &input)?;
        let mix = input
            .iter()
            .map(|id| tracks[id].clone())
            .collect::<Vec<_>>();
        let links = chain_links(&db, &mix, None)?;
        assert_eq!(
            ids_of(&keep_chains_together(mix, &links)),
            [a, b, c, x, b, c, y, b]
        );
        Ok(())
    }

    /// A blend of `mix` pinned on `seed`, as `pin_seed` orders it.
    fn instant(db: &impl DbAccess, seed: DbId, mix: &[DbId]) -> anyhow::Result<Vec<DbId>> {
        let mut by_id = lyra_db::tracks::get_by_ids(db, mix)?;
        let seed_track = lyra_db::tracks::get_by_id(db, seed)?.expect("seed exists");
        let mix = mix
            .iter()
            .map(|id| by_id.remove(id).expect("mix track exists"))
            .collect::<Vec<_>>();
        let links = chain_links(db, &mix, Some(seed))?;
        Ok(ids_of(&pin_seed_and_truncate(seed_track, mix, &links, 100)))
    }

    #[test]
    fn a_first_member_seed_brings_its_chain_up_behind_it() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let (_, chain, o) = urn_with_others(&mut db)?;
        assert_eq!(
            instant(&db, chain[0], &[o[0], chain[0], chain[1]])?,
            vec![chain[0], chain[1], o[0]]
        );
        Ok(())
    }

    #[test]
    fn an_interior_seed_drops_earlier_members_and_leads_later_ones() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let (_, chain, o) = urn_with_others(&mut db)?;
        assert_eq!(
            instant(&db, chain[1], &[o[0], chain[0], chain[1], chain[2], o[1]])?,
            vec![chain[1], chain[2], o[0], o[1]]
        );
        Ok(())
    }

    #[test]
    fn a_last_member_seed_drops_the_rest_of_its_chain() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let (_, chain, o) = urn_with_others(&mut db)?;
        assert_eq!(
            instant(&db, chain[2], &[o[0], chain[0], chain[1], chain[2]])?,
            vec![chain[2], o[0]]
        );
        Ok(())
    }

    #[test]
    fn an_inserted_seed_brings_up_its_later_member() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let (_, chain, o) = urn_with_others(&mut db)?;
        assert_eq!(
            instant(&db, chain[0], &[o[0], chain[1], o[1]])?,
            vec![chain[0], chain[1], o[0], o[1]]
        );
        Ok(())
    }

    #[test]
    fn an_unchained_seed_is_pinned_before_the_kept_chains() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let (_, chain, o) = urn_with_others(&mut db)?;
        assert_eq!(
            instant(&db, o[0], &[o[1], chain[1], o[0], chain[0], o[2]])?,
            vec![o[0], o[1], chain[0], chain[1], o[2]]
        );
        Ok(())
    }

    #[tokio::test]
    async fn mixes_play_a_chain_together_and_in_order() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;
        let (viewer, genre, chain) = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let viewer_id = lyra_db::test_db::insert_user(db, "mix-chain-viewer")?;
                let (metal, chain, _) = urn_with_others(db)?;
                let genre = lyra_db::lookup::find_id_by_db_id(db, metal)?.expect("genre public id");
                Ok((
                    Principal::for_user(db, viewer_id, vec![Permission::Admin], HashSet::new()),
                    genre,
                    chain,
                ))
            })
            .await?;
        let viewer = MixViewer::for_principal(&viewer);

        for _ in 0..16 {
            let mix = mix(&blend_of(genre.clone()), &viewer).await?;
            assert!(mix.iter().all(|mixed| mixed.score.is_none()));
            let tracks = mix.into_iter().map(|mixed| mixed.track).collect::<Vec<_>>();
            let ids = ids_of(&tracks);
            assert_eq!(ids.len(), 11);
            let start = ids
                .iter()
                .position(|id| *id == chain[0])
                .expect("chain in mix");
            assert_eq!(ids[start..start + 3], chain[..]);
        }
        Ok(())
    }

    fn track_with_id(db: &mut impl DbAccessMut, title: &str) -> anyhow::Result<Track> {
        let id = insert_track(db, title)?;
        Ok(lyra_db::tracks::get_by_id(db, id)?.expect("track should exist after insert"))
    }

    #[test]
    fn pin_seed_handles_empty_engine_output() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let seed = track_with_id(&mut db, "Seed")?;

        // Genre-less seed: engine returns nothing, caller still gets the seed.
        let result = pin_seed_and_truncate(seed.clone(), vec![], &HashMap::new(), 200);
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].track_title, "Seed");
        Ok(())
    }
}
