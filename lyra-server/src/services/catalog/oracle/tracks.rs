// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_db::DbAccess;

use super::*;
use lyra_db::roots::{
    self,
    Root,
};

impl Old for Tracks {
    fn old_shuffle_units(
        db: &impl DbAccess,
        viewer: &Viewer,
        ids: &[DbId],
    ) -> anyhow::Result<HashMap<DbId, ShuffleUnit>> {
        let mut units = HashMap::new();
        for (track, link) in lyra_db::chains::links_for_tracks(db, ids)? {
            if viewer.sees_entity(db, link.release_db_id)? {
                units.insert(
                    track,
                    ShuffleUnit {
                        id: link.chain_db_id,
                        place: link.position,
                    },
                );
            }
        }
        Ok(units)
    }

    fn old_candidates(
        db: &impl DbAccess,
        viewer: &Viewer,
        filter: &TrackFilter,
    ) -> Result<Vec<DbId>, CatalogError> {
        let releases = scoped_releases(
            db,
            viewer,
            filter.library,
            filter.releases.as_deref(),
            &filter.genres,
        )?;
        let mut tracks = Candidates::default();
        match (&filter.ids, releases.ids()) {
            (Some(ids), Some(releases)) => {
                let mut on_releases = Vec::new();
                for track in lyra_db::graph::existing_ids(db, ids, "Track")? {
                    if lyra_db::graph::inbound_neighbor_ids(db, track, "Release")?
                        .iter()
                        .any(|release| releases.contains(release))
                    {
                        on_releases.push(track);
                    }
                }
                tracks.restrict(on_releases);
            }
            (Some(ids), None) => tracks.restrict(lyra_db::graph::existing_ids(db, ids, "Track")?),
            (None, Some(releases)) => {
                tracks.restrict(tracks_of_releases(db, releases.iter().copied())?);
            }
            (None, None) => {}
        }
        let visible = visible_releases(viewer, db)?;
        let reach = |owners: HashSet<DbId>, role| match role {
            CreditRole::Release => tracks_of_releases(
                db,
                owners.into_iter().filter(|release| {
                    seen(&visible, *release)
                        && releases.ids().is_none_or(|ids| ids.contains(release))
                }),
            ),
            _ => Ok(owners),
        };
        if let Some(credit) = &filter.artists {
            tracks.restrict(credit.matching(db, reach)?);
        }
        if !filter.years.is_empty() {
            let mut matching = HashSet::new();
            for year in &filter.years {
                matching.extend(lyra_db::tracks::ids_with_year(db, *year)?);
            }
            tracks.restrict(matching);
        }
        if !filter.year_range.is_unbounded() {
            let years = lyra_db::graph::select_fields(db, &all_tracks(db)?, &["year"])?;
            tracks.restrict(years.into_iter().filter_map(|(track, fields)| {
                filter
                    .year_range
                    .contains(fields.number("year"))
                    .then_some(track)
            }));
        }
        if let Some(favorite) = filter.personal.favorite {
            let user = viewer.user_db_id("the favorite filter")?;
            let favorites = lyra_db::favorites::target_ids(db, user, FavoriteKind::Track)?;
            tracks.restrict_membership(favorites, favorite, || all_tracks(db))?;
        }
        if let Some(listened) = filter.personal.listened {
            let user = viewer.user_db_id("the listened filter")?;
            let listened_ids = lyra_db::listens::listened_track_ids(db, user)?;
            tracks.restrict_membership(listened_ids, listened, || all_tracks(db))?;
        }
        restrict_rating(db, viewer, filter.personal.rating, &mut tracks, || {
            all_tracks(db)
        })?;
        restrict_tags(db, viewer, &filter.personal.tags, "Track", &mut tracks)?;
        if let Some(kept) = kept(db, filter.available)? {
            tracks.restrict(kept.tracks);
        }
        if let Some(bookmarked) = filter.bookmarked {
            let user = viewer.user_db_id("the bookmarked filter")?;
            let bookmarks = lyra_db::bookmarks::target_ids(db, user)?;
            tracks.restrict_membership(bookmarks, bookmarked, || all_tracks(db))?;
        }

        let mut excluded = filter.exclude_ids.clone();
        if !filter.exclude_artists.is_empty() {
            excluded.extend(ArtistCredit::any(filter.exclude_artists.clone()).matching(db, reach)?);
        }
        Ok(tracks.resolve(&excluded, || all_tracks(db))?)
    }

    fn old_rows(
        db: &impl DbAccess,
        viewer: &Viewer,
        _filter: &TrackFilter,
        ids: Vec<DbId>,
        keys: &[TrackKey],
    ) -> Result<Vec<Row>, CatalogError> {
        let fields = lyra_db::graph::select_fields(db, &ids, &track_fields(keys))?;
        let listens = if keys
            .iter()
            .any(|key| matches!(key, TrackKey::ListenCount | TrackKey::LastPlayedAt))
        {
            let user = viewer.user_db_id("listen sort keys")?;
            lyra_db::listens::totals(db, user)?
        } else {
            HashMap::new()
        };
        let ratings = ratings(
            db,
            viewer,
            &ids,
            keys.iter()
                .any(|key| matches!(key, TrackKey::Rating | TrackKey::RatedAt)),
        )?;
        let favorited_at = favorited_at(
            db,
            viewer,
            &ids,
            FavoriteKind::Track,
            keys.contains(&TrackKey::FavoritedAt),
        )?;
        let bookmarked_at = if keys.contains(&TrackKey::BookmarkedAt) {
            let user = viewer.user_db_id("the bookmarked_at sort key")?;
            lyra_db::bookmarks::updated_at(db, user)?
        } else {
            HashMap::new()
        };
        let artist_names = if keys.contains(&TrackKey::ArtistName) {
            lyra_db::artists::first_credited_names(db, &ids)?
        } else {
            HashMap::new()
        };
        let releases = if keys
            .iter()
            .any(|key| matches!(key, TrackKey::ReleaseTitle | TrackKey::ReleaseArtistName))
        {
            TrackReleases::of(db, &ids, &visible_releases(viewer, db)?)?
        } else {
            TrackReleases::default()
        };
        let release_artist_names = if keys.contains(&TrackKey::ReleaseArtistName) {
            let names = lyra_db::artists::first_credited_names(db, &releases.release_ids())?;
            releases.least(|release| names.get(&release).map(|name| search::order_key(name)))
        } else {
            HashMap::new()
        };
        let release_titles = if keys.contains(&TrackKey::ReleaseTitle) {
            let places = title_places(db, &releases.release_ids())?;
            releases.least(|release| places.get(&release).copied())
        } else {
            HashMap::new()
        };

        Ok(fields
            .into_iter()
            .filter_map(|(id, mut track)| {
                let name = track.take_text("track_title")?;
                let mut row = Row::new(id, name, track.text("sort_title"));
                let number = |key| track.number(key).map(SortValue::Number);
                row.values = keys
                    .iter()
                    .map(|key| match key {
                        TrackKey::Name => Some(SortValue::Text(row.name_order().to_string())),
                        TrackKey::SortName => Some(SortValue::Text(row.sort_order().to_string())),
                        TrackKey::DateCreated => {
                            number("file_created_at_ms").or_else(|| number("created_at_ms"))
                        }
                        TrackKey::Year => number("year"),
                        TrackKey::Duration => number("duration_ms"),
                        TrackKey::Disc => number("disc"),
                        TrackKey::Track => number("track"),
                        TrackKey::ReleaseTitle => {
                            release_titles.get(&id).copied().map(SortValue::Number)
                        }
                        TrackKey::ArtistName => artist_names
                            .get(&id)
                            .map(|name| SortValue::Text(search::order_key(name))),
                        TrackKey::ReleaseArtistName => release_artist_names
                            .get(&id)
                            .map(|name| SortValue::Text(name.clone())),
                        TrackKey::ListenCount => Some(SortValue::Number(
                            listens.get(&id).map_or(0, |total| total.count),
                        )),
                        TrackKey::LastPlayedAt => listens
                            .get(&id)
                            .map(|total| SortValue::Number(total.last_played_at_ms)),
                        TrackKey::Rating => ratings
                            .get(&id)
                            .map(|edge| SortValue::Number(edge.value.get().into())),
                        TrackKey::RatedAt => ratings
                            .get(&id)
                            .and_then(|edge| timestamp_value(edge.updated_at_ms)),
                        TrackKey::FavoritedAt => {
                            favorited_at.get(&id).and_then(|ms| timestamp_value(*ms))
                        }
                        TrackKey::BookmarkedAt => {
                            bookmarked_at.get(&id).and_then(|ms| timestamp_value(*ms))
                        }
                        TrackKey::Relevance | TrackKey::Random | TrackKey::Id => None,
                    })
                    .collect();
                Some(row)
            })
            .collect())
    }
}

/// The stored track fields that the names and `keys` read.
fn track_fields(keys: &[TrackKey]) -> Vec<&'static str> {
    let mut fields = vec!["track_title", "sort_title"];
    for key in keys {
        fields.extend_from_slice(match key {
            TrackKey::DateCreated => &["file_created_at_ms", "created_at_ms"],
            TrackKey::Year => &["year"],
            TrackKey::Duration => &["duration_ms"],
            TrackKey::Disc => &["disc"],
            TrackKey::Track => &["track"],
            _ => &[],
        });
    }
    fields
}

/// The releases each track is on.
#[derive(Default)]
struct TrackReleases(HashMap<DbId, Vec<DbId>>);

impl TrackReleases {
    fn of(
        db: &impl DbAccess,
        tracks: &[DbId],
        visible: &Option<HashSet<DbId>>,
    ) -> anyhow::Result<Self> {
        let mut releases = HashMap::new();
        for track in tracks {
            releases.insert(
                *track,
                lyra_db::graph::inbound_neighbor_ids(db, *track, "Release")?
                    .into_iter()
                    .filter(|release| seen(visible, *release))
                    .collect(),
            );
        }
        Ok(Self(releases))
    }

    fn release_ids(&self) -> Vec<DbId> {
        self.0
            .values()
            .flatten()
            .copied()
            .collect::<HashSet<_>>()
            .into_iter()
            .collect()
    }

    /// Each track's value from its releases; the least when a track is on several.
    fn least<V: Ord>(&self, value: impl Fn(DbId) -> Option<V>) -> HashMap<DbId, V> {
        self.0
            .iter()
            .filter_map(|(track, releases)| {
                Some((
                    *track,
                    releases
                        .iter()
                        .filter_map(|release| value(*release))
                        .min()?,
                ))
            })
            .collect()
    }
}

/// Each of `releases`' place in title order: its title's order key, then its date, undated
/// last, then its id.
fn title_places(db: &impl DbAccess, releases: &[DbId]) -> anyhow::Result<HashMap<DbId, u64>> {
    let fields = lyra_db::graph::select_fields(db, releases, &["release_title", "release_date"])?;
    let mut ordered = fields
        .iter()
        .filter_map(|(id, release)| {
            let title = search::order_key(release.text("release_title")?);
            let date = release
                .text("release_date")
                .and_then(super::releases::date_order)
                .unwrap_or(u64::MAX);
            Some((title, date, *id))
        })
        .collect::<Vec<_>>();
    ordered.sort_unstable_by(|a, b| (&a.0, a.1, a.2.0).cmp(&(&b.0, b.1, b.2.0)));
    Ok(ordered
        .into_iter()
        .enumerate()
        .map(|(place, (_, _, id))| (id, place as u64))
        .collect())
}

fn all_tracks(db: &impl DbAccess) -> anyhow::Result<Vec<DbId>> {
    roots::member_ids(db, Root::Tracks)
}
