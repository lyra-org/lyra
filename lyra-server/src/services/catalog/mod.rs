// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Catalog queries: every catalog entity is filtered, sorted and paged by [`pipeline`] over the
//! catalog [`index`].

use lyra_db::DbAccess;

pub(crate) mod artists;
#[cfg(all(test, feature = "nightly"))]
pub(crate) mod benches;
pub(crate) mod facets;
pub(crate) mod genres;
pub(crate) mod index;
pub(crate) mod lookups;
#[cfg(test)]
mod oracle;
pub(crate) mod pipeline;
pub(crate) mod releases;
pub(crate) mod tracks;
#[cfg(test)]
mod visibility;

use std::{
    cmp::Ordering,
    collections::HashMap,
};

use agdb::DbId;
use lyra_db::CreditType;

use crate::services::auth::{
    AuthError,
    Principal,
    access::PlaylistView,
};

use self::{
    index::{
        Snapshot,
        Table,
        bits::Bits,
    },
    pipeline::{
        Column,
        Context,
    },
};
pub(crate) use pipeline::{
    Match,
    NameRange,
    PersonalData,
    PersonalFilter,
    Query,
    counts,
    page,
};
#[cfg(test)]
pub(crate) use pipeline::{
    numbers,
    order,
};

/// An entity as the catalog lists it, with whether it can play as the index snapshot has it.
#[derive(Clone, Debug, serde::Serialize)]
pub(crate) struct Listed<T> {
    #[serde(flatten)]
    pub(crate) item: T,
    pub(crate) available: bool,
}

impl<T> std::ops::Deref for Listed<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.item
    }
}

/// Which catalog entities can play, as the current catalog snapshot has it; the same for every
/// viewer.
pub(crate) struct Availability(std::sync::Arc<Snapshot>);

impl Availability {
    pub(crate) fn of(db: &impl DbAccess) -> anyhow::Result<Self> {
        Ok(Self(index::snapshot(db)?))
    }

    /// Whether the track `id` can play; ids the catalog doesn't hold count as playable.
    pub(crate) fn track(&self, id: DbId) -> bool {
        self.0.track_available(id)
    }

    pub(crate) fn release(&self, id: DbId) -> bool {
        self.0.release_available(id)
    }

    pub(crate) fn artist(&self, id: DbId) -> bool {
        self.0.artist_available(id)
    }

    pub(crate) fn genre(&self, id: DbId) -> bool {
        self.0.genre_available(id)
    }
}

/// Each of `ids` found in `found`, in order, with its availability as `available` reads it from
/// the current snapshot.
pub(crate) fn listed<T>(
    db: &impl DbAccess,
    ids: &[DbId],
    mut found: HashMap<DbId, T>,
    available: impl Fn(&Snapshot, DbId) -> bool,
) -> anyhow::Result<Vec<Listed<T>>> {
    let index = index::snapshot(db)?;
    Ok(ids
        .iter()
        .filter_map(|id| {
            Some(Listed {
                item: found.remove(id)?,
                available: available(&index, *id),
            })
        })
        .collect())
}

/// Each group of `groups` with its items' availability, as `available` reads it from the current
/// snapshot by each item's id.
pub(crate) fn listed_groups<T>(
    db: &impl DbAccess,
    groups: HashMap<DbId, Vec<T>>,
    id_of: impl Fn(&T) -> Option<DbId>,
    available: impl Fn(&Snapshot, DbId) -> bool,
) -> anyhow::Result<HashMap<DbId, Vec<Listed<T>>>> {
    let index = index::snapshot(db)?;
    Ok(groups
        .into_iter()
        .map(|(owner, items)| {
            let items = items
                .into_iter()
                .map(|item| Listed {
                    available: id_of(&item).is_none_or(|id| available(&index, id)),
                    item,
                })
                .collect();
            (owner, items)
        })
        .collect())
}

/// Who a catalog query runs for.
#[derive(Clone, Debug)]
pub(crate) enum Viewer {
    /// Server-side work, which sees every library and has no user.
    System,
    User {
        principal: Principal,
        user_db_id: DbId,
        playlists: PlaylistView,
    },
}

impl Viewer {
    /// A viewer for `principal`, verified in the caller's read or write.
    pub(crate) fn user(
        db: &impl lyra_db::DbAccess,
        principal: Principal,
    ) -> Result<Self, AuthError> {
        let user_db_id = principal.require(db)?;
        Ok(Self::User {
            principal,
            user_db_id,
            playlists: PlaylistView::Role,
        })
    }

    /// [`Viewer::user`] seeing playlists as a listener whatever its role, as plugins do.
    pub(crate) fn listener(
        db: &impl lyra_db::DbAccess,
        principal: Principal,
    ) -> Result<Self, AuthError> {
        let user_db_id = principal.require(db)?;
        Ok(Self::User {
            principal,
            user_db_id,
            playlists: PlaylistView::Listener,
        })
    }

    /// A viewer for `principal`, or the system without one.
    pub(crate) fn of(
        db: &impl lyra_db::DbAccess,
        principal: Option<Principal>,
    ) -> Result<Self, AuthError> {
        principal.map_or(Ok(Self::System), |principal| Self::user(db, principal))
    }

    /// The user a user-dependent filter or key reads, which a system query does not have.
    pub(crate) fn user_db_id(&self, needed_by: &str) -> Result<DbId, CatalogError> {
        match self {
            Self::User { user_db_id, .. } => Ok(*user_db_id),
            Self::System => Err(CatalogError::Invalid(format!(
                "{needed_by} needs a user; this query runs without one"
            ))),
        }
    }

    /// The user principal whose libraries limit what the viewer sees, or `None` when the viewer
    /// sees every library.
    pub(crate) fn restricted(&self) -> Option<&Principal> {
        match self {
            Self::User { principal, .. }
                if !principal.permissions.contains(&lyra_db::Permission::Admin) =>
            {
                Some(principal)
            }
            _ => None,
        }
    }

    /// Whether the viewer sees every release.
    pub(crate) fn sees_everything(&self) -> bool {
        self.restricted().is_none()
    }

    /// Whether the viewer reads entries with their `full_path`: only a user who manages libraries.
    pub(crate) fn sees_entry_paths(&self) -> bool {
        match self {
            Self::User { principal, .. } => lyra_db::roles::has_permission(
                &principal.permissions,
                lyra_db::Permission::ManageLibraries,
            ),
            Self::System => false,
        }
    }

    /// The viewer's libraries, or `None` when the viewer sees every library.
    pub(crate) fn visible_libraries(
        &self,
        db: &impl lyra_db::DbAccess,
    ) -> anyhow::Result<Option<Vec<DbId>>> {
        let Some(principal) = self.restricted() else {
            return Ok(None);
        };
        Ok(Some(lyra_db::libraries::db_ids_for_public_ids(
            db,
            &principal.accessible_library_ids,
        )?))
    }

    /// Whether the viewer can see `entity_db_id`, which is visible through the libraries it
    /// belongs to.
    pub(crate) fn sees_entity(
        &self,
        db: &impl lyra_db::DbAccess,
        entity_db_id: DbId,
    ) -> anyhow::Result<bool> {
        match self.restricted() {
            None => Ok(true),
            Some(principal) => {
                crate::services::auth::access::entity_accessible(db, principal, entity_db_id)
            }
        }
    }

    /// Whether the viewer can see `node_db_id`, by the rule for its type. A missing node is
    /// unseen; a graph search from it would fail.
    pub(crate) fn sees(&self, db: &impl DbAccess, node_db_id: DbId) -> anyhow::Result<bool> {
        match lyra_db::graph::element_kind(db, node_db_id)?.as_deref() {
            None => Ok(false),
            Some("Artist") => self.sees_artist(db, node_db_id),
            Some("Playlist") => self.sees_playlist(db, node_db_id),
            Some("Entry") => {
                Ok(crate::services::entries::visible_entry(db, self, node_db_id)?.is_some())
            }
            Some("Genre") => Ok(self.sees_everything()
                || lookups::visible::<genres::Genres>(db, self, &[node_db_id])?
                    .contains(&node_db_id)),
            Some(_) => self.sees_entity(db, node_db_id),
        }
    }

    /// The nodes of `node_db_ids` the viewer can see, in order.
    pub(crate) fn visible(
        &self,
        db: &impl DbAccess,
        node_db_ids: impl IntoIterator<Item = DbId>,
    ) -> anyhow::Result<Vec<DbId>> {
        let mut visible = Vec::new();
        for node_db_id in node_db_ids {
            if self.sees(db, node_db_id)? {
                visible.push(node_db_id);
            }
        }
        Ok(visible)
    }

    /// Whether the viewer can see `playlist_db_id`, by its [`PlaylistView`].
    pub(crate) fn sees_playlist(
        &self,
        db: &impl lyra_db::DbAccess,
        playlist_db_id: DbId,
    ) -> anyhow::Result<bool> {
        match self {
            Self::System => Ok(true),
            Self::User {
                principal,
                user_db_id,
                playlists,
            } => playlists.sees(db, principal, *user_db_id, playlist_db_id),
        }
    }

    /// Whether the viewer can see `artist_db_id`, which is visible through its releases.
    pub(crate) fn sees_artist(
        &self,
        db: &impl lyra_db::DbAccess,
        artist_db_id: DbId,
    ) -> anyhow::Result<bool> {
        match self.restricted() {
            None => Ok(true),
            Some(principal) => {
                crate::services::auth::access::artist_accessible(db, principal, artist_db_id)
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Direction {
    Ascending,
    Descending,
}

impl Direction {
    pub(crate) fn parse(raw: &str) -> Result<Self, CatalogError> {
        if raw.eq_ignore_ascii_case("ascending") {
            Ok(Self::Ascending)
        } else if raw.eq_ignore_ascii_case("descending") {
            Ok(Self::Descending)
        } else {
            Err(CatalogError::Invalid(format!(
                "unsupported sort order: {raw}. Supported orders: ascending, descending"
            )))
        }
    }

    pub(crate) fn apply(self, ordering: Ordering) -> Ordering {
        match self {
            Self::Ascending => ordering,
            Self::Descending => ordering.reverse(),
        }
    }
}

/// Sort keys in priority order, each with its own direction.
pub(crate) type SortSpec<K> = Vec<(K, Direction)>;

pub(crate) struct Page<T> {
    pub(crate) items: Vec<T>,
    pub(crate) total: u64,
    pub(crate) offset: u64,
}

/// The kind of owner an artist credit is on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CreditRole {
    /// A credit on a track.
    Track,
    /// A credit on a release.
    Release,
    /// A credit on either.
    Any,
}

impl CreditRole {
    /// Every role and the token that names it.
    pub(crate) const KEYS: &'static [(&'static str, Self)] = &[
        ("track", Self::Track),
        ("release", Self::Release),
        ("any", Self::Any),
    ];

    pub(crate) fn parse(raw: &str) -> Result<Self, CatalogError> {
        Self::KEYS
            .iter()
            .find(|(token, _)| *token == raw)
            .map(|(_, role)| *role)
            .ok_or_else(|| {
                let supported = Self::KEYS
                    .iter()
                    .map(|(token, _)| *token)
                    .collect::<Vec<_>>()
                    .join(", ");
                CatalogError::Invalid(format!(
                    "unsupported credit role: {raw}. Supported roles: {supported}"
                ))
            })
    }
}

/// The credit types a credit filter counts: those in `only`, when given, and none in `excluding`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct CreditTypeFilter {
    pub(crate) only: Option<Vec<CreditType>>,
    pub(crate) excluding: Vec<CreditType>,
}

impl CreditTypeFilter {
    pub(crate) fn allows(&self, credit_type: CreditType) -> bool {
        self.only
            .as_ref()
            .is_none_or(|only| only.contains(&credit_type))
            && !self.excluding.contains(&credit_type)
    }

    /// Whether every credit type counts.
    pub(crate) fn is_unfiltered(&self) -> bool {
        self.only.is_none() && self.excluding.is_empty()
    }

    /// Whether no credit type counts.
    pub(crate) fn allows_none(&self) -> bool {
        self.only.as_ref().is_some_and(|only| {
            only.iter()
                .all(|credit_type| self.excluding.contains(credit_type))
        })
    }
}

/// Entities credited to any of `artists` in `role`, less those credited to them in `excluding`.
/// Only credits of a type `credit_types` allows count, in either role.
#[derive(Clone, Debug)]
pub(crate) struct ArtistCredit {
    pub(crate) artists: Vec<DbId>,
    pub(crate) role: CreditRole,
    pub(crate) excluding: Option<CreditRole>,
    pub(crate) credit_types: CreditTypeFilter,
}

impl ArtistCredit {
    /// Entities credited to any of `artists` in either role, by credits of any type.
    pub(crate) fn any(artists: Vec<DbId>) -> Self {
        Self {
            artists,
            role: CreditRole::Any,
            excluding: None,
            credit_types: CreditTypeFilter::default(),
        }
    }

    /// The slots the filter keeps, given the slots `reach` takes a single role's credited owners
    /// to: track slots for [`CreditRole::Track`], release slots for [`CreditRole::Release`].
    pub(crate) fn reach(&self, cx: &Context<'_>, reach: impl Fn(Bits, CreditRole) -> Bits) -> Bits {
        let index = &cx.index;
        let links = cx.links();
        let artists = index.artists.slots(&self.artists);
        let types = &self.credit_types;
        // The owners of the artists' credits in `role`, either a track or a release, reading
        // each owner's credits only when a type is filtered.
        let owners = |role| {
            let len = match role {
                CreditRole::Track => index.tracks.len(),
                _ => index.releases.len(),
            };
            if types.allows_none() {
                return Bits::empty(len);
            }
            let owners = match role {
                CreditRole::Track => links.tracks_of_artists(&artists),
                _ => links.releases_of_artists(&artists),
            };
            if types.is_unfiltered() {
                return owners;
            }
            Bits::of(
                len,
                owners.iter().filter(|owner| {
                    let credits = match role {
                        CreditRole::Track => links.track_credits(*owner),
                        _ => links.release_credits(*owner),
                    };
                    credits.iter().any(|credit| {
                        artists.contains(credit.artist) && types.allows(credit.credit_type)
                    })
                }),
            )
        };
        let reach_role = |role| match role {
            CreditRole::Any => {
                let mut reached = reach(owners(CreditRole::Track), CreditRole::Track);
                reached.or(&reach(owners(CreditRole::Release), CreditRole::Release));
                reached
            }
            role => reach(owners(role), role),
        };
        let mut matching = reach_role(self.role);
        if let Some(excluding) = self.excluding {
            matching.and_not(&reach_role(excluding));
        }
        matching
    }
}

/// The release slots within the viewer's libraries, narrowed to `library`, to `releases` and to
/// releases in any of `genres` when each is given, or `None` when nothing narrows them. Ids that
/// name nothing are dropped. A viewer of every library gets `None` without those filters even
/// when the query asks for availability, which callers apply through the scope, so the tracks on
/// no release stay within reach.
pub(crate) fn scoped_releases(
    cx: &Context<'_>,
    library: Option<DbId>,
    releases: Option<&[DbId]>,
    genres: &[DbId],
) -> Option<Bits> {
    let index = &cx.index;
    let links = cx.links();
    let mut scoped = cx
        .scope
        .limits_libraries()
        .then(|| cx.scope.releases.clone());
    let mut restrict = |bits: Bits| match &mut scoped {
        Some(scoped) => scoped.and(&bits),
        None => scoped = Some(bits),
    };
    if let Some(library) = library {
        restrict(links.releases_of_library(library));
    }
    if let Some(releases) = releases {
        restrict(index.releases.slots(releases));
    }
    if !genres.is_empty() {
        restrict(links.releases_of_genres(&index.genres.slots(genres)));
    }
    scoped
}

/// What an entity's tracks add up to.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct TrackTotals {
    pub(crate) track_count: u64,
    pub(crate) total_duration: u64,
    pub(crate) listen_count: u64,
    pub(crate) last_played_at: Option<u64>,
}

/// Totals over each owner's track slots, by owner. Listens are read only when asked for.
pub(crate) fn track_totals(
    cx: &Context<'_>,
    tracks_by_owner: &[(u32, Vec<u32>)],
    listens: bool,
) -> Result<std::collections::HashMap<u32, TrackTotals>, CatalogError> {
    let index = &cx.index;
    let listens = if listens {
        let tracks = tracks_by_owner
            .iter()
            .flat_map(|(_, tracks)| tracks)
            .map(|track| index.tracks.id(*track));
        Some(cx.listen_totals(tracks, "listen sort keys")?)
    } else {
        None
    };
    Ok(tracks_by_owner
        .iter()
        .map(|(owner, tracks)| {
            let mut totals = TrackTotals {
                track_count: tracks.len() as u64,
                ..TrackTotals::default()
            };
            for track in tracks {
                let duration = index.track.duration[*track as usize];
                if duration != index::MISSING {
                    totals.total_duration = totals.total_duration.saturating_add(duration);
                }
                if let Some(total) = listens
                    .as_ref()
                    .and_then(|listens| listens.get(index.tracks.id(*track)))
                {
                    totals.listen_count = totals.listen_count.saturating_add(total.count);
                    totals.last_played_at =
                        totals.last_played_at.max(Some(total.last_played_at_ms));
                }
            }
            (*owner, totals)
        })
        .collect())
}

/// A column of one total for each of `slots`, computing the totals over the tracks `tracks_of`
/// gives each.
pub(crate) fn totals_column<'a>(
    cx: &Context<'_>,
    table: &Table,
    slots: &[u32],
    listens: bool,
    tracks_of: impl Fn(u32) -> Vec<u32>,
    value: impl Fn(&TrackTotals) -> Option<u64>,
) -> Result<Column<'a>, CatalogError> {
    let owners = slots
        .iter()
        .map(|slot| (*slot, tracks_of(*slot)))
        .collect::<Vec<_>>();
    let totals = track_totals(cx, &owners, listens)?;
    Ok(Column::computed(table.len(), slots, |slot| {
        value(&totals.get(&slot).copied().unwrap_or_default())
    }))
}

/// The viewer's rating of each of `slots`, or with `rated_at` when they last set it.
pub(crate) fn ratings_column<'a>(
    cx: &Context<'_>,
    table: &Table,
    slots: &[u32],
    rated_at: bool,
) -> Result<Column<'a>, CatalogError> {
    let user = cx.viewer.user_db_id("rating sort keys")?;
    let ids = slots.iter().map(|slot| table.id(*slot)).collect::<Vec<_>>();
    let ratings = lyra_db::ratings::values_for_targets(&cx.db, user, &ids)?
        .into_iter()
        .filter_map(|(id, edge)| {
            let value = if rated_at {
                u64::try_from(edge.updated_at_ms).ok()?
            } else {
                u64::from(edge.value.get())
            };
            Some((table.slot(id)?, value))
        })
        .collect::<std::collections::HashMap<_, _>>();
    Ok(Column::computed(table.len(), slots, |slot| {
        ratings.get(&slot).copied()
    }))
}

/// When the viewer first favorited each of `slots`, a favorite of `kind`.
pub(crate) fn favorited_at_column<'a>(
    cx: &Context<'_>,
    table: &Table,
    slots: &[u32],
    kind: lyra_db::favorites::FavoriteKind,
) -> Result<Column<'a>, CatalogError> {
    let user = cx.viewer.user_db_id("the favorited_at sort key")?;
    let favorited = if slots.is_empty() {
        std::collections::HashMap::new()
    } else {
        lyra_db::favorites::first_favorited_at(&cx.db, user, kind)?
            .into_iter()
            .filter_map(|(id, ms)| Some((table.slot(id)?, u64::try_from(ms).ok()?)))
            .collect()
    };
    Ok(Column::computed(table.len(), slots, |slot| {
        favorited.get(&slot).copied()
    }))
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum CatalogError {
    #[error("{0}")]
    Invalid(String),
    #[error(transparent)]
    Auth(#[from] AuthError),
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

impl From<agdb::DbError> for CatalogError {
    fn from(error: agdb::DbError) -> Self {
        Self::Internal(error.into())
    }
}
