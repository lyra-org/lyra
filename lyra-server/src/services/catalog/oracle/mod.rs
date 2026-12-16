// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! The scanning pipeline the index replaced, reading every candidate from the database, kept to
//! check the index against. Search follows the index's rules, matched text by text.

use crate::services::auth::access;
use lyra_db::DbAccess;

mod artists;
mod compare;
mod genres;
mod releases;
mod tracks;

pub(super) use std::{
    cmp::Ordering,
    collections::{
        HashMap,
        HashSet,
    },
};

pub(super) use agdb::{
    DbAny,
    DbId,
    QueryBuilder,
};

pub(super) use super::{
    ArtistCredit,
    CatalogError,
    CreditRole,
    CreditTypeFilter,
    Direction,
    PersonalFilter,
    SortSpec,
    Viewer,
    artists::{
        ArtistFilter,
        ArtistKey,
        Artists,
    },
    genres::{
        GenreFilter,
        GenreKey,
        Genres,
    },
    pipeline::{
        Catalog,
        KeyKind,
        Match,
        Query,
        ShuffleUnit,
        SortKey,
        shuffle,
    },
    releases::{
        ReleaseFilter,
        ReleaseKey,
        Releases,
    },
    tracks::{
        TrackFilter,
        TrackKey,
        Tracks,
        YearRange,
    },
};
pub(super) use crate::services::search::{
    self,
    Needle,
    Tier,
};
pub(super) use lyra_db::{
    CreditType,
    Release,
    Track,
    favorites::FavoriteKind,
};

pub(crate) trait Old: Catalog {
    fn old_candidates(
        db: &impl DbAccess,
        viewer: &Viewer,
        filter: &Self::Filter,
    ) -> Result<Vec<DbId>, CatalogError>;

    fn old_rows(
        db: &impl DbAccess,
        viewer: &Viewer,
        filter: &Self::Filter,
        ids: Vec<DbId>,
        keys: &[Self::Key],
    ) -> Result<Vec<Row>, CatalogError>;

    /// The chains the random key keeps together: those on releases the viewer sees.
    fn old_shuffle_units(
        _db: &impl DbAccess,
        _viewer: &Viewer,
        _ids: &[DbId],
    ) -> anyhow::Result<HashMap<DbId, ShuffleUnit>> {
        Ok(HashMap::new())
    }
}

trait OldCredit {
    fn matching(
        &self,
        db: &impl DbAccess,
        reach: impl Fn(HashSet<DbId>, CreditRole) -> anyhow::Result<HashSet<DbId>>,
    ) -> anyhow::Result<HashSet<DbId>>;
}

impl OldCredit for ArtistCredit {
    /// The entities the filter keeps, given the entities `reach` takes a single role's credited
    /// owners to.
    fn matching(
        &self,
        db: &impl DbAccess,
        reach: impl Fn(HashSet<DbId>, CreditRole) -> anyhow::Result<HashSet<DbId>>,
    ) -> anyhow::Result<HashSet<DbId>> {
        let artists = lyra_db::graph::existing_ids(db, &self.artists, "Artist")?;
        let types = &self.credit_types;
        let typed = if types.only.is_some() || !types.excluding.is_empty() {
            let mut owners = HashSet::new();
            for artist in &artists {
                for link in lyra_db::credits::links_to_artist(db, *artist)? {
                    let credit_type = link.credit.credit_type;
                    if types
                        .only
                        .as_ref()
                        .is_none_or(|only| only.contains(&credit_type))
                        && !types.excluding.contains(&credit_type)
                    {
                        owners.insert(link.owner_id);
                    }
                }
            }
            Some(owners)
        } else {
            None
        };
        let owners = |role| -> anyhow::Result<HashSet<DbId>> {
            let mut owners = match role {
                CreditRole::Track => credited_owners::<Track>(db, &artists)?,
                _ => credited_owners::<Release>(db, &artists)?,
            };
            if let Some(typed) = &typed {
                owners.retain(|owner| typed.contains(owner));
            }
            Ok(owners)
        };
        let reach_role = |role| -> anyhow::Result<HashSet<DbId>> {
            match role {
                CreditRole::Any => {
                    let mut reached = reach(owners(CreditRole::Track)?, CreditRole::Track)?;
                    reached.extend(reach(owners(CreditRole::Release)?, CreditRole::Release)?);
                    Ok(reached)
                }
                role => reach(owners(role)?, role),
            }
        };
        let mut matching = reach_role(self.role)?;
        if let Some(excluding) = self.excluding {
            let excluded = reach_role(excluding)?;
            matching.retain(|id| !excluded.contains(id));
        }
        Ok(matching)
    }
}

/// The releases in the viewer's libraries, or `None` when the viewer sees every release.
fn visible_releases(viewer: &Viewer, db: &impl DbAccess) -> anyhow::Result<Option<HashSet<DbId>>> {
    let Some(principal) = viewer.restricted() else {
        return Ok(None);
    };
    let mut releases = HashSet::new();
    for library in lyra_db::libraries::db_ids_for_public_ids(db, &principal.accessible_library_ids)?
    {
        releases.extend(lyra_db::graph::neighbor_ids(db, library, "Release")?);
    }
    Ok(Some(releases))
}

/// Whether the viewer can see every one of `libraries`.
fn sees_libraries(viewer: &Viewer, db: &impl DbAccess, libraries: &[DbId]) -> anyhow::Result<bool> {
    let Some(principal) = viewer.restricted() else {
        return Ok(true);
    };
    let accessible =
        lyra_db::libraries::db_ids_for_public_ids(db, &principal.accessible_library_ids)?;
    Ok(libraries.iter().all(|library| accessible.contains(library)))
}

/// The releases the viewer can see, narrowed to `library`, to `releases` and to releases in any
/// of `genres` when each is given. Ids that name nothing are dropped.
pub(crate) fn scoped_releases(
    db: &impl DbAccess,
    viewer: &Viewer,
    library: Option<DbId>,
    releases: Option<&[DbId]>,
    genres: &[DbId],
) -> anyhow::Result<Candidates> {
    let mut scoped = Candidates::default();
    let libraries = match library {
        Some(library) => Some(lyra_db::graph::existing_ids(db, &[library], "Library")?),
        None => None,
    };
    // The visible releases are those of the viewer's libraries, so a scope of libraries the
    // viewer can see already lies within them.
    let within_visible = match &libraries {
        Some(libraries) => sees_libraries(viewer, db, libraries)?,
        None => false,
    };
    if !within_visible && let Some(visible) = visible_releases(viewer, db)? {
        scoped.restrict(visible);
    }
    // A library the viewer may not see scopes to nothing.
    if let Some(libraries) = &libraries
        && !sees_libraries(viewer, db, libraries)?
    {
        scoped.restrict(Vec::new());
    }
    if let Some(libraries) = libraries {
        let mut library_releases = Vec::new();
        for library in libraries {
            library_releases.extend(lyra_db::graph::neighbor_ids(db, library, "Release")?);
        }
        scoped.restrict(library_releases);
    }
    if let Some(releases) = releases {
        scoped.restrict(lyra_db::graph::existing_ids(db, releases, "Release")?);
    }
    if !genres.is_empty() {
        let genres = lyra_db::graph::existing_ids(db, genres, "Genre")?;
        scoped.restrict(lyra_db::genres::release_ids_matching_genre_ids(
            db, &genres,
        )?);
    }
    Ok(scoped)
}

pub(crate) fn all_releases(db: &impl DbAccess) -> anyhow::Result<Vec<DbId>> {
    lyra_db::roots::member_ids(db, lyra_db::roots::Root::Releases)
}

/// The owners of kind `Owner` that credit any of `artists`.
pub(crate) fn credited_owners<Owner: agdb::DbType>(
    db: &impl DbAccess,
    artists: &[DbId],
) -> anyhow::Result<HashSet<DbId>> {
    let mut owners = HashSet::new();
    for artist in artists {
        owners.extend(lyra_db::credits::owner_ids_by_artist::<Owner>(
            db, *artist, 0, 0,
        )?);
    }
    Ok(owners)
}

pub(crate) fn tracks_of_releases(
    db: &impl DbAccess,
    releases: impl IntoIterator<Item = DbId>,
) -> anyhow::Result<HashSet<DbId>> {
    let mut tracks = HashSet::new();
    for release in releases {
        tracks.extend(lyra_db::graph::neighbor_ids(db, release, "Track")?);
    }
    Ok(tracks)
}

pub(crate) fn releases_of_tracks(
    db: &impl DbAccess,
    tracks: impl IntoIterator<Item = DbId>,
) -> anyhow::Result<HashSet<DbId>> {
    let mut releases = HashSet::new();
    for track in tracks {
        releases.extend(lyra_db::graph::inbound_neighbor_ids(db, track, "Release")?);
    }
    Ok(releases)
}

/// What an entity's tracks add up to.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct TrackTotals {
    pub(crate) track_count: u64,
    pub(crate) total_duration: u64,
    pub(crate) listen_count: u64,
    pub(crate) last_played_at: Option<u64>,
}

/// Totals over each owner's tracks. Durations and listens are read only when asked for.
pub(crate) fn track_totals(
    db: &impl DbAccess,
    viewer: &Viewer,
    tracks_by_owner: &HashMap<DbId, HashSet<DbId>>,
    durations: bool,
    listens: bool,
) -> Result<HashMap<DbId, TrackTotals>, CatalogError> {
    let tracks = tracks_by_owner
        .values()
        .flatten()
        .copied()
        .collect::<HashSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let durations = if durations {
        lyra_db::graph::select_fields(db, &tracks, &["duration_ms"])?
            .into_iter()
            .filter_map(|(id, fields)| Some((id, fields.number("duration_ms")?)))
            .collect()
    } else {
        HashMap::new()
    };
    let listens = if listens {
        let user = viewer.user_db_id("listen sort keys")?;
        lyra_db::listens::totals(db, user)?
    } else {
        HashMap::new()
    };
    Ok(tracks_by_owner
        .iter()
        .map(|(owner, tracks)| {
            let mut totals = TrackTotals {
                track_count: tracks.len() as u64,
                ..TrackTotals::default()
            };
            for track in tracks {
                if let Some(duration) = durations.get(track) {
                    totals.total_duration = totals.total_duration.saturating_add(*duration);
                }
                if let Some(total) = listens.get(track) {
                    totals.listen_count = totals.listen_count.saturating_add(total.count);
                    totals.last_played_at =
                        totals.last_played_at.max(Some(total.last_played_at_ms));
                }
            }
            (*owner, totals)
        })
        .collect())
}

/// The viewer's ratings of `ids`, read only when `wanted`.
pub(crate) fn ratings(
    db: &impl DbAccess,
    viewer: &Viewer,
    ids: &[DbId],
    wanted: bool,
) -> Result<HashMap<DbId, lyra_db::ratings::RatingEdge>, CatalogError> {
    if !wanted {
        return Ok(HashMap::new());
    }
    let user = viewer.user_db_id("rating sort keys")?;
    Ok(lyra_db::ratings::values_for_targets(db, user, ids)?)
}

/// When the viewer first favorited each favorite of `kind`, read only when `wanted`.
fn favorited_at(
    db: &impl DbAccess,
    viewer: &Viewer,
    ids: &[DbId],
    kind: FavoriteKind,
    wanted: bool,
) -> Result<HashMap<DbId, i64>, CatalogError> {
    if !wanted {
        return Ok(HashMap::new());
    }
    let user = viewer.user_db_id("the favorited_at sort key")?;
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    Ok(lyra_db::favorites::first_favorited_at(db, user, kind)?)
}

/// A stored Unix-millisecond timestamp as a sort value.
fn timestamp_value(ms: i64) -> Option<SortValue> {
    u64::try_from(ms).ok().map(SortValue::Number)
}

/// The rating filter as the scanning pipeline applied it.
fn restrict_rating(
    db: &impl DbAccess,
    viewer: &Viewer,
    rating: lyra_db::ratings::RatingFilter,
    candidates: &mut Candidates,
    all: impl FnOnce() -> anyhow::Result<Vec<DbId>>,
) -> Result<(), CatalogError> {
    use lyra_db::ratings::{
        RatingBounds,
        RatingFilter,
    };
    match rating {
        RatingFilter::Any => {}
        RatingFilter::Rated(bounds) => {
            let user = viewer.user_db_id("the rating filter")?;
            candidates.restrict(lyra_db::ratings::rated_target_ids(db, user, bounds)?);
        }
        RatingFilter::Unrated => {
            let user = viewer.user_db_id("the rating filter")?;
            let rated = lyra_db::ratings::rated_target_ids(db, user, RatingBounds::default())?;
            candidates.restrict_membership(rated, false, all)?;
        }
    }
    Ok(())
}

/// The tracks and releases a query asking for availability keeps.
pub(crate) struct Kept {
    pub(crate) tracks: HashSet<DbId>,
    pub(crate) releases: HashSet<DbId>,
}

/// What a query asking for `available` keeps, read track by track: the tracks that can play, or
/// can't, and the releases holding one of them, with a release of no tracks counting as
/// available. `None` when the query asks for neither.
pub(crate) fn kept(db: &impl DbAccess, available: Option<bool>) -> anyhow::Result<Option<Kept>> {
    let Some(available) = available else {
        return Ok(None);
    };
    let mut playable = HashMap::new();
    for track in lyra_db::roots::member_ids(db, lyra_db::roots::Root::Tracks)? {
        playable.insert(track, lyra_db::track_sources::track_available(db, track)?);
    }
    let tracks = playable
        .iter()
        .filter(|(_, plays)| **plays == available)
        .map(|(track, _)| *track)
        .collect();
    let mut releases = HashSet::new();
    for release in all_releases(db)? {
        let on = lyra_db::graph::neighbor_ids(db, release, "Track")?;
        let keeps = if available {
            on.is_empty() || on.iter().any(|track| playable[track])
        } else {
            on.iter().any(|track| !playable[track])
        };
        if keeps {
            releases.insert(release);
        }
    }
    Ok(Some(Kept { tracks, releases }))
}

/// The tag filter as the scanning pipeline applied it, keeping entities of `kind`.
fn restrict_tags(
    db: &impl DbAccess,
    viewer: &Viewer,
    tags: &[String],
    kind: &str,
    candidates: &mut Candidates,
) -> Result<(), CatalogError> {
    if tags.is_empty() {
        return Ok(());
    }
    let user = viewer.user_db_id("the tag filter")?;
    let mut tagged = Vec::new();
    for name in tags {
        tagged.extend(lyra_db::tags::get_targets_by_tag(db, user, name)?);
    }
    candidates.restrict(lyra_db::graph::existing_ids(db, &tagged, kind)?);
    Ok(())
}

/// The ids `matching` keeps, as the scanning pipeline found them.
fn matched<C: Old>(
    db: &impl DbAccess,
    viewer: &Viewer,
    matching: &Match<C>,
    kind: &str,
) -> Result<HashSet<DbId>, CatalogError> {
    let query = Query {
        matching: matching.clone(),
        sort: Vec::new(),
        seed: 0,
    };
    Ok(order(db, viewer, &query, kind, &mut Reads::default())?
        .into_iter()
        .collect())
}

/// A candidate id set built by intersection, where `None` stands for every entity.
#[derive(Default)]
pub(crate) struct Candidates(Option<HashSet<DbId>>);

impl Candidates {
    pub(crate) fn restrict(&mut self, ids: impl IntoIterator<Item = DbId>) {
        let ids = ids.into_iter();
        self.0 = Some(match self.0.take() {
            Some(current) => {
                let ids = ids.collect::<HashSet<_>>();
                current.into_iter().filter(|id| ids.contains(id)).collect()
            }
            None => ids.collect(),
        });
    }

    pub(crate) fn ids(&self) -> Option<&HashSet<DbId>> {
        self.0.as_ref()
    }

    /// Keeps the ids in `ids` when `wanted` is true, and the others when it is false.
    pub(crate) fn restrict_membership(
        &mut self,
        ids: HashSet<DbId>,
        wanted: bool,
        all: impl FnOnce() -> anyhow::Result<Vec<DbId>>,
    ) -> anyhow::Result<()> {
        if wanted {
            self.restrict(ids);
            return Ok(());
        }
        let remaining = match &self.0 {
            Some(current) => current
                .iter()
                .copied()
                .filter(|id| !ids.contains(id))
                .collect(),
            None => all()?.into_iter().filter(|id| !ids.contains(id)).collect(),
        };
        self.0 = Some(remaining);
        Ok(())
    }

    /// The final ids, reading every entity through `all` when nothing restricted them.
    pub(crate) fn resolve(
        self,
        exclude: &[DbId],
        all: impl FnOnce() -> anyhow::Result<Vec<DbId>>,
    ) -> anyhow::Result<Vec<DbId>> {
        let exclude = exclude.iter().copied().collect::<HashSet<_>>();
        let ids = match self.0 {
            Some(ids) => ids.into_iter().collect(),
            None => all()?,
        };
        Ok(ids.into_iter().filter(|id| !exclude.contains(id)).collect())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum SortValue {
    Number(u64),
    Text(String),
}

/// A candidate's names and the values of the requested field keys, in key order.
#[derive(Clone)]
pub(crate) struct Row {
    pub(crate) id: DbId,
    /// The display name, which search matches against.
    pub(crate) name: String,
    lower_name: String,
    /// The lowercase sort title, when the entity has one, which search also matches.
    sort_title: Option<String>,
    /// The order keys of the name and of the sort name.
    name_order: String,
    sort_order: String,
    pub(crate) values: Vec<Option<SortValue>>,
}

impl Row {
    /// A row with no values yet, sorting by `sort_title` when given and by `name` otherwise.
    pub(crate) fn new(id: DbId, name: String, sort_title: Option<&str>) -> Self {
        let name_order = search::order_key(&name);
        Self {
            id,
            lower_name: name.to_lowercase(),
            sort_order: sort_title.map_or_else(|| name_order.clone(), search::order_key),
            name_order,
            sort_title: sort_title.map(str::to_lowercase),
            name,
            values: Vec::new(),
        }
    }

    /// The lowercase sort name, which ties break on after the sort name's order key.
    fn lower_sort_name(&self) -> &str {
        self.sort_title.as_deref().unwrap_or(&self.lower_name)
    }

    /// The order key of the name.
    pub(crate) fn name_order(&self) -> &str {
        &self.name_order
    }

    /// The order key of the sort name, which name ranges bound.
    pub(crate) fn sort_order(&self) -> &str {
        &self.sort_order
    }
}

/// Whether the viewer sees the release or track, without the index under test.
fn walks_to(db: &impl DbAccess, viewer: &Viewer, id: DbId) -> anyhow::Result<bool> {
    match viewer.restricted() {
        Some(principal) => access::entity_accessible(db, principal, id),
        None => Ok(true),
    }
}

/// [`walks_to`] for an artist.
fn walks_to_artist(db: &impl DbAccess, viewer: &Viewer, id: DbId) -> anyhow::Result<bool> {
    match viewer.restricted() {
        Some(principal) => access::artist_accessible(db, principal, id),
        None => Ok(true),
    }
}

/// The texts a search reaches beyond an entity's names: an artist's or genre's aliases, a
/// release's artists, and a track's artists, release and release artists.
fn related_texts(
    db: &impl DbAccess,
    viewer: &Viewer,
    kind: &str,
    id: DbId,
) -> anyhow::Result<Vec<String>> {
    let artist_texts = |owners: &[DbId]| -> anyhow::Result<Vec<String>> {
        let mut texts = Vec::new();
        for artist in lyra_db::credits::credited_artist_ids(db, owners)? {
            if !walks_to_artist(db, viewer, artist)? {
                continue;
            }
            if let Some(artist) = lyra_db::artists::get_by_id(db, artist)? {
                texts.push(artist.artist_name);
                texts.extend(artist.sort_name);
                texts.extend(artist.scan_aliases);
            }
        }
        Ok(texts)
    };
    Ok(match kind {
        "Track" => {
            let releases = lyra_db::graph::inbound_neighbor_ids(db, id, "Release")?
                .into_iter()
                .map(|release| Ok((release, walks_to(db, viewer, release)?)))
                .filter_map(|seen: anyhow::Result<_>| match seen {
                    Ok((release, true)) => Some(Ok(release)),
                    Ok((_, false)) => None,
                    Err(error) => Some(Err(error)),
                })
                .collect::<anyhow::Result<Vec<_>>>()?;
            let mut texts = artist_texts(&[id])?;
            texts.extend(artist_texts(&releases)?);
            for release in releases {
                if let Some(release) = lyra_db::releases::get_by_id(db, release)? {
                    texts.push(release.release_title);
                    texts.extend(release.sort_title);
                }
            }
            texts
        }
        "Release" => artist_texts(&[id])?,
        "Artist" => lyra_db::artists::get_by_id(db, id)?
            .map(|artist| artist.scan_aliases)
            .unwrap_or_default(),
        "Genre" => db
            .exec(
                QueryBuilder::select()
                    .search()
                    .from(id)
                    .where_()
                    .neighbor()
                    .and()
                    .key("db_element_id")
                    .value("GenreAlias")
                    .query(),
            )?
            .elements
            .iter()
            .filter_map(|element| {
                element
                    .values
                    .iter()
                    .find(|kv| kv.key == "name".into())
                    .and_then(|kv| kv.value.string().ok().cloned())
            })
            .collect(),
        _ => Vec::new(),
    })
}

/// Whether a release is among the `visible` ones, where `None` stands for every release.
fn seen(visible: &Option<HashSet<DbId>>, release: DbId) -> bool {
    visible
        .as_ref()
        .is_none_or(|visible| visible.contains(&release))
}

/// How `row` matches `needle`, matched text by text: the best tier its name or sort name
/// reaches, or [`Tier::Related`] when the words match only across all its texts.
fn tier(
    db: &impl DbAccess,
    viewer: &Viewer,
    kind: &str,
    needle: &Needle,
    row: &Row,
    sort_title: Option<&str>,
    related: &mut HashMap<DbId, Vec<String>>,
) -> anyhow::Result<Option<(Tier, usize, bool)>> {
    let words = needle.words().len();
    let sort_title = sort_title.filter(|sort| search::fold(sort) != search::fold(&row.name));
    let name = needle.score(&row.name);
    let sort_name = sort_title.and_then(|sort| needle.score(sort));
    if let Some(best) = name.max(sort_name) {
        return Ok(Some((best, words, name == Some(best))));
    }
    if words == 0 {
        return Ok(None);
    }
    let holds = |text: &str, word: &search::Word| {
        let mut found = false;
        search::words(&search::fold(text), |text_word| {
            found = found || word.matches(text_word);
        });
        found
    };
    let mut own = vec![row.name.clone()];
    own.extend(sort_title.map(str::to_string));
    let related = match related.entry(row.id) {
        std::collections::hash_map::Entry::Occupied(texts) => texts.into_mut(),
        std::collections::hash_map::Entry::Vacant(slot) => {
            slot.insert(related_texts(db, viewer, kind, row.id)?)
        }
    };
    let mut own_words = 0;
    for word in needle.words() {
        if own.iter().any(|text| holds(text, word)) {
            own_words += 1;
        } else if !related.iter().any(|text| holds(text, word)) {
            return Ok(None);
        }
    }
    let tier = if own_words > 0 {
        Tier::Partial
    } else {
        Tier::Related
    };
    Ok(Some((tier, own_words, false)))
}

struct Entry {
    row: Row,
    unit: ShuffleUnit,
    tier: Tier,
    own_words: usize,
    by_name: bool,
}

/// Every matching id in order, as the scanning pipeline found them.
/// What the pipeline read for one viewer and filter, kept across queries that differ only in
/// search and sort, since the catalog does not change between them.
#[derive(Default)]
pub(crate) struct Reads {
    candidates: Option<Vec<DbId>>,
    rows: HashMap<Vec<usize>, Vec<Row>>,
    related: HashMap<DbId, Vec<String>>,
}

/// `reads` must come from queries for the same viewer and filter.
pub(crate) fn order<C: Old>(
    db: &impl DbAccess,
    viewer: &Viewer,
    query: &Query<C>,
    kind: &str,
    reads: &mut Reads,
) -> Result<Vec<DbId>, CatalogError> {
    let needle = query.matching.search.as_deref().and_then(Needle::parse);
    let sort = if !query.sort.is_empty() {
        query.sort.clone()
    } else if needle.is_some() {
        vec![(C::Key::RELEVANCE, Direction::Ascending)]
    } else {
        C::default_sort(&query.matching.filter)
    };
    let mut fields = Vec::new();
    let columns = sort
        .iter()
        .map(|(key, _)| {
            (key.kind() == KeyKind::Field).then(|| {
                fields
                    .iter()
                    .position(|field| field == key)
                    .unwrap_or_else(|| {
                        fields.push(*key);
                        fields.len() - 1
                    })
            })
        })
        .collect::<Vec<_>>();
    let ids = match &reads.candidates {
        Some(ids) => ids.clone(),
        None => reads
            .candidates
            .insert(C::old_candidates(db, viewer, &query.matching.filter)?)
            .clone(),
    };
    let positions = fields.iter().map(|key| key.position()).collect::<Vec<_>>();
    let rows = match reads.rows.get(&positions) {
        Some(rows) => rows.clone(),
        None => {
            let rows = C::old_rows(db, viewer, &query.matching.filter, ids, &fields)?;
            reads.rows.insert(positions, rows.clone());
            rows
        }
    };
    // A name that folds away matches nothing, as a search that does.
    let name = query
        .matching
        .name
        .as_deref()
        .map(|name| search::key(&search::fold(name)));
    let related = &mut reads.related;
    let mut entries = Vec::new();
    for row in rows {
        if !query.matching.names.contains(row.sort_order()) {
            continue;
        }
        if name
            .as_ref()
            .is_some_and(|name| name.is_empty() || search::key(&search::fold(&row.name)) != *name)
        {
            continue;
        }
        let (tier, own_words, by_name) = match &needle {
            Some(needle) => {
                let sort_title = row.sort_title.clone();
                match tier(
                    db,
                    viewer,
                    kind,
                    needle,
                    &row,
                    sort_title.as_deref(),
                    related,
                )? {
                    Some(found) => found,
                    None => continue,
                }
            }
            None => (Tier::Related, 0, false),
        };
        entries.push(Entry {
            unit: ShuffleUnit {
                id: row.id,
                place: 0,
            },
            row,
            tier,
            own_words,
            by_name,
        });
    }
    if sort.iter().any(|(key, _)| key.kind() == KeyKind::Random) {
        let ids = entries.iter().map(|entry| entry.row.id).collect::<Vec<_>>();
        let units = C::old_shuffle_units(db, viewer, &ids)?;
        for entry in &mut entries {
            if let Some(&unit) = units.get(&entry.row.id) {
                entry.unit = unit;
            }
        }
    }
    entries.sort_by(|a, b| compare(a, b, &sort, &columns, query.seed));
    Ok(entries.into_iter().map(|entry| entry.row.id).collect())
}

fn compare<K: SortKey>(
    a: &Entry,
    b: &Entry,
    sort: &SortSpec<K>,
    columns: &[Option<usize>],
    seed: u64,
) -> Ordering {
    for ((key, direction), column) in sort.iter().zip(columns) {
        let ordering = match (key.kind(), column) {
            (KeyKind::Relevance, _) => direction.apply(
                b.tier
                    .cmp(&a.tier)
                    .then_with(|| b.own_words.cmp(&a.own_words))
                    .then_with(|| b.by_name.cmp(&a.by_name)),
            ),
            // A unit keeps its place order whichever way the units run.
            (KeyKind::Random, _) => direction
                .apply(
                    shuffle(seed, a.unit.id)
                        .cmp(&shuffle(seed, b.unit.id))
                        .then_with(|| a.unit.id.0.cmp(&b.unit.id.0)),
                )
                .then_with(|| a.unit.place.cmp(&b.unit.place)),
            (KeyKind::Id, _) => direction.apply(a.row.id.0.cmp(&b.row.id.0)),
            (KeyKind::Field, Some(column)) => compare_values(
                &a.row.values[*column],
                &b.row.values[*column],
                *direction,
                key.missing_first(),
            ),
            (KeyKind::Field, None) => unreachable!("field keys always have a column"),
        };
        if ordering != Ordering::Equal {
            return ordering;
        }
    }

    a.row
        .sort_order()
        .cmp(b.row.sort_order())
        .then_with(|| a.row.lower_sort_name().cmp(b.row.lower_sort_name()))
        .then_with(|| a.row.lower_name.cmp(&b.row.lower_name))
        .then_with(|| a.row.name.cmp(&b.row.name))
        .then_with(|| a.row.id.0.cmp(&b.row.id.0))
}

fn compare_values(
    a: &Option<SortValue>,
    b: &Option<SortValue>,
    direction: Direction,
    missing_first: bool,
) -> Ordering {
    let missing = if missing_first {
        Ordering::Less
    } else {
        Ordering::Greater
    };
    match (a, b) {
        (Some(a), Some(b)) => direction.apply(a.cmp(b)),
        (None, Some(_)) => missing,
        (Some(_), None) => missing.reverse(),
        (None, None) => Ordering::Equal,
    }
}
