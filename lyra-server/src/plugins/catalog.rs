// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! The Luau side of catalog queries, shared by the catalog modules.

use lyra_db::DbAccess;

use std::collections::{
    BTreeMap,
    BTreeSet,
    HashMap,
};

use agdb::DbId;
use harmony_luau as luau;
#[cfg(feature = "docgen")]
use harmony_luau::{
    FieldDescriptor,
    LuauType,
    LuauTypeInfo,
    TypeAliasDescriptor,
};
use lyra_db::{
    CreditType,
    ratings::{
        InvalidRatingFilter,
        RatingFilter,
        RatingValue,
    },
};
use serde::Serialize;

use crate::{
    plugins::{
        args,
        db::ViewerDb,
        ids::Resolved,
        scopes::Scope,
    },
    services::{
        self,
        catalog::{
            ArtistCredit,
            CatalogError,
            CreditRole,
            CreditTypeFilter,
            Direction,
            Match,
            NameRange,
            Page,
            PersonalData,
            PersonalFilter,
            Query,
            Viewer,
            artists::ArtistFilter,
            facets::Dated,
            genres::GenreFilter,
            pipeline::{
                Catalog,
                SortKey,
            },
            releases::ReleaseFilter,
            tracks::TrackFilter,
        },
    },
};

pub(crate) fn error(error: CatalogError) -> luau::Error {
    match error {
        CatalogError::Auth(error) => crate::plugins::errors::auth_error(error),
        error => crate::plugins::runtime_error(error),
    }
}

/// The personal data whose scopes the calling plugin declares. Filtering or sorting by a
/// viewer's bookmarks, favorites, listens, ratings or tags, or listing their tags, reads them, so
/// a query needs the scope that gates them, as if it used that module.
pub(crate) struct PersonalScopes(BTreeSet<PersonalData>);

impl luau::FromCallFrame for PersonalScopes {
    fn from_call_frame(vm: &luau::Vm, context: &luau::CallContext) -> luau::runtime::Result<Self> {
        let require = vm.data().get::<harmony_core::luau::RequireRuntime>()?;
        Ok(Self(
            [
                PersonalData::Bookmarks,
                PersonalData::Favorites,
                PersonalData::Listens,
                PersonalData::Ratings,
                PersonalData::Tags,
            ]
            .into_iter()
            .filter(|data| require.allows(&context.origin, scope_of(*data).def().id))
            .collect(),
        ))
    }
}

impl PersonalScopes {
    /// Raises when `query` reads personal data whose scope the caller lacks.
    pub(crate) fn check<C: Catalog>(&self, query: &Query<C>) -> luau::runtime::Result<()> {
        self.check_reads(query.personal())
    }

    /// Raises when the caller lacks the scope of any of `reads`.
    pub(crate) fn check_reads(
        &self,
        reads: impl IntoIterator<Item = PersonalData>,
    ) -> luau::runtime::Result<()> {
        reads.into_iter().try_for_each(|data| self.require(data))
    }

    /// Raises when the caller lacks the scope that gates `data`.
    pub(crate) fn require(&self, data: PersonalData) -> luau::runtime::Result<()> {
        if self.0.contains(&data) {
            return Ok(());
        }
        Err(crate::plugins::runtime_error(format!(
            "reading the caller's {} requires the {} scope",
            match data {
                PersonalData::Bookmarks => "bookmarks",
                PersonalData::Favorites => "favorites",
                PersonalData::Listens => "listens",
                PersonalData::Ratings => "ratings",
                PersonalData::Tags => "tags",
            },
            scope_of(data).def().id,
        )))
    }
}

fn scope_of(data: PersonalData) -> Scope {
    match data {
        PersonalData::Bookmarks => Scope::Bookmarks,
        PersonalData::Favorites => Scope::Favorites,
        PersonalData::Listens => Scope::Listens,
        PersonalData::Ratings => Scope::Ratings,
        PersonalData::Tags => Scope::Tags,
    }
}

/// A query read from the fields every catalog shares, with the page bounds.
pub(crate) struct PagedQuery<C: Catalog> {
    pub(crate) query: Query<C>,
    pub(crate) offset: u64,
    pub(crate) limit: Option<u64>,
    ids: QueryIds,
}

impl<C: Catalog> PagedQuery<C>
where
    C::Filter: IdFilter,
{
    /// Sets the filter's ids, resolved in the read the query is part of.
    pub(crate) fn resolve_ids(&mut self, db: &impl DbAccess) -> luau::runtime::Result<()> {
        let ids = std::mem::take(&mut self.ids).resolve(db)?;
        self.query.matching.filter.apply(ids);
        Ok(())
    }
}

/// A match nested in another query or read on its own, with the ids its filter names, read
/// apart from the rest so they resolve in the read it is part of.
pub(crate) struct PendingMatch<C: Catalog> {
    pub(crate) matching: Match<C>,
    pub(crate) ids: MatchIds,
}

/// The ids a match's filter names, read with it.
pub(crate) struct MatchIds(QueryIds);

impl MatchIds {
    /// Sets `matching`'s filter ids, resolved in the read it is part of.
    pub(crate) fn apply<C: Catalog>(
        self,
        db: &impl DbAccess,
        matching: &mut Match<C>,
    ) -> luau::runtime::Result<()>
    where
        C::Filter: IdFilter,
    {
        matching.filter.apply(self.0.resolve(db)?);
        Ok(())
    }
}

impl<C: Catalog> PendingMatch<C>
where
    C::Filter: IdFilter,
{
    /// Reads the match fields of `table`, which takes no `sort`, `seed`, `offset` or `limit`:
    /// a match keeps items without ordering or paging them. `filter` holds what the catalog's
    /// own fields set.
    pub(crate) fn read(table: &luau::Table, filter: C::Filter) -> luau::runtime::Result<Self> {
        for key in ["sort", "seed", "offset", "limit"] {
            if !matches!(table.get(key)?, luau::Value::Nil) {
                return Err(crate::plugins::runtime_error(format!(
                    "a match takes no {key}: it keeps items without ordering or paging them"
                )));
            }
        }
        read_match(table, filter)
    }

    /// The match in the nested query field `key` of `table`, if any.
    pub(crate) fn nested(
        table: &luau::Table,
        key: &str,
        filter: impl FnOnce(&luau::Table) -> luau::runtime::Result<C::Filter>,
    ) -> luau::runtime::Result<Option<Self>> {
        table
            .optional_table_field(key)?
            .map(|nested| Self::read(&nested, filter(&nested)?))
            .transpose()
    }

    /// The match with its filter's ids, resolved in the read it is part of.
    pub(crate) fn resolve(self, db: &impl DbAccess) -> luau::runtime::Result<Match<C>> {
        let mut matching = self.matching;
        self.ids.apply(db, &mut matching)?;
        Ok(matching)
    }
}

/// Every year of the items `matching` keeps, for the catalog modules' `years`.
pub(crate) async fn years<C: Dated>(
    matching: PendingMatch<C>,
    db: &ViewerDb,
    scopes: &PersonalScopes,
) -> luau::runtime::Result<luau::Value>
where
    C::Filter: IdFilter,
{
    scopes.check_reads(matching.matching.personal())?;
    db.read(|db, viewer| {
        let matching = matching.resolve(db)?;
        let years = services::catalog::facets::years(db, &viewer, &matching).map_err(error)?;
        harmony_luau::serializable_to_luau_owned(years)
    })
}

/// The names of the caller's tags on the items `matching` keeps, for the catalog modules' `tags`.
pub(crate) async fn tags<C: Catalog>(
    matching: PendingMatch<C>,
    db: &ViewerDb,
    scopes: &PersonalScopes,
) -> luau::runtime::Result<luau::Value>
where
    C::Filter: IdFilter,
{
    scopes.check_reads(services::catalog::facets::tags_read(&matching.matching))?;
    db.read(|db, viewer| {
        let matching = matching.resolve(db)?;
        let names = services::catalog::facets::tags(db, &viewer, &matching).map_err(error)?;
        harmony_luau::serializable_to_luau_owned(names)
    })
}

fn read_match<C: Catalog>(
    table: &luau::Table,
    mut filter: C::Filter,
) -> luau::runtime::Result<PendingMatch<C>>
where
    C::Filter: IdFilter,
{
    *C::available_mut(&mut filter) = table.optional_bool_field("available")?;
    let mut matching = Match::new(filter);
    matching.names = NameRange::new(
        table.optional_string_field("sort_name_prefix")?,
        table.optional_string_field("sort_name_at_least")?,
        table.optional_string_field("sort_name_below")?,
    );
    matching.name = table.optional_string_field("name")?;
    matching.search = table.optional_string_field("search")?;
    Ok(PendingMatch {
        matching,
        ids: MatchIds(QueryIds::read(table, C::Filter::KEYS)?),
    })
}

/// A public-id field a catalog query's filter takes.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum IdKey {
    Ids,
    ExcludeIds,
    ExcludeArtists,
    Library,
    Releases,
    Tracks,
    Genres,
    ArtistCredit,
}

/// A catalog filter that takes public ids, set once they are resolved.
pub(crate) trait IdFilter {
    const KEYS: &'static [IdKey];

    fn apply(&mut self, ids: ResolvedIds);
}

/// The ids a query's filter names, as read with the query.
#[derive(Default)]
struct QueryIds {
    ids: Option<Vec<String>>,
    exclude_ids: Vec<String>,
    exclude_artists: Vec<String>,
    library: Option<String>,
    releases: Option<Vec<String>>,
    tracks: Option<Vec<String>>,
    genres: Vec<String>,
    artists: Option<CreditIds>,
}

/// A query's filter ids, resolved. When a filter's ids all name no node, `ids` is empty, so the
/// query matches nothing rather than dropping the filter.
#[derive(Default)]
pub(crate) struct ResolvedIds {
    pub(crate) ids: Option<Vec<DbId>>,
    pub(crate) exclude_ids: Vec<DbId>,
    pub(crate) exclude_artists: Vec<DbId>,
    pub(crate) library: Option<DbId>,
    pub(crate) releases: Option<Vec<DbId>>,
    pub(crate) tracks: Option<Vec<DbId>>,
    pub(crate) genres: Vec<DbId>,
    pub(crate) artists: Option<ArtistCredit>,
}

impl QueryIds {
    fn read(table: &luau::Table, keys: &[IdKey]) -> luau::runtime::Result<Self> {
        let takes = |key| keys.contains(&key);
        let mut ids = Self::default();
        if takes(IdKey::Ids) {
            ids.ids = optional_ids(table, "ids")?;
        }
        if takes(IdKey::ExcludeIds) {
            ids.exclude_ids = args::optional_unique_ids(table, "exclude_ids")?;
        }
        if takes(IdKey::ExcludeArtists) {
            ids.exclude_artists = args::optional_unique_ids(table, "exclude_artist_ids")?;
        }
        if takes(IdKey::Library) {
            ids.library = table.optional_string_field("library_id")?;
        }
        if takes(IdKey::Releases) {
            ids.releases = optional_ids(table, "release_ids")?;
        }
        if takes(IdKey::Tracks) {
            ids.tracks = optional_ids(table, "track_ids")?;
        }
        if takes(IdKey::Genres) {
            ids.genres = args::optional_unique_ids(table, "genre_ids")?;
        }
        if takes(IdKey::ArtistCredit) {
            ids.artists = read_artist_credit(table)?;
        }
        Ok(ids)
    }

    fn resolve(self, db: &impl DbAccess) -> luau::runtime::Result<ResolvedIds> {
        let mut ids = FilterIds::new(db);
        let mut resolved = ResolvedIds {
            ids: ids.optional(self.ids)?,
            exclude_ids: ids.excluded(self.exclude_ids)?,
            exclude_artists: ids.excluded(self.exclude_artists)?,
            library: ids.one(self.library)?,
            releases: ids.optional(self.releases)?,
            tracks: ids.optional(self.tracks)?,
            genres: ids.among(self.genres)?,
            artists: self
                .artists
                .map(|credit| credit.resolve(&mut ids))
                .transpose()?,
        };
        if ids.matches_nothing() {
            resolved.ids = Some(Vec::new());
        }
        Ok(resolved)
    }
}

pub(crate) fn read_query<C: Catalog>(
    table: &luau::Table,
    filter: C::Filter,
) -> luau::runtime::Result<PagedQuery<C>>
where
    C::Filter: IdFilter,
{
    let PendingMatch {
        matching,
        ids: MatchIds(ids),
    } = read_match(table, filter)?;
    Ok(PagedQuery {
        query: Query {
            matching,
            sort: read_sort(table)?,
            seed: args::optional_u64(table, "seed")?.unwrap_or(0),
        },
        offset: args::optional_u64(table, "offset")?.unwrap_or(0),
        limit: args::optional_u64(table, "limit")?,
        ids,
    })
}

fn read_sort<K: SortKey>(table: &luau::Table) -> luau::runtime::Result<Vec<(K, Direction)>> {
    let Some(terms) = table.optional_table_field("sort")? else {
        return Ok(Vec::new());
    };
    args::array_values(&terms)?
        .into_iter()
        .map(|(index, term)| {
            let luau::Value::Table(term) = term else {
                return Err(crate::plugins::runtime_error(format!(
                    "sort entry {index} must be a table with a key, got {}",
                    term.type_name()
                )));
            };
            let key = K::parse(&term.required_string_field("key")?).map_err(error)?;
            let direction = term
                .optional_string_field("order")?
                .as_deref()
                .map(Direction::parse)
                .transpose()
                .map_err(error)?
                .unwrap_or(Direction::Ascending);
            Ok((key, direction))
        })
        .collect()
}

/// The ids of the optional array field `key`, or `None` when absent.
fn optional_ids(table: &luau::Table, key: &str) -> luau::runtime::Result<Option<Vec<String>>> {
    table
        .optional_table_field(key)?
        .map(|ids| args::unique_ids(&ids))
        .transpose()
}

pub(crate) fn read_years(table: &luau::Table) -> luau::runtime::Result<Vec<u32>> {
    Ok(table
        .optional_table_field("years")?
        .map(|years| args::integers(&years))
        .transpose()?
        .unwrap_or_default())
}

/// The caller's personal filter from `favorite`, `listened`, `rated`, `min_rating`,
/// `max_rating` and `tags`.
pub(crate) fn read_personal(table: &luau::Table) -> luau::runtime::Result<PersonalFilter> {
    let bound = |key| {
        table
            .optional_i64_field(key)?
            .map(|value| {
                u8::try_from(value)
                    .ok()
                    .and_then(RatingValue::new)
                    .ok_or_else(|| {
                        crate::plugins::runtime_error(format!(
                            "{key} must be an integer from {} to {}, got {value}",
                            lyra_db::ratings::MIN_VALUE,
                            lyra_db::ratings::MAX_VALUE,
                        ))
                    })
            })
            .transpose()
    };
    let rating = RatingFilter::new(
        table.optional_bool_field("rated")?,
        bound("min_rating")?,
        bound("max_rating")?,
    )
    .map_err(|err| crate::plugins::runtime_error(rating_filter_message(err)))?;
    Ok(PersonalFilter {
        favorite: table.optional_bool_field("favorite")?,
        listened: table.optional_bool_field("listened")?,
        rating,
        tags: read_tag_names(table)?,
    })
}

/// The tag names of the optional array field `tags`, without repeats.
fn read_tag_names(table: &luau::Table) -> luau::runtime::Result<Vec<String>> {
    let Some(names) = table.optional_table_field("tags")? else {
        return Ok(Vec::new());
    };
    let mut seen = std::collections::HashSet::new();
    let mut unique = Vec::new();
    for (index, value) in args::array_values(&names)? {
        let luau::Value::String(bytes) = value else {
            return Err(crate::plugins::runtime_error(format!(
                "tags entry {index} must be a string, got {}",
                args::describe(&value)
            )));
        };
        let name = String::from_utf8(bytes).map_err(crate::plugins::runtime_error)?;
        if seen.insert(name.clone()) {
            unique.push(name);
        }
    }
    Ok(unique)
}

fn rating_filter_message(err: InvalidRatingFilter) -> &'static str {
    match err {
        InvalidRatingFilter::Inverted => "min_rating must not exceed max_rating",
        InvalidRatingFilter::BoundsOnUnrated => {
            "min_rating and max_rating cannot be combined with rated = false"
        }
    }
}

/// The `artist_ids` filter with its credit roles and types, its ids resolved with the rest of the
/// filter's.
struct CreditIds {
    artists: Vec<String>,
    role: CreditRole,
    excluding: Option<CreditRole>,
    credit_types: CreditTypeFilter,
}

impl CreditIds {
    fn resolve(self, ids: &mut FilterIds<'_>) -> luau::runtime::Result<ArtistCredit> {
        Ok(ArtistCredit {
            artists: ids.among(self.artists)?,
            role: self.role,
            excluding: self.excluding,
            credit_types: self.credit_types,
        })
    }
}

/// The `credit_types` and `exclude_credit_types` fields of a query.
pub(crate) fn read_credit_type_filter(
    table: &luau::Table,
) -> luau::runtime::Result<CreditTypeFilter> {
    let types = |key| -> luau::runtime::Result<Option<Vec<CreditType>>> {
        Ok(
            args::optional_string_enum_array::<crate::plugins::types::LuauCreditType>(
                table, key, "query",
            )?
            .map(|types| types.into_iter().map(Into::into).collect()),
        )
    };
    Ok(CreditTypeFilter {
        only: types("credit_types")?,
        excluding: types("exclude_credit_types")?.unwrap_or_default(),
    })
}

fn read_artist_credit(table: &luau::Table) -> luau::runtime::Result<Option<CreditIds>> {
    let role = |key| {
        table
            .optional_string_field(key)?
            .as_deref()
            .map(CreditRole::parse)
            .transpose()
            .map_err(error)
    };
    let role_filter = role("credit_role")?;
    let excluding = role("exclude_credit_role")?;
    let credit_types = read_credit_type_filter(table)?;
    let Some(artists) = table.optional_table_field("artist_ids")? else {
        if role_filter.is_some() || excluding.is_some() || !credit_types.is_unfiltered() {
            return Err(crate::plugins::runtime_error(
                "credit_role, exclude_credit_role, credit_types and exclude_credit_types need \
                 artist_ids",
            ));
        }
        return Ok(None);
    };
    Ok(Some(CreditIds {
        artists: args::unique_ids(&artists)?,
        role: role_filter.unwrap_or(CreditRole::Any),
        excluding,
        credit_types,
    }))
}

/// Resolves the public ids of a query's filter in the read the query is part of. Ids
/// that name no node narrow the filter they are in, so a filter left without any matches
/// nothing rather than being dropped.
struct FilterIds<'a> {
    db: &'a dyn lyra_db::DbAccess,
    matches_nothing: bool,
}

impl<'a> FilterIds<'a> {
    fn new(db: &'a dyn lyra_db::DbAccess) -> Self {
        Self {
            db,
            matches_nothing: false,
        }
    }

    /// Ids a result must be among, or be linked to one of.
    fn among(&mut self, ids: Vec<String>) -> luau::runtime::Result<Vec<DbId>> {
        let given = !ids.is_empty();
        let resolved = Resolved::of(&self.db, ids)?.db_ids().to_vec();
        self.matches_nothing |= given && resolved.is_empty();
        Ok(resolved)
    }

    /// [`FilterIds::among`] for an optional filter.
    fn optional(&mut self, ids: Option<Vec<String>>) -> luau::runtime::Result<Option<Vec<DbId>>> {
        ids.map(|ids| self.among(ids)).transpose()
    }

    /// Ids results must avoid; ids naming no node are dropped.
    fn excluded(&mut self, ids: Vec<String>) -> luau::runtime::Result<Vec<DbId>> {
        Ok(Resolved::of(&self.db, ids)?.db_ids().to_vec())
    }

    /// The one id a result must be linked to.
    fn one(&mut self, id: Option<String>) -> luau::runtime::Result<Option<DbId>> {
        let Some(id) = id else {
            return Ok(None);
        };
        let resolved = crate::plugins::ids::db_id(&self.db, &id)?;
        self.matches_nothing |= resolved.is_none();
        Ok(resolved)
    }

    /// Whether a filter's ids all named no node, so the query matches nothing.
    fn matches_nothing(&self) -> bool {
        self.matches_nothing
    }
}

/// The entities with these ids that the viewer can see, keyed by id.
pub(crate) async fn keyed_table<T: Serialize + 'static>(
    db: &ViewerDb,
    ids: Vec<String>,
    lookup: impl FnOnce(
        &lyra_db::DbRead<'_, '_>,
        &Viewer,
        &[DbId],
    ) -> Result<HashMap<DbId, T>, CatalogError>,
) -> luau::runtime::Result<luau::OwnedTable> {
    let (ids, found) = db.read(|db, viewer| {
        let ids = Resolved::of(db, ids)?;
        let found = lookup(db, &viewer, ids.db_ids()).map_err(error)?;
        Ok((ids, found))
    })?;
    let mut values = Vec::with_capacity(found.len());
    for (id, value) in found {
        values.push((id, harmony_luau::serializable_to_luau_owned(value)?));
    }
    Ok(ids.keyed(values))
}

/// A page item with counts the catalog computed for it, flattened beside its fields.
#[derive(Serialize)]
pub(crate) struct Counted<T> {
    #[serde(flatten)]
    item: T,
    #[serde(flatten)]
    counts: BTreeMap<&'static str, u64>,
}

/// The page's items with the values of `counts` for each, named as given. The values are the
/// ones the catalog sorts by, so they follow the viewer and the query's filter.
pub(crate) fn counted<C: Catalog, T>(
    db: &impl DbAccess,
    viewer: &Viewer,
    query: &Query<C>,
    page: Page<C::Item>,
    counts: &[(&'static str, C::Key)],
    id_of: impl Fn(&C::Item) -> Option<DbId>,
    into: impl Fn(C::Item) -> T,
) -> Result<Page<Counted<T>>, CatalogError> {
    let ids = page.items.iter().filter_map(&id_of).collect::<Vec<_>>();
    let keys = counts.iter().map(|(_, key)| *key).collect::<Vec<_>>();
    let mut values =
        services::catalog::counts::<C>(db, viewer, &query.matching.filter, ids, &keys)?;
    let items = page
        .items
        .into_iter()
        .map(|item| {
            let item_values = id_of(&item)
                .and_then(|id| values.remove(&id))
                .unwrap_or_default();
            Counted {
                counts: counts
                    .iter()
                    .enumerate()
                    .map(|(index, (name, _))| (*name, item_values.get(index).copied().unwrap_or(0)))
                    .collect(),
                item: into(item),
            }
        })
        .collect();
    Ok(Page {
        items,
        total: page.total,
        offset: page.offset,
    })
}

pub(crate) fn page_table<T: Serialize>(page: Page<T>) -> luau::runtime::Result<luau::OwnedTable> {
    let mut table = luau::OwnedTable::with_capacity(0, 3);
    table.set_field(
        "items",
        harmony_luau::serializable_to_luau_owned(page.items)?,
    );
    table.set_field("total", page.total as i64);
    table.set_field("offset", page.offset as i64);
    Ok(table)
}

#[cfg(feature = "docgen")]
fn field(name: &'static str, ty: LuauType) -> FieldDescriptor {
    FieldDescriptor {
        name,
        ty,
        description: None,
    }
}

/// The query fields every catalog shares, for its query interface.
#[cfg(feature = "docgen")]
pub(crate) fn query_fields(sort_key: &'static str) -> Vec<FieldDescriptor> {
    let mut fields = match_fields();
    fields.extend([
        field(
            "sort",
            LuauType::optional(LuauType::array(LuauType::object(vec![
                field("key", LuauType::named(sort_key)),
                field("order", LuauType::optional(args::sort_order_type())),
            ]))),
        ),
        field("seed", Option::<u64>::luau_type()),
        field("offset", Option::<u64>::luau_type()),
        field("limit", Option::<u64>::luau_type()),
    ]);
    fields
}

/// The match fields every catalog shares, for its query and match interfaces.
#[cfg(feature = "docgen")]
pub(crate) fn match_fields() -> Vec<FieldDescriptor> {
    vec![
        FieldDescriptor {
            name: "sort_name_prefix",
            ty: Option::<String>::luau_type(),
            description: Some(
                "Keeps only items whose sort name, or name without one, starts with this. Names and bounds compare as name order does: ignoring case, accents, apostrophes and whether kana are hiragana, katakana or voiced, so `e` keeps `Édith` and `は` keeps `パンク`. A prefix with nothing left to compare keeps nothing.",
            ),
        },
        FieldDescriptor {
            name: "sort_name_at_least",
            ty: Option::<String>::luau_type(),
            description: Some(
                "Keeps only items whose sort name, or name without one, comes at or after this, compared as `sort_name_prefix` compares.",
            ),
        },
        FieldDescriptor {
            name: "sort_name_below",
            ty: Option::<String>::luau_type(),
            description: Some(
                "Keeps only items whose sort name, or name without one, comes before this, compared as `sort_name_prefix` compares.",
            ),
        },
        FieldDescriptor {
            name: "name",
            ty: Option::<String>::luau_type(),
            description: Some(
                "Keeps only items whose name is this one, compared as `search` compares an exact name: ignoring case, accents, apostrophes, punctuation and spaces, so `BJÖRK` finds `Björk` and `ac dc` finds `AC/DC`. Sort names and aliases don't count.",
            ),
        },
        FieldDescriptor {
            name: "search",
            ty: Option::<String>::luau_type(),
            description: Some(
                "Each word must start a word of the item's name or sort name, ignoring case, accents, apostrophes and punctuation, so `ac dc` finds `AC/DC`; no character is an operator. A word in a script written without spaces, such as Japanese, matches anywhere in a word. Tracks also match through their visible releases and those releases' and their own artists, releases through their artists, and artists and genres through their aliases. Without `sort`, results rank exact names first, then names starting with the search, then names holding every word, then names holding some, then matches only through related items.",
            ),
        },
        FieldDescriptor {
            name: "available",
            ty: Option::<bool>::luau_type(),
            description: Some(
                "`true` keeps the items whose `available` field is true; `false` keeps the tracks that can't play, and the releases, artists and genres holding one, partly playable ones included. Either counts only the matching tracks in what a release, artist or genre holds. Defaults to both. It applies to a whole query, so a nested match leaves it unset or repeats its outer query's; any other value raises.",
            ),
        },
    ]
}

/// The `tags` filter field.
#[cfg(feature = "docgen")]
pub(crate) fn tags_field() -> FieldDescriptor {
    FieldDescriptor {
        name: "tags",
        ty: Option::<Vec<String>>::luau_type(),
        description: Some(
            "Keeps only items the caller tagged with any of these tag names, compared as tags store them: case-sensitively, once normalized as `tags.add` normalizes them. A name the caller has no tag of matches nothing; one that can't be a tag name raises. Needs the `lyra.tags` scope.",
        ),
    }
}

#[cfg(feature = "docgen")]
pub(crate) fn rating_fields() -> Vec<FieldDescriptor> {
    vec![
        FieldDescriptor {
            name: "rated",
            ty: Option::<bool>::luau_type(),
            description: Some(
                "Keeps only items the caller has rated (`true`) or has not rated (`false`). `false` cannot be combined with `min_rating` or `max_rating`.",
            ),
        },
        FieldDescriptor {
            name: "min_rating",
            ty: Option::<u8>::luau_type(),
            description: Some(
                "Inclusive lower bound on the caller's 1-5 rating. Either bound leaves out unrated items.",
            ),
        },
        FieldDescriptor {
            name: "max_rating",
            ty: Option::<u8>::luau_type(),
            description: Some("Inclusive upper bound on the caller's 1-5 rating."),
        },
    ]
}

#[cfg(feature = "docgen")]
pub(crate) fn credit_fields() -> Vec<FieldDescriptor> {
    let role = LuauType::optional(LuauType::named("CreditRole"));
    vec![
        field("artist_ids", Option::<Vec<String>>::luau_type()),
        field("credit_role", role.clone()),
        field("exclude_credit_role", role),
        FieldDescriptor {
            name: "credit_types",
            ty: Option::<Vec<crate::plugins::types::LuauCreditType>>::luau_type(),
            description: Some(
                "Only credits of these types count toward `artist_ids`, in whichever role `credit_role` and `exclude_credit_role` read. Needs `artist_ids`.",
            ),
        },
        FieldDescriptor {
            name: "exclude_credit_types",
            ty: Option::<Vec<crate::plugins::types::LuauCreditType>>::luau_type(),
            description: Some(
                "Credits of these types don't count toward `artist_ids`, in either role. An item the artist holds another credit on still matches through it. Needs `artist_ids`.",
            ),
        },
        FieldDescriptor {
            name: "exclude_artist_ids",
            ty: Option::<Vec<String>>::luau_type(),
            description: Some("Leaves out items credited to these artists in either role."),
        },
    ]
}

/// The `CreditRole` type alias, for a catalog module with credit filters.
#[cfg(feature = "docgen")]
pub(crate) fn credit_role_alias() -> TypeAliasDescriptor {
    TypeAliasDescriptor::new(
        "CreditRole",
        LuauType::union(
            CreditRole::KEYS
                .iter()
                .map(|(token, _)| LuauType::string_literal(token))
                .collect(),
        ),
        None,
    )
}

/// The `<Sort>Key` and `<Page>` type aliases for a catalog module.
#[cfg(feature = "docgen")]
pub(crate) fn type_aliases<K: SortKey>(
    sort_key: &'static str,
    page: &'static str,
    item: &'static str,
) -> Vec<TypeAliasDescriptor> {
    vec![
        TypeAliasDescriptor::new(
            sort_key,
            LuauType::union(
                K::KEYS
                    .iter()
                    .map(|(token, _)| LuauType::string_literal(token))
                    .collect(),
            ),
            None,
        ),
        TypeAliasDescriptor::new(
            page,
            LuauType::object(vec![
                field("items", LuauType::array(LuauType::named(item))),
                field("total", u64::luau_type()),
                field("offset", u64::luau_type()),
            ]),
            None,
        ),
    ]
}

impl IdFilter for TrackFilter {
    const KEYS: &'static [IdKey] = &[
        IdKey::Ids,
        IdKey::ExcludeIds,
        IdKey::ExcludeArtists,
        IdKey::Library,
        IdKey::Releases,
        IdKey::Genres,
        IdKey::ArtistCredit,
    ];

    fn apply(&mut self, ids: ResolvedIds) {
        self.ids = ids.ids;
        self.exclude_ids = ids.exclude_ids;
        self.exclude_artists = ids.exclude_artists;
        self.library = ids.library;
        self.releases = ids.releases;
        self.genres = ids.genres;
        self.artists = ids.artists;
    }
}

impl IdFilter for ReleaseFilter {
    const KEYS: &'static [IdKey] = &[
        IdKey::Ids,
        IdKey::ExcludeIds,
        IdKey::ExcludeArtists,
        IdKey::Library,
        IdKey::Genres,
        IdKey::ArtistCredit,
    ];

    fn apply(&mut self, ids: ResolvedIds) {
        self.ids = ids.ids;
        self.exclude_ids = ids.exclude_ids;
        self.exclude_artists = ids.exclude_artists;
        self.library = ids.library;
        self.genres = ids.genres;
        self.artists = ids.artists;
    }
}

impl IdFilter for ArtistFilter {
    const KEYS: &'static [IdKey] = &[
        IdKey::Ids,
        IdKey::ExcludeIds,
        IdKey::Library,
        IdKey::Releases,
        IdKey::Tracks,
        IdKey::Genres,
    ];

    fn apply(&mut self, ids: ResolvedIds) {
        self.ids = ids.ids;
        self.exclude_ids = ids.exclude_ids;
        self.library = ids.library;
        self.releases = ids.releases;
        self.tracks = ids.tracks;
        self.genres = ids.genres;
    }
}

impl IdFilter for GenreFilter {
    const KEYS: &'static [IdKey] = &[IdKey::Ids, IdKey::ExcludeIds, IdKey::Library];

    fn apply(&mut self, ids: ResolvedIds) {
        self.ids = ids.ids;
        self.exclude_ids = ids.exclude_ids;
        self.library = ids.library;
    }
}
