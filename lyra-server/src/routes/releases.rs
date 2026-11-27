// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use agdb::{
    DbAny,
    DbId,
};
#[cfg(feature = "docgen")]
use aide::transform::TransformOperation;
use axum::{
    Json,
    extract::{
        Path,
        Query,
    },
    http::HeaderMap,
};
use axum::{
    Router,
    routing::{
        get,
        post,
    },
};
use serde::{
    Deserialize,
    Serialize,
};

use crate::routes::request::bearer_credential;
use crate::{
    routes::AppError,
    routes::{
        PersonalFilterQuery,
        covers as route_covers,
        deserialize_inc,
        responses::{
            EntryResponse,
            PageResponse,
            ReleaseResponse,
            TrackChains,
            TrackSourceResponse,
        },
    },
    services::STATE,
    services::{
        auth::{
            Principal,
            require_authenticated,
        },
        catalog::{
            self,
            releases::{
                ReleaseFilter,
                ReleaseKey,
                Releases,
            },
        },
        covers::{
            self,
            ResolvedCover,
            shown::CoverTarget,
        },
        releases,
    },
};
use lyra_db::Permission;
use std::collections::HashMap;

mod chains;
mod similarity;

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
#[non_exhaustive]
pub struct ReleaseCoverSearchResponse {
    pub release_id: String,
    pub results: Vec<route_covers::ProviderCoverSearchResponse>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
pub(crate) struct ReleaseListQuery {
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Comma-separated values: artists, tracks, track_artists (requires tracks), track_sources (requires tracks), entries, covers, artist_covers (requires artists or track_artists), genres."
        )
    )]
    #[serde(default, deserialize_with = "deserialize_inc")]
    pub(crate) inc: Option<Vec<String>>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Optional text query matched against release titles and sort titles and their artists' names; each of its words must start a word, ignoring case, accents, apostrophes and punctuation; no character is an operator, and a word in a script written without spaces, such as Japanese, matches anywhere in a word. Exact names rank first, then names starting with the query, then names holding every word, then names holding some, then matches only through related items."
        )
    )]
    pub(crate) query: Option<String>,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Optional exact release year filter derived from `release_date`.")
    )]
    pub(crate) year: Option<u32>,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Optional public library ID to scope returned releases.")
    )]
    pub(crate) library_id: Option<String>,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Comma-separated public genre IDs.")
    )]
    #[serde(default, deserialize_with = "deserialize_inc")]
    pub(crate) genre_id: Option<Vec<String>>,
    #[serde(flatten)]
    pub(crate) artists: super::ArtistCreditQuery,
    #[serde(flatten)]
    pub(crate) ids: super::IdsQuery,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Comma-separated values: name, sort_name, date_created, release_date, year, total_duration, track_count, artist_name, listen_count, last_played_at, rating, rated_at, favorited_at, relevance (with query), random, id."
        )
    )]
    #[serde(default, deserialize_with = "deserialize_inc")]
    pub(crate) sort_by: Option<Vec<String>>,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Sort order for all sort keys: ascending or descending.")
    )]
    pub(crate) sort_order: Option<String>,
    #[serde(flatten)]
    pub(crate) personal: PersonalFilterQuery,
    #[serde(flatten)]
    pub(crate) available: super::AvailableQuery,
    #[serde(flatten)]
    pub(crate) page: super::PageQuery,
    #[serde(flatten)]
    pub(crate) seed: super::SeedQuery,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
pub(crate) struct ReleaseQuery {
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Comma-separated values: artists, tracks, track_artists (requires tracks), track_sources (requires tracks), entries, covers, artist_covers (requires artists or track_artists), genres."
        )
    )]
    #[serde(default, deserialize_with = "deserialize_inc")]
    pub(crate) inc: Option<Vec<String>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ReleaseInc {
    pub(crate) artists: bool,
    pub(crate) tracks: bool,
    pub(crate) track_artists: bool,
    pub(crate) track_sources: bool,
    pub(crate) entries: bool,
    pub(crate) covers: bool,
    pub(crate) artist_covers: bool,
    pub(crate) genres: bool,
}

pub(crate) fn parse_inc(inc: Option<Vec<String>>) -> Result<ReleaseInc, AppError> {
    let values = super::parse_inc_values(
        inc,
        &[
            ("artists", &[]),
            ("tracks", &[]),
            ("track_artists", &["tracks"]),
            ("track_sources", &["tracks"]),
            ("entries", &[]),
            ("covers", &[]),
            ("artist_covers", &["artists", "track_artists"]),
            ("genres", &[]),
        ],
    )?;
    let mut result = ReleaseInc {
        artists: false,
        tracks: false,
        track_artists: false,
        track_sources: false,
        entries: false,
        covers: false,
        artist_covers: false,
        genres: false,
    };
    for value in values {
        match value.as_str() {
            "artists" => result.artists = true,
            "tracks" => result.tracks = true,
            "track_artists" => result.track_artists = true,
            "track_sources" => result.track_sources = true,
            "entries" => result.entries = true,
            "covers" => result.covers = true,
            "artist_covers" => result.artist_covers = true,
            "genres" => result.genres = true,
            _ => {}
        }
    }
    Ok(result)
}

impl ReleaseInc {
    /// The relations the release service reads for these includes.
    pub(crate) fn service(self) -> releases::ReleaseIncludes {
        releases::ReleaseIncludes {
            artists: self.artists,
            tracks: self.tracks,
            track_artists: self.track_artists,
            track_sources: self.track_sources,
            entries: self.entries,
        }
    }
}

/// The covers the responses of `details` show: each release's own, and its artists' and track
/// artists', as included.
fn release_cover_targets(
    details: &[releases::ReleaseDetails],
    inc: ReleaseInc,
    targets: &mut Vec<CoverTarget<'_>>,
) {
    for detail in details {
        if inc.covers {
            targets.push(CoverTarget::Release(detail.release_db_id));
        }
        if !inc.artist_covers {
            continue;
        }
        let track_artists = detail.track_artists.iter().flat_map(HashMap::values);
        for artists in detail.artists.iter().chain(track_artists) {
            targets.extend(
                super::db_ids_from_credited_artists(artists)
                    .into_iter()
                    .map(CoverTarget::Artist),
            );
        }
    }
}

/// The responses of `details`, with the covers included resolved together and each release's
/// totals under `filter`.
pub(crate) fn release_responses(
    db: &DbAny,
    principal: &Principal,
    viewer: &catalog::Viewer,
    filter: &ReleaseFilter,
    details: Vec<releases::ReleaseDetails>,
    inc: ReleaseInc,
    include_entry_paths: bool,
) -> Result<Vec<ReleaseResponse>, AppError> {
    let mut targets = Vec::new();
    release_cover_targets(&details, inc, &mut targets);
    let covers = route_covers::resolve_principal_covers(db, principal, &targets)?;
    let totals = catalog::counts::<Releases>(
        db,
        viewer,
        filter,
        details.iter().map(|detail| detail.release_db_id).collect(),
        &[ReleaseKey::TrackCount, ReleaseKey::TotalDuration],
    )?;
    let availability = catalog::Availability::of(db)?;
    let mut items = Vec::with_capacity(details.len());
    for detail in details {
        let totals = totals
            .get(&detail.release_db_id)
            .map(Vec::as_slice)
            .unwrap_or_default();
        items.push(detail_to_release_response(
            db,
            detail,
            &covers,
            totals,
            &availability,
            inc,
            include_entry_paths,
        )?);
    }
    Ok(items)
}

/// `detail`'s response, with its covers taken from `covers`, which holds those of
/// [`release_cover_targets`], and its track count and total duration from `totals`.
fn detail_to_release_response(
    db: &DbAny,
    detail: releases::ReleaseDetails,
    covers: &HashMap<DbId, ResolvedCover>,
    totals: &[u64],
    availability: &catalog::Availability,
    inc: ReleaseInc,
    include_entry_paths: bool,
) -> anyhow::Result<ReleaseResponse> {
    let entries = detail.entries.map(|entries| {
        entries
            .into_iter()
            .map(|entry| EntryResponse::from_entry(entry, include_entry_paths))
            .collect::<Vec<EntryResponse>>()
    });

    let cover = route_covers::cover_field(covers, inc.covers, Some(detail.release_db_id));
    let genres = if inc.genres {
        lyra_db::genres::get_names_for_release(db, detail.release_db_id)?
    } else {
        None
    };
    let total = |index: usize| totals.get(index).copied().unwrap_or_default();

    Ok(ReleaseResponse {
        available: Some(availability.release(detail.release_db_id)),
        id: detail.release.id,
        title: detail.release.release_title,
        sort_title: detail.release.sort_title,
        release_type: detail.release.release_type,
        secondary_types: detail.release.secondary_types,
        release_date: detail.release.release_date,
        description: detail.release.description,
        track_count: Some(total(0)),
        total_duration_ms: Some(total(1)),
        genres,
        cover,
        artists: detail
            .artists
            .map(|v| super::credited_artist_responses(availability, v, covers, inc.artist_covers)),
        tracks: detail
            .tracks
            .map(|tracks| -> anyhow::Result<_> {
                let chains = TrackChains::of(db, &tracks)?;
                Ok(tracks
                    .into_iter()
                    .map(|track| {
                        let artists = detail.track_artists.as_ref().and_then(|m| {
                            let db_id = track.db_id.clone().map(DbId::from)?;
                            Some(super::credited_artist_responses(
                                availability,
                                m.get(&db_id)?.clone(),
                                covers,
                                inc.artist_covers,
                            ))
                        });
                        let sources = detail.track_sources.as_ref().map(|by_track| {
                            track
                                .db_id
                                .clone()
                                .map(DbId::from)
                                .and_then(|db_id| by_track.get(&db_id))
                                .into_iter()
                                .flatten()
                                .cloned()
                                .map(TrackSourceResponse::from)
                                .collect()
                        });
                        let mut resp = chains.response(track);
                        resp.artists = artists;
                        resp.sources = sources;
                        resp
                    })
                    .collect())
            })
            .transpose()?,
        entries,
    })
}

pub(crate) struct ReleaseListOptions {
    inc: Option<Vec<String>>,
    query: Option<String>,
    year: Option<u32>,
    library_id: Option<String>,
    genre_id: Option<Vec<String>>,
    artists: super::ArtistCreditQuery,
    ids: super::IdsQuery,
    sort_by: Option<Vec<String>>,
    sort_order: Option<String>,
    personal: catalog::PersonalFilter,
    available: Option<bool>,
    page_request: super::PageRequest,
}

impl ReleaseListOptions {
    /// The options `GET /api/releases?query=` runs with only `inc`, personal filters and paging, so
    /// that endpoint carries on a search's list at later offsets.
    pub(crate) fn for_query(
        inc: Option<Vec<String>>,
        query: String,
        personal: catalog::PersonalFilter,
        available: Option<bool>,
        page_request: super::PageRequest,
    ) -> Self {
        Self {
            inc,
            query: Some(query),
            year: None,
            library_id: None,
            genre_id: None,
            artists: super::ArtistCreditQuery::default(),
            ids: super::IdsQuery::default(),
            sort_by: None,
            sort_order: None,
            personal,
            available,
            page_request,
        }
    }
}

pub(crate) async fn list_release_responses(
    principal: &Principal,
    options: ReleaseListOptions,
) -> Result<PageResponse<ReleaseResponse>, AppError> {
    release_page(&*STATE.db.read().await, principal, options)
}

pub(crate) fn release_page(
    db: &DbAny,
    principal: &Principal,
    options: ReleaseListOptions,
) -> Result<PageResponse<ReleaseResponse>, AppError> {
    let ReleaseListOptions {
        inc,
        query,
        year,
        library_id,
        genre_id,
        artists,
        ids,
        sort_by,
        sort_order,
        personal,
        available,
        page_request,
    } = options;
    let include_entry_paths =
        lyra_db::roles::has_permission(&principal.permissions, Permission::ManageLibraries);

    let inc = parse_inc(inc)?;
    let search_term = super::parse_text_query(query);
    let sort = super::parse_catalog_sort(sort_by, sort_order)?;
    let library = crate::services::auth::access::resolve_optional_library_filter(
        db,
        principal,
        library_id.as_deref(),
    )?;

    let viewer = catalog::Viewer::user(db, principal.clone())?;
    let genres = super::visible_db_ids::<catalog::genres::Genres>(
        db,
        &viewer,
        &super::parse_id_list(genre_id),
        "Genre",
    )?;
    let artists = artists.resolve(db, &viewer)?;
    let filter = ReleaseFilter {
        ids: ids.resolve(db)?,
        library,
        artists,
        genres,
        years: year.into_iter().collect(),
        personal,
        available,
        ..ReleaseFilter::default()
    };
    let mut query = catalog::Query::<Releases>::new(filter.clone());
    query.matching.search = search_term;
    query.sort = sort;
    page_request
        .catalog(db, &viewer, query)?
        .try_map_items(|releases| {
            let releases = releases.into_iter().map(|listed| listed.item).collect();
            let details =
                releases::list_details_for_releases(db, &viewer, inc.service(), releases)?;
            release_responses(
                db,
                principal,
                &viewer,
                &filter,
                details,
                inc,
                include_entry_paths,
            )
        })
}

async fn get_releases(
    headers: HeaderMap,
    Query(list_query): Query<ReleaseListQuery>,
) -> Result<Json<PageResponse<ReleaseResponse>>, AppError> {
    let ReleaseListQuery {
        inc,
        query,
        year,
        library_id,
        genre_id,
        artists,
        ids,
        sort_by,
        sort_order,
        personal,
        available,
        page,
        seed,
    } = list_query;
    let page_request = page.resolve().seeded(seed)?;
    let principal = require_authenticated(bearer_credential(&headers)).await?;
    let personal = personal.parse()?;
    Ok(Json(
        list_release_responses(
            &principal,
            ReleaseListOptions {
                inc,
                query,
                year,
                library_id,
                genre_id,
                artists,
                ids,
                sort_by,
                sort_order,
                personal,
                available: available.available,
                page_request,
            },
        )
        .await?,
    ))
}

async fn get_release(
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<ReleaseQuery>,
) -> Result<Json<ReleaseResponse>, AppError> {
    let principal = require_authenticated(bearer_credential(&headers)).await?;
    let include_entry_paths =
        lyra_db::roles::has_permission(&principal.permissions, Permission::ManageLibraries);

    let db = &*STATE.db.read().await;
    let inc = parse_inc(query.inc)?;
    let release_db_id = lyra_db::lookup::find_node_id_by_id(db, &id)?
        .ok_or_else(|| AppError::not_found(format!("not found: {id}")))?;
    crate::services::auth::access::require_entity_accessible(
        db,
        &principal,
        release_db_id,
        || AppError::not_found(format!("Release not found: {id}")),
    )?;
    let viewer = catalog::Viewer::user(db, principal.clone())?;
    let detail = releases::get_details(db, &viewer, release_db_id, inc.service())?
        .ok_or_else(|| AppError::not_found(format!("Release not found: {}", id)))?;

    let mut responses = release_responses(
        db,
        &principal,
        &viewer,
        &ReleaseFilter::default(),
        vec![detail],
        inc,
        include_entry_paths,
    )?;
    Ok(Json(responses.remove(0)))
}

async fn search_release_covers(
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(query): Json<route_covers::CoverSearchQuery>,
) -> Result<Json<ReleaseCoverSearchResponse>, AppError> {
    let principal = require_authenticated(bearer_credential(&headers)).await?;
    let provider_filter = query.provider_filter()?;

    {
        let db = STATE.db.read().await;
        let release_db_id = lyra_db::lookup::find_node_id_by_id(&*db, &id)?
            .ok_or_else(|| AppError::not_found(format!("not found: {id}")))?;
        crate::services::auth::access::require_entity_accessible(
            &*db,
            &principal,
            release_db_id,
            || AppError::not_found(format!("Release not found: {id}")),
        )?;
        if lyra_db::releases::get_by_id(&db, release_db_id)?.is_none() {
            return Err(AppError::not_found(format!("Release not found: {}", id)));
        }
    }

    let found = covers::search_release_cover_candidates(
        &STATE.db.get(),
        &id,
        provider_filter,
        query.bypass_cover_cache,
    )
    .await?;
    let results = route_covers::map_provider_cover_search_results(found);

    Ok(Json(ReleaseCoverSearchResponse {
        release_id: id,
        results,
    }))
}

#[cfg(feature = "docgen")]
fn list_releases_docs(op: TransformOperation) -> TransformOperation {
    op.summary("List releases").description(
        "Returns releases as `{ items, total, offset }`, where `total` counts every release the filters keep. Supported query parameters: `inc`, `query`, `year`, `library_id`, `genre_id`, `artist_id`, `credit_role`, `exclude_credit_role`, `credit_type`, `exclude_credit_type`, `ids`, `sort_by`, `sort_order`, `rated`, `min_rating`, `max_rating`, `favorite`, `listened`, `tag`, `available`, `limit`, `offset`, `seed`. `ids` keeps only the releases named by up to 100 comma-separated public IDs, alongside the other filters, so one page at the default `limit` holds every match; an ID that doesn't name a release the caller can see is left out rather than failing, a repeated ID is kept once but counts toward the cap each time, and a blank `ids` or more than 100 IDs fails with 400. `available=true` keeps the releases whose `available` field is true, counting only their tracks that can play; `available=false` keeps the releases holding a track that can't play, partly playable ones included, counting only such tracks. Each release's `track_count` and `total_duration_ms` count those same tracks, while `inc=tracks` still lists all of them. Either way, `artist_id` reads track credits only on the tracks counted, so with `credit_role=track` a release credited to the artist only on a track `available` leaves out isn't kept. `min_rating` and `max_rating` filter releases by the authenticated user's inclusive personal rating range; either bound excludes unrated releases. `rated=true` keeps only releases the user has rated and `rated=false` only those they have not; `rated=false` cannot be combined with a rating bound. `favorite=true` keeps only releases the user has favorited and `favorite=false` the rest. `listened=true` keeps only releases whose every track the user has listened to, of those `available` counts when given, and `listened=false` the rest. `tag` keeps only releases the user has tagged with that tag name. `library_id` scopes results to releases belonging to that public library ID. `genre_id` filters by one or more public genre IDs. `artist_id` keeps the releases credited to any of one or more public artist IDs, in the roles `credit_role` names: `release` for the release's own credits, `track` for releases holding a track credited to the artist, or `any`, the default; `exclude_credit_role` leaves out those credited to them in that role, so `credit_role=track&exclude_credit_role=release` lists the releases the artist only appears on. `credit_type` and `exclude_credit_type` narrow the credits both roles read to those of the comma-separated credit types named, or to those of any other type: credits are filtered before roles, so an item the artist holds another credit on still matches through it, and `credit_role=track&exclude_credit_role=release&credit_type=producer` lists the releases the artist produced a track on but not the release itself. An `artist_id` that doesn't name an artist the caller can see fails with 404; a blank `artist_id`, `credit_role`, `exclude_credit_role`, `credit_type` or `exclude_credit_type`, or a role or type without `artist_id`, fails with 400. Roles and types ignore case. `query` matches release titles and sort titles and their artists' names; each of its words must start a word, ignoring case, accents, apostrophes and punctuation; no character is an operator, and a word in a script written without spaces, such as Japanese, matches anywhere in a word. It defaults ordering to relevance: exact names rank first, then names starting with the query, then names holding every word, then names holding some, then matches only through related items. `sort_by` supports `sort_name`, `name`, `date_created`, `release_date`, `year`, `last_played_at`, `listen_count`, `total_duration`, `track_count`, `artist_name` (the first artist credited on the release), `rating` (the authenticated user's personal rating; unrated releases sort last in both directions), `rated_at` (when the authenticated user last set their rating), `favorited_at` (when they first favorited the release), `relevance` (with `query`), `random`, and `id`; `sort_order` supports `ascending` and `descending`. `limit` defaults to 100 and is capped at 500. `offset` skips that many items and defaults to 0; every page is read from the catalog as it is at that request, and an `offset` at or past the end returns no items. A `random` sort also returns its `seed`: send it back with later offsets to page through the same shuffle, or leave it out for a new one. Supported `inc` values: `artists`, `tracks`, `track_artists`, `track_sources`, `entries`, `covers`, `artist_covers`, `genres`. When `inc=covers`, cover metadata includes a public image URL. When `inc=artists`, each artist carries a `credit` object with `type`, `detail`, and `source`; add `artist_covers` to include public artist image metadata, for the release's artists and, with `track_artists`, its tracks' artists; `artist_covers` without `artists` or `track_artists` fails with 400. An artist may appear multiple times with different credits (for example, artist and producer). When `inc=tracks,track_artists`, each track carries its artists; `track_artists` without `tracks` fails with 400. When `inc=tracks,track_sources`, each track carries its `sources`, as `inc=sources` on `GET /api/tracks` gives them; `track_sources` without `tracks` fails with 400. Track artists without direct credits inherit from the release (`source: release`). When `inc=entries`, `full_path` is included only for authenticated users with ManageLibraries permission.",
    )
}

#[cfg(feature = "docgen")]
fn get_release_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Get release by ID").description(
        "Returns a single release. 404 if not found. Its `track_count` and `total_duration_ms` count all of its tracks. Use `inc` to include artists, tracks, track_artists, track_sources, entries, covers, artist_covers, and/or genres. When `inc=covers`, cover metadata includes a public image URL. When `inc=artists`, each artist carries a `credit` object with `type`, `detail`, and `source`; add `artist_covers` to include public artist image metadata, for the release's artists and, with `track_artists`, its tracks' artists; `artist_covers` without `artists` or `track_artists` fails with 400. An artist may appear multiple times with different credits. When `inc=tracks,track_artists`, each track carries its artists; `track_artists` without `tracks` fails with 400. When `inc=tracks,track_sources`, each track carries its `sources`, as `inc=sources` on `GET /api/tracks` gives them; `track_sources` without `tracks` fails with 400. Track artists without direct credits inherit from the release (`source: release`). When `inc=entries`, `full_path` is included only for authenticated users with ManageLibraries permission.",
    )
}

#[cfg(feature = "docgen")]
fn search_release_covers_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Search release cover candidates").description(
        "Returns provider cover candidates for a release. Request body (JSON): `{ provider?, bypass_cover_cache? }`; an invalid `provider` id is rejected with 400; \
        `bypass_cover_cache: true` looks covers up again instead of using cached lookups. Providers may return \
        width, height, and selected_index for automatic selection.",
    )
}

pub fn release_routes() -> Router {
    Router::new()
        .route("/", get(get_releases))
        .route("/{id}", get(get_release))
        .route(
            "/{id}/chains",
            get(chains::get_release_chains).put(chains::replace_release_chains),
        )
        .route("/{id}/similar", get(similarity::get_similar_releases))
        .route("/{id}/covers/search", post(search_release_covers))
        .merge(route_covers::owner_cover_routes::<
            route_covers::ReleaseCovers,
        >())
}

#[cfg(feature = "docgen")]
pub(crate) fn release_openapi_routes() -> aide::axum::ApiRouter {
    use aide::axum::routing::{
        get_with,
        post_with,
    };

    aide::axum::ApiRouter::new()
        .api_route("/", get_with(get_releases, list_releases_docs))
        .api_route("/{id}", get_with(get_release, get_release_docs))
        .api_route(
            "/{id}/chains",
            get_with(chains::get_release_chains, chains::get_release_chains_docs).put_with(
                chains::replace_release_chains,
                chains::replace_release_chains_docs,
            ),
        )
        .api_route(
            "/{id}/similar",
            get_with(
                similarity::get_similar_releases,
                similarity::get_similar_releases_docs,
            ),
        )
        .api_route(
            "/{id}/covers/search",
            post_with(search_release_covers, search_release_covers_docs),
        )
        .merge(route_covers::owner_cover_openapi_routes::<
            route_covers::ReleaseCovers,
        >())
}

#[cfg(test)]
mod tests {
    use agdb::{
        DbAny,
        QueryBuilder,
    };
    use axum::{
        body::to_bytes,
        http::{
            HeaderMap,
            StatusCode,
            header::AUTHORIZATION,
        },
        response::IntoResponse,
    };

    use lyra_db::fixtures::insert_release as insert_test_release;
    use lyra_db::fixtures::{
        connect,
        insert_file_entry,
        insert_track,
    };
    use lyra_db::test_db::{
        TestDb,
        insert_library,
    };

    use crate::plugins::testing::init_library_test_state;
    use crate::services::testing::runtime_test_lock;

    use super::*;
    use lyra_db::nanoid;

    fn new_test_db() -> anyhow::Result<DbAny> {
        Ok(TestDb::new()?.into_inner())
    }

    fn insert_release_node(db: &mut DbAny) -> anyhow::Result<DbId> {
        let result = db.exec_mut(QueryBuilder::insert().nodes().count(1).query())?;
        result
            .ids()
            .first()
            .copied()
            .ok_or_else(|| anyhow::anyhow!("release insert returned no id"))
    }

    fn insert_cover_for_release(db: &mut DbAny, release_db_id: DbId) -> anyhow::Result<()> {
        let cover = lyra_db::Cover {
            db_id: None,
            id: nanoid(),
            path: crate::services::testing::existing_cover_path(),
            mime_type: "image/jpeg".to_string(),
            hash: "a".repeat(64),
            blurhash: Some("LKO2?U%2Tw=w]~RBVZRi};RPxuwH".to_string()),
            provider_id: None,
        };
        db.transaction_mut(|t| {
            lyra_db::covers::upsert(t, release_db_id, lyra_db::covers::CoverSource::Local, cover)
        })?;
        Ok(())
    }

    async fn setup_route_test() -> anyhow::Result<()> {
        init_library_test_state(std::path::PathBuf::from(".")).await
    }

    async fn create_admin_auth(username: &str) -> anyhow::Result<(HeaderMap, DbId)> {
        let user_db_id = {
            let mut db = STATE.db.write().await;
            lyra_db::roles::ensure_builtin_roles(&mut db)?;
            let user_db_id =
                lyra_db::users::create(&mut db, &lyra_db::fixtures::test_user(username)?)?;
            lyra_db::roles::ensure_user_has_role(
                &mut db,
                user_db_id,
                lyra_db::roles::BUILTIN_ADMIN_ROLE,
            )?;
            user_db_id
        };

        let session =
            crate::services::testing::create_session(user_db_id, Default::default()).await?;
        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION,
            format!("Bearer {}", session.token)
                .parse()
                .expect("valid auth header"),
        );
        Ok((headers, user_db_id))
    }

    async fn create_admin_headers(username: &str) -> anyhow::Result<HeaderMap> {
        Ok(create_admin_auth(username).await?.0)
    }

    #[test]
    fn parse_inc_accepts_covers() {
        let parsed = match parse_inc(Some(vec!["artists,covers,artist_covers".to_string()])) {
            Ok(value) => value,
            Err(_) => panic!("covers inc should parse"),
        };
        assert!(parsed.artists);
        assert!(!parsed.tracks);
        assert!(!parsed.entries);
        assert!(parsed.covers);
        assert!(parsed.artist_covers);
    }

    #[test]
    fn parse_inc_accepts_artist_covers_for_track_artists_alone() -> anyhow::Result<()> {
        let parsed = parse_inc(Some(vec!["tracks,track_artists,artist_covers".to_string()]))
            .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        assert!(!parsed.artists);
        assert!(parsed.track_artists);
        assert!(parsed.artist_covers);
        Ok(())
    }

    #[tokio::test]
    async fn parse_inc_rejects_values_without_what_they_require() -> anyhow::Result<()> {
        for (inc, message) in [
            ("track_artists", "track_artists requires tracks"),
            ("artists,track_artists", "track_artists requires tracks"),
            ("track_sources", "track_sources requires tracks"),
            (
                "tracks,artist_covers",
                "artist_covers requires artists or track_artists",
            ),
        ] {
            let Err(err) = parse_inc(Some(vec![inc.to_string()])) else {
                anyhow::bail!("inc={inc} should be rejected");
            };
            let response = err.into_response();
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            let body = to_bytes(response.into_body(), usize::MAX).await?;
            let text = std::str::from_utf8(&body)?;
            assert!(text.contains(message), "{text}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn parse_inc_error_mentions_covers() -> anyhow::Result<()> {
        let err = parse_inc(Some(vec!["unknown".to_string()])).expect_err("expected parse error");
        let response = err.into_response();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let body = to_bytes(response.into_body(), usize::MAX).await?;
        let text = std::str::from_utf8(&body)?;
        assert!(
            text.contains(
                "Supported values: artists, tracks, track_artists, track_sources, entries, covers, artist_covers, genres"
            )
        );
        Ok(())
    }

    #[test]
    fn release_list_query_reads_genre_and_artist_filters_from_the_query_string() {
        let uri: axum::http::Uri =
            "/?genre_id=g1,g2&artist_id=a1,a2&credit_role=release&exclude_credit_role=track"
                .parse()
                .expect("valid uri");
        let query = Query::<ReleaseListQuery>::try_from_uri(&uri)
            .expect("query parses")
            .0;
        assert_eq!(query.genre_id, Some(vec!["g1,g2".to_string()]));
        assert_eq!(
            query.artists,
            crate::routes::ArtistCreditQuery::new(&["a1,a2"], Some("release"), Some("track"))
        );
    }

    #[test]
    fn parse_id_list_splits_trims_and_dedupes_values() {
        let genre_ids = crate::routes::parse_id_list(Some(vec![
            "genre-rock, genre-jazz".to_string(),
            "genre-electronic, ,genre-rock".to_string(),
        ]));
        assert_eq!(
            genre_ids,
            vec!["genre-rock", "genre-jazz", "genre-electronic"]
        );
    }

    fn set_release_fields(
        db: &mut DbAny,
        release_db_id: DbId,
        sort_title: Option<&str>,
        release_date: Option<&str>,
    ) -> anyhow::Result<()> {
        let mut release = lyra_db::releases::get_by_id(db, release_db_id)?
            .ok_or_else(|| anyhow::anyhow!("release missing"))?;
        release.sort_title = sort_title.map(str::to_string);
        release.release_date = release_date.map(str::to_string);
        lyra_db::releases::update(db, &release)
    }

    async fn list_release_titles(
        headers: HeaderMap,
        sort_by: Option<&str>,
        sort_order: Option<&str>,
    ) -> anyhow::Result<Vec<String>> {
        let Json(page) = get_releases(
            headers,
            Query(ReleaseListQuery {
                inc: None,
                query: None,
                year: None,
                library_id: None,
                genre_id: None,
                artists: Default::default(),
                ids: Default::default(),
                sort_by: sort_by.map(|value| vec![value.to_string()]),
                sort_order: sort_order.map(str::to_string),
                personal: PersonalFilterQuery::default(),
                page: super::super::PageQuery::default(),
                seed: Default::default(),
                available: Default::default(),
            }),
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        Ok(page
            .items
            .into_iter()
            .map(|release| release.title)
            .collect())
    }

    #[tokio::test]
    async fn get_releases_defaults_to_sort_name_then_name_then_id() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        {
            let mut db = STATE.db.write().await;
            insert_test_release(&mut db, "Charlie")?;
            let zulu = insert_test_release(&mut db, "Zulu")?;
            set_release_fields(&mut db, zulu, Some("Alpha"), None)?;
            insert_test_release(&mut db, "Beta")?;
            insert_test_release(&mut db, "beta")?;
            for title in ["Mike", "Lima"] {
                let release = insert_test_release(&mut db, title)?;
                set_release_fields(&mut db, release, Some("Delta"), None)?;
            }
        }
        let headers = create_admin_headers("release-default-admin").await?;

        assert_eq!(
            list_release_titles(headers.clone(), None, None).await?,
            vec!["Zulu", "Beta", "beta", "Charlie", "Lima", "Mike"]
        );
        assert_eq!(
            list_release_titles(headers, Some("sort_name"), Some("descending")).await?,
            vec!["Lima", "Mike", "Charlie", "Beta", "beta", "Zulu"]
        );
        Ok(())
    }

    #[tokio::test]
    async fn get_releases_ids_keep_the_named_releases_and_reject_a_bad_value() -> anyhow::Result<()>
    {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        let (charlie, alpha) = {
            let mut db = STATE.db.write().await;
            let mut public_id = |title: &str| -> anyhow::Result<String> {
                let release = insert_test_release(&mut db, title)?;
                Ok(lyra_db::releases::get_by_id(&db, release)?
                    .ok_or_else(|| anyhow::anyhow!("release missing"))?
                    .id)
            };
            let ids = (public_id("Charlie")?, public_id("Alpha")?);
            public_id("Bravo")?;
            ids
        };
        let headers = create_admin_headers("release-ids-admin").await?;
        let list = async |query: String| {
            let uri: axum::http::Uri = format!("/?{query}").parse()?;
            let query = Query::<ReleaseListQuery>::try_from_uri(&uri)?;
            anyhow::Ok(get_releases(headers.clone(), query).await)
        };

        let Json(page) = list(format!("ids={charlie},{alpha},{charlie},{}", nanoid()))
            .await?
            .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        let titles: Vec<String> = page
            .items
            .into_iter()
            .map(|release| release.title)
            .collect();
        assert_eq!(titles, vec!["Alpha", "Charlie"]);
        assert_eq!(page.total, 2);

        for query in [
            "ids=".to_string(),
            format!("ids={}", vec![alpha.as_str(); 101].join(",")),
        ] {
            let Err(err) = list(query.clone()).await? else {
                anyhow::bail!("{query} should be rejected");
            };
            assert_eq!(
                err.into_response().status(),
                StatusCode::BAD_REQUEST,
                "{query}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn get_releases_resume_rechecks_access() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        let (user_db_id, library, releases) = {
            let mut db = STATE.db.write().await;
            let user_db_id = lyra_db::test_db::insert_user(&mut db, "release-resume")?;
            let library = insert_library(&mut db, "Release Resume", "/tmp/lyra-release-resume")?;
            lyra_db::libraries::grant_access(
                &mut *db,
                user_db_id,
                library,
                lyra_db::libraries::AccessKind::ReadWrite,
            )?;
            let mut releases = Vec::new();
            for title in ["First", "Second"] {
                let release = insert_test_release(&mut db, title)?;
                connect(&mut db, library, release)?;
                releases.push(release);
            }
            (user_db_id, library, releases)
        };
        let session =
            crate::services::testing::create_session(user_db_id, Default::default()).await?;
        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION,
            format!("Bearer {}", session.token)
                .parse()
                .expect("valid auth header"),
        );
        let page = |offset: u64| {
            Query(ReleaseListQuery {
                inc: None,
                query: None,
                year: None,
                library_id: None,
                genre_id: None,
                artists: Default::default(),
                ids: Default::default(),
                sort_by: None,
                sort_order: None,
                personal: PersonalFilterQuery::default(),
                page: super::super::PageQuery {
                    limit: Some(1),
                    offset: Some(offset),
                },
                seed: Default::default(),
                available: Default::default(),
            })
        };

        let Json(first) = get_releases(headers.clone(), page(0))
            .await
            .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        assert_eq!(first.items.len(), 1);
        assert_eq!(first.total, 2);

        {
            let mut db = STATE.db.write().await;
            for release in releases {
                lyra_db::graph::remove_edges_between(&mut *db, library, release)?;
            }
        }

        let Json(second) = get_releases(headers, page(1))
            .await
            .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        assert!(second.items.is_empty());
        assert_eq!(second.total, 0);
        Ok(())
    }

    #[tokio::test]
    async fn release_list_entries_leave_out_libraries_the_caller_cannot_see() -> anyhow::Result<()>
    {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        let principal = {
            let mut db = STATE.db.write().await;
            let user_db_id = lyra_db::test_db::insert_user(&mut db, "release-entry-manager")?;
            let shown = insert_library(&mut db, "Shown", "/music/shown")?;
            let hidden = insert_library(&mut db, "Hidden", "/music/hidden")?;
            let shown_public_id = lyra_db::libraries::get_by_id(&*db, shown)?
                .ok_or_else(|| anyhow::anyhow!("library missing"))?
                .id;
            let release = insert_test_release(&mut db, "Spanning")?;
            let track = insert_track(&mut db, "Shared")?;
            lyra_db::fixtures::link_track(&mut db, release, track)?;
            for library in [shown, hidden] {
                connect(&mut db, library, release)?;
                connect(&mut db, library, track)?;
            }
            let shown_file = insert_file_entry(&mut db, shown, "shown.flac")?;
            let hidden_file = insert_file_entry(&mut db, hidden, "hidden.flac")?;
            connect(&mut db, track, shown_file)?;
            connect(&mut db, track, hidden_file)?;
            Principal::for_user(
                &*db,
                user_db_id,
                vec![Permission::ManageLibraries],
                std::collections::HashSet::from([shown_public_id]),
            )
        };

        let page = list_release_responses(
            &principal,
            ReleaseListOptions {
                inc: Some(vec!["entries".to_string()]),
                query: None,
                year: None,
                library_id: None,
                genre_id: None,
                artists: Default::default(),
                ids: Default::default(),
                sort_by: None,
                sort_order: None,
                personal: catalog::PersonalFilter::default(),
                available: None,
                page_request: crate::routes::PageRequest::first(100),
            },
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;

        let items = serde_json::to_value(page.items)?;
        let entries = items[0]["entries"]
            .as_array()
            .ok_or_else(|| anyhow::anyhow!("expected entries"))?;
        assert_eq!(entries.len(), 1, "{entries:?}");
        assert_eq!(entries[0]["name"], "shown.flac");
        assert_eq!(entries[0]["full_path"], "/music/shown.flac");
        Ok(())
    }

    #[tokio::test]
    async fn list_release_responses_filter_by_artist_credit_role() -> anyhow::Result<()> {
        use lyra_db::{
            fixtures::insert_artist,
            test_db::connect_artist,
        };

        let _guard = runtime_test_lock().await;
        setup_route_test().await?;
        let (principal, ada, hidden_artist) = {
            let mut db = STATE.db.write().await;
            let shown = insert_library(&mut db, "Shown Credits", "/tmp/lyra-shown-credits")?;
            let hidden = insert_library(&mut db, "Hidden Credits", "/tmp/lyra-hidden-credits")?;
            let ada = insert_artist(&mut db, "Ada")?;
            let bea = insert_artist(&mut db, "Bea")?;
            let hidden_artist = insert_artist(&mut db, "Hidden Artist")?;
            for (library, title, artist, track_artist) in [
                (shown, "Ada Album", ada, ada),
                (shown, "Bea Album", bea, ada),
                (shown, "Bea Solo", bea, bea),
                (hidden, "Secret Album", hidden_artist, ada),
            ] {
                let release = insert_test_release(&mut db, title)?;
                connect(&mut db, library, release)?;
                connect_artist(&mut db, release, artist)?;
                let track = insert_track(&mut db, &format!("{title} Track"))?;
                lyra_db::fixtures::link_track(&mut db, release, track)?;
                connect_artist(&mut db, track, track_artist)?;
            }
            let user = lyra_db::test_db::insert_user(&mut db, &nanoid())?;
            let shown_id = lyra_db::libraries::get_by_id(&*db, shown)?
                .ok_or_else(|| anyhow::anyhow!("library missing"))?
                .id;
            let public_id = |id| -> anyhow::Result<String> {
                lyra_db::lookup::find_id_by_db_id(&*db, id)?
                    .ok_or_else(|| anyhow::anyhow!("public id missing"))
            };
            (
                Principal::for_user(
                    &*db,
                    user,
                    Vec::new(),
                    std::collections::HashSet::from([shown_id]),
                ),
                public_id(ada)?,
                public_id(hidden_artist)?,
            )
        };
        let list = |artists| {
            list_release_responses(
                &principal,
                ReleaseListOptions {
                    inc: None,
                    query: None,
                    year: None,
                    library_id: None,
                    genre_id: None,
                    artists,
                    ids: Default::default(),
                    sort_by: None,
                    sort_order: None,
                    personal: catalog::PersonalFilter::default(),
                    available: None,
                    page_request: crate::routes::PageRequest::first(100),
                },
            )
        };

        for (role, excluding, expected) in [
            (None, None, vec!["Ada Album", "Bea Album"]),
            (Some("release"), None, vec!["Ada Album"]),
            (Some("track"), None, vec!["Ada Album", "Bea Album"]),
            (Some("track"), Some("release"), vec!["Bea Album"]),
        ] {
            let page = list(crate::routes::ArtistCreditQuery::new(
                &[ada.as_str()],
                role,
                excluding,
            ))
            .await
            .map_err(|err| anyhow::anyhow!("{err:?}"))?;
            let titles = page
                .items
                .into_iter()
                .map(|release| release.title)
                .collect::<Vec<_>>();
            assert_eq!(
                titles, expected,
                "credit_role {role:?}, excluding {excluding:?}"
            );
            assert_eq!(page.total, expected.len() as u64);
        }

        let status =
            |result: Result<_, AppError>| result.err().map(|err| err.into_response().status());
        assert_eq!(
            status(
                list(crate::routes::ArtistCreditQuery::new(
                    &[hidden_artist.as_str()],
                    None,
                    None
                ))
                .await
            ),
            Some(StatusCode::NOT_FOUND)
        );
        assert_eq!(
            status(
                list(crate::routes::ArtistCreditQuery::new(
                    &[],
                    Some("release"),
                    None
                ))
                .await
            ),
            Some(StatusCode::BAD_REQUEST)
        );
        Ok(())
    }

    #[tokio::test]
    async fn list_release_responses_filter_artist_credits_by_type() -> anyhow::Result<()> {
        use lyra_db::{
            CreditType,
            fixtures::{
                connect_credit,
                insert_artist,
            },
        };

        let _guard = runtime_test_lock().await;
        setup_route_test().await?;
        let (principal, ada) = {
            let mut db = STATE.db.write().await;
            let library = insert_library(&mut db, "Typed Credits", "/tmp/lyra-typed-credits")?;
            let ada = insert_artist(&mut db, "Ada")?;
            let mut release =
                |title: &str, own: &[CreditType], tracks: &[CreditType]| -> anyhow::Result<()> {
                    let release = insert_test_release(&mut db, title)?;
                    connect(&mut db, library, release)?;
                    for credit_type in own {
                        connect_credit(&mut db, release, ada, *credit_type, None, 0)?;
                    }
                    let track = insert_track(&mut db, &format!("{title} Track"))?;
                    lyra_db::fixtures::link_track(&mut db, release, track)?;
                    for (order, credit_type) in tracks.iter().enumerate() {
                        connect_credit(&mut db, track, ada, *credit_type, None, order as u64)?;
                    }
                    Ok(())
                };
            release("Ada Produced", &[CreditType::Producer], &[])?;
            release(
                "Guest Production",
                &[],
                &[CreditType::Artist, CreditType::Producer],
            )?;
            release("Composed For", &[], &[CreditType::Composer])?;
            release(
                "Produced Twice",
                &[CreditType::Producer],
                &[CreditType::Producer],
            )?;
            let user = lyra_db::test_db::insert_user(&mut db, &nanoid())?;
            let library_id = lyra_db::libraries::get_by_id(&*db, library)?
                .ok_or_else(|| anyhow::anyhow!("library missing"))?
                .id;
            let ada = lyra_db::lookup::find_id_by_db_id(&*db, ada)?
                .ok_or_else(|| anyhow::anyhow!("public id missing"))?;
            (
                Principal::for_user(
                    &*db,
                    user,
                    Vec::new(),
                    std::collections::HashSet::from([library_id]),
                ),
                ada,
            )
        };
        let list = |artists| {
            list_release_responses(
                &principal,
                ReleaseListOptions {
                    inc: None,
                    query: None,
                    year: None,
                    library_id: None,
                    genre_id: None,
                    artists,
                    ids: Default::default(),
                    sort_by: None,
                    sort_order: None,
                    personal: catalog::PersonalFilter::default(),
                    available: None,
                    page_request: crate::routes::PageRequest::first(100),
                },
            )
        };

        for (role, excluding, types, exclude_types, expected) in [
            (
                None,
                None,
                Some("producer"),
                None,
                vec!["Ada Produced", "Guest Production", "Produced Twice"],
            ),
            (
                Some("track"),
                Some("release"),
                Some("Producer"),
                None,
                vec!["Guest Production"],
            ),
            (
                None,
                None,
                None,
                Some("producer"),
                vec!["Composed For", "Guest Production"],
            ),
            (Some("release"), None, None, Some("producer"), vec![]),
        ] {
            let filter = crate::routes::ArtistCreditQuery::new(&[ada.as_str()], role, excluding)
                .with_types(types, exclude_types);
            let page = list(filter)
                .await
                .map_err(|err| anyhow::anyhow!("{err:?}"))?;
            let titles = page
                .items
                .into_iter()
                .map(|release| release.title)
                .collect::<Vec<_>>();
            assert_eq!(
                titles, expected,
                "credit_role {role:?}, excluding {excluding:?}, types {types:?}, excluding types \
                 {exclude_types:?}"
            );
            assert_eq!(page.total, expected.len() as u64);
        }

        let status =
            |result: Result<_, AppError>| result.err().map(|err| err.into_response().status());
        assert_eq!(
            status(
                list(
                    crate::routes::ArtistCreditQuery::new(&[], None, None)
                        .with_types(Some("producer"), None)
                )
                .await
            ),
            Some(StatusCode::BAD_REQUEST)
        );
        Ok(())
    }

    #[tokio::test]
    async fn get_release_includes_its_description() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        let release_id = {
            let mut db = STATE.db.write().await;
            let release_db_id = insert_test_release(&mut db, "Described")?;
            let mut release = lyra_db::releases::get_by_id(&*db, release_db_id)?
                .ok_or_else(|| anyhow::anyhow!("release missing"))?;
            release.description = Some("About the release".to_string());
            lyra_db::releases::update(&mut db, &release)?;
            release.id
        };
        let headers = create_admin_headers("release-description-admin").await?;

        let Json(response) =
            get_release(headers, Path(release_id), Query(ReleaseQuery { inc: None }))
                .await
                .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        assert_eq!(
            serde_json::to_value(response)?["description"],
            "About the release"
        );
        Ok(())
    }

    #[tokio::test]
    async fn get_releases_orders_partial_release_dates() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        {
            let mut db = STATE.db.write().await;
            for (title, date) in [
                ("Day", "2004-05-06"),
                ("Next Year", "2005"),
                ("Year", "2004"),
                ("Earlier", "1999-12-31"),
                ("Month", "2004-05"),
            ] {
                let release = insert_test_release(&mut db, title)?;
                set_release_fields(&mut db, release, None, Some(date))?;
            }
        }
        let headers = create_admin_headers("release-date-admin").await?;

        assert_eq!(
            list_release_titles(headers.clone(), Some("release_date"), None).await?,
            vec!["Earlier", "Year", "Month", "Day", "Next Year"]
        );
        assert_eq!(
            list_release_titles(headers, Some("release_date"), Some("descending")).await?,
            vec!["Next Year", "Day", "Month", "Year", "Earlier"]
        );
        Ok(())
    }

    #[tokio::test]
    async fn get_releases_sorts_missing_release_dates_last_in_both_directions() -> anyhow::Result<()>
    {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        {
            let mut db = STATE.db.write().await;
            for (title, date) in [
                ("Undated", None),
                ("Old", Some("1990")),
                ("New", Some("2020")),
            ] {
                let release = insert_test_release(&mut db, title)?;
                set_release_fields(&mut db, release, None, date)?;
            }
        }
        let headers = create_admin_headers("release-undated-admin").await?;

        assert_eq!(
            list_release_titles(headers.clone(), Some("release_date"), Some("ascending")).await?,
            vec!["Old", "New", "Undated"]
        );
        assert_eq!(
            list_release_titles(headers, Some("release_date"), Some("descending")).await?,
            vec!["New", "Old", "Undated"]
        );
        Ok(())
    }

    #[tokio::test]
    async fn get_releases_orders_query_matches_by_relevance() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        {
            let mut db = STATE.db.write().await;
            let library = insert_library(&mut db, "Relevance", "/tmp/lyra-relevance")?;
            for title in ["A Blue", "Blue"] {
                let release = insert_test_release(&mut db, title)?;
                connect(&mut db, library, release)?;
            }
        }
        let headers = create_admin_headers("release-relevance-admin").await?;

        let Json(page) = get_releases(
            headers,
            Query(ReleaseListQuery {
                inc: None,
                query: Some("blue".to_string()),
                year: None,
                library_id: None,
                genre_id: None,
                artists: Default::default(),
                ids: Default::default(),
                sort_by: None,
                sort_order: None,
                personal: PersonalFilterQuery::default(),
                page: super::super::PageQuery::default(),
                seed: Default::default(),
                available: Default::default(),
            }),
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;

        let titles: Vec<String> = page
            .items
            .into_iter()
            .map(|release| release.title)
            .collect();
        assert_eq!(titles, vec!["Blue", "A Blue"]);
        Ok(())
    }

    #[tokio::test]
    async fn get_releases_scopes_by_library_id() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        let visible_library_id = {
            let mut db = STATE.db.write().await;
            let visible_library =
                insert_library(&mut db, "Visible Releases", "/tmp/lyra-visible-releases")?;
            let hidden_library =
                insert_library(&mut db, "Hidden Releases", "/tmp/lyra-hidden-releases")?;
            let visible_release = insert_test_release(&mut db, "Visible Release")?;
            let hidden_release = insert_test_release(&mut db, "Hidden Release")?;
            connect(&mut db, visible_library, visible_release)?;
            connect(&mut db, hidden_library, hidden_release)?;

            lyra_db::libraries::get_by_id(&db, visible_library)?
                .ok_or_else(|| anyhow::anyhow!("visible library missing"))?
                .id
        };
        let headers = create_admin_headers("release-scope-admin").await?;

        let Json(page) = get_releases(
            headers,
            Query(ReleaseListQuery {
                inc: None,
                query: None,
                year: None,
                library_id: Some(visible_library_id),
                genre_id: None,
                artists: Default::default(),
                ids: Default::default(),
                sort_by: None,
                sort_order: None,
                personal: PersonalFilterQuery::default(),
                page: super::super::PageQuery::default(),
                seed: Default::default(),
                available: Default::default(),
            }),
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;

        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].title, "Visible Release");
        assert_eq!(page.total, page.items.len() as u64);
        Ok(())
    }

    /// A release in `library` holding a track of 1 s that plays, one of 2 s whose only file is
    /// missing, and one of unknown length; its id and public id.
    fn insert_totalled_release(
        db: &mut DbAny,
        library: DbId,
        title: &str,
    ) -> anyhow::Result<(DbId, String)> {
        insert_release_with_tracks(
            db,
            library,
            title,
            &[(Some(1_000), false), (Some(2_000), true), (None, false)],
        )
    }

    /// A release in `library` holding a track of each length, whose only file is missing when
    /// its flag is set; its id and public id.
    fn insert_release_with_tracks(
        db: &mut DbAny,
        library: DbId,
        title: &str,
        tracks: &[(Option<u64>, bool)],
    ) -> anyhow::Result<(DbId, String)> {
        let release = insert_test_release(db, title)?;
        connect(db, library, release)?;
        for (position, (duration_ms, missing)) in tracks.iter().enumerate() {
            let track = insert_track(db, &format!("{title} {position}"))?;
            lyra_db::fixtures::link_track(db, release, track)?;
            if let Some(duration_ms) = duration_ms {
                let mut stored = lyra_db::tracks::get_by_id(db, track)?
                    .ok_or_else(|| anyhow::anyhow!("track missing"))?;
                stored.duration_ms = Some(*duration_ms);
                lyra_db::tracks::update(db, &stored)?;
            }
            if *missing {
                let entry = insert_file_entry(db, library, &format!("{}.flac", nanoid()))?;
                lyra_db::fixtures::insert_track_source(db, track, entry, &nanoid())?;
                lyra_db::entries::set_missing(db, &[entry], 1)?;
            }
        }
        let id = lyra_db::releases::get_by_id(db, release)?
            .ok_or_else(|| anyhow::anyhow!("release missing"))?
            .id;
        Ok((release, id))
    }

    fn totals(release: &ReleaseResponse) -> (Option<u64>, Option<u64>) {
        (release.track_count, release.total_duration_ms)
    }

    #[tokio::test]
    async fn release_totals_count_the_tracks_available_keeps() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;
        let release_id = {
            let mut db = STATE.db.write().await;
            let library = insert_library(&mut db, "Totals", "/tmp/lyra-release-totals")?;
            insert_totalled_release(&mut db, library, "Totalled")?.1
        };
        let headers = create_admin_headers("release-totals-admin").await?;

        for (available, expected, listed_tracks) in [
            ("", (Some(3), Some(3_000)), 3),
            ("&available=true", (Some(2), Some(1_000)), 3),
            ("&available=false", (Some(1), Some(2_000)), 3),
        ] {
            let uri: axum::http::Uri = format!("/api/releases?inc=tracks{available}").parse()?;
            let Json(page) = get_releases(headers.clone(), Query::try_from_uri(&uri)?)
                .await
                .map_err(|err| anyhow::anyhow!("{err:?}"))?;
            assert_eq!(page.items.len(), 1, "{available}");
            assert_eq!(totals(&page.items[0]), expected, "{available}");
            let tracks = page.items[0].tracks.as_ref().map(Vec::len);
            assert_eq!(tracks, Some(listed_tracks), "{available}");
        }

        let Json(release) =
            get_release(headers, Path(release_id), Query(ReleaseQuery { inc: None }))
                .await
                .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        assert_eq!(totals(&release), (Some(3), Some(3_000)));
        Ok(())
    }

    #[tokio::test]
    async fn release_totals_order_the_sort_on_them_under_availability() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;
        {
            let mut db = STATE.db.write().await;
            let library = insert_library(&mut db, "Sorted Totals", "/tmp/lyra-sorted-totals")?;
            insert_release_with_tracks(
                &mut db,
                library,
                "Many",
                &[(Some(500), false), (Some(500), false), (Some(10_000), true)],
            )?;
            insert_release_with_tracks(
                &mut db,
                library,
                "Long",
                &[(Some(5_000), false), (Some(1), true), (Some(1), true)],
            )?;
        }
        let headers = create_admin_headers("sorted-totals-admin").await?;

        for (query, expected) in [
            (
                "available=true&sort_by=track_count&sort_order=descending",
                [("Many", 2, 1_000), ("Long", 1, 5_000)],
            ),
            (
                "available=true&sort_by=total_duration&sort_order=descending",
                [("Long", 1, 5_000), ("Many", 2, 1_000)],
            ),
            (
                "available=false&sort_by=track_count&sort_order=descending",
                [("Long", 2, 2), ("Many", 1, 10_000)],
            ),
            (
                "available=false&sort_by=total_duration&sort_order=descending",
                [("Many", 1, 10_000), ("Long", 2, 2)],
            ),
        ] {
            let uri: axum::http::Uri = format!("/api/releases?{query}").parse()?;
            let Json(page) = get_releases(headers.clone(), Query::try_from_uri(&uri)?)
                .await
                .map_err(|err| anyhow::anyhow!("{err:?}"))?;
            let listed = page
                .items
                .iter()
                .map(|release| {
                    (
                        release.title.as_str(),
                        release.track_count.unwrap_or_default(),
                        release.total_duration_ms.unwrap_or_default(),
                    )
                })
                .collect::<Vec<_>>();
            assert_eq!(listed, expected, "{query}");
        }
        Ok(())
    }

    #[tokio::test]
    async fn similar_releases_carry_their_totals() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;
        let (seed_id, candidate) = {
            let mut db = STATE.db.write().await;
            let library = insert_library(&mut db, "Similar Totals", "/tmp/lyra-similar-totals")?;
            let (_, seed_id) = insert_totalled_release(&mut db, library, "Seed")?;
            let candidate = insert_totalled_release(&mut db, library, "Candidate")?;
            (seed_id, candidate)
        };
        let plugins_dir = tempfile::tempdir()?;
        crate::plugins::testing::write_plugin(
            &plugins_dir.path().join("similartotals"),
            "similartotals",
            &["lyra.metadata"],
            &format!(
                r#"
                    local metadata = require("@lyra/metadata")
                    metadata.Provider.new("similartotals"):similar_releases({{}}, function()
                        return {{
                            candidates = {{ {{ release_db_id = {}, release_id = {:?} }} }},
                        }}
                    end)
                "#,
                candidate.0.0, candidate.1
            ),
        )?;
        let (runtime, errors) =
            crate::plugins::executor::PluginExecutorHandle::discover_from_plugins_dir_with_db_and_modules(
                plugins_dir.path().to_path_buf(),
                crate::plugins::server::load_server_info().await?,
                crate::plugins::auth::AuthCapabilities::from_config(&STATE.config().auth),
                STATE.db.get(),
                Vec::new(),
                Some(STATE.settings.clone()),
            )?;
        anyhow::ensure!(errors.is_empty(), "{errors:?}");
        runtime.exec_plugin("similartotals").await?;
        crate::plugins::STATE.publish_runtime(&STATE.generation(), runtime);
        let headers = create_admin_headers("similar-totals-admin").await?;

        let similar = similarity::get_similar_releases(
            headers,
            Path(seed_id),
            Query(similarity::SimilarReleasesQuery {
                limit: None,
                inc: None,
            }),
        )
        .await;
        crate::plugins::STATE.clear_runtime();
        let Json(items) = similar.map_err(|err| anyhow::anyhow!("{err:?}"))?;
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].id, candidate.1);
        assert_eq!(totals(&items[0]), (Some(3), Some(3_000)));
        Ok(())
    }

    #[tokio::test]
    async fn get_similar_releases_returns_empty_array_without_handlers() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        let release_id = {
            let mut db = STATE.db.write().await;
            let library = insert_library(&mut db, "Similar", "/tmp/lyra-similar")?;
            let release_db_id = insert_test_release(&mut db, "Seed Release")?;
            connect(&mut db, library, release_db_id)?;
            lyra_db::releases::get_by_id(&*db, release_db_id)?
                .ok_or_else(|| anyhow::anyhow!("seed release missing"))?
                .id
        };
        let headers = create_admin_headers("similar-release-admin").await?;

        let Json(items) = similarity::get_similar_releases(
            headers,
            Path(release_id),
            Query(similarity::SimilarReleasesQuery {
                limit: None,
                inc: None,
            }),
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;

        assert!(items.is_empty());
        Ok(())
    }

    /// Lists releases similar to a fresh seed as a fresh admin, deleted at gap `gap`.
    async fn similar_releases_as_deleted_caller(
        gap: Option<usize>,
    ) -> anyhow::Result<(bool, axum::http::StatusCode)> {
        let release_id = {
            let mut db = STATE.db.write().await;
            let library = insert_library(&mut db, "Similar", "/tmp/lyra-similar")?;
            let release_db_id = insert_test_release(&mut db, "Seed Release")?;
            connect(&mut db, library, release_db_id)?;
            lyra_db::releases::get_by_id(&*db, release_db_id)?
                .ok_or_else(|| anyhow::anyhow!("seed release missing"))?
                .id
        };
        let (headers, user_db_id) =
            create_admin_auth(&format!("similar-caller-{}", lyra_db::nanoid())).await?;
        let (reached, result) = crate::services::testing::run_with_recycle_at(
            gap,
            similarity::get_similar_releases(
                headers,
                Path(release_id),
                Query(similarity::SimilarReleasesQuery {
                    limit: None,
                    inc: None,
                }),
            ),
            |db| {
                db.transaction_mut(|t| lyra_db::users::delete_user(t, user_db_id))
                    .expect("delete caller");
            },
        )
        .await;
        let status = result.map_or_else(
            |error| axum::response::IntoResponse::into_response(error).status(),
            |_| axum::http::StatusCode::OK,
        );
        Ok((reached, status))
    }

    #[tokio::test]
    async fn get_similar_releases_rejects_a_caller_deleted_mid_request() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;
        let (_, control) = similar_releases_as_deleted_caller(None).await?;
        assert_eq!(control, axum::http::StatusCode::OK);
        crate::services::testing::for_each_db_gap(
            similar_releases_as_deleted_caller,
            async |gap, status| {
                assert_eq!(status, axum::http::StatusCode::UNAUTHORIZED, "gap {gap}");
                Ok(())
            },
        )
        .await
    }

    #[tokio::test]
    async fn get_releases_filters_top_level_personal_rating() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;
        let (headers, user_db_id) = create_admin_auth("release-rating-admin").await?;

        {
            let mut db = STATE.db.write().await;
            let rated_release = insert_test_release(&mut db, "Rated Release")?;
            let unrated_release = insert_test_release(&mut db, "Unrated Release")?;
            let five_star_release = insert_test_release(&mut db, "Five Star Release")?;
            let unrated_track = insert_track(&mut db, "Unrated Nested Track")?;
            let rated_track = insert_track(&mut db, "Rated Nested Track")?;
            lyra_db::fixtures::link_track(&mut db, rated_release, unrated_track)?;
            lyra_db::fixtures::link_track(&mut db, unrated_release, rated_track)?;
            lyra_db::ratings::upsert(
                &mut *db,
                user_db_id,
                rated_release,
                lyra_db::ratings::RatingValue::new(4).unwrap(),
                1,
            )?;
            lyra_db::ratings::upsert(
                &mut *db,
                user_db_id,
                five_star_release,
                lyra_db::ratings::RatingValue::new(5).unwrap(),
                1,
            )?;
            lyra_db::ratings::upsert(
                &mut *db,
                user_db_id,
                rated_track,
                lyra_db::ratings::RatingValue::new(4).unwrap(),
                1,
            )?;
        }

        let Json(page) = get_releases(
            headers,
            Query(ReleaseListQuery {
                inc: Some(vec!["tracks".to_string()]),
                query: None,
                year: None,
                library_id: None,
                genre_id: None,
                artists: Default::default(),
                ids: Default::default(),
                sort_by: None,
                sort_order: None,
                personal: PersonalFilterQuery::from_bounds(Some(4), Some(4)),
                page: super::super::PageQuery::default(),
                seed: Default::default(),
                available: Default::default(),
            }),
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;

        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].title, "Rated Release");
        assert_eq!(
            page.items[0]
                .tracks
                .as_ref()
                .and_then(|tracks| tracks.first())
                .map(|track| track.title.as_str()),
            Some("Unrated Nested Track"),
        );
        Ok(())
    }

    #[tokio::test]
    async fn get_releases_filters_by_genre_id() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        let rock_genre_id = {
            let mut db = STATE.db.write().await;
            let rock_release = insert_test_release(&mut db, "Rock Release")?;
            let jazz_release = insert_test_release(&mut db, "Jazz Release")?;
            lyra_db::genres::sync_release_genres(&mut *db, rock_release, &["Rock".to_string()])?;
            lyra_db::genres::sync_release_genres(&mut *db, jazz_release, &["Jazz".to_string()])?;
            lyra_db::genres::get_for_release(&*db, rock_release)?
                .into_iter()
                .next()
                .ok_or_else(|| anyhow::anyhow!("rock genre missing"))?
                .id
        };
        let headers = create_admin_headers("release-genre-filter-admin").await?;

        let Json(page) = get_releases(
            headers,
            Query(ReleaseListQuery {
                inc: None,
                query: None,
                year: None,
                library_id: None,
                genre_id: Some(vec![rock_genre_id]),
                artists: Default::default(),
                ids: Default::default(),
                sort_by: None,
                sort_order: None,
                personal: PersonalFilterQuery::default(),
                page: super::super::PageQuery::default(),
                seed: Default::default(),
                available: Default::default(),
            }),
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;

        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].title, "Rock Release");
        assert_eq!(page.total, page.items.len() as u64);
        Ok(())
    }

    #[tokio::test]
    async fn get_releases_answers_a_hidden_genre_filter_like_a_missing_one() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        let (user_db_id, hidden_genre_id) = {
            let mut db = STATE.db.write().await;
            let user_db_id = lyra_db::test_db::insert_user(&mut db, "release-hidden-genre")?;
            let hidden_library = insert_library(
                &mut db,
                "Hidden Genre Releases",
                "/tmp/lyra-hidden-genre-releases",
            )?;
            let hidden_release = insert_test_release(&mut db, "Hidden Genre Release")?;
            connect(&mut db, hidden_library, hidden_release)?;
            lyra_db::genres::sync_release_genres(
                &mut *db,
                hidden_release,
                &["Hidden Filter Genre".to_string()],
            )?;
            let hidden_genre_id = lyra_db::genres::get_for_release(&*db, hidden_release)?
                .into_iter()
                .next()
                .ok_or_else(|| anyhow::anyhow!("hidden genre missing"))?
                .id;
            (user_db_id, hidden_genre_id)
        };
        let session =
            crate::services::testing::create_session(user_db_id, Default::default()).await?;
        let mut headers = HeaderMap::new();
        headers.insert(
            AUTHORIZATION,
            format!("Bearer {}", session.token)
                .parse()
                .expect("valid auth header"),
        );
        let filtered = |genre_id: String| {
            Query(ReleaseListQuery {
                inc: None,
                query: None,
                year: None,
                library_id: None,
                genre_id: Some(vec![genre_id]),
                artists: Default::default(),
                ids: Default::default(),
                sort_by: None,
                sort_order: None,
                personal: PersonalFilterQuery::default(),
                page: super::super::PageQuery::default(),
                seed: Default::default(),
                available: Default::default(),
            })
        };

        let missing_genre_id = nanoid();
        let Err(hidden) = get_releases(headers.clone(), filtered(hidden_genre_id.clone())).await
        else {
            return Err(anyhow::anyhow!("a hidden genre filter should be refused"));
        };
        let Err(missing) = get_releases(headers, filtered(missing_genre_id.clone())).await else {
            return Err(anyhow::anyhow!("a missing genre filter should be refused"));
        };
        assert_eq!(
            format!("{hidden:?}").replace(&hidden_genre_id, "ID"),
            format!("{missing:?}").replace(&missing_genre_id, "ID"),
        );
        assert_eq!(hidden.into_response().status(), StatusCode::NOT_FOUND);
        Ok(())
    }

    #[test]
    fn release_response_omits_cover_field_when_not_requested() -> anyhow::Result<()> {
        let response = ReleaseResponse {
            id: String::new(),
            title: "Test Release".to_string(),
            sort_title: None,
            release_type: None,
            secondary_types: None,
            artists: None,
            tracks: None,
            entries: None,
            release_date: None,
            description: None,
            track_count: None,
            total_duration_ms: None,
            genres: None,
            cover: None,
            available: Some(true),
        };

        let value = serde_json::to_value(response)?;
        assert!(value.get("cover").is_none());
        Ok(())
    }

    #[test]
    fn release_response_serializes_cover_as_null() -> anyhow::Result<()> {
        let response = ReleaseResponse {
            id: String::new(),
            title: "Test Release".to_string(),
            sort_title: None,
            release_type: None,
            secondary_types: None,
            artists: None,
            tracks: None,
            entries: None,
            release_date: None,
            description: None,
            track_count: None,
            total_duration_ms: None,
            genres: None,
            cover: Some(None),
            available: Some(true),
        };

        let value = serde_json::to_value(response)?;
        assert!(value.get("cover").is_some_and(serde_json::Value::is_null));
        Ok(())
    }

    fn release_cover(
        db: &DbAny,
        release_db_id: DbId,
        include: bool,
    ) -> anyhow::Result<Option<Option<crate::routes::responses::CoverResponse>>> {
        let covers = crate::services::covers::shown::resolve(
            db,
            &crate::services::covers::display::CoverFilter::new(
                &crate::services::catalog::Viewer::System,
            ),
            &[CoverTarget::Release(release_db_id)],
        )?;
        Ok(route_covers::cover_field(
            &covers,
            include,
            Some(release_db_id),
        ))
    }

    #[test]
    fn a_cover_not_requested_is_left_out() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let release_db_id = insert_release_node(&mut db)?;
        insert_cover_for_release(&mut db, release_db_id)?;
        assert!(release_cover(&db, release_db_id, false)?.is_none());
        Ok(())
    }

    #[test]
    fn a_missing_cover_is_null() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let release_db_id = insert_release_node(&mut db)?;
        assert!(matches!(
            release_cover(&db, release_db_id, true)?,
            Some(None)
        ));
        Ok(())
    }

    #[test]
    fn a_cover_carries_its_metadata() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let release_db_id = insert_release_node(&mut db)?;
        insert_cover_for_release(&mut db, release_db_id)?;

        let cover = release_cover(&db, release_db_id, true)?
            .flatten()
            .ok_or_else(|| anyhow::anyhow!("expected cover metadata"))?;

        assert_eq!(
            cover.url,
            format!("/api/covers/{}?v={}", cover.id, cover.hash)
        );
        assert_eq!(cover.mime_type, "image/jpeg");
        assert_eq!(cover.hash, "a".repeat(64));
        Ok(())
    }
}

#[cfg(all(test, feature = "nightly"))]
mod benches {
    extern crate test;

    use agdb::{
        DbAny,
        DbId,
    };
    use test::{
        Bencher,
        black_box,
    };

    use super::*;
    use lyra_db::fixtures::insert_release as insert_test_release;
    use lyra_db::fixtures::{
        connect,
        insert_track,
        test_user,
    };
    use lyra_db::test_db::new_test_db;

    struct ReleaseSortBench {
        db: DbAny,
        viewer: catalog::Viewer,
    }

    fn update_track_duration(db: &mut DbAny, track_db_id: DbId, duration_ms: u64) {
        let mut track = lyra_db::tracks::get_by_id(db, track_db_id)
            .unwrap()
            .expect("track exists");
        track.duration_ms = Some(duration_ms);
        lyra_db::tracks::update(db, &track).unwrap();
    }

    fn seed_release_sort_bench(
        release_count: usize,
        tracks_per_release: usize,
        listens_per_track: usize,
    ) -> ReleaseSortBench {
        let mut db = new_test_db().unwrap();
        let user_db_id =
            lyra_db::users::create(&mut db, &test_user("release-sort-bench").unwrap()).unwrap();
        for release_idx in 0..release_count {
            let release_db_id =
                insert_test_release(&mut db, &format!("Release {release_idx:04}")).unwrap();
            for track_idx in 0..tracks_per_release {
                let track_db_id = insert_track(
                    &mut db,
                    &format!("Release {release_idx:04} Track {track_idx:02}"),
                )
                .unwrap();
                update_track_duration(
                    &mut db,
                    track_db_id,
                    60_000 + ((release_idx + track_idx) % 300) as u64 * 1_000,
                );
                for listen_idx in 0..listens_per_track {
                    lyra_db::fixtures::insert_listen(
                        &mut db,
                        user_db_id,
                        track_db_id,
                        ((release_idx * tracks_per_release * listens_per_track)
                            + (track_idx * listens_per_track)
                            + listen_idx) as u64
                            * 1_000,
                    )
                    .unwrap();
                }
                connect(&mut db, release_db_id, track_db_id).unwrap();
            }
        }

        let principal = crate::services::auth::Principal::for_user(
            &db,
            user_db_id,
            vec![lyra_db::Permission::Admin],
            Default::default(),
        );
        let viewer = catalog::Viewer::user(&db, principal).unwrap();
        ReleaseSortBench { db, viewer }
    }

    fn bench_order(b: &mut Bencher, setup: &ReleaseSortBench, sort: catalog::SortSpec<ReleaseKey>) {
        let mut query = catalog::Query::<Releases>::new(ReleaseFilter::default());
        query.sort = sort;
        b.iter(|| catalog::order(&setup.db, &setup.viewer, black_box(&query)).unwrap());
    }

    #[bench]
    fn route_sort_releases_sort_name_500(b: &mut Bencher) {
        let setup = seed_release_sort_bench(500, 0, 0);
        bench_order(b, &setup, Vec::new());
    }

    #[bench]
    fn route_sort_releases_total_duration_500_releases_4000_tracks(b: &mut Bencher) {
        let setup = seed_release_sort_bench(500, 8, 0);
        bench_order(
            b,
            &setup,
            vec![(ReleaseKey::TotalDuration, catalog::Direction::Descending)],
        );
    }

    #[bench]
    fn route_sort_releases_listen_count_500_releases_4000_listens(b: &mut Bencher) {
        let setup = seed_release_sort_bench(500, 8, 1);
        bench_order(
            b,
            &setup,
            vec![(ReleaseKey::ListenCount, catalog::Direction::Descending)],
        );
    }
}
