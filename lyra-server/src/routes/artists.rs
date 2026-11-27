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
        CatalogTotals,
        PersonalFilterQuery,
        covers as route_covers,
        deserialize_inc,
        responses::{
            ArtistRelationResponse,
            ArtistResponse,
            PageResponse,
            RelatedArtistResponse,
            RelationDirectionResponse,
        },
    },
    services::STATE,
    services::{
        artists as artist_service,
        auth::{
            Principal,
            require_authenticated,
        },
        catalog::{
            self,
            artists::{
                ArtistFilter,
                ArtistKey,
                Artists,
            },
        },
        covers::{
            self,
            ResolvedCover,
            shown::CoverTarget,
        },
    },
};
use std::collections::HashMap;

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct ArtistQuery {
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Comma-separated values: covers, relations, relation_covers (requires relations)."
        )
    )]
    #[serde(default, deserialize_with = "deserialize_inc")]
    inc: Option<Vec<String>>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct ArtistListQuery {
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Comma-separated values: covers, relations, relation_covers (requires relations)."
        )
    )]
    #[serde(default, deserialize_with = "deserialize_inc")]
    inc: Option<Vec<String>>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Optional text query matched against artist names and sort names, and the names of duplicates merged into the artist; each of its words must start a word, ignoring case, accents, apostrophes and punctuation; no character is an operator, and a word in a script written without spaces, such as Japanese, matches anywhere in a word. Exact names rank first, then names starting with the query, then names holding every word, then names holding some, then matches only through related items."
        )
    )]
    query: Option<String>,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Optional public library ID to scope returned artists.")
    )]
    library_id: Option<String>,
    #[serde(flatten)]
    ids: super::IdsQuery,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Comma-separated values: name, sort_name, date_created, release_count, track_count, total_duration, listen_count, last_played_at, rating, rated_at, favorited_at, relevance (with query), random, id."
        )
    )]
    #[serde(default, deserialize_with = "deserialize_inc")]
    sort_by: Option<Vec<String>>,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Sort direction: ascending or descending.")
    )]
    sort_order: Option<String>,
    #[serde(flatten)]
    personal: PersonalFilterQuery,
    #[serde(flatten)]
    pub(crate) available: super::AvailableQuery,
    #[serde(flatten)]
    page: super::PageQuery,
    #[serde(flatten)]
    seed: super::SeedQuery,
}

pub(crate) struct ArtistListOptions {
    inc: Option<Vec<String>>,
    query: Option<String>,
    library_id: Option<String>,
    ids: super::IdsQuery,
    sort_by: Option<Vec<String>>,
    sort_order: Option<String>,
    personal: catalog::PersonalFilter,
    available: Option<bool>,
    page_request: super::PageRequest,
}

impl ArtistListOptions {
    /// The options `GET /api/artists?query=` runs with only `inc`, personal filters and paging, so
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
            library_id: None,
            ids: super::IdsQuery::default(),
            sort_by: None,
            sort_order: None,
            personal,
            available,
            page_request,
        }
    }
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
#[non_exhaustive]
pub struct ArtistCoverSearchResponse {
    pub artist_id: String,
    pub results: Vec<route_covers::ProviderCoverSearchResponse>,
}

#[derive(Clone, Copy)]
struct ArtistRouteIncludes {
    service: artist_service::ArtistIncludes,
    covers: bool,
    relation_covers: bool,
}

fn parse_inc(inc: Option<Vec<String>>) -> Result<ArtistRouteIncludes, AppError> {
    let values = super::parse_inc_values(
        inc,
        &[
            ("covers", &[]),
            ("relations", &[]),
            ("relation_covers", &["relations"]),
        ],
    )?;
    let mut result = ArtistRouteIncludes {
        service: artist_service::ArtistIncludes::default(),
        covers: false,
        relation_covers: false,
    };
    for value in values {
        match value.as_str() {
            "covers" => result.covers = true,
            "relations" => result.service.relations = true,
            "relation_covers" => result.relation_covers = true,
            _ => {}
        }
    }
    Ok(result)
}

/// The responses of `details`, with the covers included resolved together and each artist's
/// totals under `filter`.
fn artist_responses(
    db: &DbAny,
    principal: &Principal,
    viewer: &catalog::Viewer,
    filter: &ArtistFilter,
    details: Vec<artist_service::ArtistDetails>,
    includes: ArtistRouteIncludes,
) -> Result<Vec<ArtistResponse>, AppError> {
    let totals = CatalogTotals::of::<Artists>(
        db,
        viewer,
        filter,
        details
            .iter()
            .filter_map(|detail| detail.artist.db_id.clone().map(DbId::from))
            .collect(),
        [
            ArtistKey::ReleaseCount,
            ArtistKey::TrackCount,
            ArtistKey::TotalDuration,
        ],
    )?;
    let mut targets = Vec::new();
    for detail in &details {
        if includes.covers
            && let Some(artist_db_id) = detail.artist.db_id.clone().map(DbId::from)
        {
            targets.push(CoverTarget::Artist(artist_db_id));
        }
        if includes.relation_covers
            && let Some(relations) = &detail.relations
        {
            targets.extend(
                relations
                    .iter()
                    .filter_map(|relation| relation.artist.db_id.clone().map(DbId::from))
                    .map(CoverTarget::Artist),
            );
        }
    }
    let covers = route_covers::resolve_principal_covers(db, principal, &targets)?;
    let availability = catalog::Availability::of(db)?;
    Ok(details
        .into_iter()
        .map(|detail| artist_to_response(detail, includes, &covers, &totals, &availability))
        .collect())
}

fn artist_to_response(
    detail: artist_service::ArtistDetails,
    includes: ArtistRouteIncludes,
    covers: &HashMap<DbId, ResolvedCover>,
    totals: &HashMap<DbId, CatalogTotals>,
    availability: &catalog::Availability,
) -> ArtistResponse {
    let artist_db_id = detail.artist.db_id.clone().map(DbId::from);
    let cover = route_covers::cover_field(covers, includes.covers, artist_db_id);
    let totals = artist_db_id
        .and_then(|id| totals.get(&id).copied())
        .unwrap_or_default();
    let relations = detail.relations.map(|v| {
        v.into_iter()
            .map(|r| {
                let cover = route_covers::cover_field(
                    covers,
                    includes.relation_covers,
                    r.artist.db_id.clone().map(DbId::from),
                );
                ArtistRelationResponse {
                    relation_type: r.relation_type,
                    attributes: r.attributes,
                    direction: match r.direction {
                        artist_service::RelationDirection::Incoming => {
                            RelationDirectionResponse::Incoming
                        }
                        artist_service::RelationDirection::Outgoing => {
                            RelationDirectionResponse::Outgoing
                        }
                    },
                    artist: RelatedArtistResponse {
                        id: r.artist.id,
                        name: r.artist.artist_name,
                        artist_type: r.artist.artist_type,
                        cover,
                    },
                }
            })
            .collect()
    });
    let mut response = ArtistResponse::new(detail.artist, availability);
    response.release_count = Some(totals.release_count);
    response.track_count = Some(totals.track_count);
    response.total_duration_ms = Some(totals.total_duration_ms);
    response.relations = relations;
    response.cover = cover;
    response
}

/// The artist `id` names when the viewer sees it; any other id is not found.
fn visible_artist(db: &DbAny, viewer: &catalog::Viewer, id: &str) -> Result<DbId, AppError> {
    let not_found = || AppError::not_found(format!("Artist not found: {id}"));
    let artist_db_id = lyra_db::lookup::find_node_id_by_id(db, id)?.ok_or_else(not_found)?;
    if catalog::lookups::visible::<Artists>(db, viewer, &[artist_db_id])?.contains(&artist_db_id) {
        Ok(artist_db_id)
    } else {
        Err(not_found())
    }
}

pub(crate) async fn list_artist_responses(
    principal: &Principal,
    options: ArtistListOptions,
) -> Result<PageResponse<ArtistResponse>, AppError> {
    artist_page(&*STATE.db.read().await, principal, options)
}

pub(crate) fn artist_page(
    db: &DbAny,
    principal: &Principal,
    options: ArtistListOptions,
) -> Result<PageResponse<ArtistResponse>, AppError> {
    let ArtistListOptions {
        inc,
        query,
        library_id,
        ids,
        sort_by,
        sort_order,
        personal,
        available,
        page_request,
    } = options;
    let includes = parse_inc(inc)?;
    let search_term = super::parse_text_query(query);
    let sort = super::parse_catalog_sort(sort_by, sort_order)?;
    let library = crate::services::auth::access::resolve_optional_library_filter(
        db,
        principal,
        library_id.as_deref(),
    )?;

    let viewer = catalog::Viewer::user(db, principal.clone())?;
    let filter = ArtistFilter {
        ids: ids.resolve(db)?,
        library,
        personal,
        available,
        ..ArtistFilter::default()
    };
    let mut query = catalog::Query::<Artists>::new(filter.clone());
    query.matching.search = search_term;
    query.sort = sort;
    page_request
        .catalog(db, &viewer, query)?
        .try_map_items(|artists| {
            let artists = artists.into_iter().map(|listed| listed.item).collect();
            let details =
                artist_service::list_details_for_artists(db, &viewer, includes.service, artists)?;
            artist_responses(db, principal, &viewer, &filter, details, includes)
        })
}

pub(crate) async fn get_artist_response(
    principal: &Principal,
    id: String,
    inc: Option<Vec<String>>,
) -> Result<ArtistResponse, AppError> {
    let db = &*STATE.db.read().await;
    let includes = parse_inc(inc)?;
    let viewer = catalog::Viewer::user(db, principal.clone())?;
    let artist_db_id = visible_artist(db, &viewer, &id)?;
    let detail = artist_service::get_details(db, &viewer, artist_db_id, includes.service)?
        .ok_or_else(|| AppError::not_found(format!("Artist not found: {id}")))?;

    let mut responses = artist_responses(
        db,
        principal,
        &viewer,
        &ArtistFilter::default(),
        vec![detail],
        includes,
    )?;
    Ok(responses.remove(0))
}

async fn get_artists(
    headers: HeaderMap,
    Query(list_query): Query<ArtistListQuery>,
) -> Result<Json<PageResponse<ArtistResponse>>, AppError> {
    let ArtistListQuery {
        inc,
        query,
        library_id,
        ids,
        sort_by,
        sort_order,
        personal,
        available,
        page,
        seed,
    } = list_query;
    let page = page.resolve().seeded(seed)?;
    let principal = require_authenticated(bearer_credential(&headers)).await?;
    let personal = personal.parse()?;
    Ok(Json(
        list_artist_responses(
            &principal,
            ArtistListOptions {
                inc,
                query,
                library_id,
                ids,
                sort_by,
                sort_order,
                personal,
                available: available.available,
                page_request: page,
            },
        )
        .await?,
    ))
}

async fn get_artist(
    headers: HeaderMap,
    Path(id): Path<String>,
    Query(query): Query<ArtistQuery>,
) -> Result<Json<ArtistResponse>, AppError> {
    let principal = require_authenticated(bearer_credential(&headers)).await?;
    Ok(Json(get_artist_response(&principal, id, query.inc).await?))
}

async fn search_artist_covers(
    headers: HeaderMap,
    Path(id): Path<String>,
    Json(query): Json<route_covers::CoverSearchQuery>,
) -> Result<Json<ArtistCoverSearchResponse>, AppError> {
    let principal = require_authenticated(bearer_credential(&headers)).await?;
    let provider_filter = query.provider_filter()?;

    {
        let db = STATE.db.read().await;
        let viewer = catalog::Viewer::user(&*db, principal.clone())?;
        visible_artist(&db, &viewer, &id)?;
    }

    let found = covers::search_artist_cover_candidates(
        &STATE.db.get(),
        &id,
        provider_filter,
        query.bypass_cover_cache,
    )
    .await?;
    let results = route_covers::map_provider_cover_search_results(found);

    Ok(Json(ArtistCoverSearchResponse {
        artist_id: id,
        results,
    }))
}

#[cfg(feature = "docgen")]
fn list_artists_docs(op: TransformOperation) -> TransformOperation {
    op.summary("List artists").description(
        "Returns artists as `{ items, total, offset }`, where `total` counts every artist the filters keep. Supported query parameters: `inc`, `query`, `library_id`, `ids`, `sort_by`, `sort_order`, `rated`, `min_rating`, `max_rating`, `favorite`, `listened`, `tag`, `available`, `limit`, `offset`, `seed`. `ids` keeps only the artists named by up to 100 comma-separated public IDs, alongside the other filters, so one page at the default `limit` holds every match; an ID that doesn't name a artist the caller can see is left out rather than failing, a repeated ID is kept once but counts toward the cap each time, and a blank `ids` or more than 100 IDs fails with 400. `available=true` keeps the artists whose `available` field is true, counting only their tracks that can play; `available=false` keeps the artists credited on a track that can't play, or on a release holding one, partly playable ones included, counting only such tracks. `min_rating` and `max_rating` filter artists by the authenticated user's inclusive personal rating range; either bound excludes unrated artists. `rated=true` keeps only artists the user has rated and `rated=false` only those they have not; `rated=false` cannot be combined with a rating bound. `favorite=true` keeps only artists the user has favorited and `favorite=false` the rest. `listened=true` keeps only artists with at least one listened track among their credited tracks or releases and `listened=false` the rest. `tag` keeps only artists the user has tagged with that tag name. `library_id` scopes results to artists credited by releases or tracks belonging to that public library ID, and the `release_count`, `track_count`, `total_duration`, `listen_count` and `last_played_at` sort keys and the `release_count`, `track_count` and `total_duration_ms` fields to the releases in it and their tracks. `sort_by` supports `sort_name`, `name`, `date_created`, `last_played_at`, `listen_count`, `release_count`, `track_count`, `total_duration`, `rating` (the authenticated user's personal rating; unrated artists sort last in both directions), `rated_at` (when the authenticated user last set their rating), `favorited_at` (when they first favorited the artist), `random`, and `id`; `sort_order` supports `ascending` and `descending`. `limit` defaults to 100 and is capped at 500. `offset` skips that many items and defaults to 0; every page is read from the catalog as it is at that request, and an `offset` at or past the end returns no items. A `random` sort also returns its `seed`: send it back with later offsets to page through the same shuffle, or leave it out for a new one. `query` matches artist names and sort names, and the names of duplicates merged into the artist; each of its words must start a word, ignoring case, accents, apostrophes and punctuation; no character is an operator, and a word in a script written without spaces, such as Japanese, matches anywhere in a word. It defaults ordering to relevance: exact names rank first, then names starting with the query, then names holding every word, then names holding some, then matches only through related items. Use `inc` to include relations and/or covers. When `inc=covers`, artist cover metadata includes a public image URL. When `inc=relations`, each artist carries its relations to artists the caller can see; add `relation_covers` to include public image metadata for related artists; `relation_covers` without `relations` fails with 400. An artist's tracks and releases are the track and release lists filtered by `artist_id`. The `credit` field is not present on artist-level responses; it only appears when artists are included via track or release endpoints.",
    )
}

#[cfg(feature = "docgen")]
fn get_artist_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Get artist by ID").description(
        "Returns a single artist. 404 if not found. Use `inc` to include relations and/or covers. When `inc=covers`, artist cover metadata includes a public image URL. When `inc=relations`, each artist carries its relations to artists the caller can see; add `relation_covers` to include public image metadata for related artists; `relation_covers` without `relations` fails with 400. An artist's tracks and releases are the track and release lists filtered by `artist_id`. The `credit` field is not present on artist-level responses; it only appears when artists are included via track or release endpoints.",
    )
}

#[cfg(feature = "docgen")]
fn search_artist_covers_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Search artist cover candidates").description(
        "Returns provider cover candidates for an artist. Request body (JSON): `{ provider?, bypass_cover_cache? }`; an invalid `provider` id is rejected with 400; \
        `bypass_cover_cache: true` looks covers up again instead of using cached lookups. Providers may return \
        width, height, and selected_index for automatic selection.",
    )
}

pub fn artist_routes() -> Router {
    Router::new()
        .route("/", get(get_artists))
        .route("/{id}", get(get_artist))
        .route("/{id}/covers/search", post(search_artist_covers))
        .merge(route_covers::owner_cover_routes::<route_covers::ArtistCovers>())
}

#[cfg(feature = "docgen")]
pub(crate) fn artist_openapi_routes() -> aide::axum::ApiRouter {
    use aide::axum::routing::{
        get_with,
        post_with,
    };

    aide::axum::ApiRouter::new()
        .api_route("/", get_with(get_artists, list_artists_docs))
        .api_route("/{id}", get_with(get_artist, get_artist_docs))
        .api_route(
            "/{id}/covers/search",
            post_with(search_artist_covers, search_artist_covers_docs),
        )
        .merge(route_covers::owner_cover_openapi_routes::<
            route_covers::ArtistCovers,
        >())
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::{
        plugins::testing::init_library_test_state,
        services::testing::runtime_test_lock,
    };
    use lyra_db::fixtures::{
        connect,
        insert_artist,
        insert_release,
        insert_track,
    };
    use lyra_db::test_db::{
        connect_artist,
        insert_credited_artist,
        insert_library,
    };

    use agdb::{
        DbAny,
        DbId,
    };
    use axum::{
        Json,
        extract::Path,
        http::{
            HeaderMap,
            header::AUTHORIZATION,
        },
    };
    use lyra_db::nanoid;
    use std::{
        collections::HashSet,
        path::PathBuf,
        time::{
            SystemTime,
            UNIX_EPOCH,
        },
    };

    struct TestDirGuard(PathBuf);

    impl Drop for TestDirGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    async fn initialize_test_runtime() -> anyhow::Result<TestDirGuard> {
        let test_dir = std::env::temp_dir().join(format!(
            "lyra-artist-routes-test-{}-{}",
            std::process::id(),
            SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos()
        ));
        std::fs::create_dir_all(&test_dir)?;
        init_library_test_state(test_dir.clone()).await?;
        Ok(TestDirGuard(test_dir))
    }

    async fn create_authenticated_headers(username: &str) -> anyhow::Result<HeaderMap> {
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
        Ok(headers)
    }

    async fn principal(
        permissions: Vec<lyra_db::Permission>,
        accessible_library_ids: HashSet<String>,
    ) -> Principal {
        let mut db = STATE.db.write().await;
        let user_db_id = lyra_db::test_db::insert_user(&mut db, &nanoid()).expect("insert user");
        Principal::for_user(&*db, user_db_id, permissions, accessible_library_ids)
    }

    async fn admin_principal(accessible_library_ids: HashSet<String>) -> Principal {
        principal(vec![lyra_db::Permission::Admin], accessible_library_ids).await
    }

    async fn user_principal(accessible_library_ids: HashSet<String>) -> Principal {
        principal(Vec::new(), accessible_library_ids).await
    }

    fn insert_cover_for(db: &mut DbAny, owner_db_id: DbId) -> anyhow::Result<lyra_db::Cover> {
        db.transaction_mut(|t| {
            lyra_db::covers::upsert(
                t,
                owner_db_id,
                lyra_db::covers::CoverSource::Local,
                lyra_db::Cover {
                    db_id: None,
                    id: nanoid(),
                    path: crate::services::testing::existing_cover_path(),
                    mime_type: "image/jpeg".to_string(),
                    hash: "a".repeat(64),
                    blurhash: Some("LKO2?U%2Tw=w]~RBVZRi};RPxuwH".to_string()),
                    provider_id: None,
                },
            )
        })
        .map(|upserted| upserted.cover)
    }

    #[tokio::test]
    async fn list_artist_responses_counts_only_accessible_releases() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let _test_dir = initialize_test_runtime().await?;

        let visible_library_id = {
            let mut db = STATE.db.write().await;
            let visible_library =
                insert_library(&mut db, "Visible Artist Counts", "/tmp/lyra-visible-counts")?;
            let hidden_library =
                insert_library(&mut db, "Hidden Artist Counts", "/tmp/lyra-hidden-counts")?;
            let mostly_hidden = insert_artist(&mut db, "Mostly Hidden Artist")?;
            let visible_heavy = insert_artist(&mut db, "Visible Heavy Artist")?;

            let visible_release = insert_release(&mut db, "Only Visible Release")?;
            connect(&mut db, visible_library, visible_release)?;
            connect_artist(&mut db, visible_release, mostly_hidden)?;
            for title in ["Hidden One", "Hidden Two", "Hidden Three"] {
                let release = insert_release(&mut db, title)?;
                connect(&mut db, hidden_library, release)?;
                connect_artist(&mut db, release, mostly_hidden)?;
            }
            for title in ["Visible One", "Visible Two"] {
                let release = insert_release(&mut db, title)?;
                connect(&mut db, visible_library, release)?;
                connect_artist(&mut db, release, visible_heavy)?;
            }
            lyra_db::libraries::get_by_id(&db, visible_library)?
                .ok_or_else(|| anyhow::anyhow!("visible library missing"))?
                .id
        };
        let principal = user_principal(HashSet::from([visible_library_id])).await;

        assert_eq!(
            list_artist_names(
                &principal,
                list_options(Some("release_count"), Some("descending"))
            )
            .await?,
            vec!["Visible Heavy Artist", "Mostly Hidden Artist"]
        );
        Ok(())
    }

    fn set_duration(db: &mut DbAny, track: DbId, duration_ms: u64) -> anyhow::Result<()> {
        let mut stored = lyra_db::tracks::get_by_id(db, track)?
            .ok_or_else(|| anyhow::anyhow!("track missing"))?;
        stored.duration_ms = Some(duration_ms);
        lyra_db::tracks::update(db, &stored)?;
        Ok(())
    }

    #[tokio::test]
    async fn artist_totals_follow_visibility_and_library() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let _test_dir = initialize_test_runtime().await?;

        let (artist_id, first_library_id, second_library_id) = {
            let mut db = STATE.db.write().await;
            let first = insert_library(&mut db, "Totals First", "/tmp/lyra-totals-first")?;
            let second = insert_library(&mut db, "Totals Second", "/tmp/lyra-totals-second")?;
            let hidden = insert_library(&mut db, "Totals Hidden", "/tmp/lyra-totals-hidden")?;
            let artist = insert_artist(&mut db, "Totalled Artist")?;
            let mut release_with = |library, title: &str, credited, durations: &[u64]| {
                let release = insert_release(&mut db, title)?;
                connect(&mut db, library, release)?;
                if credited {
                    connect_artist(&mut db, release, artist)?;
                }
                let mut tracks = Vec::new();
                for (index, duration) in durations.iter().enumerate() {
                    let track = insert_track(&mut db, &format!("{title} {index}"))?;
                    lyra_db::fixtures::link_track(&mut db, release, track)?;
                    set_duration(&mut db, track, *duration)?;
                    tracks.push(track);
                }
                anyhow::Ok(tracks)
            };
            release_with(first, "First Own", true, &[1_000, 2_000])?;
            let featured = release_with(first, "First Featured", false, &[500, 700])?;
            release_with(second, "Second Own", true, &[3_000])?;
            release_with(hidden, "Hidden Own", true, &[9_000])?;
            connect_artist(&mut db, featured[0], artist)?;

            let public_id = |library| -> anyhow::Result<String> {
                Ok(lyra_db::libraries::get_by_id(&db, library)?
                    .ok_or_else(|| anyhow::anyhow!("library missing"))?
                    .id)
            };
            let artist_id = lyra_db::artists::get_by_id(&db, artist)?
                .ok_or_else(|| anyhow::anyhow!("artist missing"))?
                .id;
            (artist_id, public_id(first)?, public_id(second)?)
        };
        let principal =
            user_principal(HashSet::from([first_library_id.clone(), second_library_id])).await;
        let totals = |artist: &ArtistResponse| {
            (
                artist.release_count,
                artist.track_count,
                artist.total_duration_ms,
            )
        };

        let everywhere = list_artist_responses(&principal, list_options(None, None))
            .await
            .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        assert_eq!(
            totals(&everywhere.items[0]),
            (Some(2), Some(4), Some(6_500))
        );

        let admin = admin_principal(HashSet::from([first_library_id.clone()])).await;
        let in_first = list_artist_responses(
            &admin,
            ArtistListOptions {
                library_id: Some(first_library_id),
                ..list_options(None, None)
            },
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        assert_eq!(totals(&in_first.items[0]), (Some(1), Some(3), Some(3_500)));

        let artist = get_artist_response(&principal, artist_id, None)
            .await
            .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        assert_eq!(totals(&artist), (Some(2), Some(4), Some(6_500)));
        Ok(())
    }

    #[tokio::test]
    async fn artist_responses_carry_the_artist_type() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let _test_dir = initialize_test_runtime().await?;

        let artist_id = {
            let mut db = STATE.db.write().await;
            let artist_db_id = insert_credited_artist(&mut db, "Typed Group")?;
            let mut artist = lyra_db::artists::get_by_id(&db, artist_db_id)?
                .ok_or_else(|| anyhow::anyhow!("artist missing"))?;
            artist.set_artist_type(lyra_db::ArtistType::Group);
            lyra_db::artists::update(&mut db, &artist)?;
            artist.id
        };
        let principal = admin_principal(HashSet::new()).await;

        let listed = list_artist_responses(&principal, list_options(None, None))
            .await
            .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        assert_eq!(
            listed.items[0].artist_type,
            Some(lyra_db::ArtistType::Group)
        );
        let artist = get_artist_response(&principal, artist_id, None)
            .await
            .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        assert_eq!(artist.artist_type, Some(lyra_db::ArtistType::Group));
        Ok(())
    }

    #[test]
    fn parse_inc_accepts_covers_and_relations_only() {
        let parsed = match parse_inc(Some(vec!["covers,relations,relation_covers".to_string()])) {
            Ok(parsed) => parsed,
            Err(_) => panic!("covers inc should parse"),
        };
        assert!(parsed.service.relations);
        assert!(parsed.covers);
        assert!(parsed.relation_covers);

        for removed in [
            "releases",
            "tracks",
            "release_artists",
            "release_covers",
            "artist_covers",
        ] {
            assert!(
                parse_inc(Some(vec![removed.to_string()])).is_err(),
                "inc={removed} should be rejected"
            );
        }
    }

    #[test]
    fn parse_inc_rejects_relation_covers_without_relations() {
        let Err(err) = parse_inc(Some(vec!["covers,relation_covers".to_string()])) else {
            panic!("relation_covers without relations should be rejected");
        };
        let message = format!("{err:?}");
        let response = axum::response::IntoResponse::into_response(err);
        assert_eq!(response.status(), axum::http::StatusCode::BAD_REQUEST);
        assert!(
            message.contains("relation_covers requires relations"),
            "{message}"
        );
    }

    #[tokio::test]
    async fn get_artist_response_includes_its_cover_when_asked() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let _test_dir = initialize_test_runtime().await?;

        let (artist_public_id, cover_id) = {
            let mut db = STATE.db.write().await;
            let release_id = insert_release(&mut db, "Covered Release")?;
            let artist_id = insert_artist(&mut db, "Release Artist")?;
            connect_artist(&mut db, release_id, artist_id)?;
            insert_cover_for(&mut db, release_id)?;
            let cover_id = insert_cover_for(&mut db, artist_id)?.id;
            let artist_public_id = lyra_db::artists::get_by_id(&db, artist_id)?
                .ok_or_else(|| anyhow::anyhow!("artist should exist"))?
                .id;
            (artist_public_id, cover_id)
        };
        let principal = admin_principal(HashSet::new()).await;

        let shallow = get_artist_response(&principal, artist_public_id.clone(), None)
            .await
            .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        assert!(shallow.cover.is_none());
        assert!(shallow.relations.is_none());

        let covered = get_artist_response(
            &principal,
            artist_public_id,
            Some(vec!["covers".to_string()]),
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        let cover = covered
            .cover
            .as_ref()
            .and_then(Option::as_ref)
            .expect("artist cover included");
        assert_eq!(cover.id, cover_id);
        Ok(())
    }

    #[tokio::test]
    async fn get_artist_response_hydrates_relation_covers() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let _test_dir = initialize_test_runtime().await?;

        let (artist_public_id, cover_id) = {
            let mut db = STATE.db.write().await;
            let character = insert_artist(&mut db, "Character Artist")?;
            let voice_actor = insert_artist(&mut db, "Voice Actor")?;
            lyra_db::artists::relations::link(
                &mut db,
                voice_actor,
                character,
                lyra_db::ArtistRelationType::VoiceActor,
                Some("main".to_string()),
            )?;
            let cover_id = insert_cover_for(&mut db, voice_actor)?.id;
            let artist_public_id = lyra_db::artists::get_by_id(&db, character)?
                .ok_or_else(|| anyhow::anyhow!("artist should exist"))?
                .id;
            (artist_public_id, cover_id)
        };
        let principal = admin_principal(HashSet::new()).await;

        let artist = get_artist_response(
            &principal,
            artist_public_id,
            Some(vec!["relations,relation_covers".to_string()]),
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;

        let relation = artist
            .relations
            .as_ref()
            .and_then(|relations| relations.first())
            .ok_or_else(|| anyhow::anyhow!("expected artist relation"))?;
        assert_eq!(relation.artist.name, "Voice Actor");
        let cover = relation
            .artist
            .cover
            .as_ref()
            .and_then(Option::as_ref)
            .ok_or_else(|| anyhow::anyhow!("expected relation artist cover"))?;
        assert_eq!(cover.id, cover_id);
        Ok(())
    }

    #[tokio::test]
    async fn get_artist_response_keeps_relations_to_visible_artists() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let _test_dir = initialize_test_runtime().await?;

        let (artist_public_id, visible_library_id) = {
            let mut db = STATE.db.write().await;
            let visible_library = insert_library(
                &mut db,
                "Visible Artist Include",
                "/tmp/lyra-visible-artist-inc",
            )?;
            let hidden_library = insert_library(
                &mut db,
                "Hidden Artist Include",
                "/tmp/lyra-hidden-artist-inc",
            )?;
            let artist = insert_artist(&mut db, "Shared Artist")?;
            let visible_relation = insert_artist(&mut db, "Visible Relation")?;
            let hidden_relation = insert_artist(&mut db, "Hidden Relation")?;

            let visible_release = insert_release(&mut db, "Visible Release")?;
            let hidden_release = insert_release(&mut db, "Hidden Release")?;
            connect(&mut db, visible_library, visible_release)?;
            connect_artist(&mut db, visible_release, artist)?;
            connect_artist(&mut db, visible_release, visible_relation)?;
            connect(&mut db, hidden_library, hidden_release)?;
            connect_artist(&mut db, hidden_release, artist)?;
            connect_artist(&mut db, hidden_release, hidden_relation)?;
            for related in [visible_relation, hidden_relation] {
                lyra_db::artists::relations::link(
                    &mut db,
                    artist,
                    related,
                    lyra_db::ArtistRelationType::MemberOf,
                    None,
                )?;
            }

            let artist_public_id = lyra_db::artists::get_by_id(&db, artist)?
                .ok_or_else(|| anyhow::anyhow!("artist missing"))?
                .id;
            let visible_library_id = lyra_db::libraries::get_by_id(&db, visible_library)?
                .ok_or_else(|| anyhow::anyhow!("visible library missing"))?
                .id;
            (artist_public_id, visible_library_id)
        };
        let principal = user_principal(HashSet::from([visible_library_id])).await;

        let artist = get_artist_response(
            &principal,
            artist_public_id,
            Some(vec!["relations".to_string()]),
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;

        let related = artist
            .relations
            .expect("relations included")
            .into_iter()
            .map(|relation| relation.artist.name)
            .collect::<Vec<_>>();
        assert_eq!(related, ["Visible Relation"]);
        Ok(())
    }

    #[tokio::test]
    async fn list_artist_responses_orders_query_matches_by_relevance() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let _test_dir = initialize_test_runtime().await?;

        {
            let mut db = STATE.db.write().await;
            for name in ["A Blue", "Blue"] {
                insert_credited_artist(&mut db, name)?;
            }
        }
        let principal = admin_principal(HashSet::new()).await;

        let page = list_artist_responses(
            &principal,
            ArtistListOptions {
                inc: None,
                query: Some("blue".to_string()),
                library_id: None,
                ids: Default::default(),
                sort_by: None,
                sort_order: None,
                personal: catalog::PersonalFilter::default(),
                page_request: super::super::PageRequest::first(100),
                available: None,
            },
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;

        let names: Vec<String> = page.items.into_iter().map(|artist| artist.name).collect();
        assert_eq!(names, vec!["Blue", "A Blue"]);
        Ok(())
    }

    #[tokio::test]
    async fn list_artist_responses_scopes_by_library_id() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let _test_dir = initialize_test_runtime().await?;

        let (visible_library_id, hidden_library_id) = {
            let mut db = STATE.db.write().await;
            let visible_library =
                insert_library(&mut db, "Visible Artists", "/tmp/lyra-visible-artists")?;
            let hidden_library =
                insert_library(&mut db, "Hidden Artists", "/tmp/lyra-hidden-artists")?;
            let visible_release = insert_release(&mut db, "Visible Artist Release")?;
            let hidden_release = insert_release(&mut db, "Hidden Artist Release")?;
            let visible_track = insert_track(&mut db, "Visible Artist Track")?;
            let hidden_track = insert_track(&mut db, "Hidden Artist Track")?;
            let visible_release_artist = insert_artist(&mut db, "Visible Release Artist")?;
            let visible_track_artist = insert_artist(&mut db, "Visible Track Artist")?;
            let hidden_artist = insert_artist(&mut db, "Hidden Artist")?;

            connect(&mut db, visible_library, visible_release)?;
            lyra_db::fixtures::link_track(&mut db, visible_release, visible_track)?;
            connect_artist(&mut db, visible_release, visible_release_artist)?;
            connect_artist(&mut db, visible_track, visible_track_artist)?;
            connect(&mut db, hidden_library, hidden_release)?;
            lyra_db::fixtures::link_track(&mut db, hidden_release, hidden_track)?;
            connect_artist(&mut db, hidden_release, hidden_artist)?;

            let visible_library_id = lyra_db::libraries::get_by_id(&db, visible_library)?
                .ok_or_else(|| anyhow::anyhow!("visible library missing"))?
                .id;
            let hidden_library_id = lyra_db::libraries::get_by_id(&db, hidden_library)?
                .ok_or_else(|| anyhow::anyhow!("hidden library missing"))?
                .id;
            (visible_library_id, hidden_library_id)
        };
        let principal = admin_principal(HashSet::from([
            visible_library_id.clone(),
            hidden_library_id,
        ]))
        .await;

        let page = list_artist_responses(
            &principal,
            ArtistListOptions {
                inc: None,
                query: None,
                library_id: Some(visible_library_id),
                ids: Default::default(),
                sort_by: None,
                sort_order: None,
                personal: catalog::PersonalFilter::default(),
                page_request: super::super::PageRequest::first(100),
                available: None,
            },
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        let mut names: Vec<String> = page.items.into_iter().map(|artist| artist.name).collect();
        names.sort();

        assert_eq!(
            names,
            vec![
                "Visible Release Artist".to_string(),
                "Visible Track Artist".to_string()
            ]
        );
        assert_eq!(page.total, 2);
        Ok(())
    }

    #[tokio::test]
    async fn list_artist_responses_filters_exact_personal_rating() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let _test_dir = initialize_test_runtime().await?;

        let principal = {
            let mut db = STATE.db.write().await;
            let user_db_id = lyra_db::users::create(
                &mut db,
                &lyra_db::fixtures::test_user("artist-rating-user")?,
            )?;
            let four_star = insert_artist(&mut db, "Four Star Artist")?;
            let five_star = insert_artist(&mut db, "Five Star Artist")?;
            insert_artist(&mut db, "Unrated Artist")?;
            for (target, value) in [(four_star, 4), (five_star, 5)] {
                lyra_db::ratings::upsert(
                    &mut *db,
                    user_db_id,
                    target,
                    lyra_db::ratings::RatingValue::new(value).unwrap(),
                    1,
                )?;
            }
            Principal::for_user(
                &*db,
                user_db_id,
                vec![lyra_db::Permission::Admin],
                HashSet::new(),
            )
        };
        let exact_four = lyra_db::ratings::RatingFilter::new(
            None,
            lyra_db::ratings::RatingValue::new(4),
            lyra_db::ratings::RatingValue::new(4),
        )
        .unwrap();

        let page = list_artist_responses(
            &principal,
            ArtistListOptions {
                inc: None,
                query: None,
                library_id: None,
                ids: Default::default(),
                sort_by: None,
                sort_order: None,
                personal: catalog::PersonalFilter {
                    rating: exact_four,
                    ..catalog::PersonalFilter::default()
                },
                page_request: super::super::PageRequest::first(100),
                available: None,
            },
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;

        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].name, "Four Star Artist");
        assert_eq!(page.total, page.items.len() as u64);
        Ok(())
    }

    fn list_options(sort_by: Option<&str>, sort_order: Option<&str>) -> ArtistListOptions {
        ArtistListOptions {
            inc: None,
            query: None,
            library_id: None,
            ids: Default::default(),
            sort_by: sort_by.map(|value| vec![value.to_string()]),
            sort_order: sort_order.map(str::to_string),
            personal: catalog::PersonalFilter::default(),
            page_request: super::super::PageRequest::first(100),
            available: None,
        }
    }

    async fn list_artist_names(
        principal: &Principal,
        options: ArtistListOptions,
    ) -> anyhow::Result<Vec<String>> {
        let page = list_artist_responses(principal, options)
            .await
            .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        Ok(page.items.into_iter().map(|artist| artist.name).collect())
    }

    #[tokio::test]
    async fn list_artist_responses_defaults_to_sort_name_then_name_then_id() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let _test_dir = initialize_test_runtime().await?;

        {
            let mut db = STATE.db.write().await;
            insert_credited_artist(&mut db, "Charlie")?;
            let zulu = insert_credited_artist(&mut db, "Zulu")?;
            let mut artist = lyra_db::artists::get_by_id(&db, zulu)?
                .ok_or_else(|| anyhow::anyhow!("artist missing"))?;
            artist.sort_name = Some("Alpha".to_string());
            lyra_db::artists::update(&mut db, &artist)?;
            insert_credited_artist(&mut db, "Beta")?;
            insert_credited_artist(&mut db, "beta")?;
            for name in ["Mike", "Lima"] {
                let artist_db_id = insert_credited_artist(&mut db, name)?;
                let mut artist = lyra_db::artists::get_by_id(&db, artist_db_id)?
                    .ok_or_else(|| anyhow::anyhow!("artist missing"))?;
                artist.sort_name = Some("Delta".to_string());
                lyra_db::artists::update(&mut db, &artist)?;
            }
        }
        let principal = admin_principal(HashSet::new()).await;

        assert_eq!(
            list_artist_names(&principal, list_options(None, None)).await?,
            vec!["Zulu", "Beta", "beta", "Charlie", "Lima", "Mike"]
        );
        assert_eq!(
            list_artist_names(
                &principal,
                list_options(Some("sort_name"), Some("descending"))
            )
            .await?,
            vec!["Lima", "Mike", "Charlie", "Beta", "beta", "Zulu"]
        );
        Ok(())
    }

    #[tokio::test]
    async fn list_artist_responses_ids_keep_the_named_artists_in_list_order() -> anyhow::Result<()>
    {
        let _guard = runtime_test_lock().await;
        let _test_dir = initialize_test_runtime().await?;

        let ids = {
            let mut db = STATE.db.write().await;
            let public_id = |db: &DbAny, db_id| -> anyhow::Result<String> {
                lyra_db::lookup::find_id_by_db_id(db, db_id)?
                    .ok_or_else(|| anyhow::anyhow!("public id missing"))
            };
            let charlie = insert_credited_artist(&mut db, "Charlie")?;
            let alpha = insert_credited_artist(&mut db, "Alpha")?;
            insert_credited_artist(&mut db, "Bravo")?;
            let track = insert_track(&mut db, "Alpha Track")?;
            [
                public_id(&db, charlie)?,
                public_id(&db, alpha)?,
                public_id(&db, charlie)?,
                public_id(&db, track)?,
            ]
            .join(",")
        };
        let principal = admin_principal(HashSet::new()).await;

        let page = list_artist_responses(
            &principal,
            ArtistListOptions {
                ids: super::super::IdsQuery::new(&ids),
                ..list_options(None, None)
            },
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        let names: Vec<String> = page.items.into_iter().map(|artist| artist.name).collect();
        assert_eq!(names, vec!["Alpha", "Charlie"]);
        assert_eq!(page.total, 2);
        Ok(())
    }

    #[tokio::test]
    async fn list_artist_responses_later_page_leaves_out_artists_made_hidden() -> anyhow::Result<()>
    {
        let _guard = runtime_test_lock().await;
        let _test_dir = initialize_test_runtime().await?;

        let (library_id, library, release) = {
            let mut db = STATE.db.write().await;
            let library = insert_library(&mut db, "Artist Resume", "/tmp/lyra-artist-resume")?;
            let release = insert_release(&mut db, "Resume Release")?;
            connect(&mut db, library, release)?;
            for name in ["First", "Second"] {
                let artist = insert_artist(&mut db, name)?;
                connect_artist(&mut db, release, artist)?;
            }
            let library_id = lyra_db::libraries::get_by_id(&db, library)?
                .ok_or_else(|| anyhow::anyhow!("library missing"))?
                .id;
            (library_id, library, release)
        };
        let principal = user_principal(HashSet::from([library_id])).await;
        let page = |offset: u64| ArtistListOptions {
            page_request: super::super::PageQuery {
                limit: Some(1),
                offset: Some(offset),
            }
            .resolve(),
            ..list_options(None, None)
        };

        let first = list_artist_responses(&principal, page(0))
            .await
            .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        assert_eq!(first.items.len(), 1);
        assert_eq!(first.total, 2);

        {
            let mut db = STATE.db.write().await;
            lyra_db::graph::remove_edges_between(&mut *db, library, release)?;
        }

        let second = list_artist_responses(&principal, page(1))
            .await
            .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        assert!(second.items.is_empty());
        assert_eq!(second.total, 0);
        Ok(())
    }

    #[tokio::test]
    async fn artists_credited_only_on_tracks_follow_track_visibility() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let _test_dir = initialize_test_runtime().await?;

        let (visible_library_id, visible_artist_id, hidden_artist_id) = {
            let mut db = STATE.db.write().await;
            let visible_library = insert_library(
                &mut db,
                "Track Credit Visible",
                "/tmp/lyra-track-credit-vis",
            )?;
            let hidden_library =
                insert_library(&mut db, "Track Credit Hidden", "/tmp/lyra-track-credit-hid")?;
            let visible_release = insert_release(&mut db, "Visible Compilation")?;
            let hidden_release = insert_release(&mut db, "Hidden Compilation")?;
            let visible_track = insert_track(&mut db, "Visible Feature")?;
            let hidden_track = insert_track(&mut db, "Hidden Feature")?;
            let visible_artist = insert_artist(&mut db, "Featured Visible")?;
            let hidden_artist = insert_artist(&mut db, "Featured Hidden")?;
            connect(&mut db, visible_library, visible_release)?;
            lyra_db::fixtures::link_track(&mut db, visible_release, visible_track)?;
            connect_artist(&mut db, visible_track, visible_artist)?;
            connect(&mut db, hidden_library, hidden_release)?;
            lyra_db::fixtures::link_track(&mut db, hidden_release, hidden_track)?;
            connect_artist(&mut db, hidden_track, hidden_artist)?;

            let visible_library_id = lyra_db::libraries::get_by_id(&db, visible_library)?
                .ok_or_else(|| anyhow::anyhow!("visible library missing"))?
                .id;
            let public_id = |artist| -> anyhow::Result<String> {
                Ok(lyra_db::artists::get_by_id(&db, artist)?
                    .ok_or_else(|| anyhow::anyhow!("artist missing"))?
                    .id)
            };
            (
                visible_library_id,
                public_id(visible_artist)?,
                public_id(hidden_artist)?,
            )
        };
        let principal = user_principal(HashSet::from([visible_library_id])).await;

        assert_eq!(
            list_artist_names(&principal, list_options(None, None)).await?,
            vec!["Featured Visible"]
        );
        let artist = get_artist_response(&principal, visible_artist_id, None)
            .await
            .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        assert_eq!(artist.name, "Featured Visible");
        assert!(
            get_artist_response(&principal, hidden_artist_id, None)
                .await
                .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn list_artist_responses_applies_sort_options() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let _test_dir = initialize_test_runtime().await?;

        {
            let mut db = STATE.db.write().await;
            insert_credited_artist(&mut db, "Alpha")?;
            insert_credited_artist(&mut db, "Charlie")?;
            insert_credited_artist(&mut db, "Bravo")?;
        }
        let principal = admin_principal(HashSet::new()).await;

        let page = list_artist_responses(
            &principal,
            ArtistListOptions {
                inc: None,
                query: None,
                library_id: None,
                ids: Default::default(),
                sort_by: Some(vec!["name".to_string()]),
                sort_order: Some("descending".to_string()),
                personal: catalog::PersonalFilter::default(),
                page_request: super::super::PageRequest::first(100),
                available: None,
            },
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;

        let names: Vec<String> = page.items.into_iter().map(|artist| artist.name).collect();
        assert_eq!(names, vec!["Charlie", "Bravo", "Alpha"]);
        assert_eq!(page.total, 3);
        Ok(())
    }

    #[tokio::test]
    async fn search_artist_covers_returns_empty_results_without_providers() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        let _test_dir = initialize_test_runtime().await?;

        let artist_id = {
            let mut db = STATE.db.write().await;
            let artist_db_id = insert_artist(&mut db, "Coverless Artist")?;
            lyra_db::artists::get_by_id(&db, artist_db_id)?
                .expect("artist should exist")
                .id
        };

        let headers = create_authenticated_headers("artist-cover-tester").await?;
        let Json(response) = search_artist_covers(
            headers,
            Path(artist_id.clone()),
            Json(route_covers::CoverSearchQuery::default()),
        )
        .await
        .map_err(|err| anyhow::anyhow!("search_artist_covers failed: {err:?}"))?;

        assert_eq!(response.artist_id, artist_id);
        assert!(response.results.is_empty());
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
    use crate::services::catalog::artists::ArtistKey;
    use lyra_db::fixtures::{
        connect,
        insert_artist,
        insert_release,
        insert_track,
        test_user,
    };
    use lyra_db::test_db::{
        connect_artist,
        new_test_db,
    };

    struct ArtistSortBench {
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

    fn seed_artist_sort_bench(
        artist_count: usize,
        releases_per_artist: usize,
        tracks_per_release: usize,
        listens_per_track: usize,
    ) -> ArtistSortBench {
        let mut db = new_test_db().unwrap();
        let user_db_id =
            lyra_db::users::create(&mut db, &test_user("artist-sort-bench").unwrap()).unwrap();
        for artist_idx in 0..artist_count {
            let artist_db_id = insert_artist(&mut db, &format!("Artist {artist_idx:04}")).unwrap();
            for release_idx in 0..releases_per_artist {
                let release_db_id = insert_release(
                    &mut db,
                    &format!("Artist {artist_idx:04} Release {release_idx:02}"),
                )
                .unwrap();
                connect_artist(&mut db, release_db_id, artist_db_id).unwrap();
                for track_idx in 0..tracks_per_release {
                    let track_db_id = insert_track(
                        &mut db,
                        &format!(
                            "Artist {artist_idx:04} Release {release_idx:02} Track {track_idx:02}"
                        ),
                    )
                    .unwrap();
                    update_track_duration(
                        &mut db,
                        track_db_id,
                        60_000 + ((artist_idx + release_idx + track_idx) % 300) as u64 * 1_000,
                    );
                    for listen_idx in 0..listens_per_track {
                        lyra_db::fixtures::insert_listen(
                            &mut db,
                            user_db_id,
                            track_db_id,
                            ((artist_idx * releases_per_artist * tracks_per_release)
                                + (release_idx * tracks_per_release)
                                + track_idx
                                + listen_idx) as u64
                                * 1_000,
                        )
                        .unwrap();
                    }
                    connect(&mut db, release_db_id, track_db_id).unwrap();
                }
            }
        }

        let principal = Principal::for_user(
            &db,
            user_db_id,
            vec![lyra_db::Permission::Admin],
            Default::default(),
        );
        let viewer = catalog::Viewer::user(&db, principal).unwrap();
        ArtistSortBench { db, viewer }
    }

    fn bench_order(b: &mut Bencher, setup: &ArtistSortBench, sort: catalog::SortSpec<ArtistKey>) {
        let mut query = catalog::Query::<Artists>::new(ArtistFilter::default());
        query.sort = sort;
        b.iter(|| catalog::order(&setup.db, &setup.viewer, black_box(&query)).unwrap());
    }

    #[bench]
    fn route_sort_artists_sort_name_500(b: &mut Bencher) {
        let setup = seed_artist_sort_bench(500, 0, 0, 0);
        bench_order(b, &setup, Vec::new());
    }

    #[bench]
    fn route_sort_artists_total_duration_100_artists_2000_tracks(b: &mut Bencher) {
        let setup = seed_artist_sort_bench(100, 5, 4, 0);
        bench_order(
            b,
            &setup,
            vec![(ArtistKey::TotalDuration, catalog::Direction::Descending)],
        );
    }

    #[bench]
    fn route_sort_artists_listen_count_100_artists_2000_listens(b: &mut Bencher) {
        let setup = seed_artist_sort_bench(100, 5, 4, 1);
        bench_order(
            b,
            &setup,
            vec![(ArtistKey::ListenCount, catalog::Direction::Descending)],
        );
    }
}
