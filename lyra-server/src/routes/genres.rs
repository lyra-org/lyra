// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use agdb::DbId;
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
    routing::get,
};
use serde::{
    Deserialize,
    Serialize,
};

use crate::routes::request::bearer_credential;
use crate::{
    routes::{
        AppError,
        CatalogTotals,
        covers as route_covers,
        deserialize_inc,
        parse_inc_values,
        responses::{
            CoverResponse,
            PageResponse,
        },
    },
    services::STATE,
    services::{
        auth::require_authenticated,
        catalog::{
            self,
            genres::{
                GenreFilter,
                GenreKey,
                Genres,
            },
        },
        covers::{
            display::CoverFilter,
            shown::CoverTarget,
        },
    },
};
use lyra_db::genres;
use std::collections::HashMap;

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct GenreResponse {
    id: String,
    name: String,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Whether any of the genre's releases can play.")
    )]
    available: bool,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "The releases in the genre that the caller can see, within the request's `library_id` and `available` filters: those `GET /api/releases?genre_id=` lists."
        )
    )]
    release_count: u64,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "The tracks on the releases `release_count` counts, within the same filters: those `GET /api/tracks?genre_id=` lists."
        )
    )]
    track_count: u64,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Summed duration in milliseconds of the tracks `track_count` counts; tracks with no known duration contribute nothing."
        )
    )]
    total_duration_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    parents: Option<Vec<GenreSummary>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    children: Option<Vec<GenreSummary>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    cover: Option<Option<CoverResponse>>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct GenreSummary {
    id: String,
    name: String,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct GenreListQuery {
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Comma-separated values: covers.")
    )]
    #[serde(default, deserialize_with = "deserialize_inc")]
    inc: Option<Vec<String>>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Optional text query matched against genre names and aliases; each of its words must start a word, ignoring case, accents, apostrophes and punctuation; no character is an operator, and a word in a script written without spaces, such as Japanese, matches anywhere in a word. Exact names rank first, then names starting with the query, then names holding every word, then names holding some, then matches only through related items."
        )
    )]
    query: Option<String>,
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Optional public library ID to scope returned genres.")
    )]
    library_id: Option<String>,
    #[serde(flatten)]
    ids: super::IdsQuery,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Comma-separated values: name, date_created, release_count, track_count, total_duration, listen_count, last_played_at, relevance (with query), random, id."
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
    available: super::AvailableQuery,
    #[serde(flatten)]
    page: super::PageQuery,
    #[serde(flatten)]
    seed: super::SeedQuery,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct GenreQuery {
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Comma-separated values: parents, children.")
    )]
    #[serde(default, deserialize_with = "deserialize_inc")]
    inc: Option<Vec<String>>,
}

struct GenreInc {
    parents: bool,
    children: bool,
    covers: bool,
}

fn parse_genre_inc(inc: Option<Vec<String>>) -> Result<GenreInc, AppError> {
    let values = parse_inc_values(inc, &[("parents", &[]), ("children", &[]), ("covers", &[])])?;
    let mut result = GenreInc {
        parents: false,
        children: false,
        covers: false,
    };
    for value in values {
        match value.as_str() {
            "parents" => result.parents = true,
            "children" => result.children = true,
            "covers" => result.covers = true,
            _ => {}
        }
    }
    Ok(result)
}

fn genre_to_summary(genre: genres::Genre) -> GenreSummary {
    GenreSummary {
        id: genre.id,
        name: genre.name,
    }
}

/// The totals of each of `ids` the viewer can see under `filter`.
fn genre_totals(
    db: &agdb::DbAny,
    viewer: &catalog::Viewer,
    filter: &GenreFilter,
    ids: Vec<DbId>,
) -> Result<HashMap<DbId, CatalogTotals>, AppError> {
    CatalogTotals::of::<Genres>(
        db,
        viewer,
        filter,
        ids,
        [
            GenreKey::ReleaseCount,
            GenreKey::TrackCount,
            GenreKey::TotalDuration,
        ],
    )
}

fn genre_to_response(
    availability: &crate::services::catalog::Availability,
    totals: &HashMap<DbId, CatalogTotals>,
    genre: genres::Genre,
) -> GenreResponse {
    let genre_db_id = genre.db_id.clone().map(DbId::from);
    let totals = genre_db_id
        .and_then(|id| totals.get(&id).copied())
        .unwrap_or_default();
    GenreResponse {
        available: genre_db_id.is_none_or(|id| availability.genre(id)),
        release_count: totals.release_count,
        track_count: totals.track_count,
        total_duration_ms: totals.total_duration_ms,
        id: genre.id,
        name: genre.name,
        parents: None,
        children: None,
        cover: None,
    }
}

/// The genre `id` names, or `None` when it names no genre or only one on releases the viewer
/// cannot see, so a hidden genre answers like a missing one.
pub(super) fn visible_genre_db_id(
    db: &agdb::DbAny,
    viewer: &catalog::Viewer,
    id: &str,
) -> Result<Option<DbId>, AppError> {
    let Some(genre_db_id) = lyra_db::lookup::find_node_id_by_id(db, id)? else {
        return Ok(None);
    };
    Ok(
        catalog::lookups::visible::<Genres>(db, viewer, &[genre_db_id])?
            .contains(&genre_db_id)
            .then_some(genre_db_id),
    )
}

async fn list_genres(
    headers: HeaderMap,
    Query(query): Query<GenreListQuery>,
) -> Result<Json<PageResponse<GenreResponse>>, AppError> {
    let GenreListQuery {
        inc,
        query,
        library_id,
        ids,
        sort_by,
        sort_order,
        available,
        page,
        seed,
    } = query;
    let available = available.available;
    let page_request = page.resolve().seeded(seed)?;
    let principal = require_authenticated(bearer_credential(&headers)).await?;
    let inc = parse_genre_inc(inc)?;
    let search_term = super::parse_text_query(query);

    let db = &*STATE.db.read().await;
    let library_scope = crate::services::auth::access::resolve_optional_library_filter(
        db,
        &principal,
        library_id.as_deref(),
    )?;
    let sort = super::parse_catalog_sort(sort_by, sort_order)?;
    let viewer = catalog::Viewer::user(db, principal.clone())?;
    let filter = GenreFilter {
        ids: ids.resolve(db)?,
        library: library_scope,
        available,
        ..GenreFilter::default()
    };
    let mut query = catalog::Query::<Genres>::new(filter.clone());
    query.matching.search = search_term;
    query.sort = sort;
    let page = page_request.catalog(db, &viewer, query)?;
    let totals = genre_totals(
        db,
        &viewer,
        &filter,
        page.items
            .iter()
            .filter_map(|listed| listed.item.db_id.clone().map(DbId::from))
            .collect(),
    )?;
    let covers = if inc.covers {
        let targets = page
            .items
            .iter()
            .map(|listed| CoverTarget::Genre(&listed.item))
            .collect::<Vec<_>>();
        route_covers::resolve_covers(
            db,
            &CoverFilter::new(&viewer).in_library(library_scope),
            &targets,
        )?
    } else {
        HashMap::new()
    };

    let availability = crate::services::catalog::Availability::of(db)?;
    Ok(Json(page.map(|listed| {
        let genre = listed.item;
        let genre_db_id = genre.db_id.clone().map(DbId::from);
        let mut response = genre_to_response(&availability, &totals, genre);
        if inc.covers {
            response.cover = route_covers::cover_field(&covers, true, genre_db_id);
        }
        response
    })))
}

async fn get_genre(
    headers: HeaderMap,
    Path(id): Path<String>,
    axum::extract::Query(query): axum::extract::Query<GenreQuery>,
) -> Result<Json<GenreResponse>, AppError> {
    let principal = require_authenticated(bearer_credential(&headers)).await?;
    let inc = parse_genre_inc(query.inc)?;

    let db = &*STATE.db.read().await;
    let not_found = || AppError::not_found(format!("Genre not found: {id}"));
    let viewer = catalog::Viewer::user(db, principal.clone())?;
    let genre_db_id = visible_genre_db_id(db, &viewer, &id)?.ok_or_else(not_found)?;
    let genre = genres::get_by_id(db, genre_db_id)?.ok_or_else(not_found)?;

    let parents = if inc.parents {
        Some(
            genres::get_parents(db, genre_db_id)?
                .into_iter()
                .map(genre_to_summary)
                .collect(),
        )
    } else {
        None
    };

    let children = if inc.children {
        Some(
            genres::get_children(db, genre_db_id)?
                .into_iter()
                .map(genre_to_summary)
                .collect(),
        )
    } else {
        None
    };
    let cover = if inc.covers {
        let covers =
            route_covers::resolve_principal_covers(db, &principal, &[CoverTarget::Genre(&genre)])?;
        route_covers::cover_field(&covers, true, Some(genre_db_id))
    } else {
        None
    };

    let totals = genre_totals(db, &viewer, &GenreFilter::default(), vec![genre_db_id])?;
    let mut response = genre_to_response(
        &crate::services::catalog::Availability::of(db)?,
        &totals,
        genre,
    );
    response.parents = parents;
    response.children = children;
    response.cover = cover;
    Ok(Json(response))
}

#[cfg(feature = "docgen")]
fn list_genres_docs(op: TransformOperation) -> TransformOperation {
    op.summary("List genres").description(
        "Returns genres as `{ items, total, offset }`, where `total` counts every genre the filters keep. Supported query parameters: `inc`, `query`, `library_id`, `ids`, `sort_by`, `sort_order`, `available`, `limit`, `offset`, `seed`. `ids` keeps only the genres named by up to 100 comma-separated public IDs, alongside the other filters, so one page at the default `limit` holds every match; an ID that doesn't name a genre the caller can see is left out rather than failing, a repeated ID is kept once but counts toward the cap each time, and a blank `ids` or more than 100 IDs fails with 400. `available=true` keeps the genres whose `available` field is true, counting only their tracks that can play; `available=false` keeps the genres of a release holding a track that can't play, partly playable ones included, counting only such tracks. Results are limited to genres attached to releases visible to the authenticated user. `library_id` scopes results, and each genre's `release_count`, `track_count` and `total_duration_ms`, to releases belonging to that public library ID. `sort_by` supports `name`, `date_created`, `last_played_at`, `listen_count`, `release_count`, `track_count`, `total_duration`, `random`, and `id`; `sort_order` supports `ascending` and `descending`. `limit` defaults to 100 and is capped at 500. `offset` skips that many items and defaults to 0; every page is read from the catalog as it is at that request, and an `offset` at or past the end returns no items. A `random` sort also returns its `seed`: send it back with later offsets to page through the same shuffle, or leave it out for a new one. `query` matches genre names and aliases; each of its words must start a word, ignoring case, accents, apostrophes and punctuation; no character is an operator, and a word in a script written without spaces, such as Japanese, matches anywhere in a word. Exact names rank first, then names starting with the query, then names holding every word, then names holding some, then matches only through related items. `inc=covers` includes personalized display cover metadata.",
    )
}

#[cfg(feature = "docgen")]
fn get_genre_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Get genre by ID")
        .description("Returns a single genre. Use `inc=parents,children,covers` to include hierarchy and personalized display cover metadata.")
}

pub fn genre_routes() -> Router {
    Router::new()
        .route("/", get(list_genres))
        .route("/{id}", get(get_genre))
}

#[cfg(feature = "docgen")]
pub(crate) fn genre_openapi_routes() -> aide::axum::ApiRouter {
    use aide::axum::routing::get_with;

    aide::axum::ApiRouter::new()
        .api_route("/", get_with(list_genres, list_genres_docs))
        .api_route("/{id}", get_with(get_genre, get_genre_docs))
}

#[cfg(test)]
mod tests {
    use agdb::DbAny;
    use axum::{
        http::{
            HeaderMap,
            StatusCode,
            header::AUTHORIZATION,
        },
        response::IntoResponse,
    };

    use crate::{
        plugins::testing::init_library_test_state,
        services::testing::runtime_test_lock,
    };
    use lyra_db::fixtures::insert_release as insert_test_release;
    use lyra_db::fixtures::{
        connect,
        insert_track,
    };
    use lyra_db::test_db::insert_library;

    use super::*;

    async fn setup_route_test() -> anyhow::Result<()> {
        init_library_test_state(std::path::PathBuf::from(".")).await
    }

    async fn create_admin_headers(username: &str) -> anyhow::Result<HeaderMap> {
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

        create_headers_for_user(user_db_id).await
    }

    async fn create_headers_for_user(user_db_id: DbId) -> anyhow::Result<HeaderMap> {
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

    fn insert_cover_for_release(
        db: &mut DbAny,
        release_db_id: DbId,
        cover_id: &str,
    ) -> anyhow::Result<lyra_db::Cover> {
        db.transaction_mut(|t| {
            lyra_db::covers::upsert(
                t,
                release_db_id,
                lyra_db::covers::CoverSource::Local,
                lyra_db::Cover {
                    db_id: None,
                    id: cover_id.to_string(),
                    path: crate::services::testing::existing_cover_path(),
                    mime_type: "image/jpeg".to_string(),
                    hash: "a".repeat(64),
                    blurhash: None,
                    provider_id: None,
                },
            )
        })
        .map(|upserted| upserted.cover)
    }

    #[test]
    fn parse_genre_inc_accepts_covers() -> anyhow::Result<()> {
        let inc = parse_genre_inc(Some(vec!["parents,covers".to_string()]))
            .map_err(|err| anyhow::anyhow!("{err:?}"))?;

        assert!(inc.parents);
        assert!(inc.covers);
        assert!(!inc.children);
        Ok(())
    }

    #[tokio::test]
    async fn list_genres_scopes_by_library_id() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        let visible_library_id = {
            let mut db = STATE.db.write().await;
            let visible_library =
                insert_library(&mut db, "Visible Genres", "/tmp/lyra-visible-genres")?;
            let hidden_library =
                insert_library(&mut db, "Hidden Genres", "/tmp/lyra-hidden-genres")?;
            let visible_release = insert_test_release(&mut db, "Visible Rock")?;
            let hidden_release = insert_test_release(&mut db, "Hidden Jazz")?;
            connect(&mut db, visible_library, visible_release)?;
            connect(&mut db, hidden_library, hidden_release)?;
            lyra_db::genres::sync_release_genres(&mut *db, visible_release, &["Rock".to_string()])?;
            lyra_db::genres::sync_release_genres(&mut *db, hidden_release, &["Jazz".to_string()])?;

            lyra_db::libraries::get_by_id(&db, visible_library)?
                .ok_or_else(|| anyhow::anyhow!("visible library missing"))?
                .id
        };
        let headers = create_admin_headers("genre-scope-admin").await?;

        let Json(genres) = list_genres(
            headers,
            Query(GenreListQuery {
                inc: None,
                query: None,
                library_id: Some(visible_library_id),
                ids: Default::default(),
                sort_by: None,
                sort_order: None,
                page: Default::default(),
                seed: Default::default(),
                available: Default::default(),
            }),
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;

        assert_eq!(genres.items.len(), 1);
        assert_eq!(genres.items[0].name, "Rock");
        assert_eq!(genres.total, genres.items.len() as u64);
        Ok(())
    }

    #[tokio::test]
    async fn list_genres_pages_query_matches_by_offset() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        let library_id = {
            let mut db = STATE.db.write().await;
            let library = insert_library(&mut db, "Genre Search", "/tmp/lyra-genre-search")?;
            for genre_name in ["Ambient", "Acid Jazz", "Rock"] {
                let release =
                    insert_test_release(&mut db, &format!("{genre_name} Search Release"))?;
                connect(&mut db, library, release)?;
                lyra_db::genres::sync_release_genres(&mut *db, release, &[genre_name.to_string()])?;
            }

            lyra_db::libraries::get_by_id(&db, library)?
                .ok_or_else(|| anyhow::anyhow!("genre search library missing"))?
                .id
        };
        let headers = create_admin_headers("genre-search-admin").await?;

        let Json(first_page) = list_genres(
            headers.clone(),
            Query(GenreListQuery {
                inc: None,
                query: Some("a".to_string()),
                library_id: Some(library_id.clone()),
                ids: Default::default(),
                sort_by: None,
                sort_order: None,
                page: crate::routes::PageQuery {
                    limit: Some(1),
                    offset: None,
                },
                seed: Default::default(),
                available: Default::default(),
            }),
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;

        assert_eq!(first_page.items.len(), 1);
        assert_eq!(first_page.items[0].name, "Acid Jazz");
        assert_eq!(first_page.total, 2);

        let Json(second_page) = list_genres(
            headers,
            Query(GenreListQuery {
                inc: None,
                query: Some("a".to_string()),
                library_id: Some(library_id),
                ids: Default::default(),
                sort_by: None,
                sort_order: None,
                page: crate::routes::PageQuery {
                    limit: Some(1),
                    offset: Some(1),
                },
                seed: Default::default(),
                available: Default::default(),
            }),
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;

        assert_eq!(second_page.items.len(), 1);
        assert_eq!(second_page.items[0].name, "Ambient");
        assert_eq!(second_page.total, 2);
        assert_eq!(second_page.offset, 1);
        Ok(())
    }

    #[tokio::test]
    async fn list_genres_later_page_reads_the_list_as_it_is_now() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        let add_genre = async |library: DbId, name: &str| -> anyhow::Result<()> {
            let mut db = STATE.db.write().await;
            let release = insert_test_release(&mut db, &format!("{name} Shift Release"))?;
            connect(&mut db, library, release)?;
            lyra_db::genres::sync_release_genres(&mut *db, release, &[name.to_string()])?;
            Ok(())
        };
        let (library, library_id) = {
            let mut db = STATE.db.write().await;
            let library = insert_library(&mut db, "Genre Shift", "/tmp/lyra-genre-shift")?;
            let library_id = lyra_db::libraries::get_by_id(&db, library)?
                .ok_or_else(|| anyhow::anyhow!("genre shift library missing"))?
                .id;
            (library, library_id)
        };
        for name in ["Ambient", "Blues", "Rock"] {
            add_genre(library, name).await?;
        }
        let headers = create_admin_headers("genre-shift-admin").await?;
        let page = async |offset: u64| {
            let Json(page) = list_genres(
                headers.clone(),
                Query(GenreListQuery {
                    inc: None,
                    query: None,
                    library_id: Some(library_id.clone()),
                    ids: Default::default(),
                    sort_by: None,
                    sort_order: None,
                    page: crate::routes::PageQuery {
                        limit: Some(1),
                        offset: Some(offset),
                    },
                    seed: Default::default(),
                    available: Default::default(),
                }),
            )
            .await
            .map_err(|err| anyhow::anyhow!("{err:?}"))?;
            let names = page.items.into_iter().map(|genre| genre.name);
            anyhow::Ok((names.collect::<Vec<_>>(), page.total))
        };

        assert_eq!(page(0).await?, (vec!["Ambient".to_string()], 3));

        // A genre sorting before the first page shifts the list by one, so the next offset
        // repeats the item already seen and the total counts the new genre.
        add_genre(library, "Aardvark").await?;
        assert_eq!(page(1).await?, (vec!["Ambient".to_string()], 4));
        assert_eq!(page(2).await?, (vec!["Blues".to_string()], 4));
        Ok(())
    }

    async fn list_genre_names(
        headers: HeaderMap,
        query: Option<&str>,
        sort_by: Option<&str>,
        sort_order: Option<&str>,
    ) -> anyhow::Result<Vec<String>> {
        let Json(genres) = list_genres(
            headers,
            Query(GenreListQuery {
                inc: None,
                query: query.map(str::to_string),
                library_id: None,
                ids: Default::default(),
                sort_by: sort_by.map(|value| vec![value.to_string()]),
                sort_order: sort_order.map(str::to_string),
                page: Default::default(),
                seed: Default::default(),
                available: Default::default(),
            }),
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        Ok(genres.items.into_iter().map(|genre| genre.name).collect())
    }

    fn insert_genre_release(
        db: &mut DbAny,
        library: DbId,
        genre_name: &str,
    ) -> anyhow::Result<DbId> {
        let release = insert_test_release(db, &format!("{genre_name} Release"))?;
        connect(db, library, release)?;
        lyra_db::genres::sync_release_genres(db, release, &[genre_name.to_string()])?;
        Ok(release)
    }

    #[tokio::test]
    async fn list_genres_ids_keep_the_named_genres_in_list_order() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        let ids = {
            let mut db = STATE.db.write().await;
            let library = insert_library(&mut db, "Genre Ids", "/tmp/lyra-genre-ids")?;
            let mut public_id = |name: &str| -> anyhow::Result<String> {
                let release = insert_genre_release(&mut db, library, name)?;
                Ok(lyra_db::genres::get_for_release(&*db, release)?
                    .into_iter()
                    .next()
                    .ok_or_else(|| anyhow::anyhow!("genre missing"))?
                    .id)
            };
            let rock = public_id("Rock")?;
            let ambient = public_id("Ambient")?;
            public_id("Jazz")?;
            format!("{rock},{ambient},{rock},{}", lyra_db::nanoid())
        };
        let headers = create_admin_headers("genre-ids-admin").await?;

        let uri: axum::http::Uri = format!("/?ids={ids}").parse()?;
        let Json(genres) = list_genres(headers, Query::<GenreListQuery>::try_from_uri(&uri)?)
            .await
            .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        let names: Vec<String> = genres.items.into_iter().map(|genre| genre.name).collect();
        assert_eq!(names, vec!["Ambient", "Rock"]);
        assert_eq!(genres.total, 2);
        Ok(())
    }

    #[tokio::test]
    async fn list_genres_defaults_to_name_and_admins_see_every_library() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        {
            let mut db = STATE.db.write().await;
            let granted = insert_library(&mut db, "Granted Genres", "/tmp/lyra-granted-genres")?;
            let other = insert_library(&mut db, "Other Genres", "/tmp/lyra-other-genres")?;
            insert_genre_release(&mut db, granted, "Techno")?;
            insert_genre_release(&mut db, other, "Ambient")?;
            insert_genre_release(&mut db, other, "Jazz")?;
        }
        let headers = create_admin_headers("genre-default-admin").await?;

        assert_eq!(
            list_genre_names(headers.clone(), None, None, None).await?,
            vec!["Ambient", "Jazz", "Techno"]
        );
        assert_eq!(
            list_genre_names(headers, None, Some("name"), Some("descending")).await?,
            vec!["Techno", "Jazz", "Ambient"]
        );
        Ok(())
    }

    #[tokio::test]
    async fn list_genres_sorts_by_creation_time() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        {
            let mut db = STATE.db.write().await;
            let library = insert_library(&mut db, "Dated Genres", "/tmp/lyra-dated-genres")?;
            for (name, created_at_ms) in [("Ambient", 30_u64), ("Jazz", 10), ("Techno", 20)] {
                insert_genre_release(&mut db, library, name)?;
                let genre = lyra_db::genres::find_by_name(&*db, name)?
                    .ok_or_else(|| anyhow::anyhow!("genre missing"))?;
                db.exec_mut(
                    agdb::QueryBuilder::insert()
                        .values_uniform([("created_at_ms", created_at_ms).into()])
                        .ids(genre)
                        .query(),
                )?;
            }
        }
        let headers = create_admin_headers("genre-created-admin").await?;

        assert_eq!(
            list_genre_names(headers.clone(), None, Some("date_created"), None).await?,
            vec!["Jazz", "Techno", "Ambient"]
        );
        assert_eq!(
            list_genre_names(headers, None, Some("date_created"), Some("descending")).await?,
            vec!["Ambient", "Techno", "Jazz"]
        );
        Ok(())
    }

    #[tokio::test]
    async fn list_genres_breaks_name_ties_by_exact_name_then_id() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        {
            let mut db = STATE.db.write().await;
            let library = insert_library(&mut db, "Genre Ties", "/tmp/lyra-genre-ties")?;
            let mut genres = Vec::new();
            for genre_name in ["Jazz", "Metal", "Rock"] {
                let release = insert_genre_release(&mut db, library, genre_name)?;
                genres.push(
                    lyra_db::genres::get_for_release(&*db, release)?
                        .into_iter()
                        .find_map(|genre| genre.db_id.map(DbId::from))
                        .ok_or_else(|| anyhow::anyhow!("genre missing"))?,
                );
            }
            for (genre_db_id, (name, id)) in genres.into_iter().zip([
                ("Rock", "genre-tie-m"),
                ("ROCK", "genre-tie-z"),
                ("Rock", "genre-tie-a"),
            ]) {
                db.exec_mut(
                    agdb::QueryBuilder::insert()
                        .values_uniform([
                            ("name", name).into(),
                            ("scan_name", "rock").into(),
                            ("id", id).into(),
                        ])
                        .ids(genre_db_id)
                        .query(),
                )?;
            }
        }
        let headers = create_admin_headers("genre-tie-admin").await?;

        let Json(genres) = list_genres(
            headers,
            Query(GenreListQuery {
                inc: None,
                query: None,
                library_id: None,
                ids: Default::default(),
                sort_by: None,
                sort_order: None,
                page: Default::default(),
                seed: Default::default(),
                available: Default::default(),
            }),
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        let ids: Vec<String> = genres.items.into_iter().map(|genre| genre.id).collect();
        assert_eq!(ids, vec!["genre-tie-z", "genre-tie-m", "genre-tie-a"]);
        Ok(())
    }

    #[tokio::test]
    async fn list_genres_orders_query_matches_by_relevance() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        {
            let mut db = STATE.db.write().await;
            let library = insert_library(&mut db, "Genre Relevance", "/tmp/lyra-genre-relevance")?;
            for name in ["A Blue", "Blue"] {
                insert_genre_release(&mut db, library, name)?;
            }
        }
        let headers = create_admin_headers("genre-relevance-admin").await?;

        assert_eq!(
            list_genre_names(headers, Some("blue"), None, None).await?,
            vec!["Blue", "A Blue"]
        );
        Ok(())
    }

    #[tokio::test]
    async fn list_genres_without_library_id_uses_accessible_libraries() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        let user_db_id = {
            let mut db = STATE.db.write().await;
            let user_db_id =
                lyra_db::users::create(&mut db, &lyra_db::fixtures::test_user("genre-listener")?)?;
            let visible_library =
                insert_library(&mut db, "Accessible Genres", "/tmp/lyra-accessible-genres")?;
            let hidden_library = insert_library(
                &mut db,
                "Inaccessible Genres",
                "/tmp/lyra-inaccessible-genres",
            )?;
            let visible_release = insert_test_release(&mut db, "Accessible Rock")?;
            let hidden_release = insert_test_release(&mut db, "Inaccessible Jazz")?;
            connect(&mut db, visible_library, visible_release)?;
            connect(&mut db, hidden_library, hidden_release)?;
            lyra_db::libraries::grant_access(
                &mut *db,
                user_db_id,
                visible_library,
                lyra_db::libraries::AccessKind::ReadWrite,
            )?;
            lyra_db::genres::sync_release_genres(&mut *db, visible_release, &["Rock".to_string()])?;
            lyra_db::genres::sync_release_genres(&mut *db, hidden_release, &["Jazz".to_string()])?;
            user_db_id
        };
        let headers = create_headers_for_user(user_db_id).await?;

        let Json(genres) = list_genres(
            headers,
            Query(GenreListQuery {
                inc: None,
                query: None,
                library_id: None,
                ids: Default::default(),
                sort_by: None,
                sort_order: None,
                page: Default::default(),
                seed: Default::default(),
                available: Default::default(),
            }),
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;

        assert_eq!(genres.items.len(), 1);
        assert_eq!(genres.items[0].name, "Rock");
        assert_eq!(genres.total, genres.items.len() as u64);
        Ok(())
    }

    #[tokio::test]
    async fn genre_totals_follow_visibility_and_library() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        let (user_db_id, genre_id, first_library_id) = {
            let mut db = STATE.db.write().await;
            let user_db_id =
                lyra_db::users::create(&mut db, &lyra_db::fixtures::test_user("genre-totals")?)?;
            let first = insert_library(&mut db, "Genre Totals First", "/tmp/lyra-genre-first")?;
            let second = insert_library(&mut db, "Genre Totals Second", "/tmp/lyra-genre-second")?;
            let hidden = insert_library(&mut db, "Genre Totals Hidden", "/tmp/lyra-genre-hidden")?;
            for library in [first, second] {
                lyra_db::libraries::grant_access(
                    &mut *db,
                    user_db_id,
                    library,
                    lyra_db::libraries::AccessKind::ReadWrite,
                )?;
            }
            let mut genre_id = None;
            for (library, title, durations) in [
                (first, "First Rock", &[1_000, 2_000][..]),
                (second, "Second Rock", &[3_000][..]),
                (hidden, "Hidden Rock", &[9_000][..]),
            ] {
                let release = insert_test_release(&mut db, title)?;
                connect(&mut db, library, release)?;
                for (index, duration) in durations.iter().enumerate() {
                    let track = insert_track(&mut db, &format!("{title} {index}"))?;
                    connect(&mut db, release, track)?;
                    let mut stored = lyra_db::tracks::get_by_id(&db, track)?
                        .ok_or_else(|| anyhow::anyhow!("track missing"))?;
                    stored.duration_ms = Some(*duration);
                    lyra_db::tracks::update(&mut db, &stored)?;
                }
                lyra_db::genres::sync_release_genres(&mut *db, release, &["Rock".to_string()])?;
                genre_id = lyra_db::genres::get_for_release(&*db, release)?
                    .into_iter()
                    .next()
                    .map(|genre| genre.id);
            }
            let first_library_id = lyra_db::libraries::get_by_id(&db, first)?
                .ok_or_else(|| anyhow::anyhow!("library missing"))?
                .id;
            (
                user_db_id,
                genre_id.ok_or_else(|| anyhow::anyhow!("genre missing"))?,
                first_library_id,
            )
        };
        let headers = create_headers_for_user(user_db_id).await?;
        let list = |library_id: Option<String>| {
            list_genres(
                headers.clone(),
                Query(GenreListQuery {
                    inc: None,
                    query: None,
                    library_id,
                    ids: Default::default(),
                    sort_by: None,
                    sort_order: None,
                    page: Default::default(),
                    seed: Default::default(),
                    available: Default::default(),
                }),
            )
        };
        let totals = |genre: &GenreResponse| {
            (
                genre.release_count,
                genre.track_count,
                genre.total_duration_ms,
            )
        };

        let Json(everywhere) = list(None).await.map_err(|err| anyhow::anyhow!("{err:?}"))?;
        assert_eq!(totals(&everywhere.items[0]), (2, 3, 6_000));
        let Json(in_first) = list(Some(first_library_id))
            .await
            .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        assert_eq!(totals(&in_first.items[0]), (1, 2, 3_000));
        let Json(genre) = get_genre(
            headers.clone(),
            Path(genre_id),
            Query(GenreQuery { inc: None }),
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        assert_eq!(totals(&genre), (2, 3, 6_000));
        Ok(())
    }

    #[tokio::test]
    async fn get_genre_requires_an_accessible_release() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        let (user_db_id, visible_genre_id, hidden_genre_id) = {
            let mut db = STATE.db.write().await;
            let user_db_id = lyra_db::users::create(
                &mut db,
                &lyra_db::fixtures::test_user("genre-detail-user")?,
            )?;
            let visible_library = insert_library(
                &mut db,
                "Visible Genre Detail",
                "/tmp/lyra-visible-genre-detail",
            )?;
            let hidden_library = insert_library(
                &mut db,
                "Hidden Genre Detail",
                "/tmp/lyra-hidden-genre-detail",
            )?;
            let visible_release = insert_test_release(&mut db, "Visible Genre Detail Release")?;
            let hidden_release = insert_test_release(&mut db, "Hidden Genre Detail Release")?;
            connect(&mut db, visible_library, visible_release)?;
            connect(&mut db, hidden_library, hidden_release)?;
            lyra_db::libraries::grant_access(
                &mut *db,
                user_db_id,
                visible_library,
                lyra_db::libraries::AccessKind::ReadWrite,
            )?;
            lyra_db::genres::sync_release_genres(
                &mut *db,
                visible_release,
                &["Visible Detail Genre".to_string()],
            )?;
            lyra_db::genres::sync_release_genres(
                &mut *db,
                hidden_release,
                &["Hidden Detail Genre".to_string()],
            )?;
            let visible_genre_id = lyra_db::genres::get_for_release(&*db, visible_release)?
                .into_iter()
                .find(|genre| genre.name == "Visible Detail Genre")
                .ok_or_else(|| anyhow::anyhow!("visible genre missing"))?
                .id;
            let hidden_genre_id = lyra_db::genres::get_for_release(&*db, hidden_release)?
                .into_iter()
                .find(|genre| genre.name == "Hidden Detail Genre")
                .ok_or_else(|| anyhow::anyhow!("hidden genre missing"))?
                .id;
            (user_db_id, visible_genre_id, hidden_genre_id)
        };
        let headers = create_headers_for_user(user_db_id).await?;

        let Json(visible_genre) = get_genre(
            headers.clone(),
            Path(visible_genre_id),
            Query(GenreQuery { inc: None }),
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        assert_eq!(visible_genre.name, "Visible Detail Genre");

        let Err(hidden) = get_genre(
            headers.clone(),
            Path(hidden_genre_id.clone()),
            Query(GenreQuery { inc: None }),
        )
        .await
        else {
            return Err(anyhow::anyhow!("hidden genre detail should be opaque"));
        };
        let missing_genre_id = lyra_db::nanoid();
        let Err(missing) = get_genre(
            headers,
            Path(missing_genre_id.clone()),
            Query(GenreQuery { inc: None }),
        )
        .await
        else {
            return Err(anyhow::anyhow!("a missing genre should not be found"));
        };
        assert_eq!(
            format!("{hidden:?}").replace(&hidden_genre_id, "ID"),
            format!("{missing:?}").replace(&missing_genre_id, "ID"),
        );
        assert_eq!(hidden.into_response().status(), StatusCode::NOT_FOUND);
        Ok(())
    }

    #[tokio::test]
    async fn list_genres_includes_random_cover_when_listens_are_weak() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        let (user_db_id, cover_id) = {
            let mut db = STATE.db.write().await;
            let user_db_id = lyra_db::users::create(
                &mut db,
                &lyra_db::fixtures::test_user("genre-random-cover")?,
            )?;
            let library = insert_library(&mut db, "Genre Random", "/tmp/lyra-genre-random")?;
            let release = insert_test_release(&mut db, "Random Rock")?;
            connect(&mut db, library, release)?;
            lyra_db::libraries::grant_access(
                &mut *db,
                user_db_id,
                library,
                lyra_db::libraries::AccessKind::ReadWrite,
            )?;
            lyra_db::genres::sync_release_genres(&mut *db, release, &["Rock".to_string()])?;
            let cover_id = insert_cover_for_release(&mut db, release, "genre-random-cover")?.id;
            (user_db_id, cover_id)
        };
        let headers = create_headers_for_user(user_db_id).await?;

        let Json(genres) = list_genres(
            headers,
            Query(GenreListQuery {
                inc: Some(vec!["covers".to_string()]),
                query: None,
                library_id: None,
                ids: Default::default(),
                sort_by: None,
                sort_order: None,
                page: Default::default(),
                seed: Default::default(),
                available: Default::default(),
            }),
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;

        assert_eq!(genres.items.len(), 1);
        let cover = genres.items[0]
            .cover
            .as_ref()
            .and_then(|cover| cover.as_ref())
            .ok_or_else(|| anyhow::anyhow!("expected random cover"))?;
        assert_eq!(cover.id, cover_id);
        Ok(())
    }

    #[tokio::test]
    async fn list_genres_prefers_personal_cover_when_user_signal_is_enough() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        let (user_db_id, expected_cover_id) = {
            let mut db = STATE.db.write().await;
            let user_db_id = lyra_db::users::create(
                &mut db,
                &lyra_db::fixtures::test_user("genre-personal-cover")?,
            )?;
            let library = insert_library(&mut db, "Genre Personal", "/tmp/lyra-genre-personal")?;
            let release_a = insert_test_release(&mut db, "Personal A")?;
            let release_b = insert_test_release(&mut db, "Personal B")?;
            let track_a = insert_track(&mut db, "Personal A Track")?;
            let track_b = insert_track(&mut db, "Personal B Track")?;
            connect(&mut db, library, release_a)?;
            connect(&mut db, library, release_b)?;
            lyra_db::fixtures::link_track(&mut db, release_a, track_a)?;
            lyra_db::fixtures::link_track(&mut db, release_b, track_b)?;
            lyra_db::libraries::grant_access(
                &mut *db,
                user_db_id,
                library,
                lyra_db::libraries::AccessKind::ReadWrite,
            )?;
            lyra_db::genres::sync_release_genres(&mut *db, release_a, &["Rock".to_string()])?;
            lyra_db::genres::sync_release_genres(&mut *db, release_b, &["Rock".to_string()])?;
            insert_cover_for_release(&mut db, release_a, "genre-personal-a")?;
            let expected_cover_id =
                insert_cover_for_release(&mut db, release_b, "genre-personal-b")?.id;
            lyra_db::fixtures::insert_listen(&mut db, user_db_id, track_b, 1_000)?;
            lyra_db::fixtures::insert_listen(&mut db, user_db_id, track_b, 2_000)?;
            lyra_db::fixtures::insert_listen(&mut db, user_db_id, track_b, 3_000)?;
            (user_db_id, expected_cover_id)
        };
        let headers = create_headers_for_user(user_db_id).await?;

        let Json(genres) = list_genres(
            headers,
            Query(GenreListQuery {
                inc: Some(vec!["covers".to_string()]),
                query: None,
                library_id: None,
                ids: Default::default(),
                sort_by: None,
                sort_order: None,
                page: Default::default(),
                seed: Default::default(),
                available: Default::default(),
            }),
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;

        let cover = genres.items[0]
            .cover
            .as_ref()
            .and_then(|cover| cover.as_ref())
            .ok_or_else(|| anyhow::anyhow!("expected personal cover"))?;
        assert_eq!(cover.id, expected_cover_id);
        Ok(())
    }

    #[tokio::test]
    async fn list_genres_uses_instance_cover_when_user_signal_is_weak() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        let (request_user_db_id, expected_cover_id) = {
            let mut db = STATE.db.write().await;
            let request_user_db_id = lyra_db::users::create(
                &mut db,
                &lyra_db::fixtures::test_user("genre-instance-request")?,
            )?;
            let library = insert_library(&mut db, "Genre Instance", "/tmp/lyra-genre-instance")?;
            let release_a = insert_test_release(&mut db, "Instance A")?;
            let release_b = insert_test_release(&mut db, "Instance B")?;
            let track_a = insert_track(&mut db, "Instance A Track")?;
            let track_b = insert_track(&mut db, "Instance B Track")?;
            connect(&mut db, library, release_a)?;
            connect(&mut db, library, release_b)?;
            lyra_db::fixtures::link_track(&mut db, release_a, track_a)?;
            lyra_db::fixtures::link_track(&mut db, release_b, track_b)?;
            lyra_db::libraries::grant_access(
                &mut *db,
                request_user_db_id,
                library,
                lyra_db::libraries::AccessKind::ReadWrite,
            )?;
            lyra_db::genres::sync_release_genres(&mut *db, release_a, &["Rock".to_string()])?;
            lyra_db::genres::sync_release_genres(&mut *db, release_b, &["Rock".to_string()])?;
            insert_cover_for_release(&mut db, release_a, "genre-instance-a")?;
            let expected_cover_id =
                insert_cover_for_release(&mut db, release_b, "genre-instance-b")?.id;

            for user_idx in 0..3 {
                let user_db_id = lyra_db::users::create(
                    &mut db,
                    &lyra_db::fixtures::test_user(&format!("genre-instance-listener-{user_idx}"))?,
                )?;
                for listen_idx in 0..4 {
                    lyra_db::fixtures::insert_listen(
                        &mut db,
                        user_db_id,
                        track_b,
                        1_000 + (user_idx * 10 + listen_idx) as u64,
                    )?;
                }
            }

            (request_user_db_id, expected_cover_id)
        };
        let headers = create_headers_for_user(request_user_db_id).await?;

        let Json(genres) = list_genres(
            headers,
            Query(GenreListQuery {
                inc: Some(vec!["covers".to_string()]),
                query: None,
                library_id: None,
                ids: Default::default(),
                sort_by: None,
                sort_order: None,
                page: Default::default(),
                seed: Default::default(),
                available: Default::default(),
            }),
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;

        let cover = genres.items[0]
            .cover
            .as_ref()
            .and_then(|cover| cover.as_ref())
            .ok_or_else(|| anyhow::anyhow!("expected instance cover"))?;
        assert_eq!(cover.id, expected_cover_id);
        Ok(())
    }

    #[tokio::test]
    async fn list_genres_does_not_leak_hidden_display_cover() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        setup_route_test().await?;

        let user_db_id = {
            let mut db = STATE.db.write().await;
            let user_db_id = lyra_db::users::create(
                &mut db,
                &lyra_db::fixtures::test_user("genre-hidden-cover")?,
            )?;
            let visible_library = insert_library(
                &mut db,
                "Genre Visible Covers",
                "/tmp/lyra-genre-visible-covers",
            )?;
            let hidden_library = insert_library(
                &mut db,
                "Genre Hidden Covers",
                "/tmp/lyra-genre-hidden-covers",
            )?;
            let visible_release = insert_test_release(&mut db, "Visible Rock")?;
            let hidden_release = insert_test_release(&mut db, "Hidden Rock")?;
            connect(&mut db, visible_library, visible_release)?;
            connect(&mut db, hidden_library, hidden_release)?;
            lyra_db::libraries::grant_access(
                &mut *db,
                user_db_id,
                visible_library,
                lyra_db::libraries::AccessKind::ReadWrite,
            )?;
            lyra_db::genres::sync_release_genres(&mut *db, visible_release, &["Rock".to_string()])?;
            lyra_db::genres::sync_release_genres(&mut *db, hidden_release, &["Rock".to_string()])?;
            insert_cover_for_release(&mut db, hidden_release, "genre-hidden-cover")?;
            user_db_id
        };
        let headers = create_headers_for_user(user_db_id).await?;

        let Json(genres) = list_genres(
            headers,
            Query(GenreListQuery {
                inc: Some(vec!["covers".to_string()]),
                query: None,
                library_id: None,
                ids: Default::default(),
                sort_by: None,
                sort_order: None,
                page: Default::default(),
                seed: Default::default(),
                available: Default::default(),
            }),
        )
        .await
        .map_err(|err| anyhow::anyhow!("{err:?}"))?;

        assert_eq!(genres.items.len(), 1);
        assert!(matches!(genres.items[0].cover, Some(None)));
        Ok(())
    }
}

#[cfg(all(test, feature = "nightly"))]
mod benches {
    extern crate test;

    use agdb::DbAny;
    use test::{
        Bencher,
        black_box,
    };

    use super::*;
    use crate::services::catalog::genres::GenreKey;
    use lyra_db::fixtures::insert_release as insert_test_release;
    use lyra_db::fixtures::{
        connect,
        insert_track,
        test_user,
    };
    use lyra_db::test_db::new_test_db;

    struct GenreSortBench {
        db: DbAny,
        viewer: catalog::Viewer,
    }

    fn seed_genre_sort_bench(
        genre_count: usize,
        releases_per_genre: usize,
        tracks_per_release: usize,
        listens_per_track: usize,
    ) -> GenreSortBench {
        let mut db = new_test_db().unwrap();
        let user_db_id =
            lyra_db::users::create(&mut db, &test_user("genre-sort-bench").unwrap()).unwrap();
        for genre_idx in 0..genre_count {
            let genre_name = format!("Genre {genre_idx:04}");
            for release_idx in 0..releases_per_genre {
                let release_db_id = insert_test_release(
                    &mut db,
                    &format!("Genre {genre_idx:04} Release {release_idx:02}"),
                )
                .unwrap();
                lyra_db::genres::sync_release_genres(
                    &mut db,
                    release_db_id,
                    std::slice::from_ref(&genre_name),
                )
                .unwrap();
                for track_idx in 0..tracks_per_release {
                    let track_db_id = insert_track(
                        &mut db,
                        &format!(
                            "Genre {genre_idx:04} Release {release_idx:02} Track {track_idx:02}"
                        ),
                    )
                    .unwrap();
                    for listen_idx in 0..listens_per_track {
                        lyra_db::fixtures::insert_listen(
                            &mut db,
                            user_db_id,
                            track_db_id,
                            ((genre_idx * releases_per_genre * tracks_per_release)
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

        let principal = crate::services::auth::Principal::for_user(
            &db,
            user_db_id,
            vec![lyra_db::Permission::Admin],
            Default::default(),
        );
        let viewer = catalog::Viewer::user(&db, principal).unwrap();
        GenreSortBench { db, viewer }
    }

    fn bench_order(b: &mut Bencher, setup: &GenreSortBench, sort: catalog::SortSpec<GenreKey>) {
        let mut query = catalog::Query::<Genres>::new(GenreFilter::default());
        query.sort = sort;
        b.iter(|| catalog::order(&setup.db, &setup.viewer, black_box(&query)).unwrap());
    }

    #[bench]
    fn route_sort_genres_name_100(b: &mut Bencher) {
        let setup = seed_genre_sort_bench(100, 1, 0, 0);
        bench_order(b, &setup, Vec::new());
    }

    #[bench]
    fn route_sort_genres_track_count_100_genres_4000_tracks(b: &mut Bencher) {
        let setup = seed_genre_sort_bench(100, 5, 8, 0);
        bench_order(
            b,
            &setup,
            vec![(GenreKey::TrackCount, catalog::Direction::Descending)],
        );
    }

    #[bench]
    fn route_sort_genres_listen_count_100_genres_4000_listens(b: &mut Bencher) {
        let setup = seed_genre_sort_bench(100, 5, 8, 1);
        bench_order(
            b,
            &setup,
            vec![(GenreKey::ListenCount, catalog::Direction::Descending)],
        );
    }
}
