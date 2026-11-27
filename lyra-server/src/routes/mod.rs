// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

mod app;
mod artists;
mod bookmarks;
mod connections;
mod cors;
mod covers;
mod entity_metadata;
mod entries;
mod error;
mod favorites;
mod genres;
mod labels;
mod libraries;
mod listener;
mod listens;
mod metadata;
mod metadata_changes;
mod mix;
mod mixers;
mod pagination;
mod playbacks;
mod playlists;
pub(crate) mod plugin_api;
mod plugins;
mod providers;
mod rate_limit;
mod ratings;
mod releases;
mod request;
pub(crate) mod responses;
mod roles;
mod search;
mod serve;
mod server;
mod sorting;
mod streamed_body;
mod sync;
mod tags;
mod targets;
pub(crate) mod trace;
mod tracks;
mod users;
mod warning_throttle;
mod websocket;

use serde::{
    Deserialize,
    Deserializer,
    de,
};
use std::collections::HashMap;

use crate::routes::request::bearer_credential;
use crate::services::{
    auth::{
        AuthCredential,
        ResolvedAuth,
        require_auth,
    },
    covers::ResolvedCover,
    entities::ResolvedCreditedArtist,
};
use agdb::DbId;
use axum::http::HeaderMap;

pub(crate) use app::{
    build_core_api,
    serve_app,
};
pub use artists::artist_routes;
pub use covers::cover_routes;
pub(crate) use entity_metadata::entity_metadata_routes;
pub use entries::entry_routes;
pub(crate) use error::{
    AppError,
    parse_catalog_sort,
};
pub use genres::genre_routes;
pub use labels::label_routes;
pub use libraries::library_routes;
pub(crate) use listener::ServerTls;
pub use listens::listen_routes;
pub use metadata::metadata_routes;
pub(crate) use metadata::reingest_request_gate;
pub use mix::mix_routes;
pub use mixers::mixer_routes;
pub(crate) use pagination::PageRequest;
pub use playlists::playlist_routes;
pub(crate) use plugins::RESERVED_PLUGIN_IDS;
pub use plugins::plugin_routes;
pub use providers::{
    entity_routes,
    provider_routes,
};
pub use ratings::rating_routes;
pub use releases::release_routes;
pub use roles::role_routes;
pub use search::search_routes;
pub(crate) use serve::{
    serve_hls_playlist_for_track,
    settle_if_range,
    track_response,
};
pub use sync::sync_routes;

pub use serve::{
    download_routes,
    stream_routes,
};
pub use server::server_routes;
pub(crate) use sorting::parse_route_sort_specs;
pub use tracks::track_routes;
pub use users::user_routes;
pub(crate) use websocket::install as install_websocket;

#[cfg(feature = "docgen")]
pub(crate) use app::build_openapi_spec;

pub(crate) fn db_ids_from_credited_artists<'a>(
    artists: impl IntoIterator<Item = &'a ResolvedCreditedArtist>,
) -> Vec<DbId> {
    artists
        .into_iter()
        .filter_map(|artist| artist.artist.db_id.clone().map(DbId::from))
        .collect()
}

pub(crate) fn credited_artist_responses(
    availability: &crate::services::catalog::Availability,
    artists: Vec<ResolvedCreditedArtist>,
    artist_covers: &HashMap<DbId, ResolvedCover>,
    include_covers: bool,
) -> Vec<responses::ArtistResponse> {
    artists
        .into_iter()
        .map(|artist| {
            let artist_db_id = artist.artist.db_id.clone().map(DbId::from);
            let mut response = responses::ArtistResponse::credited(artist, availability);
            if include_covers {
                response.cover = covers::cover_field(artist_covers, true, artist_db_id);
            }
            response
        })
        .collect()
}

/// An entity's release count, track count and total duration in milliseconds, as the catalog
/// sorts by them.
#[derive(Clone, Copy, Default)]
pub(crate) struct CatalogTotals {
    pub(crate) release_count: u64,
    pub(crate) track_count: u64,
    pub(crate) total_duration_ms: u64,
}

impl CatalogTotals {
    /// The totals of each of `ids` the viewer can see under `filter`, read through `keys`: the
    /// release count, track count and total duration sort keys, in that order.
    pub(crate) fn of<C: crate::services::catalog::pipeline::Catalog>(
        db: &agdb::DbAny,
        viewer: &crate::services::catalog::Viewer,
        filter: &C::Filter,
        ids: Vec<DbId>,
        keys: [C::Key; 3],
    ) -> Result<HashMap<DbId, Self>, AppError> {
        Ok(
            crate::services::catalog::counts::<C>(db, viewer, filter, ids, &keys)?
                .into_iter()
                .map(|(id, values)| {
                    let value = |index: usize| values.get(index).copied().unwrap_or_default();
                    (
                        id,
                        Self {
                            release_count: value(0),
                            track_count: value(1),
                            total_duration_ms: value(2),
                        },
                    )
                })
                .collect(),
        )
    }
}

/// The `available` filter of a catalog list.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Default, serde::Deserialize)]
pub(crate) struct AvailableQuery {
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Optional: `true` keeps the items whose `available` field is true; `false` keeps the tracks that can't play, and the releases, artists and genres holding one, partly playable ones included. Either counts only the matching tracks in the totals it sorts by."
        )
    )]
    #[serde(default, deserialize_with = "deserialize_optional_scalar")]
    pub(crate) available: Option<bool>,
}

const DEFAULT_PAGE_LIMIT: u64 = 100;
pub(crate) const PAGE_HARD_LIMIT: u64 = 500;

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Clone, Deserialize, Default)]
pub(crate) struct PageQuery {
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Page size. Default 100, cap 500.")
    )]
    #[serde(default, deserialize_with = "deserialize_optional_scalar")]
    limit: Option<u64>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "How many items of the list to skip. Default 0. At or past the end, the page has no items."
        )
    )]
    #[serde(default, deserialize_with = "deserialize_optional_scalar")]
    offset: Option<u64>,
}

/// The `seed` of catalog list endpoints that sort at random.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Clone, Copy, Default, Deserialize)]
pub(crate) struct SeedQuery {
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Optional: the shuffle a `random` sort pages through. Without one the server picks it and returns it as `seed`; send that with later offsets to page through the same shuffle. It only affects a `random` sort, and whenever present it must be an integer from 0 to 9007199254740991, or the request fails with 400."
        )
    )]
    #[serde(default, deserialize_with = "deserialize_optional_scalar")]
    pub(crate) seed: Option<u64>,
}

/// The `favorite`, `listened`, rating and `tag` filters on catalog list endpoints.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Default, Deserialize)]
pub(crate) struct PersonalFilterQuery {
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Optional: `true` keeps only entities the authenticated user has favorited, `false` only those they have not."
        )
    )]
    #[serde(default, deserialize_with = "deserialize_optional_scalar")]
    favorite: Option<bool>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Optional: `true` keeps only entities the authenticated user has listened to, `false` only the rest. The endpoint description says what counts as listened."
        )
    )]
    #[serde(default, deserialize_with = "deserialize_optional_scalar")]
    listened: Option<bool>,
    #[serde(flatten)]
    rating: ratings::RatingFilterQuery,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Optional: keeps only entities the authenticated user has tagged with this tag name. Names compare as tags store them, case-sensitively, so `Vinyl` doesn't find `vinyl`. A blank value is ignored, any other that isn't a valid tag name fails with 400, and a name the user has no tag of matches nothing."
        )
    )]
    tag: Option<String>,
}

impl PersonalFilterQuery {
    #[cfg(test)]
    pub(crate) fn from_bounds(min_rating: Option<i64>, max_rating: Option<i64>) -> Self {
        Self {
            rating: ratings::RatingFilterQuery::from_bounds(min_rating, max_rating),
            ..Self::default()
        }
    }

    pub(crate) fn parse(self) -> Result<crate::services::catalog::PersonalFilter, AppError> {
        Ok(crate::services::catalog::PersonalFilter {
            favorite: self.favorite,
            listened: self.listened,
            rating: self.rating.parse()?,
            tags: self
                .tag
                .into_iter()
                .filter(|name| !name.trim().is_empty())
                .collect(),
        })
    }
}

/// The `artist_id` filter of the track and release lists, with the credit roles and types it
/// matches.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
pub(crate) struct ArtistCreditQuery {
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Comma-separated public artist IDs: keeps the items credited to any of them, in the roles `credit_role` names. An ID that doesn't name an artist the caller can see fails with 404."
        )
    )]
    #[serde(default, deserialize_with = "deserialize_inc")]
    artist_id: Option<Vec<String>>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Which credits `artist_id` matches, ignoring case: `track` (credits on tracks), `release` (credits on releases) or `any`, the default. A track matches a release credit through a release holding it, and a release a track credit through a track it holds. Needs `artist_id`."
        )
    )]
    credit_role: Option<String>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Leaves out the items `artist_id` matches in this role, read as `credit_role` reads it: tracks with `credit_role=track&exclude_credit_role=release` are the artist's appearances on releases not credited to them. Needs `artist_id`."
        )
    )]
    exclude_credit_role: Option<String>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Comma-separated credit types, ignoring case: `artist_id` matches only credits of these types, in whichever role `credit_role` and `exclude_credit_role` read. Types: `artist`, `vocalist`, `instrumentalist`, `composer`, `lyricist`, `arranger`, `writer`, `producer`, `conductor`, `engineer`, `mixer`, `remixer`. Needs `artist_id`."
        )
    )]
    #[serde(default, deserialize_with = "deserialize_inc")]
    credit_type: Option<Vec<String>>,
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Comma-separated credit types, ignoring case, whose credits `artist_id` doesn't match, in either role. An item the artist also holds another credit on still matches through it: a track credited to them as `artist` and `producer` stays under `exclude_credit_type=producer`. Needs `artist_id`."
        )
    )]
    #[serde(default, deserialize_with = "deserialize_inc")]
    exclude_credit_type: Option<Vec<String>>,
}

impl ArtistCreditQuery {
    #[cfg(test)]
    pub(crate) fn new(artist_ids: &[&str], role: Option<&str>, excluding: Option<&str>) -> Self {
        Self {
            artist_id: (!artist_ids.is_empty())
                .then(|| artist_ids.iter().map(|id| (*id).to_string()).collect()),
            credit_role: role.map(str::to_string),
            exclude_credit_role: excluding.map(str::to_string),
            credit_type: None,
            exclude_credit_type: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn with_types(mut self, types: Option<&str>, excluding: Option<&str>) -> Self {
        self.credit_type = types.map(|types| vec![types.to_string()]);
        self.exclude_credit_type = excluding.map(|types| vec![types.to_string()]);
        self
    }

    /// The credit filter, its artists resolved for `viewer`, or `None` without `artist_id`. An
    /// ID naming no artist the viewer sees is not found, as a missing one is.
    pub(crate) fn resolve(
        self,
        db: &agdb::DbAny,
        viewer: &crate::services::catalog::Viewer,
    ) -> Result<Option<crate::services::catalog::ArtistCredit>, AppError> {
        use crate::services::catalog::{
            ArtistCredit,
            CreditRole,
            CreditTypeFilter,
            artists::Artists,
        };

        let role = |name: &str, raw: Option<String>| {
            raw.map(|raw| match raw.trim() {
                "" => Err(AppError::bad_request(format!("{name} cannot be empty"))),
                raw => Ok(CreditRole::parse(&raw.to_ascii_lowercase())?),
            })
            .transpose()
        };
        let types = |name: &str, raw: Option<Vec<String>>| {
            raw.map(|raw| {
                let types = parse_id_list(Some(raw))
                    .iter()
                    .map(|raw| {
                        lyra_db::CreditType::parse(&raw.to_ascii_lowercase())
                            .map_err(|error| AppError::bad_request(error.to_string()))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                if types.is_empty() {
                    return Err(AppError::bad_request(format!("{name} cannot be empty")));
                }
                Ok(types)
            })
            .transpose()
        };
        let credit_role = role("credit_role", self.credit_role)?;
        let excluding = role("exclude_credit_role", self.exclude_credit_role)?;
        let credit_types = types("credit_type", self.credit_type)?;
        let exclude_credit_types = types("exclude_credit_type", self.exclude_credit_type)?;
        let Some(artist_id) = self.artist_id else {
            if credit_role.is_some()
                || excluding.is_some()
                || credit_types.is_some()
                || exclude_credit_types.is_some()
            {
                return Err(AppError::bad_request(
                    "credit_role, exclude_credit_role, credit_type and exclude_credit_type need \
                     artist_id",
                ));
            }
            return Ok(None);
        };
        let ids = parse_id_list(Some(artist_id));
        if ids.is_empty() {
            return Err(AppError::bad_request("artist_id cannot be empty"));
        }
        let artists = visible_db_ids::<Artists>(db, viewer, &ids, "Artist")?;
        Ok(Some(ArtistCredit {
            artists,
            role: credit_role.unwrap_or(CreditRole::Any),
            excluding,
            credit_types: CreditTypeFilter {
                only: credit_types,
                excluding: exclude_credit_types.unwrap_or_default(),
            },
        }))
    }
}

/// The most entries the `ids` filter takes, so that one default page holds every match.
const IDS_FILTER_CAP: usize = DEFAULT_PAGE_LIMIT as usize;

/// The `ids` filter of the catalog list endpoints.
#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
pub(crate) struct IdsQuery {
    #[cfg_attr(
        feature = "docgen",
        schemars(
            description = "Comma-separated public IDs, at most 100: keeps only the items they name, alongside the other filters. A repeated ID is kept once but counts toward the cap each time. An ID that doesn't name an item of this list the caller can see is left out rather than failing. A blank value or more than 100 IDs fails with 400."
        )
    )]
    #[serde(default, deserialize_with = "deserialize_inc")]
    ids: Option<Vec<String>>,
}

impl IdsQuery {
    #[cfg(test)]
    pub(crate) fn new(ids: &str) -> Self {
        Self {
            ids: Some(vec![ids.to_string()]),
        }
    }

    /// The nodes the submitted IDs name, or `None` without `ids`. IDs naming no node are left
    /// out; the catalog filter leaves out those of another kind or hidden from the viewer.
    pub(crate) fn resolve(
        self,
        db: &impl lyra_db::DbAccess,
    ) -> Result<Option<Vec<DbId>>, AppError> {
        let Some(values) = self.ids else {
            return Ok(None);
        };
        let mut submitted = values
            .iter()
            .flat_map(|value| value.split(','))
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .collect::<Vec<_>>();
        if submitted.is_empty() {
            return Err(AppError::bad_request("ids cannot be empty"));
        }
        if submitted.len() > IDS_FILTER_CAP {
            return Err(AppError::bad_request(format!(
                "ids cap exceeded: {} > {IDS_FILTER_CAP}",
                submitted.len()
            )));
        }
        submitted.sort_unstable();
        submitted.dedup();
        Ok(Some(
            lyra_db::lookup::find_node_ids_by_ids(db, &submitted)?
                .into_values()
                .collect(),
        ))
    }
}

/// The entities of catalog `C` that the public `ids` name, in order. An ID naming nothing the
/// viewer sees is not found as a `kind`, as a missing one is.
pub(crate) fn visible_db_ids<C: crate::services::catalog::pipeline::Catalog>(
    db: &agdb::DbAny,
    viewer: &crate::services::catalog::Viewer,
    ids: &[String],
    kind: &str,
) -> Result<Vec<DbId>, AppError> {
    let mut found = Vec::with_capacity(ids.len());
    for id in ids {
        found.push(lyra_db::lookup::find_node_id_by_id(db, id)?);
    }
    let visible = crate::services::catalog::lookups::visible::<C>(
        db,
        viewer,
        &found.iter().flatten().copied().collect::<Vec<_>>(),
    )?;
    ids.iter()
        .zip(found)
        .map(|(id, db_id)| {
            db_id
                .filter(|db_id| visible.contains(db_id))
                .ok_or_else(|| AppError::not_found(format!("{kind} not found: {id}")))
        })
        .collect()
}

/// The IDs of a comma-separated query parameter, trimmed, blank ones left out, each once.
pub(crate) fn parse_id_list(values: Option<Vec<String>>) -> Vec<String> {
    let mut ids = Vec::new();
    for value in values.into_iter().flatten() {
        for id in value.split(',').map(str::trim) {
            if !id.is_empty() && !ids.iter().any(|seen| seen == id) {
                ids.push(id.to_string());
            }
        }
    }
    ids
}

/// Operations that change credentials or server-wide behavior require an
/// interactive session; an API key alone must not be able to perform them.
pub(super) async fn forbid_api_key_credential(
    headers: &HeaderMap,
) -> Result<ResolvedAuth, AppError> {
    let auth = require_auth(bearer_credential(headers)).await?;
    match auth.credential {
        AuthCredential::ApiKey { .. } => Err(AppError::forbidden(
            "this operation cannot be performed with an api key credential",
        )),
        AuthCredential::Session { .. } | AuthCredential::Default => Ok(auth),
    }
}

/// Distinguishes an absent JSON field from an explicit `null` in a PATCH body.
///
/// The field must also carry `#[serde(default)]`: this runs only when the key
/// is present, so absence falls through to `Default` (`None`) while a present
/// `null` yields `Some(None)`. Without it, serde collapses both to `None` and
/// the clear is unreachable from the wire.
pub(crate) fn double_option<'de, T, D>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: Deserializer<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

/// A number or boolean given as itself or, as query strings and flattened fields give it, as a
/// string. A blank string is no value.
pub(crate) fn deserialize_optional_scalar<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de> + std::str::FromStr,
    T::Err: std::fmt::Display,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Value<T> {
        Scalar(T),
        String(String),
    }

    let Some(value) = Option::<Value<T>>::deserialize(deserializer)? else {
        return Ok(None);
    };
    match value {
        Value::Scalar(value) => Ok(Some(value)),
        Value::String(value) => {
            let trimmed = value.trim();
            if trimmed.is_empty() {
                return Ok(None);
            }
            trimmed.parse::<T>().map(Some).map_err(de::Error::custom)
        }
    }
}

pub(crate) fn deserialize_optional_usize<'de, D>(deserializer: D) -> Result<Option<usize>, D::Error>
where
    D: Deserializer<'de>,
{
    deserialize_optional_scalar::<D, u64>(deserializer)?
        .map(usize::try_from)
        .transpose()
        .map_err(|_| de::Error::custom("number is too large"))
}

/// A route's `inc` value and the values whose data it hangs off, any of which the request must
/// include with it; none when it stands alone.
pub(crate) type IncValue = (&'static str, &'static [&'static str]);

/// The values of `inc`, lowercased and deduplicated, each among `values` and with a value it
/// requires beside it.
pub(crate) fn parse_inc_values(
    inc: Option<Vec<String>>,
    values: &[IncValue],
) -> Result<Vec<String>, AppError> {
    debug_assert!(
        values.iter().all(|(_, parents)| {
            parents
                .iter()
                .all(|parent| values.iter().any(|(name, _)| name == parent))
        }),
        "inc requirements name unsupported values"
    );
    let Some(inc) = inc else {
        return Ok(Vec::new());
    };

    let mut result: Vec<String> = Vec::new();
    let mut unknown = Vec::new();
    for value in inc {
        for entry in value.split(',') {
            let entry = entry.trim();
            if entry.is_empty() {
                continue;
            }
            let lowered = entry.to_ascii_lowercase();
            if values.iter().any(|(name, _)| *name == lowered) {
                if !result.contains(&lowered) {
                    result.push(lowered);
                }
            } else {
                unknown.push(entry.to_string());
            }
        }
    }

    if !unknown.is_empty() {
        let supported = values.iter().map(|(name, _)| *name).collect::<Vec<_>>();
        return Err(AppError::bad_request(format!(
            "Unsupported inc value(s): {}. Supported values: {}",
            unknown.join(", "),
            supported.join(", ")
        )));
    }

    for (name, parents) in values {
        if !parents.is_empty()
            && result.iter().any(|value| value == name)
            && !parents
                .iter()
                .any(|parent| result.iter().any(|value| value == parent))
        {
            return Err(AppError::bad_request(format!(
                "{name} requires {}",
                parents.join(" or ")
            )));
        }
    }

    Ok(result)
}

pub(crate) fn deserialize_inc<'de, D>(deserializer: D) -> Result<Option<Vec<String>>, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum IncValue {
        Single(String),
        Multiple(Vec<String>),
    }

    let value = Option::<IncValue>::deserialize(deserializer)?;
    Ok(value.map(|value| match value {
        IncValue::Single(entry) => vec![entry],
        IncValue::Multiple(entries) => entries,
    }))
}

pub(crate) fn parse_text_query(query: Option<String>) -> Option<String> {
    query.and_then(|value| {
        let value = value.trim();
        if value.is_empty() {
            None
        } else {
            Some(value.to_string())
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_text_query_trims_and_ignores_empty_values() {
        assert_eq!(
            parse_text_query(Some("  blue  ".to_string())),
            Some("blue".to_string())
        );
        assert!(parse_text_query(Some("   ".to_string())).is_none());
        assert!(parse_text_query(None).is_none());
    }

    fn ids_status(db: &agdb::DbAny, ids: &str) -> axum::http::StatusCode {
        match IdsQuery::new(ids).resolve(db) {
            Ok(_) => axum::http::StatusCode::OK,
            Err(err) => axum::response::IntoResponse::into_response(err).status(),
        }
    }

    #[test]
    fn ids_query_resolves_each_named_node_once_and_leaves_out_unknown_ids() -> anyhow::Result<()> {
        let mut db = lyra_db::test_db::new_test_db()?;
        let first = lyra_db::fixtures::insert_track(&mut db, "First")?;
        let second = lyra_db::fixtures::insert_track(&mut db, "Second")?;
        let public_id = |db_id| {
            lyra_db::lookup::find_id_by_db_id(&db, db_id)?
                .ok_or_else(|| anyhow::anyhow!("public id missing"))
        };
        let (first_id, second_id) = (public_id(first)?, public_id(second)?);

        let mut resolved = IdsQuery::new(&format!(
            " {first_id},{second_id}, ,{first_id},{},not a public id",
            lyra_db::nanoid()
        ))
        .resolve(&db)
        .map_err(|err| anyhow::anyhow!("{err:?}"))?
        .ok_or_else(|| anyhow::anyhow!("ids resolved to no filter"))?;
        resolved.sort();
        let mut expected = vec![first, second];
        expected.sort();
        assert_eq!(resolved, expected);

        let none = IdsQuery::new(&lyra_db::nanoid())
            .resolve(&db)
            .map_err(|err| anyhow::anyhow!("{err:?}"))?;
        assert_eq!(none, Some(Vec::new()));
        assert_eq!(
            IdsQuery::default()
                .resolve(&db)
                .map_err(|err| anyhow::anyhow!("{err:?}"))?,
            None
        );
        Ok(())
    }

    #[test]
    fn ids_query_rejects_a_blank_value() -> anyhow::Result<()> {
        let db = lyra_db::test_db::new_test_db()?;
        for ids in ["", " ", ",", " , ,"] {
            assert_eq!(
                ids_status(&db, ids),
                axum::http::StatusCode::BAD_REQUEST,
                "{ids:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn ids_query_caps_submitted_ids_before_duplicates_collapse() -> anyhow::Result<()> {
        let db = lyra_db::test_db::new_test_db()?;
        let id = lyra_db::nanoid();
        let submitted = |count: usize| vec![id.as_str(); count].join(",");
        assert_eq!(
            ids_status(&db, &submitted(IDS_FILTER_CAP)),
            axum::http::StatusCode::OK
        );
        assert_eq!(
            ids_status(&db, &submitted(IDS_FILTER_CAP + 1)),
            axum::http::StatusCode::BAD_REQUEST
        );
        Ok(())
    }

    #[test]
    fn ids_query_reads_a_present_blank_value_as_given() {
        let uri: axum::http::Uri = "/?ids=".parse().expect("valid uri");
        let query = axum::extract::Query::<IdsQuery>::try_from_uri(&uri)
            .expect("query parses")
            .0;
        assert_eq!(query, IdsQuery::new(""));
    }

    const VALUES: &[IncValue] = &[("a", &[]), ("b", &[]), ("c", &["a"]), ("d", &["a", "b"])];

    fn inc_error(inc: &str) -> String {
        match parse_inc_values(Some(vec![inc.to_string()]), VALUES) {
            Ok(values) => panic!("{inc} parsed as {values:?}"),
            Err(err) => format!("{err:?}"),
        }
    }

    #[test]
    fn parse_inc_values_accepts_a_value_with_any_value_it_requires() -> anyhow::Result<()> {
        for (inc, expected) in [
            ("A,c", vec!["a", "c"]),
            ("c,a", vec!["c", "a"]),
            ("b,d", vec!["b", "d"]),
            ("d,a,d", vec!["d", "a"]),
        ] {
            let values = parse_inc_values(Some(vec![inc.to_string()]), VALUES)
                .map_err(|err| anyhow::anyhow!("{err:?}"))?;
            assert_eq!(values, expected, "{inc}");
        }
        Ok(())
    }

    #[test]
    fn parse_inc_values_names_what_a_value_requires() {
        let one = inc_error("b,c");
        assert!(one.contains("c requires a"), "{one}");
        let several = inc_error("d");
        assert!(several.contains("d requires a or b"), "{several}");
        let unknown = inc_error("a,e");
        assert!(
            unknown.contains("Unsupported inc value(s): e. Supported values: a, b, c, d"),
            "{unknown}"
        );
    }

    #[test]
    #[cfg(debug_assertions)]
    #[should_panic(expected = "inc requirements name unsupported values")]
    fn parse_inc_values_checks_requirements_against_supported_values() {
        let _ = parse_inc_values(None, &[("a", &["b"])]);
    }
}
