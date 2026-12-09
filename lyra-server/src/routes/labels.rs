// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_db::DbAccess;

#[cfg(feature = "docgen")]
use aide::transform::TransformOperation;
use axum::{
    Json,
    extract::Path,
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
        deserialize_inc,
        parse_inc_values,
    },
    services::STATE,
    services::{
        auth::require_authenticated,
        catalog::{
            Viewer,
            lookups,
            releases::Releases,
        },
    },
};
use lyra_db::labels;

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct LabelResponse {
    id: String,
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    releases: Option<Vec<LabelReleaseSummary>>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Serialize)]
struct LabelReleaseSummary {
    id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    catalog_number: Option<String>,
}

#[cfg_attr(feature = "docgen", derive(schemars::JsonSchema))]
#[derive(Deserialize)]
struct LabelQuery {
    #[cfg_attr(
        feature = "docgen",
        schemars(description = "Comma-separated values: releases.")
    )]
    #[serde(default, deserialize_with = "deserialize_inc")]
    inc: Option<Vec<String>>,
}

struct LabelInc {
    releases: bool,
}

fn parse_label_inc(inc: Option<Vec<String>>) -> Result<LabelInc, AppError> {
    let values = parse_inc_values(inc, &[("releases", &[])])?;
    let mut result = LabelInc { releases: false };
    for value in values {
        if value == "releases" {
            result.releases = true;
        }
    }
    Ok(result)
}

async fn list_labels(headers: HeaderMap) -> Result<Json<Vec<LabelResponse>>, AppError> {
    let principal = require_authenticated(bearer_credential(&headers)).await?;
    let labels = STATE.db.read(|db| -> Result<_, AppError> {
        let viewer = Viewer::user(db, principal)?;
        visible_labels(db, &viewer)
    })?;
    Ok(Json(labels))
}

/// The labels on a release the viewer sees.
fn visible_labels(db: &impl DbAccess, viewer: &Viewer) -> Result<Vec<LabelResponse>, AppError> {
    let labels = labels::get_all(db)?;
    let label_ids = labels
        .iter()
        .filter_map(|label| label.db_id.clone().map(agdb::DbId::from))
        .collect::<Vec<_>>();
    let releases_by_label = labels::get_releases_many(db, &label_ids)?;
    let all_releases = releases_by_label
        .values()
        .flatten()
        .copied()
        .collect::<Vec<_>>();
    let visible = lookups::visible::<Releases>(db, viewer, &all_releases)?;
    Ok(labels
        .into_iter()
        .filter(|label| {
            label
                .db_id
                .clone()
                .map(agdb::DbId::from)
                .and_then(|label_db_id| releases_by_label.get(&label_db_id))
                .is_some_and(|releases| releases.iter().any(|release| visible.contains(release)))
        })
        .map(|label| LabelResponse {
            id: label.id,
            name: label.name,
            releases: None,
        })
        .collect())
}

async fn get_label(
    headers: HeaderMap,
    Path(id): Path<String>,
    axum::extract::Query(query): axum::extract::Query<LabelQuery>,
) -> Result<Json<LabelResponse>, AppError> {
    let principal = require_authenticated(bearer_credential(&headers)).await?;
    let inc = parse_label_inc(query.inc)?;

    let response = STATE.db.read(|db| -> Result<_, AppError> {
        let viewer = Viewer::user(db, principal)?;
        let label_db_id = lyra_db::lookup::find_node_id_by_id(db, &id)?
            .ok_or_else(|| AppError::not_found(format!("not found: {id}")))?;
        let label = labels::get_by_id(db, label_db_id)?
            .ok_or_else(|| AppError::not_found(format!("Label not found: {id}")))?;
        let accessible_pairs = lookups::visible_label_releases(db, &viewer, label_db_id)?;
        if accessible_pairs.is_empty() {
            return Err(AppError::not_found(format!("Label not found: {id}")));
        }

        let releases = if inc.releases {
            let release_db_ids: Vec<_> = accessible_pairs.iter().map(|(id, _)| *id).collect();
            let release_ids_by_id = lyra_db::lookup::find_ids_by_db_ids(db, &release_db_ids)?;
            let summaries: Vec<LabelReleaseSummary> = accessible_pairs
                .into_iter()
                .filter_map(|(release_db_id, catalog_number)| {
                    release_ids_by_id
                        .get(&release_db_id)
                        .cloned()
                        .map(|id| LabelReleaseSummary { id, catalog_number })
                })
                .collect();
            Some(summaries)
        } else {
            None
        };
        Ok(LabelResponse {
            id: label.id,
            name: label.name,
            releases,
        })
    })?;
    Ok(Json(response))
}

#[cfg(feature = "docgen")]
fn list_labels_docs(op: TransformOperation) -> TransformOperation {
    op.summary("List labels")
        .description("Returns all record labels.")
}

#[cfg(feature = "docgen")]
fn get_label_docs(op: TransformOperation) -> TransformOperation {
    op.summary("Get label by ID").description(
        "Returns a single record label. Use `inc=releases` to include the releases linked to the label (with catalog numbers).",
    )
}

pub fn label_routes() -> Router {
    Router::new()
        .route("/", get(list_labels))
        .route("/{id}", get(get_label))
}

#[cfg(feature = "docgen")]
pub(crate) fn label_openapi_routes() -> aide::axum::ApiRouter {
    use aide::axum::routing::get_with;

    aide::axum::ApiRouter::new()
        .api_route("/", get_with(list_labels, list_labels_docs))
        .api_route("/{id}", get_with(get_label, get_label_docs))
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::*;
    use crate::services::{
        auth::Principal,
        testing::runtime_test_lock,
    };
    use lyra_db::{
        fixtures::{
            connect,
            insert_release,
        },
        nanoid,
        test_db::insert_library,
    };

    #[tokio::test]
    async fn visible_labels_keep_labels_on_a_release_the_viewer_sees() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        crate::plugins::testing::init_library_test_state(std::path::PathBuf::from(".")).await?;
        let names = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let shown = insert_library(db, "Shown Labels", "/tmp/lyra-shown-labels")?;
                let hidden = insert_library(db, "Hidden Labels", "/tmp/lyra-hidden-labels")?;
                for (library, title, label_names) in [
                    (shown, "Shown Release", &["Both Label", "Shown Label"][..]),
                    (
                        hidden,
                        "Hidden Release",
                        &["Both Label", "Hidden Label"][..],
                    ),
                ] {
                    let release = insert_release(db, title)?;
                    connect(db, library, release)?;
                    let inputs = label_names
                        .iter()
                        .map(|name| labels::LabelInput {
                            name: (*name).to_string(),
                            catalog_number: None,
                            external_id: None,
                        })
                        .collect::<Vec<_>>();
                    labels::sync_release_labels(db, release, &inputs)?;
                }
                let user = lyra_db::test_db::insert_user(db, &nanoid())?;
                let shown_id = lyra_db::libraries::get_by_id(db, shown)?
                    .ok_or_else(|| anyhow::anyhow!("library missing"))?
                    .id;
                let principal =
                    Principal::for_user(db, user, Vec::new(), HashSet::from([shown_id]));
                let viewer = Viewer::user(db, principal)?;

                let mut names = visible_labels(db, &viewer)
                    .map_err(|err| anyhow::anyhow!("{err:?}"))?
                    .into_iter()
                    .map(|label| label.name)
                    .collect::<Vec<_>>();
                names.sort();
                Ok(names)
            })
            .await?;
        assert_eq!(names, ["Both Label", "Shown Label"]);
        Ok(())
    }
}
