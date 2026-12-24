// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_db::{
    DbAccessMut,
    OutsideCatalogMut,
};

use std::{
    collections::{
        BTreeMap,
        BTreeSet,
        HashMap,
    },
    path::Path,
    sync::{
        LazyLock,
        atomic::Ordering,
    },
    time::{
        Duration,
        SystemTime,
        UNIX_EPOCH,
    },
};

use harmony_core::{
    plugin::{
        PLUGIN_CONFIG_FILENAME,
        PluginManifest,
    },
    scopes::{
        EffectiveScopes,
        ScopedPlugin,
    },
};
use harmony_repository::{
    FetchError,
    InstallError,
    InstalledBy,
    ListedPlugin,
    PluginCandidate,
    PluginSource,
    RateLimited,
    RejectedPlugin,
    RepoSpec,
    RepositoryListing,
    ResolveError,
    ResolvedRepository,
    SourceRecord,
    UnpackBudget,
    list_plugins,
    manifest::SOURCE_RECORD_FILENAME,
    promote_together,
    resolve_listed,
    stage_candidate,
    uninstall_plugin,
};
use lyra_db::nanoid;
use semver::Version;
use tokio::sync::{
    Mutex,
    MutexGuard,
};

use crate::plugins::scopes::{
    PluginEffect,
    Risk,
    RiskAssessment,
    ScopeDetail,
    ScopeGain,
    effects_of,
    scope_gains,
};
use crate::services::STATE;
use crate::services::boot::BuildInfo;

mod auto_update;
mod installed;
mod status;

pub(crate) use auto_update::run_update_checks;
#[cfg(test)]
pub(crate) use installed::tests as installed_tests;
pub(crate) use installed::{
    InstallSource,
    Installation,
    LoadState,
    installations,
};
use lyra_db::plugin_repositories as repo_db;
use status::{
    Candidate,
    Offered,
    Reach,
    Unoffered,
    approved_risk,
    holds,
    listed_offer,
    refused_for_server,
    stored_dependencies,
    stored_error,
    stored_offer,
    stored_scope_grants,
    stored_scope_reasons,
};
pub(crate) use status::{
    Hold,
    InstalledStatus,
    OfferedRelease,
    Requirement,
    UpdateStatus,
    gained_hosts,
    installed_manifests,
    installed_statuses,
};

const DEFAULT_ORIGIN: &str = "https://git.lyra.pub/lyra/lyra?forge=gitlab";

/// Whether `origin` at `git_ref` is the official repository's default
/// branch. An explicit ref, even the default branch's name, is not: nothing
/// stores that name. An origin that doesn't parse is not either.
fn is_official_origin(origin: &str, git_ref: Option<&str>) -> bool {
    let (Ok(spec), Ok(official)) = (
        RepoSpec::parse(origin, git_ref),
        RepoSpec::parse(DEFAULT_ORIGIN, None),
    ) else {
        return false;
    };
    spec.explicit_ref.is_none() && spec.is_same_source(&official)
}

/// Whether an installed plugin's own code came from the official
/// repository's default branch and is held in that repository.
pub(crate) fn is_official_install(record: &SourceRecord) -> bool {
    record.via_repository.is_none() && is_official_origin(&record.origin, record.git_ref.as_deref())
}

/// The client for one repository operation, identified as `build`.
fn http_client(build: &BuildInfo) -> Result<reqwest::Client, PluginRepoError> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    reqwest::Client::builder()
        .timeout(Duration::from_secs(120))
        .user_agent(build.user_agent())
        .build()
        .map_err(|error| PluginRepoError::Internal(error.into()))
}

/// The running server's build, for operations reached through the API.
fn server_build() -> BuildInfo {
    STATE.boot.get().build.clone()
}

/// Installs and uninstalls mutate `plugins_dir`; serialize them so staged
/// trees and runtime reloads never interleave. Every mutating path holds
/// the guard from its first filesystem write through the end of
/// `reload_runtime`, and takes it exactly once: the tokio mutex is not
/// reentrant, so helpers that write to disk expect the caller to hold it.
/// Repository resolution (network) always happens before the guard.
static MUTATION_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

/// Held by every install and update check, manual or automatic, from its
/// listing through its installs, so none decides from plugins another is
/// replacing and two checks never overlap. Taken before `MUTATION_LOCK`.
static CHECK_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

/// Subscribes the official repository once per database, on its default
/// branch.
pub(crate) fn seed_default(db: &mut impl DbAccessMut) -> anyhow::Result<()> {
    let manifest = harmony_repository::RepositoryManifest::parse(
        include_str!("../../../../repository.json"),
        None,
    )?;
    repo_db::seed_default(
        db,
        &repo_db::PluginRepository {
            db_id: None,
            id: nanoid(),
            origin: DEFAULT_ORIGIN.to_string(),
            name: manifest.name,
            description: manifest.description,
            git_ref: None,
            resolved_ref: None,
            commit: None,
            refreshed_at_ms: None,
        },
    )
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum PluginRepoError {
    #[error("{0}")]
    BadRequest(String),
    #[error("{0}")]
    NotFound(String),
    /// Approving the releases leaves a plugin at this risk, which is more than the approver may
    /// approve.
    #[error(
        "approving these releases leaves a plugin at {0} risk, more than the approver may approve"
    )]
    BeyondApproval(Risk),
    #[error("{0}")]
    Conflict(String),
    #[error("{0}")]
    BadGateway(String),
    #[error("{message}")]
    Unavailable {
        message: String,
        retry_after: Option<Duration>,
    },
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

impl From<agdb::DbError> for PluginRepoError {
    fn from(error: agdb::DbError) -> Self {
        Self::Internal(error.into())
    }
}

fn map_resolve_error(error: ResolveError) -> PluginRepoError {
    match &error {
        ResolveError::Fetch(FetchError::Network { .. } | FetchError::Status { .. }) => {
            tracing::warn!(error = %error, "plugin repository download failed");
            PluginRepoError::BadGateway(
                "The plugin repository could not be downloaded. Try again shortly.".into(),
            )
        }
        ResolveError::Fetch(FetchError::RateLimited(RateLimited { retry_after, .. })) => {
            tracing::warn!(error = %error, "plugin repository host rate limited the request");
            let wait = match retry_after.map(|wait| wait.as_secs()) {
                Some(seconds) if seconds > 1 => format!("Try again in {seconds} seconds."),
                Some(_) => "Try again in a moment.".to_string(),
                None => "Try again later.".to_string(),
            };
            PluginRepoError::Unavailable {
                message: format!("The plugin repository's host is rate limiting requests. {wait}"),
                retry_after: *retry_after,
            }
        }
        ResolveError::Io(_) | ResolveError::Fetch(FetchError::Io(_)) => {
            PluginRepoError::Internal(anyhow::Error::new(error))
        }
        ResolveError::Fetch(
            FetchError::InvalidArchive { .. }
            | FetchError::DirectoryMissing { .. }
            | FetchError::UnsafeArchiveEntry { .. },
        ) => {
            tracing::warn!(error = %error, "invalid plugin repository archive");
            PluginRepoError::BadRequest(
                "The plugin repository contains an invalid or unsupported archive.".into(),
            )
        }
        ResolveError::Fetch(FetchError::ArchiveTooLarge { .. }) => PluginRepoError::BadRequest(
            "The plugin repository archive exceeds the download size limit.".into(),
        ),
        ResolveError::Fetch(
            FetchError::UnpackedBytesExceeded { .. } | FetchError::UnpackedEntriesExceeded { .. },
        ) => PluginRepoError::BadRequest(
            "The plugin repository archives exceed the unpacked size limit.".into(),
        ),
        ResolveError::Fetch(FetchError::FileTooLarge { .. }) => PluginRepoError::BadRequest(
            "A plugin repository manifest exceeds the download size limit.".into(),
        ),
        ResolveError::Fetch(FetchError::RefNotFound { .. }) => PluginRepoError::BadRequest(
            "The plugin repository or requested branch could not be found.".into(),
        ),
        ResolveError::Manifest(_)
        | ResolveError::AmbiguousRoot { .. }
        | ResolveError::NotAPluginRepository { .. }
        | ResolveError::PathEntryMissing { .. }
        | ResolveError::NestedRepository { .. }
        | ResolveError::Plugin { .. } => PluginRepoError::BadRequest(error.to_string()),
    }
}

fn map_install_error(error: InstallError) -> PluginRepoError {
    match &error {
        InstallError::InvalidId { .. } => PluginRepoError::BadRequest(error.to_string()),
        InstallError::NotInstalled { .. } => PluginRepoError::NotFound(error.to_string()),
        InstallError::NotManaged { .. }
        | InstallError::OriginMismatch { .. }
        | InstallError::CaseCollision { .. }
        | InstallError::ManifestChanged { .. }
        | InstallError::PreviousOnly { .. } => PluginRepoError::Conflict(error.to_string()),
        InstallError::Io { .. } => PluginRepoError::Internal(anyhow::Error::new(error)),
    }
}

fn ensure_plugin_path_id(plugin_id: &str) -> Result<(), PluginRepoError> {
    let valid = !plugin_id.is_empty()
        && plugin_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
    if !valid {
        return Err(PluginRepoError::BadRequest(format!(
            "invalid plugin id: {plugin_id}"
        )));
    }
    Ok(())
}

/// Where a catalogue plugin stands relative to the plugins directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CatalogStatus {
    /// Not installed.
    Available,
    /// Installed from a repository; compared against the offered release.
    Installed(UpdateStatus),
    /// Installed without a source record, so repository tooling leaves it alone.
    Local,
}

#[derive(Debug, Clone)]
pub(crate) struct PluginPreview {
    pub(crate) id: String,
    pub(crate) name: String,
    /// The release an install would choose.
    pub(crate) version: String,
    pub(crate) description: String,
    pub(crate) scopes: Vec<String>,
    /// What installing the release would let plugins do; `None` without a
    /// release.
    pub(crate) access: Option<PluginAccess>,
    /// The release an install would choose, as an install names it.
    pub(crate) release: Option<ShownRelease>,
    pub(crate) status: CatalogStatus,
    /// Origin of the plugin when a multi-plugin index points at another
    /// repository; `None` when it lives in the resolved repository itself.
    pub(crate) source_origin: Option<String>,
    /// Whether its own code comes from the official repository's default
    /// branch and is held in that repository.
    pub(crate) official: bool,
    /// Why the plugin has no installable release, such as all of them
    /// requiring another server version. The other fields are then empty.
    pub(crate) error: Option<String>,
}

/// What a plugin can do once installed, through its own scopes and its
/// dependencies'.
#[derive(Debug, Clone)]
pub(crate) struct PluginAccess {
    /// Each scope it reaches, with the plugins that declare it.
    pub(crate) scopes: BTreeMap<String, BTreeSet<String>>,
    pub(crate) effects: Vec<PluginEffect>,
    pub(crate) risk: RiskAssessment,
    /// Dependencies, direct or not, that are neither installed nor in the
    /// repository, so what they can do is unknown.
    pub(crate) unresolved: BTreeSet<String>,
    /// Installed plugins depending on it, with what installing it would
    /// let each newly reach.
    pub(crate) widens: BTreeMap<String, ScopeGain>,
}

/// What `plugin`, at a release, could do installed among `installed`. A
/// dependency is counted both as installed and at the release its
/// repository `offered`, since installing several plugins together may
/// replace the installed one.
fn plugin_access(
    plugin: &Reach<'_>,
    installed: &[Reach<'_>],
    offered: &[Reach<'_>],
) -> PluginAccess {
    let versions = |id: &str| -> Vec<&Reach<'_>> {
        installed
            .iter()
            .chain(offered)
            .filter(|candidate| candidate.id() == id)
            .collect()
    };
    let effective = EffectiveScopes::of_any(&crate::plugins::plugin_host(), plugin, versions);
    let effects = effects_of(
        effective
            .scopes
            .iter()
            .map(|(scope, via)| (scope.as_str(), via)),
        |id, scope| {
            if id == plugin.id() {
                return plugin.scope_detail(scope);
            }
            // Either version of a dependency may be the one that runs, so
            // only text they agree on describes it, and the hosts of both
            // are within its reach.
            let versions = versions(id);
            let mut reasons = versions.iter().map(|version| version.scope_reason(scope));
            let author_reason = reasons.next().flatten().and_then(|reason| {
                reasons
                    .all(|other| other.as_ref() == Some(&reason))
                    .then_some(reason)
            });
            let hosts = versions
                .iter()
                .filter(|version| version.scopes().iter().any(|declared| declared == scope))
                .map(|version| version.scope_hosts(scope))
                .collect::<Option<Vec<_>>>()
                .map(|hosts| {
                    hosts
                        .into_iter()
                        .flatten()
                        .collect::<BTreeSet<_>>()
                        .into_iter()
                        .collect()
                });
            ScopeDetail {
                author_reason,
                hosts,
            }
        },
    );
    let mut widens = scope_gains(installed, installed, plugin, Reach::scope_detail);
    widens.remove(plugin.id());
    PluginAccess {
        risk: RiskAssessment::of(effects.iter().map(|effect| &effect.effect)),
        effects,
        scopes: effective.scopes,
        unresolved: effective.unresolved,
        widens,
    }
}

#[derive(Debug, Clone)]
pub(crate) struct RepositoryPreview {
    pub(crate) origin: String,
    /// The requested ref, when one was given.
    pub(crate) git_ref: Option<String>,
    pub(crate) resolved_ref: String,
    pub(crate) commit: Option<String>,
    /// From the `repository.json` index when present, else the repository
    /// name.
    pub(crate) name: String,
    pub(crate) description: String,
    pub(crate) plugins: Vec<PluginPreview>,
}

/// Lists a repository URL's plugins from their manifests, for previews.
async fn list(
    url: &str,
    git_ref: Option<&str>,
    build: &BuildInfo,
) -> Result<RepositoryListing, PluginRepoError> {
    let spec =
        RepoSpec::parse(url, git_ref).map_err(|e| PluginRepoError::BadRequest(e.to_string()))?;
    list_plugins(&http_client(build)?, &spec, &crate::plugins::plugin_host())
        .await
        .map_err(map_resolve_error)
}

/// Where the plugin installed in `installed_dir` stands against `offered`;
/// `refused` when this server refuses it for its requirement on the server,
/// which counts only when `offers_installed` says `offered` comes from the
/// source its record names.
fn catalog_status(
    installed_dir: &Path,
    refused: bool,
    offers_installed: impl FnOnce(&SourceRecord) -> bool,
    offered: &Offered,
) -> CatalogStatus {
    if !installed_dir.is_dir() {
        return CatalogStatus::Available;
    }
    let record = match SourceRecord::load(installed_dir) {
        Ok(None) => return CatalogStatus::Local,
        Ok(Some(record)) => record,
        // Managed, but the release is unknowable until it is reinstalled.
        Err(error) => {
            return CatalogStatus::Installed(UpdateStatus::Unknown {
                reason: format!("its source record cannot be read: {error}"),
            });
        }
    };
    let refused = refused && offers_installed(&record);
    CatalogStatus::Installed(UpdateStatus::compare(&record, refused, offered))
}

/// A subscribed repository with the releases it last offered.
#[derive(Debug, Clone)]
pub(crate) struct Subscription {
    pub(crate) repository: repo_db::PluginRepository,
    pub(crate) entries: Vec<repo_db::PluginRepositoryEntry>,
}

fn load_subscriptions(db: &impl lyra_db::DbAccess) -> anyhow::Result<Vec<Subscription>> {
    repo_db::list(db)?
        .into_iter()
        .map(|repository| {
            let db_id = repository
                .db_id
                .ok_or_else(|| anyhow::anyhow!("listed repository has no db_id"))?;
            Ok(Subscription {
                entries: repo_db::entries(db, db_id)?,
                repository,
            })
        })
        .collect()
}

pub(crate) async fn list_subscriptions() -> Result<Vec<Subscription>, PluginRepoError> {
    STATE
        .db
        .read(|db| load_subscriptions(db))
        .map_err(PluginRepoError::Internal)
}

/// What a listing stores on its subscription.
#[derive(Debug)]
struct StoredListing {
    /// From the `repository.json` index when present, else the repository
    /// name.
    name: String,
    description: String,
    resolved_ref: String,
    commit: Option<String>,
    entries: Vec<repo_db::PluginRepositoryEntry>,
}

impl StoredListing {
    fn of(listing: &RepositoryListing) -> Self {
        let index = listing.index.as_ref();
        Self {
            name: index.map_or_else(
                || listing.spec.repo_name.clone(),
                |index| index.name.clone(),
            ),
            description: index
                .map(|index| index.description.clone())
                .unwrap_or_default(),
            resolved_ref: listing.git_ref.clone(),
            commit: listing.commit.clone(),
            entries: listing_entries(listing),
        }
    }
}

/// The entries of every plugin a listing offers, those its index
/// references in other repositories included.
fn listing_entries(listing: &RepositoryListing) -> Vec<repo_db::PluginRepositoryEntry> {
    listing
        .plugins
        .iter()
        .map(|plugin| {
            let (offered, requires) = match listed_offer(plugin) {
                Ok(offered) => (Some(offered), None),
                Err(Unoffered::Incompatible { requires }) => (None, Some(requires)),
                Err(Unoffered::Unknown { .. }) => (None, None),
            };
            let manifest = plugin.offer.as_ref().ok().map(|offer| &offer.manifest);
            let source = &plugin.source;
            repo_db::PluginRepositoryEntry {
                db_id: None,
                plugin_id: plugin.id.clone(),
                subpath: source.subpath.clone(),
                source_origin: held_elsewhere(source).map(str::to_string),
                version: offered.as_ref().map(|offered| offered.version.to_string()),
                name: manifest.map(|manifest| manifest.name.clone()),
                description: manifest.map(|manifest| manifest.description.clone()),
                commit: offered.as_ref().map(|offered| offered.commit.clone()),
                manifest_digest: offered
                    .as_ref()
                    .map(|offered| offered.manifest_digest.clone()),
                dependencies: offered.as_ref().map(stored_dependencies),
                scope_reasons: offered.as_ref().map(stored_scope_reasons),
                scope_grants: offered.as_ref().map(stored_scope_grants),
                scopes: offered.map(|offered| offered.scopes),
                requires,
                error: plugin.offer.as_ref().err().map(ToString::to_string),
                position: None,
            }
        })
        .collect()
}

/// The repository holding a listed plugin, when the index that lists it
/// references it there rather than holding it itself.
fn held_elsewhere(source: &PluginSource) -> Option<&str> {
    source
        .via_repository
        .is_some()
        .then_some(source.origin.as_str())
}

/// The subscription plugins installed from `origin` at `git_ref` belong
/// to: the same source as [`RepoSpec::is_same_source`] sees it, so owner
/// and name compare case-insensitively, and the same ref.
fn find_subscription<'a>(
    subscriptions: &'a [Subscription],
    origin: &str,
    git_ref: Option<&str>,
) -> Option<&'a Subscription> {
    subscriptions.iter().find(|subscription| {
        let repository = &subscription.repository;
        repository.git_ref.as_deref() == git_ref && is_same_origin(&repository.origin, origin)
    })
}

/// Whether two origins are the same source, as [`RepoSpec::is_same_source`]
/// sees it; origins that don't parse must be equal.
fn is_same_origin(left: &str, right: &str) -> bool {
    match (RepoSpec::parse(left, None), RepoSpec::parse(right, None)) {
        (Ok(left), Ok(right)) => left.is_same_source(&right),
        _ => left == right,
    }
}

/// Stores a fresh listing on the matching subscription, so update status
/// reflects the forge without a separate refresh.
fn record_listed(
    db: &mut impl OutsideCatalogMut,
    origin: &str,
    git_ref: Option<&str>,
    listed: &StoredListing,
) -> Result<(), PluginRepoError> {
    let subscriptions = load_subscriptions(&*db)?;
    let Some(subscription) = find_subscription(&subscriptions, origin, git_ref) else {
        return Ok(());
    };
    store_listed(db, subscription.repository.clone(), listed)?;
    Ok(())
}

/// Stores a fresh listing on the subscription `repository`, by its id, as
/// refreshed now, and returns the subscription as stored; `None`, storing
/// nothing, when it was removed since it was read.
fn store_listed(
    db: &mut impl OutsideCatalogMut,
    mut repository: repo_db::PluginRepository,
    listed: &StoredListing,
) -> Result<Option<repo_db::PluginRepository>, PluginRepoError> {
    repository.name = listed.name.clone();
    repository.description = listed.description.clone();
    repository.resolved_ref = Some(listed.resolved_ref.clone());
    repository.commit = listed.commit.clone();
    repository.refreshed_at_ms = Some(now_ms());
    Ok(repo_db::update(db, &repository, &listed.entries)?.then_some(repository))
}

/// Rejects subscribing the repository `spec` names when a subscription of
/// the same repository, as [`RepoSpec::is_same_repo`] sees it, exists at
/// any ref.
fn ensure_not_subscribed(
    db: &impl lyra_db::DbAccess,
    spec: &RepoSpec,
) -> Result<(), PluginRepoError> {
    let subscribed = repo_db::list(db)?.into_iter().find(|repository| {
        RepoSpec::parse(&repository.origin, None).map_or_else(
            |_| repository.origin == spec.canonical_url(),
            |subscribed| subscribed.is_same_repo(spec),
        )
    });
    match subscribed {
        Some(repository) => Err(PluginRepoError::Conflict(format!(
            "repository already added: {}",
            repository.origin
        ))),
        None => Ok(()),
    }
}

/// The plugins `entries` describe, each with where it stands against
/// `plugins_dir`, whose plugins are `installed`, in the order of `entries`.
/// The entries are what the repository at `origin` and `git_ref` offers.
fn catalog_plugins(
    entries: &[repo_db::PluginRepositoryEntry],
    origin: &str,
    git_ref: Option<&str>,
    plugins_dir: &Path,
    installed: &[PluginManifest],
) -> Vec<PluginPreview> {
    let offers: Vec<_> = entries
        .iter()
        .map(|entry| (entry, stored_offer(entry)))
        .collect();
    let offered: Vec<Reach<'_>> = offers
        .iter()
        .filter_map(|(entry, offer)| Some(Reach::Release(&entry.plugin_id, offer.as_ref().ok()?)))
        .collect();
    let manifests = installed;
    let installed: Vec<Reach<'_>> = installed.iter().map(Reach::Installed).collect();
    let official_repository = is_official_origin(origin, git_ref);
    offers
        .iter()
        .map(|(entry, offer)| {
            let mut preview = PluginPreview {
                id: entry.plugin_id.clone(),
                name: String::new(),
                version: String::new(),
                description: String::new(),
                scopes: Vec::new(),
                access: None,
                release: None,
                status: catalog_status(
                    &plugins_dir.join(&entry.plugin_id),
                    refused_for_server(manifests, &entry.plugin_id),
                    |record| {
                        record.git_ref.as_deref() == git_ref
                            && is_same_origin(&record.origin, origin)
                            && lists_installed(&entry.subpath, &entry.source_origin, record)
                    },
                    offer,
                ),
                source_origin: entry.source_origin.clone(),
                official: official_repository && entry.source_origin.is_none(),
                error: None,
            };
            match offer {
                Ok(release) => {
                    preview.name = entry.name.clone().unwrap_or_default();
                    preview.version = release.version.to_string();
                    preview.description = entry.description.clone().unwrap_or_default();
                    preview.scopes = release.scopes.clone();
                    preview.release = Some(ShownRelease {
                        commit: release.commit.clone(),
                        manifest_digest: release.manifest_digest.clone(),
                    });
                    preview.access = Some(plugin_access(
                        &Reach::Release(&entry.plugin_id, release),
                        &installed,
                        &offered,
                    ));
                }
                Err(Unoffered::Unknown { reason }) => preview.error = Some(reason.clone()),
                Err(Unoffered::Incompatible { .. }) => preview.error = Some(stored_error(entry)),
            }
            preview
        })
        .collect()
}

fn build_preview(listing: &RepositoryListing, plugins_dir: &Path) -> RepositoryPreview {
    let listed = StoredListing::of(listing);
    let origin = listing.spec.canonical_url();
    let git_ref = listing.spec.explicit_ref.clone();
    RepositoryPreview {
        plugins: catalog_plugins(
            &listed.entries,
            &origin,
            git_ref.as_deref(),
            plugins_dir,
            &installed_manifests(plugins_dir),
        ),
        origin,
        git_ref,
        resolved_ref: listed.resolved_ref,
        commit: listed.commit,
        name: listed.name,
        description: listed.description,
    }
}

/// Previews a repository URL from its manifests, without touching disk or
/// database state.
pub(crate) async fn resolve_preview(
    url: &str,
    git_ref: Option<&str>,
) -> Result<RepositoryPreview, PluginRepoError> {
    let listing = list(url, git_ref, &server_build()).await?;
    Ok(tokio::task::block_in_place(|| {
        build_preview(&listing, &STATE.boot.get().plugins_dir)
    }))
}

#[derive(Debug, Clone)]
pub(crate) struct InstalledPlugin {
    pub(crate) id: String,
    pub(crate) version: String,
    pub(crate) commit: String,
    pub(crate) scopes: Vec<String>,
    /// The hosts it may send HTTP requests to.
    pub(crate) hosts: Vec<harmony_http::HostEntry>,
}

#[derive(Debug, Clone)]
pub(crate) struct FailedInstall {
    pub(crate) id: String,
    pub(crate) error: String,
}

#[derive(Debug, Clone)]
pub(crate) struct InstallReport {
    pub(crate) installed: Vec<InstalledPlugin>,
    /// Installed plugins whose reinstall would leave a plugin unable to
    /// load; nothing was downloaded for them.
    pub(crate) held: Vec<HeldPlugin>,
    pub(crate) failed: Vec<FailedInstall>,
}

/// A release as an admin was shown it: its commit and the digest of its
/// `plugin.json`, whose scopes they approve.
#[derive(Debug, Clone)]
pub(crate) struct ShownRelease {
    pub(crate) commit: String,
    pub(crate) manifest_digest: String,
}

impl ShownRelease {
    /// Why the release of `version` offered now at `commit`, with the
    /// `plugin.json` of `manifest_digest`, is not the one shown to the
    /// admin in `shown_in`, such as "the preview"; `None` when it is.
    fn changed(
        &self,
        id: &str,
        version: &Version,
        commit: &str,
        manifest_digest: &str,
        shown_in: &str,
    ) -> Option<String> {
        if self.commit != commit {
            return Some(format!(
                "plugin '{id}' changed since {shown_in}: it showed the release at commit {}, but \
                 {version} at commit {commit} is offered now",
                self.commit
            ));
        }
        (self.manifest_digest != manifest_digest).then(|| {
            format!(
                "plugin '{id}' changed since {shown_in}: the release at commit {commit} is \
                 offered with another {PLUGIN_CONFIG_FILENAME} now"
            )
        })
    }
}

/// A plugin chosen from a preview, bound to where the preview showed it and
/// the release it showed.
#[derive(Debug, Clone)]
pub(crate) struct PreviewedPlugin {
    pub(crate) id: String,
    /// The repository holding the plugin, when the previewed index
    /// references it there.
    pub(crate) source_origin: Option<String>,
    pub(crate) release: ShownRelease,
}

/// An update an admin approved, bound to the release its status showed.
#[derive(Debug, Clone)]
pub(crate) struct ApprovedUpdate {
    pub(crate) id: String,
    pub(crate) release: ShownRelease,
}

/// Which plugins an install takes from a repository.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Selection<'a> {
    /// Every plugin, at the releases offered now, approved by the host's
    /// operator.
    All,
    /// The previewed plugins, each only at the release its preview showed,
    /// approved by someone who may grant growth up to the given risk.
    Previewed(&'a [PreviewedPlugin], Risk),
}

/// The selected plugins a repository offers, downloaded at their releases.
struct ResolvedSelection {
    repository: ResolvedRepository,
    /// Previewed plugins whose offered release changed or went since the
    /// preview.
    changed: Vec<FailedInstall>,
    held: Vec<HeldPlugin>,
}

/// Lists a repository URL and downloads the selected plugins' releases. A
/// previewed plugin whose offered release changed since its preview, or
/// that is no longer listed, fails on its own, and a reinstall that
/// [`reinstall_holds`] holds is left out. An empty selection is rejected,
/// as is one the repository lists none of, and a repository that offers
/// nothing to install.
async fn resolve_selection(
    url: &str,
    git_ref: Option<&str>,
    selection: Selection<'_>,
    build: &BuildInfo,
    plugins_dir: &Path,
) -> Result<ResolvedSelection, PluginRepoError> {
    if matches!(selection, Selection::Previewed(plugins, _) if plugins.is_empty()) {
        return Err(PluginRepoError::BadRequest(
            "no plugins selected to install".to_string(),
        ));
    }
    let spec =
        RepoSpec::parse(url, git_ref).map_err(|e| PluginRepoError::BadRequest(e.to_string()))?;
    let client = http_client(build)?;
    let host = crate::plugins::plugin_host();
    let listing = list_plugins(&client, &spec, &host)
        .await
        .map_err(map_resolve_error)?;

    let mut changed = Vec::new();
    let ids = match selection {
        Selection::All => None,
        Selection::Previewed(plugins, _) => {
            if !plugins
                .iter()
                .any(|previewed| listing.plugins.iter().any(|p| p.id == previewed.id))
            {
                return Err(PluginRepoError::BadRequest(
                    "none of the selected plugins is provided by this repository".to_string(),
                ));
            }
            let mut ids = Vec::new();
            for previewed in plugins {
                let Some(listed) = listing.plugins.iter().find(|p| p.id == previewed.id) else {
                    changed.push(FailedInstall {
                        id: previewed.id.clone(),
                        error: format!(
                            "plugin '{}' is no longer offered by this repository since the \
                             preview",
                            previewed.id
                        ),
                    });
                    continue;
                };
                match preview_changed(previewed, listed) {
                    Some(error) => changed.push(FailedInstall {
                        id: previewed.id.clone(),
                        error,
                    }),
                    None => ids.push(previewed.id.clone()),
                }
            }
            Some(ids)
        }
    };
    let held =
        tokio::task::block_in_place(|| reinstall_holds(&listing, ids.as_deref(), plugins_dir));
    let ids = if held.is_empty() {
        ids
    } else {
        let selected = ids.unwrap_or_else(|| {
            listing
                .plugins
                .iter()
                .map(|plugin| plugin.id.clone())
                .collect()
        });
        Some(
            selected
                .into_iter()
                .filter(|id| !held.iter().any(|plugin| plugin.id == *id))
                .collect(),
        )
    };
    // Judged once the held reinstalls are left out, as only the rest proceed.
    if let (Selection::Previewed(_, approvable), Some(ids)) = (selection, &ids) {
        let offers: Vec<(&str, OfferedRelease, &str)> = ids
            .iter()
            .filter_map(|id| {
                let listed = listing.plugins.iter().find(|plugin| plugin.id == *id)?;
                let release = listed_offer(listed).ok()?;
                Some((id.as_str(), release, listed.source.origin.as_str()))
            })
            .collect();
        let releases: Vec<ApprovedRelease<'_>> = offers
            .iter()
            .map(|(id, release, origin)| ApprovedRelease {
                id,
                release,
                origin,
            })
            .collect();
        tokio::task::block_in_place(|| ensure_approvable(plugins_dir, &releases, approvable))?;
    }
    let repository = resolve_listed(
        &client,
        listing,
        ids.as_deref(),
        &host,
        &UnpackBudget::new(),
    )
    .await
    .map_err(map_resolve_error)?;
    if repository.candidates.is_empty()
        && repository.rejected.is_empty()
        && changed.is_empty()
        && held.is_empty()
    {
        return Err(PluginRepoError::BadRequest(
            "repository provides no plugins to install".to_string(),
        ));
    }
    Ok(ResolvedSelection {
        repository,
        changed,
        held,
    })
}

/// A release an approval grants, with the origin it comes from.
struct ApprovedRelease<'a> {
    id: &'a str,
    release: &'a OfferedRelease,
    origin: &'a str,
}

/// Fails when approving `releases` together over the plugins installed in
/// `plugins_dir` leaves a plugin, by [`approved_risk`], above `approvable`.
/// An installed plugin that a release from another origin replaces, or one
/// without a source record, counts as absent: its replacement is new code
/// from a publisher whose scopes nobody approved.
fn ensure_approvable(
    plugins_dir: &Path,
    releases: &[ApprovedRelease<'_>],
    approvable: Risk,
) -> Result<(), PluginRepoError> {
    let before: Vec<PluginManifest> = installed_manifests(plugins_dir)
        .into_iter()
        .filter(|manifest| {
            let Some(replacing) = releases.iter().find(|release| release.id == manifest.id) else {
                return true;
            };
            SourceRecord::load(&plugins_dir.join(&manifest.id))
                .ok()
                .flatten()
                .is_some_and(|record| is_same_origin(&record.origin, replacing.origin))
        })
        .collect();
    let releases: Vec<(&str, &OfferedRelease)> = releases
        .iter()
        .map(|release| (release.id, release.release))
        .collect();
    let risk = approved_risk(&before, &releases);
    if risk > approvable {
        return Err(PluginRepoError::BeyondApproval(risk));
    }
    Ok(())
}

/// Why the plugin `listed` offers now is not the one `previewed` showed:
/// held in another repository, or offered at another release. One without
/// an offer now is left to fail with the reason.
fn preview_changed(previewed: &PreviewedPlugin, listed: &ListedPlugin) -> Option<String> {
    let id = &previewed.id;
    let source = held_elsewhere(&listed.source);
    let same_source = match (previewed.source_origin.as_deref(), source) {
        (Some(previewed), Some(listed)) => is_same_origin(previewed, listed),
        (previewed, listed) => previewed == listed,
    };
    if !same_source {
        let held = |origin: Option<&str>| match origin {
            Some(origin) => format!("held in {origin}"),
            None => "held in this repository".to_string(),
        };
        return Some(format!(
            "plugin '{id}' changed since the preview: it showed the plugin {}, but it is {} now",
            held(previewed.source_origin.as_deref()),
            held(source)
        ));
    }
    let offer = listed.offer.as_ref().ok()?;
    previewed.release.changed(
        id,
        &offer.manifest.version,
        &offer.commit,
        &offer.manifest_digest,
        "the preview",
    )
}

/// The selected plugins, `ids` or every listed one, that are installed
/// already and whose reinstall would leave a plugin unable to load, by
/// [`holds`] over the plugins as they would be with every selected release
/// installed. The preview binding the release already granted its scopes.
fn reinstall_holds(
    listing: &RepositoryListing,
    ids: Option<&[String]>,
    plugins_dir: &Path,
) -> Vec<HeldPlugin> {
    let mut manifests = installed_manifests(plugins_dir);
    let mut reinstalls = Vec::new();
    for plugin in &listing.plugins {
        if ids.is_some_and(|ids| !ids.contains(&plugin.id)) {
            continue;
        }
        let Ok(release) = listed_offer(plugin) else {
            continue;
        };
        if plugins_dir.join(&plugin.id).is_dir() {
            reinstalls.push((plugin.id.as_str(), release));
        } else if let Ok(offer) = &plugin.offer {
            manifests.push(offer.manifest.clone());
        }
    }
    let candidates: Vec<Candidate<'_>> = reinstalls
        .iter()
        .map(|(id, release)| Candidate {
            id,
            release,
            approved: true,
        })
        .collect();
    let mut held = holds(&manifests, &candidates);
    reinstalls
        .into_iter()
        .filter_map(|(id, release)| {
            Some(HeldPlugin {
                id: id.to_string(),
                hold: held.remove(id)?,
                release,
            })
        })
        .collect()
}

/// Writes the resolved candidates into `plugins_dir` together, by
/// [`install_together`], after the plugins that changed since the preview,
/// approved by someone who may approve up to `approvable`. The caller holds
/// `MUTATION_LOCK`.
fn install_selected(
    selection: ResolvedSelection,
    plugins_dir: &Path,
    approvable: Risk,
) -> InstallReport {
    let resolved = &selection.repository;
    let mut report = InstallReport {
        installed: Vec::new(),
        held: selection.held,
        failed: selection.changed,
    };
    report.failed.extend(rejected_failures(resolved));
    let pending = resolved
        .candidates
        .iter()
        .map(|candidate| PendingInstall {
            candidate,
            approved: true,
        })
        .collect();
    let outcome = install_together(pending, plugins_dir, InstalledBy::Request, approvable);
    report.held.extend(outcome.held);
    report.failed.extend(outcome.failed);
    report.installed = outcome
        .installed
        .into_iter()
        .map(|(candidate, record)| {
            let manifest = &candidate.plugin.manifest;
            InstalledPlugin {
                id: candidate.id().to_string(),
                version: manifest.version.to_string(),
                commit: record.commit,
                scopes: manifest.scopes.clone(),
                hosts: crate::plugins::scopes::http_hosts(manifest),
            }
        })
        .collect();
    report
}

/// A downloaded release to install, `approved` when the request granted
/// the scopes it lets plugins reach.
struct PendingInstall<'a> {
    candidate: &'a PluginCandidate,
    approved: bool,
}

/// What [`install_together`] did with each plugin.
#[derive(Default)]
struct TogetherOutcome<'a> {
    installed: Vec<(&'a PluginCandidate, SourceRecord)>,
    held: Vec<HeldPlugin>,
    failed: Vec<FailedInstall>,
}

/// Stages `pending` in `plugins_dir`, recording who they were
/// `installed_by`, then judges again, by [`holds`] over the installed
/// plugins and the new ones that staged, the reinstalls that staged: one
/// counting on a release that failed to download, resolve or stage waits
/// now. The rest are promoted together, so a failure among them leaves
/// every plugin as it was, and fail together when approving them as they
/// are, without what failed, would be above `approvable`. The caller holds
/// `MUTATION_LOCK`.
fn install_together<'a>(
    pending: Vec<PendingInstall<'a>>,
    plugins_dir: &Path,
    installed_by: InstalledBy,
    approvable: Risk,
) -> TogetherOutcome<'a> {
    let mut outcome = TogetherOutcome::default();
    let installed_at = now_rfc3339();
    let mut staged = Vec::new();
    for PendingInstall {
        candidate,
        approved,
    } in pending
    {
        match stage_candidate(
            candidate,
            plugins_dir,
            Some(installed_at.clone()),
            installed_by,
        ) {
            Ok(install) => staged.push((candidate, approved, install)),
            Err(error) => outcome.failed.push(FailedInstall {
                id: candidate.id().to_string(),
                error: error.to_string(),
            }),
        }
    }

    let mut manifests = installed_manifests(plugins_dir);
    let mut reinstalls = Vec::new();
    for (candidate, approved, _) in &staged {
        if manifests
            .iter()
            .any(|manifest| manifest.id == candidate.id())
        {
            reinstalls.push((candidate.id(), candidate_release(candidate), *approved));
        } else {
            manifests.push(candidate.plugin.manifest.clone());
        }
    }
    let candidates: Vec<Candidate<'_>> = reinstalls
        .iter()
        .map(|(id, release, approved)| Candidate {
            id,
            release,
            approved: *approved,
        })
        .collect();
    let mut held = holds(&manifests, &candidates);

    let mut promoting = Vec::new();
    let mut promote = Vec::new();
    for (candidate, _, install) in staged {
        match held.remove(candidate.id()) {
            Some(hold) => outcome.held.push(HeldPlugin {
                id: candidate.id().to_string(),
                release: candidate_release(candidate),
                hold,
            }),
            None => {
                promoting.push(candidate);
                promote.push(install);
            }
        }
    }
    let releases: Vec<_> = promoting
        .iter()
        .map(|candidate| (candidate, candidate_release(candidate)))
        .collect();
    let approved: Vec<ApprovedRelease<'_>> = releases
        .iter()
        .map(|(candidate, release)| ApprovedRelease {
            id: candidate.id(),
            release,
            origin: &candidate.source.origin,
        })
        .collect();
    let promoted = ensure_approvable(plugins_dir, &approved, approvable)
        .map_err(|error| error.to_string())
        .and_then(|()| promote_together(promote).map_err(|error| error.to_string()));
    match promoted {
        Ok(records) => outcome.installed = promoting.into_iter().zip(records).collect(),
        Err(error) => {
            outcome
                .failed
                .extend(promoting.into_iter().map(|candidate| FailedInstall {
                    id: candidate.id().to_string(),
                    error: error.clone(),
                }));
        }
    }
    outcome
}

/// The release `candidate` was downloaded at.
fn candidate_release(candidate: &PluginCandidate) -> OfferedRelease {
    let manifest = &candidate.plugin.manifest;
    OfferedRelease {
        version: manifest.version.clone(),
        commit: candidate.source.commit.clone(),
        manifest_digest: candidate.manifest_digest.clone(),
        scopes: manifest.scopes.clone(),
        scope_reasons: manifest.scope_reasons.clone(),
        scope_grants: manifest.scope_grants.clone(),
        dependencies: manifest.dependencies.clone(),
    }
}

/// Selected plugins without an installable release, each failing on its
/// own.
fn rejected_failures(resolved: &ResolvedRepository) -> Vec<FailedInstall> {
    resolved
        .rejected
        .iter()
        .map(|plugin| FailedInstall {
            id: plugin.id.clone(),
            error: rejected_message(plugin),
        })
        .collect()
}

fn rejected_message(plugin: &RejectedPlugin) -> String {
    format!(
        "plugin at {} cannot be installed: {}",
        plugin.location, plugin.error
    )
}

/// Resolves a repository URL and installs the selected plugins into
/// `plugins_dir`. Does not reload the runtime; callers decide when the new
/// set goes live.
pub(crate) async fn install_to_disk(
    url: &str,
    git_ref: Option<&str>,
    selection: Selection<'_>,
    build: &BuildInfo,
    plugins_dir: &Path,
) -> Result<InstallReport, PluginRepoError> {
    let approvable = match selection {
        Selection::All => Risk::High,
        Selection::Previewed(_, approvable) => approvable,
    };
    let selection = resolve_selection(url, git_ref, selection, build, plugins_dir).await?;
    let _guard = MUTATION_LOCK.lock().await;
    Ok(tokio::task::block_in_place(|| {
        install_selected(selection, plugins_dir, approvable)
    }))
}

/// Installs previewed plugins, approved by someone who may grant growth up
/// to `approvable`, and then reloads the plugin runtime so the new set goes
/// live.
pub(crate) async fn install(
    url: &str,
    git_ref: Option<&str>,
    plugins: &[PreviewedPlugin],
    approvable: Risk,
) -> Result<InstallReport, PluginRepoError> {
    let _check = CHECK_LOCK.lock().await;
    let plugins_dir = &STATE.boot.get().plugins_dir;
    let selection = resolve_selection(
        url,
        git_ref,
        Selection::Previewed(plugins, approvable),
        &server_build(),
        plugins_dir,
    )
    .await?;
    let guard = MUTATION_LOCK.lock().await;
    let report =
        tokio::task::block_in_place(|| install_selected(selection, plugins_dir, approvable));
    if !report.installed.is_empty() {
        reload_runtime(guard).await?;
    }
    Ok(report)
}

/// Installs previewed plugins from a subscribed repository's origin and ref.
pub(crate) async fn install_from_repository(
    repository_id: &str,
    plugins: &[PreviewedPlugin],
    approvable: Risk,
) -> Result<InstallReport, PluginRepoError> {
    let record = load_repository(repository_id).await?;
    install(
        &record.origin,
        record.git_ref.as_deref(),
        plugins,
        approvable,
    )
    .await
}

#[derive(Debug, Clone)]
pub(crate) struct UpdatedPlugin {
    pub(crate) id: String,
    pub(crate) version: String,
    pub(crate) commit: String,
}

/// An installed plugin no release of its repository runs on this server.
#[derive(Debug, Clone)]
pub(crate) struct IncompatiblePlugin {
    pub(crate) id: String,
    pub(crate) requires: String,
}

/// An installed plugin whose update waits for an admin.
#[derive(Debug, Clone)]
pub(crate) struct HeldPlugin {
    pub(crate) id: String,
    pub(crate) release: OfferedRelease,
    pub(crate) hold: Hold,
}

/// An installed plugin with an update that was found but not
/// installed.
#[derive(Debug, Clone)]
pub(crate) struct AvailableUpdate {
    pub(crate) id: String,
    pub(crate) release: OfferedRelease,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct UpdateReport {
    pub(crate) updated: Vec<UpdatedPlugin>,
    pub(crate) up_to_date: Vec<String>,
    pub(crate) incompatible: Vec<IncompatiblePlugin>,
    pub(crate) held: Vec<HeldPlugin>,
    /// Updates left uninstalled because automatic installs are off.
    pub(crate) available: Vec<AvailableUpdate>,
    pub(crate) failed: Vec<FailedInstall>,
}

/// Which installed plugins an update takes up.
#[derive(Debug, Clone, Copy)]
pub(crate) enum UpdateSelection<'a> {
    /// Every repository-managed plugin, to the updates that need no
    /// approval: one letting plugins reach new scopes or HTTP hosts is held.
    All,
    /// The named plugins, each only to the release its status showed,
    /// granting the scopes that release lets plugins reach, approved by
    /// someone who may grant growth up to the given risk.
    Approved(&'a [ApprovedUpdate], Risk),
}

/// Loads the source record of an installed, repository-managed plugin.
fn load_managed_record(
    plugins_dir: &Path,
    plugin_id: &str,
) -> Result<SourceRecord, PluginRepoError> {
    ensure_plugin_path_id(plugin_id)?;
    let installed_dir = plugins_dir.join(plugin_id);
    if !installed_dir.is_dir() {
        return Err(PluginRepoError::NotFound(format!(
            "plugin not found: {plugin_id}"
        )));
    }
    SourceRecord::load(&installed_dir)
        .map_err(anyhow::Error::new)?
        .ok_or_else(|| {
            PluginRepoError::Conflict(format!(
                "plugin '{plugin_id}' is local and not managed by a repository"
            ))
        })
}

/// Whether a plugin a repository lists at `subpath`, `via` the index that
/// references it when it lives in another repository, is the plugin
/// installed at `record`: one the repository holds itself, at the same
/// path, as the installed status matches stored entries.
fn lists_installed(subpath: &Option<String>, via: &Option<String>, record: &SourceRecord) -> bool {
    via.is_none() && *subpath == record.subpath
}

/// Finds the candidate a plugin with an update is reinstalled from.
fn find_update<'a>(
    resolved: &'a ResolvedRepository,
    plugin_id: &str,
    record: &SourceRecord,
) -> Result<&'a PluginCandidate, PluginRepoError> {
    if let Some(rejected) = resolved.rejected.iter().find(|plugin| {
        plugin.id == plugin_id
            && lists_installed(
                &plugin.source.subpath,
                &plugin.source.via_repository,
                record,
            )
    }) {
        return Err(PluginRepoError::BadRequest(rejected_message(rejected)));
    }
    resolved
        .candidates
        .iter()
        .find(|c| {
            c.id() == plugin_id
                && lists_installed(&c.source.subpath, &c.source.via_repository, record)
        })
        .ok_or_else(|| {
            PluginRepoError::Conflict(format!(
                "plugin '{plugin_id}' is no longer available at {}",
                record.location()
            ))
        })
}

/// What updating one installed plugin comes to.
enum UpdateOutcome {
    UpToDate,
    Incompatible {
        requires: String,
    },
    /// A release to update to, before [`settle_updates`] judges its
    /// holds; `approved` when the request named it.
    Available {
        release: OfferedRelease,
        approved: bool,
    },
    Held {
        release: OfferedRelease,
        hold: Hold,
    },
    /// Not listed, or what it is offered is unknown.
    Unknown,
    Failed(String),
    /// Downloaded at the release it updates to, or attempted so that it fails with
    /// the reason; `approved` as it was when [`UpdateOutcome::Available`].
    Changed {
        approved: bool,
    },
}

/// What one origin and ref lists for the plugins installed from it.
struct ListedSource {
    listing: RepositoryListing,
    /// By installed plugin id.
    outcomes: HashMap<String, UpdateOutcome>,
}

/// The plugins of one origin and ref, with the changed ones downloaded at
/// their releases.
struct UpdateSource {
    /// By installed plugin id.
    outcomes: HashMap<String, UpdateOutcome>,
    repository: ResolvedRepository,
}

/// What updating the plugin `id`, installed at `record` and `refused` by this
/// server for its requirement on the server or not, comes to when its
/// repository offers `offered`, under `selection`, before holds. A plugin `selection`
/// approved at a release other than the one offered fails, even when the
/// offer would not replace it.
fn update_outcome(
    id: &str,
    record: &SourceRecord,
    refused: bool,
    offered: Offered,
    selection: UpdateSelection<'_>,
) -> UpdateOutcome {
    let approved = match selection {
        UpdateSelection::All => None,
        UpdateSelection::Approved(plugins, _) => plugins.iter().find(|plugin| plugin.id == id),
    };
    if let (Some(approved), Ok(release)) = (approved, &offered)
        && let Some(error) = approved.release.changed(
            id,
            &release.version,
            &release.commit,
            &release.manifest_digest,
            "its status",
        )
    {
        return UpdateOutcome::Failed(error);
    }
    let release = match (UpdateStatus::compare(record, refused, &offered), offered) {
        (UpdateStatus::UpToDate, _) => return UpdateOutcome::UpToDate,
        (UpdateStatus::Incompatible { requires }, _) => {
            return UpdateOutcome::Incompatible { requires };
        }
        (UpdateStatus::UpdateAvailable, Ok(release)) => release,
        _ => return UpdateOutcome::Unknown,
    };
    UpdateOutcome::Available {
        release,
        approved: approved.is_some(),
    }
}

/// Lists the repository and decides, by [`update_outcome`], what updating
/// each plugin in `installed`, whose manifests are among `manifests`, comes
/// to.
async fn list_update_source(
    client: &reqwest::Client,
    spec: &RepoSpec,
    installed: &[&(String, SourceRecord)],
    manifests: &[PluginManifest],
    selection: UpdateSelection<'_>,
) -> Result<ListedSource, ResolveError> {
    let listing = list_plugins(client, spec, &crate::plugins::plugin_host()).await?;
    let outcomes = installed
        .iter()
        .map(|(id, record)| {
            let outcome = match listing.plugins.iter().find(|plugin| {
                plugin.id == *id
                    && lists_installed(
                        &plugin.source.subpath,
                        &plugin.source.via_repository,
                        record,
                    )
            }) {
                Some(plugin) => update_outcome(
                    id,
                    record,
                    refused_for_server(manifests, id),
                    listed_offer(plugin),
                    selection,
                ),
                None => UpdateOutcome::Unknown,
            };
            (id.clone(), outcome)
        })
        .collect();
    Ok(ListedSource { listing, outcomes })
}

/// Judges the updates `sources` list together, by [`holds`] over
/// the `manifests` on disk: each is held or to be downloaded. Plugins
/// whose offer is unknown are attempted, so they fail with the reason,
/// when `attempt_unknown` is set, and otherwise left alone.
fn settle_updates<'a>(
    sources: impl IntoIterator<Item = &'a mut ListedSource>,
    manifests: &[PluginManifest],
    attempt_unknown: bool,
) {
    let mut sources: Vec<&mut ListedSource> = sources.into_iter().collect();
    let held = {
        let candidates: Vec<Candidate<'_>> = sources
            .iter()
            .flat_map(|source| &source.outcomes)
            .filter_map(|(id, outcome)| match outcome {
                UpdateOutcome::Available { release, approved } => Some(Candidate {
                    id,
                    release,
                    approved: *approved,
                }),
                _ => None,
            })
            .collect();
        holds(manifests, &candidates)
    };
    for (id, outcome) in sources.iter_mut().flat_map(|source| &mut source.outcomes) {
        *outcome = match std::mem::replace(outcome, UpdateOutcome::Unknown) {
            UpdateOutcome::Available { release, approved } => match held.get(id) {
                Some(hold) => UpdateOutcome::Held {
                    release,
                    hold: hold.clone(),
                },
                None => UpdateOutcome::Changed { approved },
            },
            UpdateOutcome::Unknown if attempt_unknown => UpdateOutcome::Changed { approved: false },
            outcome => outcome,
        };
    }
}

/// Downloads the plugins `listed` settled as changed. Plugins its index
/// references in other repositories are left out: an update reinstalls a
/// plugin only from the repository holding it.
async fn resolve_update_source(
    client: &reqwest::Client,
    mut listed: ListedSource,
    budget: &UnpackBudget,
) -> Result<UpdateSource, ResolveError> {
    listed
        .listing
        .plugins
        .retain(|plugin| plugin.source.via_repository.is_none());
    let changed: Vec<String> = listed
        .outcomes
        .iter()
        .filter(|(_, outcome)| matches!(outcome, UpdateOutcome::Changed { .. }))
        .map(|(id, _)| id.clone())
        .collect();
    let host = crate::plugins::plugin_host();
    let repository = resolve_listed(client, listed.listing, Some(&changed), &host, budget).await?;
    Ok(UpdateSource {
        outcomes: listed.outcomes,
        repository,
    })
}

/// The message plugins, or repositories, report when listing or
/// downloading releases failed, remembering a host that rate-limited it in
/// `limited_hosts`.
fn update_failure(error: ResolveError, limited_hosts: &mut HashMap<String, String>) -> String {
    let limited_host = match &error {
        ResolveError::Fetch(FetchError::RateLimited(limited)) => Some(limited.host.clone()),
        _ => None,
    };
    let message = map_resolve_error(error).to_string();
    if let Some(host) = limited_host {
        limited_hosts.insert(host, message.clone());
    }
    message
}

/// Ids of installed plugins that carry a source record file. Unreadable
/// records are included so they surface as per-plugin failures.
fn managed_plugin_ids(plugins_dir: &Path) -> Result<BTreeSet<String>, PluginRepoError> {
    let entries = match std::fs::read_dir(plugins_dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(BTreeSet::new());
        }
        Err(error) => return Err(PluginRepoError::Internal(error.into())),
    };
    let mut ids = BTreeSet::new();
    for entry in entries {
        let entry = entry.map_err(|error| PluginRepoError::Internal(error.into()))?;
        let Ok(id) = entry.file_name().into_string() else {
            continue;
        };
        let dir = entry.path();
        if dir.is_dir() && dir.join(SOURCE_RECORD_FILENAME).is_file() {
            ids.insert(id);
        }
    }
    Ok(ids)
}

/// Updates the `selection` of installed plugins. An explicitly empty
/// selection is rejected. Pinned plugins are up to date by construction and
/// are not resolved. Each distinct origin and ref is listed once, and only
/// the plugins it offers an update of are downloaded and reinstalled,
/// unless that release is held. A plugin failing holds only the releases
/// that need it, and the rest install together. The runtime reloads once,
/// and only when something was reinstalled.
pub(crate) async fn update_plugins(
    selection: UpdateSelection<'_>,
) -> Result<UpdateReport, PluginRepoError> {
    update_plugins_in(&STATE.boot.get().plugins_dir, selection).await
}

/// The origin and ref a group of installed plugins updates from.
type UpdateKey = (String, Option<String>);

async fn update_plugins_in(
    plugins_dir: &Path,
    selection: UpdateSelection<'_>,
) -> Result<UpdateReport, PluginRepoError> {
    let ids: BTreeSet<String> = match selection {
        UpdateSelection::All => tokio::task::block_in_place(|| managed_plugin_ids(plugins_dir))?,
        UpdateSelection::Approved([], _) => {
            return Err(PluginRepoError::BadRequest(
                "no plugins selected to update".to_string(),
            ));
        }
        UpdateSelection::Approved(plugins, _) => {
            plugins.iter().map(|plugin| plugin.id.clone()).collect()
        }
    };

    let _check = CHECK_LOCK.lock().await;
    let mut report = UpdateReport::default();
    let mut records = Vec::new();
    let manifests = tokio::task::block_in_place(|| {
        for id in ids {
            match load_managed_record(plugins_dir, &id) {
                Ok(record) if record.pinned => report.up_to_date.push(id),
                Ok(record) => records.push((id, record)),
                Err(error) => report.failed.push(FailedInstall {
                    id,
                    error: error.to_string(),
                }),
            }
        }
        installed_manifests(plugins_dir)
    });

    let client = http_client(&server_build())?;
    let mut installed: HashMap<UpdateKey, Vec<&(String, SourceRecord)>> = HashMap::new();
    for plugin in &records {
        let (_, record) = plugin;
        installed
            .entry((record.origin.clone(), record.git_ref.clone()))
            .or_default()
            .push(plugin);
    }
    // Hosts that rate-limited a request, with the error their later origins
    // fail with unasked.
    let mut limited_hosts: HashMap<String, String> = HashMap::new();
    let mut listed: HashMap<UpdateKey, Result<ListedSource, String>> = HashMap::new();
    for ((origin, git_ref), group) in &installed {
        let key = (origin.clone(), git_ref.clone());
        let spec = match RepoSpec::parse(origin, git_ref.as_deref()) {
            Ok(spec) => spec,
            Err(error) => {
                listed.insert(key, Err(error.to_string()));
                continue;
            }
        };
        if let Some(error) = limited_hosts.get(&spec.host) {
            listed.insert(key, Err(error.clone()));
            continue;
        }
        let result = list_update_source(&client, &spec, group, &manifests, selection)
            .await
            .map_err(|error| update_failure(error, &mut limited_hosts));
        listed.insert(key, result);
    }
    // Updates that name no release approve nothing, so whatever grows is held.
    let approvable = match selection {
        UpdateSelection::All => Risk::Standard,
        UpdateSelection::Approved(_, approvable) => approvable,
    };
    if listed.values().any(Result::is_ok) {
        STATE
            .db
            .write_outside_catalog(|db| -> Result<(), PluginRepoError> {
                for ((origin, git_ref), source) in &listed {
                    if let Ok(source) = source {
                        record_listed(
                            db,
                            origin,
                            git_ref.as_deref(),
                            &StoredListing::of(&source.listing),
                        )?;
                    }
                }
                Ok(())
            })
            .await?;
    }
    let offered: HashMap<&str, (OfferedRelease, &str)> = records
        .iter()
        .filter_map(|(id, record)| {
            let source = listed
                .get(&(record.origin.clone(), record.git_ref.clone()))?
                .as_ref()
                .ok()?;
            match source.outcomes.get(id)? {
                UpdateOutcome::Available { release, .. } => {
                    Some((id.as_str(), (release.clone(), record.origin.as_str())))
                }
                _ => None,
            }
        })
        .collect();
    settle_updates(
        listed
            .values_mut()
            .filter_map(|source| source.as_mut().ok()),
        &manifests,
        true,
    );
    // Judged once holds are settled, over the updates that proceed.
    if let UpdateSelection::Approved(..) = selection {
        let proceeding = |id: &str| {
            listed.values().any(|source| {
                source.as_ref().is_ok_and(|source| {
                    matches!(source.outcomes.get(id), Some(UpdateOutcome::Changed { .. }))
                })
            })
        };
        let releases: Vec<ApprovedRelease<'_>> = offered
            .iter()
            .filter(|(id, _)| proceeding(id))
            .map(|(id, (release, origin))| ApprovedRelease {
                id,
                release,
                origin,
            })
            .collect();
        tokio::task::block_in_place(|| ensure_approvable(plugins_dir, &releases, approvable))?;
    }

    // Every downloaded release stays on disk until the installs finish.
    let budget = UnpackBudget::new();
    let mut resolved: HashMap<UpdateKey, Result<UpdateSource, String>> = HashMap::new();
    for (key, source) in listed {
        let result = match source {
            Ok(source) => match limited_hosts.get(&source.listing.spec.host) {
                Some(error) => Err(error.clone()),
                None => resolve_update_source(&client, source, &budget)
                    .await
                    .map_err(|error| update_failure(error, &mut limited_hosts)),
            },
            Err(error) => Err(error),
        };
        resolved.insert(key, result);
    }

    let mut pending = Vec::new();
    for (id, record) in &records {
        match &resolved[&(record.origin.clone(), record.git_ref.clone())] {
            Ok(source) => take_outcome(source, id, record, &mut report, &mut pending),
            Err(error) => report.failed.push(FailedInstall {
                id: id.clone(),
                error: error.clone(),
            }),
        }
    }

    let guard = MUTATION_LOCK.lock().await;
    tokio::task::block_in_place(|| {
        install_updates(
            pending,
            plugins_dir,
            InstalledBy::Request,
            approvable,
            &mut report,
        );
    });
    if !report.updated.is_empty() {
        reload_runtime(guard).await?;
    }

    Ok(report)
}

/// Reports what `source` decided for the installed plugin `id`, queueing
/// it in `pending` when it is to be reinstalled.
fn take_outcome<'a>(
    source: &'a UpdateSource,
    id: &'a String,
    record: &SourceRecord,
    report: &mut UpdateReport,
    pending: &mut Vec<PendingInstall<'a>>,
) {
    match &source.outcomes[id] {
        UpdateOutcome::UpToDate => report.up_to_date.push(id.clone()),
        UpdateOutcome::Incompatible { requires } => report.incompatible.push(IncompatiblePlugin {
            id: id.clone(),
            requires: requires.clone(),
        }),
        UpdateOutcome::Held { release, hold } => report.held.push(HeldPlugin {
            id: id.clone(),
            release: release.clone(),
            hold: hold.clone(),
        }),
        UpdateOutcome::Failed(error) => report.failed.push(FailedInstall {
            id: id.clone(),
            error: error.clone(),
        }),
        UpdateOutcome::Unknown => {}
        UpdateOutcome::Available { approved, .. } | UpdateOutcome::Changed { approved } => {
            match find_update(&source.repository, id, record) {
                Ok(candidate) => pending.push(PendingInstall {
                    candidate,
                    approved: *approved,
                }),
                Err(error) => report.failed.push(FailedInstall {
                    id: id.clone(),
                    error: error.to_string(),
                }),
            }
        }
    }
}

/// Reinstalls the `pending` plugins into `plugins_dir` together, by
/// [`install_together`], recording who they were `installed_by` and
/// approved up to `approvable`. The caller holds `MUTATION_LOCK`.
fn install_updates(
    pending: Vec<PendingInstall<'_>>,
    plugins_dir: &Path,
    installed_by: InstalledBy,
    approvable: Risk,
    report: &mut UpdateReport,
) {
    let mut present = Vec::new();
    for update in pending {
        let id = update.candidate.id();
        if load_managed_record(plugins_dir, id).is_ok() {
            present.push(update);
        } else {
            report.failed.push(FailedInstall {
                id: id.to_string(),
                error: format!("plugin '{id}' was removed during update"),
            });
        }
    }
    let outcome = install_together(present, plugins_dir, installed_by, approvable);
    report.held.extend(outcome.held);
    report.failed.extend(outcome.failed);
    report.updated.extend(
        outcome
            .installed
            .into_iter()
            .map(|(candidate, record)| UpdatedPlugin {
                id: candidate.id().to_string(),
                version: candidate.plugin.manifest.version.to_string(),
                commit: record.commit,
            }),
    );
}

/// Uninstalls a repository-managed plugin and reloads the runtime.
pub(crate) async fn uninstall(plugin_id: &str) -> Result<(), PluginRepoError> {
    let guard = MUTATION_LOCK.lock().await;
    tokio::task::block_in_place(|| uninstall_plugin(&STATE.boot.get().plugins_dir, plugin_id))
        .map_err(map_install_error)?;
    reload_runtime(guard).await
}

/// Reloads the plugin runtime from disk; the recovery step after a failed
/// reload and the way CLI installs go live without a restart.
pub(crate) async fn reload_plugins() -> Result<(), PluginRepoError> {
    reload_runtime(MUTATION_LOCK.lock().await).await
}

/// Reloads the runtime from `plugins_dir`, applying any automatic updates
/// waiting for it. The reload holds `guard` to its end, even when the
/// caller is dropped, so no other mutation can change `plugins_dir` while
/// it reads it.
async fn reload_runtime(guard: MutexGuard<'static, ()>) -> Result<(), PluginRepoError> {
    tokio::spawn(async move {
        let _guard = guard;
        crate::plugins::STATE
            .generation()
            .registries
            .reload_all_plugins()
            .await?;
        auto_update::RELOAD_PENDING.store(false, Ordering::Release);
        anyhow::Ok(())
    })
    .await
    .map_err(anyhow::Error::new)
    .and_then(|result| result)
    .map_err(|error| {
        PluginRepoError::Conflict(format!(
            "plugins changed on disk but the runtime reload failed: {error:#}"
        ))
    })
}

/// A subscribed repository as stored, with the plugins it offered at its
/// last refresh or update check when asked for.
#[derive(Debug, Clone)]
pub(crate) struct RepositoryView {
    pub(crate) repository: repo_db::PluginRepository,
    pub(crate) plugins: Option<Vec<PluginPreview>>,
}

/// The manifests of the plugins installed now.
fn installed_now() -> Vec<PluginManifest> {
    installed_manifests(&STATE.boot.get().plugins_dir)
}

/// Views `subscription` with its stored plugins, each with where it stands
/// against the plugins directory, whose plugins are `installed`.
fn repository_view(subscription: Subscription, installed: &[PluginManifest]) -> RepositoryView {
    RepositoryView {
        plugins: Some(catalog_plugins(
            &subscription.entries,
            &subscription.repository.origin,
            subscription.repository.git_ref.as_deref(),
            &STATE.boot.get().plugins_dir,
            installed,
        )),
        repository: subscription.repository,
    }
}

pub(crate) async fn add_repository(
    url: &str,
    git_ref: Option<&str>,
) -> Result<RepositoryView, PluginRepoError> {
    let spec =
        RepoSpec::parse(url, git_ref).map_err(|e| PluginRepoError::BadRequest(e.to_string()))?;
    STATE.db.read(|db| ensure_not_subscribed(db, &spec))?;
    let listing = list(url, git_ref, &server_build()).await?;
    let listed = StoredListing::of(&listing);

    let mut record = repo_db::PluginRepository {
        db_id: None,
        id: nanoid(),
        origin: listing.spec.canonical_url(),
        name: listed.name,
        description: listed.description,
        git_ref: listing.spec.explicit_ref.clone(),
        resolved_ref: Some(listed.resolved_ref),
        commit: listed.commit,
        refreshed_at_ms: Some(now_ms()),
    };

    let db_id = STATE
        .db
        .write_outside_catalog(|db| -> Result<_, PluginRepoError> {
            ensure_not_subscribed(db, &listing.spec)?;
            repo_db::create(db, &record, &listed.entries).map_err(PluginRepoError::Internal)
        })
        .await?;
    record.db_id = Some(db_id);

    let subscription = Subscription {
        repository: record,
        entries: listed.entries,
    };
    Ok(tokio::task::block_in_place(|| {
        repository_view(subscription, &installed_now())
    }))
}

/// The subscribed repositories, with their stored plugins when
/// `with_plugins` is set.
pub(crate) async fn list_repositories(
    with_plugins: bool,
) -> Result<Vec<RepositoryView>, PluginRepoError> {
    if with_plugins {
        let subscriptions = list_subscriptions().await?;
        return Ok(tokio::task::block_in_place(|| {
            let installed = installed_now();
            subscriptions
                .into_iter()
                .map(|subscription| repository_view(subscription, &installed))
                .collect()
        }));
    }
    Ok(STATE
        .db
        .read(|db| repo_db::list(db))?
        .into_iter()
        .map(|repository| RepositoryView {
            repository,
            plugins: None,
        })
        .collect())
}

/// One subscribed repository, with its stored plugins when `with_plugins`
/// is set.
pub(crate) async fn get_repository(
    repository_id: &str,
    with_plugins: bool,
) -> Result<RepositoryView, PluginRepoError> {
    let (repository, entries) = STATE.db.read(|db| -> Result<_, PluginRepoError> {
        let repository = repo_db::get_by_id(db, repository_id)?.ok_or_else(|| {
            PluginRepoError::NotFound(format!("repository not found: {repository_id}"))
        })?;
        if !with_plugins {
            return Ok((repository, None));
        }
        let db_id = repository
            .db_id
            .ok_or_else(|| anyhow::anyhow!("loaded repository has no db_id"))?;
        let entries = repo_db::entries(db, db_id)?;
        Ok((repository, Some(entries)))
    })?;
    let Some(entries) = entries else {
        return Ok(RepositoryView {
            repository,
            plugins: None,
        });
    };
    let subscription = Subscription {
        repository,
        entries,
    };
    Ok(tokio::task::block_in_place(|| {
        repository_view(subscription, &installed_now())
    }))
}

async fn load_repository(
    repository_id: &str,
) -> Result<repo_db::PluginRepository, PluginRepoError> {
    STATE
        .db
        .read(|db| repo_db::get_by_id(db, repository_id))
        .map_err(PluginRepoError::Internal)?
        .ok_or_else(|| PluginRepoError::NotFound(format!("repository not found: {repository_id}")))
}

/// Lists a subscribed repository again and stores what it offers.
pub(crate) async fn refresh_repository(
    repository_id: &str,
) -> Result<RepositoryView, PluginRepoError> {
    let _check = CHECK_LOCK.lock().await;
    let repository = load_repository(repository_id).await?;
    let listing = list(
        &repository.origin,
        repository.git_ref.as_deref(),
        &server_build(),
    )
    .await?;
    let listed = StoredListing::of(&listing);
    let repository = STATE
        .db
        .write_outside_catalog(|db| store_listed(db, repository, &listed))
        .await?
        .ok_or_else(|| {
            PluginRepoError::NotFound(format!("repository not found: {repository_id}"))
        })?;
    let subscription = Subscription {
        repository,
        entries: listed.entries,
    };
    Ok(tokio::task::block_in_place(|| {
        repository_view(subscription, &installed_now())
    }))
}

/// A subscription that could not be refreshed.
#[derive(Debug, Clone)]
pub(crate) struct FailedRefresh {
    /// The subscription's id.
    pub(crate) id: String,
    pub(crate) error: String,
}

#[derive(Debug, Clone)]
pub(crate) struct RefreshReport {
    /// Every subscription with its stored plugins after the refresh; a
    /// failed one keeps what it stored before.
    pub(crate) repositories: Vec<RepositoryView>,
    pub(crate) failed: Vec<FailedRefresh>,
}

/// Lists every subscription again, one at a time, and stores what each
/// offers, installing nothing. Once a host rate-limits a request, its
/// other subscriptions fail with the same error without being listed. A
/// subscription removed in the meantime is skipped.
pub(crate) async fn refresh_repositories() -> Result<RefreshReport, PluginRepoError> {
    let client = http_client(&server_build())?;
    let host = crate::plugins::plugin_host();
    let ids: Vec<String> = STATE
        .db
        .read(|db| repo_db::list(db))?
        .into_iter()
        .map(|repository| repository.id)
        .collect();
    // Hosts that rate-limited a request, with the error their later
    // subscriptions fail with unasked.
    let mut limited_hosts: HashMap<String, String> = HashMap::new();
    let mut failed = Vec::new();
    for id in ids {
        let _check = CHECK_LOCK.lock().await;
        let Some(repository) = STATE.db.read(|db| repo_db::get_by_id(db, &id))? else {
            continue;
        };
        let spec = match RepoSpec::parse(&repository.origin, repository.git_ref.as_deref()) {
            Ok(spec) => spec,
            Err(error) => {
                failed.push(FailedRefresh {
                    id,
                    error: error.to_string(),
                });
                continue;
            }
        };
        if let Some(error) = limited_hosts.get(&spec.host) {
            failed.push(FailedRefresh {
                id,
                error: error.clone(),
            });
            continue;
        }
        match list_plugins(&client, &spec, &host).await {
            Ok(listing) => {
                STATE
                    .db
                    .write_outside_catalog(|db| {
                        store_listed(db, repository, &StoredListing::of(&listing))
                    })
                    .await?;
            }
            Err(error) => failed.push(FailedRefresh {
                id,
                error: update_failure(error, &mut limited_hosts),
            }),
        }
    }
    Ok(RefreshReport {
        repositories: list_repositories(true).await?,
        failed,
    })
}

/// Forgets a subscription. Plugins installed from it stay on disk and
/// remain individually updatable through their source records.
pub(crate) async fn remove_repository(repository_id: &str) -> Result<(), PluginRepoError> {
    STATE
        .db
        .write_outside_catalog(|db| -> Result<(), PluginRepoError> {
            let record = repo_db::get_by_id(db, repository_id)
                .map_err(PluginRepoError::Internal)?
                .ok_or_else(|| {
                    PluginRepoError::NotFound(format!("repository not found: {repository_id}"))
                })?;
            let db_id = record.db_id.expect("loaded repository has db_id");
            repo_db::remove(db, db_id).map_err(PluginRepoError::Internal)?;
            Ok(())
        })
        .await
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or_default()
}

fn now_rfc3339() -> String {
    time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc,
        Mutex,
        atomic::AtomicBool,
    };

    use axum::response::IntoResponse;

    use harmony_core::plugin::PLUGIN_CONFIG_FILENAME;
    use harmony_repository::{
        Forge,
        manifest::SOURCE_RECORD_SCHEMA_VERSION,
    };
    use semver::Version;

    use super::{
        status::{
            InstalledStatus,
            Requirement,
        },
        *,
    };
    use crate::plugins::testing::HOST_REQUIREMENT;

    #[test]
    fn rate_limited_downloads_map_to_unavailable_with_the_forge_wait() {
        let rate_limited = |retry_after| {
            map_resolve_error(ResolveError::Fetch(FetchError::RateLimited(RateLimited {
                host: "forge.example".to_string(),
                url: "https://forge.example/archive.tar.gz".to_string(),
                retry_after,
            })))
        };

        let error = rate_limited(Some(Duration::from_secs(42)));
        let PluginRepoError::Unavailable { retry_after, .. } = &error else {
            panic!("expected unavailable: {error:?}");
        };
        assert_eq!(*retry_after, Some(Duration::from_secs(42)));

        let error = rate_limited(None);
        assert!(
            matches!(
                &error,
                PluginRepoError::Unavailable {
                    retry_after: None,
                    ..
                }
            ),
            "{error:?}"
        );
    }

    #[test]
    fn seeds_official_repository_on_its_default_branch() -> anyhow::Result<()> {
        let mut db = lyra_db::test_db::new_test_db()?;
        seed_default(&mut db)?;
        let repositories = repo_db::list(&db)?;
        assert_eq!(repositories.len(), 1);
        let record = &repositories[0];
        assert_eq!(record.origin, DEFAULT_ORIGIN);
        assert_eq!(record.git_ref, None);
        assert_eq!(record.commit, None);
        assert_eq!(record.refreshed_at_ms, None);
        Ok(())
    }

    #[test]
    fn official_origin_is_the_default_repository_on_its_default_branch() {
        for origin in [
            DEFAULT_ORIGIN,
            "https://git.lyra.pub/lyra/lyra.git?forge=gitlab",
            "https://GIT.lyra.pub/LYRA/Lyra?forge=gitlab",
            "https://git.lyra.pub/lyra/LYRA.git?forge=GitLab",
        ] {
            assert!(is_official_origin(origin, None), "{origin}");
        }
        for (origin, git_ref) in [
            ("http://git.lyra.pub/lyra/lyra?forge=gitlab", None),
            ("https://git.lyra.pub/lyra/lyra?forge=gitea", None),
            ("https://git.lyra.pub/lyra/lyra?forge=github", None),
            ("https://git.lyra.pub/lyra/lyra", None),
            (DEFAULT_ORIGIN, Some("main")),
            (DEFAULT_ORIGIN, Some("refs/heads/main")),
            (DEFAULT_ORIGIN, Some("v1")),
            (DEFAULT_ORIGIN, Some("")),
            ("https://git.lyra.pub/lyra/lyra?forge=gitlab&ref=main", None),
            (
                "https://git.lyra.pub/lyra/lyra/-/tree/main?forge=gitlab",
                None,
            ),
            ("not a url", None),
            ("", None),
            ("ssh://git@git.lyra.pub/lyra/lyra?forge=gitlab", None),
            ("https://git.lyra.pub/lyra?forge=gitlab", None),
            ("https://git.lyra.pub:8443/lyra/lyra?forge=gitlab", None),
            (
                "https://git.lyra.pub.example.org/lyra/lyra?forge=gitlab",
                None,
            ),
            ("https://example.org/lyra/lyra?forge=gitlab", None),
            ("https://git.lyra.pub/lyra/other?forge=gitlab", None),
            ("https://git.lyra.pub/fork/lyra?forge=gitlab", None),
            ("https://git.lyra.pub/group/lyra/lyra?forge=gitlab", None),
        ] {
            assert!(!is_official_origin(origin, git_ref), "{origin} {git_ref:?}");
        }
    }

    #[test]
    fn official_installs_are_held_in_the_official_repository_on_its_default_branch() {
        let official = || SourceRecord {
            origin: DEFAULT_ORIGIN.into(),
            forge: Forge::GitLab,
            subpath: Some("plugins/musicbrainz".into()),
            ..record("1.0.0")
        };
        assert!(is_official_install(&official()));
        assert!(!is_official_install(&SourceRecord {
            via_repository: Some("https://github.com/o/index".into()),
            ..official()
        }));
        assert!(!is_official_install(&SourceRecord {
            git_ref: Some("v1".into()),
            pinned: true,
            ..official()
        }));
        assert!(!is_official_install(&SourceRecord {
            git_ref: Some("main".into()),
            ..official()
        }));
        assert!(!is_official_install(&SourceRecord {
            origin: "https://github.com/o/r".into(),
            forge: Forge::GitHub,
            via_repository: Some(DEFAULT_ORIGIN.into()),
            ..official()
        }));
        assert!(!is_official_install(&SourceRecord {
            origin: "not a url".into(),
            ..official()
        }));
    }

    #[test]
    fn default_catalog_lists_all_shipped_plugin_manifests() -> anyhow::Result<()> {
        use std::collections::BTreeSet;
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap();
        let catalog = harmony_repository::RepositoryManifest::parse(
            include_str!("../../../../repository.json"),
            None,
        )?;
        let listed = catalog
            .entries
            .into_iter()
            .map(|entry| {
                let harmony_repository::RepositoryEntry::Path { path } = entry else {
                    panic!("official plugins should live in this repository");
                };
                assert!(root.join(&path).join("plugin.json").is_file());
                path
            })
            .collect::<BTreeSet<_>>();
        let shipped = std::fs::read_dir(root.join("plugins"))?
            .map(|entry| entry.map(|entry| entry.path()))
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .filter(|path| path.join("plugin.json").is_file())
            .map(|path| {
                path.strip_prefix(root)
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .to_string()
            })
            .collect::<BTreeSet<_>>();
        assert_eq!(listed, shipped);
        Ok(())
    }

    #[test]
    fn shipped_manifests_require_exactly_this_server_version() -> anyhow::Result<()> {
        let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap();
        let mut manifests = Vec::new();
        for entry in std::fs::read_dir(root.join("plugins"))? {
            let manifest = entry?.path().join("plugin.json");
            if manifest.is_file() {
                manifests.push(manifest);
            }
        }
        for manifest in manifests {
            let json: serde_json::Value = serde_json::from_slice(&std::fs::read(&manifest)?)?;
            assert_eq!(
                json["lyra"].as_str(),
                Some(env!("CARGO_PKG_VERSION")),
                "{} must require the server version exactly",
                manifest.display()
            );
        }
        Ok(())
    }

    #[test]
    fn shipped_release_index_parses() -> anyhow::Result<()> {
        let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap()
            .join(harmony_repository::releases::RELEASE_INDEX_FILENAME);
        if path.is_file() {
            harmony_repository::ReleaseIndex::parse(
                &std::fs::read(&path)?,
                &crate::plugins::plugin_host(),
            )?;
        }
        Ok(())
    }

    /// The status of `plugin_id` alone, as [`installed_statuses`] reports
    /// it.
    pub(super) fn installed_status(
        plugin_id: &str,
        record: &SourceRecord,
        subscriptions: &[Subscription],
        installed: &[PluginManifest],
    ) -> InstalledStatus {
        installed_statuses(
            &[(plugin_id.to_string(), record.clone())],
            subscriptions,
            installed,
        )
        .remove(plugin_id)
        .expect("a status per record")
    }

    fn record(version: &str) -> SourceRecord {
        SourceRecord {
            schema_version: SOURCE_RECORD_SCHEMA_VERSION,
            origin: "https://github.com/o/r".into(),
            forge: Forge::GitHub,
            git_ref: None,
            version: Version::parse(version).expect("test version"),
            commit: "a".repeat(40),
            pinned: false,
            subpath: None,
            via_repository: None,
            installed_at: None,
            installed_automatically: false,
        }
    }

    fn store_record(dir: &Path, version: &str) -> anyhow::Result<()> {
        std::fs::create_dir_all(dir)?;
        record(version).store(dir)?;
        Ok(())
    }

    #[test]
    fn load_managed_record_distinguishes_missing_local_and_managed() -> anyhow::Result<()> {
        let plugins_dir = tempfile::TempDir::new()?;
        std::fs::create_dir(plugins_dir.path().join("local"))?;
        store_record(&plugins_dir.path().join("managed"), "1.0.0")?;

        assert!(matches!(
            load_managed_record(plugins_dir.path(), "bad id"),
            Err(PluginRepoError::BadRequest(_))
        ));
        assert!(matches!(
            load_managed_record(plugins_dir.path(), "missing"),
            Err(PluginRepoError::NotFound(_))
        ));
        assert!(matches!(
            load_managed_record(plugins_dir.path(), "local"),
            Err(PluginRepoError::Conflict(_))
        ));
        let record = load_managed_record(plugins_dir.path(), "managed")?;
        assert_eq!(record.origin, "https://github.com/o/r");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn updates_hold_releases_adding_scopes_until_their_commit_is_approved()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        STATE.db.write(|db| lyra_db::server::ensure(db)).await?;
        let mut scoped: serde_json::Value = serde_json::from_str(&changed_at(HOST_REQUIREMENT))?;
        scoped["scopes"] = serde_json::json!(["lyra.metadata"]);
        let forge = catalog_forge(HOST_REQUIREMENT, HOST_REQUIREMENT, scoped.to_string()).await?;
        let plugins_dir = tempfile::TempDir::new()?;
        install_records(plugins_dir.path(), &forge.origin, &[("changed", "1.0.0")])?;
        subscribe(&forge.origin, &[]).await?;
        let r2 = "2".repeat(40);
        let reached = |hold: &Hold| match hold {
            Hold::AddsReach { gains } => gains
                .iter()
                .map(|(id, gain)| (id.clone(), gain.growth.scopes.clone()))
                .collect::<Vec<_>>(),
            hold => panic!("held for its scopes: {hold:?}"),
        };
        let adds = vec![(
            "changed".to_string(),
            BTreeSet::from(["lyra.metadata".to_string()]),
        )];

        let report = update_plugins_in(plugins_dir.path(), UpdateSelection::All).await?;
        let [held] = &report.held[..] else {
            panic!("expected one held plugin: {report:?}");
        };
        assert_eq!(
            (held.id.as_str(), reached(&held.hold)),
            ("changed", adds.clone())
        );
        assert_eq!(held.release.commit, r2);
        assert!(report.updated.is_empty() && forge.downloads().is_empty());
        let record = load_managed_record(plugins_dir.path(), "changed")?;
        let status = installed_status(
            "changed",
            &record,
            &list_subscriptions().await?,
            &installed_manifests(plugins_dir.path()),
        );
        assert_eq!(status.status, UpdateStatus::UpdateAvailable);
        assert_eq!(status.hold.as_ref().map(reached), Some(adds));
        assert_eq!(
            status.offered.map(|offered| offered.commit),
            Some(r2.clone())
        );

        let stale = [approved("changed", "1", &scoped.to_string())];
        let report = update_plugins_in(
            plugins_dir.path(),
            UpdateSelection::Approved(&stale, Risk::High),
        )
        .await?;
        let [failed] = &report.failed[..] else {
            panic!("expected one failure: {report:?}");
        };
        assert!(
            failed.error.contains("changed since its status"),
            "{failed:?}"
        );

        let edited = [approved("changed", "2", &changed_at(HOST_REQUIREMENT))];
        let report = update_plugins_in(
            plugins_dir.path(),
            UpdateSelection::Approved(&edited, Risk::High),
        )
        .await?;
        let [failed] = &report.failed[..] else {
            panic!("expected one failure: {report:?}");
        };
        assert_eq!(
            failed.error,
            format!(
                "plugin 'changed' changed since its status: the release at commit {r2} is \
                 offered with another plugin.json now"
            )
        );
        assert!(report.updated.is_empty() && forge.downloads().is_empty());

        let approved = [approved("changed", "2", &scoped.to_string())];
        let report = update_plugins_in(
            plugins_dir.path(),
            UpdateSelection::Approved(&approved, Risk::High),
        )
        .await?;
        assert!(report.failed.is_empty(), "{report:?}");
        let updated: Vec<_> = report.updated.iter().map(|u| u.version.as_str()).collect();
        assert_eq!(updated, ["2.0.0"]);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn updates_replace_installs_refused_for_the_server_with_a_release_of_their_version()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        STATE.db.write(|db| lyra_db::server::ensure(db)).await?;
        let mut scoped: serde_json::Value =
            serde_json::from_str(&manifest_json("changed", "1.0.0", HOST_REQUIREMENT))?;
        scoped["scopes"] = serde_json::json!(["lyra.metadata"]);
        let forge = catalog_forge(HOST_REQUIREMENT, HOST_REQUIREMENT, scoped.to_string()).await?;
        let plugins_dir = tempfile::TempDir::new()?;
        install_records(plugins_dir.path(), &forge.origin, &[("changed", "1.0.0")])?;
        subscribe(&forge.origin, &[]).await?;
        let r2 = "2".repeat(40);

        let report = update_plugins_in(plugins_dir.path(), UpdateSelection::All).await?;
        assert_eq!(report.up_to_date, ["changed"], "{report:?}");
        assert!(forge.downloads().is_empty());

        std::fs::write(
            plugins_dir
                .path()
                .join("changed")
                .join(PLUGIN_CONFIG_FILENAME),
            manifest_json("changed", "1.0.0", ANOTHER_SERVER),
        )?;
        let report = update_plugins_in(plugins_dir.path(), UpdateSelection::All).await?;
        let [held] = &report.held[..] else {
            panic!("expected one held plugin: {report:?}");
        };
        assert!(
            matches!(held.hold, Hold::AddsReach { .. }),
            "{:?}",
            held.hold
        );
        assert_eq!(held.release.commit, r2);
        assert!(report.updated.is_empty() && forge.downloads().is_empty());

        let approved = [approved("changed", "2", &scoped.to_string())];
        let report = update_plugins_in(
            plugins_dir.path(),
            UpdateSelection::Approved(&approved, Risk::High),
        )
        .await?;
        assert!(report.failed.is_empty(), "{report:?}");
        let updated: Vec<_> = report.updated.iter().map(|u| u.version.as_str()).collect();
        assert_eq!(updated, ["1.0.0"]);
        let record = load_managed_record(plugins_dir.path(), "changed")?;
        assert_eq!((record.version, record.commit), (Version::new(1, 0, 0), r2));
        let report = update_plugins_in(plugins_dir.path(), UpdateSelection::All).await?;
        assert_eq!(report.up_to_date, ["changed"], "{report:?}");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn approving_an_update_to_high_risk_needs_an_approver_who_may_grant_it()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        STATE.db.write(|db| lyra_db::server::ensure(db)).await?;
        let mut exposing: serde_json::Value = serde_json::from_str(&changed_at(HOST_REQUIREMENT))?;
        exposing["scopes"] = serde_json::json!(["lyra.api"]);
        let forge = catalog_forge(HOST_REQUIREMENT, HOST_REQUIREMENT, exposing.to_string()).await?;
        let plugins_dir = tempfile::TempDir::new()?;
        install_records(plugins_dir.path(), &forge.origin, &[("changed", "1.0.0")])?;
        subscribe(&forge.origin, &[]).await?;
        let approved = [approved("changed", "2", &exposing.to_string())];

        let error = update_plugins_in(
            plugins_dir.path(),
            UpdateSelection::Approved(&approved, Risk::Elevated),
        )
        .await
        .expect_err("growth to high risk is beyond the approver");
        assert!(
            matches!(error, PluginRepoError::BeyondApproval(Risk::High)),
            "{error:?}"
        );
        assert!(forge.downloads().is_empty());

        let report = update_plugins_in(
            plugins_dir.path(),
            UpdateSelection::Approved(&approved, Risk::High),
        )
        .await?;
        let updated: Vec<_> = report.updated.iter().map(|u| u.version.as_str()).collect();
        assert_eq!(updated, ["2.0.0"], "{report:?}");
        Ok(())
    }

    /// `id`'s installed `plugin.json`, as `manifest` at `version`.
    fn rewrite_installed(
        plugins_dir: &Path,
        id: &str,
        version: &str,
        manifest: &serde_json::Value,
    ) -> anyhow::Result<()> {
        let mut manifest = manifest.clone();
        manifest["version"] = version.into();
        std::fs::write(
            plugins_dir.join(id).join(PLUGIN_CONFIG_FILENAME),
            manifest.to_string(),
        )?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn approval_judges_only_the_updates_that_are_not_held() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        STATE.db.write(|db| lyra_db::server::ensure(db)).await?;
        let mut exposing: serde_json::Value = serde_json::from_str(&changed_at(HOST_REQUIREMENT))?;
        exposing["scopes"] = serde_json::json!(["lyra.api"]);
        let same = manifest_json("same", "1.1.0", HOST_REQUIREMENT);
        let forge = catalog_forge_with_same(same.clone(), exposing.to_string()).await?;
        let plugins_dir = tempfile::TempDir::new()?;
        install_records(
            plugins_dir.path(),
            &forge.origin,
            &[("changed", "1.0.0"), ("same", "1.0.0")],
        )?;
        install_dependent(plugins_dir.path(), "^1")?;
        subscribe(&forge.origin, &[]).await?;
        let approved = [
            approved("changed", "2", &exposing.to_string()),
            approved("same", "2", &same),
        ];

        let report = update_plugins_in(
            plugins_dir.path(),
            UpdateSelection::Approved(&approved, Risk::Elevated),
        )
        .await?;

        let [held] = &report.held[..] else {
            panic!("expected one held plugin: {report:?}");
        };
        assert!(
            held.id == "changed" && matches!(held.hold, Hold::BreaksDependents { .. }),
            "{held:?}"
        );
        let updated: Vec<_> = report
            .updated
            .iter()
            .map(|plugin| (plugin.id.as_str(), plugin.version.as_str()))
            .collect();
        assert_eq!(updated, [("same", "1.1.0")], "{report:?}");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn updates_whose_partner_fails_to_stage_are_judged_again_without_it() -> anyhow::Result<()>
    {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        STATE.db.write(|db| lyra_db::server::ensure(db)).await?;
        // `changed` reaches `lyra.api` through `same`, whose update drops it, so the two
        // together leave `changed` reaching `lyra.tags` alone.
        let mut changed: serde_json::Value = serde_json::from_str(&with_dependencies(
            &changed_at(HOST_REQUIREMENT),
            &[("same", "^1")],
        )?)?;
        let installed_changed = changed.clone();
        changed["scopes"] = serde_json::json!(["lyra.tags"]);
        let same = manifest_json("same", "1.1.0", HOST_REQUIREMENT);
        let mut installed_same: serde_json::Value = serde_json::from_str(&same)?;
        installed_same["scopes"] = serde_json::json!(["lyra.api"]);
        let forge = catalog_forge_with_same(same.clone(), changed.to_string()).await?;
        let plugins_dir = tempfile::TempDir::new()?;
        install_records(
            plugins_dir.path(),
            &forge.origin,
            &[("changed", "1.0.0"), ("same", "1.0.0")],
        )?;
        rewrite_installed(plugins_dir.path(), "changed", "1.0.0", &installed_changed)?;
        rewrite_installed(plugins_dir.path(), "same", "1.0.0", &installed_same)?;
        // A directory differing from `same` only in case keeps its update from staging.
        std::fs::create_dir(plugins_dir.path().join("SAME"))?;
        subscribe(&forge.origin, &[]).await?;
        let approved = [
            approved("changed", "2", &changed.to_string()),
            approved("same", "2", &same),
        ];

        let report = update_plugins_in(
            plugins_dir.path(),
            UpdateSelection::Approved(&approved, Risk::Elevated),
        )
        .await?;

        assert!(report.updated.is_empty(), "{report:?}");
        let failed: HashMap<&str, &str> = report
            .failed
            .iter()
            .map(|failed| (failed.id.as_str(), failed.error.as_str()))
            .collect();
        assert_eq!(
            failed.get("changed").copied(),
            Some(
                PluginRepoError::BeyondApproval(Risk::High)
                    .to_string()
                    .as_str()
            ),
            "{report:?}"
        );
        assert!(failed.contains_key("same"), "{report:?}");
        let installed: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(
            plugins_dir
                .path()
                .join("changed")
                .join(PLUGIN_CONFIG_FILENAME),
        )?)?;
        assert_eq!(installed["version"], "1.0.0");
        let mut entries: Vec<_> = std::fs::read_dir(plugins_dir.path())?
            .map(|entry| Ok(entry?.file_name().to_string_lossy().into_owned()))
            .collect::<anyhow::Result<_>>()?;
        entries.sort();
        assert_eq!(
            entries,
            ["SAME", "changed", "same"],
            "no staged copy is left"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn approved_updates_fail_when_the_offer_is_no_longer_the_approved_release()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        STATE.db.write(|db| lyra_db::server::ensure(db)).await?;
        let forge = catalog_forge(
            HOST_REQUIREMENT,
            HOST_REQUIREMENT,
            changed_at(HOST_REQUIREMENT),
        )
        .await?;
        let plugins_dir = tempfile::TempDir::new()?;
        install_records(plugins_dir.path(), &forge.origin, &[("changed", "2.0.0")])?;
        let r2 = "2".repeat(40);

        let approved = [approved(
            "changed",
            "4",
            &manifest_json("changed", "3.0.0", HOST_REQUIREMENT),
        )];
        let report = update_plugins_in(
            plugins_dir.path(),
            UpdateSelection::Approved(&approved, Risk::High),
        )
        .await?;
        let failed: Vec<_> = report
            .failed
            .iter()
            .map(|failed| (failed.id.as_str(), failed.error.clone()))
            .collect();
        assert_eq!(
            failed,
            [(
                "changed",
                format!(
                    "plugin 'changed' changed since its status: it showed the release at commit \
                     {}, but 2.0.0 at commit {r2} is offered now",
                    "4".repeat(40)
                )
            )]
        );
        assert!(report.up_to_date.is_empty(), "{report:?}");
        assert!(forge.downloads().is_empty(), "{:?}", forge.downloads());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn updates_breaking_an_installed_dependent_are_held_even_when_approved()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        STATE.db.write(|db| lyra_db::server::ensure(db)).await?;
        let forge = catalog_forge(
            HOST_REQUIREMENT,
            HOST_REQUIREMENT,
            changed_at(HOST_REQUIREMENT),
        )
        .await?;
        let plugins_dir = tempfile::TempDir::new()?;
        install_records(plugins_dir.path(), &forge.origin, &[("changed", "1.0.0")])?;
        install_dependent(plugins_dir.path(), "1")?;
        let breaks = Hold::BreaksDependents {
            dependents: vec![Requirement {
                id: "dependent".into(),
                requires: "^1".into(),
            }],
        };

        let approved = [approved("changed", "2", &changed_at(HOST_REQUIREMENT))];
        for selection in [
            UpdateSelection::All,
            UpdateSelection::Approved(&approved, Risk::High),
        ] {
            let report = update_plugins_in(plugins_dir.path(), selection).await?;
            let held: Vec<_> = report
                .held
                .iter()
                .map(|plugin| (plugin.id.as_str(), &plugin.hold))
                .collect();
            assert_eq!(held, [("changed", &breaks)], "{selection:?}");
            assert!(report.updated.is_empty(), "{report:?}");
        }
        assert!(forge.downloads().is_empty(), "{:?}", forge.downloads());
        Ok(())
    }

    /// Installs the local plugin `dependent`, which depends on `changed`
    /// at `requires`.
    pub(super) fn install_dependent(plugins_dir: &Path, requires: &str) -> anyhow::Result<()> {
        let dir = plugins_dir.join("dependent");
        std::fs::create_dir_all(&dir)?;
        let manifest = with_dependencies(
            &manifest_json("dependent", "1.0.0", HOST_REQUIREMENT),
            &[("changed", requires)],
        )?;
        std::fs::write(dir.join(PLUGIN_CONFIG_FILENAME), manifest)?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn updates_are_held_for_scopes_they_would_let_installed_dependents_reach()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        STATE.db.write(|db| lyra_db::server::ensure(db)).await?;
        let mut scoped: serde_json::Value = serde_json::from_str(&changed_at(HOST_REQUIREMENT))?;
        scoped["scopes"] = serde_json::json!(["lyra.metadata"]);
        let forge = catalog_forge(HOST_REQUIREMENT, HOST_REQUIREMENT, scoped.to_string()).await?;
        let plugins_dir = tempfile::TempDir::new()?;
        install_records(plugins_dir.path(), &forge.origin, &[("changed", "1.0.0")])?;
        install_dependent(plugins_dir.path(), "*")?;
        subscribe(&forge.origin, &[]).await?;

        let report = update_plugins_in(plugins_dir.path(), UpdateSelection::All).await?;

        let [held] = &report.held[..] else {
            panic!("expected one held plugin: {report:?}");
        };
        let Hold::AddsReach { gains } = &held.hold else {
            panic!("held for its scopes: {held:?}");
        };
        let reached: Vec<_> = gains
            .iter()
            .map(|(id, gain)| (id.as_str(), gain.growth.scopes.clone()))
            .collect();
        let metadata = BTreeSet::from(["lyra.metadata".to_string()]);
        assert_eq!(
            reached,
            [("changed", metadata.clone()), ("dependent", metadata)]
        );
        assert!(report.updated.is_empty() && forge.downloads().is_empty());
        Ok(())
    }

    /// The `plugin.json` `manifest`, depending on each `(id, requirement)`.
    fn with_dependencies(manifest: &str, dependencies: &[(&str, &str)]) -> anyhow::Result<String> {
        let mut manifest: serde_json::Value = serde_json::from_str(manifest)?;
        manifest["dependencies"] = dependencies
            .iter()
            .map(|(id, requires)| (id.to_string(), serde_json::json!(requires)))
            .collect();
        Ok(manifest.to_string())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn updates_needing_a_plugin_that_is_not_installed_are_held() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        STATE.db.write(|db| lyra_db::server::ensure(db)).await?;
        let needs = with_dependencies(&changed_at(HOST_REQUIREMENT), &[("missing", "1")])?;
        let forge = catalog_forge(HOST_REQUIREMENT, HOST_REQUIREMENT, needs).await?;
        let plugins_dir = tempfile::TempDir::new()?;
        install_records(plugins_dir.path(), &forge.origin, &[("changed", "1.0.0")])?;
        subscribe(&forge.origin, &[]).await?;

        let report = update_plugins_in(plugins_dir.path(), UpdateSelection::All).await?;

        let held: Vec<_> = report
            .held
            .iter()
            .map(|plugin| (plugin.id.as_str(), &plugin.hold))
            .collect();
        let unmet = Hold::UnmetDependencies {
            dependencies: vec![Requirement {
                id: "missing".into(),
                requires: "^1".into(),
            }],
        };
        assert_eq!(held, [("changed", &unmet)]);
        assert!(forge.downloads().is_empty(), "{:?}", forge.downloads());
        let record = load_managed_record(plugins_dir.path(), "changed")?;
        let status = installed_status(
            "changed",
            &record,
            &list_subscriptions().await?,
            &installed_manifests(plugins_dir.path()),
        );
        assert_eq!(status.hold, Some(unmet));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn updates_needing_a_release_that_failed_to_download_are_held() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        STATE.db.write(|db| lyra_db::server::ensure(db)).await?;
        let needs = with_dependencies(&changed_at(HOST_REQUIREMENT), &[("same", "^2")])?;
        let needing = catalog_forge(HOST_REQUIREMENT, HOST_REQUIREMENT, needs).await?;
        let needed = catalog_forge_with_same(
            manifest_json("same", "2.0.0", HOST_REQUIREMENT),
            manifest_json("changed", "1.0.0", HOST_REQUIREMENT),
        )
        .await?;
        needed.fail_downloads();
        let plugins_dir = tempfile::TempDir::new()?;
        install_records(plugins_dir.path(), &needing.origin, &[("changed", "1.0.0")])?;
        install_records(plugins_dir.path(), &needed.origin, &[("same", "1.0.0")])?;

        let report = update_plugins_in(plugins_dir.path(), UpdateSelection::All).await?;

        let failed: Vec<_> = report
            .failed
            .iter()
            .map(|plugin| plugin.id.as_str())
            .collect();
        assert_eq!(failed, ["same"], "{report:?}");
        let held: Vec<_> = report
            .held
            .iter()
            .map(|plugin| (plugin.id.as_str(), &plugin.hold))
            .collect();
        let unmet = Hold::UnmetDependencies {
            dependencies: vec![Requirement {
                id: "same".into(),
                requires: "^2".into(),
            }],
        };
        assert_eq!(held, [("changed", &unmet)], "{report:?}");
        assert!(report.updated.is_empty(), "{report:?}");
        assert_eq!(
            load_managed_record(plugins_dir.path(), "changed")?.version,
            Version::new(1, 0, 0)
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn reinstalls_breaking_an_installed_dependent_are_held() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        let forge = catalog_forge(
            HOST_REQUIREMENT,
            HOST_REQUIREMENT,
            changed_at(HOST_REQUIREMENT),
        )
        .await?;
        let plugins_dir = tempfile::TempDir::new()?;
        install_records(plugins_dir.path(), &forge.origin, &[("changed", "1.0.0")])?;
        install_dependent(plugins_dir.path(), "1")?;

        let report = install_to_disk(
            &forge.origin,
            None,
            Selection::Previewed(
                &[
                    previewed("changed", "2", &changed_at(HOST_REQUIREMENT)),
                    previewed("same", "2", &same_manifest()),
                ],
                Risk::High,
            ),
            &server_build(),
            plugins_dir.path(),
        )
        .await?;

        let installed: Vec<_> = report
            .installed
            .iter()
            .map(|plugin| plugin.id.as_str())
            .collect();
        assert_eq!(installed, ["same"], "{report:?}");
        let [held] = &report.held[..] else {
            panic!("expected one held plugin: {report:?}");
        };
        assert_eq!(held.id, "changed");
        assert!(
            matches!(&held.hold, Hold::BreaksDependents { dependents } if dependents[0].id == "dependent"),
            "{held:?}"
        );
        assert_eq!(
            load_managed_record(plugins_dir.path(), "changed")?.version,
            Version::new(1, 0, 0)
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn update_plugins_reports_pinned_plugins_up_to_date_without_resolving()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        let plugins_dir = tempfile::TempDir::new()?;
        let dir = plugins_dir.path().join("pinned");
        std::fs::create_dir_all(&dir)?;
        let mut pinned = record("1.0.0");
        pinned.origin = "http://127.0.0.1:9/o/r".into();
        pinned.git_ref = Some("v1.0.0".into());
        pinned.pinned = true;
        pinned.store(&dir)?;

        let report = update_plugins_in(plugins_dir.path(), UpdateSelection::All).await?;

        assert!(report.updated.is_empty());
        assert!(report.failed.is_empty());
        assert_eq!(report.up_to_date, vec!["pinned".to_string()]);
        Ok(())
    }

    /// The commit the test catalog's `main` branch is at.
    fn tip() -> String {
        "f".repeat(40)
    }

    pub(super) fn manifest_json(id: &str, version: &str, lyra: &str) -> String {
        serde_json::json!({
            "schema_version": 1,
            "id": id,
            "name": id,
            "version": version,
            "lyra": lyra,
            "description": "",
            "entrypoint": "init.luau",
            "scopes": [],
        })
        .to_string()
    }

    /// A `versions.json` listing each `(commit, lyra)` release, newest
    /// first.
    fn versions_json(releases: &[(&str, &str)]) -> String {
        let releases: Vec<_> = releases
            .iter()
            .map(|(commit, lyra)| serde_json::json!({ "commit": commit, "lyra": lyra }))
            .collect();
        serde_json::Value::Array(releases).to_string()
    }

    fn targz(files: &[(String, String)]) -> anyhow::Result<Vec<u8>> {
        let mut archive = tar::Builder::new(flate2::write::GzEncoder::new(
            Vec::new(),
            flate2::Compression::default(),
        ));
        for (path, content) in files {
            let mut header = tar::Header::new_gnu();
            header.set_size(content.len() as u64);
            header.set_mode(0o644);
            archive.append_data(&mut header, format!("repo/{path}"), content.as_bytes())?;
        }
        Ok(archive.into_inner()?.finish()?)
    }

    /// The requests a [`TestForge`] recorded, whether it fails downloads,
    /// and the gate its `versions.json` reads wait on.
    type ForgeState = (
        Arc<Mutex<Vec<String>>>,
        Arc<AtomicBool>,
        Arc<tokio::sync::Mutex<()>>,
    );

    /// A Gitea-style forge whose `o/r` default branch `main` is at [`tip`],
    /// serving `files` there as raw files and each `(commit, files)` release
    /// as raw files and an archive. Every request is recorded.
    pub(super) struct TestForge {
        pub(super) origin: String,
        requests: Arc<Mutex<Vec<String>>>,
        failing_downloads: Arc<AtomicBool>,
        /// Held to stall every `versions.json` read until it is released.
        gate: Arc<tokio::sync::Mutex<()>>,
    }

    impl TestForge {
        async fn start(
            files: Vec<(String, String)>,
            releases: Vec<(String, Vec<(String, String)>)>,
        ) -> anyhow::Result<Self> {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let origin = format!("http://{}/o/r", listener.local_addr()?);
            let requests = Arc::new(Mutex::new(Vec::new()));
            let failing_downloads = Arc::new(AtomicBool::new(false));
            let gate = Arc::new(tokio::sync::Mutex::new(()));
            let mut router = axum::Router::new()
                .route(
                    "/api/v1/repos/o/r",
                    axum::routing::get(|| async {
                        axum::Json(serde_json::json!({ "default_branch": "main" }))
                    }),
                )
                .route(
                    "/api/v1/repos/o/r/git/commits/main",
                    axum::routing::get(|| async {
                        axum::Json(serde_json::json!({ "sha": tip() }))
                    }),
                );
            for (path, content) in files {
                router = router.route(
                    &format!("/o/r/raw/commit/{}/{path}", tip()),
                    axum::routing::get(move || async move { content }),
                );
            }
            for (commit, files) in releases {
                let archive = targz(&files)?;
                for (path, content) in files {
                    router = router.route(
                        &format!("/o/r/raw/commit/{commit}/{path}"),
                        axum::routing::get(move || async move { content }),
                    );
                }
                router = router.route(
                    &format!("/o/r/archive/{commit}.tar.gz"),
                    axum::routing::get(move || async move { archive }),
                );
            }
            let router = router.layer(axum::middleware::from_fn_with_state(
                (requests.clone(), failing_downloads.clone(), gate.clone()),
                async |axum::extract::State((requests, failing_downloads, gate)): axum::extract::State<
                    ForgeState,
                >,
                       request: axum::extract::Request,
                       next: axum::middleware::Next| {
                    let path = request.uri().path().to_string();
                    let fails = path.contains("archive") && failing_downloads.load(Ordering::Relaxed);
                    let gated = path.ends_with("versions.json");
                    requests.lock().unwrap().push(path);
                    if gated {
                        drop(gate.lock().await);
                    }
                    if fails {
                        return axum::http::StatusCode::INTERNAL_SERVER_ERROR.into_response();
                    }
                    next.run(request).await
                },
            ));
            tokio::spawn(async move { axum::serve(listener, router).await });
            Ok(Self {
                origin,
                requests,
                failing_downloads,
                gate,
            })
        }

        /// Fails every archive download from now on.
        fn fail_downloads(&self) {
            self.failing_downloads.store(true, Ordering::Relaxed);
        }

        /// Waits until a `versions.json` read has reached the forge.
        async fn read_releases(&self) {
            while !self
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|path| path.ends_with("versions.json"))
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }

        /// Every archive requested.
        pub(super) fn downloads(&self) -> Vec<String> {
            self.requests
                .lock()
                .unwrap()
                .iter()
                .filter(|path| path.contains("archive"))
                .cloned()
                .collect()
        }
    }

    /// The `o/r` catalog of `plugins/same` and `plugins/changed`, released
    /// at `r2`, which `main` matches, to servers matching `newest_to`, then
    /// at `r1` to those matching `older_to`. `same` is at 1.0.0 in both; `changed` is at
    /// 1.0.0 in `r1`, and in `r2` has the `plugin.json` `changed`.
    pub(super) async fn catalog_forge(
        newest_to: &str,
        older_to: &str,
        changed: String,
    ) -> anyhow::Result<TestForge> {
        let same = manifest_json("same", "1.0.0", HOST_REQUIREMENT);
        catalog_forge_releasing(newest_to, older_to, same, changed).await
    }

    /// [`catalog_forge`] released to this server, with `same` at the
    /// `plugin.json` `same` in both releases.
    async fn catalog_forge_with_same(same: String, changed: String) -> anyhow::Result<TestForge> {
        catalog_forge_releasing(HOST_REQUIREMENT, HOST_REQUIREMENT, same, changed).await
    }

    async fn catalog_forge_releasing(
        newest_to: &str,
        older_to: &str,
        same: String,
        changed: String,
    ) -> anyhow::Result<TestForge> {
        let (r1, r2) = ("1".repeat(40), "2".repeat(40));
        let release = |changed: String| {
            let plugin = |dir: &str, manifest: String| {
                [
                    (format!("plugins/{dir}/plugin.json"), manifest),
                    (format!("plugins/{dir}/init.luau"), "return {}".to_string()),
                ]
            };
            let mut files = vec![(
                "repository.json".to_string(),
                r#"{"schema_version":1,"name":"Catalog","plugins":[{"path":"plugins/same"},{"path":"plugins/changed"}]}"#
                    .to_string(),
            )];
            files.extend(plugin("same", same.clone()));
            files.extend(plugin("changed", changed));
            files
        };
        let newest = release(changed);
        let mut tip = newest.clone();
        tip.push((
            "versions.json".into(),
            versions_json(&[(&r2, newest_to), (&r1, older_to)]),
        ));
        TestForge::start(
            tip,
            vec![
                (
                    r1.clone(),
                    release(manifest_json("changed", "1.0.0", HOST_REQUIREMENT)),
                ),
                (r2.clone(), newest),
            ],
        )
        .await
    }

    /// The `plugin.json` of `changed` 2.0.0, requiring `lyra`.
    pub(super) fn changed_at(lyra: &str) -> String {
        manifest_json("changed", "2.0.0", lyra)
    }

    /// Installs `(id, version)` records from `origin` as path entries.
    pub(super) fn install_records(
        plugins_dir: &Path,
        origin: &str,
        installed: &[(&str, &str)],
    ) -> anyhow::Result<()> {
        for (id, version) in installed {
            let dir = plugins_dir.join(id);
            std::fs::create_dir_all(&dir)?;
            let mut managed = record(version);
            managed.origin = origin.to_string();
            managed.forge = Forge::Gitea;
            managed.subpath = Some(format!("plugins/{id}"));
            managed.store(&dir)?;
            std::fs::write(
                dir.join(PLUGIN_CONFIG_FILENAME),
                manifest_json(id, version, HOST_REQUIREMENT),
            )?;
        }
        Ok(())
    }

    pub(super) async fn subscribe(
        origin: &str,
        entries: &[(&str, &str)],
    ) -> anyhow::Result<agdb::DbId> {
        let entries: Vec<_> = entries
            .iter()
            .map(|(id, version)| repo_db::PluginRepositoryEntry {
                db_id: None,
                plugin_id: id.to_string(),
                subpath: Some(format!("plugins/{id}")),
                source_origin: None,
                name: None,
                description: None,
                version: Some(version.to_string()),
                commit: Some("1".repeat(40)),
                manifest_digest: Some("d".repeat(64)),
                scopes: Some(Vec::new()),
                scope_reasons: None,
                scope_grants: None,
                dependencies: None,
                position: None,
                requires: None,
                error: None,
            })
            .collect();
        STATE
            .db
            .write(|db| {
                repo_db::create(
                    db,
                    &repo_db::PluginRepository {
                        db_id: None,
                        id: "catalog".into(),
                        origin: origin.to_string(),
                        name: "Catalog".into(),
                        description: String::new(),
                        git_ref: None,
                        resolved_ref: None,
                        commit: None,
                        refreshed_at_ms: None,
                    },
                    &entries,
                )
            })
            .await
    }

    async fn stored_versions(
        repository_db_id: agdb::DbId,
    ) -> anyhow::Result<Vec<(String, Option<String>)>> {
        let mut entries: Vec<_> = STATE
            .db
            .read(|db| repo_db::entries(db, repository_db_id))?
            .into_iter()
            .map(|entry| (entry.plugin_id, entry.version))
            .collect();
        entries.sort();
        Ok(entries)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn update_plugins_reinstalls_newer_releases_and_stores_every_offered_one()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        STATE.db.write(|db| lyra_db::server::ensure(db)).await?;
        let forge = catalog_forge(
            HOST_REQUIREMENT,
            HOST_REQUIREMENT,
            changed_at(HOST_REQUIREMENT),
        )
        .await?;
        let plugins_dir = tempfile::TempDir::new()?;
        install_records(
            plugins_dir.path(),
            &forge.origin,
            &[("same", "1.0.0"), ("changed", "1.0.0")],
        )?;
        let repository_db_id =
            subscribe(&forge.origin, &[("same", "0.1.0"), ("changed", "0.1.0")]).await?;

        let report = update_plugins_in(plugins_dir.path(), UpdateSelection::All).await?;

        assert!(report.failed.is_empty(), "{:?}", report.failed);
        assert_eq!(report.up_to_date, ["same"]);
        let updated: Vec<_> = report
            .updated
            .iter()
            .map(|u| (u.id.as_str(), u.version.as_str(), u.commit.as_str()))
            .collect();
        assert_eq!(updated, [("changed", "2.0.0", "2".repeat(40).as_str())]);
        let installed = SourceRecord::load(&plugins_dir.path().join("changed"))?.expect("record");
        assert_eq!(installed.version, Version::new(2, 0, 0));
        assert_eq!(installed.commit, "2".repeat(40));
        assert_eq!(
            forge.downloads(),
            [format!("/o/r/archive/{}.tar.gz", "2".repeat(40))],
            "one archive of the release, for the one newer plugin"
        );
        assert!(
            !plugins_dir.path().join("same").join("init.luau").exists(),
            "a plugin without a newer release is not reinstalled"
        );

        assert_eq!(
            stored_versions(repository_db_id).await?,
            [
                ("changed".into(), Some("2.0.0".into())),
                ("same".into(), Some("1.0.0".into())),
            ]
        );
        Ok(())
    }

    /// `changed` 2.0.0, which newly declares `harmony.http`.
    fn changed_with_http() -> String {
        let mut manifest: serde_json::Value =
            serde_json::from_str(&changed_at(HOST_REQUIREMENT)).expect("manifest");
        manifest["scopes"] =
            serde_json::json!(crate::plugins::testing::scope_entries(&["harmony.http"]));
        manifest.to_string()
    }

    fn write_manifest(plugins_dir: &Path, id: &str, manifest: &serde_json::Value) {
        let dir = plugins_dir.join(id);
        std::fs::create_dir_all(&dir).expect("plugin dir");
        std::fs::write(dir.join("plugin.json"), manifest.to_string()).expect("plugin.json");
        std::fs::write(dir.join("init.luau"), "return {}").expect("init.luau");
    }

    #[tokio::test]
    async fn previews_describe_what_plugins_could_do_and_whom_they_widen() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        let forge = catalog_forge(HOST_REQUIREMENT, HOST_REQUIREMENT, changed_with_http()).await?;
        let plugins_dir = tempfile::TempDir::new()?;
        let mut dependent: serde_json::Value =
            serde_json::from_str(&manifest_json("dependent", "1.0.0", HOST_REQUIREMENT))?;
        dependent["scopes"] = serde_json::json!(["lyra.listens"]);
        dependent["dependencies"] =
            serde_json::json!({ "changed": { "version": "*", "optional": true } });
        write_manifest(plugins_dir.path(), "dependent", &dependent);

        let preview = build_preview(
            &list(&forge.origin, None, &BuildInfo::default()).await?,
            plugins_dir.path(),
        );

        let access = |id: &str| {
            preview
                .plugins
                .iter()
                .find(|plugin| plugin.id == id)
                .and_then(|plugin| plugin.access.clone())
                .expect("previewed with access")
        };
        let changed = access("changed");
        assert_eq!(
            changed
                .effects
                .iter()
                .map(|effect| (effect.effect, effect.plugins()))
                .collect::<Vec<_>>(),
            [(
                crate::plugins::scopes::Effect::Egress,
                BTreeSet::from(["changed"])
            )]
        );
        assert_eq!(changed.risk.risk, crate::plugins::scopes::Risk::Standard);
        assert_eq!(
            changed
                .widens
                .keys()
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["dependent"],
            "installing it lets the installed dependent reach its scopes"
        );
        assert_eq!(
            changed.widens["dependent"].growth.scopes,
            BTreeSet::from(["harmony.http".to_string()])
        );
        assert!(access("same").effects.is_empty());
        Ok(())
    }

    /// `changed` 2.0.0, explaining `harmony.http` with `reason`.
    fn changed_explaining_http(reason: &str) -> anyhow::Result<String> {
        let mut manifest: serde_json::Value = serde_json::from_str(&changed_at(HOST_REQUIREMENT))?;
        manifest["scopes"] = serde_json::json!([{
            "id": "harmony.http",
            "reason": reason,
            "hosts": ["*.example.org", "example.org"],
        }]);
        Ok(manifest.to_string())
    }

    /// The reasons on the effects of `effects`, each with its plugin.
    fn effect_reasons(
        effects: &[crate::plugins::scopes::PluginEffect],
    ) -> Vec<(String, Option<String>)> {
        effects
            .iter()
            .flat_map(|effect| &effect.via)
            .map(|source| (source.plugin.clone(), source.author_reason.clone()))
            .collect()
    }

    /// The hosts on the sources of `effects`, as manifests write them.
    fn effect_hosts(effects: &[crate::plugins::scopes::PluginEffect]) -> Vec<Option<Vec<String>>> {
        effects
            .iter()
            .flat_map(|effect| &effect.via)
            .map(|source| {
                source
                    .hosts
                    .as_ref()
                    .map(|hosts| hosts.iter().map(ToString::to_string).collect())
            })
            .collect()
    }

    #[tokio::test]
    async fn live_and_stored_previews_carry_scope_reasons_and_hosts() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        let forge = catalog_forge(
            HOST_REQUIREMENT,
            HOST_REQUIREMENT,
            changed_explaining_http("Fetches things.")?,
        )
        .await?;
        let plugins_dir = tempfile::TempDir::new()?;
        let listing = list(&forge.origin, None, &BuildInfo::default()).await?;
        let expected = (
            vec![("changed".to_string(), Some("Fetches things.".to_string()))],
            vec![Some(vec![
                "*.example.org".to_string(),
                "example.org".to_string(),
            ])],
        );
        let reasons = |plugins: &[PluginPreview]| {
            let changed = plugins
                .iter()
                .find(|plugin| plugin.id == "changed")
                .and_then(|plugin| plugin.access.as_ref())
                .expect("previewed with access");
            (
                effect_reasons(&changed.effects),
                effect_hosts(&changed.effects),
            )
        };

        assert_eq!(
            reasons(&build_preview(&listing, plugins_dir.path()).plugins),
            expected,
            "live preview"
        );

        let repository_db_id = subscribe(&forge.origin, &[]).await?;
        let stored = StoredListing::of(&listing);
        let repository = STATE
            .db
            .read(|db| repo_db::get_by_id(db, "catalog"))?
            .expect("just subscribed");
        STATE
            .db
            .write(|db| store_listed(db, repository, &stored))
            .await?;
        let entries = STATE.db.read(|db| repo_db::entries(db, repository_db_id))?;
        assert_eq!(
            reasons(&catalog_plugins(
                &entries,
                &forge.origin,
                None,
                plugins_dir.path(),
                &[],
            )),
            expected,
            "stored preview"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn held_updates_show_the_reasons_of_the_release_they_would_install() -> anyhow::Result<()>
    {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        STATE.db.write(|db| lyra_db::server::ensure(db)).await?;
        let forge = catalog_forge(
            HOST_REQUIREMENT,
            HOST_REQUIREMENT,
            changed_explaining_http("Fetches things.")?,
        )
        .await?;
        let plugins_dir = tempfile::TempDir::new()?;
        install_records(plugins_dir.path(), &forge.origin, &[("changed", "1.0.0")])?;
        subscribe(&forge.origin, &[]).await?;
        let expected = vec![("changed".to_string(), Some("Fetches things.".to_string()))];
        let held_reasons = |held: &HeldPlugin| {
            let Hold::AddsReach { gains } = &held.hold else {
                panic!("held for its scopes: {held:?}");
            };
            effect_reasons(&gains["changed"].effects)
        };

        let report = update_plugins_in(plugins_dir.path(), UpdateSelection::All).await?;
        let [held] = &report.held[..] else {
            panic!("expected one held plugin: {report:?}");
        };
        assert_eq!(held_reasons(held), expected, "judged from the listing");
        let Hold::AddsReach { gains } = &held.hold else {
            unreachable!();
        };
        assert_eq!(
            gained_hosts(&gains["changed"].growth)
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>(),
            ["*.example.org", "example.org"],
            "a newly reached HTTP scope gains every host it lists"
        );

        let client = http_client(&BuildInfo::default())?;
        let listing = list(&forge.origin, None, &BuildInfo::default()).await?;
        let resolved = resolve_listed(
            &client,
            listing,
            Some(&["changed".to_string()]),
            &crate::plugins::plugin_host(),
            &UnpackBudget::new(),
        )
        .await
        .map_err(map_resolve_error)?;
        let [candidate] = &resolved.candidates[..] else {
            panic!("expected one downloaded candidate");
        };
        let outcome = install_together(
            vec![PendingInstall {
                candidate,
                approved: false,
            }],
            plugins_dir.path(),
            InstalledBy::Request,
            Risk::Standard,
        );
        let [held] = &outcome.held[..] else {
            panic!("expected the download to be held");
        };
        assert_eq!(held_reasons(held), expected, "judged after downloading");
        Ok(())
    }

    #[tokio::test]
    async fn previews_count_offered_dependencies_that_replace_installed_ones() -> anyhow::Result<()>
    {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        let mut same: serde_json::Value =
            serde_json::from_str(&manifest_json("same", "1.0.0", HOST_REQUIREMENT))?;
        same["scopes"] = serde_json::json!(["lyra.favorites"]);
        same["dependencies"] = serde_json::json!({ "changed": "*" });
        let forge = catalog_forge_with_same(same.to_string(), changed_with_http()).await?;
        let plugins_dir = tempfile::TempDir::new()?;
        write_manifest(
            plugins_dir.path(),
            "changed",
            &serde_json::from_str(&manifest_json("changed", "1.0.0", HOST_REQUIREMENT))?,
        );

        let preview = build_preview(
            &list(&forge.origin, None, &BuildInfo::default()).await?,
            plugins_dir.path(),
        );

        let same = preview
            .plugins
            .iter()
            .find(|plugin| plugin.id == "same")
            .and_then(|plugin| plugin.access.clone())
            .expect("previewed with access");
        assert_eq!(
            same.risk.risk,
            crate::plugins::scopes::Risk::Elevated,
            "installing both gives the offered dependency's HTTP access: {:?}",
            same.effects
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn installs_of_releases_requiring_another_server_fail_alone() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        STATE.db.write(|db| lyra_db::server::ensure(db)).await?;
        let forge = catalog_forge(HOST_REQUIREMENT, HOST_REQUIREMENT, changed_at("0.1")).await?;

        let plugins_dir = tempfile::TempDir::new()?;
        let report = install_to_disk(
            &forge.origin,
            None,
            Selection::Previewed(
                &[
                    previewed("same", "2", &same_manifest()),
                    previewed("changed", "2", &changed_at("0.1")),
                ],
                Risk::High,
            ),
            &BuildInfo::default(),
            plugins_dir.path(),
        )
        .await?;
        let installed: Vec<_> = report
            .installed
            .iter()
            .map(|i| (i.id.as_str(), i.version.as_str()))
            .collect();
        assert_eq!(installed, [("same", "1.0.0")]);
        let [failed] = &report.failed[..] else {
            panic!("expected one failure: {report:?}");
        };
        assert_eq!(failed.id, "changed");
        assert!(failed.error.contains("requires lyra ^0.1"), "{failed:?}");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn plugins_with_reserved_ids_are_previewed_with_the_reason_and_fail_to_install()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        STATE.db.write(|db| lyra_db::server::ensure(db)).await?;
        let forge = catalog_forge_with_same(
            manifest_json("same", "1.0.0", HOST_REQUIREMENT),
            manifest_json("update", "2.0.0", HOST_REQUIREMENT),
        )
        .await?;
        let reason = "invalid plugin id 'update': 'update' is reserved by lyra";

        let plugins_dir = tempfile::TempDir::new()?;
        let preview = build_preview(
            &list(&forge.origin, None, &BuildInfo::default()).await?,
            plugins_dir.path(),
        );
        let reserved = preview
            .plugins
            .iter()
            .find(|plugin| plugin.id == "update")
            .expect("listed under its id");
        assert!(reserved.release.is_none(), "{reserved:?}");
        assert!(
            reserved
                .error
                .as_deref()
                .is_some_and(|error| error.ends_with(reason)),
            "{reserved:?}"
        );

        let report = install_to_disk(
            &forge.origin,
            None,
            Selection::All,
            &BuildInfo::default(),
            plugins_dir.path(),
        )
        .await?;
        let installed: Vec<_> = report.installed.iter().map(|i| i.id.as_str()).collect();
        assert_eq!(installed, ["same"]);
        let [failed] = &report.failed[..] else {
            panic!("expected one failure: {report:?}");
        };
        assert_eq!(failed.id, "update");
        assert!(failed.error.ends_with(reason), "{failed:?}");
        assert!(!plugins_dir.path().join("update").exists());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn release_problems_read_the_same_in_previews_status_and_updates() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        STATE.db.write(|db| lyra_db::server::ensure(db)).await?;
        let incompatible = |requires: &str| UpdateStatus::Incompatible {
            requires: requires.to_string(),
        };
        let unknown_scope =
            changed_at(HOST_REQUIREMENT).replace(r#""scopes":[]"#, r#""scopes":["no.such.scope"]"#);
        for (newest_to, older_to, changed, expected) in [
            // No release runs here: the newest entry's requirement blocks.
            (
                ">=999.0.0",
                ">=998.0.0",
                changed_at(HOST_REQUIREMENT),
                incompatible(">=999.0.0"),
            ),
            // The chosen release's plugin.json rejects this server.
            (
                HOST_REQUIREMENT,
                HOST_REQUIREMENT,
                changed_at("0.1"),
                incompatible("^0.1"),
            ),
            // A newer release for another server is not offered at all.
            (
                ">=999.0.0",
                HOST_REQUIREMENT,
                changed_at(HOST_REQUIREMENT),
                UpdateStatus::UpToDate,
            ),
            // The release fails for another reason than this server, which
            // the preview's reason gives.
            (
                HOST_REQUIREMENT,
                HOST_REQUIREMENT,
                unknown_scope.clone(),
                UpdateStatus::Unknown {
                    reason: String::new(),
                },
            ),
        ] {
            let forge = catalog_forge(newest_to, older_to, changed).await?;
            let plugins_dir = tempfile::TempDir::new()?;
            install_records(plugins_dir.path(), &forge.origin, &[("changed", "1.0.0")])?;
            let repository_db_id = subscribe(&forge.origin, &[]).await?;

            let preview = build_preview(
                &list(&forge.origin, None, &BuildInfo::default()).await?,
                plugins_dir.path(),
            );
            let changed = preview
                .plugins
                .iter()
                .find(|plugin| plugin.id == "changed")
                .expect("listed");
            let expected = match expected {
                UpdateStatus::Unknown { .. } => {
                    let CatalogStatus::Installed(UpdateStatus::Unknown { reason }) =
                        &changed.status
                    else {
                        panic!("{changed:?}");
                    };
                    assert!(reason.contains("unknown scope"), "{reason}");
                    assert_eq!(changed.error.as_ref(), Some(reason));
                    UpdateStatus::Unknown {
                        reason: reason.clone(),
                    }
                }
                expected => expected,
            };
            assert_eq!(
                changed.status,
                CatalogStatus::Installed(expected.clone()),
                "{changed:?}"
            );

            let report = update_plugins_in(plugins_dir.path(), UpdateSelection::All).await?;
            assert!(report.updated.is_empty(), "{:?}", report.updated);
            let reported = match (
                &report.up_to_date[..],
                &report.incompatible[..],
                &report.failed[..],
            ) {
                ([id], [], []) if id == "changed" => UpdateStatus::UpToDate,
                ([], [plugin], []) if plugin.id == "changed" => incompatible(&plugin.requires),
                ([], [], [failed]) if failed.id == "changed" => {
                    let UpdateStatus::Unknown { reason } = &expected else {
                        panic!("{failed:?}");
                    };
                    assert!(failed.error.ends_with(reason.as_str()), "{failed:?}");
                    expected.clone()
                }
                _ => panic!("{report:?}"),
            };
            assert_eq!(reported, expected);
            assert!(forge.downloads().is_empty(), "{:?}", forge.downloads());

            let record = load_managed_record(plugins_dir.path(), "changed")?;
            assert_eq!(
                installed_status("changed", &record, &list_subscriptions().await?, &[]).status,
                expected
            );
            STATE
                .db
                .write(|db| repo_db::remove(db, repository_db_id))
                .await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn previews_describe_the_release_rather_than_the_tip() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        let release = "1".repeat(40);
        let mut tip = serde_json::from_str::<serde_json::Value>(&manifest_json(
            "foo",
            "2.0.0",
            HOST_REQUIREMENT,
        ))?;
        tip["scopes"] = serde_json::json!(["lyra.metadata"]);
        tip["description"] = serde_json::json!("the tip");
        let mut released = serde_json::from_str::<serde_json::Value>(&manifest_json(
            "foo",
            "1.0.0",
            HOST_REQUIREMENT,
        ))?;
        released["description"] = serde_json::json!("the release");
        let forge = TestForge::start(
            vec![
                ("plugin.json".into(), tip.to_string()),
                (
                    "versions.json".into(),
                    versions_json(&[(&release, HOST_REQUIREMENT)]),
                ),
            ],
            vec![(
                release.clone(),
                vec![
                    ("plugin.json".into(), released.to_string()),
                    ("init.luau".into(), "return {}".into()),
                ],
            )],
        )
        .await?;

        let preview = build_preview(
            &list(&forge.origin, None, &BuildInfo::default()).await?,
            Path::new("plugins"),
        );

        let [plugin] = &preview.plugins[..] else {
            panic!("expected one plugin: {:?}", preview.plugins);
        };
        assert_eq!(plugin.error, None);
        assert_eq!(plugin.version, "1.0.0");
        assert_eq!(
            plugin.release.as_ref().map(|shown| shown.commit.as_str()),
            Some(release.as_str())
        );
        assert_eq!(plugin.description, "the release");
        assert!(
            plugin.scopes.is_empty(),
            "the scopes an install grants are the release's: {:?}",
            plugin.scopes
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn plugins_without_releases_are_listed_with_the_reason_and_fail_to_update()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        let forge = TestForge::start(
            vec![
                (
                    "repository.json".into(),
                    r#"{"schema_version":1,"name":"Catalog","plugins":[{"path":"plugins/foo"}]}"#
                        .into(),
                ),
                (
                    "plugins/foo/plugin.json".into(),
                    manifest_json("foo", "1.0.0", HOST_REQUIREMENT),
                ),
            ],
            Vec::new(),
        )
        .await?;
        let plugins_dir = tempfile::TempDir::new()?;

        let preview = build_preview(
            &list(&forge.origin, None, &BuildInfo::default()).await?,
            plugins_dir.path(),
        );
        let [plugin] = &preview.plugins[..] else {
            panic!("expected one plugin: {:?}", preview.plugins);
        };
        assert_eq!(plugin.id, "foo");
        assert!(plugin.name.is_empty() && plugin.version.is_empty() && plugin.release.is_none());
        assert_eq!(
            plugin.error.as_deref(),
            Some("no releases: the repository has no versions.json")
        );

        install_records(plugins_dir.path(), &forge.origin, &[("foo", "1.0.0")])?;
        let report = update_plugins_in(plugins_dir.path(), UpdateSelection::All).await?;
        let [failed] = &report.failed[..] else {
            panic!("expected one failure: {report:?}");
        };
        assert!(
            failed
                .error
                .ends_with("no releases: the repository has no versions.json"),
            "{failed:?}"
        );
        assert!(forge.downloads().is_empty(), "{:?}", forge.downloads());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn update_checks_fail_rate_limited_release_reads_without_downloading()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let origin = format!("http://{}/o/r", listener.local_addr()?);
        let unrouted = Arc::new(Mutex::new(Vec::<String>::new()));
        let reset = (SystemTime::now().duration_since(UNIX_EPOCH)? + Duration::from_secs(120))
            .as_secs()
            .to_string();
        let router = axum::Router::new()
            .route(
                "/api/v1/repos/o/r",
                axum::routing::get(|| async {
                    axum::Json(serde_json::json!({ "default_branch": "main" }))
                }),
            )
            .route(
                "/api/v1/repos/o/r/git/commits/main",
                axum::routing::get(|| async { axum::Json(serde_json::json!({ "sha": tip() })) }),
            )
            .route(
                &format!("/o/r/raw/commit/{}/plugin.json", tip()),
                axum::routing::get(|| async { manifest_json("foo", "1.0.0", HOST_REQUIREMENT) }),
            )
            .route(
                &format!("/o/r/raw/commit/{}/versions.json", tip()),
                axum::routing::get(move || async move {
                    (
                        axum::http::StatusCode::FORBIDDEN,
                        [
                            ("x-ratelimit-remaining", "0".to_string()),
                            ("x-ratelimit-reset", reset),
                        ],
                    )
                }),
            )
            .fallback({
                let unrouted = unrouted.clone();
                move |uri: axum::http::Uri| async move {
                    unrouted.lock().unwrap().push(uri.path().to_string());
                    axum::http::StatusCode::NOT_FOUND
                }
            });
        tokio::spawn(async move { axum::serve(listener, router).await });

        let plugins_dir = tempfile::TempDir::new()?;
        let dir = plugins_dir.path().join("foo");
        std::fs::create_dir_all(&dir)?;
        let mut managed = record("0.9.0");
        managed.origin = origin;
        managed.forge = Forge::Gitea;
        managed.store(&dir)?;

        let report = update_plugins_in(plugins_dir.path(), UpdateSelection::All).await?;

        assert!(report.up_to_date.is_empty());
        assert!(report.updated.is_empty());
        let [failed] = &report.failed[..] else {
            panic!("expected one failure: {:?}", report.failed);
        };
        assert_eq!(failed.id, "foo");
        assert!(
            failed.error.contains("rate limiting") && failed.error.contains("Try again in"),
            "{}",
            failed.error
        );
        let unrouted = unrouted.lock().unwrap().clone();
        assert!(
            !unrouted.iter().any(|path| path.contains("archive")),
            "{unrouted:?}"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn update_checks_send_nothing_more_to_a_rate_limited_host() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let base = format!("http://{}", listener.local_addr()?);
        let requests = Arc::new(Mutex::new(Vec::<String>::new()));
        let router = axum::Router::new().fallback({
            let requests = requests.clone();
            move |uri: axum::http::Uri| async move {
                requests.lock().unwrap().push(uri.path().to_string());
                (
                    axum::http::StatusCode::TOO_MANY_REQUESTS,
                    [("retry-after", "30")],
                )
            }
        });
        tokio::spawn(async move { axum::serve(listener, router).await });

        let plugins_dir = tempfile::TempDir::new()?;
        for (id, repo) in [("first", "o/r"), ("second", "o/s")] {
            let dir = plugins_dir.path().join(id);
            std::fs::create_dir_all(&dir)?;
            let mut managed = record("1.0.0");
            managed.origin = format!("{base}/{repo}");
            managed.forge = Forge::Gitea;
            managed.store(&dir)?;
        }

        let report = update_plugins_in(plugins_dir.path(), UpdateSelection::All).await?;

        let mut failed: Vec<_> = report
            .failed
            .iter()
            .map(|failed| (failed.id.as_str(), failed.error.as_str()))
            .collect();
        failed.sort();
        let wait = "rate limiting requests. Try again in 30 seconds.";
        assert!(
            matches!(
                &failed[..],
                [("first", first), ("second", second)]
                    if first.ends_with(wait) && second.ends_with(wait)
            ),
            "{failed:?}"
        );
        assert_eq!(
            requests.lock().unwrap().len(),
            1,
            "only the first origin's ref listing is sent: {:?}",
            requests.lock().unwrap()
        );
        Ok(())
    }

    /// The release at the commit `commit` repeats, with the `plugin.json`
    /// `manifest`.
    fn shown_release(commit: &str, manifest: &str) -> ShownRelease {
        ShownRelease {
            commit: commit.repeat(40),
            manifest_digest: blake3::hash(manifest.as_bytes()).to_hex().to_string(),
        }
    }

    /// `id` previewed in the repository itself, at [`shown_release`].
    fn previewed(id: &str, commit: &str, manifest: &str) -> PreviewedPlugin {
        PreviewedPlugin {
            id: id.to_string(),
            source_origin: None,
            release: shown_release(commit, manifest),
        }
    }

    /// An update of `id` approved at [`shown_release`].
    fn approved(id: &str, commit: &str, manifest: &str) -> ApprovedUpdate {
        ApprovedUpdate {
            id: id.to_string(),
            release: shown_release(commit, manifest),
        }
    }

    /// The `plugin.json` of `same` in [`catalog_forge`].
    fn same_manifest() -> String {
        manifest_json("same", "1.0.0", HOST_REQUIREMENT)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn installing_a_plugin_at_high_risk_needs_an_approver_who_may_grant_it()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        let mut exposing: serde_json::Value = serde_json::from_str(&changed_at(HOST_REQUIREMENT))?;
        exposing["scopes"] = serde_json::json!(["lyra.api"]);
        let forge = catalog_forge(HOST_REQUIREMENT, HOST_REQUIREMENT, exposing.to_string()).await?;
        let plugins_dir = tempfile::TempDir::new()?;
        let install = async |plugins: &[PreviewedPlugin], approvable| {
            install_to_disk(
                &forge.origin,
                None,
                Selection::Previewed(plugins, approvable),
                &BuildInfo::default(),
                plugins_dir.path(),
            )
            .await
        };
        let installed = |report: &InstallReport| {
            report
                .installed
                .iter()
                .map(|plugin| plugin.id.clone())
                .collect::<Vec<_>>()
        };
        let both = [
            previewed("same", "2", &same_manifest()),
            previewed("changed", "2", &exposing.to_string()),
        ];

        let error = install(&both, Risk::Elevated)
            .await
            .expect_err("a plugin at high risk is beyond the approver");
        assert!(
            matches!(error, PluginRepoError::BeyondApproval(Risk::High)),
            "{error:?}"
        );
        assert!(forge.downloads().is_empty());
        assert!(!plugins_dir.path().join("same").exists());

        let report = install(&both[..1], Risk::Elevated).await?;
        assert_eq!(installed(&report), ["same"]);
        let report = install(&both, Risk::High).await?;
        assert_eq!(installed(&report), ["same", "changed"]);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn approval_judges_only_the_installs_that_are_not_held() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        let mut exposing: serde_json::Value = serde_json::from_str(&changed_at(HOST_REQUIREMENT))?;
        exposing["scopes"] = serde_json::json!(["lyra.api"]);
        let forge = catalog_forge(HOST_REQUIREMENT, HOST_REQUIREMENT, exposing.to_string()).await?;
        let plugins_dir = tempfile::TempDir::new()?;
        install_records(plugins_dir.path(), &forge.origin, &[("changed", "1.0.0")])?;
        install_dependent(plugins_dir.path(), "^1")?;

        let report = install_to_disk(
            &forge.origin,
            None,
            Selection::Previewed(
                &[
                    previewed("changed", "2", &exposing.to_string()),
                    previewed("same", "2", &same_manifest()),
                ],
                Risk::Elevated,
            ),
            &BuildInfo::default(),
            plugins_dir.path(),
        )
        .await?;

        let [held] = &report.held[..] else {
            panic!("expected one held plugin: {report:?}");
        };
        assert!(
            held.id == "changed" && matches!(held.hold, Hold::BreaksDependents { .. }),
            "{held:?}"
        );
        let installed: Vec<_> = report.installed.iter().map(|plugin| &plugin.id).collect();
        assert_eq!(installed, ["same"], "{report:?}");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_plugin_installed_from_another_origin_is_judged_as_installed_fresh()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        let mut exposing: serde_json::Value = serde_json::from_str(&changed_at(HOST_REQUIREMENT))?;
        exposing["scopes"] = serde_json::json!(["lyra.api"]);
        let forge = catalog_forge(HOST_REQUIREMENT, HOST_REQUIREMENT, exposing.to_string()).await?;
        let plugins = [previewed("changed", "2", &exposing.to_string())];
        let installed_from = |origin: &str| -> anyhow::Result<tempfile::TempDir> {
            let plugins_dir = tempfile::TempDir::new()?;
            install_records(plugins_dir.path(), origin, &[("changed", "1.0.0")])?;
            let mut installed = exposing.clone();
            installed["version"] = "1.0.0".into();
            std::fs::write(
                plugins_dir
                    .path()
                    .join("changed")
                    .join(PLUGIN_CONFIG_FILENAME),
                installed.to_string(),
            )?;
            Ok(plugins_dir)
        };
        let install = async |plugins_dir: &Path| {
            install_to_disk(
                &forge.origin,
                None,
                Selection::Previewed(&plugins, Risk::Elevated),
                &BuildInfo::default(),
                plugins_dir,
            )
            .await
        };

        let elsewhere = installed_from("https://git.example.org/someone/else")?;
        let error = install(elsewhere.path())
            .await
            .expect_err("another publisher's code needs approving afresh");
        assert!(
            matches!(error, PluginRepoError::BeyondApproval(Risk::High)),
            "{error:?}"
        );

        let same_origin = installed_from(&forge.origin)?;
        let report = install(same_origin.path()).await?;
        let installed: Vec<_> = report.installed.iter().map(|plugin| &plugin.id).collect();
        assert_eq!(installed, ["changed"], "{report:?}");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_releases_promoted_are_judged_again_against_the_approver() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        let mut exposing: serde_json::Value = serde_json::from_str(&changed_at(HOST_REQUIREMENT))?;
        exposing["scopes"] = serde_json::json!(["lyra.api"]);
        let forge = catalog_forge(HOST_REQUIREMENT, HOST_REQUIREMENT, exposing.to_string()).await?;
        let plugins_dir = tempfile::TempDir::new()?;
        let client = http_client(&BuildInfo::default())?;
        let listing = list(&forge.origin, None, &BuildInfo::default()).await?;
        let resolved = resolve_listed(
            &client,
            listing,
            Some(&["changed".to_string()]),
            &crate::plugins::plugin_host(),
            &UnpackBudget::new(),
        )
        .await
        .map_err(map_resolve_error)?;
        let [candidate] = &resolved.candidates[..] else {
            panic!("expected one downloaded candidate");
        };
        let pending = || {
            vec![PendingInstall {
                candidate,
                approved: true,
            }]
        };

        let refused = install_together(
            pending(),
            plugins_dir.path(),
            InstalledBy::Request,
            Risk::Elevated,
        );
        let [failed] = &refused.failed[..] else {
            panic!("expected the install to fail: {:?}", refused.failed);
        };
        assert_eq!(
            failed.error,
            PluginRepoError::BeyondApproval(Risk::High).to_string()
        );
        assert!(refused.installed.is_empty());
        assert!(!plugins_dir.path().join("changed").exists());

        let promoted = install_together(
            pending(),
            plugins_dir.path(),
            InstalledBy::Request,
            Risk::High,
        );
        assert_eq!(promoted.installed.len(), 1, "{:?}", promoted.failed);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn installs_fail_plugins_whose_release_changed_or_went_since_the_preview()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        let forge = catalog_forge(
            HOST_REQUIREMENT,
            HOST_REQUIREMENT,
            changed_at(HOST_REQUIREMENT),
        )
        .await?;
        let install = async |selection| {
            let plugins_dir = tempfile::TempDir::new()?;
            install_to_disk(
                &forge.origin,
                None,
                selection,
                &BuildInfo::default(),
                plugins_dir.path(),
            )
            .await
            .map_err(anyhow::Error::from)
        };
        let installed = |report: &InstallReport| {
            report
                .installed
                .iter()
                .map(|plugin| (plugin.id.clone(), plugin.version.clone()))
                .collect::<Vec<_>>()
        };

        let stale = [
            previewed("same", "2", &same_manifest()),
            previewed("changed", "1", &changed_at(HOST_REQUIREMENT)),
            previewed("gone", "2", &same_manifest()),
        ];
        let report = install(Selection::Previewed(&stale, Risk::High)).await?;
        assert_eq!(installed(&report), [("same".into(), "1.0.0".into())]);
        let failed: Vec<_> = report
            .failed
            .iter()
            .map(|failed| (failed.id.as_str(), failed.error.as_str()))
            .collect();
        assert!(
            matches!(
                &failed[..],
                [("changed", changed), ("gone", gone)]
                    if changed.contains("changed since the preview")
                        && gone.contains("no longer offered by this repository since the preview")
            ),
            "{failed:?}"
        );

        let unlisted = [previewed("gone", "2", &same_manifest())];
        let error = install(Selection::Previewed(&unlisted, Risk::High))
            .await
            .unwrap_err();
        assert!(
            matches!(
                error.downcast_ref::<PluginRepoError>(),
                Some(PluginRepoError::BadRequest(_))
            ),
            "{error}"
        );

        let report = install(Selection::All).await?;
        assert!(report.failed.is_empty(), "{report:?}");
        assert_eq!(
            installed(&report),
            [
                ("same".into(), "1.0.0".into()),
                ("changed".into(), "2.0.0".into())
            ]
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn installs_fail_plugins_previewed_with_another_manifest_or_source() -> anyhow::Result<()>
    {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        let forge = catalog_forge(
            HOST_REQUIREMENT,
            HOST_REQUIREMENT,
            changed_at(HOST_REQUIREMENT),
        )
        .await?;
        let plugins_dir = tempfile::TempDir::new()?;
        let install = async |plugins: &[PreviewedPlugin]| {
            install_to_disk(
                &forge.origin,
                None,
                Selection::Previewed(plugins, Risk::High),
                &BuildInfo::default(),
                plugins_dir.path(),
            )
            .await
        };
        let r2 = "2".repeat(40);

        let elsewhere = PreviewedPlugin {
            source_origin: Some("https://example.org/o/elsewhere".into()),
            ..previewed("same", "2", &same_manifest())
        };
        let edited = previewed("changed", "2", &manifest_json("changed", "2.0.0", "*"));
        let report = install(&[elsewhere, edited]).await?;
        assert!(report.installed.is_empty(), "{report:?}");
        let failed: Vec<_> = report
            .failed
            .iter()
            .map(|failed| (failed.id.as_str(), failed.error.clone()))
            .collect();
        assert_eq!(
            failed,
            [
                (
                    "same",
                    "plugin 'same' changed since the preview: it showed the plugin held in \
                     https://example.org/o/elsewhere, but it is held in this repository now"
                        .to_string()
                ),
                (
                    "changed",
                    format!(
                        "plugin 'changed' changed since the preview: the release at commit {r2} \
                         is offered with another plugin.json now"
                    )
                ),
            ]
        );
        assert!(forge.downloads().is_empty(), "{:?}", forge.downloads());

        let report = install(&[
            previewed("same", "2", &same_manifest()),
            previewed("changed", "2", &changed_at(HOST_REQUIREMENT)),
        ])
        .await?;
        assert!(report.failed.is_empty(), "{report:?}");
        let installed: Vec<_> = report
            .installed
            .iter()
            .map(|plugin| (plugin.id.as_str(), plugin.version.as_str()))
            .collect();
        assert_eq!(installed, [("same", "1.0.0"), ("changed", "2.0.0")]);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn installs_fail_plugins_an_index_now_references_elsewhere() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        let manifest = manifest_json("remote", "1.0.0", HOST_REQUIREMENT);
        let (r2, r3) = ("2".repeat(40), "3".repeat(40));
        let holder = TestForge::start(
            vec![(
                "versions.json".into(),
                versions_json(&[(&r3, HOST_REQUIREMENT)]),
            )],
            vec![(
                r3,
                vec![
                    ("plugin.json".into(), manifest.clone()),
                    ("init.luau".into(), "return {}".into()),
                ],
            )],
        )
        .await?;
        let index = serde_json::json!({
            "schema_version": 1,
            "name": "Index",
            "plugins": [{ "url": holder.origin }],
        })
        .to_string();
        let forge = TestForge::start(
            vec![(
                "versions.json".into(),
                versions_json(&[(&r2, HOST_REQUIREMENT)]),
            )],
            vec![(r2, vec![("repository.json".into(), index)])],
        )
        .await?;
        let plugins_dir = tempfile::TempDir::new()?;
        let install = async |plugins: &[PreviewedPlugin]| {
            install_to_disk(
                &forge.origin,
                None,
                Selection::Previewed(plugins, Risk::High),
                &BuildInfo::default(),
                plugins_dir.path(),
            )
            .await
        };
        let held_in = RepoSpec::parse(&holder.origin, None)?.canonical_url();

        let report = install(&[previewed("remote", "3", &manifest)]).await?;
        assert!(report.installed.is_empty(), "{report:?}");
        let failed: Vec<_> = report
            .failed
            .iter()
            .map(|failed| (failed.id.as_str(), failed.error.clone()))
            .collect();
        assert_eq!(
            failed,
            [(
                "remote",
                format!(
                    "plugin 'remote' changed since the preview: it showed the plugin held in this \
                     repository, but it is held in {held_in} now"
                )
            )]
        );

        let report = install(&[PreviewedPlugin {
            source_origin: Some(holder.origin.replace("/o/r", "/O/R")),
            ..previewed("remote", "3", &manifest)
        }])
        .await?;
        assert!(report.failed.is_empty(), "{report:?}");
        let installed: Vec<_> = report
            .installed
            .iter()
            .map(|plugin| plugin.id.as_str())
            .collect();
        assert_eq!(installed, ["remote"]);
        Ok(())
    }

    #[test]
    fn catalog_status_compares_installed_and_offered_versions() -> anyhow::Result<()> {
        let plugins_dir = tempfile::TempDir::new()?;
        std::fs::create_dir(plugins_dir.path().join("local"))?;
        store_record(&plugins_dir.path().join("managed"), "1.0.0")?;
        std::fs::create_dir(plugins_dir.path().join("broken"))?;
        std::fs::write(
            plugins_dir
                .path()
                .join("broken")
                .join(SOURCE_RECORD_FILENAME),
            "{",
        )?;

        let version = |version: &str| {
            Ok(OfferedRelease {
                version: Version::parse(version).unwrap(),
                commit: "1".repeat(40),
                manifest_digest: "d".repeat(64),
                scopes: Vec::new(),
                scope_reasons: BTreeMap::new(),
                scope_grants: BTreeMap::new(),
                dependencies: Default::default(),
            })
        };
        let status = |id: &str, offered: Offered| {
            catalog_status(&plugins_dir.path().join(id), false, |_| true, &offered)
        };
        assert_eq!(status("absent", version("1.0.0")), CatalogStatus::Available);
        assert_eq!(status("local", version("1.0.0")), CatalogStatus::Local);
        for (offered, expected) in [
            (version("1.0.0"), UpdateStatus::UpToDate),
            (version("1.0.1"), UpdateStatus::UpdateAvailable),
            (version("1.0.1-rc.1"), UpdateStatus::UpdateAvailable),
            (version("0.9.0"), UpdateStatus::UpToDate),
            (
                Err(Unoffered::Incompatible {
                    requires: "^0.0.7".into(),
                }),
                UpdateStatus::Incompatible {
                    requires: "^0.0.7".into(),
                },
            ),
            (
                Err(Unoffered::Unknown {
                    reason: "no releases".into(),
                }),
                UpdateStatus::Unknown {
                    reason: "no releases".into(),
                },
            ),
        ] {
            assert_eq!(
                status("managed", offered.clone()),
                CatalogStatus::Installed(expected),
                "{offered:?}"
            );
        }
        let CatalogStatus::Installed(UpdateStatus::Unknown { reason }) =
            status("broken", version("1.0.0"))
        else {
            panic!("a broken record's status is unknown");
        };
        assert!(
            reason.starts_with("its source record cannot be read"),
            "{reason}"
        );
        Ok(())
    }

    /// A server requirement no server meets.
    pub(super) const ANOTHER_SERVER: &str = "=0.0.0";

    /// The manifest of `id` at `version`, requiring `lyra`.
    fn parsed_manifest(id: &str, version: &str, lyra: &str) -> anyhow::Result<PluginManifest> {
        Ok(PluginManifest::from_json(
            &manifest_json(id, version, lyra),
            &crate::plugins::plugin_host(),
        )?)
    }

    #[test]
    fn installs_refused_for_their_server_requirement_take_another_release_of_their_version()
    -> anyhow::Result<()> {
        let installed = record("1.0.0");
        let pinned = SourceRecord {
            pinned: true,
            ..record("1.0.0")
        };
        let refused = [parsed_manifest("plugin", "1.0.0", ANOTHER_SERVER)?];
        let runs = [parsed_manifest("plugin", "1.0.0", HOST_REQUIREMENT)?];
        let offered = |version: &str, commit: &str| -> Offered {
            Ok(OfferedRelease {
                version: Version::parse(version).expect("version"),
                commit: commit.repeat(40),
                manifest_digest: "d".repeat(64),
                scopes: Vec::new(),
                scope_reasons: BTreeMap::new(),
                scope_grants: BTreeMap::new(),
                dependencies: BTreeMap::new(),
            })
        };
        let excluded = Err(Unoffered::Incompatible {
            requires: ANOTHER_SERVER.into(),
        });
        for (case, record, manifests, offered, expected) in [
            (
                "refused, another release",
                &installed,
                &refused[..],
                offered("1.0.0", "2"),
                UpdateStatus::UpdateAvailable,
            ),
            (
                "refused, its own release",
                &installed,
                &refused,
                offered("1.0.0", "a"),
                UpdateStatus::UpToDate,
            ),
            (
                "refused, a lower version",
                &installed,
                &refused,
                offered("0.9.0", "2"),
                UpdateStatus::UpToDate,
            ),
            (
                "refused, a higher version",
                &installed,
                &refused,
                offered("1.0.1", "2"),
                UpdateStatus::UpdateAvailable,
            ),
            (
                "refused, no release runs here",
                &installed,
                &refused,
                excluded,
                UpdateStatus::Incompatible {
                    requires: ANOTHER_SERVER.into(),
                },
            ),
            (
                "refused and pinned, another release",
                &pinned,
                &refused,
                offered("1.0.0", "2"),
                UpdateStatus::UpToDate,
            ),
            (
                "runs, another release",
                &installed,
                &runs,
                offered("1.0.0", "2"),
                UpdateStatus::UpToDate,
            ),
            (
                "unreadable, another release",
                &installed,
                &[],
                offered("1.0.0", "2"),
                UpdateStatus::UpToDate,
            ),
        ] {
            let refused = refused_for_server(manifests, "plugin");
            assert_eq!(
                UpdateStatus::compare(record, refused, &offered),
                expected,
                "{case}"
            );
        }
        Ok(())
    }

    #[test]
    fn catalogs_offer_a_refused_install_its_version_only_from_its_own_source() -> anyhow::Result<()>
    {
        let plugins_dir = tempfile::TempDir::new()?;
        let installed_dir = plugins_dir.path().join("plugin");
        let refused = manifest_json("plugin", "1.0.0", ANOTHER_SERVER);
        let entry = repo_db::PluginRepositoryEntry {
            db_id: None,
            plugin_id: "plugin".into(),
            subpath: None,
            source_origin: None,
            name: None,
            description: None,
            version: Some("1.0.0".into()),
            commit: Some("2".repeat(40)),
            manifest_digest: Some("d".repeat(64)),
            scopes: Some(Vec::new()),
            scope_reasons: None,
            scope_grants: None,
            dependencies: None,
            position: None,
            requires: None,
            error: None,
        };
        let status = |entry: &repo_db::PluginRepositoryEntry, origin: &str| {
            let plugins = catalog_plugins(
                std::slice::from_ref(entry),
                origin,
                None,
                plugins_dir.path(),
                &installed_manifests(plugins_dir.path()),
            );
            plugins[0].status.clone()
        };
        let available = CatalogStatus::Installed(UpdateStatus::UpdateAvailable);
        let up_to_date = CatalogStatus::Installed(UpdateStatus::UpToDate);
        store_record(&installed_dir, "1.0.0")?;
        std::fs::write(installed_dir.join(PLUGIN_CONFIG_FILENAME), &refused)?;

        assert_eq!(status(&entry, "https://github.com/o/r"), available);
        assert_eq!(status(&entry, "https://github.com/o/elsewhere"), up_to_date);
        let referenced = repo_db::PluginRepositoryEntry {
            source_origin: Some("https://github.com/o/r".into()),
            ..entry.clone()
        };
        assert_eq!(status(&referenced, "https://github.com/o/r"), up_to_date);

        let mut pinned = record("1.0.0");
        pinned.pinned = true;
        pinned.store(&installed_dir)?;
        assert_eq!(status(&entry, "https://github.com/o/r"), up_to_date);

        store_record(&installed_dir, "1.0.0")?;
        std::fs::remove_file(installed_dir.join(PLUGIN_CONFIG_FILENAME))?;
        std::fs::create_dir(plugins_dir.path().join("backup"))?;
        std::fs::write(
            plugins_dir
                .path()
                .join("backup")
                .join(PLUGIN_CONFIG_FILENAME),
            &refused,
        )?;
        assert_eq!(
            status(&entry, "https://github.com/o/r"),
            up_to_date,
            "a manifest in another directory is not the installed one"
        );
        Ok(())
    }

    #[test]
    fn same_version_releases_replacing_refused_installs_are_held_for_what_they_add()
    -> anyhow::Result<()> {
        let mut refused = parsed_manifest("plugin", "1.0.0", ANOTHER_SERVER)?;
        let subscription = Subscription {
            repository: repo_db::PluginRepository {
                db_id: None,
                id: "main".into(),
                origin: "https://github.com/o/r".into(),
                name: "Plugins".into(),
                description: String::new(),
                git_ref: None,
                resolved_ref: None,
                commit: Some("2".repeat(40)),
                refreshed_at_ms: Some(1),
            },
            entries: vec![repo_db::PluginRepositoryEntry {
                db_id: None,
                plugin_id: "plugin".into(),
                subpath: None,
                source_origin: None,
                name: None,
                description: None,
                version: Some("1.0.0".into()),
                commit: Some("2".repeat(40)),
                manifest_digest: Some("d".repeat(64)),
                scopes: Some(vec!["lyra.metadata".into()]),
                scope_reasons: None,
                scope_grants: None,
                dependencies: None,
                position: None,
                requires: None,
                error: None,
            }],
        };
        let status = |manifest: &PluginManifest| {
            installed_status(
                "plugin",
                &record("1.0.0"),
                std::slice::from_ref(&subscription),
                std::slice::from_ref(manifest),
            )
        };

        let held = status(&refused);
        assert_eq!(held.status, UpdateStatus::UpdateAvailable);
        let Some(Hold::AddsReach { gains }) = &held.hold else {
            panic!("{held:?}");
        };
        assert_eq!(
            gains["plugin"].growth.scopes,
            BTreeSet::from(["lyra.metadata".to_string()])
        );

        refused.scopes = vec!["lyra.metadata".into()];
        let plain = status(&refused);
        assert_eq!(plain.status, UpdateStatus::UpdateAvailable);
        assert_eq!(plain.hold, None);
        Ok(())
    }

    #[test]
    fn update_status_compares_stored_releases_of_the_matching_subscription() -> anyhow::Result<()> {
        let plugins_dir = tempfile::TempDir::new()?;
        let mut db = lyra_db::test_db::new_test_db()?;

        let listed = |id: &str, version: Option<&str>| repo_db::PluginRepositoryEntry {
            db_id: None,
            plugin_id: id.to_string(),
            subpath: None,
            source_origin: None,
            name: None,
            description: None,
            version: version.map(str::to_string),
            commit: version.map(|_| "1".repeat(40)),
            manifest_digest: version.map(|_| "d".repeat(64)),
            scopes: version.map(|_| Vec::new()),
            scope_reasons: None,
            scope_grants: None,
            dependencies: None,
            position: None,
            requires: None,
            error: None,
        };
        repo_db::create(
            &mut db,
            &repo_db::PluginRepository {
                db_id: None,
                id: "main".into(),
                origin: "https://github.com/o/r".into(),
                name: "Plugins".into(),
                description: String::new(),
                git_ref: None,
                resolved_ref: None,
                commit: Some("b".repeat(40)),
                refreshed_at_ms: Some(1),
            },
            &[
                listed("current", Some("1.0.0")),
                listed("stale", Some("1.1.0")),
                listed("ahead", Some("0.9.0")),
                repo_db::PluginRepositoryEntry {
                    error: Some("no releases: the repository has no versions.json".into()),
                    ..listed("unreleased", None)
                },
                listed("unexplained", None),
                listed("pinned", Some("2.0.0")),
                listed("other-ref", Some("2.0.0")),
                listed("unsubscribed", Some("2.0.0")),
                listed("mixed-case", Some("2.0.0")),
                repo_db::PluginRepositoryEntry {
                    requires: Some(">=0.1".into()),
                    ..listed("blocked", None)
                },
            ],
        )?;
        let subscriptions = load_subscriptions(&db)?;

        let mut plugins: Vec<(&str, SourceRecord)> = [
            "current",
            "stale",
            "ahead",
            "unreleased",
            "unexplained",
            "pinned",
            "other-ref",
            "unsubscribed",
            "mixed-case",
            "unlisted",
            "blocked",
        ]
        .into_iter()
        .map(|id| (id, record("1.0.0")))
        .collect();
        plugins[5].1.pinned = true;
        plugins[6].1.git_ref = Some("stable".into());
        plugins[7].1.origin = "https://github.com/o/elsewhere".into();
        plugins[8].1.origin = "https://github.com/O/R".into();
        for (id, plugin) in &plugins {
            let dir = plugins_dir.path().join(id);
            std::fs::create_dir_all(&dir)?;
            plugin.store(&dir)?;
        }

        let status = |id: &str| -> anyhow::Result<UpdateStatus> {
            let record = load_managed_record(plugins_dir.path(), id)?;
            Ok(installed_status(id, &record, &subscriptions, &[]).status)
        };
        assert_eq!(status("current")?, UpdateStatus::UpToDate);
        assert_eq!(status("stale")?, UpdateStatus::UpdateAvailable);
        assert_eq!(status("ahead")?, UpdateStatus::UpToDate);
        let unknown = |reason: &str| UpdateStatus::Unknown {
            reason: reason.to_string(),
        };
        assert_eq!(
            status("unreleased")?,
            unknown("no releases: the repository has no versions.json")
        );
        assert_eq!(
            status("unexplained")?,
            unknown(status::UNSTORED_REASON),
            "entries stored before reasons were ask for a refresh"
        );
        assert_eq!(status("pinned")?, UpdateStatus::UpToDate);
        let unsubscribed = unknown("no subscribed repository has its origin and ref");
        assert_eq!(status("other-ref")?, unsubscribed);
        assert_eq!(status("unsubscribed")?, unsubscribed);
        assert_eq!(status("mixed-case")?, UpdateStatus::UpdateAvailable);
        assert_eq!(
            status("unlisted")?,
            unknown("its repository did not list it at the last refresh")
        );
        assert_eq!(
            status("blocked")?,
            UpdateStatus::Incompatible {
                requires: ">=0.1".into()
            }
        );
        Ok(())
    }

    #[test]
    fn listed_releases_are_stored_on_the_matching_subscription() -> anyhow::Result<()> {
        let mut db = lyra_db::test_db::new_test_db()?;
        let at = |id: &str, version: &str| repo_db::PluginRepositoryEntry {
            db_id: None,
            plugin_id: id.to_string(),
            subpath: Some(format!("plugins/{id}")),
            source_origin: None,
            name: None,
            description: None,
            version: Some(version.to_string()),
            commit: Some("1".repeat(40)),
            manifest_digest: Some("d".repeat(64)),
            scopes: Some(Vec::new()),
            scope_reasons: None,
            scope_grants: None,
            dependencies: None,
            position: None,
            requires: None,
            error: None,
        };
        repo_db::create(
            &mut db,
            &repo_db::PluginRepository {
                db_id: None,
                id: "main".into(),
                origin: "https://github.com/O/R".into(),
                name: "Plugins".into(),
                description: String::new(),
                git_ref: None,
                resolved_ref: None,
                commit: Some("a".repeat(40)),
                refreshed_at_ms: None,
            },
            &[at("dropped", "1.0.0"), at("moved", "1.0.0")],
        )?;
        let listed = StoredListing {
            name: "Renamed".into(),
            description: "Moved plugins".into(),
            resolved_ref: "main".into(),
            commit: Some("b".repeat(40)),
            entries: vec![at("moved", "1.1.0")],
        };

        for (origin, git_ref) in [
            ("https://github.com/o/r", Some("v2")),
            ("http://github.com/o/r", None),
            ("https://github.com/o/r?forge=gitea", None),
        ] {
            record_listed(&mut db, origin, git_ref, &listed)?;
            let subscription = repo_db::get_by_id(&db, "main")?.expect("subscription exists");
            assert_eq!(
                subscription.commit.as_deref(),
                Some(&*"a".repeat(40)),
                "{origin} {git_ref:?}"
            );
            assert_eq!(subscription.refreshed_at_ms, None);
        }

        record_listed(&mut db, "https://github.com/o/r", None, &listed)?;
        let subscription = repo_db::get_by_id(&db, "main")?.expect("subscription exists");
        assert_eq!(subscription.commit.as_deref(), Some(&*"b".repeat(40)));
        assert!(subscription.refreshed_at_ms.is_some());
        assert_eq!(
            (
                subscription.name.as_str(),
                subscription.description.as_str(),
                subscription.resolved_ref.as_deref()
            ),
            ("Renamed", "Moved plugins", Some("main"))
        );
        let entries: Vec<_> = repo_db::entries(&db, subscription.db_id.unwrap())?
            .into_iter()
            .map(|entry| (entry.plugin_id, entry.version))
            .collect();
        assert_eq!(entries, [("moved".to_string(), Some("1.1.0".to_string()))]);
        Ok(())
    }

    /// The parts of `plugins` a catalogue shows, by id.
    fn shown(plugins: &[PluginPreview]) -> Vec<String> {
        plugins
            .iter()
            .map(|plugin| {
                format!(
                    "{} {:?} {} {:?} {:?} {:?} {:?}",
                    plugin.id,
                    plugin.name,
                    plugin.version,
                    plugin.release.as_ref().map(|shown| &shown.commit),
                    plugin.status,
                    plugin.error,
                    plugin.access.as_ref().map(|access| &access.effects)
                )
            })
            .collect()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn subscriptions_show_their_stored_plugins_without_contacting_the_forge()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        let forge = catalog_forge(HOST_REQUIREMENT, HOST_REQUIREMENT, changed_with_http()).await?;

        let added = add_repository(&forge.origin, None).await?;
        let id = added.repository.id.clone();
        let plugins = added.plugins.expect("adding shows the plugins");
        assert_eq!(
            plugins.iter().map(|plugin| &*plugin.id).collect::<Vec<_>>(),
            ["same", "changed"],
            "plugins keep the order of the index"
        );
        assert!(plugins.iter().all(|plugin| plugin.access.is_some()));
        assert_eq!(added.repository.resolved_ref.as_deref(), Some("main"));
        let requests = forge.requests.lock().unwrap().len();

        let fetched = get_repository(&id, true).await?;
        assert_eq!(shown(&fetched.plugins.expect("requested")), shown(&plugins));
        let listed = list_repositories(true).await?;
        let listed = listed
            .iter()
            .find(|view| view.repository.id == id)
            .expect("listed");
        assert_eq!(
            shown(listed.plugins.as_deref().expect("requested")),
            shown(&plugins)
        );
        assert!(get_repository(&id, false).await?.plugins.is_none());
        assert!(
            list_repositories(false)
                .await?
                .iter()
                .all(|view| view.plugins.is_none())
        );
        assert_eq!(
            forge.requests.lock().unwrap().len(),
            requests,
            "stored subscriptions are shown without the forge"
        );

        let refreshed = refresh_repository(&id).await?;
        assert_eq!(
            shown(&refreshed.plugins.expect("refreshing shows them")),
            shown(&plugins)
        );
        Ok(())
    }

    /// The official flag of each of `plugins`, by id.
    fn official_flags(plugins: &[PluginPreview]) -> Vec<(&str, bool)> {
        plugins
            .iter()
            .map(|plugin| (&*plugin.id, plugin.official))
            .collect()
    }

    /// The listing of an index holding `here` and referencing `elsewhere`
    /// in another repository.
    async fn mixed_index_listing() -> anyhow::Result<RepositoryListing> {
        let release = "1".repeat(40);
        let versions = versions_json(&[(&release, HOST_REQUIREMENT)]);
        let elsewhere = manifest_json("elsewhere", "1.0.0", HOST_REQUIREMENT);
        let remote = TestForge::start(
            vec![
                ("plugin.json".into(), elsewhere.clone()),
                ("versions.json".into(), versions.clone()),
            ],
            vec![(
                release.clone(),
                vec![
                    ("plugin.json".into(), elsewhere),
                    ("init.luau".into(), "return {}".into()),
                ],
            )],
        )
        .await?;
        let index = serde_json::json!({
            "schema_version": 1,
            "name": "Index",
            "plugins": [{ "path": "plugins/here" }, { "url": remote.origin }],
        })
        .to_string();
        let here = manifest_json("here", "1.0.0", HOST_REQUIREMENT);
        let tree = vec![
            ("repository.json".to_string(), index),
            ("plugins/here/plugin.json".to_string(), here),
            (
                "plugins/here/init.luau".to_string(),
                "return {}".to_string(),
            ),
        ];
        let mut tip = tree.clone();
        tip.push(("versions.json".into(), versions));
        let catalog = TestForge::start(tip, vec![(release, tree)]).await?;
        Ok(list(&catalog.origin, None, &BuildInfo::default()).await?)
    }

    #[tokio::test]
    async fn previews_mark_plugins_held_in_the_official_repository_on_its_default_branch()
    -> anyhow::Result<()> {
        let plugins_dir = tempfile::TempDir::new()?;
        let mut listing = mixed_index_listing().await?;

        let preview = build_preview(&listing, plugins_dir.path());
        assert_eq!(
            official_flags(&preview.plugins),
            [("here", false), ("elsewhere", false)],
            "another repository's index is not official"
        );

        listing.spec = RepoSpec::parse(DEFAULT_ORIGIN, None)?;
        let preview = build_preview(&listing, plugins_dir.path());
        assert_eq!(
            official_flags(&preview.plugins),
            [("here", true), ("elsewhere", false)],
            "only what the official repository holds itself is official"
        );

        listing.spec = RepoSpec::parse(DEFAULT_ORIGIN, Some("main"))?;
        let preview = build_preview(&listing, plugins_dir.path());
        assert_eq!(
            official_flags(&preview.plugins),
            [("here", false), ("elsewhere", false)],
            "an explicit ref is not official"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn stored_listings_mark_plugins_held_in_the_official_repository_on_its_default_branch()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        let official = STATE
            .db
            .read(|db| repo_db::list(db))?
            .into_iter()
            .find(|repository| repository.origin == DEFAULT_ORIGIN)
            .expect("the default subscription is seeded");
        let entry = |id: &str, source_origin: Option<&str>| repo_db::PluginRepositoryEntry {
            db_id: None,
            plugin_id: id.into(),
            subpath: source_origin.is_none().then(|| format!("plugins/{id}")),
            source_origin: source_origin.map(Into::into),
            name: None,
            description: None,
            version: Some("1.0.0".into()),
            commit: Some("1".repeat(40)),
            manifest_digest: Some("d".repeat(64)),
            scopes: Some(Vec::new()),
            scope_reasons: None,
            scope_grants: None,
            dependencies: None,
            position: None,
            requires: None,
            error: None,
        };
        let entries = [
            entry("here", None),
            entry("elsewhere", Some("https://github.com/o/r")),
        ];
        assert!(
            STATE
                .db
                .write(|db| repo_db::update(db, &official, &entries))
                .await?
        );

        let view = get_repository(&official.id, true).await?;
        assert_eq!(
            official_flags(&view.plugins.expect("requested")),
            [("here", true), ("elsewhere", false)]
        );

        let pinned = repository_view(
            Subscription {
                repository: repo_db::PluginRepository {
                    git_ref: Some("main".into()),
                    ..official.clone()
                },
                entries: entries.to_vec(),
            },
            &[],
        );
        assert_eq!(
            official_flags(&pinned.plugins.expect("viewed with plugins")),
            [("here", false), ("elsewhere", false)]
        );

        let third_party = repository_view(
            Subscription {
                repository: repo_db::PluginRepository {
                    origin: "https://github.com/o/index".into(),
                    ..official.clone()
                },
                entries: entries.to_vec(),
            },
            &[],
        );
        assert_eq!(
            official_flags(&third_party.plugins.expect("viewed with plugins")),
            [("here", false), ("elsewhere", false)]
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn subscriptions_store_plugins_their_index_references_elsewhere() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        let release = "1".repeat(40);
        let manifest = manifest_json("elsewhere", "1.0.0", HOST_REQUIREMENT);
        let plugin = TestForge::start(
            vec![
                ("plugin.json".into(), manifest.clone()),
                (
                    "versions.json".into(),
                    versions_json(&[(&release, HOST_REQUIREMENT)]),
                ),
            ],
            vec![(
                release.clone(),
                vec![
                    ("plugin.json".into(), manifest),
                    ("init.luau".into(), "return {}".into()),
                ],
            )],
        )
        .await?;
        let index = serde_json::json!({
            "schema_version": 1,
            "name": "Index",
            "plugins": [{ "url": plugin.origin }],
        })
        .to_string();
        let catalog = TestForge::start(
            vec![
                ("repository.json".into(), index.clone()),
                (
                    "versions.json".into(),
                    versions_json(&[(&release, HOST_REQUIREMENT)]),
                ),
            ],
            vec![(release.clone(), vec![("repository.json".into(), index)])],
        )
        .await?;

        let added = add_repository(&catalog.origin, None).await?;

        let fetched = get_repository(&added.repository.id, true).await?;
        let [listed] = &fetched.plugins.expect("requested")[..] else {
            panic!("expected the referenced plugin");
        };
        assert_eq!(listed.id, "elsewhere");
        assert_eq!(listed.version, "1.0.0");
        assert_eq!(
            listed.source_origin.as_deref(),
            Some(plugin.origin.as_str())
        );

        let mut installed = record("0.9.0");
        installed.origin = catalog.origin.clone();
        let status = installed_status("elsewhere", &installed, &list_subscriptions().await?, &[]);
        assert_eq!(
            status.status,
            UpdateStatus::Unknown {
                reason: "its repository did not list it at the last refresh".into()
            },
            "a plugin the index references elsewhere is not offered from the index's origin"
        );

        // A plugin installed from the index's origin before it became an
        // index is not replaced by the one it now references.
        let plugins_dir = tempfile::TempDir::new()?;
        let dir = plugins_dir.path().join("elsewhere");
        std::fs::create_dir_all(&dir)?;
        installed.forge = Forge::Gitea;
        installed.store(&dir)?;
        std::fs::write(
            dir.join(PLUGIN_CONFIG_FILENAME),
            manifest_json("elsewhere", "0.9.0", HOST_REQUIREMENT),
        )?;
        let report = update_plugins_in(plugins_dir.path(), UpdateSelection::All).await?;
        let [failed] = &report.failed[..] else {
            panic!("expected one failure: {report:?}");
        };
        assert!(failed.error.contains("no longer available"), "{failed:?}");
        let report =
            auto_update::check_subscription(&added.repository, plugins_dir.path(), true).await?;
        assert!(
            report.updated.is_empty() && report.failed.is_empty(),
            "{report:?}"
        );
        assert!(plugin.downloads().is_empty(), "{:?}", plugin.downloads());
        assert_eq!(
            load_managed_record(plugins_dir.path(), "elsewhere")?.version,
            Version::new(0, 9, 0)
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn refreshing_every_repository_stores_listings_and_spares_rate_limited_hosts()
    -> anyhow::Result<()> {
        use lyra_db::DbAccess;

        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        let seeded = STATE.db.read(|db| repo_db::list(db))?;
        for repository in seeded {
            STATE
                .db
                .write(|db| repo_db::remove(db, repository.db_id.unwrap()))
                .await?;
        }
        let forge = catalog_forge(
            HOST_REQUIREMENT,
            HOST_REQUIREMENT,
            changed_at(HOST_REQUIREMENT),
        )
        .await?;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let limited = format!("http://{}", listener.local_addr()?);
        let limited_requests = Arc::new(Mutex::new(Vec::<String>::new()));
        let router = axum::Router::new().fallback({
            let requests = limited_requests.clone();
            move |uri: axum::http::Uri| async move {
                requests.lock().unwrap().push(uri.path().to_string());
                (
                    axum::http::StatusCode::TOO_MANY_REQUESTS,
                    [("retry-after", "30")],
                )
            }
        });
        tokio::spawn(async move { axum::serve(listener, router).await });
        for (id, origin) in [
            ("catalog", forge.origin.clone()),
            ("first", format!("{limited}/o/r")),
            ("second", format!("{limited}/o/s")),
        ] {
            STATE
                .db
                .write(|db| {
                    repo_db::create(
                        db,
                        &repo_db::PluginRepository {
                            db_id: None,
                            id: id.into(),
                            origin,
                            name: id.into(),
                            description: String::new(),
                            git_ref: None,
                            resolved_ref: None,
                            commit: None,
                            refreshed_at_ms: None,
                        },
                        &[],
                    )
                })
                .await?;
        }

        let stamp = STATE.db.read(|db| db.catalog_stamp());
        let report = refresh_repositories().await?;
        assert_eq!(
            STATE.db.read(|db| db.catalog_stamp()),
            stamp,
            "the catalog index holds no plugin listings, so a refresh must not make it stale"
        );

        let wait = "rate limiting requests. Try again in 30 seconds.";
        let failed: Vec<_> = report
            .failed
            .iter()
            .map(|failed| (failed.id.as_str(), failed.error.ends_with(wait)))
            .collect();
        assert_eq!(failed, [("first", true), ("second", true)], "{report:?}");
        assert_eq!(
            limited_requests.lock().unwrap().len(),
            1,
            "a rate-limited host is asked once: {:?}",
            limited_requests.lock().unwrap()
        );
        let view = |id: &str| {
            report
                .repositories
                .iter()
                .find(|view| view.repository.id == id)
                .expect("every subscription is returned")
        };
        let catalog = view("catalog");
        assert!(catalog.repository.refreshed_at_ms.is_some());
        assert_eq!(
            catalog
                .plugins
                .iter()
                .flatten()
                .map(|plugin| (&*plugin.id, &*plugin.version))
                .collect::<Vec<_>>(),
            [("same", "1.0.0"), ("changed", "2.0.0")]
        );
        assert_eq!(view("first").repository.refreshed_at_ms, None);
        assert_eq!(view("second").plugins.as_deref().map(<[_]>::len), Some(0));
        assert!(forge.downloads().is_empty(), "{:?}", forge.downloads());
        let stored = get_repository("catalog", true).await?;
        assert_eq!(
            shown(&stored.plugins.expect("requested")),
            shown(catalog.plugins.as_deref().expect("included"))
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn refreshes_skip_a_repository_removed_while_it_is_listed() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        let seeded = STATE.db.read(|db| repo_db::list(db))?;
        for repository in seeded {
            STATE
                .db
                .write(|db| repo_db::remove(db, repository.db_id.unwrap()))
                .await?;
        }
        let forge = catalog_forge(
            HOST_REQUIREMENT,
            HOST_REQUIREMENT,
            changed_at(HOST_REQUIREMENT),
        )
        .await?;
        /// Removes the `catalog` subscription once `refresh` is listing
        /// it, and subscribes another, which may take its freed node,
        /// before the listing finishes.
        async fn remove_while_listed<T>(
            forge: &TestForge,
            refresh: impl Future<Output = T> + Send + 'static,
        ) -> anyhow::Result<T>
        where
            T: Send + 'static,
        {
            let gate = forge.gate.lock().await;
            let refresh = tokio::spawn(refresh);
            forge.read_releases().await;
            remove_repository("catalog").await?;
            STATE
                .db
                .write(|db| {
                    repo_db::create(
                        db,
                        &repo_db::PluginRepository {
                            db_id: None,
                            id: "other".into(),
                            origin: "http://127.0.0.1:9/o/other".into(),
                            name: "Other".into(),
                            description: String::new(),
                            git_ref: None,
                            resolved_ref: None,
                            commit: None,
                            refreshed_at_ms: None,
                        },
                        &[repo_db::PluginRepositoryEntry {
                            db_id: None,
                            plugin_id: "other".into(),
                            subpath: None,
                            source_origin: None,
                            version: None,
                            name: None,
                            description: None,
                            commit: None,
                            manifest_digest: None,
                            scopes: None,
                            requires: None,
                            error: None,
                            scope_reasons: None,
                            scope_grants: None,
                            dependencies: None,
                            position: None,
                        }],
                    )
                })
                .await?;
            drop(gate);
            Ok(refresh.await?)
        }

        subscribe(&forge.origin, &[]).await?;
        let report = remove_while_listed(&forge, refresh_repositories()).await??;
        assert!(report.failed.is_empty(), "{report:?}");
        assert_eq!(
            report
                .repositories
                .iter()
                .map(|view| &*view.repository.origin)
                .collect::<Vec<_>>(),
            ["http://127.0.0.1:9/o/other"],
            "the removed repository is neither stored nor reported"
        );

        let seeded = STATE.db.read(|db| repo_db::list(db))?;
        for repository in seeded {
            STATE
                .db
                .write(|db| repo_db::remove(db, repository.db_id.unwrap()))
                .await?;
        }
        forge.requests.lock().unwrap().clear();
        subscribe(&forge.origin, &[]).await?;
        let error = remove_while_listed(&forge, refresh_repository("catalog"))
            .await?
            .unwrap_err();
        assert!(matches!(error, PluginRepoError::NotFound(_)), "{error:?}");

        let [other] = &STATE.db.read(|db| repo_db::list(db))?[..] else {
            panic!("only the other subscription remains");
        };
        assert_eq!(other.name, "Other");
        assert_eq!(other.refreshed_at_ms, None, "the other one is left alone");
        assert_eq!(
            STATE
                .db
                .read(|db| repo_db::entries(db, other.db_id.unwrap()))?
                .into_iter()
                .map(|entry| entry.plugin_id)
                .collect::<Vec<_>>(),
            ["other"]
        );
        Ok(())
    }

    #[tokio::test]
    async fn subscribing_a_subscribed_repository_again_is_rejected() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::plugins::testing::init_default_test_state()?;
        subscribe("http://127.0.0.1:9/o/r", &[]).await?;

        for (url, git_ref) in [
            ("http://127.0.0.1:9/O/R", None),
            ("http://127.0.0.1:9/o/r", Some("dev")),
        ] {
            let error = add_repository(url, git_ref).await.unwrap_err();
            assert!(
                matches!(error, PluginRepoError::Conflict(_)),
                "{url}: {error:?}"
            );
        }
        Ok(())
    }

    #[test]
    fn managed_plugin_ids_keeps_broken_records_and_skips_local_plugins() -> anyhow::Result<()> {
        let plugins_dir = tempfile::TempDir::new()?;
        std::fs::create_dir(plugins_dir.path().join("local"))?;
        std::fs::write(plugins_dir.path().join("stray.txt"), "")?;
        store_record(&plugins_dir.path().join("zeta"), "1.0.0")?;
        store_record(&plugins_dir.path().join("alpha"), "1.0.0")?;

        std::fs::create_dir(plugins_dir.path().join("broken"))?;
        std::fs::write(
            plugins_dir
                .path()
                .join("broken")
                .join(SOURCE_RECORD_FILENAME),
            "{",
        )?;

        assert_eq!(
            managed_plugin_ids(plugins_dir.path())?
                .into_iter()
                .collect::<Vec<_>>(),
            vec![
                "alpha".to_string(),
                "broken".to_string(),
                "zeta".to_string()
            ]
        );
        assert!(matches!(
            load_managed_record(plugins_dir.path(), "broken"),
            Err(PluginRepoError::Internal(_))
        ));
        assert!(managed_plugin_ids(&plugins_dir.path().join("absent"))?.is_empty());
        Ok(())
    }
}
