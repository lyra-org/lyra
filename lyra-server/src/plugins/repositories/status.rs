// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Where installed plugins stand against the releases their subscribed
//! repositories offer, and why an update to one waits for an admin.

use std::{
    collections::{
        BTreeMap,
        BTreeSet,
        HashMap,
    },
    path::Path,
};

use harmony_core::{
    plugin::{
        Dependency,
        PLUGIN_CONFIG_FILENAME,
        PluginManifest,
    },
    scopes::{
        EffectiveScopes,
        ScopeGrowth,
        ScopedPlugin,
    },
};
use harmony_http::HostEntry;
use harmony_repository::{
    ListedPlugin,
    SourceRecord,
};
use lyra_db::plugin_repositories as repo_db;

use crate::plugins::scopes::{
    Risk,
    ScopeDetail,
    ScopeGain,
    describe_hosts,
    host_entries,
    reach_risk,
    scope_gains,
};
use semver::{
    Version,
    VersionReq,
};

use super::{
    Subscription,
    find_subscription,
};

/// Whether a repository-managed plugin has a release to replace it with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum UpdateStatus {
    /// No release to replace the installed one with runs on this server,
    /// or pinned.
    UpToDate,
    /// A release that runs on this server replaces the installed one: a
    /// newer version, or the same version at another release while this
    /// server refuses the installed one for its requirement on the server.
    UpdateAvailable,
    /// No release the repository offers the plugin runs on this server;
    /// `requires` is the server requirement that excludes it.
    Incompatible { requires: String },
    /// The releases on offer are unknown, for `reason`.
    Unknown { reason: String },
}

impl UpdateStatus {
    /// Where the plugin installed at `record` stands against `offered`;
    /// `refused` when this server refuses the installed plugin for its
    /// requirement on the server and `offered` comes from the source it was
    /// installed from. An offered release always runs on this server.
    pub(super) fn compare(record: &SourceRecord, refused: bool, offered: &Offered) -> Self {
        match offered {
            Ok(offered) if offered.version > record.version => Self::UpdateAvailable,
            Ok(offered)
                if refused
                    && !record.pinned
                    && offered.version == record.version
                    && offered.commit != record.commit =>
            {
                Self::UpdateAvailable
            }
            Ok(_) => Self::UpToDate,
            Err(Unoffered::Incompatible { requires }) => Self::Incompatible {
                requires: requires.clone(),
            },
            Err(Unoffered::Unknown { reason }) => Self::Unknown {
                reason: reason.clone(),
            },
        }
    }
}

/// Whether this server refuses the installed plugin `id`, among the
/// `installed` manifests, for its requirement on the server; not when its
/// manifest cannot be read.
pub(super) fn refused_for_server(installed: &[PluginManifest], id: &str) -> bool {
    installed
        .iter()
        .find(|manifest| manifest.id == id)
        .is_some_and(|manifest| {
            !manifest
                .host_requirement
                .matches(crate::plugins::plugin_host().version())
        })
}

/// The release a repository offers one plugin on this server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OfferedRelease {
    /// The plugin's version at the release.
    pub(crate) version: Version,
    pub(crate) commit: String,
    /// The digest of the release's `plugin.json` the offer was read from.
    pub(crate) manifest_digest: String,
    /// The scopes the plugin declares at the release.
    pub(crate) scopes: Vec<String>,
    /// What its author says some of them are for at the release, by scope.
    pub(crate) scope_reasons: BTreeMap<String, String>,
    /// What the scopes taking a grant let it reach at the release, by
    /// scope.
    pub(crate) scope_grants: BTreeMap<String, Vec<String>>,
    /// The plugins it depends on at the release.
    pub(crate) dependencies: BTreeMap<String, Dependency>,
}

/// Why a repository offers one plugin no release on this server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Unoffered {
    /// `requires` is the server requirement that excludes this server.
    Incompatible {
        requires: String,
    },
    Unknown {
        reason: String,
    },
}

/// What a repository offers one plugin on this server: the release an
/// install would choose, or why there is none.
pub(super) type Offered = Result<OfferedRelease, Unoffered>;

/// The reason given for an entry stored without one, before entries
/// carried it.
pub(super) const UNSTORED_REASON: &str =
    "the repository offers no release of the plugin; refresh it for the reason";

const UNREADABLE_REASON: &str = "the stored release cannot be read; refresh the repository";

pub(super) fn listed_offer(plugin: &ListedPlugin) -> Offered {
    match &plugin.offer {
        Ok(offer) => Ok(OfferedRelease {
            version: offer.manifest.version.clone(),
            commit: offer.commit.clone(),
            manifest_digest: offer.manifest_digest.clone(),
            scopes: offer.manifest.scopes.clone(),
            scope_reasons: offer.manifest.scope_reasons.clone(),
            scope_grants: offer.manifest.scope_grants.clone(),
            dependencies: offer.manifest.dependencies.clone(),
        }),
        Err(error) => Err(match error.required_host() {
            Some(requires) => Unoffered::Incompatible {
                requires: requires.to_string(),
            },
            None => Unoffered::Unknown {
                reason: error.to_string(),
            },
        }),
    }
}

pub(super) fn stored_offer(entry: &repo_db::PluginRepositoryEntry) -> Offered {
    let (Some(version), Some(commit), Some(manifest_digest)) =
        (&entry.version, &entry.commit, &entry.manifest_digest)
    else {
        return Err(match &entry.requires {
            Some(requires) => Unoffered::Incompatible {
                requires: requires.clone(),
            },
            None => Unoffered::Unknown {
                reason: stored_error(entry),
            },
        });
    };
    let unreadable = |_| Unoffered::Unknown {
        reason: UNREADABLE_REASON.to_string(),
    };
    let dependencies = entry
        .dependencies
        .iter()
        .flatten()
        .map(|dependency| {
            let version = VersionReq::parse(&dependency.version).map_err(unreadable)?;
            let optional = dependency.optional;
            Ok((
                dependency.plugin_id.clone(),
                Dependency { version, optional },
            ))
        })
        .collect::<Result<_, Unoffered>>()?;
    let scopes = entry.scopes.clone().unwrap_or_default();
    let scope_grants: BTreeMap<String, Vec<String>> = entry
        .scope_grants
        .iter()
        .flatten()
        .map(|grant| (grant.scope.clone(), grant.items.clone()))
        .collect();
    // A release no manifest parser would have offered: one stored before
    // the scope listed hosts, or with a host that does not read back as a
    // manifest's own.
    if scopes.iter().any(|scope| scope == harmony_http::SCOPE) {
        let listed = scope_grants
            .get(harmony_http::SCOPE)
            .and_then(|items| host_entries(items).ok());
        if !listed.is_some_and(|hosts| {
            hosts
                .iter()
                .all(|host| !matches!(host, HostEntry::NamedBy { .. }))
        }) {
            return Err(Unoffered::Unknown {
                reason: UNREADABLE_REASON.to_string(),
            });
        }
    }
    Ok(OfferedRelease {
        version: Version::parse(version).map_err(unreadable)?,
        commit: commit.clone(),
        manifest_digest: manifest_digest.clone(),
        scopes,
        scope_grants,
        scope_reasons: entry
            .scope_reasons
            .iter()
            .flatten()
            .map(|reason| (reason.scope.clone(), reason.reason.clone()))
            .collect(),
        dependencies,
    })
}

/// Why the stored `entry` has no release, as its listing gave it.
pub(super) fn stored_error(entry: &repo_db::PluginRepositoryEntry) -> String {
    entry
        .error
        .clone()
        .unwrap_or_else(|| UNSTORED_REASON.to_string())
}

/// The dependencies a subscription stores for `offered`.
pub(super) fn stored_dependencies(offered: &OfferedRelease) -> Vec<repo_db::PluginDependency> {
    offered
        .dependencies
        .iter()
        .map(|(plugin_id, dependency)| repo_db::PluginDependency {
            plugin_id: plugin_id.clone(),
            version: dependency.version.to_string(),
            optional: dependency.optional,
        })
        .collect()
}

/// The scope reasons a subscription stores for `offered`.
pub(super) fn stored_scope_reasons(offered: &OfferedRelease) -> Vec<repo_db::PluginScopeReason> {
    offered
        .scope_reasons
        .iter()
        .map(|(scope, reason)| repo_db::PluginScopeReason {
            scope: scope.clone(),
            reason: reason.clone(),
        })
        .collect()
}

/// The scope grants a subscription stores for `offered`.
pub(super) fn stored_scope_grants(offered: &OfferedRelease) -> Vec<repo_db::PluginScopeGrant> {
    offered
        .scope_grants
        .iter()
        .map(|(scope, items)| repo_db::PluginScopeGrant {
            scope: scope.clone(),
            items: items.clone(),
        })
        .collect()
}

/// Why an update waits for an admin.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Hold {
    /// The release lets plugins reach more than they could before, in
    /// scopes, in hosts under the outbound HTTP scope, or both: the updated
    /// plugin, or installed plugins depending on it, keyed by id. An update
    /// that names the release grants them.
    AddsReach { gains: BTreeMap<String, ScopeGain> },
    /// Plugins depend on this one at versions outside the release's; no
    /// update applies until they change.
    BreaksDependents { dependents: Vec<Requirement> },
    /// The release depends on plugins that would be missing or at
    /// versions outside its requirements; no update applies until they
    /// change.
    UnmetDependencies { dependencies: Vec<Requirement> },
    /// The release would leave `plugins`, sorted, depending on each other
    /// in a cycle, which none of them loads in; no update applies until
    /// they change.
    DependencyCycle { plugins: Vec<String> },
}

impl std::fmt::Display for Hold {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let requirements = |requirements: &[Requirement]| {
            requirements
                .iter()
                .map(|requirement| format!("{} {}", requirement.id, requirement.requires))
                .collect::<Vec<_>>()
                .join(", ")
        };
        match self {
            Self::AddsReach { gains } => {
                let reaches = gains
                    .iter()
                    .map(|(id, ScopeGain { growth, .. })| {
                        let unknown = growth
                            .unresolved
                            .iter()
                            .map(|dependency| format!("unknown dependency {dependency}"));
                        let hosts = gained_hosts(growth);
                        let hosts = (!hosts.is_empty())
                            .then(|| format!("hosts {}", describe_hosts(&hosts)));
                        let reached: Vec<_> = growth
                            .scopes
                            .iter()
                            .cloned()
                            .chain(hosts)
                            .chain(unknown)
                            .collect();
                        format!("{id} ({})", reached.join(", "))
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                write!(f, "lets plugins reach more: {reaches}")
            }
            Self::BreaksDependents { dependents } => {
                write!(f, "breaks dependents {}", requirements(dependents))
            }
            Self::UnmetDependencies { dependencies } => {
                write!(f, "needs {}", requirements(dependencies))
            }
            Self::DependencyCycle { plugins } => {
                write!(f, "forms a dependency cycle of {}", plugins.join(", "))
            }
        }
    }
}

/// The hosts `growth` lets a plugin newly send requests to, an entry naming
/// a setting with the plugin whose setting it is. Any host when the plugin
/// newly reaches the outbound HTTP scope through a plugin listing none, as
/// an installed dependency from before hosts were listed, whether or not it
/// reached the scope before, or when what it gains cannot be read.
pub(crate) fn gained_hosts(growth: &ScopeGrowth) -> Vec<HostEntry> {
    if growth.ungranted.contains(harmony_http::SCOPE) {
        return vec![HostEntry::Any];
    }
    match growth.grants.get(harmony_http::SCOPE) {
        Some(items) => host_entries(items).unwrap_or_else(|_| vec![HostEntry::Any]),
        None => Vec::new(),
    }
}

/// One plugin's version requirement on another: `id` is the dependent in
/// [`Hold::BreaksDependents`] and the dependency in
/// [`Hold::UnmetDependencies`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Requirement {
    pub(crate) id: String,
    pub(crate) requires: String,
}

/// A release an update would install, for [`holds`].
pub(super) struct Candidate<'a> {
    pub(super) id: &'a str,
    pub(super) release: &'a OfferedRelease,
    /// Whether the request named the release, granting the scopes it lets
    /// plugins reach.
    pub(super) approved: bool,
}

/// A plugin as [`holds`] and previews weigh what it reaches: installed,
/// or at a release.
#[derive(Clone, Copy)]
pub(super) enum Reach<'a> {
    Installed(&'a PluginManifest),
    Release(&'a str, &'a OfferedRelease),
}

impl Reach<'_> {
    /// What this version's author says `scope` is for.
    pub(super) fn scope_reason(&self, scope: &str) -> Option<String> {
        let reasons = match self {
            Self::Installed(manifest) => &manifest.scope_reasons,
            Self::Release(_, release) => &release.scope_reasons,
        };
        reasons.get(scope).cloned()
    }

    /// The hosts this version reaches through `scope`, when it is the
    /// outbound HTTP scope: the ones it lists, or any host when it lists
    /// none that can be read, as an install from before hosts were listed,
    /// which holds count as reaching any.
    pub(super) fn scope_hosts(&self, scope: &str) -> Option<Vec<HostEntry>> {
        (scope == harmony_http::SCOPE).then(|| {
            self.scope_grant(scope)
                .and_then(|items| host_entries(items).ok())
                .unwrap_or_else(|| vec![HostEntry::Any])
        })
    }

    /// What this version says of `scope`, for the effects it gives.
    pub(super) fn scope_detail(&self, scope: &str) -> ScopeDetail {
        ScopeDetail {
            author_reason: self.scope_reason(scope),
            hosts: self.scope_hosts(scope),
        }
    }
}

impl ScopedPlugin for Reach<'_> {
    fn id(&self) -> &str {
        match self {
            Self::Installed(manifest) => &manifest.id,
            Self::Release(id, _) => id,
        }
    }

    fn scopes(&self) -> &[String] {
        match self {
            Self::Installed(manifest) => &manifest.scopes,
            Self::Release(_, release) => &release.scopes,
        }
    }

    fn scope_grant(&self, scope: &str) -> Option<&[String]> {
        match self {
            Self::Installed(manifest) => manifest.scope_grant(scope),
            Self::Release(_, release) => release.scope_grants.get(scope).map(Vec::as_slice),
        }
    }

    fn dependency_ids(&self) -> impl Iterator<Item = &str> {
        let dependencies = match self {
            Self::Installed(manifest) => &manifest.dependencies,
            Self::Release(_, release) => &release.dependencies,
        };
        dependencies.keys().map(String::as_str)
    }
}

/// What installing `candidate` over `plugins`, which may hold other
/// updates, lets each plugin newly reach, as a hold when anything.
fn scope_hold(
    installed: &[Reach<'_>],
    plugins: &[Reach<'_>],
    candidate: &Candidate<'_>,
) -> Option<Hold> {
    let gains = scope_gains(
        installed,
        plugins,
        &Reach::Release(candidate.id, candidate.release),
        Reach::scope_detail,
    );
    (!gains.is_empty()).then_some(Hold::AddsReach { gains })
}

/// Which of `candidates`, installed together over the `installed`
/// plugins, wait, and why. A candidate not approved waits when it lets a
/// plugin reach new scopes or hosts, against the installed plugins or against the
/// plugins as they would be afterwards: the installed ones with each other
/// candidate not held replaced by its release. Dependencies are judged
/// against the latter, cycles among them included. Holding one can change
/// what another reaches or break it, so this repeats until no further
/// candidate is held. A dependency problem takes precedence over added
/// reach, which approval cannot resolve.
pub(super) fn holds(
    installed: &[PluginManifest],
    candidates: &[Candidate<'_>],
) -> HashMap<String, Hold> {
    let current: Vec<Reach<'_>> = installed.iter().map(Reach::Installed).collect();
    let mut held: HashMap<String, Hold> = candidates
        .iter()
        .filter(|candidate| !candidate.approved)
        .filter_map(|candidate| {
            Some((
                candidate.id.to_string(),
                scope_hold(&current, &current, candidate)?,
            ))
        })
        .collect();
    loop {
        let mut after: BTreeMap<&str, (&Version, &BTreeMap<String, Dependency>)> = installed
            .iter()
            .map(|manifest| {
                (
                    manifest.id.as_str(),
                    (&manifest.version, &manifest.dependencies),
                )
            })
            .collect();
        for candidate in candidates {
            if !held.contains_key(candidate.id) {
                let release = candidate.release;
                after.insert(candidate.id, (&release.version, &release.dependencies));
            }
        }
        let mut changed = Vec::new();
        for candidate in candidates {
            if matches!(held.get(candidate.id), None | Some(Hold::AddsReach { .. }))
                && let Some(hold) = dependency_hold(candidate, &after)
            {
                changed.push((candidate.id.to_string(), hold));
            } else if !candidate.approved
                && !held.contains_key(candidate.id)
                && let Some(hold) = scope_hold(
                    &current,
                    &others_after(&current, candidates, &held, candidate),
                    candidate,
                )
            {
                changed.push((candidate.id.to_string(), hold));
            }
        }
        if changed.is_empty() {
            return held;
        }
        held.extend(changed);
    }
}

/// The highest risk among the plugins that approving `releases` together
/// lets newly reach anything, as their risk would be afterwards; standard
/// when it lets none. What each plugin reaches over the `before` plugins is
/// compared with what it reaches over them with every release installed,
/// each replacing the plugin of its id.
pub(super) fn approved_risk(
    before: &[PluginManifest],
    releases: &[(&str, &OfferedRelease)],
) -> Risk {
    let host = crate::plugins::plugin_host();
    let before: Vec<Reach<'_>> = before.iter().map(Reach::Installed).collect();
    let mut after = before.clone();
    for (id, release) in releases {
        after.retain(|plugin| plugin.id() != *id);
        after.push(Reach::Release(id, release));
    }
    let in_before = |id: &str| before.iter().find(|plugin| plugin.id() == id);
    let in_after = |id: &str| after.iter().find(|plugin| plugin.id() == id);
    after
        .iter()
        .filter_map(|plugin| {
            let previous = in_before(plugin.id())
                .map(|previous| EffectiveScopes::of(&host, previous, in_before))
                .unwrap_or_default();
            let reach = EffectiveScopes::of(&host, plugin, in_after);
            (!reach.added_since(&previous, &host).is_empty()).then(|| reach_risk(&reach).risk)
        })
        .max()
        .unwrap_or(Risk::Standard)
}

/// The `current` plugins with every candidate but `candidate` that is not
/// `held` replaced by its release.
fn others_after<'a>(
    current: &[Reach<'a>],
    candidates: &[Candidate<'a>],
    held: &HashMap<String, Hold>,
    candidate: &Candidate<'_>,
) -> Vec<Reach<'a>> {
    let mut plugins = current.to_vec();
    for other in candidates {
        if other.id == candidate.id || held.contains_key(other.id) {
            continue;
        }
        plugins.retain(|plugin| plugin.id() != other.id);
        plugins.push(Reach::Release(other.id, other.release));
    }
    plugins
}

/// Why installing `candidate` would leave `after` with a plugin that
/// cannot load.
fn dependency_hold(
    candidate: &Candidate<'_>,
    after: &BTreeMap<&str, (&Version, &BTreeMap<String, Dependency>)>,
) -> Option<Hold> {
    let release = candidate.release;
    let dependents: Vec<Requirement> = after
        .iter()
        .filter(|(id, _)| **id != candidate.id)
        .filter_map(|(id, (_, dependencies))| {
            let dependency = dependencies.get(candidate.id)?;
            (!dependency.version.matches(&release.version)).then(|| Requirement {
                id: id.to_string(),
                requires: dependency.version.to_string(),
            })
        })
        .collect();
    if !dependents.is_empty() {
        return Some(Hold::BreaksDependents { dependents });
    }
    let dependencies: Vec<Requirement> = release
        .dependencies
        .iter()
        .filter(|(id, dependency)| match after.get(id.as_str()) {
            Some((version, _)) => !dependency.version.matches(version),
            None => !dependency.optional,
        })
        .map(|(id, dependency)| Requirement {
            id: id.clone(),
            requires: dependency.version.to_string(),
        })
        .collect();
    if !dependencies.is_empty() {
        return Some(Hold::UnmetDependencies { dependencies });
    }
    let cycle = cycle_through(candidate.id, after);
    (!cycle.is_empty()).then_some(Hold::DependencyCycle { plugins: cycle })
}

/// The plugins of `after`, sorted, that `id` depends on and that depend on
/// it, `id` among them, when it is in a cycle; a dependency counts once
/// it is present, required or not, as it does when plugins load.
fn cycle_through(
    id: &str,
    after: &BTreeMap<&str, (&Version, &BTreeMap<String, Dependency>)>,
) -> Vec<String> {
    let reached = |from: &str| {
        let mut reached = BTreeSet::new();
        let mut stack = vec![from];
        while let Some(current) = stack.pop() {
            for dependency in after[current].1.keys() {
                if let Some((dependency, _)) = after.get_key_value(dependency.as_str())
                    && reached.insert(*dependency)
                {
                    stack.push(dependency);
                }
            }
        }
        reached
    };
    let from_id = reached(id);
    if !from_id.contains(id) {
        return Vec::new();
    }
    from_id
        .into_iter()
        .filter(|plugin| *plugin == id || reached(plugin).contains(id))
        .map(ToString::to_string)
        .collect()
}

/// The manifests of the plugins in `plugins_dir`, as installed on disk;
/// unreadable ones, and those in a directory their id does not name, which
/// the runtime refuses, are left out.
pub(crate) fn installed_manifests(plugins_dir: &Path) -> Vec<PluginManifest> {
    let Ok(entries) = std::fs::read_dir(plugins_dir) else {
        return Vec::new();
    };
    let host = crate::plugins::plugin_host();
    entries
        .filter_map(Result::ok)
        .filter(|entry| !entry.file_name().to_string_lossy().starts_with('.'))
        .filter_map(|entry| {
            let config = std::fs::read_to_string(entry.path().join(PLUGIN_CONFIG_FILENAME)).ok()?;
            let manifest = PluginManifest::from_json(&config, &host).ok()?;
            (entry.file_name() == manifest.id.as_str()).then_some(manifest)
        })
        .collect()
}

/// Where an installed plugin stands against its subscribed repository.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InstalledStatus {
    pub(crate) status: UpdateStatus,
    /// The release the repository offers, when it offers one.
    pub(crate) offered: Option<OfferedRelease>,
    /// Why an available update waits for an admin.
    pub(crate) hold: Option<Hold>,
}

/// Where each installed plugin in `records` stands relative to the
/// subscribed repository it was installed from, using only the releases
/// the subscriptions stored and the `installed` manifests: no forge call is
/// made. Pinned plugins are always up to date. Without a subscription for
/// the same origin and ref that lists a plugin, the answer is `Unknown`.
/// Holds are judged as if every available update were installed together.
pub(crate) fn installed_statuses(
    records: &[(String, SourceRecord)],
    subscriptions: &[Subscription],
    installed: &[PluginManifest],
) -> HashMap<String, InstalledStatus> {
    let mut statuses: HashMap<String, InstalledStatus> = records
        .iter()
        .map(|(id, record)| {
            let status =
                offered_status(id, record, refused_for_server(installed, id), subscriptions);
            (id.clone(), status)
        })
        .collect();
    let candidates: Vec<Candidate<'_>> = statuses
        .iter()
        .filter(|(_, status)| status.status == UpdateStatus::UpdateAvailable)
        .filter_map(|(id, status)| {
            Some(Candidate {
                id,
                release: status.offered.as_ref()?,
                approved: false,
            })
        })
        .collect();
    let mut held = holds(installed, &candidates);
    for (id, status) in &mut statuses {
        status.hold = held.remove(id);
    }
    statuses
}

fn offered_status(
    plugin_id: &str,
    record: &SourceRecord,
    refused: bool,
    subscriptions: &[Subscription],
) -> InstalledStatus {
    let status = |status| InstalledStatus {
        status,
        offered: None,
        hold: None,
    };
    if record.pinned {
        return status(UpdateStatus::UpToDate);
    }
    let unknown = |reason: &str| {
        status(UpdateStatus::Unknown {
            reason: reason.to_string(),
        })
    };
    let Some(subscription) =
        find_subscription(subscriptions, &record.origin, record.git_ref.as_deref())
    else {
        return unknown("no subscribed repository has its origin and ref");
    };
    let Some(entry) = subscription.entries.iter().find(|entry| {
        entry.plugin_id == plugin_id
            && entry.subpath == record.subpath
            && entry.source_origin.is_none()
    }) else {
        return unknown(match subscription.repository.refreshed_at_ms {
            None => "its repository has not been refreshed yet",
            Some(_) => "its repository did not list it at the last refresh",
        });
    };
    let offered = stored_offer(entry);
    InstalledStatus {
        status: UpdateStatus::compare(record, refused, &offered),
        offered: offered.ok(),
        hold: None,
    }
}

#[cfg(test)]
mod tests {
    use super::{
        super::plugin_access,
        *,
    };
    use crate::plugins::scopes::{
        Effect,
        PluginEffect,
        Risk,
        RiskAssessment,
    };

    fn dependencies(requirements: &[(&str, &str)]) -> BTreeMap<String, Dependency> {
        requirements
            .iter()
            .map(|(id, requires)| {
                let version = VersionReq::parse(requires).expect("requirement");
                (
                    id.to_string(),
                    Dependency {
                        version,
                        optional: false,
                    },
                )
            })
            .collect()
    }

    fn manifest(id: &str, version: &str, requires: &[(&str, &str)]) -> PluginManifest {
        PluginManifest {
            schema_version: 1,
            id: id.into(),
            name: id.into(),
            version: Version::parse(version).expect("version"),
            host_requirement: VersionReq::STAR,
            description: String::new(),
            entrypoint: None,
            scopes: Vec::new(),
            scope_reasons: BTreeMap::new(),
            scope_grants: BTreeMap::new(),
            dependencies: dependencies(requires),
        }
    }

    fn release(version: &str, requires: &[(&str, &str)]) -> OfferedRelease {
        OfferedRelease {
            version: Version::parse(version).expect("version"),
            commit: "2".repeat(40),
            manifest_digest: "d".repeat(64),
            scopes: Vec::new(),
            scope_reasons: BTreeMap::new(),
            scope_grants: BTreeMap::new(),
            dependencies: dependencies(requires),
        }
    }

    fn requirement(id: &str, requires: &str) -> Requirement {
        Requirement {
            id: id.into(),
            requires: requires.into(),
        }
    }

    /// The holds of `releases`, installed together over `installed`.
    fn held(
        installed: &[PluginManifest],
        releases: &[(&str, &OfferedRelease)],
    ) -> BTreeMap<String, Hold> {
        held_approving(installed, releases, &[])
    }

    /// [`held`], with the `approved` releases named by the request. Gains
    /// are reduced to the scopes and unknown dependencies reached, as
    /// [`gain`] builds them.
    fn held_approving(
        installed: &[PluginManifest],
        releases: &[(&str, &OfferedRelease)],
        approved: &[&str],
    ) -> BTreeMap<String, Hold> {
        let candidates: Vec<_> = releases
            .iter()
            .map(|(id, release)| Candidate {
                id,
                release,
                approved: approved.contains(id),
            })
            .collect();
        holds(installed, &candidates)
            .into_iter()
            .map(|(id, hold)| match hold {
                Hold::AddsReach { gains } => {
                    let gains = gains
                        .into_iter()
                        .map(|(id, gained)| {
                            let growth = ScopeGrowth {
                                scopes: gained.growth.scopes,
                                unresolved: gained.growth.unresolved,
                                ..ScopeGrowth::default()
                            };
                            (id, gain(growth))
                        })
                        .collect();
                    (id, Hold::AddsReach { gains })
                }
                hold => (id, hold),
            })
            .collect()
    }

    fn gain(growth: ScopeGrowth) -> ScopeGain {
        ScopeGain {
            growth,
            effects: Vec::new(),
            risk: RiskAssessment::of(&[]),
            previous_risk: Risk::Standard,
        }
    }

    /// An [`Hold::AddsReach`] letting each plugin reach its scopes.
    fn adds(gains: &[(&str, &[&str])]) -> Hold {
        Hold::AddsReach {
            gains: gains
                .iter()
                .map(|(id, scopes)| {
                    let scopes = scopes.iter().map(ToString::to_string).collect();
                    let growth = ScopeGrowth {
                        scopes,
                        ..ScopeGrowth::default()
                    };
                    (id.to_string(), gain(growth))
                })
                .collect(),
        }
    }

    fn with_scopes(mut manifest: PluginManifest, scopes: &[&str]) -> PluginManifest {
        manifest.scopes = scopes.iter().map(ToString::to_string).collect();
        manifest
    }

    #[test]
    fn releases_that_need_each_other_install_together() {
        let installed = [
            manifest("a", "1.0.0", &[]),
            manifest("b", "1.0.0", &[("a", "^1")]),
        ];
        let a = release("2.0.0", &[]);
        let b = release("2.0.0", &[("a", "^2")]);

        assert!(held(&installed, &[("a", &a), ("b", &b)]).is_empty());
        assert_eq!(
            held(&installed, &[("a", &a)]),
            [(
                "a".into(),
                Hold::BreaksDependents {
                    dependents: vec![requirement("b", "^1")],
                }
            )]
            .into()
        );
        assert_eq!(
            held(&installed, &[("b", &b)]),
            [(
                "b".into(),
                Hold::UnmetDependencies {
                    dependencies: vec![requirement("a", "^2")],
                }
            )]
            .into()
        );
    }

    #[test]
    fn releases_closing_a_dependency_cycle_are_held() {
        let installed = [
            manifest("a", "1.0.0", &[("b", "^1")]),
            manifest("b", "1.0.0", &[]),
            manifest("c", "1.0.0", &[("a", "^1")]),
        ];
        let b = release("1.1.0", &[("c", "^1")]);
        let mut optional = b.clone();
        optional
            .dependencies
            .values_mut()
            .for_each(|dependency| dependency.optional = true);
        let cycle = Hold::DependencyCycle {
            plugins: vec!["a".into(), "b".into(), "c".into()],
        };

        assert_eq!(
            held(&installed, &[("b", &b)]),
            [("b".into(), cycle.clone())].into()
        );
        assert_eq!(
            held(&installed, &[("b", &optional)]),
            [("b".into(), cycle)].into(),
            "an optional dependency that is present orders loading too"
        );
        let a = release("1.1.0", &[]);
        assert!(
            held(&installed, &[("a", &a), ("b", &b)]).is_empty(),
            "b closes no cycle once a no longer depends on it"
        );
        let breaks = release("2.0.0", &[]);
        assert_eq!(
            held(&installed, &[("a", &breaks), ("b", &b)]),
            [
                (
                    "a".into(),
                    Hold::BreaksDependents {
                        dependents: vec![requirement("c", "^1")],
                    }
                ),
                (
                    "b".into(),
                    Hold::DependencyCycle {
                        plugins: vec!["a".into(), "b".into(), "c".into()],
                    }
                ),
            ]
            .into(),
            "holding a keeps its dependency on b, which b's release closes"
        );
    }

    #[test]
    fn holding_a_release_holds_the_releases_that_need_it() {
        let installed = [
            manifest("a", "1.0.0", &[]),
            manifest("b", "1.0.0", &[]),
            manifest("c", "1.0.0", &[("a", "^1")]),
        ];
        let a = release("2.0.0", &[]);
        let b = release("2.0.0", &[("a", "^2")]);

        assert_eq!(
            held(&installed, &[("a", &a), ("b", &b)]),
            [
                (
                    "a".into(),
                    Hold::BreaksDependents {
                        dependents: vec![requirement("c", "^1")],
                    }
                ),
                (
                    "b".into(),
                    Hold::UnmetDependencies {
                        dependencies: vec![requirement("a", "^2")],
                    }
                ),
            ]
            .into()
        );
    }

    #[test]
    fn releases_needing_a_missing_plugin_wait_for_it_unless_it_is_optional() {
        let installed = [manifest("a", "1.0.0", &[])];
        let needs = release("2.0.0", &[("missing", "^1")]);
        let mut optional = needs.clone();
        optional
            .dependencies
            .values_mut()
            .for_each(|dependency| dependency.optional = true);

        assert_eq!(
            held(&installed, &[("a", &needs)]),
            [(
                "a".into(),
                Hold::UnmetDependencies {
                    dependencies: vec![requirement("missing", "^1")],
                }
            )]
            .into()
        );
        assert!(
            held_approving(&installed, &[("a", &optional)], &["a"]).is_empty(),
            "a missing optional dependency is no dependency problem"
        );
        assert_eq!(
            held(&installed, &[("a", &optional)]),
            [(
                "a".into(),
                Hold::AddsReach {
                    gains: [(
                        "a".into(),
                        gain(ScopeGrowth {
                            unresolved: ["missing".into()].into(),
                            ..ScopeGrowth::default()
                        })
                    )]
                    .into(),
                }
            )]
            .into(),
            "what it reaches once installed is unknown"
        );
    }

    #[test]
    fn dependency_problems_outrank_added_scopes() {
        let installed = [
            manifest("a", "1.0.0", &[]),
            manifest("b", "1.0.0", &[("a", "^1")]),
        ];
        let mut a = release("2.0.0", &[]);
        a.scopes = vec!["lyra.metadata".into()];

        assert_eq!(
            held(&installed, &[("a", &a)]),
            [(
                "a".into(),
                Hold::BreaksDependents {
                    dependents: vec![requirement("b", "^1")],
                }
            )]
            .into()
        );
        let mut alone = installed.to_vec();
        alone.pop();
        assert_eq!(
            held(&alone, &[("a", &a)]),
            [("a".into(), adds(&[("a", &["lyra.metadata"])]))].into()
        );
    }

    #[test]
    fn releases_are_held_for_scopes_their_dependents_would_reach() {
        let installed = [
            with_scopes(manifest("a", "1.0.0", &[]), &["lyra.metadata"]),
            with_scopes(manifest("b", "1.0.0", &[("a", "^1")]), &["lyra.favorites"]),
        ];
        let mut a = release("1.1.0", &[]);
        a.scopes = vec!["lyra.metadata".into(), "harmony.http".into()];

        assert_eq!(
            held(&installed, &[("a", &a)]),
            [(
                "a".into(),
                adds(&[("a", &["harmony.http"]), ("b", &["harmony.http"])])
            )]
            .into()
        );
        assert!(held_approving(&installed, &[("a", &a)], &["a"]).is_empty());
    }

    #[test]
    fn releases_are_held_for_scopes_they_would_reach_through_new_dependencies() {
        let installed = [
            manifest("a", "1.0.0", &[]),
            with_scopes(manifest("http", "1.0.0", &[]), &["harmony.http"]),
        ];
        let a = release("1.1.0", &[("http", "^1")]);

        assert_eq!(
            held(&installed, &[("a", &a)]),
            [("a".into(), adds(&[("a", &["harmony.http"])]))].into()
        );
    }

    #[test]
    fn approving_one_release_does_not_approve_what_another_reaches_through_it() {
        let installed = [manifest("a", "1.0.0", &[]), manifest("b", "1.0.0", &[])];
        let a = release("1.1.0", &[("b", "^1")]);
        let mut b = release("1.1.0", &[]);
        b.scopes = vec!["harmony.http".into()];

        assert!(
            held(&installed, &[("a", &a)]).is_empty(),
            "a reaches nothing new through the installed b"
        );
        assert_eq!(
            held_approving(&installed, &[("a", &a), ("b", &b)], &["b"]),
            [("a".into(), adds(&[("a", &["harmony.http"])]))].into()
        );
    }

    #[test]
    fn held_releases_describe_what_each_plugin_newly_reaches_and_its_risk() {
        let installed = [
            manifest("a", "1.0.0", &[]),
            with_scopes(manifest("b", "1.0.0", &[("a", "^1")]), &["lyra.favorites"]),
        ];
        let mut a = release("1.1.0", &[]);
        a.scopes = vec!["harmony.http".into()];
        let candidates = [Candidate {
            id: "a",
            release: &a,
            approved: false,
        }];

        let Some(Hold::AddsReach { gains }) = holds(&installed, &candidates).remove("a") else {
            panic!("a is held for its scopes");
        };
        let effects = |id: &str| {
            gains[id]
                .effects
                .iter()
                .map(|effect| (effect.effect, effect.plugins()))
                .collect::<Vec<_>>()
        };
        let egress = vec![(Effect::Egress, ["a"].into())];
        assert_eq!(
            (effects("a"), gains["a"].previous_risk, gains["a"].risk.risk),
            (egress.clone(), Risk::Standard, Risk::Standard)
        );
        assert_eq!(
            (effects("b"), gains["b"].previous_risk, gains["b"].risk.risk),
            (egress, Risk::Standard, Risk::Elevated),
            "b sends data off the server through a, and touches its favorites"
        );
    }

    #[test]
    fn previous_risk_is_the_installed_plugins() {
        let installed = [
            with_scopes(manifest("a", "1.0.0", &[("d", "^1")]), &["lyra.favorites"]),
            with_scopes(manifest("c", "1.0.0", &[]), &["harmony.http"]),
            with_scopes(manifest("d", "1.0.0", &[]), &["harmony.http"]),
        ];
        let mut a = release("1.1.0", &[("c", "^1"), ("d", "^1")]);
        a.scopes = vec!["lyra.favorites".into()];
        let d = release("1.1.0", &[]);
        let candidates = [
            Candidate {
                id: "a",
                release: &a,
                approved: false,
            },
            Candidate {
                id: "d",
                release: &d,
                approved: false,
            },
        ];

        let Some(Hold::AddsReach { gains }) = holds(&installed, &candidates).remove("a") else {
            panic!("a is held for reaching http through c once d drops it");
        };
        assert_eq!(
            (gains["a"].previous_risk, gains["a"].risk.risk),
            (Risk::Elevated, Risk::Elevated),
            "installed a already sends favorites off the server through d"
        );
    }

    #[test]
    fn approved_risk_is_the_highest_among_the_plugins_reaching_more() {
        let exposing = with_scopes(manifest("api", "1.0.0", &[]), &["lyra.api"]);
        let mut api = release("1.0.0", &[]);
        api.scopes = vec!["lyra.api".into()];
        let mut tagging = release("1.0.0", &[]);
        tagging.scopes = vec!["lyra.tags".into()];
        let mut grown = release("1.1.0", &[]);
        grown.scopes = vec!["lyra.api".into(), "lyra.tags".into()];

        assert_eq!(approved_risk(&[], &[("api", &api)]), Risk::High);
        assert_eq!(approved_risk(&[], &[("tags", &tagging)]), Risk::Standard);
        assert_eq!(
            approved_risk(std::slice::from_ref(&exposing), &[("api", &api)]),
            Risk::Standard,
            "a reinstall reaching nothing new grants nothing"
        );
        assert_eq!(
            approved_risk(&[exposing], &[("api", &grown)]),
            Risk::High,
            "a plugin at high risk reaching more is approved at high risk"
        );
    }

    #[test]
    fn approved_risk_judges_the_releases_together() {
        let installed = [
            manifest(
                "dependent",
                "1.0.0",
                &[("a", "^1"), ("b", "^1"), ("c", "^1"), ("d", "^1")],
            ),
            manifest("a", "1.0.0", &[]),
            manifest("b", "1.0.0", &[]),
            manifest("c", "1.0.0", &[]),
            manifest("d", "1.0.0", &[]),
        ];
        let releasing = |scope: &str| {
            let mut release = release("1.1.0", &[]);
            release.scopes = vec![scope.into()];
            release
        };
        let (sends, reads) = (releasing("harmony.http"), releasing("lyra.users"));
        let releases = [("a", &sends), ("b", &sends), ("c", &reads), ("d", &reads)];

        for release in releases {
            assert_eq!(approved_risk(&installed, &[release]), Risk::Standard);
        }
        assert_eq!(
            approved_risk(&installed, &releases),
            Risk::High,
            "the dependent sends every user's account details off the server"
        );
    }

    #[test]
    fn approved_risk_counts_what_a_plugin_reaches_through_another_approved_release() {
        let installed = [manifest("helper", "1.0.0", &[])];
        let mut helper = release("1.1.0", &[]);
        helper.scopes = vec!["lyra.api".into()];
        let caller = release("1.0.0", &[("helper", "^1")]);

        assert_eq!(
            approved_risk(&installed, &[("caller", &caller)]),
            Risk::Standard
        );
        assert_eq!(
            approved_risk(&installed, &[("caller", &caller), ("helper", &helper)]),
            Risk::High
        );
    }

    fn reasons(given: &[(&str, &str)]) -> BTreeMap<String, String> {
        given
            .iter()
            .map(|(scope, reason)| (scope.to_string(), reason.to_string()))
            .collect()
    }

    fn explained(
        mut manifest: PluginManifest,
        scopes: &[&str],
        given: &[(&str, &str)],
    ) -> PluginManifest {
        manifest.scopes = scopes.iter().map(ToString::to_string).collect();
        manifest.scope_reasons = reasons(given);
        manifest
    }

    fn explained_release(
        mut release: OfferedRelease,
        scopes: &[&str],
        given: &[(&str, &str)],
    ) -> OfferedRelease {
        release.scopes = scopes.iter().map(ToString::to_string).collect();
        release.scope_reasons = reasons(given);
        release
    }

    /// Each plugin and scope an effect comes through, with its reason.
    fn sources(effects: &[PluginEffect]) -> BTreeSet<(String, &'static str, Option<String>)> {
        effects
            .iter()
            .flat_map(|effect| &effect.via)
            .map(|source| {
                (
                    source.plugin.clone(),
                    source.scope.def().id,
                    source.author_reason.clone(),
                )
            })
            .collect()
    }

    fn source(
        plugin: &str,
        scope: &'static str,
        reason: Option<&str>,
    ) -> (String, &'static str, Option<String>) {
        (plugin.to_string(), scope, reason.map(ToString::to_string))
    }

    fn gained_sources(
        hold: Option<Hold>,
        id: &str,
    ) -> BTreeSet<(String, &'static str, Option<String>)> {
        let Some(Hold::AddsReach { gains }) = hold else {
            panic!("expected a hold for added scopes");
        };
        sources(&gains[id].effects)
    }

    #[test]
    fn holds_show_the_held_releases_reason_on_every_plugin_gaining_it() {
        let installed = [
            manifest("a", "1.0.0", &[]),
            manifest("b", "1.0.0", &[("a", "^1")]),
        ];
        let a = explained_release(
            release("1.1.0", &[]),
            &["harmony.http"],
            &[("harmony.http", "from the release")],
        );

        let mut held = holds(
            &installed,
            &[Candidate {
                id: "a",
                release: &a,
                approved: false,
            }],
        );
        let hold = held.remove("a");
        let expected = BTreeSet::from([source("a", "harmony.http", Some("from the release"))]);
        assert_eq!(gained_sources(hold.clone(), "a"), expected);
        assert_eq!(gained_sources(hold, "b"), expected);
    }

    #[test]
    fn holds_judged_against_another_update_use_its_text_and_held_plugins_their_installed_text() {
        let installed = [
            manifest("c", "1.0.0", &[]),
            manifest("d", "1.0.0", &[]),
            explained(
                manifest("h", "1.0.0", &[]),
                &["harmony.http"],
                &[("harmony.http", "installed h")],
            ),
        ];
        let c = release("1.1.0", &[("d", "^1")]);
        let d = explained_release(
            release("1.1.0", &[("h", "^1")]),
            &["harmony.http"],
            &[("harmony.http", "released d")],
        );
        let h = explained_release(
            release("1.1.0", &[]),
            &["harmony.http", "lyra.metadata"],
            &[("harmony.http", "offered h")],
        );

        let mut held = holds(
            &installed,
            &[
                Candidate {
                    id: "c",
                    release: &c,
                    approved: false,
                },
                Candidate {
                    id: "d",
                    release: &d,
                    approved: true,
                },
                Candidate {
                    id: "h",
                    release: &h,
                    approved: false,
                },
            ],
        );

        assert!(matches!(held.get("h"), Some(Hold::AddsReach { .. })));
        assert_eq!(
            gained_sources(held.remove("c"), "c"),
            BTreeSet::from([
                source("d", "harmony.http", Some("released d")),
                source("h", "harmony.http", Some("installed h")),
            ]),
            "c reaches http through d's release, and through h as installed, since h is held"
        );
    }

    #[test]
    fn a_changed_reason_alone_creates_no_hold() {
        let installed = [explained(
            manifest("a", "1.0.0", &[]),
            &["harmony.http"],
            &[("harmony.http", "old text")],
        )];
        let changed = explained_release(
            release("1.1.0", &[]),
            &["harmony.http"],
            &[("harmony.http", "new text")],
        );
        let removed = explained_release(release("1.1.0", &[]), &["harmony.http"], &[]);

        assert!(held(&installed, &[("a", &changed)]).is_empty());
        assert!(held(&installed, &[("a", &removed)]).is_empty());
    }

    /// The sources of `depender`'s preview, depending on `dep`, for the
    /// `installed` and `offered` versions of `dep`.
    fn previewed_dependency_sources(
        installed: Option<PluginManifest>,
        offered: Option<OfferedRelease>,
    ) -> BTreeSet<(String, &'static str, Option<String>)> {
        let depender = release("1.0.0", &[("dep", "^1")]);
        let plugin = Reach::Release("depender", &depender);
        let installed: Vec<_> = installed.iter().map(Reach::Installed).collect();
        let offered: Vec<_> = offered
            .iter()
            .map(|release| Reach::Release("dep", release))
            .collect();
        sources(&plugin_access(&plugin, &installed, &offered).effects)
    }

    #[test]
    fn previews_show_a_dependencys_reason_only_when_every_version_agrees() {
        let http = ["harmony.http"];
        let installed =
            |given: &[(&str, &str)]| Some(explained(manifest("dep", "1.0.0", &[]), &http, given));
        let offered =
            |given: &[(&str, &str)]| Some(explained_release(release("1.1.0", &[]), &http, given));
        let text = |reason: &'static str| [("harmony.http", reason)];
        let shown = |reason: &str| BTreeSet::from([source("dep", "harmony.http", Some(reason))]);
        let omitted = BTreeSet::from([source("dep", "harmony.http", None)]);

        assert_eq!(
            previewed_dependency_sources(installed(&text("kept")), None),
            shown("kept"),
            "only installed"
        );
        assert_eq!(
            previewed_dependency_sources(None, offered(&text("kept"))),
            shown("kept"),
            "only offered"
        );
        assert_eq!(
            previewed_dependency_sources(installed(&text("same")), offered(&text("same"))),
            shown("same"),
            "identical text"
        );
        assert_eq!(
            previewed_dependency_sources(installed(&text("old")), offered(&text("new"))),
            omitted,
            "differing text"
        );
        assert_eq!(
            previewed_dependency_sources(installed(&text("old")), offered(&[])),
            omitted,
            "text only on the installed one"
        );
        assert_eq!(
            previewed_dependency_sources(installed(&[]), offered(&text("new"))),
            omitted,
            "text only on the offered one"
        );
        assert_eq!(
            previewed_dependency_sources(installed(&text("old")), Some(release("1.1.0", &[])),),
            omitted,
            "the offered version does not declare the scope"
        );
    }

    #[test]
    fn previews_use_the_offered_text_of_the_plugin_itself() {
        let installed = explained(
            manifest("a", "1.0.0", &[]),
            &["harmony.http"],
            &[("harmony.http", "installed text")],
        );
        let offered = explained_release(
            release("2.0.0", &[]),
            &["harmony.http"],
            &[("harmony.http", "offered text")],
        );
        let plugin = Reach::Release("a", &offered);
        let installed = [Reach::Installed(&installed)];

        let access = plugin_access(&plugin, &installed, &[plugin]);

        assert_eq!(
            sources(&access.effects),
            BTreeSet::from([source("a", "harmony.http", Some("offered text"))])
        );
    }

    #[test]
    fn previews_show_what_they_widen_with_the_installed_manifests() {
        let installed_c = explained(
            manifest("c", "1.0.0", &[]),
            &["harmony.http"],
            &[("harmony.http", "installed c")],
        );
        let dependent = manifest("dependent", "1.0.0", &[("a", "^1")]);
        let offered_c = explained_release(
            release("1.1.0", &[]),
            &["harmony.http"],
            &[("harmony.http", "offered c")],
        );
        let a = explained_release(
            release("2.0.0", &[("c", "^1")]),
            &["lyra.metadata"],
            &[("lyra.metadata", "offered a")],
        );
        let plugin = Reach::Release("a", &a);
        let installed = [Reach::Installed(&installed_c), Reach::Installed(&dependent)];

        let access = plugin_access(&plugin, &installed, &[Reach::Release("c", &offered_c)]);

        assert_eq!(
            sources(&access.widens["dependent"].effects),
            BTreeSet::from([
                source("a", "lyra.metadata", Some("offered a")),
                source("c", "harmony.http", Some("installed c")),
            ])
        );
    }

    const HTTP: &str = "harmony.http";

    fn hosts(items: &[&str]) -> Vec<String> {
        let mut items: Vec<String> = items.iter().map(ToString::to_string).collect();
        items.sort();
        items
    }

    /// `manifest` declaring the outbound HTTP scope for `items`.
    fn requesting(mut manifest: PluginManifest, items: &[&str]) -> PluginManifest {
        manifest.scopes.push(HTTP.to_string());
        manifest.scope_grants.insert(HTTP.to_string(), hosts(items));
        manifest
    }

    /// `release` declaring the outbound HTTP scope for `items`.
    fn release_requesting(mut release: OfferedRelease, items: &[&str]) -> OfferedRelease {
        release.scopes.push(HTTP.to_string());
        release.scope_grants.insert(HTTP.to_string(), hosts(items));
        release
    }

    /// The hosts each plugin gains from the hold on `id`, with the scopes
    /// it gains.
    fn host_gains(
        held: &HashMap<String, Hold>,
        id: &str,
    ) -> BTreeMap<String, (Vec<String>, Vec<String>)> {
        let Some(Hold::AddsReach { gains }) = held.get(id) else {
            panic!("{id} is held for what it reaches: {held:?}");
        };
        gains
            .iter()
            .map(|(plugin, gain)| {
                (
                    plugin.clone(),
                    (
                        gain.growth.scopes.iter().cloned().collect(),
                        gained_hosts(&gain.growth)
                            .iter()
                            .map(ToString::to_string)
                            .collect(),
                    ),
                )
            })
            .collect()
    }

    fn candidate<'a>(id: &'a str, release: &'a OfferedRelease) -> Candidate<'a> {
        Candidate {
            id,
            release,
            approved: false,
        }
    }

    #[test]
    fn an_update_reaching_new_hosts_is_held_for_them() {
        let installed = [requesting(
            manifest("a", "1.0.0", &[]),
            &["example.org", "*.cdn.example"],
        )];

        for (items, why) in [
            (&["example.org", "*.cdn.example"][..], "the same hosts"),
            (&["example.org"][..], "fewer hosts"),
            (&[][..], "no hosts"),
            (
                &["example.org", "a.cdn.example", "*.eu.cdn.example"][..],
                "hosts a wildcard already covered",
            ),
        ] {
            let update = release_requesting(release("2.0.0", &[]), items);
            assert!(
                holds(&installed, &[candidate("a", &update)]).is_empty(),
                "{why}"
            );
        }

        for (items, gained) in [
            (
                &["example.org", "*.cdn.example", "other.example"][..],
                &["other.example"][..],
            ),
            (&["cdn.example"][..], &["cdn.example"][..]),
            (&["*.example.org"][..], &["*.example.org"][..]),
            (&["@base_url", "example.org"][..], &["@a/base_url"][..]),
            (&["*"][..], &["*"][..]),
        ] {
            let update = release_requesting(release("2.0.0", &[]), items);
            let held = holds(&installed, &[candidate("a", &update)]);
            assert_eq!(
                host_gains(&held, "a"),
                BTreeMap::from([("a".to_string(), (Vec::new(), hosts(gained)))]),
                "{items:?}"
            );
        }

        let any = [requesting(manifest("a", "1.0.0", &[]), &["*"])];
        let update = release_requesting(release("2.0.0", &[]), &["@base_url", "example.org"]);
        assert!(
            holds(&any, &[candidate("a", &update)]).is_empty(),
            "any host covers every entry"
        );
    }

    #[test]
    fn a_setting_named_by_one_plugin_never_covers_another_plugins() {
        let helper = requesting(manifest("helper", "1.0.0", &[]), &["@base_url"]);
        let caller = requesting(manifest("caller", "1.0.0", &[("helper", "^1")]), &[]);
        let installed = [helper, caller];
        let update = release_requesting(release("1.1.0", &[("helper", "^1")]), &["@base_url"]);

        let held = holds(&installed, &[candidate("caller", &update)]);

        assert_eq!(
            host_gains(&held, "caller"),
            BTreeMap::from([(
                "caller".to_string(),
                (Vec::new(), hosts(&["@caller/base_url"]))
            )]),
            "the caller's own stored setting names a host the helper's never reached"
        );
        assert_eq!(
            held["caller"].to_string(),
            "lets plugins reach more: caller (hosts the host of caller's `base_url` setting)"
        );
    }

    #[test]
    fn a_setting_a_plugin_keeps_naming_is_no_gain() {
        let installed = [
            requesting(manifest("helper", "1.0.0", &[]), &["@base_url"]),
            requesting(
                manifest("caller", "1.0.0", &[("helper", "^1")]),
                &["@base_url", "example.org"],
            ),
        ];
        let caller = release_requesting(release("1.1.0", &[("helper", "^1")]), &["@base_url"]);
        let helper = release_requesting(release("1.1.0", &[]), &["@base_url"]);

        assert!(
            holds(
                &installed,
                &[candidate("caller", &caller), candidate("helper", &helper)]
            )
            .is_empty()
        );
    }

    #[test]
    fn a_new_dependency_on_an_install_listing_no_hosts_gains_any_host() {
        let mut legacy = manifest("legacy", "1.0.0", &[]);
        legacy.scopes.push(HTTP.to_string());
        let installed = [
            legacy,
            requesting(manifest("a", "1.0.0", &[]), &["example.org"]),
        ];
        let update = release_requesting(release("1.1.0", &[("legacy", "^1")]), &["example.org"]);

        let held = holds(&installed, &[candidate("a", &update)]);

        assert_eq!(
            host_gains(&held, "a"),
            BTreeMap::from([("a".to_string(), (Vec::new(), hosts(&["*"])))])
        );
    }

    #[test]
    fn the_http_scope_first_reached_through_an_install_listing_no_hosts_gains_any_host() {
        let mut legacy = manifest("legacy", "1.0.0", &[]);
        legacy.scopes.push(HTTP.to_string());
        let installed = [legacy, manifest("a", "1.0.0", &[])];
        let update = release("1.1.0", &[("legacy", "^1")]);

        let held = holds(&installed, &[candidate("a", &update)]);

        assert_eq!(
            host_gains(&held, "a"),
            BTreeMap::from([("a".to_string(), (vec![HTTP.to_string()], hosts(&["*"])))])
        );
        assert_eq!(
            held["a"].to_string(),
            "lets plugins reach more: a (harmony.http, hosts any host)"
        );
        let Some(Hold::AddsReach { gains }) = held.get("a") else {
            unreachable!();
        };
        assert_eq!(
            gains["a"]
                .effects
                .iter()
                .flat_map(|effect| &effect.via)
                .map(|source| (source.plugin.as_str(), source.hosts.clone()))
                .collect::<Vec<_>>(),
            [("legacy", Some(vec![HostEntry::Any]))]
        );
    }

    #[test]
    fn approving_a_release_grants_the_hosts_it_reaches() {
        let installed = [requesting(manifest("a", "1.0.0", &[]), &["example.org"])];
        let update = release_requesting(release("2.0.0", &[]), &["other.example"]);

        let approved = Candidate {
            id: "a",
            release: &update,
            approved: true,
        };
        assert!(holds(&installed, &[approved]).is_empty());
    }

    #[test]
    fn a_newly_reached_http_scope_is_held_with_its_hosts() {
        let installed = [manifest("a", "1.0.0", &[])];
        let update = release_requesting(release("2.0.0", &[]), &["example.org"]);

        let held = holds(&installed, &[candidate("a", &update)]);

        assert_eq!(
            host_gains(&held, "a"),
            BTreeMap::from([(
                "a".to_string(),
                (vec![HTTP.to_string()], hosts(&["example.org"]))
            )])
        );
        let Some(Hold::AddsReach { gains }) = held.get("a") else {
            unreachable!();
        };
        assert_eq!(
            gains["a"]
                .effects
                .iter()
                .flat_map(|effect| &effect.via)
                .map(|source| source.hosts.clone())
                .collect::<Vec<_>>(),
            [Some(vec![HostEntry::Host("example.org".into())])],
            "the effect's source carries the release's hosts"
        );
        assert_eq!(
            held["a"].to_string(),
            "lets plugins reach more: a (harmony.http, hosts example.org)"
        );
    }

    #[test]
    fn hosts_a_dependency_gains_hold_its_update_for_its_dependents_too() {
        let installed = [
            requesting(manifest("helper", "1.0.0", &[]), &["example.org"]),
            requesting(
                manifest("plugin", "1.0.0", &[("helper", "^1")]),
                &["*.plugin.example"],
            ),
            manifest("indirect", "1.0.0", &[("plugin", "^1")]),
            requesting(manifest("unrelated", "1.0.0", &[]), &["example.org"]),
        ];
        let update = release_requesting(
            release("1.1.0", &[]),
            &["example.org", "api.plugin.example", "new.example"],
        );

        let held = holds(&installed, &[candidate("helper", &update)]);

        let gained = |items: &[&str]| (Vec::new(), hosts(items));
        assert_eq!(
            host_gains(&held, "helper"),
            BTreeMap::from([
                (
                    "helper".to_string(),
                    gained(&["api.plugin.example", "new.example"])
                ),
                ("indirect".to_string(), gained(&["new.example"])),
                ("plugin".to_string(), gained(&["new.example"])),
            ]),
            "a dependent's own hosts cover what it already reached"
        );
        assert_eq!(
            held["helper"].to_string(),
            "lets plugins reach more: helper (hosts api.plugin.example, new.example), \
             indirect (hosts new.example), plugin (hosts new.example)"
        );
    }

    #[test]
    fn an_installed_manifest_without_hosts_reaches_any_host() {
        let mut legacy = manifest("a", "1.0.0", &[]);
        legacy.scopes.push(HTTP.to_string());
        let update = release_requesting(release("2.0.0", &[]), &["example.org", "*"]);

        assert!(
            holds(&[legacy], &[candidate("a", &update)]).is_empty(),
            "listing hosts only narrows a plugin that listed none"
        );
    }

    fn stored(scopes: &[&str], grants: Option<&[&str]>) -> repo_db::PluginRepositoryEntry {
        repo_db::PluginRepositoryEntry {
            db_id: None,
            plugin_id: "a".into(),
            subpath: None,
            source_origin: None,
            version: Some("2.0.0".into()),
            name: Some("A".into()),
            description: None,
            commit: Some("2".repeat(40)),
            manifest_digest: Some("d".repeat(64)),
            scopes: Some(scopes.iter().map(ToString::to_string).collect()),
            requires: None,
            error: None,
            dependencies: None,
            scope_reasons: None,
            scope_grants: grants.map(|items| {
                vec![repo_db::PluginScopeGrant {
                    scope: HTTP.into(),
                    items: hosts(items),
                }]
            }),
            position: None,
        }
    }

    #[test]
    fn stored_releases_keep_their_hosts() {
        let listed = release_requesting(release("2.0.0", &[]), &["example.org", "@base_url"]);
        let entry = repo_db::PluginRepositoryEntry {
            scope_grants: Some(stored_scope_grants(&listed)),
            ..stored(&[HTTP], None)
        };

        assert_eq!(stored_offer(&entry), Ok(listed));
        assert_eq!(
            stored_offer(&stored(&[HTTP], Some(&[])))
                .expect("offered")
                .scope_grants,
            BTreeMap::from([(HTTP.to_string(), Vec::new())]),
            "a release listing no hosts is still a release"
        );
    }

    #[test]
    fn a_stored_release_with_a_host_that_does_not_read_back_is_not_offered() {
        for items in [
            &["Example.org"][..],
            &["example.org", "https://example.org"][..],
            &["@other/base_url"][..],
        ] {
            assert_eq!(
                stored_offer(&stored(&[HTTP], Some(items))),
                Err(Unoffered::Unknown {
                    reason: "the stored release cannot be read; refresh the repository".into()
                }),
                "{items:?}"
            );
        }
    }

    #[test]
    fn a_stored_release_without_the_hosts_its_scope_requires_is_not_offered() {
        assert_eq!(
            stored_offer(&stored(&["lyra.metadata", HTTP], None)),
            Err(Unoffered::Unknown {
                reason: "the stored release cannot be read; refresh the repository".into()
            }),
            "stored before releases listed hosts"
        );
        assert!(
            stored_offer(&stored(&["lyra.metadata"], None)).is_ok(),
            "other scopes take no hosts"
        );
    }

    /// The hosts on the egress sources of `depender`'s preview, depending
    /// on `dep`, for the `installed` and `offered` versions of `dep`.
    fn previewed_dependency_hosts(
        installed: Option<PluginManifest>,
        offered: Option<OfferedRelease>,
    ) -> Vec<(String, Option<Vec<String>>)> {
        let depender = release_requesting(release("1.0.0", &[("dep", "^1")]), &["own.example"]);
        let plugin = Reach::Release("depender", &depender);
        let installed: Vec<_> = installed.iter().map(Reach::Installed).collect();
        let offered: Vec<_> = offered
            .iter()
            .map(|release| Reach::Release("dep", release))
            .collect();
        plugin_access(&plugin, &installed, &offered)
            .effects
            .iter()
            .flat_map(|effect| &effect.via)
            .map(|source| {
                let hosts = source
                    .hosts
                    .as_ref()
                    .map(|hosts| hosts.iter().map(ToString::to_string).collect());
                (source.plugin.clone(), hosts)
            })
            .collect()
    }

    #[test]
    fn previews_show_each_plugins_own_hosts_and_a_dependencys_across_its_versions() {
        let installed = |items: &[&str]| Some(requesting(manifest("dep", "1.0.0", &[]), items));
        let offered = |items: &[&str]| Some(release_requesting(release("1.1.0", &[]), items));
        let shown = |dep: Option<&[&str]>| {
            vec![
                ("dep".to_string(), dep.map(hosts)),
                ("depender".to_string(), Some(hosts(&["own.example"]))),
            ]
        };

        assert_eq!(
            previewed_dependency_hosts(installed(&["a.example"]), None),
            shown(Some(&["a.example"])),
            "only installed"
        );
        assert_eq!(
            previewed_dependency_hosts(installed(&["a.example"]), offered(&["b.example", "*"])),
            shown(Some(&["*", "a.example", "b.example"])),
            "either version may be the one that runs"
        );
        let mut legacy = manifest("dep", "1.0.0", &[]);
        legacy.scopes.push(HTTP.to_string());
        assert_eq!(
            previewed_dependency_hosts(Some(legacy.clone()), offered(&["b.example"])),
            shown(Some(&["*", "b.example"])),
            "an installed version listing none counts as reaching any host"
        );
        assert_eq!(
            previewed_dependency_hosts(Some(legacy), None),
            shown(Some(&["*"])),
            "as it does for a plugin first installed over it"
        );
    }

    #[test]
    fn only_the_http_scope_carries_hosts() {
        let mut sockets = release("1.0.0", &[]);
        sockets.scopes = vec!["harmony.net".into(), "lyra.metadata".into()];
        let plugin = Reach::Release("a", &release_requesting(sockets, &["example.org"]));

        let access = plugin_access(&plugin, &[], &[]);

        let carried: BTreeSet<_> = access
            .effects
            .iter()
            .flat_map(|effect| &effect.via)
            .map(|source| (source.scope.def().id, source.hosts.is_some()))
            .collect();
        assert_eq!(
            carried,
            BTreeSet::from([
                ("harmony.http", true),
                ("harmony.net", false),
                ("lyra.metadata", false),
            ])
        );
    }
}
