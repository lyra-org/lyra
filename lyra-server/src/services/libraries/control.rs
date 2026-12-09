// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Syncing, refreshing and cancelling library runs on a user's behalf, with the one check of
//! who may manage a library that the REST routes and plugins share, and reading run status for
//! whoever can see a library.

use std::collections::HashMap;

use lyra_db::{
    DbAccess,
    Library,
    Permission,
};

use super::orchestrator::{
    self,
    LibraryRun,
    RunFilter,
    SyncRunStartResponse,
    SyncRunSummary,
};
use crate::services::{
    STATE,
    auth::{
        AuthError,
        Principal,
        Recheck,
        access,
        require_authenticated,
    },
};
use lyra_db::entries::{
    PurgePlanError,
    PurgeScope,
};

#[derive(Debug, thiserror::Error)]
pub(crate) enum LibraryControlError {
    #[error("{0}")]
    Forbidden(String),
    #[error("library not found: {0}")]
    NotFound(String),
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

impl From<Recheck> for LibraryControlError {
    fn from(error: Recheck) -> Self {
        match error {
            Recheck::Internal(error) => Self::Internal(error),
            other => Self::Forbidden(other.to_string()),
        }
    }
}

impl From<LibraryControlError> for AuthError {
    fn from(error: LibraryControlError) -> Self {
        match error {
            LibraryControlError::Forbidden(message) => Self::Forbidden(message),
            LibraryControlError::NotFound(id) => Self::NotFound(format!("library not found: {id}")),
            LibraryControlError::Internal(error) => Self::Internal(error),
        }
    }
}

/// The library `library_id` names, with the principal as the database has it now, when the
/// principal holds `ManageLibraries` and can see the library. A missing library, or one hidden
/// from the principal, is not found. A request outlives the moment it was authorized, and a
/// plugin may act for a user long after.
pub(crate) fn managed_library(
    db: &impl DbAccess,
    principal: &Principal,
    library_id: &str,
) -> Result<(Principal, Library), LibraryControlError> {
    let current = principal.current_with(db, Permission::ManageLibraries)?;
    let library = library_of(db, &current, library_id)?
        .ok_or_else(|| LibraryControlError::NotFound(library_id.to_string()))?;
    Ok((current, library))
}

fn library_of(
    db: &impl DbAccess,
    principal: &Principal,
    library_id: &str,
) -> Result<Option<Library>, LibraryControlError> {
    match access::resolve_library(db, principal, library_id) {
        Ok(library) => Ok(Some(library)),
        Err(access::AccessError::LibraryNotFound(_)) => Ok(None),
        Err(error) => Err(anyhow::Error::from(error).into()),
    }
}

/// The principal of `bearer` as the database has it now, when it may manage the library
/// `library_id`, as [`managed_library`] decides.
pub(crate) async fn require_manage_libraries_on(
    bearer: Option<&str>,
    library_id: &str,
) -> Result<Principal, AuthError> {
    let principal = require_authenticated(bearer).await?;
    let (current, _) = STATE
        .db
        .read(|db| managed_library(db, &principal, library_id))?;
    Ok(current)
}

/// Starts `run` on the library, checking the principal under the lock that serializes starts.
/// While a run of either kind is active, starts nothing and returns that run with `started`
/// false.
pub(crate) async fn start(
    principal: &Principal,
    library_id: &str,
    run: LibraryRun,
) -> Result<SyncRunStartResponse, LibraryControlError> {
    orchestrator::start_library_run(STATE.db.get(), run, |db| {
        managed_library(db, principal, library_id).map(|(_, library)| library)
    })
    .await
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum PurgeStartError {
    #[error(transparent)]
    Control(#[from] LibraryControlError),
    /// A named track isn't one of the library's unavailable tracks.
    #[error("track {0} is not an unavailable track of this library")]
    NotUnavailable(String),
    /// Another run of the library is active.
    #[error("a sync, refresh or purge of the library is running")]
    Busy,
}

impl From<anyhow::Error> for PurgeStartError {
    fn from(error: anyhow::Error) -> Self {
        Self::Control(error.into())
    }
}

/// Starts a purge of the library's missing and rejected files: those of `track_ids`, which must be
/// the library's unavailable tracks, or all of them without any. Checks the principal and the tracks
/// under the lock that serializes starts, and starts nothing while another run is active.
pub(crate) async fn start_purge(
    principal: &Principal,
    library_id: &str,
    track_ids: Option<Vec<String>>,
) -> Result<SyncRunStartResponse, PurgeStartError> {
    let response = orchestrator::start_resolved_run(
        STATE.db.get(),
        |db| -> Result<(Library, LibraryRun), PurgeStartError> {
            let (_, library) = managed_library(db, principal, library_id)?;
            let Some(track_ids) = &track_ids else {
                return Ok((library, LibraryRun::Purge(PurgeScope::All)));
            };
            let mut tracks = Vec::with_capacity(track_ids.len());
            for id in track_ids {
                let track = lyra_db::lookup::find_node_id_by_id(db, id)?
                    .filter(|track| lyra_db::graph::is_kind(db, *track, "Track").unwrap_or(false))
                    .ok_or_else(|| PurgeStartError::NotUnavailable(id.clone()))?;
                tracks.push(track);
            }
            let selection = PurgeScope::Tracks(tracks);
            lyra_db::entries::purge_plan(db, &library, &selection).map_err(|err| match err {
                PurgePlanError::NotUnavailable(id) => PurgeStartError::NotUnavailable(id),
                PurgePlanError::Db(err) => err.into(),
            })?;
            Ok((library, LibraryRun::Purge(selection)))
        },
    )
    .await?;
    if !response.started {
        return Err(PurgeStartError::Busy);
    }
    Ok(response)
}

/// What a caller may read of library sync runs: the libraries it can see, as the database has it
/// when the reader is taken, and whether it sees run errors and current subjects, which can name
/// paths and show only to `ManageLibraries`. Without a principal, as for the system, every
/// library shows in full.
#[derive(Clone, Debug)]
pub(crate) struct SyncReader {
    libraries: Vec<Library>,
    shows_details: bool,
}

impl SyncReader {
    pub(crate) async fn of(principal: Option<&Principal>) -> Result<Self, LibraryControlError> {
        STATE.db.read(|db| match principal {
            Some(principal) => {
                let current = principal.recheck(db)?;
                Ok(Self {
                    libraries: access::libraries(db, &current)?,
                    shows_details: lyra_db::roles::has_permission(
                        &current.permissions,
                        Permission::ManageLibraries,
                    ),
                })
            }
            None => Ok(Self {
                libraries: access::system_libraries(db, &super::system_context())?,
                shows_details: true,
            }),
        })
    }

    pub(crate) fn sees(&self, library_id: &str) -> bool {
        self.libraries
            .iter()
            .any(|library| library.id == library_id)
    }

    pub(crate) fn library_ids(&self) -> impl Iterator<Item = &str> {
        self.libraries.iter().map(|library| library.id.as_str())
    }

    pub(crate) fn shows_details(&self) -> bool {
        self.shows_details
    }

    /// `summary` as this reader may read it, or `None` when its library is hidden.
    pub(crate) fn read(&self, mut summary: SyncRunSummary) -> Option<SyncRunSummary> {
        if !self.sees(&summary.run.library_id) {
            return None;
        }
        if !self.shows_details {
            summary.run.error = None;
            if let Some(current) = &mut summary.current {
                current.subject = None;
            }
        }
        Some(summary)
    }

    /// The run `filter` picks of each visible library `include` keeps, or an idle summary for a
    /// library without one, keyed by library id.
    pub(crate) async fn statuses(
        &self,
        include: impl Fn(&str) -> bool,
        filter: RunFilter,
    ) -> Result<HashMap<String, SyncRunSummary>, LibraryControlError> {
        let libraries: Vec<Library> = self
            .libraries
            .iter()
            .filter(|library| include(&library.id))
            .cloned()
            .collect();
        Ok(orchestrator::library_sync_statuses(&libraries, filter)
            .await?
            .into_iter()
            .filter_map(|(id, summary)| Some((id, self.read(summary)?)))
            .collect())
    }
}

/// The run `filter` picks of each of `library_ids` the principal can read, as [`SyncReader`]
/// reads them; missing and hidden libraries are absent.
pub(crate) async fn sync_status(
    principal: Option<&Principal>,
    library_ids: &[String],
    filter: RunFilter,
) -> Result<HashMap<String, SyncRunSummary>, LibraryControlError> {
    SyncReader::of(principal)
        .await?
        .statuses(|id| library_ids.iter().any(|wanted| wanted == id), filter)
        .await
}

/// The run `run_id` names, as [`SyncReader`] reads it for the principal; `None` when it is
/// missing or its library is hidden.
pub(crate) async fn sync_run(
    principal: &Principal,
    run_id: &str,
) -> Result<Option<SyncRunSummary>, LibraryControlError> {
    let Some(summary) = orchestrator::get_sync_run(run_id).await? else {
        return Ok(None);
    };
    Ok(SyncReader::of(Some(principal)).await?.read(summary))
}

/// The library's newest runs, newest first, as [`SyncReader`] reads them for the principal; `None`
/// when it is missing or hidden.
pub(crate) async fn recent_sync_runs(
    principal: &Principal,
    library_id: &str,
) -> Result<Option<Vec<SyncRunSummary>>, LibraryControlError> {
    let reader = SyncReader::of(Some(principal)).await?;
    if !reader.sees(library_id) {
        return Ok(None);
    }
    let runs = orchestrator::recent_runs_for_library(library_id).await?;
    Ok(Some(
        runs.into_iter()
            .filter_map(|summary| reader.read(summary))
            .collect(),
    ))
}

/// Cancels the library's active run and returns its summary; without one, returns what
/// [`sync_status`] does for the library.
pub(crate) async fn cancel_sync(
    principal: &Principal,
    library_id: &str,
) -> Result<SyncRunSummary, LibraryControlError> {
    let (_, library) = STATE
        .db
        .read(|db| managed_library(db, principal, library_id))?;
    Ok(orchestrator::cancel_library_run(&library).await?)
}

#[cfg(test)]
mod tests {
    use agdb::DbId;
    use lyra_db::DbAccessMut;

    use super::*;
    use crate::services::testing::{
        init_default_test_state,
        runtime_test_lock,
        user_principal,
    };

    fn user_with(
        db: &mut impl DbAccessMut,
        name: &str,
        permissions: Vec<Permission>,
    ) -> anyhow::Result<DbId> {
        let user = lyra_db::users::create(db, &lyra_db::fixtures::test_user(name)?)?;
        let role = lyra_db::roles::create(
            db,
            &lyra_db::roles::Role {
                db_id: None,
                id: lyra_db::nanoid(),
                name: format!("{name}-role"),
                permissions,
            },
        )?;
        lyra_db::roles::assign_role_to_user(db, user, role)?;
        Ok(user)
    }

    fn library(
        db: &mut impl DbAccessMut,
        name: &str,
        path: &str,
    ) -> anyhow::Result<(DbId, String)> {
        let library = lyra_db::test_db::insert_library(db, name, path)?;
        let id = lyra_db::libraries::get_by_id(db, library)?
            .expect("library exists")
            .id;
        Ok((library, id))
    }

    async fn managed(principal: &Principal, id: &str) -> Result<String, LibraryControlError> {
        STATE
            .db
            .read(|db| managed_library(db, principal, id))
            .map(|(_, library)| library.id)
    }

    #[tokio::test]
    async fn managing_a_library_takes_the_permission_and_access_the_database_has_now()
    -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let (manager, listener, shown, hidden) = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let manager = user_with(db, "manager", vec![Permission::ManageLibraries])?;
                let listener = user_with(db, "listener", Vec::new())?;
                let (shown_db_id, shown) = library(db, "Shown", "/control/shown")?;
                let (_, hidden) = library(db, "Hidden", "/control/hidden")?;
                for user in [manager, listener] {
                    lyra_db::libraries::grant_access(
                        db,
                        user,
                        shown_db_id,
                        lyra_db::libraries::AccessKind::ReadWrite,
                    )?;
                }
                Ok((manager, listener, shown, hidden))
            })
            .await?;
        let manager_principal = user_principal(manager).await?;
        let listener_principal = user_principal(listener).await?;

        assert_eq!(managed(&manager_principal, &shown).await?, shown);
        assert!(matches!(
            managed(&manager_principal, &hidden).await,
            Err(LibraryControlError::NotFound(_))
        ));
        assert!(matches!(
            managed(&manager_principal, "missing").await,
            Err(LibraryControlError::NotFound(_))
        ));
        assert!(matches!(
            managed(&listener_principal, &shown).await,
            Err(LibraryControlError::Forbidden(_))
        ));

        let statuses = sync_status(
            Some(&manager_principal),
            &[shown.clone(), hidden.clone(), "missing".to_string()],
            RunFilter::default(),
        )
        .await?;
        assert_eq!(statuses.len(), 1);
        let idle = &statuses[&shown];
        assert_eq!(idle.run.status, orchestrator::SyncRunStatus::Idle);
        assert_eq!(idle.run.id, None);
        let listener_idle = sync_status(
            Some(&listener_principal),
            &[shown.clone(), hidden.clone()],
            RunFilter::default(),
        )
        .await?;
        assert_eq!(
            listener_idle.len(),
            1,
            "a listener sees the libraries it can see"
        );
        assert_eq!(
            listener_idle[&shown].run.status,
            orchestrator::SyncRunStatus::Idle
        );

        let system = sync_status(
            None,
            &[shown.clone(), hidden.clone(), "missing".to_string()],
            RunFilter::default(),
        )
        .await?;
        assert_eq!(system.len(), 2, "the system sees every library");

        // The principal the caller holds keeps its grants, but the database's role decides.
        STATE
            .db
            .write(|db| -> anyhow::Result<()> {
                let role = lyra_db::roles::get_role_for_user(db, manager)?.expect("manager role");
                lyra_db::roles::update(
                    db,
                    &lyra_db::roles::Role {
                        permissions: Vec::new(),
                        ..role
                    },
                )?;
                Ok(())
            })
            .await?;
        assert!(matches!(
            managed(&manager_principal, &shown).await,
            Err(LibraryControlError::Forbidden(_))
        ));
        assert!(matches!(
            cancel_sync(&manager_principal, &shown).await,
            Err(LibraryControlError::Forbidden(_))
        ));
        Ok(())
    }

    #[tokio::test]
    async fn a_status_names_errors_and_subjects_only_to_managers() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let (manager, listener, library) = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let manager = user_with(db, "manager", vec![Permission::ManageLibraries])?;
                let listener = user_with(db, "listener", Vec::new())?;
                let (library_db_id, _) = library(db, "Shown", "/control/shown")?;
                for user in [manager, listener] {
                    lyra_db::libraries::grant_access(
                        db,
                        user,
                        library_db_id,
                        lyra_db::libraries::AccessKind::ReadWrite,
                    )?;
                }
                let library = lyra_db::libraries::get_by_id(db, library_db_id)?.expect("library");
                Ok((manager, listener, library))
            })
            .await?;
        let progress = orchestrator::begin_test_run(&library).await;
        progress
            .set_test_error("cannot read /control/shown/a")
            .await;
        progress
            .start_work(
                orchestrator::SyncStageKey::EntrySync,
                orchestrator::SyncWorkDetails::new("entry_group_sync")
                    .source_dir(Some("/control/shown/a".to_string())),
            )
            .await;
        let status = |principal: Option<Principal>| {
            let id = library.id.clone();
            async move {
                sync_status(
                    principal.as_ref(),
                    std::slice::from_ref(&id),
                    RunFilter::default(),
                )
                .await
                .map(|mut statuses| statuses.remove(&id).expect("status"))
            }
        };

        let system = status(None).await?;
        assert_eq!(
            system.run.error.as_deref(),
            Some("cannot read /control/shown/a"),
            "the system sees every library and its run's error"
        );

        let managed = status(Some(user_principal(manager).await?)).await?;
        assert_eq!(
            managed.run.error.as_deref(),
            Some("cannot read /control/shown/a")
        );
        let current = managed.current.expect("current work");
        assert_eq!(current.subject.as_deref(), Some("/control/shown/a"));

        let listened = status(Some(user_principal(listener).await?)).await?;
        assert_eq!(listened.run.id, managed.run.id);
        assert_eq!(listened.run.error, None);
        let current = listened.current.expect("current work");
        assert_eq!(current.stage, orchestrator::SyncStageKey::EntrySync);
        assert_eq!(current.subject, None);
        orchestrator::end_test_run(&progress).await;
        Ok(())
    }

    #[tokio::test]
    async fn an_admin_manages_a_library_created_after_its_request_began() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let admin = STATE
            .db
            .write(|db| user_with(db, "admin", vec![Permission::Admin]))
            .await?;
        let principal = user_principal(admin).await?;
        let (_, created) = STATE
            .db
            .write(|db| library(db, "Later", "/control/later"))
            .await?;

        assert_eq!(managed(&principal, &created).await?, created);
        let (current, _) = STATE
            .db
            .read(|db| managed_library(db, &principal, &created))?;
        assert!(current.accessible_library_ids.contains(&created));
        Ok(())
    }
}
