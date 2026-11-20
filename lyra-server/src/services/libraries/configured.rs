// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::path::PathBuf;

use agdb::DbAny;
use lyra_db::nanoid;

use anyhow::{
    Result,
    anyhow,
};

use lyra_metadata::locale::{
    validate_country,
    validate_language,
};

use crate::{
    services::STATE,
    services::settings::server::Config,
};
use lyra_db::{
    Library,
    libraries::normalize_library_name_display,
};

use super::{
    start_library_sync,
    sync_library,
};

/// The config `library` block: a developer bootstrap that seeds one library
/// at startup. Not the supported way to add a library — that is
/// `POST /api/libraries`.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct LibraryConfig {
    pub(crate) path: Option<PathBuf>,
    /// Display name; defaults to `"Music"`. Override when another library
    /// already uses the default — names are unique.
    pub(crate) name: Option<String>,
    pub(crate) language: Option<String>,
    pub(crate) country: Option<String>,
}

impl LibraryConfig {
    /// Validates the name and locale inputs up front so a bad file fails
    /// before any directory or database is touched.
    pub(crate) fn resolve(
        path: Option<PathBuf>,
        name: Option<&str>,
        language: Option<&str>,
        country: Option<&str>,
    ) -> Result<Self> {
        Ok(Self {
            path,
            name: name
                .map(|raw| {
                    normalize_library_name_display(raw).map_err(|err| {
                        anyhow!("invalid config library.name '{}': {err}", raw.trim())
                    })
                })
                .transpose()?,
            language: language
                .map(|raw| {
                    validate_language(raw).map_err(|err| {
                        anyhow!("invalid config library.language '{}': {err}", raw.trim())
                    })
                })
                .transpose()?,
            country: country
                .map(|raw| {
                    validate_country(raw).map_err(|err| {
                        anyhow!("invalid config library.country '{}': {err}", raw.trim())
                    })
                })
                .transpose()?,
        })
    }
}

/// Override via `library.name` in config.json on collision.
const DEFAULT_BOOTSTRAP_LIBRARY_NAME: &str = "Music";

/// Which entry point asked for the bootstrap library; selects the recovery
/// hint when the default name collides with another library.
#[derive(Clone, Copy, Debug)]
enum BootstrapSource {
    /// The dev-only config `library` block.
    Config,
    /// `serve --capture --library <dir>`.
    Capture,
}

impl BootstrapSource {
    /// The option naming the library's directory.
    fn option(self) -> &'static str {
        match self {
            Self::Config => "config library.path",
            Self::Capture => "--library",
        }
    }
}

/// Dev bootstrap: creates the config `library` block's library if it does not
/// exist and starts a background sync. No-op without the block.
pub(crate) async fn prepare_configured_library(config: &Config) -> anyhow::Result<()> {
    let Some(library) = config.library.as_ref().filter(|l| l.path.is_some()) else {
        return Ok(());
    };

    let library = find_or_create_library(library, BootstrapSource::Config).await?;
    let library_db_id = library
        .db_id
        .ok_or_else(|| anyhow::anyhow!("configured library missing db_id"))?;
    let response = start_library_sync(STATE.db.get(), library).await?;
    tracing::info!(
        library_id = library_db_id.0,
        run_id = response.run.run.id.as_deref().unwrap_or(""),
        started = response.started,
        "background library sync requested"
    );
    Ok(())
}

/// Finds or creates the library at `dir` and syncs it to completion so a
/// capture run sees its tracks.
pub(crate) async fn prepare_capture_library(dir: PathBuf) -> anyhow::Result<Library> {
    let config = LibraryConfig {
        path: Some(dir),
        ..Default::default()
    };
    let library = find_or_create_library(&config, BootstrapSource::Capture).await?;
    sync_library(&STATE.db.get(), &library).await?;
    Ok(library)
}

/// Finds the library stored for `config.path` or creates it as a system
/// library (admin-bypass-only until access is granted). The path must be an
/// existing directory, so a typo never persists a library at a path that
/// can't be scanned or compared with other libraries' directories.
async fn find_or_create_library(
    config: &LibraryConfig,
    source: BootstrapSource,
) -> anyhow::Result<Library> {
    let path = config
        .path
        .clone()
        .ok_or_else(|| anyhow::anyhow!("bootstrap library has no path"))?;
    let is_dir = tokio::fs::metadata(&path)
        .await
        .map(|meta| meta.is_dir())
        .unwrap_or(false);
    if !is_dir {
        anyhow::bail!(
            "{} {} is not an existing directory",
            source.option(),
            path.display()
        );
    }

    // Raw path preserved for symlink retargeting; canonicalize off the lock.
    let path_key = {
        let candidate = path.clone();
        tokio::task::spawn_blocking(move || lyra_db::libraries::path_key_for(&candidate))
            .await
            .map_err(|e| anyhow::anyhow!("path canonicalize task panicked: {e}"))?
    };

    let db = STATE.db.get();
    let mut db_write = db.write().await;
    find_or_create_library_locked(&mut db_write, config, path, path_key, source)
}

/// Runs under the held DB write lock. `path_key` is
/// [`lyra_db::libraries::path_key_for`] of `path`, computed off the lock.
fn find_or_create_library_locked(
    db: &mut DbAny,
    config: &LibraryConfig,
    path: PathBuf,
    path_key: String,
    source: BootstrapSource,
) -> anyhow::Result<Library> {
    let display_name = config
        .name
        .clone()
        .unwrap_or_else(|| DEFAULT_BOOTSTRAP_LIBRARY_NAME.to_string());

    // One txn so a crash between node and edge can't orphan a Library.
    let lookup_path = path.clone();
    let lookup_key = path_key.clone();
    let outcome = db.transaction_mut(
        |t| -> Result<Library, lyra_db::libraries::LibraryCreateError> {
            if let Some(existing) = lyra_db::libraries::find_by_path_key(t, &lookup_key)? {
                return Ok(existing);
            }
            lyra_db::libraries::create_system(
                t,
                lyra_db::libraries::LibraryInsert {
                    id: nanoid(),
                    name: display_name,
                    path: lookup_path,
                    path_key: lookup_key,
                    language: config.language.clone(),
                    country: config.country.clone(),
                    follow_links: false,
                },
            )
        },
    );

    match outcome {
        Ok(library) => Ok(library),
        Err(lyra_db::libraries::LibraryCreateError::NameInUse(name)) => Err(match source {
            BootstrapSource::Config => anyhow::anyhow!(
                "library name '{name}' is already in use by a library at another path; \
                 set `library.name` in config.json to a unique value"
            ),
            BootstrapSource::Capture => anyhow::anyhow!(
                "library name '{name}' is already used by another library; \
                 pass --library with that library's directory or rename it via the API"
            ),
        }),
        Err(lyra_db::libraries::LibraryCreateError::PathOverlap { existing, .. }) => {
            Err(anyhow::anyhow!(
                "{} {} overlaps the library at {}; libraries cannot hold one another",
                source.option(),
                path.display(),
                existing.display()
            ))
        }
        Err(lyra_db::libraries::LibraryCreateError::InvalidName(e)) => {
            Err(anyhow::anyhow!("invalid library name: {e}"))
        }
        Err(lyra_db::libraries::LibraryCreateError::Db(e)) => Err(e),
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use agdb::DbAny;
    use lyra_db::nanoid;

    use std::path::Path;

    use super::{
        BootstrapSource,
        LibraryConfig,
        find_or_create_library_locked,
    };
    use lyra_db::{
        Library,
        libraries::path_key_for,
        test_db::new_test_db,
    };

    fn find_or_create_at(
        db: &mut DbAny,
        dir: &str,
        source: BootstrapSource,
    ) -> anyhow::Result<Library> {
        let path = PathBuf::from(dir);
        let path_key = path_key_for(&path);
        let config = LibraryConfig {
            path: Some(path.clone()),
            ..Default::default()
        };
        find_or_create_library_locked(db, &config, path, path_key, source)
    }

    fn unique_dir() -> String {
        format!("/tmp/lyra-bootstrap-{}", nanoid())
    }

    #[test]
    fn find_or_create_returns_the_stored_library_for_a_known_path() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let dir = unique_dir();

        let created = find_or_create_at(&mut db, &dir, BootstrapSource::Config)?;
        assert_eq!(created.name, "Music");
        assert!(created.db_id.is_some());

        let found = find_or_create_at(&mut db, &dir, BootstrapSource::Capture)?;
        assert_eq!(found.db_id, created.db_id);
        assert_eq!(found.id, created.id);
        Ok(())
    }

    #[test]
    fn name_collision_hint_depends_on_bootstrap_source() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        find_or_create_at(&mut db, &unique_dir(), BootstrapSource::Config)?;

        let config_err = find_or_create_at(&mut db, &unique_dir(), BootstrapSource::Config)
            .expect_err("config name collision");
        let config_msg = config_err.to_string();
        assert!(config_msg.contains("'Music'"), "{config_msg}");
        assert!(config_msg.contains("config.json"), "{config_msg}");

        let capture_err = find_or_create_at(&mut db, &unique_dir(), BootstrapSource::Capture)
            .expect_err("capture name collision");
        let capture_msg = capture_err.to_string();
        assert!(capture_msg.contains("'Music'"), "{capture_msg}");
        assert!(capture_msg.contains("--library"), "{capture_msg}");
        assert!(!capture_msg.contains("config.json"), "{capture_msg}");
        Ok(())
    }

    #[test]
    fn a_path_overlapping_another_library_names_that_library() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let parent = unique_dir();
        let child = format!("{parent}/child");
        find_or_create_at(&mut db, &child, BootstrapSource::Config)?;

        let path = PathBuf::from(&parent);
        let config = LibraryConfig {
            path: Some(path.clone()),
            name: Some("Parent".into()),
            ..Default::default()
        };
        let error = find_or_create_library_locked(
            &mut db,
            &config,
            path.clone(),
            path_key_for(&path),
            BootstrapSource::Capture,
        )
        .expect_err("a parent of a library overlaps it");
        let message = error.to_string();
        assert!(message.starts_with("--library"), "{message}");
        assert!(
            message.contains(&format!("overlaps the library at {child}")),
            "{message}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_missing_directory_is_refused_before_any_library_is_stored() {
        let config = LibraryConfig {
            path: Some(PathBuf::from("music/missing")),
            ..Default::default()
        };
        let error = super::find_or_create_library(&config, BootstrapSource::Config)
            .await
            .expect_err("a missing directory");
        assert_eq!(
            error.to_string(),
            "config library.path music/missing is not an existing directory"
        );
    }

    #[test]
    fn config_library_locale_inputs_are_normalized() -> anyhow::Result<()> {
        let library = LibraryConfig::resolve(
            Some(PathBuf::from("/music")),
            None,
            Some("Japanese"),
            Some("Japan"),
        )?;

        assert_eq!(library.path.as_deref(), Some(Path::new("/music")));
        assert_eq!(library.language.as_deref(), Some("jpn"));
        assert_eq!(library.country.as_deref(), Some("JP"));
        Ok(())
    }

    #[test]
    fn invalid_library_language_returns_error() {
        let error = LibraryConfig::resolve(None, None, Some("not-a-language"), None)
            .expect_err("expected error");

        assert!(
            error
                .to_string()
                .contains("invalid config library.language")
        );
    }

    #[test]
    fn invalid_library_name_returns_error() {
        let error = LibraryConfig::resolve(None, Some(" \u{200b} "), None, None)
            .expect_err("expected error");

        assert!(error.to_string().contains("invalid config library.name"));
    }
}
