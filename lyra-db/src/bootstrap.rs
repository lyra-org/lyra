// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use crate::DbAccessMut;

use std::{
    fs::File,
    io::Read,
    path::{
        Path,
        PathBuf,
    },
};

use agdb::{
    CountComparison,
    DbAny,
    QueryBuilder,
};
use serde::Deserialize;

use super::{
    DbAsync,
    indexes,
    migration::{
        self,
        Migration,
        Plan,
    },
    process_lock::{
        self,
        DbProcessLock,
        LockMode,
    },
};

const DEFAULT_DB_FILE_NAME: &str = "lyra.db";

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DbKind {
    Memory,
    File,
    #[default]
    Mmap,
}

impl DbKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::File => "file",
            Self::Mmap => "mmap",
        }
    }
}

/// How far a commit is synced to disk before it returns. `None` survives a crash of the process
/// but may lose recent commits on an OS crash or power loss; `Commit` also keeps the file intact
/// then; `Strict` also keeps every commit.
#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DbSyncMode {
    #[default]
    None,
    Commit,
    Strict,
}

impl DbSyncMode {
    fn agdb(self) -> agdb::SyncMode {
        match self {
            Self::None => agdb::SyncMode::None,
            Self::Commit => agdb::SyncMode::Commit,
            Self::Strict => agdb::SyncMode::Strict,
        }
    }
}

#[derive(Clone)]
pub struct DbConfig {
    pub kind: DbKind,
    pub path: PathBuf,
    pub sync_mode: DbSyncMode,
}

impl Default for DbConfig {
    fn default() -> Self {
        Self {
            kind: DbKind::default(),
            path: PathBuf::from(DEFAULT_DB_FILE_NAME),
            sync_mode: DbSyncMode::default(),
        }
    }
}

/// Result of `create`: opened DB ready for application use.
pub struct Created {
    pub db: DbAsync,
    pub lock: Option<DbProcessLock>,
}

pub const ROOT_COLLECTION_ALIASES: &[&str] = &[
    "users",
    "playbacks",
    "playback_sessions",
    "libraries",
    "releases",
    "chains",
    "tracks",
    "cue_sheets",
    "cue_tracks",
    "missing_entries",
    "rejected_entries",
    "artists",
    "artist_candidates",
    "cover_discards",
    "datastore",
    "providers",
    "mixers",
    "playlists",
    "genres",
    "labels",
    "plugin_settings",
    "server",
    "roles",
    "sync_runs",
    "plugin_repositories",
];

const CORE_INDEXES: &[&str] = &[
    "id",
    "scan_name",
    super::artists::SCAN_ALIAS_HOLDER,
    "label_scan_name",
    "tag_owner_name", // composite "{owner_public_id}:{normalized_name}"
    // Required for library uniqueness lookups: `select().elements::<T>().search()`
    // filters output but doesn't stop traversal, so without these the checks
    // walk the entire libraries subgraph on every create/update.
    "name_key",
    "path_key",
    // Metadata layers by source, so a provider change reaches the entities it supplied.
    "source_id",
    "username",
    "key_hash",
    "token_hash",
    "identity",
    "id_value",
    "play_id",
    // Cover records by file, so a listed cover file is discarded only once none holds it.
    "path",
];

/// Opens the database `config` names with its sync mode. Every open goes through here.
pub(crate) fn open(config: &DbConfig) -> anyhow::Result<DbAny> {
    let db_path = config.path.to_string_lossy();
    let db = match config.kind {
        DbKind::Memory => DbAny::new_memory(&db_path)?,
        DbKind::File => DbAny::new_file(&db_path)?,
        DbKind::Mmap => DbAny::new(&db_path)?,
    };
    if let Some(migration) = db.migration() {
        tracing::info!(
            from = migration.from,
            to = migration.to,
            "converted db to the current agdb format"
        );
        for fixed in &migration.fixed {
            tracing::warn!(fixed = %fixed, "agdb fixed the db while converting it");
        }
    }
    db.set_sync_mode(config.sync_mode.agdb());
    Ok(db)
}

pub(crate) fn initialize_root_aliases(
    db: &mut impl DbAccessMut,
    aliases: &[&str],
) -> anyhow::Result<()> {
    let mut root_aliases = vec!["root"];
    for alias in aliases {
        if *alias != "root" && !root_aliases.contains(alias) {
            root_aliases.push(*alias);
        }
    }
    let root_edge_targets = root_aliases
        .iter()
        .copied()
        .filter(|alias| *alias != "root")
        .collect::<Vec<_>>();

    db.exec_mut(QueryBuilder::insert().nodes().aliases(root_aliases).query())?;
    db.exec_mut(
        QueryBuilder::remove()
            .search()
            .from("root")
            .where_()
            .edge()
            .and()
            .distance(CountComparison::Equal(1))
            .query(),
    )?;
    if !root_edge_targets.is_empty() {
        db.exec_mut(
            QueryBuilder::insert()
                .edges()
                .from("root")
                .to(root_edge_targets)
                .query(),
        )?;
    }
    Ok(())
}

#[cfg(any(test, feature = "testing"))]
pub(crate) fn initialize(db: &mut DbAny) -> anyhow::Result<()> {
    initialize_with(db, &migration::TO_CURRENT)
}

#[cfg(any(test, feature = "testing"))]
pub(crate) fn initialize_with(db: &mut DbAny, migration: &Migration) -> anyhow::Result<()> {
    let plan = migration.plan(db)?;
    set_up(db, migration, &plan)
}

/// Adds the current root aliases and indexes, whatever the plan, then runs the
/// plan's migration steps on them, in one transaction so a failure changes
/// nothing.
fn set_up(db: &mut DbAny, migration: &Migration, plan: &Plan) -> anyhow::Result<()> {
    db.transaction_mut(|t| -> anyhow::Result<()> {
        initialize_root_aliases(t, ROOT_COLLECTION_ALIASES)?;
        indexes::ensure_indexes(t, CORE_INDEXES)?;
        migration.apply(t, plan)
    })
}

/// Fails unless `db`, opened without `create`, is on this version with nothing
/// left to migrate or stamp.
pub fn ensure_current(db: &DbAny) -> anyhow::Result<()> {
    migration::TO_CURRENT.ensure_current(db)
}

/// Server-side path: open + schema init.
pub fn create(config: &DbConfig) -> anyhow::Result<Created> {
    create_with(config, &migration::TO_CURRENT)
}

pub(crate) fn create_with(config: &DbConfig, migration: &Migration) -> anyhow::Result<Created> {
    let Opened { mut db, lock } = open_locked_as(config, LockMode::Blocking, migration.current)?;
    let plan = migration.plan(&db)?;
    if let Plan::Migrate { from, steps, .. } = &plan {
        drop(db);
        migration::back_up_stamp(config, from, *steps)?;
        db = open(config)?;
    }
    set_up(&mut db, migration, &plan)?;
    optimize_storage(&mut db, config)?;
    Ok(Created {
        db: DbAsync::new(db),
        lock,
    })
}

/// A database opened by [`open_locked`], with the process lock held for as long
/// as the value lives.
pub struct Opened {
    pub db: DbAny,
    pub lock: Option<DbProcessLock>,
}

/// Opens the database under its process lock. A file in another format than
/// the one this agdb writes, which opening converts for good, is first copied
/// beside itself as `<name>.before-<version>`, with its write-ahead log.
pub fn open_locked(config: &DbConfig, mode: LockMode) -> anyhow::Result<Opened> {
    open_locked_as(config, mode, migration::TO_CURRENT.current)
}

fn open_locked_as(config: &DbConfig, mode: LockMode, version: &str) -> anyhow::Result<Opened> {
    let lock = process_lock::acquire(config, mode)?;
    tracing::info!(
        path = %config.path.display(),
        kind = config.kind.as_str(),
        sync_mode = %config.sync_mode.agdb(),
        "opening db"
    );
    if !matches!(config.kind, DbKind::Memory) {
        back_up_other_format(config, version)?;
    }
    let db = open(config)?;
    Ok(Opened { db, lock })
}

/// The leading bytes of a database file that tell agdb its format.
const HEADER_LEN: usize = 32;

/// The header of a database the running agdb creates, learned from a
/// throwaway one in a private directory beside `path`.
fn format_header(path: &Path) -> anyhow::Result<[u8; HEADER_LEN]> {
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let dir = tempfile::Builder::new()
        .prefix(".lyra-format-probe")
        .tempdir_in(parent)
        .map_err(|error| {
            anyhow::anyhow!(
                "failed to create a directory in '{}': {error}",
                parent.display()
            )
        })?;
    let probe = dir.path().join("probe.db");
    drop(DbAny::new_file(probe.to_string_lossy().as_ref())?);
    read_header(&probe)?.ok_or_else(|| anyhow::anyhow!("agdb created a database without a header"))
}

/// The header of the file at `path`, `None` when it is missing or shorter.
fn read_header(path: &Path) -> anyhow::Result<Option<[u8; HEADER_LEN]>> {
    let failed = |error: std::io::Error| {
        anyhow::anyhow!("failed to read the header of '{}': {error}", path.display())
    };
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(failed(error)),
    };
    let mut header = Vec::with_capacity(HEADER_LEN);
    file.take(HEADER_LEN as u64)
        .read_to_end(&mut header)
        .map_err(failed)?;
    Ok(header.try_into().ok())
}

/// Backs up the database unless it is missing, too short to have a header,
/// or already in the format the running agdb writes.
fn back_up_other_format(config: &DbConfig, version: &str) -> anyhow::Result<()> {
    let Some(header) = read_header(&config.path)? else {
        return Ok(());
    };
    if header == format_header(&config.path)? {
        return Ok(());
    }
    tracing::info!(
        path = %config.path.display(),
        "db is in another agdb format; backing it up before converting it"
    );
    migration::back_up(config, &format!("before-{version}"))
}

/// Rebuilds the file without its free space. A failed rebuild can leave the open database on
/// agdb's rebuild file, where writes would not survive a restart, so it fails the open.
fn optimize_storage(db: &mut DbAny, config: &DbConfig) -> anyhow::Result<()> {
    if matches!(config.kind, DbKind::Memory) {
        return Ok(());
    }

    tracing::info!(
        path = %config.path.display(),
        kind = config.kind.as_str(),
        "optimizing db storage"
    );
    db.optimize_storage().map_err(|err| {
        anyhow::anyhow!(
            "failed to optimize the db at '{}': {err}",
            config.path.display()
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_db::TestDb;

    #[test]
    fn initialize_is_repeatable_on_current_layout() -> anyhow::Result<()> {
        let mut db = TestDb::initialized()?.into_inner();
        initialize(&mut db)?;
        Ok(())
    }

    #[test]
    fn a_database_opens_with_the_configured_sync_mode() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = DbConfig {
            sync_mode: DbSyncMode::Commit,
            ..file_config(dir.path())
        };
        let opened = open_locked(&config, LockMode::Blocking)?;
        assert_eq!(opened.db.sync_mode(), agdb::SyncMode::Commit);
        Ok(())
    }

    fn file_config(dir: &Path) -> DbConfig {
        DbConfig {
            kind: DbKind::File,
            path: dir.join("lyra.db"),
            ..DbConfig::default()
        }
    }

    /// The names in `dir` other than the database, its log and its lockfile.
    fn others(dir: &Path) -> anyhow::Result<Vec<String>> {
        let mut names = std::fs::read_dir(dir)?
            .map(|entry| Ok(entry?.file_name().to_string_lossy().into_owned()))
            .collect::<std::io::Result<Vec<_>>>()?;
        names.retain(|name| !["lyra.db", ".lyra.db", ".lyra.db.lock"].contains(&name.as_str()));
        names.sort();
        Ok(names)
    }

    /// Gives the database at `path` a header no agdb writes.
    fn give_foreign_header(path: &Path) -> anyhow::Result<()> {
        let mut bytes = std::fs::read(path)?;
        bytes[..HEADER_LEN].fill(0xff);
        std::fs::write(path, bytes)?;
        Ok(())
    }

    #[test]
    fn the_probe_learns_the_header_of_the_databases_agdb_writes() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = file_config(dir.path());
        drop(create(&config)?);
        assert_eq!(
            read_header(&config.path)?,
            Some(format_header(&config.path)?)
        );
        assert!(others(dir.path())?.is_empty());
        Ok(())
    }

    #[test]
    fn a_database_in_another_format_is_backed_up_before_it_opens() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = file_config(dir.path());
        drop(create(&config)?);
        give_foreign_header(&config.path)?;
        let original = std::fs::read(&config.path)?;
        let log = std::fs::read(migration::write_ahead_log(&config.path))?;

        back_up_other_format(&config, "0.0.9")?;
        assert_eq!(
            others(dir.path())?,
            [".lyra.db.before-0.0.9", "lyra.db.before-0.0.9"]
        );
        assert_eq!(
            std::fs::read(dir.path().join("lyra.db.before-0.0.9"))?,
            original
        );
        assert_eq!(
            std::fs::read(dir.path().join(".lyra.db.before-0.0.9"))?,
            log
        );

        let foreign = b"a database in a format no agdb writes".repeat(4);
        std::fs::write(&config.path, &foreign)?;
        assert!(create(&config).is_err());
        let backup = format!("lyra.db.before-{}", env!("CARGO_PKG_VERSION"));
        assert!(others(dir.path())?.contains(&backup));
        assert_eq!(std::fs::read(dir.path().join(backup))?, foreign);
        Ok(())
    }

    #[test]
    fn a_database_in_the_current_format_or_none_is_not_backed_up() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = file_config(dir.path());
        drop(create(&config)?);
        drop(create(&config)?);
        assert!(others(dir.path())?.is_empty());

        let config = file_config(&dir.path().join("short"));
        std::fs::create_dir(dir.path().join("short"))?;
        std::fs::write(&config.path, [])?;
        drop(create(&config)?);
        assert!(others(&dir.path().join("short"))?.is_empty());
        Ok(())
    }

    #[test]
    fn a_format_backup_cut_short_between_its_files_is_completed() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = file_config(dir.path());
        drop(create(&config)?);
        give_foreign_header(&config.path)?;
        let original = std::fs::read(&config.path)?;
        let log = std::fs::read(migration::write_ahead_log(&config.path))?;
        std::fs::write(dir.path().join("lyra.db.before-0.0.9"), &original)?;
        std::fs::write(dir.path().join(".lyra.db.before-0.0.9.tmp"), "partial")?;

        back_up_other_format(&config, "0.0.9")?;
        assert_eq!(
            others(dir.path())?,
            [".lyra.db.before-0.0.9", "lyra.db.before-0.0.9"]
        );
        assert_eq!(
            std::fs::read(dir.path().join("lyra.db.before-0.0.9"))?,
            original
        );
        assert_eq!(
            std::fs::read(dir.path().join(".lyra.db.before-0.0.9"))?,
            log
        );
        Ok(())
    }

    #[test]
    fn a_memory_database_skips_the_format_check() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = DbConfig {
            kind: DbKind::Memory,
            path: dir.path().join("lyra.db"),
            ..DbConfig::default()
        };
        drop(create(&config)?);
        assert!(std::fs::read_dir(dir.path())?.next().is_none());
        Ok(())
    }
}
