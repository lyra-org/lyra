// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Lyra database: the agdb schema and every query against it.
#![cfg_attr(all(test, feature = "nightly"), feature(test))]

pub mod api_keys;
pub mod artists;
pub mod bookmarks;
pub mod bootstrap;
pub mod catalog;
pub mod chains;
pub mod covers;
pub mod credits;
pub mod cue;
pub mod datastore;
pub mod dismissals;
pub mod entities;
pub mod entries;
pub mod favorites;
pub mod fixtures;
pub mod genres;
pub mod graph;
pub(crate) mod ids;
pub mod indexes;
pub mod labels;
pub mod libraries;
pub mod listens;
pub mod lookup;
pub mod lyrics;
pub mod metadata;
pub(crate) mod migration;
pub mod mixers;
pub mod orphans;
pub mod playback_sessions;
pub mod playbacks;
pub mod playlists;
pub mod plugin_repositories;
pub mod process_lock;
pub mod providers;
pub mod ratings;
pub mod releases;
pub mod roles;
pub mod roots;
pub mod server;
pub mod settings;
pub mod sync_runs;
pub mod tags;
#[cfg(any(test, feature = "testing"))]
pub mod test_db;
pub mod track_sources;
pub mod tracks;
pub mod users;

use std::{
    cmp::Ordering,
    collections::HashSet,
    sync::{
        Arc,
        atomic::{
            AtomicU64,
            Ordering as AtomicOrdering,
        },
    },
};

use agdb::{
    DbAny,
    DbAnyTransaction,
    DbAnyTransactionMut,
    DbError,
    DbId,
    DbType,
    DbValue,
    Query,
    QueryBuilder,
    QueryMut,
    QueryResult,
};

/// Reads the database through one consistent view of it. Views can be held as `&dyn DbAccess`.
pub trait DbAccess: Sync {
    /// Runs a query wrapped by [`DbAccess::exec`].
    fn exec_wrapped(&self, query: &mut dyn WrappedQuery) -> Result<QueryResult, DbError>;

    /// The catalog state this view reads while it is a commit of a [`DbAsync`], to key what is
    /// derived from it; `None` once the view holds writes of its own, and outside a [`DbAsync`].
    fn catalog_stamp(&self) -> Option<CatalogStamp> {
        None
    }

    /// The [`DbAsync`] this view is of, as [`DbAsync::is_database_of`] compares it; `None` outside one.
    fn shared_serial(&self) -> Option<u64> {
        None
    }

    fn exec<T: Query>(&self, query: T) -> Result<QueryResult, DbError>
    where
        Self: Sized,
    {
        self.exec_wrapped(&mut Some(query))
    }
}

impl dyn DbAccess + '_ {
    pub fn exec<T: Query>(&self, query: T) -> Result<QueryResult, DbError> {
        self.exec_wrapped(&mut Some(query))
    }
}

/// A query that runs once in whichever view [`DbAccess::exec_wrapped`] has.
pub trait WrappedQuery: wrapped::Sealed {
    fn read(&mut self, t: &DbAnyTransaction<'_>) -> Result<QueryResult, DbError>;
    fn write(&mut self, t: &DbAnyTransactionMut<'_>) -> Result<QueryResult, DbError>;
    fn db(&mut self, db: &DbAny) -> Result<QueryResult, DbError>;
}

mod wrapped {
    pub trait Sealed {}

    impl<T: agdb::Query> Sealed for Option<T> {}
}

impl<T: Query> WrappedQuery for Option<T> {
    fn read(&mut self, t: &DbAnyTransaction<'_>) -> Result<QueryResult, DbError> {
        t.exec(self.take().expect("a wrapped query runs once"))
    }

    fn write(&mut self, t: &DbAnyTransactionMut<'_>) -> Result<QueryResult, DbError> {
        t.exec(self.take().expect("a wrapped query runs once"))
    }

    fn db(&mut self, db: &DbAny) -> Result<QueryResult, DbError> {
        db.exec(self.take().expect("a wrapped query runs once"))
    }
}

/// Writes the database. Through a [`DbWrite`], every write commits or rolls back together.
pub trait DbAccessMut: DbAccess {
    fn exec_mut<T: QueryMut>(&mut self, query: T) -> Result<QueryResult, DbError>;
}

/// Writes what the [`catalog`] does not read, through the functions of this crate that take it.
/// An [`OutsideCatalogWrite`] can do no other writes; every [`DbAccessMut`] can do these.
pub trait OutsideCatalogMut: DbAccess {
    #[doc(hidden)]
    fn exec_outside_catalog<T: QueryMut>(
        &mut self,
        query: T,
        _: outside::Token,
    ) -> Result<QueryResult, DbError>;
}

impl<A: DbAccessMut + ?Sized> OutsideCatalogMut for A {
    fn exec_outside_catalog<T: QueryMut>(
        &mut self,
        query: T,
        _: outside::Token,
    ) -> Result<QueryResult, DbError> {
        self.exec_mut(query)
    }
}

mod outside {
    use agdb::{
        DbError,
        QueryMut,
        QueryResult,
    };

    /// Keeps [`super::OutsideCatalogMut`]'s writes to this crate.
    pub struct Token(());

    pub(crate) trait ExecOutside: super::OutsideCatalogMut {
        fn exec_outside<T: QueryMut>(&mut self, query: T) -> Result<QueryResult, DbError> {
            self.exec_outside_catalog(query, Token(()))
        }
    }

    impl<A: super::OutsideCatalogMut + ?Sized> ExecOutside for A {}
}

pub(crate) use outside::ExecOutside;

impl<A: DbAccess + ?Sized> DbAccess for &A {
    fn exec_wrapped(&self, query: &mut dyn WrappedQuery) -> Result<QueryResult, DbError> {
        (**self).exec_wrapped(query)
    }

    fn catalog_stamp(&self) -> Option<CatalogStamp> {
        (**self).catalog_stamp()
    }

    fn shared_serial(&self) -> Option<u64> {
        (**self).shared_serial()
    }
}

impl<A: DbAccess + ?Sized> DbAccess for &mut A {
    fn exec_wrapped(&self, query: &mut dyn WrappedQuery) -> Result<QueryResult, DbError> {
        (**self).exec_wrapped(query)
    }

    fn catalog_stamp(&self) -> Option<CatalogStamp> {
        (**self).catalog_stamp()
    }

    fn shared_serial(&self) -> Option<u64> {
        (**self).shared_serial()
    }
}

impl<A: DbAccessMut> DbAccessMut for &mut A {
    fn exec_mut<T: QueryMut>(&mut self, query: T) -> Result<QueryResult, DbError> {
        (**self).exec_mut(query)
    }
}

/// A database no [`DbAsync`] shares yet, as tests and setup hold it; each write is its own commit.
impl DbAccess for DbAny {
    fn exec_wrapped(&self, query: &mut dyn WrappedQuery) -> Result<QueryResult, DbError> {
        query.db(self)
    }
}

impl DbAccessMut for DbAny {
    fn exec_mut<T: QueryMut>(&mut self, query: T) -> Result<QueryResult, DbError> {
        DbAny::exec_mut(self, query)
    }
}

impl DbAccess for DbAnyTransactionMut<'_> {
    fn exec_wrapped(&self, query: &mut dyn WrappedQuery) -> Result<QueryResult, DbError> {
        query.write(self)
    }
}

impl DbAccessMut for DbAnyTransactionMut<'_> {
    fn exec_mut<T: QueryMut>(&mut self, query: T) -> Result<QueryResult, DbError> {
        DbAnyTransactionMut::exec_mut(self, query)
    }
}

/// Which [`DbAsync`] a view reads, and the catalog stamp of the commit it reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CatalogStamp {
    serial: u64,
    changes: u64,
}

impl CatalogStamp {
    /// Whether this stamps a later catalog than `other`: a later commit of the same database, or
    /// any commit of another one.
    pub fn supersedes(&self, other: &CatalogStamp) -> bool {
        self.serial != other.serial || self.changes > other.changes
    }
}

/// A read of a [`DbAsync`]: the snapshot of one commit.
pub struct DbRead<'t, 'a> {
    t: &'t DbAnyTransaction<'a>,
    serial: u64,
}

impl DbAccess for DbRead<'_, '_> {
    fn exec_wrapped(&self, query: &mut dyn WrappedQuery) -> Result<QueryResult, DbError> {
        query.read(self.t)
    }

    fn catalog_stamp(&self) -> Option<CatalogStamp> {
        let changes = self.t.stamp().ok()?;
        Some(CatalogStamp {
            serial: self.serial,
            changes,
        })
    }

    fn shared_serial(&self) -> Option<u64> {
        Some(self.serial)
    }
}

/// A write of a [`DbAsync`]: one transaction, committed when the write returns `Ok`. Its first
/// write counts it as a change to the [`catalog`].
pub struct DbWrite<'t, 'a> {
    t: &'t mut DbAnyTransactionMut<'a>,
    /// The commit the transaction started from, until it writes.
    unwritten: Option<CatalogStamp>,
    serial: u64,
}

impl DbAccess for DbWrite<'_, '_> {
    fn exec_wrapped(&self, query: &mut dyn WrappedQuery) -> Result<QueryResult, DbError> {
        query.write(self.t)
    }

    fn catalog_stamp(&self) -> Option<CatalogStamp> {
        self.unwritten
    }

    fn shared_serial(&self) -> Option<u64> {
        Some(self.serial)
    }
}

impl DbAccessMut for DbWrite<'_, '_> {
    fn exec_mut<T: QueryMut>(&mut self, query: T) -> Result<QueryResult, DbError> {
        if let Some(start) = self.unwritten.take() {
            self.t.set_stamp(start.changes.wrapping_add(1));
        }
        self.t.exec_mut(query)
    }
}

/// A write of a [`DbAsync`] that leaves the [`catalog`] as it was: one transaction, committed
/// when the write returns `Ok`, of the writes [`OutsideCatalogMut`] allows.
pub struct OutsideCatalogWrite<'t, 'a> {
    t: &'t mut DbAnyTransactionMut<'a>,
    stamp: CatalogStamp,
}

impl DbAccess for OutsideCatalogWrite<'_, '_> {
    fn exec_wrapped(&self, query: &mut dyn WrappedQuery) -> Result<QueryResult, DbError> {
        query.write(self.t)
    }

    fn catalog_stamp(&self) -> Option<CatalogStamp> {
        Some(self.stamp)
    }

    fn shared_serial(&self) -> Option<u64> {
        Some(self.stamp.serial)
    }
}

impl OutsideCatalogMut for OutsideCatalogWrite<'_, '_> {
    fn exec_outside_catalog<T: QueryMut>(
        &mut self,
        query: T,
        _: outside::Token,
    ) -> Result<QueryResult, DbError> {
        self.t.exec_mut(query)
    }
}

/// Atomically clears absent optional fields before replacing a typed element.
pub(crate) fn replace_element<'a, T: DbType>(
    db: &mut impl OutsideCatalogMut,
    db_id: DbId,
    optional_fields: impl IntoIterator<Item = (&'a str, bool)>,
    element: &T,
) -> anyhow::Result<()> {
    let absent_keys = optional_fields
        .into_iter()
        .filter(|(_, is_absent)| *is_absent)
        .map(|(key, _)| DbValue::from(key))
        .collect::<Vec<_>>();
    if !absent_keys.is_empty() {
        db.exec_outside(
            QueryBuilder::remove()
                .values(absent_keys)
                .ids(db_id)
                .query(),
        )?;
    }
    db.exec_outside(QueryBuilder::insert().element(element).query())?;
    Ok(())
}

/// Whether `error` reports a poisoned database, which only reopening recovers.
pub fn is_poisoned(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        cause
            .downcast_ref::<DbError>()
            .is_some_and(|error| error.ty == agdb::DbErrorType::Poisoned)
    })
}

pub use ids::{
    NodeId,
    ResolveId,
    nanoid,
};

/// Deduplicate a slice of `DbId`s, discarding non-positive IDs and preserving
/// insertion order. Used by batch-fetch helpers in tracks, artists, and covers.
pub fn dedup_positive_ids(ids: &[DbId]) -> Vec<DbId> {
    let mut unique = Vec::new();
    let mut seen = HashSet::new();
    for id in ids {
        if id.0 > 0 && seen.insert(*id) {
            unique.push(*id);
        }
    }
    unique
}

/// Compare two `Option<T>` values with nil-last semantics:
/// `Some` values sort before `None`, matching the Lua behavior.
pub fn compare_option<T: Ord>(a: &Option<T>, b: &Option<T>) -> Ordering {
    match (a, b) {
        (Some(a), Some(b)) => a.cmp(b),
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    }
}

pub use artists::Artist;
pub use artists::ArtistType;
pub use artists::CreditedArtist;
pub use artists::relations::ArtistRelationType;
pub use covers::Cover;
pub use credits::Credit;
pub use credits::CreditType;
pub use cue::{
    CueSheet,
    CueTrack,
};
pub use datastore::DataStore;
pub use entries::Entry;
pub use libraries::Library;
pub use listens::Listen;
pub use lyrics::Lyrics;
pub use metadata::custom_fields::ProviderCustomFields;
pub use metadata::fields::MetadataField;
pub use metadata::layers::MetadataLayer;
pub use playback_sessions::{
    EvictedPlayback,
    PlaybackSession,
    PlaybackState,
};
pub use playlists::Playlist;
pub use providers::ProviderConfig;
pub use providers::external_ids::IdSource;
pub use releases::Release;
pub use roles::Permission;
pub use tags::Tag;
pub use track_sources::TrackSource;
pub use tracks::Track;
pub use users::{
    Session,
    User,
};

/// The shared database. Reads run on a snapshot of the last commit and never wait; writes take
/// turns, each one transaction. A write that may change the [`catalog`] advances agdb's stamp in
/// the same transaction, so a read can tell whether what it derived from the catalog is current.
#[derive(Clone)]
pub struct DbAsync {
    db: Arc<DbAny>,
    turn: Arc<tokio::sync::Mutex<()>>,
    serial: u64,
    #[cfg(any(test, feature = "testing"))]
    gap: Arc<std::sync::Mutex<Option<Gap>>>,
}

/// A write a test runs at each [`DbAsync`] read and each wait for a turn, when no write holds it.
#[cfg(any(test, feature = "testing"))]
pub type Gap = Box<dyn FnMut(&mut DbWrite<'_, '_>) + Send>;

impl std::fmt::Debug for DbAsync {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DbAsync")
            .field("serial", &self.serial)
            .finish_non_exhaustive()
    }
}

impl DbAsync {
    pub fn new(db: DbAny) -> Self {
        static SERIALS: AtomicU64 = AtomicU64::new(0);
        Self {
            db: Arc::new(db),
            turn: Arc::new(tokio::sync::Mutex::new(())),
            serial: SERIALS.fetch_add(1, AtomicOrdering::Relaxed),
            #[cfg(any(test, feature = "testing"))]
            gap: Arc::default(),
        }
    }

    /// Sets the [`Gap`] that later reads and turns run, returning the one it replaces.
    #[cfg(any(test, feature = "testing"))]
    pub fn set_gap(&self, gap: Option<Gap>) -> Option<Gap> {
        std::mem::replace(
            &mut *self
                .gap
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
            gap,
        )
    }

    /// Runs the [`Gap`] unless a write holds the turn, so it only lands where another writer could.
    #[cfg(any(test, feature = "testing"))]
    fn run_gap(&self) {
        // A gap that reads the database skips the gaps of its own reads.
        let Ok(mut gap) = self.gap.try_lock() else {
            return;
        };
        let Some(between) = gap.as_mut() else {
            return;
        };
        let Some(mut writer) = self.writer_now() else {
            return;
        };
        writer
            .write(|db| {
                between(db);
                Ok::<_, DbError>(())
            })
            .expect("the gap's write commits");
    }

    #[cfg(not(any(test, feature = "testing")))]
    fn run_gap(&self) {}

    fn writer_now(&self) -> Option<Writer> {
        Some(Writer {
            db: Arc::clone(&self.db),
            _turn: Arc::clone(&self.turn).try_lock_owned().ok()?,
            serial: self.serial,
        })
    }

    /// Runs `f` on a snapshot of the last commit, without waiting for writers.
    pub fn read<R>(&self, f: impl FnOnce(&DbRead<'_, '_>) -> R) -> R {
        self.run_gap();
        let serial = self.serial;
        match self
            .db
            .transaction(|t| Ok::<_, DbError>(f(&DbRead { t, serial })))
        {
            Ok(result) => result,
            Err(_) => unreachable!("a read transaction fails only by its closure"),
        }
    }

    /// Runs `f` as one transaction once the writes before it are done.
    pub async fn write<T, E: From<DbError>>(
        &self,
        f: impl FnOnce(&mut DbWrite<'_, '_>) -> Result<T, E>,
    ) -> Result<T, E> {
        self.writer().await.write(f)
    }

    /// [`DbAsync::write`] of what the [`catalog`] does not read, such as a user's playback
    /// progress, listens and session times.
    pub async fn write_outside_catalog<T, E: From<DbError>>(
        &self,
        f: impl FnOnce(&mut OutsideCatalogWrite<'_, '_>) -> Result<T, E>,
    ) -> Result<T, E> {
        self.writer().await.write_outside_catalog(f)
    }

    /// The turn to write, held until it is dropped, for writes that must follow one another or
    /// run off the async workers.
    pub async fn writer(&self) -> Writer {
        self.run_gap();
        Writer {
            db: Arc::clone(&self.db),
            _turn: Arc::clone(&self.turn).lock_owned().await,
            serial: self.serial,
        }
    }

    /// The turn to write, when no write holds or waits for it.
    pub fn try_writer(&self) -> Option<Writer> {
        self.run_gap();
        self.writer_now()
    }

    /// Whether `db` is a read or write of this database, whoever holds the turn to write.
    pub fn is_database_of(&self, db: &(impl DbAccess + ?Sized)) -> bool {
        db.shared_serial() == Some(self.serial)
    }

    /// Whether `stamp` is of a commit of this database.
    pub fn stamped(&self, stamp: CatalogStamp) -> bool {
        stamp.serial == self.serial
    }
}

/// The turn to write a [`DbAsync`]; no other write runs until it is dropped.
pub struct Writer {
    db: Arc<DbAny>,
    _turn: tokio::sync::OwnedMutexGuard<()>,
    serial: u64,
}

impl Writer {
    /// [`DbAsync::write`] with this turn.
    pub fn write<T, E: From<DbError>>(
        &mut self,
        f: impl FnOnce(&mut DbWrite<'_, '_>) -> Result<T, E>,
    ) -> Result<T, E> {
        self.db.transaction_mut(|t| {
            let unwritten = Some(self.stamp(t));
            f(&mut DbWrite {
                t,
                unwritten,
                serial: self.serial,
            })
        })
    }

    /// [`DbAsync::write_outside_catalog`] with this turn.
    pub fn write_outside_catalog<T, E: From<DbError>>(
        &mut self,
        f: impl FnOnce(&mut OutsideCatalogWrite<'_, '_>) -> Result<T, E>,
    ) -> Result<T, E> {
        self.db.transaction_mut(|t| {
            let stamp = self.stamp(t);
            f(&mut OutsideCatalogWrite { t, stamp })
        })
    }

    fn stamp(&self, t: &DbAnyTransactionMut<'_>) -> CatalogStamp {
        CatalogStamp {
            serial: self.serial,
            changes: t.stamp(),
        }
    }
}

pub use bootstrap::{
    Created,
    create,
};
pub use providers::external_ids;

pub fn is_supported_extension(path: &std::path::Path) -> bool {
    entries::classify_file_kind(path).is_some()
}

#[cfg(test)]
mod tests {
    use agdb::{
        DbError,
        DbErrorType,
    };
    use anyhow::Context;

    use agdb::QueryBuilder;

    use super::{
        DbAccess,
        DbAsync,
        is_poisoned,
    };

    fn titles(db: &impl DbAccess) -> anyhow::Result<usize> {
        Ok(db
            .exec(
                QueryBuilder::search()
                    .from("tracks")
                    .where_()
                    .keys("track_title")
                    .query(),
            )?
            .result as usize)
    }

    #[tokio::test]
    async fn catalog_writes_advance_the_stamp_reads_see() -> anyhow::Result<()> {
        let shared = DbAsync::new(super::test_db::new_test_db()?);
        let stamp = || shared.read(|db| db.catalog_stamp()).expect("a stamp");
        let start = stamp();
        assert!(shared.stamped(start));

        shared
            .write(|db| super::fixtures::insert_track(db, "One").map(drop))
            .await?;
        let written = stamp();
        assert_ne!(written, start);

        shared
            .write_outside_catalog(|db| {
                super::datastore::get_or_create(db, "plugin", "store".to_string()).map(drop)
            })
            .await?;
        assert_eq!(
            stamp(),
            written,
            "a write outside the catalog is not counted"
        );

        shared.write(|_| Ok::<_, DbError>(())).await?;
        assert_eq!(
            stamp(),
            written,
            "a write that writes nothing is not counted"
        );

        let rolled_back = shared
            .write(|db| -> anyhow::Result<()> {
                super::fixtures::insert_track(db, "Three")?;
                anyhow::bail!("rolled back")
            })
            .await;
        assert!(rolled_back.is_err());
        assert_eq!(stamp(), written, "a rolled-back write changes nothing");
        assert_eq!(shared.read(|db| titles(db))?, 1);
        Ok(())
    }

    #[tokio::test]
    async fn a_write_reads_its_commit_until_it_writes() -> anyhow::Result<()> {
        let shared = DbAsync::new(super::test_db::new_test_db()?);
        let committed = shared.read(|db| db.catalog_stamp());
        shared
            .write(|db| -> anyhow::Result<()> {
                assert_eq!(db.catalog_stamp(), committed);
                super::fixtures::insert_track(db, "One")?;
                assert_eq!(db.catalog_stamp(), None);
                assert_eq!(titles(db)?, 1);
                assert_eq!(
                    shared.read(|db| titles(db))?,
                    0,
                    "readers see the last commit"
                );
                assert_eq!(shared.read(|db| db.catalog_stamp()), committed);
                Ok(())
            })
            .await?;
        assert_eq!(shared.read(|db| titles(db))?, 1);
        Ok(())
    }

    #[tokio::test]
    async fn writers_take_turns() -> anyhow::Result<()> {
        let shared = DbAsync::new(super::test_db::new_test_db()?);
        let mut held = shared.writer().await;
        assert!(shared.try_writer().is_none());
        let waiting = tokio::spawn({
            let shared = shared.clone();
            async move {
                shared
                    .write(|db| super::fixtures::insert_track(db, "Second").map(drop))
                    .await
            }
        });
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        held.write(|db| super::fixtures::insert_track(db, "First").map(drop))?;
        held.write(|db| {
            assert_eq!(
                titles(db)?,
                1,
                "a held turn writes again before the next writer"
            );
            super::fixtures::insert_track(db, "Also first").map(drop)
        })?;
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished());
        drop(held);
        waiting.await??;
        assert_eq!(shared.read(|db| titles(db))?, 3);
        assert!(shared.try_writer().is_some());
        Ok(())
    }

    #[test]
    fn is_poisoned_finds_poisoned_error_behind_context() {
        let error = Err::<(), _>(DbError::db(DbErrorType::Poisoned, "poisoned"))
            .context("recording listen")
            .unwrap_err();
        assert!(is_poisoned(&error));
    }

    #[test]
    fn is_poisoned_ignores_other_db_errors() {
        let error = anyhow::Error::from(DbError::db(DbErrorType::NotFound, "missing"));
        assert!(!is_poisoned(&error));
    }
}
