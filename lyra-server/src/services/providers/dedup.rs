// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_db::DbAccessMut;

use std::collections::{
    BTreeSet,
    HashSet,
};

use agdb::DbId;

use crate::services::metadata::folding::{
    self,
    Mode,
    Pairing,
    Tracklist,
    pair_linked,
    release_links,
    select_release_merge_winner,
};
use crate::services::metadata::id_links::DeclaredIds;
use crate::services::metadata::merge_journal::Merge;

/// What a pass of deduplication over a library did.
#[derive(Clone, Copy, Debug)]
pub(crate) struct DedupPass {
    /// Whether anything was merged away.
    pub(crate) merged: bool,
    /// Whether another pass would find no releases to merge until something changes them: this one
    /// went through and merged none.
    pub(crate) settled: bool,
}

/// Which of a scan's chunks run a deduplication pass, as each goes over the whole library. A pass
/// can find more after another only when that one merged releases, a provider refreshed some since,
/// or something beside the scan changed them: barcodes come from the files, all applied before the
/// first chunk. So once a pass settled the library, chunks that only hold barcodes skip theirs, and
/// a single pass after the last chunk merges what others changed meanwhile.
#[derive(Default)]
pub(crate) struct ScanDedup {
    settled: bool,
    skipped: bool,
}

impl ScanDedup {
    /// Whether a chunk runs a pass, once providers `refreshed` its releases or not.
    pub(crate) fn due(&mut self, refreshed: bool, holds_barcode: bool) -> bool {
        let due = refreshed || (holds_barcode && !self.settled);
        self.skipped |= holds_barcode && !due;
        due
    }

    pub(crate) fn ran(&mut self, pass: DedupPass) {
        *self = Self {
            settled: pass.settled,
            skipped: false,
        };
    }

    /// Whether a pass is left to run after the last chunk.
    pub(crate) fn owed(&self) -> bool {
        self.skipped
    }
}

/// Merges the releases of the library that shared IDs say are one: a value of an ID type a
/// provider declares unique to a release, or the same barcode. Different values of any such type,
/// in scope or not, keep releases apart, and so does a dismissal. Releases pair as [`pair_linked`]
/// tells, and each pair's tracks combine as [`folding::plan`] tells, which declines a pair whose
/// tracks contradict the link, as it does a pair only a barcode links whose tracklists differ. A
/// barcode belongs to no provider, so it links in any run. The merges made are added to
/// `merges`, for the caller to record once they are committed.
pub(super) fn deduplicate_releases_by_external_id(
    db: &mut impl DbAccessMut,
    library_db_id: DbId,
    declared: &DeclaredIds,
    unique_track_id_pairs: &HashSet<(String, String)>,
    provider_scope: Option<&HashSet<String>>,
    merges: &mut Vec<Merge>,
) -> anyhow::Result<u32> {
    let links = release_links(db, library_db_id, declared, provider_scope)?;
    let components = links.values().flat_map(|linked| {
        linked
            .linked_components()
            .into_iter()
            .map(move |component| (linked, component))
    });

    let mut merged_count = 0;
    let mut playlists = BTreeSet::new();
    for (linked, component) in components {
        pair_linked(
            db,
            &component,
            linked,
            select_release_merge_winner,
            |db, group, loser, barcode_only| {
                let winner = group[0];
                if lyra_db::dismissals::dismissed(db, &[winner, loser])? {
                    return Ok(Pairing::Apart);
                }
                let winner_tracks = Tracklist::read(db, winner, unique_track_id_pairs)?;
                let loser_tracks = Tracklist::read(db, loser, unique_track_id_pairs)?;
                match folding::plan(
                    &winner_tracks,
                    &loser_tracks,
                    Mode::Automatic { barcode_only },
                ) {
                    Ok(plan) => {
                        tracing::info!(
                            library_db_id = library_db_id.0,
                            winner = winner.0,
                            loser = loser.0,
                            unique_ids = ?component.keys,
                            folded_tracks = plan.folds.len(),
                            "merging releases by shared ids"
                        );
                        merges.extend(folding::apply_plan(
                            db,
                            winner,
                            loser,
                            &plan,
                            &mut playlists,
                        )?);
                        merged_count += 1;
                        Ok(Pairing::Merged)
                    }
                    Err(reason) => {
                        tracing::debug!(
                            library_db_id = library_db_id.0,
                            winner = winner.0,
                            loser = loser.0,
                            unique_ids = ?component.keys,
                            reason = reason.as_str(),
                            "not merging releases whose tracks contradict their shared ids"
                        );
                        Ok(Pairing::Apart)
                    }
                }
            },
        )?;
    }

    lyra_db::covers::display::sync_playlist_covers(db, &playlists)?;
    Ok(merged_count)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;
    use crate::services::{
        STATE,
        libraries::sync::sync_library,
    };
    use lyra_db::{
        Entry,
        Library,
        entries::EntryKind,
    };

    fn merge_release_into(
        db: &mut impl DbAccessMut,
        winner: DbId,
        loser: DbId,
    ) -> anyhow::Result<()> {
        folding::merge_release_into(db, winner, loser, &mut BTreeSet::new())?;
        lyra_db::orphans::testing::assert_artists_tracked(db)
    }

    fn tagged_file(path: &Path, album: &str, track: u32) -> anyhow::Result<()> {
        use lofty::{
            config::WriteOptions,
            prelude::*,
        };

        std::fs::create_dir_all(path.parent().expect("parent"))?;
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/assets/metadata/integration_track.flac");
        std::fs::copy(fixture, path)?;
        let mut tagged = lofty::read_from_path(path)?;
        let tag = tagged
            .primary_tag_mut()
            .ok_or_else(|| anyhow::anyhow!("fixture has no primary tag"))?;
        tag.set_album(album.to_string());
        tag.set_track(track);
        tag.save_to_path(path, WriteOptions::default())?;
        Ok(())
    }

    async fn synced_library(name: &str, path: &Path) -> anyhow::Result<Library> {
        let library = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                Ok(lyra_db::libraries::create_system(
                    db,
                    lyra_db::libraries::LibraryInsert {
                        id: lyra_db::nanoid(),
                        name: name.to_string(),
                        path: path.to_path_buf(),
                        path_key: lyra_db::libraries::path_key_for(path),
                        language: None,
                        country: None,
                        follow_links: false,
                    },
                )?)
            })
            .await?;
        sync(&library).await?;
        Ok(library)
    }

    async fn sync(library: &Library) -> anyhow::Result<()> {
        sync_library(&STATE.db.get(), library).await
    }

    /// The library's stored file at `path`.
    async fn file_of(library: &Library, path: &Path) -> anyhow::Result<Entry> {
        STATE
            .db
            .read(|db| lyra_db::entries::load_existing(db, library.db_id.expect("library")))?
            .into_iter()
            .find(|entry| entry.full_path == path)
            .ok_or_else(|| anyhow::anyhow!("{} has no entry", path.display()))
    }

    async fn track_of(entry: &Entry) -> anyhow::Result<DbId> {
        let tracks = STATE
            .db
            .read(|db| lyra_db::tracks::get_by_entry(db, entry.db_id.expect("entry")))?;
        anyhow::ensure!(tracks.len() == 1, "{} tracks", tracks.len());
        Ok(tracks[0].db_id.clone().expect("track").into())
    }

    /// Merges the release of `loser`'s track into that of `winner`'s, as a provider's id does.
    async fn merge_releases_of(winner: &Entry, loser: &Entry) -> anyhow::Result<DbId> {
        let (winner, loser) = (track_of(winner).await?, track_of(loser).await?);
        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let release_of = |db: &lyra_db::DbWrite<'_, '_>, track| -> anyhow::Result<DbId> {
                    Ok(lyra_db::releases::get_by_track(db, track)?[0]
                        .db_id
                        .clone()
                        .expect("release")
                        .into())
                };
                let (winner, loser) = (release_of(db, winner)?, release_of(db, loser)?);
                merge_release_into(db, winner, loser)?;
                Ok(winner)
            })
            .await
    }

    /// Two libraries with roots apart, each with a file of a release merged between them.
    async fn libraries_sharing_a_release(
        root: &Path,
    ) -> anyhow::Result<(Library, Entry, Library, Entry)> {
        let (a, b) = (root.join("a"), root.join("b"));
        tagged_file(&a.join("Album/01.flac"), "Album", 1)?;
        tagged_file(&b.join("Album/02.flac"), "Album", 2)?;
        tagged_file(&b.join("Kept/03.flac"), "Kept", 3)?;
        let library_a = synced_library("A", &a).await?;
        let library_b = synced_library("B", &b).await?;
        let file_a = file_of(&library_a, &a.join("Album/01.flac")).await?;
        let file_b = file_of(&library_b, &b.join("Album/02.flac")).await?;
        merge_releases_of(&file_a, &file_b).await?;
        Ok((library_a, file_a, library_b, file_b))
    }

    async fn is_missing(library: &Library, file: &Entry) -> anyhow::Result<bool> {
        Ok(file_of(library, &file.full_path).await?.is_missing())
    }

    async fn age_missing_entries() -> anyhow::Result<()> {
        let three_days_ago = lyra_db::users::now_ms().unsigned_abs() - 3 * 86_400_000;
        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let missing = lyra_db::entries::missing_ids(db)?;
                db.exec_mut(
                    agdb::QueryBuilder::insert()
                        .values_uniform([("missing_at_ms", three_days_ago).into()])
                        .ids(&missing)
                        .query(),
                )?;
                Ok(())
            })
            .await
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_merged_release_leaves_each_library_its_own_files() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;
        let root = tempfile::tempdir()?;
        let (a, file_a, b, file_b) = libraries_sharing_a_release(root.path()).await?;

        for library in [&a, &b, &a] {
            sync(library).await?;
            assert!(!is_missing(&a, &file_a).await?, "A's file went missing");
            assert!(!is_missing(&b, &file_b).await?, "B's file went missing");
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_librarys_purge_leaves_the_present_files_of_a_shared_release() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;
        let root = tempfile::tempdir()?;
        let (mut a, _, b, file_b) = libraries_sharing_a_release(root.path()).await?;
        let track_b = track_of(&file_b).await?;
        a.purge_missing_after_days = Some(1);

        sync(&a).await?;
        age_missing_entries().await?;
        sync(&a).await?;

        assert!(!is_missing(&b, &file_b).await?);
        assert_eq!(track_of(&file_b).await?, track_b);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn only_their_own_library_purges_files_gone_from_a_shared_release() -> anyhow::Result<()>
    {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;
        let root = tempfile::tempdir()?;
        let (mut a, _, mut b, file_b) = libraries_sharing_a_release(root.path()).await?;
        std::fs::remove_file(&file_b.full_path)?;
        sync(&b).await?;
        assert!(is_missing(&b, &file_b).await?);
        age_missing_entries().await?;
        a.purge_missing_after_days = Some(1);

        sync(&a).await?;
        assert!(
            is_missing(&b, &file_b).await?,
            "A's sync purged B's missing file"
        );

        b.purge_missing_after_days = Some(1);
        sync(&b).await?;
        assert!(file_of(&b, &file_b.full_path).await.is_err());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_chosen_purge_refuses_the_tracks_of_another_library() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;
        let root = tempfile::tempdir()?;
        let (a, _, b, file_b) = libraries_sharing_a_release(root.path()).await?;
        let track_b = track_of(&file_b).await?;
        std::fs::remove_file(&file_b.full_path)?;
        sync(&b).await?;

        let scope = lyra_db::entries::PurgeScope::Tracks(vec![track_b]);
        STATE.db.read(|db| {
            assert!(matches!(
                lyra_db::entries::purge_plan(db, &a, &scope),
                Err(lyra_db::entries::PurgePlanError::NotUnavailable(_))
            ));
            let plan = lyra_db::entries::purge_plan(db, &b, &scope)?;
            assert_eq!(plan.entries, vec![file_b.db_id.expect("entry")]);
            Ok(())
        })
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_chosen_purge_refuses_a_track_another_library_also_holds() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;
        let root = tempfile::tempdir()?;
        let (a, file_a, _, file_b) = libraries_sharing_a_release(root.path()).await?;
        let track_a = track_of(&file_a).await?;
        let (entry_a, entry_b) = (file_a.db_id.expect("entry"), file_b.db_id.expect("entry"));

        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::track_sources::upsert(
                    db,
                    track_a,
                    entry_b,
                    lyra_db::track_sources::TrackSourceUpsert {
                        source_kind: "embedded_tags".into(),
                        source_key: "held-by-b".into(),
                        is_primary: false,
                        start_ms: None,
                        end_ms: None,
                        format: Default::default(),
                        gain: Default::default(),
                    },
                    None,
                )?;
                lyra_db::entries::set_missing(db, &[entry_a, entry_b], 1)?;
                Ok(())
            })
            .await?;

        STATE.db.read(|db| {
            assert!(matches!(
                lyra_db::entries::purge_plan(
                    db,
                    &a,
                    &lyra_db::entries::PurgeScope::Tracks(vec![track_a]),
                ),
                Err(lyra_db::entries::PurgePlanError::NotUnavailable(_))
            ));
        });
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_nested_library_keeps_its_files_and_the_release_merged_with_its_parent()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;
        let root = tempfile::tempdir()?;
        let first = root.path().join("Artist/Album/01.flac");
        let second = root.path().join("Artist/Album/02.flac");
        tagged_file(&first, "Album", 1)?;
        let outer = synced_library("Outer", root.path()).await?;
        // Libraries overlapping one another are refused now, but databases may still hold them.
        let inner = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let inner = lyra_db::test_db::insert_library(
                    db,
                    "Inner",
                    &root.path().join("Artist").to_string_lossy(),
                )?;
                Ok(lyra_db::libraries::get_by_id(db, inner)?.expect("inner library"))
            })
            .await?;
        sync(&inner).await?;
        let release = merge_releases_of(
            &file_of(&outer, &first).await?,
            &file_of(&inner, &first).await?,
        )
        .await?;

        tagged_file(&second, "Album", 2)?;
        let state = || {
            STATE.db.read(|db| {
                let releases = lyra_db::releases::get_direct(db, inner.db_id.expect("library"))?;
                assert_eq!(releases.len(), 1, "the merge came undone");
                assert_eq!(DbId::from(releases[0].db_id.clone().expect("id")), release);
                let mut tracks = Vec::new();
                let entries = lyra_db::entries::load_existing(db, inner.db_id.expect("library"))?;
                for entry in entries.iter().filter(|entry| entry.kind == EntryKind::File) {
                    assert!(!entry.is_missing());
                    let held = lyra_db::tracks::get_by_entry(db, entry.db_id.expect("entry"))?;
                    assert_eq!(held.len(), 1, "{} tracks", held.len());
                    let track = held[0].db_id.clone().expect("track").into();
                    assert!(lyra_db::track_sources::track_available(db, track)?);
                    tracks.push(track);
                }
                let outer_entries =
                    lyra_db::entries::load_existing(db, outer.db_id.expect("library"))?;
                assert!(
                    outer_entries
                        .iter()
                        .filter(|entry| entry.full_path.starts_with(root.path().join("Artist")))
                        .all(Entry::is_missing),
                    "the outer library leaves the inner one's files to it"
                );
                tracks.sort_unstable();
                anyhow::Ok(tracks)
            })
        };

        sync(&inner).await?;
        sync(&outer).await?;
        let settled = state()?;
        assert_eq!(
            settled.len(),
            2,
            "a track for each of the inner library's files"
        );

        sync(&inner).await?;
        sync(&outer).await?;
        assert_eq!(state()?, settled, "a second sync changed nothing");
        Ok(())
    }
}
