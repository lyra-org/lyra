// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! The `.lrc` files beside a library's audio files, which a sync reads apart from the audio: a
//! file is read again only once the size or modification time the scan saw differs from what its
//! audio file's entry recorded, so an unchanged library reads none of them.

use std::{
    collections::HashSet,
    io::Read,
    path::{
        Path,
        PathBuf,
    },
    sync::Arc,
};

use agdb::DbId;
use lyra_db::{
    DbAccess,
    DbAsync,
    entries::{
        EntryKind,
        FileStamp,
        is_protected,
    },
};

use super::{
    super::{
        MediaRoots,
        orchestrator::SyncRunProgress,
    },
    ScanObservation,
};
use crate::services::{
    file_work,
    metadata::{
        classify_entry_file_kind,
        lyrics::{
            LYRICS_UPLOAD_MAX_BYTES,
            local::apply_sidecar,
        },
    },
};

/// How many audio files' `.lrc` files one write applies.
const WRITE_BATCH: usize = 256;

/// Applies the `.lrc` files beside the library's available audio files to the sources playing
/// them: those that appeared, changed or went since a sync last read them, and those beside the
/// files in `reread`, whose sources this sync may have made anew. One under a path the scan
/// couldn't read is left as it is, as not seeing it there says nothing, and so are those of held
/// files, whose rows stay as their sources do.
pub(super) async fn sync_lyrics_files(
    db: &DbAsync,
    library_db_id: DbId,
    observation: &ScanObservation,
    reread: &HashSet<DbId>,
    progress: &SyncRunProgress,
) -> anyhow::Result<()> {
    let (entries, roots) = {
        let db_read = db.read().await;
        (
            lyra_db::entries::load_existing(&*db_read, library_db_id)?,
            Arc::new(MediaRoots::for_principal(&*db_read, None)?),
        )
    };
    let mut changed = Vec::new();
    for entry in entries {
        let Some(entry_id) = entry.db_id else {
            continue;
        };
        if entry.kind != EntryKind::File
            || entry.is_unavailable()
            || classify_entry_file_kind(&entry).as_deref() != Some("audio")
            || !observation.observed_paths.contains(&entry.full_path)
        {
            continue;
        }
        let path = sidecar_path(&entry.full_path);
        if is_protected(&path, &observation.protected_paths) {
            continue;
        }
        let seen = observation.lrc_files.get(&path).copied();
        if seen != entry.lrc_stamp() || reread.contains(&entry_id) {
            changed.push((entry_id, path, seen));
        }
    }
    if changed.is_empty() {
        return Ok(());
    }

    progress.check_cancelled()?;
    let reads = file_work::map(
        changed,
        move |(entry_id, path, seen): (DbId, PathBuf, Option<FileStamp>)| {
            let read = match seen {
                Some(_) => read_sidecar(&path, &roots),
                None => SidecarRead::Absent,
            };
            (entry_id, read, seen)
        },
    )
    .await?;
    for batch in reads.chunks(WRITE_BATCH) {
        progress.check_cancelled()?;
        let mut db_write = db.write().await;
        progress.check_cancelled()?;
        db_write.transaction_mut(|t| -> anyhow::Result<()> {
            for (entry_id, read, seen) in batch {
                apply_to_entry(t, *entry_id, read, *seen)?;
            }
            Ok(())
        })?;
    }
    Ok(())
}

/// The `.lrc` file beside an audio file: its path with the extension replaced, compared byte for
/// byte, so `Song.LRC` is not `Song.flac`'s.
fn sidecar_path(audio: &Path) -> PathBuf {
    audio.with_extension("lrc")
}

/// What reading a `.lrc` file found.
#[derive(Clone, Debug, PartialEq)]
enum SidecarRead {
    /// No file there, or not a regular one.
    Absent,
    Text(String),
    /// A file too large, or not text, to read.
    Rejected,
    /// A file that couldn't be read for now.
    Failed,
}

/// Reads the `.lrc` file at `path`. A link is no file, and neither is a file `roots` don't admit,
/// so the file read is a library's own.
fn read_sidecar(path: &Path, roots: &MediaRoots) -> SidecarRead {
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return SidecarRead::Absent,
        Err(err) => {
            tracing::warn!(path = %path.display(), error = %err, "lyrics file could not be read");
            return SidecarRead::Failed;
        }
    };
    if !metadata.is_file() {
        return SidecarRead::Absent;
    }
    let Some(target) = roots.admits_file(path) else {
        return SidecarRead::Absent;
    };
    let mut bytes = Vec::new();
    let read = std::fs::File::open(target).and_then(|file| {
        file.take(LYRICS_UPLOAD_MAX_BYTES as u64 + 1)
            .read_to_end(&mut bytes)
    });
    match read {
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return SidecarRead::Absent,
        Err(err) => {
            tracing::warn!(path = %path.display(), error = %err, "lyrics file could not be read");
            return SidecarRead::Failed;
        }
    }
    if bytes.len() > LYRICS_UPLOAD_MAX_BYTES {
        tracing::warn!(
            path = %path.display(),
            max_bytes = LYRICS_UPLOAD_MAX_BYTES,
            "skipping a lyrics file over the size limit"
        );
        return SidecarRead::Rejected;
    }
    match decode_text(&bytes) {
        Some(text) => SidecarRead::Text(text),
        None => {
            tracing::warn!(
                path = %path.display(),
                "skipping a lyrics file that is neither UTF-8 nor UTF-16"
            );
            SidecarRead::Rejected
        }
    }
}

/// UTF-8, with or without a byte order mark, or UTF-16 with one.
fn decode_text(bytes: &[u8]) -> Option<String> {
    let utf16 = |rest: &[u8], unit: fn([u8; 2]) -> u16| {
        let units = rest
            .chunks(2)
            .map(|pair| match pair {
                [a, b] => Some(unit([*a, *b])),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()?;
        String::from_utf16(&units).ok()
    };
    match bytes {
        [0xFF, 0xFE, rest @ ..] => utf16(rest, u16::from_le_bytes),
        [0xFE, 0xFF, rest @ ..] => utf16(rest, u16::from_be_bytes),
        [0xEF, 0xBB, 0xBF, rest @ ..] => String::from_utf8(rest.to_vec()).ok(),
        _ => String::from_utf8(bytes.to_vec()).ok(),
    }
}

/// Applies the sidecar `read` beside the audio file `entry_id` to the sources playing it, inside
/// the caller's transaction, and records `stamp`, the file the read saw. Audio holding several cue
/// tracks takes no sidecar rows. A rejected file leaves the rows as they are; a file that couldn't
/// be read leaves them too, and clears the stamp, so the next sync reads it again.
fn apply_to_entry(
    db: &mut impl DbAccess,
    entry_id: DbId,
    read: &SidecarRead,
    stamp: Option<FileStamp>,
) -> anyhow::Result<()> {
    use lyra_db::graph::{
        inbound_neighbor_ids,
        neighbor_ids,
    };

    let text = match read {
        SidecarRead::Absent => None,
        SidecarRead::Text(text) => Some(text.as_str()),
        SidecarRead::Rejected => return lyra_db::entries::set_lrc_stamp(db, entry_id, stamp),
        SidecarRead::Failed => return lyra_db::entries::set_lrc_stamp(db, entry_id, None),
    };
    let sources = inbound_neighbor_ids(db, entry_id, "TrackSource")?;
    let mut cue_sources = 0;
    for &source in &sources {
        if !neighbor_ids(db, source, "CueTrack")?.is_empty() {
            cue_sources += 1;
        }
    }
    let text = text.filter(|_| cue_sources <= 1);
    for source in sources {
        let duration_ms = inbound_neighbor_ids(db, source, "Track")?
            .into_iter()
            .next()
            .map(|track| lyra_db::tracks::get_by_id(db, track))
            .transpose()?
            .flatten()
            .and_then(|track| track.duration_ms);
        apply_sidecar(db, source, text, duration_ms)?;
    }
    lyra_db::entries::set_lrc_stamp(db, entry_id, stamp)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use lofty::{
        config::WriteOptions,
        prelude::*,
        tag::ItemKey,
    };
    use lyra_db::{
        Library,
        Lyrics,
        lyrics::LocalOrigin,
    };

    use super::*;
    use crate::services::{
        STATE,
        libraries::configured::prepare_capture_library,
        testing::{
            id3v2_wav,
            init_default_test_state,
            runtime_test_lock,
            sylt,
            uslt,
        },
    };

    const CUE_SHEET: &str = r#"PERFORMER "Cue Artist"
TITLE "Cue Album"
FILE "album.flac" WAVE
  TRACK 01 AUDIO
    TITLE "Cue Track 1"
    INDEX 01 00:00:00
  TRACK 02 AUDIO
    TITLE "Cue Track 2"
    INDEX 01 00:01:00
"#;

    const SINGLE_TRACK_CUE: &str = r#"PERFORMER "Cue Artist"
TITLE "Cue Album"
FILE "album.flac" WAVE
  TRACK 01 AUDIO
    TITLE "Cue Track 1"
    INDEX 01 00:00:00
"#;

    fn fixture(name: &str) -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/assets/metadata")
            .join(name)
    }

    /// Copies the FLAC fixture to `path`, with `lyrics` as its `LYRICS` comment, or none.
    fn tagged_flac(path: &Path, lyrics: Option<&str>) -> anyhow::Result<()> {
        std::fs::create_dir_all(path.parent().expect("parent"))?;
        std::fs::copy(fixture("integration_track.flac"), path)?;
        set_lyrics_tag(path, lyrics)
    }

    fn set_lyrics_tag(path: &Path, lyrics: Option<&str>) -> anyhow::Result<()> {
        let mut file = lofty::read_from_path(path)?;
        let tag = file.primary_tag_mut().expect("fixture has a tag");
        tag.remove_key(ItemKey::Lyrics);
        if let Some(lyrics) = lyrics {
            tag.insert_text(ItemKey::Lyrics, lyrics.to_string());
        }
        tag.save_to_path(path, WriteOptions::default())?;
        Ok(())
    }

    /// Moves `path`'s mtime forward, so the scan sees a change within one second.
    fn touch(path: &Path, secs: u64) -> anyhow::Result<()> {
        let modified = std::fs::metadata(path)?.modified()?;
        std::fs::File::options()
            .write(true)
            .open(path)?
            .set_modified(modified + Duration::from_secs(secs))?;
        Ok(())
    }

    async fn sync(library: &Library) -> anyhow::Result<()> {
        super::super::sync_library(&STATE.db.get(), library).await
    }

    async fn entry(library: &Library, path: &Path) -> anyhow::Result<lyra_db::Entry> {
        let db = STATE.db.read().await;
        lyra_db::entries::load_existing(&*db, library.db_id.expect("library"))?
            .into_iter()
            .find(|entry| entry.full_path == path)
            .ok_or_else(|| anyhow::anyhow!("no entry for {}", path.display()))
    }

    /// The local rows of the sources playing `path`, by source.
    async fn local_rows(library: &Library, path: &Path) -> anyhow::Result<Vec<Vec<Lyrics>>> {
        let entry_id = entry(library, path).await?.db_id.expect("entry");
        let db = STATE.db.read().await;
        let mut sources = lyra_db::graph::inbound_neighbor_ids(&*db, entry_id, "TrackSource")?;
        sources.sort();
        sources
            .into_iter()
            .map(|source| {
                let mut rows = lyra_db::lyrics::local_for_source(&*db, source)?;
                rows.sort_by(|a, b| (a.origin, &a.language).cmp(&(b.origin, &b.language)));
                Ok(rows)
            })
            .collect()
    }

    fn of_origin(rows: &[Lyrics], origin: LocalOrigin) -> Vec<&Lyrics> {
        rows.iter()
            .filter(|row| row.origin == Some(origin))
            .collect()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_sidecar_beside_unchanged_audio_is_followed() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let root = tempfile::tempdir()?;
        let audio = root.path().join("Album/track.flac");
        tagged_flac(&audio, None)?;
        let library = prepare_capture_library(root.path().to_path_buf()).await?;
        let synced_at = entry(&library, &audio).await?.synced_at_ms;
        assert!(synced_at.is_some());
        assert!(local_rows(&library, &audio).await?[0].is_empty());

        let lrc = root.path().join("Album/track.lrc");
        std::fs::write(&lrc, "[00:01.00]One\n[00:02.50]Two")?;
        sync(&library).await?;

        let rows = local_rows(&library, &audio).await?.remove(0);
        assert_eq!(rows.len(), 1);
        let added = rows[0].clone();
        assert_eq!(added.origin, Some(LocalOrigin::Sidecar));
        assert_eq!((added.language.as_str(), added.line_count), ("und", 2));
        let stored = entry(&library, &audio).await?;
        assert_eq!(stored.synced_at_ms, synced_at, "the audio isn't read again");
        assert!(stored.lrc_stamp().is_some());

        sync(&library).await?;
        assert_eq!(local_rows(&library, &audio).await?[0][0].id, added.id);

        std::fs::write(&lrc, "[00:01.00]One\n[00:02.50]Two\n[00:04.00]Three")?;
        touch(&lrc, 5)?;
        sync(&library).await?;
        let changed = local_rows(&library, &audio).await?.remove(0);
        assert_eq!(changed.len(), 1);
        assert_eq!(changed[0].id, added.id, "a changed file keeps its row");
        assert_eq!(changed[0].line_count, 3);

        std::fs::write(&lrc, "x".repeat(70 * 1024))?;
        touch(&lrc, 10)?;
        sync(&library).await?;
        let kept = local_rows(&library, &audio).await?.remove(0);
        assert_eq!(kept.len(), 1, "a rejected file keeps the row");
        assert_eq!(kept[0].content_hash, changed[0].content_hash);

        std::fs::remove_file(&lrc)?;
        sync(&library).await?;
        assert!(local_rows(&library, &audio).await?[0].is_empty());
        let stored = entry(&library, &audio).await?;
        assert_eq!(stored.lrc_stamp(), None);
        assert_eq!(stored.synced_at_ms, synced_at, "the audio isn't read again");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_file_that_no_longer_reads_keeps_its_local_lyrics() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let root = tempfile::tempdir()?;
        let audio = root.path().join("Album/track.flac");
        tagged_flac(&audio, Some("Embedded words"))?;
        let library = prepare_capture_library(root.path().to_path_buf()).await?;
        let before = local_rows(&library, &audio).await?;
        assert_eq!(before[0].len(), 1);

        std::fs::write(&audio, b"not audio any more")?;
        touch(&audio, 5)?;
        sync(&library).await?;

        assert!(
            entry(&library, &audio).await?.is_rejected(),
            "the file is held"
        );
        let after = local_rows(&library, &audio).await?;
        assert_eq!(after[0][0].id, before[0][0].id);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_held_files_sidecar_rows_stay() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let root = tempfile::tempdir()?;
        let audio = root.path().join("Album/track.flac");
        tagged_flac(&audio, None)?;
        let lrc = root.path().join("Album/track.lrc");
        std::fs::write(&lrc, "Sidecar words")?;
        let library = prepare_capture_library(root.path().to_path_buf()).await?;
        let before = local_rows(&library, &audio).await?.remove(0);
        assert_eq!(before.len(), 1);

        std::fs::write(&audio, b"not audio any more")?;
        touch(&audio, 5)?;
        std::fs::remove_file(&lrc)?;
        sync(&library).await?;

        assert!(
            entry(&library, &audio).await?.is_rejected(),
            "the file is held"
        );
        let after = local_rows(&library, &audio).await?.remove(0);
        assert_eq!(after.len(), 1, "its sidecar row stays with its source");
        assert_eq!(after[0].id, before[0].id);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_sidecar_that_could_not_be_read_is_read_again() -> anyhow::Result<()> {
        use std::os::unix::fs::PermissionsExt;

        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let root = tempfile::tempdir()?;
        let audio = root.path().join("Album/track.flac");
        tagged_flac(&audio, None)?;
        let lrc = root.path().join("Album/track.lrc");
        std::fs::write(&lrc, "Old words")?;
        let library = prepare_capture_library(root.path().to_path_buf()).await?;

        std::fs::write(&lrc, "New, longer words")?;
        std::fs::set_permissions(&lrc, std::fs::Permissions::from_mode(0o000))?;
        if std::fs::read(&lrc).is_ok() {
            // Permissions don't bind this user, so no read can fail here.
            return Ok(());
        }
        sync(&library).await?;
        let rows = local_rows(&library, &audio).await?.remove(0);
        assert_eq!(
            rows[0].plain_text, "Old words",
            "a failed read keeps the row"
        );
        assert_eq!(entry(&library, &audio).await?.lrc_stamp(), None);

        std::fs::set_permissions(&lrc, std::fs::Permissions::from_mode(0o644))?;
        sync(&library).await?;
        let rows = local_rows(&library, &audio).await?.remove(0);
        assert_eq!(
            rows[0].plain_text, "New, longer words",
            "read again, unchanged since"
        );
        assert!(entry(&library, &audio).await?.lrc_stamp().is_some());
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_one_track_cue_files_stripped_tags_take_their_lyrics() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let root = tempfile::tempdir()?;
        let album = root.path().join("Album");
        let audio = album.join("album.flac");
        tagged_flac(&audio, Some("Embedded words"))?;
        std::fs::write(album.join("album.cue"), SINGLE_TRACK_CUE)?;
        let library = prepare_capture_library(root.path().to_path_buf()).await?;
        assert_eq!(local_rows(&library, &audio).await?[0].len(), 1);

        for tag in lofty::read_from_path(&audio)?.tags() {
            tag.tag_type()
                .remove_from_path(&audio, WriteOptions::default())?;
        }
        touch(&audio, 5)?;
        sync(&library).await?;

        let rows = local_rows(&library, &audio).await?;
        assert_eq!(rows.len(), 1, "the cue track stays");
        assert!(rows[0].is_empty(), "{:?}", rows[0]);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn audio_files_of_one_name_share_its_sidecar() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let root = tempfile::tempdir()?;
        let album = root.path().join("Album");
        tagged_flac(&album.join("song.flac"), None)?;
        id3v2_wav(
            &album.join("song.wav"),
            ("Other", "Artist", "Album"),
            Vec::new(),
        )?;
        std::fs::write(album.join("song.lrc"), "Plain words")?;
        std::fs::write(album.join("Song.flac.lrc"), "Not this one")?;
        let library = prepare_capture_library(root.path().to_path_buf()).await?;

        for name in ["song.flac", "song.wav"] {
            let rows = local_rows(&library, &album.join(name)).await?;
            assert_eq!(rows.len(), 1, "{name} has a source");
            assert_eq!(rows[0].len(), 1, "{name}");
            assert_eq!(rows[0][0].plain_text, "Plain words", "{name}");
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn embedded_lyrics_follow_the_tags() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let root = tempfile::tempdir()?;
        let audio = root.path().join("Album/track.flac");
        tagged_flac(&audio, Some("[00:01.00]One\n[00:02.00]Two\tTabbed"))?;
        std::fs::write(root.path().join("Album/track.lrc"), "Sidecar words")?;
        let library = prepare_capture_library(root.path().to_path_buf()).await?;

        let rows = local_rows(&library, &audio).await?.remove(0);
        let embedded = of_origin(&rows, LocalOrigin::Embedded);
        assert_eq!(embedded.len(), 1);
        assert_eq!(
            embedded[0].plain_text, "One\nTwo Tabbed",
            "repaired, not refused"
        );
        assert_eq!(embedded[0].synced_line_count, 2);
        assert_eq!(of_origin(&rows, LocalOrigin::Sidecar).len(), 1);

        set_lyrics_tag(&audio, None)?;
        touch(&audio, 5)?;
        sync(&library).await?;

        let rows = local_rows(&library, &audio).await?.remove(0);
        assert!(
            of_origin(&rows, LocalOrigin::Embedded).is_empty(),
            "the tag went"
        );
        assert_eq!(of_origin(&rows, LocalOrigin::Sidecar).len(), 1);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn each_id3v2_lyrics_language_is_a_row() -> anyhow::Result<()> {
        use lofty::id3::v2::TimestampFormat;

        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let root = tempfile::tempdir()?;
        let audio = root.path().join("Album/song.wav");
        id3v2_wav(
            &audio,
            ("Song", "Artist", "Album"),
            vec![
                uslt(b"eng", "English words"),
                uslt(b"jpn", "Plain Japanese"),
                sylt(
                    b"jpn",
                    TimestampFormat::MS,
                    &[(1_000, "一"), (2_000, "二"), (60_000, "past the end")],
                )?,
            ],
        )?;
        let library = prepare_capture_library(root.path().to_path_buf()).await?;

        let rows = local_rows(&library, &audio).await?.remove(0);
        let languages = rows
            .iter()
            .map(|row| (row.language.as_str(), row.line_count, row.max_synced_ts_ms))
            .collect::<Vec<_>>();
        assert_eq!(
            languages,
            [("eng", 0, 0), ("jpn", 3, 10_000)],
            "the synced Japanese frame, clamped to the duration"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn audio_holding_several_cue_tracks_takes_no_local_lyrics() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let root = tempfile::tempdir()?;
        let album = root.path().join("Album");
        let audio = album.join("album.flac");
        tagged_flac(&audio, Some("Embedded words"))?;
        std::fs::write(album.join("album.cue"), CUE_SHEET)?;
        std::fs::write(album.join("album.lrc"), "Sidecar words")?;
        let library = prepare_capture_library(root.path().to_path_buf()).await?;

        let rows = local_rows(&library, &audio).await?;
        assert_eq!(rows.len(), 2, "two cue tracks");
        assert!(rows.iter().all(Vec::is_empty), "{rows:?}");
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_one_track_cue_sheet_takes_its_files_lyrics() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let root = tempfile::tempdir()?;
        let album = root.path().join("Album");
        let audio = album.join("album.flac");
        tagged_flac(&audio, Some("Embedded words"))?;
        std::fs::write(album.join("album.cue"), SINGLE_TRACK_CUE)?;
        std::fs::write(album.join("album.lrc"), "Sidecar words")?;
        let library = prepare_capture_library(root.path().to_path_buf()).await?;

        let rows = local_rows(&library, &audio).await?;
        assert_eq!(rows.len(), 1, "one cue track");
        let texts = rows[0]
            .iter()
            .map(|row| (row.origin, row.plain_text.as_str()))
            .collect::<Vec<_>>();
        assert_eq!(
            texts,
            [
                (Some(LocalOrigin::Embedded), "Embedded words"),
                (Some(LocalOrigin::Sidecar), "Sidecar words")
            ]
        );
        Ok(())
    }

    #[test]
    fn sidecars_decode_utf8_and_utf16_and_reject_others() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let roots = MediaRoots::around([dir.path().to_path_buf()]);
        let read_sidecar = |path: &Path| super::read_sidecar(path, &roots);
        let path = dir.path().join("song.lrc");
        assert_eq!(read_sidecar(&path), SidecarRead::Absent);

        std::fs::write(&path, b"\xEF\xBB\xBF[00:01.00]One")?;
        assert_eq!(
            read_sidecar(&path),
            SidecarRead::Text("[00:01.00]One".to_string())
        );

        let mut utf16 = vec![0xFF, 0xFE];
        utf16.extend("Ünï".encode_utf16().flat_map(u16::to_le_bytes));
        std::fs::write(&path, utf16)?;
        assert_eq!(read_sidecar(&path), SidecarRead::Text("Ünï".to_string()));

        std::fs::write(&path, b"\xFF\x00\xC3")?;
        assert_eq!(read_sidecar(&path), SidecarRead::Rejected);

        std::fs::write(&path, vec![b'a'; LYRICS_UPLOAD_MAX_BYTES + 1])?;
        assert_eq!(read_sidecar(&path), SidecarRead::Rejected);

        std::fs::remove_file(&path)?;
        std::fs::create_dir(&path)?;
        assert_eq!(read_sidecar(&path), SidecarRead::Absent, "not a file");

        let outside = tempfile::tempdir()?;
        let elsewhere = outside.path().join("other.lrc");
        std::fs::write(&elsewhere, "Words")?;
        let link = dir.path().join("linked.lrc");
        std::os::unix::fs::symlink(&elsewhere, &link)?;
        assert_eq!(read_sidecar(&link), SidecarRead::Absent, "a link");
        assert_eq!(
            read_sidecar(&elsewhere),
            SidecarRead::Absent,
            "outside the roots"
        );
        Ok(())
    }

    #[test]
    fn a_sidecar_is_named_after_its_audio_file() {
        assert_eq!(
            sidecar_path(Path::new("/music/Song.flac")),
            Path::new("/music/Song.lrc")
        );
        assert_eq!(
            sidecar_path(Path::new("/music/a.b.mp3")),
            Path::new("/music/a.b.lrc")
        );
    }
}
