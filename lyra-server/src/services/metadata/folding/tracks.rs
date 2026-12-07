// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Folding one track into another, and the operations on a track's copies: choosing its primary
//! and splitting a copy off.

use std::collections::{
    HashMap,
    HashSet,
};

use agdb::{
    DbAnyTransactionMut,
    DbId,
    QueryBuilder,
};
use anyhow::Context;
use lyra_db::{
    DbAccess,
    MetadataField,
    MetadataLayer,
    graph::{
        RetargetLookup,
        neighbor_ids,
        retarget_inbound,
    },
    metadata::layers::FieldValue,
    track_sources::primary,
};

use crate::services::metadata::{
    layers::{
        LOCAL_SOURCE_ID,
        MANUAL_SOURCE_ID,
    },
    merge_journal::Merge,
    merging::{
        LayerKeys,
        apply_merged_metadata_to_entity_inside_tx,
        apply_through_lock,
    },
};

fn public_id(db: &impl DbAccess, id: DbId) -> anyhow::Result<String> {
    lyra_db::lookup::find_id_by_db_id(db, id)?.with_context(|| format!("entity {} is gone", id.0))
}

/// Moves what users attached to the track `from` onto `to`: favorites, ratings, tags,
/// bookmarks, listens with their totals, playlist entries, queues and playback edges, and the
/// lyrics and covers `to` has no slot of. Where both have one, a user's own on `to` is kept.
pub(crate) fn move_user_data(
    t: &mut DbAnyTransactionMut<'_>,
    from: DbId,
    to: DbId,
) -> anyhow::Result<()> {
    let (from_id, to_id) = (public_id(t, from)?, public_id(t, to)?);
    lyra_db::favorites::retarget(t, from, to, RetargetLookup::Target)?;
    lyra_db::ratings::retarget(t, from, to, RetargetLookup::Target)?;
    lyra_db::tags::retarget(t, from, to, RetargetLookup::Target)?;
    lyra_db::bookmarks::retarget(t, from, to)?;
    lyra_db::listens::retarget(t, from, to)?;
    lyra_db::lyrics::retarget_missing(t, from, to)?;
    for kind in ["Listen", "PlaybackSession"] {
        retarget_inbound(t, kind, from, to)?;
    }
    lyra_db::playlists::retarget_track(t, from, to)?;
    lyra_db::playbacks::retarget_queue_track(t, &from_id, &to_id)?;
    lyra_db::covers::adopt_missing(t, to, from)
}

/// Marks the files `sources` play for the next sync to read again, so the tags of a track's new
/// primary author its scanned metadata.
fn reread_sources(t: &mut DbAnyTransactionMut<'_>, sources: &[DbId]) -> anyhow::Result<()> {
    let mut entries = Vec::new();
    for &source in sources {
        entries.extend(lyra_db::track_sources::depended_entries(t, source)?);
    }
    lyra_db::entries::mark_unsynced(t, &entries)
}

/// Picks `track`'s primary again, unless one is pinned, and marks its file for the next sync to
/// read when the pick changed.
fn repick_primary(t: &mut DbAnyTransactionMut<'_>, track: DbId) -> anyhow::Result<()> {
    primary::repick_and_reread(t, &[track])
}

/// Folds the track `absorbed` into `kept`, as copies of one track. `absorbed`'s sources move to
/// `kept`, with the lyrics read for them, and so does what users attached to it, as
/// [`move_user_data`] tells. External IDs combine, keeping the ones `kept` can't take as aliases;
/// metadata layers combine, `kept`'s manual edits winning. A chain keeps only one of them: `kept`'s
/// place when it has one, else `absorbed`'s. `kept`'s primary is picked again unless pinned, and
/// the scanned metadata follows it; a numbered `kept` keeps its disc and track number all the same,
/// holding the one the metadata would move as a manual value, while an unnumbered one takes the
/// place the metadata gives it. A split that kept the copies apart is undone.
/// `absorbed` is then removed.
pub(crate) fn merge_tracks(
    t: &mut DbAnyTransactionMut<'_>,
    kept: DbId,
    absorbed: DbId,
) -> anyhow::Result<Merge> {
    anyhow::ensure!(kept != absorbed, "a track can't be merged into itself");
    let merge = Merge::of(t, kept, absorbed)?;
    let place = position(t, kept)?;

    let own = neighbor_ids(t, kept, "TrackSource")?;
    let moved = neighbor_ids(t, absorbed, "TrackSource")?;
    lyra_db::track_sources::move_to_track(t, &moved, absorbed, kept)?;
    for &source in &moved {
        for &other in &own {
            lyra_db::dismissals::restore(t, &[source, other])?;
        }
    }
    let primary = primary::repick(t, kept)?.map(|(primary, _)| primary);
    let primary_moved = primary.is_some_and(|primary| moved.contains(&primary));

    if lyra_db::graph::inbound_neighbor_ids(t, kept, "Chain")?.is_empty() {
        lyra_db::chains::hand_over(t, absorbed, kept)?;
    } else {
        lyra_db::chains::leave(t, absorbed)?;
    }

    combine_layers(t, kept, absorbed, primary_moved)?;
    if primary_moved {
        take_file_fields(t, kept, absorbed)?;
    }
    lyra_db::external_ids::absorb_inside_tx(t, kept, absorbed)?;
    lyra_db::metadata::custom_fields::copy_between_entities(t, absorbed, kept)?;
    move_user_data(t, absorbed, kept)?;

    lyra_db::metadata::cascade_remove_entities_in_txn(t, &[absorbed])?;
    apply_merged_metadata_to_entity_inside_tx(t, kept)?;
    if let Some((disc, Some(number))) = place
        && let Some((now_disc, now_number)) = position(t, kept)?
    {
        let mut held = Vec::new();
        if now_disc != disc {
            held.push((MetadataField::Disc, disc));
        }
        if now_number != Some(number) {
            held.push((MetadataField::Track, number));
        }
        if !held.is_empty() {
            set_manual_numbers(t, kept, &held)?;
        }
    }
    Ok(merge)
}

/// `track`'s disc and track number, if it has one.
fn position(db: &impl DbAccess, track: DbId) -> anyhow::Result<Option<(u32, Option<u32>)>> {
    Ok(lyra_db::tracks::get_by_id(db, track)?.map(|track| (track.disc.unwrap_or(1), track.track)))
}

/// Sets `values` as `track`'s manual values, so they hold whatever its other layers say.
pub(super) fn set_manual_numbers(
    t: &mut DbAnyTransactionMut<'_>,
    track: DbId,
    values: &[(MetadataField, u32)],
) -> anyhow::Result<()> {
    let mut layer = lyra_db::metadata::layers::find(t, track, MANUAL_SOURCE_ID)?
        .unwrap_or_else(|| MetadataLayer::new(MANUAL_SOURCE_ID, Default::default(), 0));
    layer.updated_at_ms = lyra_db::users::now_ms().unsigned_abs();
    for &(field, value) in values {
        layer.fields.insert(field, Some(FieldValue::Number(value)));
    }
    lyra_db::metadata::layers::replace_inside_tx(t, track, &layer)?;
    apply_through_lock(
        t,
        track,
        &LayerKeys {
            fields: values.iter().map(|&(field, _)| field).collect(),
            ..LayerKeys::default()
        },
    )
}

/// Combines `absorbed`'s layers into `kept`'s. Manual edits: `kept`'s win, `absorbed`'s fill.
/// Scanned metadata: the primary's copy authors it, the other's fills what it leaves out.
/// Providers: the newer layer wins.
fn combine_layers(
    t: &mut DbAnyTransactionMut<'_>,
    kept: DbId,
    absorbed: DbId,
    primary_moved: bool,
) -> anyhow::Result<()> {
    use lyra_db::metadata::layers::{
        copy_inside_tx,
        fill_inside_tx,
        get_for_entity,
    };

    let kept_layers: HashMap<String, lyra_db::MetadataLayer> = get_for_entity(t, kept)?
        .into_iter()
        .map(|layer| (layer.source_id.clone(), layer))
        .collect();
    for layer in get_for_entity(t, absorbed)? {
        match layer.source_id.as_str() {
            MANUAL_SOURCE_ID => fill_inside_tx(t, absorbed, kept, MANUAL_SOURCE_ID)?,
            LOCAL_SOURCE_ID if primary_moved => {
                fill_inside_tx(t, kept, absorbed, LOCAL_SOURCE_ID)?;
                copy_inside_tx(t, absorbed, kept, LOCAL_SOURCE_ID)?;
            }
            LOCAL_SOURCE_ID => fill_inside_tx(t, absorbed, kept, LOCAL_SOURCE_ID)?,
            source_id => {
                if kept_layers
                    .get(source_id)
                    .is_none_or(|existing| layer.updated_at_ms > existing.updated_at_ms)
                {
                    copy_inside_tx(t, absorbed, kept, source_id)?;
                }
            }
        }
    }
    Ok(())
}

/// Gives `kept` the length `absorbed`'s file has, once one of `absorbed`'s copies is the primary.
fn take_file_fields(
    t: &mut DbAnyTransactionMut<'_>,
    kept: DbId,
    absorbed: DbId,
) -> anyhow::Result<()> {
    let (Some(mut track), Some(from)) = (
        lyra_db::tracks::get_by_id(t, kept)?,
        lyra_db::tracks::get_by_id(t, absorbed)?,
    ) else {
        return Ok(());
    };
    if from.duration_ms.is_some() {
        track.duration_ms = from.duration_ms;
    }
    track.file_created_at_ms = match (track.file_created_at_ms, from.file_created_at_ms) {
        (Some(own), Some(other)) => Some(own.min(other)),
        (own, other) => own.or(other),
    };
    lyra_db::tracks::update_in_transaction(t, &track)
}

/// Why a change to a track's copies can't apply.
#[derive(Debug, thiserror::Error)]
pub(crate) enum CopyError {
    #[error("the source is not one of the track's")]
    NotTheTracks,
    #[error("a track's only source can't be split off")]
    OnlySource,
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

fn sources_of(t: &DbAnyTransactionMut<'_>, track: DbId) -> anyhow::Result<HashSet<DbId>> {
    Ok(neighbor_ids(t, track, "TrackSource")?.into_iter().collect())
}

/// Makes `source` the primary of `track` and pins it there, or, without one, unpins the track's
/// primary and picks it automatically again. A changed primary's file is read again by the next
/// sync, whose tags then author the track's scanned metadata.
pub(crate) fn pin_primary(
    t: &mut DbAnyTransactionMut<'_>,
    track: DbId,
    source: Option<DbId>,
) -> Result<(), CopyError> {
    match source {
        Some(source) => {
            if !sources_of(t, track)?.contains(&source) {
                return Err(CopyError::NotTheTracks);
            }
            let was_primary = primary::get(t, track)?.and_then(|primary| primary.db_id);
            primary::mark(t, track, source, true)?;
            if was_primary != Some(source) {
                reread_sources(t, &[source])?;
            }
        }
        None => {
            if let Some(pinned) = primary::get(t, track)?.filter(lyra_db::TrackSource::is_pinned)
                && let Some(pinned_id) = pinned.db_id
            {
                primary::mark(t, track, pinned_id, false)?;
            }
            repick_primary(t, track)?;
        }
    }
    Ok(())
}

/// Detaches `source` from `track` into a new track of its own, on `track`'s releases: the inverse
/// of folding. The new track starts with `track`'s scanned metadata and the next sync reads its
/// file again to derive its own; what users attached earlier stays on `track`. A dismissal keeps
/// the copies apart, so no scan or merge folds them together again. A release the new track
/// changes the shape of forgets what providers resolved it to. Returns the new track.
pub(crate) fn split_source(
    t: &mut DbAnyTransactionMut<'_>,
    track: DbId,
    source: DbId,
    now_ms: u64,
) -> Result<DbId, CopyError> {
    let sources = sources_of(t, track)?;
    if !sources.contains(&source) {
        return Err(CopyError::NotTheTracks);
    }
    if sources.len() < 2 {
        return Err(CopyError::OnlySource);
    }
    let existing = lyra_db::tracks::get_by_id(t, track)?
        .with_context(|| format!("track {} is gone", track.0))?;
    let shapes = lyra_db::releases::Shapes::of_releases_holding(t, [track])?;
    let split = lyra_db::Track {
        db_id: None,
        id: lyra_db::nanoid(),
        created_at_ms: Some(now_ms),
        locked: None,
        ..existing
    };
    let split_id = t
        .exec_mut(QueryBuilder::insert().element(&split).query())
        .map_err(anyhow::Error::from)?
        .ids()[0];
    lyra_db::roots::link(t, lyra_db::roots::Root::Tracks, split_id)?;
    for release in lyra_db::graph::inbound_neighbor_ids(t, track, "Release")? {
        lyra_db::releases::link_track(t, release, split_id)?;
    }
    if lyra_db::metadata::layers::find(t, track, LOCAL_SOURCE_ID)?.is_some() {
        lyra_db::metadata::layers::copy_inside_tx(t, track, split_id, LOCAL_SOURCE_ID)?;
    }

    lyra_db::track_sources::move_to_track(t, &[source], track, split_id)?;
    primary::mark(t, split_id, source, false)?;
    reread_sources(t, &[source])?;
    repick_primary(t, track)?;

    for other in sources.into_iter().filter(|&other| other != source) {
        lyra_db::dismissals::dismiss(t, &[source, other], now_ms)?;
    }

    apply_merged_metadata_to_entity_inside_tx(t, split_id)?;
    crate::services::metadata::ingestion::forget_reshaped(t, shapes)?;
    Ok(split_id)
}

#[cfg(test)]
mod tests {
    use agdb::DbAny;
    use lyra_db::{
        fixtures::{
            insert_file_entry,
            insert_release,
            insert_track,
            link_track,
        },
        test_db::{
            insert_library,
            new_test_db,
        },
        track_sources::{
            SourceCodec,
            SourceFormat,
            TrackSourceUpsert,
        },
    };

    use super::*;

    struct Copies {
        db: DbAny,
        release: DbId,
        library: DbId,
    }

    impl Copies {
        fn new() -> anyhow::Result<Self> {
            let mut db = new_test_db()?;
            let library = insert_library(&mut db, "Music", "/music")?;
            let release = insert_release(&mut db, "Album")?;
            lyra_db::fixtures::connect(&mut db, library, release)?;
            Ok(Self {
                db,
                release,
                library,
            })
        }

        fn track(&mut self) -> anyhow::Result<DbId> {
            let track = insert_track(&mut self.db, "Song")?;
            link_track(&mut self.db, self.release, track)?;
            Ok(track)
        }

        fn source(&mut self, track: DbId, name: &str, codec: SourceCodec) -> anyhow::Result<DbId> {
            let entry = insert_file_entry(&mut self.db, self.library, name)?;
            self.db.transaction_mut(|t| {
                lyra_db::track_sources::upsert(
                    t,
                    track,
                    entry,
                    TrackSourceUpsert {
                        source_kind: "embedded_tags".to_string(),
                        source_key: name.to_string(),
                        is_primary: false,
                        start_ms: None,
                        end_ms: None,
                        format: SourceFormat {
                            codec: Some(codec),
                            ..SourceFormat::default()
                        },
                        gain: Default::default(),
                    },
                    None,
                )
            })
        }

        /// Runs a change to copies, committing whatever it wrote before an error too.
        fn change<T>(
            &mut self,
            change: impl FnOnce(&mut DbAnyTransactionMut<'_>) -> Result<T, CopyError>,
        ) -> anyhow::Result<Result<T, CopyError>> {
            Ok(self
                .db
                .transaction_mut(|t| -> Result<_, agdb::DbError> { Ok(change(t)) })?)
        }

        fn primary(&self, track: DbId) -> anyhow::Result<Option<(DbId, bool)>> {
            Ok(primary::get(&self.db, track)?
                .and_then(|source| Some((source.db_id?, source.is_pinned()))))
        }

        /// Gives `track` scanned tags placing it at `disc` and `number`.
        fn place(&mut self, track: DbId, disc: u32, number: u32) -> anyhow::Result<()> {
            let layer = MetadataLayer::new(
                LOCAL_SOURCE_ID,
                [
                    (MetadataField::Disc, Some(FieldValue::Number(disc))),
                    (MetadataField::Track, Some(FieldValue::Number(number))),
                ]
                .into_iter()
                .collect(),
                1,
            );
            self.db.transaction_mut(|t| -> anyhow::Result<()> {
                lyra_db::metadata::layers::replace_inside_tx(t, track, &layer)?;
                apply_merged_metadata_to_entity_inside_tx(t, track)
            })
        }

        fn sources(&self, track: DbId) -> anyhow::Result<HashSet<DbId>> {
            Ok(neighbor_ids(&self.db, track, "TrackSource")?
                .into_iter()
                .collect())
        }
    }

    #[test]
    fn a_merged_track_plays_its_lossless_copy_first() -> anyhow::Result<()> {
        let mut copies = Copies::new()?;
        let kept = copies.track()?;
        let lossy = copies.source(kept, "song.mp3", SourceCodec::Mp3)?;
        let absorbed = copies.track()?;
        let lossless = copies.source(absorbed, "song.flac", SourceCodec::Flac)?;

        copies
            .db
            .transaction_mut(|t| merge_tracks(t, kept, absorbed))?;

        assert_eq!(copies.sources(kept)?, HashSet::from([lossy, lossless]));
        assert_eq!(copies.primary(kept)?, Some((lossless, false)));
        assert!(lyra_db::tracks::get_by_id(&copies.db, absorbed)?.is_none());
        assert_eq!(
            lyra_db::tracks::get_direct(&copies.db, copies.release)?.len(),
            1
        );
        Ok(())
    }

    #[test]
    fn a_merge_moves_playlist_entries_as_one_change_keeping_their_request() -> anyhow::Result<()> {
        let mut copies = Copies::new()?;
        let kept = copies.track()?;
        copies.source(kept, "song.mp3", SourceCodec::Mp3)?;
        let absorbed = copies.track()?;
        copies.source(absorbed, "song.flac", SourceCodec::Flac)?;
        let user = lyra_db::test_db::insert_user(&mut copies.db, "merge-listener")?;
        let playlist = lyra_db::playlists::create(
            &mut copies.db,
            &lyra_db::Playlist {
                db_id: None,
                id: lyra_db::nanoid(),
                name: "Copies".to_string(),
                description: None,
                is_public: None,
                created_at_ms: None,
                updated_at_ms: None,
                revision: 1,
                created_request_id: None,
            },
            user,
        )?;
        lyra_db::playlists::add_tracks(
            &mut copies.db,
            playlist,
            &[absorbed, kept],
            Some("merge-request-0001"),
        )?;

        copies
            .db
            .transaction_mut(|t| merge_tracks(t, kept, absorbed))?;

        assert_eq!(lyra_db::playlists::revision(&copies.db, playlist)?, 3);
        let added =
            lyra_db::playlists::added_by_request(&copies.db, playlist, "merge-request-0001")?
                .expect("the request's entries");
        assert_eq!(added.revision, 2);
        let edges = added
            .entries
            .iter()
            .map(|entry| entry.edge_id)
            .collect::<Vec<_>>();
        assert_eq!(
            lyra_db::playlists::resolve_edge_targets(&copies.db, &edges)?,
            [kept, kept]
        );
        Ok(())
    }

    #[test]
    fn a_merged_track_keeps_its_place_when_the_copy_it_takes_authors_it() -> anyhow::Result<()> {
        let mut copies = Copies::new()?;
        let kept = copies.track()?;
        copies.source(kept, "disc 2/03.mp3", SourceCodec::Mp3)?;
        copies.place(kept, 2, 3)?;
        let absorbed = copies.track()?;
        let lossless = copies.source(absorbed, "bonus/03.flac", SourceCodec::Flac)?;
        copies.place(absorbed, 1, 3)?;

        copies
            .db
            .transaction_mut(|t| merge_tracks(t, kept, absorbed))?;

        assert_eq!(copies.primary(kept)?, Some((lossless, false)));
        let track = lyra_db::tracks::get_by_id(&copies.db, kept)?.expect("kept");
        assert_eq!((track.disc, track.track), (Some(2), Some(3)));
        let manual = lyra_db::metadata::layers::find(&copies.db, kept, MANUAL_SOURCE_ID)?
            .expect("the place is held manually");
        assert_eq!(
            manual.fields.get(&MetadataField::Disc),
            Some(&Some(FieldValue::Number(2)))
        );
        assert_eq!(
            manual.fields.get(&MetadataField::Track),
            None,
            "only the number that moved is held"
        );
        Ok(())
    }

    #[test]
    fn an_unnumbered_merged_track_takes_the_place_its_copy_authors() -> anyhow::Result<()> {
        let mut copies = Copies::new()?;
        let kept = copies.track()?;
        copies.source(kept, "song.mp3", SourceCodec::Mp3)?;
        let absorbed = copies.track()?;
        let lossless = copies.source(absorbed, "bonus/03.flac", SourceCodec::Flac)?;
        copies.place(absorbed, 1, 3)?;

        copies
            .db
            .transaction_mut(|t| merge_tracks(t, kept, absorbed))?;

        assert_eq!(copies.primary(kept)?, Some((lossless, false)));
        let track = lyra_db::tracks::get_by_id(&copies.db, kept)?.expect("kept");
        assert_eq!((track.disc, track.track), (Some(1), Some(3)));
        assert!(
            lyra_db::metadata::layers::find(&copies.db, kept, MANUAL_SOURCE_ID)?.is_none(),
            "nothing holds it"
        );
        Ok(())
    }

    #[test]
    fn a_pinned_primary_holds_through_a_merge_until_unpinned() -> anyhow::Result<()> {
        let mut copies = Copies::new()?;
        let kept = copies.track()?;
        let lossy = copies.source(kept, "song.mp3", SourceCodec::Mp3)?;
        copies.change(|t| pin_primary(t, kept, Some(lossy)))??;
        let absorbed = copies.track()?;
        let lossless = copies.source(absorbed, "song.flac", SourceCodec::Flac)?;

        copies
            .db
            .transaction_mut(|t| merge_tracks(t, kept, absorbed))?;
        assert_eq!(copies.primary(kept)?, Some((lossy, true)));

        copies.change(|t| pin_primary(t, kept, None))??;
        assert_eq!(copies.primary(kept)?, Some((lossless, false)));
        Ok(())
    }

    #[test]
    fn a_source_of_another_track_is_not_pinned() -> anyhow::Result<()> {
        let mut copies = Copies::new()?;
        let track = copies.track()?;
        copies.source(track, "song.flac", SourceCodec::Flac)?;
        let other = copies.track()?;
        let foreign = copies.source(other, "other.flac", SourceCodec::Flac)?;

        let result = copies.change(|t| pin_primary(t, track, Some(foreign)))?;

        assert!(matches!(result, Err(CopyError::NotTheTracks)), "{result:?}");
        Ok(())
    }

    #[test]
    fn a_split_copy_becomes_a_track_of_its_own_kept_apart() -> anyhow::Result<()> {
        let mut copies = Copies::new()?;
        let track = copies.track()?;
        let lossless = copies.source(track, "song.flac", SourceCodec::Flac)?;
        let lossy = copies.source(track, "song.mp3", SourceCodec::Mp3)?;

        let split = copies.change(|t| split_source(t, track, lossy, 1))??;

        assert_eq!(copies.sources(track)?, HashSet::from([lossless]));
        assert_eq!(copies.sources(split)?, HashSet::from([lossy]));
        assert_eq!(copies.primary(split)?, Some((lossy, false)));
        assert_eq!(
            lyra_db::tracks::get_direct(&copies.db, copies.release)?.len(),
            2
        );
        assert!(lyra_db::dismissals::dismissed(
            &copies.db,
            &[lossless, lossy]
        )?);

        let only = copies.change(|t| split_source(t, track, lossless, 2))?;
        assert!(matches!(only, Err(CopyError::OnlySource)), "{only:?}");
        Ok(())
    }

    #[test]
    fn a_split_forgets_what_providers_resolved_its_release_to() -> anyhow::Result<()> {
        let mut copies = Copies::new()?;
        let track = copies.track()?;
        copies.source(track, "song.flac", SourceCodec::Flac)?;
        let lossy = copies.source(track, "song.mp3", SourceCodec::Mp3)?;
        copies.place(track, 1, 3)?;
        for (id_type, source) in [
            ("release_id", lyra_db::IdSource::Resolved),
            ("pinned", lyra_db::IdSource::Manual),
        ] {
            lyra_db::external_ids::upsert(
                &mut copies.db,
                copies.release,
                "provider",
                id_type,
                "value",
                source,
            )?;
        }

        copies.change(|t| split_source(t, track, lossy, 1))??;

        let ids: Vec<String> = lyra_db::external_ids::get_for_entity(&copies.db, copies.release)?
            .into_iter()
            .map(|id| id.id_type)
            .collect();
        assert_eq!(ids, ["pinned"], "a user's own ID stays");
        Ok(())
    }

    #[test]
    fn merging_split_copies_again_forgets_the_split() -> anyhow::Result<()> {
        let mut copies = Copies::new()?;
        let track = copies.track()?;
        let lossless = copies.source(track, "song.flac", SourceCodec::Flac)?;
        let lossy = copies.source(track, "song.mp3", SourceCodec::Mp3)?;
        let split = copies.change(|t| split_source(t, track, lossy, 1))??;

        copies
            .db
            .transaction_mut(|t| merge_tracks(t, track, split))?;

        assert_eq!(copies.sources(track)?, HashSet::from([lossless, lossy]));
        assert!(!lyra_db::dismissals::dismissed(
            &copies.db,
            &[lossless, lossy]
        )?);
        Ok(())
    }
}
