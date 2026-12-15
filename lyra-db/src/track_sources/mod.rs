// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use crate::DbAccessMut;

use agdb::{
    CountComparison,
    DbElement,
    DbId,
    QueryBuilder,
};

use crate::nanoid;

use super::DbAccess;

mod format;
pub mod primary;

pub use format::{
    SourceCodec,
    SourceContainer,
    SourceFormat,
};

#[derive(DbElement, Clone, Debug)]
pub struct TrackSource {
    pub db_id: Option<DbId>,
    pub id: String,
    pub source_kind: String,
    pub identity: String,
    /// The source its track plays first, and whose file's tags author the track's scanned
    /// metadata.
    pub is_primary: bool,
    /// Set when a user chose this source as its track's primary, which no scan or merge changes
    /// then; absent while the primary is picked automatically.
    pub pinned: Option<bool>,
    pub start_ms: Option<u64>,
    pub end_ms: Option<u64>,
    pub container: Option<SourceContainer>,
    pub codec: Option<SourceCodec>,
    pub codec_version: Option<u32>,
    pub sample_rate_hz: Option<u32>,
    pub channel_count: Option<u32>,
    pub bit_depth: Option<u32>,
    pub bitrate_bps: Option<u32>,
    pub file_duration_ms: Option<u64>,
    /// ReplayGain 2.0 gains of the source's file, in dB against the -18 LUFS reference.
    pub track_gain_db: Option<f64>,
    pub album_gain_db: Option<f64>,
}

impl TrackSource {
    pub fn gain(&self) -> SourceGain {
        SourceGain {
            track_gain_db: self.track_gain_db,
            album_gain_db: self.album_gain_db,
        }
    }

    pub fn is_pinned(&self) -> bool {
        self.pinned == Some(true)
    }

    pub fn is_cue_segment(&self) -> bool {
        self.source_kind == CUE_SOURCE_KIND
    }

    /// Whether the source plays only part of its file, which must then be decoded to cut it.
    pub fn cuts(&self) -> bool {
        self.start_ms.is_some() || self.end_ms.is_some()
    }

    pub fn format(&self) -> SourceFormat {
        SourceFormat {
            container: self.container,
            codec: self.codec,
            codec_version: self.codec_version,
            sample_rate_hz: self.sample_rate_hz,
            channel_count: self.channel_count,
            bit_depth: self.bit_depth,
            bitrate_bps: self.bitrate_bps,
            file_duration_ms: self.file_duration_ms,
        }
    }
}

/// The source kind of a CUE sheet's segment.
pub const CUE_SOURCE_KIND: &str = "cue";

/// A source file's ReplayGain 2.0 gains, in dB against the -18 LUFS reference.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct SourceGain {
    pub track_gain_db: Option<f64>,
    pub album_gain_db: Option<f64>,
}

/// A source as a scan writes it. A stored source keeps its pin.
#[derive(Clone, Debug)]
pub struct TrackSourceUpsert {
    pub source_kind: String,
    pub source_key: String,
    pub is_primary: bool,
    pub start_ms: Option<u64>,
    pub end_ms: Option<u64>,
    pub format: SourceFormat,
    pub gain: SourceGain,
}

fn find_source_id_by_identity(db: &impl DbAccess, identity: &str) -> anyhow::Result<Option<DbId>> {
    super::lookup::find_id_by_index(db, "identity", identity, "TrackSource")
}

pub fn get_by_id(
    db: &impl super::DbAccess,
    source_id: DbId,
) -> anyhow::Result<Option<TrackSource>> {
    super::graph::fetch_typed_by_id(db, source_id, "TrackSource")
}

pub fn get_by_track(db: &impl DbAccess, track_db_id: DbId) -> anyhow::Result<Vec<TrackSource>> {
    let sources: Vec<TrackSource> = db
        .exec(
            QueryBuilder::select()
                .elements::<TrackSource>()
                .search()
                .from(track_db_id)
                .where_()
                .neighbor()
                .end_where()
                .query(),
        )?
        .try_into()?;

    Ok(sources)
}

/// The entry of the file the source plays.
pub fn get_entry(
    db: &impl DbAccess,
    source_id: DbId,
) -> anyhow::Result<Option<super::entries::Entry>> {
    let entries: Vec<super::entries::Entry> = db
        .exec(
            QueryBuilder::select()
                .elements::<super::entries::Entry>()
                .search()
                .from(source_id)
                .where_()
                .neighbor()
                .end_where()
                .query(),
        )?
        .try_into()?;

    Ok(entries.into_iter().next())
}

/// The cue sheet entry a cue source's segment comes from, or `None` for a source of its own file.
pub fn cue_entry_id(db: &impl DbAccess, source_id: DbId) -> anyhow::Result<Option<DbId>> {
    use super::graph::{
        inbound_neighbor_ids,
        neighbor_ids,
    };

    for cue_track in neighbor_ids(db, source_id, "CueTrack")? {
        for sheet in inbound_neighbor_ids(db, cue_track, "CueSheet")? {
            if let Some(entry) = neighbor_ids(db, sheet, "Entry")?.into_iter().next() {
                return Ok(Some(entry));
            }
        }
    }
    Ok(None)
}

/// The entries a source depends on: its audio entry, and the cue sheet entry its segment comes
/// from, if any.
pub fn depended_entries(db: &impl DbAccess, source_id: DbId) -> anyhow::Result<Vec<DbId>> {
    let mut entries = super::graph::neighbor_ids(db, source_id, "Entry")?;
    entries.extend(cue_entry_id(db, source_id)?);
    Ok(entries)
}

/// The sources depending on `entry_id`: those playing it, and, for a cue sheet entry, its
/// segments.
pub fn depending_on(db: &impl DbAccess, entry_id: DbId) -> anyhow::Result<Vec<DbId>> {
    use super::graph::{
        inbound_neighbor_ids,
        neighbor_ids,
    };

    let mut sources = inbound_neighbor_ids(db, entry_id, "TrackSource")?;
    for sheet in inbound_neighbor_ids(db, entry_id, "CueSheet")? {
        for cue_track in neighbor_ids(db, sheet, "CueTrack")? {
            sources.extend(inbound_neighbor_ids(db, cue_track, "TrackSource")?);
        }
    }
    Ok(sources)
}

/// Whether the source can play: its audio entry is available, and so is the cue sheet entry its
/// segment comes from, if any, and a source cutting its file has audio Lyra decodes. A track is
/// available when any of its sources is.
pub fn is_available(db: &impl DbAccess, source_id: DbId) -> anyhow::Result<bool> {
    let Some(entry_id) = super::graph::neighbor_ids(db, source_id, "Entry")?
        .into_iter()
        .next()
    else {
        return Ok(false);
    };
    let (Some(source), Some(entry)) = (
        get_by_id(db, source_id)?,
        super::entries::get_by_id(db, entry_id)?,
    ) else {
        return Ok(false);
    };
    is_available_from(db, &source, &entry)
}

/// [`is_available`] for a source and its audio entry, `entry`, already read.
pub fn is_available_from(
    db: &impl DbAccess,
    source: &TrackSource,
    entry: &super::entries::Entry,
) -> anyhow::Result<bool> {
    let Some(source_id) = source.db_id else {
        return Ok(false);
    };
    if entry.is_unavailable() || (source.cuts() && !source.format().decodable()) {
        return Ok(false);
    }
    match cue_entry_id(db, source_id)? {
        Some(cue_entry_id) => Ok(super::entries::get_by_id(db, cue_entry_id)?
            .is_some_and(|entry| !entry.is_unavailable())),
        None => Ok(true),
    }
}

/// Whether the track can play: any of its sources can, or it has none at all.
pub fn track_available(db: &impl DbAccess, track_id: DbId) -> anyhow::Result<bool> {
    let sources = super::graph::neighbor_ids(db, track_id, "TrackSource")?;
    if sources.is_empty() {
        return Ok(true);
    }
    for source in sources {
        if is_available(db, source)? {
            return Ok(true);
        }
    }
    Ok(false)
}

pub fn get_track_id_by_source_key(
    db: &impl DbAccess,
    source_key: &str,
) -> anyhow::Result<Option<DbId>> {
    let Some(source_id) = find_source_id_by_identity(db, source_key)? else {
        return Ok(None);
    };

    let tracks: Vec<super::tracks::Track> = db
        .exec(
            QueryBuilder::select()
                .elements::<super::tracks::Track>()
                .search()
                .to(source_id)
                .where_()
                .neighbor()
                .end_where()
                .query(),
        )?
        .try_into()?;

    Ok(tracks.into_iter().find_map(|t| t.db_id.map(DbId::from)))
}

/// Moves `sources` from the track `from` onto `to`. A pin among them holds only while `to` has
/// none.
pub fn move_to_track(
    db: &mut impl DbAccessMut,
    sources: &[DbId],
    from: DbId,
    to: DbId,
) -> anyhow::Result<()> {
    let to_pinned = primary::of_track(db, to)?
        .iter()
        .any(TrackSource::is_pinned);
    for &source in sources {
        super::graph::remove_edges_between(db, from, source)?;
        db.exec_mut(QueryBuilder::insert().edges().from(to).to(source).query())?;
    }
    if to_pinned && !sources.is_empty() {
        db.exec_mut(
            QueryBuilder::remove()
                .values(["pinned"])
                .ids(sources)
                .query(),
        )?;
    }
    Ok(())
}

/// The public id of the stored source `existing_id`, while `source` plays the same part of the
/// same file. Media tokens and encodes are bound to the id, so a source that plays other audio
/// takes a new one.
fn plays_the_same(
    db: &impl DbAccess,
    existing_id: DbId,
    entry_db_id: DbId,
    source: &TrackSourceUpsert,
) -> anyhow::Result<Option<String>> {
    let Some(existing) = get_by_id(db, existing_id)? else {
        return Ok(None);
    };
    let same = existing.start_ms == source.start_ms
        && existing.end_ms == source.end_ms
        && super::graph::neighbor_ids(db, existing_id, "Entry")? == [entry_db_id];
    Ok(same.then_some(existing.id))
}

pub fn upsert(
    db: &mut impl DbAccessMut,
    track_db_id: DbId,
    entry_db_id: DbId,
    source: TrackSourceUpsert,
    cue_track_id: Option<DbId>,
) -> anyhow::Result<DbId> {
    let existing_id = find_source_id_by_identity(db, &source.source_key)?;
    let kept_id = match existing_id {
        Some(existing_id) => plays_the_same(db, existing_id, entry_db_id, &source)?,
        None => None,
    };
    let pinned = match existing_id {
        Some(existing_id) => get_by_id(db, existing_id)?.and_then(|existing| existing.pinned),
        None => None,
    };
    let source_node = TrackSource {
        db_id: existing_id,
        id: kept_id.unwrap_or_else(nanoid),
        source_kind: source.source_kind,
        identity: source.source_key,
        is_primary: source.is_primary,
        pinned: pinned.filter(|_| source.is_primary),
        start_ms: source.start_ms,
        end_ms: source.end_ms,
        container: source.format.container,
        codec: source.format.codec,
        codec_version: source.format.codec_version,
        sample_rate_hz: source.format.sample_rate_hz,
        channel_count: source.format.channel_count,
        bit_depth: source.format.bit_depth,
        bitrate_bps: source.format.bitrate_bps,
        file_duration_ms: source.format.file_duration_ms,
        track_gain_db: source.gain.track_gain_db,
        album_gain_db: source.gain.album_gain_db,
    };

    let source_id = match existing_id {
        Some(existing_id) => {
            super::replace_element(
                db,
                existing_id,
                [
                    ("start_ms", source_node.start_ms.is_none()),
                    ("end_ms", source_node.end_ms.is_none()),
                    ("container", source_node.container.is_none()),
                    ("codec", source_node.codec.is_none()),
                    ("codec_version", source_node.codec_version.is_none()),
                    ("sample_rate_hz", source_node.sample_rate_hz.is_none()),
                    ("channel_count", source_node.channel_count.is_none()),
                    ("bit_depth", source_node.bit_depth.is_none()),
                    ("bitrate_bps", source_node.bitrate_bps.is_none()),
                    ("file_duration_ms", source_node.file_duration_ms.is_none()),
                    ("pinned", source_node.pinned.is_none()),
                    ("track_gain_db", source_node.track_gain_db.is_none()),
                    ("album_gain_db", source_node.album_gain_db.is_none()),
                ],
                &source_node,
            )?;
            existing_id
        }
        None => db
            .exec_mut(QueryBuilder::insert().element(&source_node).query())?
            .elements
            .first()
            .map(|element| element.id)
            .ok_or_else(|| anyhow::anyhow!("upsert track source returned no id"))?,
    };

    let has_track_edge = db
        .exec(
            QueryBuilder::search()
                .from(track_db_id)
                .where_()
                .edge()
                .and()
                .distance(CountComparison::Equal(1))
                .query(),
        )?
        .elements
        .into_iter()
        .any(|edge| edge.from == track_db_id && edge.to == source_id);
    if !has_track_edge {
        db.exec_mut(
            QueryBuilder::insert()
                .edges()
                .from(track_db_id)
                .to(source_id)
                .query(),
        )?;
    }

    if source_node.is_primary {
        primary::mark(db, track_db_id, source_id, source_node.is_pinned())?;
    }

    let outgoing_edges = db.exec(
        QueryBuilder::search()
            .from(source_id)
            .where_()
            .edge()
            .and()
            .distance(CountComparison::Equal(1))
            .query(),
    )?;

    let mut left_cue_tracks = Vec::new();
    for edge in outgoing_edges.elements {
        if edge.from != source_id {
            continue;
        }
        let target_id = edge.to;
        if target_id.0 == 0 {
            continue;
        }

        let entry_query = db.exec(
            QueryBuilder::select()
                .elements::<super::entries::Entry>()
                .ids(target_id)
                .query(),
        )?;
        let entry_targets: Vec<super::entries::Entry> = entry_query.try_into().unwrap_or_default();
        if !entry_targets.is_empty() && target_id != entry_db_id {
            db.exec_mut(QueryBuilder::remove().ids(edge.id).query())?;
            continue;
        }

        let cue_track_query = db.exec(
            QueryBuilder::select()
                .elements::<super::cue::tracks::CueTrack>()
                .ids(target_id)
                .query(),
        )?;
        let cue_track_targets: Vec<super::cue::tracks::CueTrack> =
            cue_track_query.try_into().unwrap_or_default();
        if !cue_track_targets.is_empty() && Some(target_id) != cue_track_id {
            db.exec_mut(QueryBuilder::remove().ids(edge.id).query())?;
            left_cue_tracks.push(target_id);
        }
    }

    let has_entry_edge = db
        .exec(
            QueryBuilder::search()
                .from(source_id)
                .where_()
                .edge()
                .and()
                .distance(CountComparison::Equal(1))
                .query(),
        )?
        .elements
        .into_iter()
        .any(|edge| edge.from == source_id && edge.to == entry_db_id);
    if !has_entry_edge {
        db.exec_mut(
            QueryBuilder::insert()
                .edges()
                .from(source_id)
                .to(entry_db_id)
                .query(),
        )?;
    }

    if let Some(cue_track_id) = cue_track_id {
        let has_cue_track_edge = db
            .exec(
                QueryBuilder::search()
                    .from(source_id)
                    .where_()
                    .edge()
                    .and()
                    .distance(CountComparison::Equal(1))
                    .query(),
            )?
            .elements
            .into_iter()
            .any(|edge| edge.from == source_id && edge.to == cue_track_id);
        if !has_cue_track_edge {
            db.exec_mut(
                QueryBuilder::insert()
                    .edges()
                    .from(source_id)
                    .to(cue_track_id)
                    .query(),
            )?;
        }
    }
    super::orphans::collect(
        db,
        super::orphans::Candidates {
            cue_tracks: left_cue_tracks,
            ..Default::default()
        },
    )?;

    Ok(source_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::insert_track;
    use crate::test_db::new_test_db;
    use anyhow::anyhow;

    fn insert_entry(db: &mut impl DbAccessMut) -> anyhow::Result<DbId> {
        let entry = super::super::entries::Entry {
            db_id: None,
            id: nanoid(),
            full_path: std::path::PathBuf::from("/music/test.mp3"),
            kind: super::super::entries::EntryKind::File,
            file_kind: Some("audio".to_string()),
            name: "test.mp3".to_string(),
            hash: None,
            size: 1,
            file_modified_at_ms: 1,
            file_created_at_ms: 1,
            synced_at_ms: None,
            missing_at_ms: None,
            rejected_at_ms: None,
            lrc_size: None,
            lrc_modified_at_ms: None,
        };
        let qr = db.exec_mut(QueryBuilder::insert().element(&entry).query())?;
        qr.ids()
            .first()
            .copied()
            .ok_or_else(|| anyhow!("entry insert returned no id"))
    }

    fn embedded_source(
        db: &mut impl DbAccessMut,
        track_db_id: DbId,
        entry_db_id: DbId,
    ) -> anyhow::Result<DbId> {
        upsert(
            db,
            track_db_id,
            entry_db_id,
            TrackSourceUpsert {
                source_kind: "embedded_tags".to_string(),
                source_key: format!("entry:{}:embedded", entry_db_id.0),
                is_primary: false,
                start_ms: None,
                end_ms: None,
                format: Default::default(),
                gain: Default::default(),
            },
            None,
        )
    }

    #[test]
    fn a_rejected_entry_stops_only_the_sources_it_plays() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let track_db_id = insert_track(&mut db, "Track 1")?;
        let rejected = insert_entry(&mut db)?;
        let other = insert_entry(&mut db)?;
        let rejected_source = embedded_source(&mut db, track_db_id, rejected)?;
        let other_source = embedded_source(&mut db, track_db_id, other)?;

        super::super::entries::set_rejected(&mut db, &[rejected], 1)?;
        assert!(!is_available(&db, rejected_source)?);
        assert!(is_available(&db, other_source)?);
        assert!(track_available(&db, track_db_id)?);
        assert!(
            super::super::catalog::read(&db)?
                .unavailable_tracks
                .is_empty()
        );

        super::super::entries::set_rejected(&mut db, &[other], 2)?;
        assert!(!track_available(&db, track_db_id)?);
        assert_eq!(
            super::super::catalog::read(&db)?.unavailable_tracks,
            std::collections::HashSet::from([track_db_id])
        );

        super::super::entries::clear_rejected(&mut db, &[rejected])?;
        assert!(track_available(&db, track_db_id)?);
        assert_eq!(
            super::super::entries::rejected_ids(&db)?,
            vec![other],
            "the rejected root keeps only the entry still rejected"
        );
        Ok(())
    }

    /// A source playing `entry` for `track`, cutting it as track `cue_track_no` of a cue sheet in
    /// `sheet_entry` when given one.
    fn coded_source(
        db: &mut agdb::DbAny,
        track: DbId,
        entry: DbId,
        codec: SourceCodec,
        cue: Option<(DbId, u32)>,
    ) -> anyhow::Result<DbId> {
        db.transaction_mut(|t| {
            let cue_track = cue
                .map(|(sheet_entry, track_no)| {
                    let sheet = crate::cue::sheets::upsert(t, sheet_entry, "hash")?;
                    crate::cue::tracks::upsert(t, sheet, sheet_entry, track_no, entry, None, 0)
                })
                .transpose()?;
            upsert(
                t,
                track,
                entry,
                TrackSourceUpsert {
                    source_kind: if cue.is_some() {
                        "cue"
                    } else {
                        "embedded_tags"
                    }
                    .to_string(),
                    source_key: format!("{}:{}", track.0, entry.0),
                    is_primary: true,
                    start_ms: cue.map(|_| 0),
                    end_ms: cue.map(|_| 60_000),
                    format: SourceFormat {
                        codec: Some(codec),
                        ..Default::default()
                    },
                    gain: Default::default(),
                },
                cue_track,
            )
        })
    }

    #[test]
    fn a_cut_of_audio_lyra_cant_decode_does_not_play() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let (sheet, image, whole_file) = (
            insert_entry(&mut db)?,
            insert_entry(&mut db)?,
            insert_entry(&mut db)?,
        );
        let wavpack_cut = insert_track(&mut db, "WavPack cut")?;
        let flac_cut = insert_track(&mut db, "FLAC cut")?;
        let whole = insert_track(&mut db, "Whole WavPack file")?;
        let wavpack_cut_source = coded_source(
            &mut db,
            wavpack_cut,
            image,
            SourceCodec::WavPack,
            Some((sheet, 1)),
        )?;
        let flac_cut_source = coded_source(
            &mut db,
            flac_cut,
            image,
            SourceCodec::Flac,
            Some((sheet, 2)),
        )?;
        let whole_source = coded_source(&mut db, whole, whole_file, SourceCodec::WavPack, None)?;

        assert!(!is_available(&db, wavpack_cut_source)?);
        assert!(is_available(&db, flac_cut_source)?);
        assert!(is_available(&db, whole_source)?);
        assert_eq!(
            super::super::catalog::read(&db)?.unavailable_tracks,
            std::collections::HashSet::from([wavpack_cut])
        );

        let alternate = insert_entry(&mut db)?;
        coded_source(&mut db, wavpack_cut, alternate, SourceCodec::Flac, None)?;
        assert!(track_available(&db, wavpack_cut)?);
        assert!(
            super::super::catalog::read(&db)?
                .unavailable_tracks
                .is_empty()
        );
        Ok(())
    }

    #[test]
    fn a_cut_of_monkeys_audio_plays_when_lyra_decodes_its_version() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let track = insert_track(&mut db, "Cut")?;
        let image = insert_entry(&mut db)?;
        for (codec_version, plays) in [
            (Some(3_970), false),
            (Some(3_990), true),
            (Some(4_110), false),
            (None, true),
        ] {
            let source = db.transaction_mut(|t| {
                upsert(
                    t,
                    track,
                    image,
                    TrackSourceUpsert {
                        source_kind: CUE_SOURCE_KIND.to_string(),
                        source_key: "cut".to_string(),
                        is_primary: true,
                        start_ms: Some(0),
                        end_ms: Some(60_000),
                        format: SourceFormat {
                            container: Some(SourceContainer::Ape),
                            codec: Some(SourceCodec::Ape),
                            codec_version,
                            ..Default::default()
                        },
                        gain: Default::default(),
                    },
                    None,
                )
            })?;
            let stored = get_by_id(&db, source)?.expect("stored source");
            assert_eq!(stored.codec_version, codec_version);
            assert_eq!(is_available(&db, source)?, plays, "{codec_version:?}");
        }
        Ok(())
    }

    #[test]
    fn get_entry_returns_entry_linked_to_source() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let track_db_id = insert_track(&mut db, "Track 1")?;
        let entry_db_id = insert_entry(&mut db)?;
        let source_key = format!("entry:{}:embedded", entry_db_id.0);

        let source_id = db.transaction_mut(|t| {
            upsert(
                t,
                track_db_id,
                entry_db_id,
                TrackSourceUpsert {
                    source_kind: "embedded_tags".to_string(),
                    source_key,
                    is_primary: true,
                    start_ms: None,
                    end_ms: None,
                    format: Default::default(),
                    gain: Default::default(),
                },
                None,
            )
        })?;

        let found = get_entry(&db, source_id)?.and_then(|entry| entry.db_id);
        assert_eq!(found, Some(entry_db_id));
        Ok(())
    }

    #[test]
    fn get_by_track_returns_sources_for_track() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let track_db_id = insert_track(&mut db, "Track 1")?;
        let entry_db_id = insert_entry(&mut db)?;

        db.transaction_mut(|t| {
            upsert(
                t,
                track_db_id,
                entry_db_id,
                TrackSourceUpsert {
                    source_kind: "embedded_tags".to_string(),
                    source_key: "key1".to_string(),
                    is_primary: true,
                    start_ms: None,
                    end_ms: None,
                    format: Default::default(),
                    gain: Default::default(),
                },
                None,
            )
        })?;

        let sources = get_by_track(&db, track_db_id)?;
        assert_eq!(sources.len(), 1);
        assert_eq!(sources[0].identity, "key1");
        Ok(())
    }

    #[test]
    fn upsert_clears_removed_offsets() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let track_db_id = insert_track(&mut db, "Track 1")?;
        let entry_db_id = insert_entry(&mut db)?;
        let source_key = "key1".to_string();

        let source_id = db.transaction_mut(|t| {
            upsert(
                t,
                track_db_id,
                entry_db_id,
                TrackSourceUpsert {
                    source_kind: "cue".to_string(),
                    source_key: source_key.clone(),
                    is_primary: true,
                    start_ms: Some(1_000),
                    end_ms: Some(2_000),
                    format: Default::default(),
                    gain: Default::default(),
                },
                None,
            )
        })?;

        let updated_source_id = db.transaction_mut(|t| {
            upsert(
                t,
                track_db_id,
                entry_db_id,
                TrackSourceUpsert {
                    source_kind: "cue".to_string(),
                    source_key,
                    is_primary: true,
                    start_ms: None,
                    end_ms: None,
                    format: Default::default(),
                    gain: Default::default(),
                },
                None,
            )
        })?;

        assert_eq!(updated_source_id, source_id);
        let source = get_by_id(&db, source_id)?.expect("source should exist");
        assert_eq!(source.start_ms, None);
        assert_eq!(source.end_ms, None);
        Ok(())
    }

    #[test]
    fn a_source_written_again_keeps_its_public_id() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let track_db_id = insert_track(&mut db, "Track 1")?;
        let entry_db_id = insert_entry(&mut db)?;
        let first = embedded_source(&mut db, track_db_id, entry_db_id)?;
        let public_id = get_by_id(&db, first)?.expect("source").id;

        let again = embedded_source(&mut db, track_db_id, entry_db_id)?;

        assert_eq!(again, first);
        assert_eq!(get_by_id(&db, again)?.expect("source").id, public_id);
        assert_eq!(
            crate::lookup::find_node_id_by_id(&db, &public_id)?,
            Some(first)
        );
        Ok(())
    }

    #[test]
    fn a_source_written_to_play_other_audio_takes_a_new_public_id() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let track_db_id = insert_track(&mut db, "Track 1")?;
        let (image, other) = (insert_entry(&mut db)?, insert_entry(&mut db)?);
        let write = |entry, start_ms, end_ms| -> anyhow::Result<String> {
            let source = db.transaction_mut(|t| {
                upsert(
                    t,
                    track_db_id,
                    entry,
                    TrackSourceUpsert {
                        source_kind: "cue".to_string(),
                        source_key: "cue:1".to_string(),
                        is_primary: true,
                        start_ms,
                        end_ms,
                        format: Default::default(),
                        gain: Default::default(),
                    },
                    None,
                )
            })?;
            Ok(get_by_id(&db, source)?.expect("source").id)
        };

        let first = write(image, Some(1_000), Some(5_000))?;
        assert_eq!(write(image, Some(1_000), Some(5_000))?, first);
        let mut seen = std::collections::HashSet::from([first]);
        for (entry, start_ms, end_ms, change) in [
            (image, Some(2_000), Some(5_000), "a moved start"),
            (image, Some(2_000), None, "a dropped end"),
            (other, Some(2_000), None, "another file"),
        ] {
            assert!(
                seen.insert(write(entry, start_ms, end_ms)?),
                "{change} plays other audio"
            );
        }
        Ok(())
    }

    #[test]
    fn get_track_id_by_source_key_follows_incoming_track_edge() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let track_db_id = insert_track(&mut db, "Track 1")?;
        let entry_qr = db.exec_mut(QueryBuilder::insert().nodes().count(1).query())?;
        let entry_db_id = entry_qr
            .ids()
            .first()
            .copied()
            .ok_or_else(|| anyhow!("entry insert returned no id"))?;
        let source_key = format!("entry:{}:embedded", entry_db_id.0);

        db.transaction_mut(|t| {
            upsert(
                t,
                track_db_id,
                entry_db_id,
                TrackSourceUpsert {
                    source_kind: "embedded_tags".to_string(),
                    source_key: source_key.clone(),
                    is_primary: true,
                    start_ms: None,
                    end_ms: None,
                    format: Default::default(),
                    gain: Default::default(),
                },
                None,
            )
        })?;

        let found_track_db_id = get_track_id_by_source_key(&db, &source_key)?;
        assert_eq!(found_track_db_id, Some(track_db_id));
        Ok(())
    }
}
