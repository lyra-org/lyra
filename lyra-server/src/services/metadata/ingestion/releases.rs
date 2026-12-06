// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::collections::{
    BTreeMap,
    HashMap,
    HashSet,
};
use std::time::{
    SystemTime,
    UNIX_EPOCH,
};

use agdb::{
    DbAnyTransactionMut,
    DbId,
    QueryBuilder,
};
use anyhow::Context;
use lyra_db::nanoid;
use lyra_metadata::SortName;

use super::super::{
    TrackMetadata,
    layers::{
        LOCAL_SOURCE_ID,
        LocalLayer,
    },
};
use super::{
    artists::resolve_artist_ids,
    copies::{
        Copies,
        fold,
    },
};
use lyra_db::roots::{
    self,
    Root,
};
use lyra_db::{
    ArtistRelationType,
    ArtistType,
    DbAccess,
    MetadataField,
    MetadataLayer,
    Release,
    Track,
    graph::ensure_owned_edge,
    labels::LabelInput,
    metadata::layers::{
        FieldInput,
        FieldValue,
        edges::LayerRelationInput,
        field_value,
    },
};

pub(crate) struct TrackIngest {
    pub(crate) meta: TrackMetadata,
    pub(crate) track_db_id: Option<DbId>,
}

#[derive(Clone, Debug)]
pub(crate) struct ReleaseIngestResult {
    pub(crate) release_db_id: DbId,
    pub(crate) track_db_ids: Vec<DbId>,
}

fn select_release_id(db: &impl DbAccess, track_ids: &[DbId]) -> anyhow::Result<Option<DbId>> {
    let mut counts: HashMap<DbId, usize> = HashMap::new();
    for track_db_id in track_ids {
        let releases = lyra_db::releases::get_by_track(db, *track_db_id)?;
        for release in releases {
            if let Some(release_db_id) = release.db_id.map(Into::into) {
                *counts.entry(release_db_id).or_default() += 1;
            }
        }
    }

    Ok(counts
        .into_iter()
        .max_by_key(|(_, count)| *count)
        .map(|(id, _)| id))
}

fn scanned_media_formats(release_tracks: &[&TrackMetadata]) -> Option<Vec<String>> {
    let formats = lyra_metadata::release_media_formats(
        release_tracks
            .iter()
            .map(|track| track.media_formats.as_slice()),
    );
    (!formats.is_empty()).then(|| {
        formats
            .into_iter()
            .map(|format| format.as_str().to_string())
            .collect()
    })
}

/// The local layer a scan stored on an entity, if any.
fn stored_local_layer(db: &impl DbAccess, node_id: DbId) -> anyhow::Result<Option<MetadataLayer>> {
    Ok(lyra_db::metadata::layers::get_for_entity(db, node_id)?
        .into_iter()
        .find(|layer| layer.source_id == LOCAL_SOURCE_ID))
}

/// The release's tracks other than `batch_track_ids`, those this batch authors.
fn other_track_ids(
    db: &impl DbAccess,
    release_db_id: Option<DbId>,
    batch_track_ids: &[DbId],
) -> anyhow::Result<Vec<DbId>> {
    let Some(release_db_id) = release_db_id else {
        return Ok(Vec::new());
    };
    let batch_track_ids: HashSet<DbId> = batch_track_ids.iter().copied().collect();
    Ok(lyra_db::tracks::get_direct(db, release_db_id)?
        .into_iter()
        .filter_map(|track| track.db_id.map(DbId::from))
        .filter(|track_id| !batch_track_ids.contains(track_id))
        .collect())
}

/// The release's artists: the batch's explicit album-artist tag, or else the
/// artists on more than half of the release's tracks, counting this batch's
/// tags and the local layers of its other tracks, so a partial scan of a
/// compilation keeps what the whole release says.
fn release_artist_ids(
    db: &mut DbAnyTransactionMut<'_>,
    other_track_ids: &[DbId],
    release_tracks: &[&TrackMetadata],
    cache: &mut BTreeMap<String, DbId>,
) -> anyhow::Result<Vec<DbId>> {
    if let Some(explicit) = release_tracks
        .iter()
        .find_map(|track| track.album_artists.clone())
    {
        return resolve_artist_ids(db, &explicit, cache);
    }

    let mut track_artists = Vec::with_capacity(release_tracks.len());
    for track in release_tracks {
        let names = track.artists.clone().unwrap_or_default();
        track_artists.push(resolve_artist_ids(db, &names, cache)?);
    }
    for &track_id in other_track_ids {
        let local_artists = stored_local_layer(db, track_id)?
            .and_then(|mut layer| layer.credits.remove(&lyra_db::CreditType::Artist))
            .unwrap_or_default();
        track_artists.push(
            local_artists
                .into_iter()
                .map(|credit| credit.artist_id)
                .collect(),
        );
    }

    let total = track_artists.len();
    let mut counts: HashMap<DbId, usize> = HashMap::new();
    let mut ordered = Vec::new();
    for artist_ids in &track_artists {
        for &artist_id in artist_ids {
            let count = counts.entry(artist_id).or_default();
            if *count == 0 {
                ordered.push(artist_id);
            }
            *count += 1;
        }
    }
    Ok(ordered
        .into_iter()
        .filter(|artist_id| counts[artist_id] > total / 2)
        .collect())
}

fn parsed_artist_type_to_db(artist_type: lyra_metadata::ParsedArtistType) -> ArtistType {
    match artist_type {
        lyra_metadata::ParsedArtistType::Person => ArtistType::Person,
        lyra_metadata::ParsedArtistType::Character => ArtistType::Character,
    }
}

/// Character evidence outranks person evidence, so an artist scanned as both
/// gets the same type whichever release is scanned first.
fn combine_scanned_artist_types(left: ArtistType, right: ArtistType) -> ArtistType {
    if right == ArtistType::Character {
        right
    } else {
        left
    }
}

fn parsed_relation_type_to_db(
    relation_type: lyra_metadata::ArtistRelationKind,
) -> ArtistRelationType {
    match relation_type {
        lyra_metadata::ArtistRelationKind::VoiceActor => ArtistRelationType::VoiceActor,
    }
}

/// Relations a scan found, keyed by the related-to artist whose layer owns them.
type ScannedRelations = HashMap<DbId, BTreeMap<ArtistRelationType, Vec<LayerRelationInput>>>;

fn collect_scanned_artist_relations(
    db: &mut DbAnyTransactionMut<'_>,
    relations: &[lyra_metadata::ArtistRelationMetadata],
    cache: &mut BTreeMap<String, DbId>,
    scanned_relations: &mut ScannedRelations,
    scanned_artist_types: &mut HashMap<DbId, ArtistType>,
) -> anyhow::Result<()> {
    for relation in relations {
        let source_ids =
            resolve_artist_ids(db, std::slice::from_ref(&relation.source_artist), cache)?;
        let target_ids =
            resolve_artist_ids(db, std::slice::from_ref(&relation.target_artist), cache)?;
        let Some(source_artist_id) = source_ids.first().copied() else {
            continue;
        };
        let Some(target_artist_id) = target_ids.first().copied() else {
            continue;
        };

        for (artist_id, artist_type) in [
            (source_artist_id, relation.source_artist_type),
            (target_artist_id, relation.target_artist_type),
        ] {
            if let Some(artist_type) = artist_type.map(parsed_artist_type_to_db) {
                scanned_artist_types
                    .entry(artist_id)
                    .and_modify(|scanned| {
                        *scanned = combine_scanned_artist_types(*scanned, artist_type);
                    })
                    .or_insert(artist_type);
            }
        }

        let inputs = scanned_relations
            .entry(target_artist_id)
            .or_default()
            .entry(parsed_relation_type_to_db(relation.relation_type))
            .or_default();
        if source_artist_id != target_artist_id
            && !inputs
                .iter()
                .any(|input| input.artist_id == source_artist_id)
        {
            inputs.push(LayerRelationInput {
                artist_id: source_artist_id,
                attributes: None,
            });
        }
    }

    Ok(())
}

/// The name an artist's local layer supplies when tags spelled it as
/// `spellings`: its own scan name when one of them is, or else, when they
/// reached the artist only through scan aliases, the name the layer already
/// holds.
fn scanned_artist_name(
    scan_name: Option<&str>,
    spellings: &[String],
    stored: Option<&MetadataLayer>,
) -> anyhow::Result<Option<String>> {
    if let Some(scan_name) = scan_name
        && spellings.iter().any(|spelling| spelling == scan_name)
    {
        return Ok(Some(scan_name.to_string()));
    }
    stored.map_or(Ok(None), |layer| {
        field_value(&layer.fields, MetadataField::ArtistName)
    })
}

/// The type an artist's local layer supplies after this scan: what earlier
/// scans recorded, combined with what this scan found.
fn scanned_artist_type(
    stored: Option<&MetadataLayer>,
    scanned: Option<ArtistType>,
) -> anyhow::Result<Option<ArtistType>> {
    let stored = stored.map_or(Ok(None), |layer| {
        field_value(&layer.fields, MetadataField::ArtistType)
    })?;
    Ok(match (stored, scanned) {
        (Some(stored), Some(scanned)) => Some(combine_scanned_artist_types(stored, scanned)),
        (stored, scanned) => scanned.or(stored),
    })
}

/// Selects a catalog number only from a track whose normalized label matches
/// the chosen release label.
fn scanned_release_labels(release_tracks: &[&TrackMetadata]) -> Option<Vec<LabelInput>> {
    let name = release_tracks.iter().find_map(|track| {
        track
            .label
            .as_deref()
            .map(str::trim)
            .filter(|label| !label.is_empty())
            .map(str::to_string)
    })?;

    let picked = lyra_db::labels::normalize_label_name(&name);
    let catalog_number = release_tracks.iter().find_map(|track| {
        let track_label = track.label.as_deref()?;
        if lyra_db::labels::normalize_label_name(track_label) != picked {
            return None;
        }
        track
            .catalog_number
            .as_deref()
            .map(str::trim)
            .filter(|catalog_number| !catalog_number.is_empty())
            .map(str::to_string)
    });

    Some(vec![LabelInput {
        name,
        catalog_number,
        external_id: None,
    }])
}

/// The most common of `values`, ties going to the lowest value.
fn most_common<'a>(values: impl IntoIterator<Item = &'a str>) -> Option<String> {
    let mut counts: BTreeMap<&str, usize> = BTreeMap::new();
    for value in values {
        *counts.entry(value).or_default() += 1;
    }
    counts
        .into_iter()
        .max_by(|(left, left_count), (right, right_count)| {
            left_count.cmp(right_count).then_with(|| right.cmp(left))
        })
        .map(|(value, _)| value.to_string())
}

/// The sort names a track's tags give the artists it names: those it credits,
/// and the album artists it names but does not credit.
fn artist_sort_names(track: &TrackMetadata) -> (Vec<SortName>, Vec<SortName>) {
    let sort_names = |names: &[String]| -> Vec<SortName> {
        names
            .iter()
            .filter_map(|name| {
                track.sort_names.artist(name).map(|sort_name| SortName {
                    name: name.clone(),
                    sort_name: sort_name.to_string(),
                })
            })
            .collect()
    };
    let credited = track.artists.as_deref().unwrap_or_default();
    let album_artists: Vec<String> = track
        .album_artists
        .iter()
        .flatten()
        .filter(|name| !credited.contains(name))
        .cloned()
        .collect();
    (sort_names(credited), sort_names(&album_artists))
}

/// The sort name an artist's local layer supplies after this scan, from the
/// `(spelling, sort name)` pairs its credits' tags gave: the one its own
/// spelling's tags give most, or else what earlier scans recorded, or else
/// the one its aliases' tags give most.
fn scanned_artist_sort_name(
    scan_name: Option<&str>,
    scanned: &[(&str, &str)],
    stored: Option<&MetadataLayer>,
) -> anyhow::Result<Option<String>> {
    let spelled_own = |own: bool| {
        scanned
            .iter()
            .filter(move |&&(spelling, _)| (Some(spelling) == scan_name) == own)
            .map(|&(_, sort_name)| sort_name)
    };
    if let Some(own) = most_common(spelled_own(true)) {
        return Ok(Some(own));
    }
    let stored = stored.map_or(Ok(None), |layer| {
        field_value(&layer.fields, MetadataField::SortName)
    })?;
    Ok(stored.or_else(|| most_common(spelled_own(false))))
}

fn release_date_from_track(track: &TrackMetadata) -> Option<String> {
    track
        .date
        .as_deref()
        .and_then(lyra_db::releases::normalize_release_date)
        .or_else(|| track.year.map(|year| format!("{year:04}")))
}

/// Persists one release's tracks of a batch. The copies of each track fold onto one stored track,
/// as [`fold`] tells; the copies whose primary the batch holds author the release's and their
/// tracks' scanned metadata, and the others update only their own sources.
pub(crate) fn persist_release(
    db: &mut DbAnyTransactionMut<'_>,
    library_db_id: DbId,
    release_title: &str,
    release_tracks: Vec<TrackIngest>,
) -> anyhow::Result<ReleaseIngestResult> {
    let copies = fold(db, release_tracks)?;
    let track_ids: Vec<DbId> = copies
        .iter()
        .filter_map(|copies| copies.track_db_id)
        .collect();
    let existing_release_id = select_release_id(db, &track_ids)?;
    if copies.iter().all(|copies| copies.author.is_none())
        && let Some(release_db_id) = existing_release_id
    {
        return persist_shared_copies(db, release_db_id, copies);
    }

    let authored: Vec<&TrackMetadata> = copies.iter().filter_map(Copies::authoring).collect();
    let authored_track_ids: Vec<DbId> = copies
        .iter()
        .filter(|copies| copies.author.is_some())
        .filter_map(|copies| copies.track_db_id)
        .collect();
    let mut artist_cache: BTreeMap<String, DbId> = BTreeMap::new();
    let mut scanned_relations = ScannedRelations::new();
    let mut scanned_artist_types: HashMap<DbId, ArtistType> = HashMap::new();
    let release_date = authored
        .iter()
        .filter_map(|track| release_date_from_track(track))
        .max();
    let release_sort_title = most_common(
        authored
            .iter()
            .filter_map(|track| track.sort_names.album(release_title)),
    );
    let (credited_sort_names, album_artist_sort_names): (Vec<_>, Vec<_>) = authored
        .iter()
        .map(|track| artist_sort_names(track))
        .unzip();
    let media_formats = scanned_media_formats(&authored);
    let barcode = lyra_metadata::release_barcode(authored.iter().map(|t| t.barcode.as_deref()));
    let release_types = lyra_metadata::release_types(authored.iter().map(|t| &t.release_types));
    let other_track_ids = other_track_ids(db, existing_release_id, &authored_track_ids)?;
    // A batch holding every track of the release, and every copy of them, speaks for the whole
    // release. A partial one keeps what the release's other tracks and copies contributed to a
    // release field the batch does not tag, as no per-track record of it exists.
    let partial = !other_track_ids.is_empty() || copies.iter().any(|copies| copies.shared);

    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .ok();

    // Propagate lookup failures: a swallowed error is indistinguishable from
    // "no file creation time", and that time drives date-added ordering.
    let mut earliest_file_created_at_ms: Option<u64> = None;
    for track in &authored {
        if let Some(entry) = lyra_db::entries::get_by_id(db, track.entry_db_id)? {
            earliest_file_created_at_ms = Some(
                earliest_file_created_at_ms.map_or(entry.file_created_at_ms, |c| {
                    c.min(entry.file_created_at_ms)
                }),
            );
        }
    }

    let release_db_id = if let Some(release_db_id) = existing_release_id {
        let mut release = lyra_db::releases::get_by_id(db, release_db_id)?.unwrap_or(Release {
            db_id: Some(release_db_id.into()),
            id: nanoid(),
            release_title: release_title.to_string(),
            sort_title: None,
            release_type: None,
            secondary_types: None,
            release_date: None,
            media_formats: None,
            barcode: None,
            description: None,
            locked: None,
            created_at_ms: now_ms,
            file_created_at_ms: earliest_file_created_at_ms,
        });
        if media_formats.is_some() || !partial {
            release.media_formats = media_formats;
        }
        if barcode.is_some() || !partial {
            release.barcode = barcode;
        }
        // Only overwrite when the scan actually resolved one; `None` here means
        // "not determined", never "cleared".
        if earliest_file_created_at_ms.is_some() {
            release.file_created_at_ms = earliest_file_created_at_ms;
        }
        lyra_db::releases::update_in_transaction(db, &release)?;
        release_db_id
    } else {
        let release = Release {
            db_id: None,
            id: nanoid(),
            release_title: release_title.to_string(),
            sort_title: None,
            release_type: None,
            secondary_types: None,
            release_date: None,
            media_formats,
            barcode,
            description: None,
            locked: None,
            created_at_ms: now_ms,
            file_created_at_ms: earliest_file_created_at_ms,
        };
        let insert_result = db.exec_mut(QueryBuilder::insert().element(&release).query())?;
        let release_db_id = insert_result.ids()[0];
        roots::link(db, Root::Releases, release_db_id)?;
        release_db_id
    };

    ensure_owned_edge(db, library_db_id, release_db_id)?;

    let stored_release_fields = if partial {
        stored_local_layer(db, release_db_id)?
            .map(|layer| layer.fields)
            .unwrap_or_default()
    } else {
        Default::default()
    };
    let or_stored = |field: MetadataField, scanned: Option<FieldInput>| {
        scanned.map(Some).or_else(|| {
            stored_release_fields
                .get(&field)
                .cloned()
                .map(|value| value.map(FieldInput::Value))
        })
    };
    let mut release_layer = LocalLayer::default();
    release_layer.supply(MetadataField::ReleaseTitle, Some(release_title));
    release_layer.supply_input(
        MetadataField::ReleaseDate,
        or_stored(
            MetadataField::ReleaseDate,
            release_date.map(|date| FieldInput::Value(date.into())),
        ),
    );
    // A stored sort title sorts the title it was scanned with.
    let scanned_sort_title =
        release_sort_title.map(|sort_title| FieldInput::Value(sort_title.into()));
    let stored_release_title: Option<String> =
        field_value(&stored_release_fields, MetadataField::ReleaseTitle)?;
    release_layer.supply_input(
        MetadataField::SortTitle,
        if stored_release_title.as_deref() == Some(release_title) {
            or_stored(MetadataField::SortTitle, scanned_sort_title)
        } else {
            scanned_sort_title.map(Some)
        },
    );
    // The primary and secondary types are one tag: a batch that tags either
    // replaces both.
    if release_types.is_empty() {
        for field in [MetadataField::ReleaseType, MetadataField::SecondaryTypes] {
            release_layer.supply_input(field, or_stored(field, None));
        }
    } else {
        release_layer.supply_input(
            MetadataField::ReleaseType,
            Some(
                release_types
                    .primary
                    .map(|primary| FieldInput::Value(FieldValue::ReleaseType(primary.into()))),
            ),
        );
        release_layer.supply_input(
            MetadataField::SecondaryTypes,
            Some((!release_types.secondary.is_empty()).then(|| {
                FieldInput::Value(FieldValue::SecondaryTypes(
                    release_types
                        .secondary
                        .into_iter()
                        .map(Into::into)
                        .collect(),
                ))
            })),
        );
    }
    release_layer.supply_input(
        MetadataField::Genres,
        or_stored(
            MetadataField::Genres,
            authored
                .first()
                .and_then(|track| track.genres.clone())
                .filter(|genres| !genres.is_empty())
                .map(FieldInput::Genres),
        ),
    );
    release_layer.supply_input(
        MetadataField::Labels,
        or_stored(
            MetadataField::Labels,
            scanned_release_labels(&authored).map(FieldInput::Labels),
        ),
    );
    let release_artists = release_artist_ids(db, &other_track_ids, &authored, &mut artist_cache)?;
    release_layer.supply_artists(&release_artists);
    release_layer.save(db, release_db_id)?;

    // Infer across the whole release, not just this batch: an incremental scan
    // of one disc directory would otherwise shrink `disc_total` to that disc.
    let inferred_disc_total = authored
        .iter()
        .filter_map(|track| track.disc)
        .chain(
            lyra_db::tracks::get_direct(db, release_db_id)?
                .into_iter()
                .filter_map(|track| track.disc),
        )
        .max();

    let mut persisted_track_ids = Vec::new();
    let mut left = lyra_db::orphans::Candidates::default();
    let mut changed_track_ids = Vec::new();
    let mut changed_track_id_set = HashSet::new();
    let mut repick = Vec::new();

    for copies in copies {
        let Some(author) = copies.author else {
            let track_db_id = copies
                .track_db_id
                .context("copies a stored primary outranks are on its track")?;
            persist_copy_sources(db, track_db_id, &copies.members, None)?;
            repick.push(track_db_id);
            if !persisted_track_ids.contains(&track_db_id) {
                persisted_track_ids.push(track_db_id);
            }
            continue;
        };
        let meta = &copies.members[author].meta;
        let entry_file_created_at_ms = earliest_entry_created_at(db, &copies.members)?;
        let track_db_id = if let Some(track_db_id) = copies.track_db_id {
            let mut existing = lyra_db::tracks::get_by_id(db, track_db_id)?.unwrap_or(Track {
                db_id: Some(track_db_id.into()),
                id: nanoid(),
                track_title: meta.title.clone().unwrap_or_default(),
                sort_title: None,
                year: None,
                disc: None,
                disc_total: None,
                track: None,
                track_total: None,
                duration_ms: None,
                locked: None,
                created_at_ms: now_ms,
                file_created_at_ms: entry_file_created_at_ms,
            });
            // Duration and audio properties are intrinsic to the file, not tags:
            // there is no "user removed it" case, so `None` only ever means the
            // probe could not determine the value. Keep what is stored.
            if let Some(duration_ms) = meta.duration_ms {
                existing.set_duration_ms(duration_ms);
            }
            if entry_file_created_at_ms.is_some() {
                existing.file_created_at_ms = entry_file_created_at_ms;
            }
            lyra_db::tracks::update_in_transaction(db, &existing)?;
            track_db_id
        } else {
            let track_db = Track {
                db_id: None,
                id: nanoid(),
                track_title: meta.title.clone().unwrap_or_default(),
                sort_title: None,
                year: None,
                disc: None,
                disc_total: None,
                track: None,
                track_total: None,
                duration_ms: meta.duration_ms,
                locked: None,
                created_at_ms: now_ms,
                file_created_at_ms: entry_file_created_at_ms,
            };
            let track_insert = db.exec_mut(QueryBuilder::insert().element(&track_db).query())?;
            let track_db_id = track_insert.ids()[0];
            roots::link(db, Root::Tracks, track_db_id)?;
            track_db_id
        };

        let track_artist_names = meta.artists.clone().unwrap_or_default();
        let track_artist_ids = resolve_artist_ids(db, &track_artist_names, &mut artist_cache)?;
        let mut track_layer = LocalLayer::default();
        track_layer.supply_artists(&track_artist_ids);
        track_layer.supply(
            MetadataField::SortTitle,
            meta.title
                .as_deref()
                .and_then(|title| meta.sort_names.title(title))
                .map(str::to_string),
        );
        track_layer.supply(MetadataField::TrackTitle, meta.title.clone());
        track_layer.supply(MetadataField::Year, meta.year);
        track_layer.supply(MetadataField::Disc, meta.disc);
        track_layer.supply(
            MetadataField::DiscTotal,
            meta.disc_total.or(inferred_disc_total),
        );
        track_layer.supply(MetadataField::Track, meta.track);
        track_layer.supply(MetadataField::TrackTotal, meta.track_total);
        // Copies the batch doesn't hold contributed what the primary's tags leave out.
        if copies.shared
            && let Some(stored) = stored_local_layer(db, track_db_id)?
        {
            track_layer.fill_fields_from(&stored);
        }
        track_layer.save(db, track_db_id)?;

        persist_copy_sources(db, track_db_id, &copies.members, Some(author))?;

        collect_scanned_artist_relations(
            db,
            &meta.artist_relations,
            &mut artist_cache,
            &mut scanned_relations,
            &mut scanned_artist_types,
        )?;

        let release_delta =
            lyra_db::releases::replace_track_release(db, release_db_id, track_db_id)?;
        left.extend(release_delta.left);
        if release_delta.membership_changed && changed_track_id_set.insert(track_db_id) {
            changed_track_ids.push(track_db_id);
        }
        if !persisted_track_ids.contains(&track_db_id) {
            persisted_track_ids.push(track_db_id);
        }
    }

    // A track's sort names reach the artists it credits, and its album
    // artists' reach the artists the release credits.
    let mut scanned_sort_names: HashMap<DbId, Vec<(&str, &str)>> = HashMap::new();
    let observed = credited_sort_names
        .iter()
        .flatten()
        .map(|pair| (pair, true))
        .chain(
            album_artist_sort_names
                .iter()
                .flatten()
                .map(|pair| (pair, false)),
        );
    for (pair, credited) in observed {
        if let Some(&artist_db_id) = artist_cache.get(&pair.name)
            && (credited || release_artists.contains(&artist_db_id))
        {
            scanned_sort_names
                .entry(artist_db_id)
                .or_default()
                .push((&pair.name, &pair.sort_name));
        }
    }
    let mut spellings: BTreeMap<DbId, Vec<String>> = BTreeMap::new();
    for (spelling, artist_db_id) in artist_cache {
        spellings.entry(artist_db_id).or_default().push(spelling);
    }
    for (artist_db_id, spellings) in spellings {
        let scan_name =
            lyra_db::artists::get_by_id(db, artist_db_id)?.map(|artist| artist.scan_name);
        let stored = stored_local_layer(db, artist_db_id)?;
        let mut artist_layer = LocalLayer::default();
        artist_layer.supply(
            MetadataField::ArtistName,
            scanned_artist_name(scan_name.as_deref(), &spellings, stored.as_ref())?,
        );
        artist_layer.supply(
            MetadataField::SortName,
            scanned_artist_sort_name(
                scan_name.as_deref(),
                scanned_sort_names
                    .get(&artist_db_id)
                    .map_or(&[], Vec::as_slice),
                stored.as_ref(),
            )?,
        );
        artist_layer.supply(
            MetadataField::ArtistType,
            scanned_artist_type(
                stored.as_ref(),
                scanned_artist_types.get(&artist_db_id).copied(),
            )?,
        );
        if let Some(scanned) = scanned_relations.remove(&artist_db_id) {
            let stored = stored.map(|layer| layer.relations).unwrap_or_default();
            for (relation_type, inputs) in
                lyra_db::metadata::layers::union_relations(&stored, scanned)
            {
                artist_layer.supply_relations(relation_type, inputs);
            }
        }
        artist_layer.save(db, artist_db_id)?;
    }

    let affected_playlist_ids =
        lyra_db::covers::display::playlist_ids_for_tracks(db, &changed_track_ids)?;
    lyra_db::covers::display::sync_playlist_covers(db, &affected_playlist_ids)?;

    // A release the batch took the last track of goes with this write.
    lyra_db::orphans::collect(db, left)?;
    lyra_db::track_sources::primary::repick_and_reread(db, &repick)?;

    Ok(ReleaseIngestResult {
        release_db_id,
        track_db_ids: persisted_track_ids,
    })
}

/// Persists a batch of a release whose every copy a stored primary outranks: only their sources
/// change.
fn persist_shared_copies(
    db: &mut DbAnyTransactionMut<'_>,
    release_db_id: DbId,
    copies: Vec<Copies>,
) -> anyhow::Result<ReleaseIngestResult> {
    let mut track_db_ids = Vec::new();
    for copies in copies {
        let track_db_id = copies
            .track_db_id
            .context("copies a stored primary outranks are on its track")?;
        persist_copy_sources(db, track_db_id, &copies.members, None)?;
        if !track_db_ids.contains(&track_db_id) {
            track_db_ids.push(track_db_id);
        }
    }
    lyra_db::track_sources::primary::repick_and_reread(db, &track_db_ids)?;
    Ok(ReleaseIngestResult {
        release_db_id,
        track_db_ids,
    })
}

/// The earliest creation time of the files `members` read.
fn earliest_entry_created_at(
    db: &impl DbAccess,
    members: &[TrackIngest],
) -> anyhow::Result<Option<u64>> {
    let mut earliest: Option<u64> = None;
    for member in members {
        if let Some(entry) = lyra_db::entries::get_by_id(db, member.meta.entry_db_id)? {
            earliest = Some(earliest.map_or(entry.file_created_at_ms, |created| {
                created.min(entry.file_created_at_ms)
            }));
        }
    }
    Ok(earliest)
}

/// Writes the sources of `members` on `track_db_id`, with their cue records, gains and embedded
/// lyrics. The `primary` member's source becomes the track's primary; without one, every member's
/// source is a secondary copy.
fn persist_copy_sources(
    db: &mut DbAnyTransactionMut<'_>,
    track_db_id: DbId,
    members: &[TrackIngest],
    primary: Option<usize>,
) -> anyhow::Result<()> {
    let duration_ms =
        lyra_db::tracks::get_by_id(db, track_db_id)?.and_then(|track| track.duration_ms);
    // The primary goes last: marking it clears the others' flag.
    let order = (0..members.len())
        .filter(|&index| Some(index) != primary)
        .chain(primary);
    for index in order {
        let meta = &members[index].meta;
        let source_id = persist_source(db, track_db_id, meta, Some(index) == primary)?;
        crate::services::metadata::lyrics::local::apply_embedded(
            db,
            source_id,
            &meta.embedded_lyrics,
            duration_ms,
        )?;
    }
    Ok(())
}

fn persist_source(
    db: &mut DbAnyTransactionMut<'_>,
    track_db_id: DbId,
    meta: &TrackMetadata,
    is_primary: bool,
) -> anyhow::Result<DbId> {
    let source_kind = meta
        .source_kind
        .clone()
        .unwrap_or_else(|| "embedded_tags".to_string());

    let cue_track_id = if source_kind == lyra_db::track_sources::CUE_SOURCE_KIND {
        let cue_audio_entry_id = meta.cue_audio_entry_id.unwrap_or(meta.entry_db_id);

        match (
            meta.cue_sheet_entry_id,
            meta.cue_sheet_hash.as_deref(),
            meta.cue_track_no,
            meta.cue_index01_frames,
        ) {
            (
                Some(cue_sheet_entry_id),
                Some(cue_sheet_hash),
                Some(cue_track_no),
                Some(cue_index01_frames),
            ) => {
                let cue_sheet_id =
                    lyra_db::cue::sheets::upsert(db, cue_sheet_entry_id, cue_sheet_hash)?;
                Some(lyra_db::cue::tracks::upsert(
                    db,
                    cue_sheet_id,
                    cue_sheet_entry_id,
                    cue_track_no,
                    cue_audio_entry_id,
                    meta.cue_index00_frames,
                    cue_index01_frames,
                )?)
            }
            _ => {
                tracing::warn!(
                    track_db_id = track_db_id.0,
                    "cue source metadata missing required provenance fields; cue linkage will be skipped"
                );
                None
            }
        }
    } else {
        None
    };

    lyra_db::track_sources::upsert(
        db,
        track_db_id,
        meta.entry_db_id,
        lyra_db::track_sources::TrackSourceUpsert {
            source_kind,
            source_key: meta.source_key.clone(),
            is_primary,
            start_ms: meta.segment_start_ms,
            end_ms: meta.segment_end_ms,
            format: meta.format,
            gain: lyra_db::track_sources::SourceGain {
                track_gain_db: meta.track_gain_db,
                album_gain_db: meta.album_gain_db,
            },
        },
        cue_track_id,
    )
}
