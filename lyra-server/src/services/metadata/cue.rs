// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::{
    collections::{
        HashMap,
        HashSet,
    },
    path::{
        Path,
        PathBuf,
    },
    sync::Arc,
};

use agdb::DbId;
use anyhow::{
    Context,
    anyhow,
};
use lyra_metadata::{
    extract_year,
    extract_year_from_file_path_for_canonical,
    normalize_release_date,
    normalize_unicode_nfc,
    normalize_unicode_nfkc,
    parse_artist_credits,
    split_genres,
};

use super::model::TrackMetadata;
use crate::services::libraries::MediaRoots;
use lyra_db::Entry;
use lyra_db::track_sources::SourceFormat;

const SOURCE_KIND_CUE: &str = "cue";

#[derive(Debug, Clone)]
pub(super) struct ParsedCueTrack {
    pub(super) track_no: u32,
    pub(super) file_ref: String,
    pub(super) title: Option<String>,
    pub(super) performer: Option<String>,
    pub(super) comments: CueComments,
    pub(super) index00_frames: Option<u32>,
    pub(super) index01_frames: Option<u32>,
}

/// The `REM DATE` and `REM GENRE` values a sheet or one of its tracks gives.
#[derive(Debug, Clone, Default)]
pub(super) struct CueComments {
    pub(super) date: Option<String>,
    pub(super) genre: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub(super) struct ParsedCueSheet {
    pub(super) album_title: Option<String>,
    pub(super) album_performer: Option<String>,
    pub(super) disc_number: Option<u32>,
    pub(super) comments: CueComments,
    pub(super) tracks: Vec<ParsedCueTrack>,
}

#[derive(Debug, Clone)]
pub(super) struct AudioEntryRef {
    pub(super) entry_id: DbId,
    pub(super) file_path: PathBuf,
}

pub(super) struct AudioLookup {
    pub(super) by_path: HashMap<String, AudioEntryRef>,
    pub(super) by_name: HashMap<String, AudioEntryRef>,
    pub(super) by_stem: HashMap<String, Vec<AudioEntryRef>>,
    pub(super) by_id: HashMap<DbId, AudioEntryRef>,
}

#[derive(Debug, Clone)]
pub(super) struct ResolvedCueTrack {
    pub(super) track_no: u32,
    pub(super) title: Option<String>,
    pub(super) performer: Option<String>,
    pub(super) comments: CueComments,
    pub(super) audio_entry: AudioEntryRef,
    pub(super) index00_frames: Option<u32>,
    pub(super) index01_frames: u32,
}

pub(super) fn normalize_lookup_key(value: &str) -> String {
    let compat = normalize_unicode_nfkc(value);
    compat
        .chars()
        .map(|ch| match ch {
            '\\' | '\u{2044}' | '\u{2215}' | '\u{29f8}' => '/',
            _ => ch,
        })
        .collect::<String>()
        .to_lowercase()
}

fn normalize_path_for_lookup(path: &Path) -> String {
    let path = path.to_string_lossy().replace('\\', "/");
    normalize_lookup_key(&path)
}

/// The quoted text of a cue field, or its bare rest of line when `bare` keeps it; blank values
/// are absent.
fn cue_text(raw: &str, bare: impl FnOnce(&str) -> Option<&str>) -> Option<String> {
    let value = raw.trim();
    let value = match value.strip_prefix('"') {
        Some(rest) => rest.find('"').map_or(rest, |end| &rest[..end]),
        None => bare(value)?,
    };
    (!value.trim().is_empty()).then(|| normalize_unicode_nfc(value))
}

fn parse_cue_value(raw: &str) -> Option<String> {
    cue_text(raw, |value| Some(value))
}

/// A `FILE` line's file name; a bare one ends at its file type.
fn parse_cue_file_ref(raw: &str) -> Option<String> {
    cue_text(raw, |value| value.split_whitespace().next())
}

fn parse_cue_comment(line: &str) -> Option<(&str, &str)> {
    let rest = line
        .get(..4)
        .filter(|prefix| prefix.eq_ignore_ascii_case("REM "))
        .and(line.get(4..))?;
    rest.trim_start().split_once(char::is_whitespace)
}

fn parse_positive_u32(value: &str) -> Option<u32> {
    let number = value.parse::<u32>().ok()?;
    (number > 0).then_some(number)
}

fn parse_disc_number_suffix(token: &str) -> Option<u32> {
    for prefix in ["disc", "cd", "disk"] {
        if let Some(rest) = token.strip_prefix(prefix) {
            if rest.is_empty() {
                return None;
            }
            if rest.chars().all(|ch| ch.is_ascii_digit()) {
                return parse_positive_u32(rest);
            }
        }
    }
    None
}

fn infer_disc_from_designator(value: &str) -> Option<u32> {
    let normalized = normalize_lookup_key(value);
    let tokens: Vec<&str> = normalized
        .split(|ch: char| !ch.is_ascii_alphanumeric())
        .filter(|token| !token.is_empty())
        .collect();
    if tokens.is_empty() {
        return None;
    }

    let last = tokens[tokens.len() - 1];
    if let Some(disc) = parse_disc_number_suffix(last) {
        return Some(disc);
    }

    if tokens.len() < 2 {
        return None;
    }
    let prev = tokens[tokens.len() - 2];
    if matches!(prev, "disc" | "cd" | "disk") {
        return parse_positive_u32(last);
    }

    None
}

fn parse_disc_number_from_cue_value(raw: &str) -> Option<u32> {
    let normalized = normalize_lookup_key(&parse_cue_value(raw)?);
    normalized
        .split(|ch: char| !ch.is_ascii_digit())
        .find(|token| !token.is_empty())
        .and_then(parse_positive_u32)
}

fn parse_cue_disc_number_line(line: &str) -> Option<u32> {
    let mut candidate = line.trim();
    if candidate
        .get(..4)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("REM "))
    {
        candidate = candidate.get(4..)?.trim_start();
    }

    let upper = candidate.to_ascii_uppercase();
    for key in ["DISCNUMBER", "DISCNO", "DISC"] {
        let Some(rest) = candidate.get(key.len()..) else {
            continue;
        };
        if !upper.starts_with(key) {
            continue;
        }
        let Some(first) = rest.chars().next() else {
            continue;
        };
        if !(first.is_whitespace() || matches!(first, '=' | ':')) {
            continue;
        }
        let value =
            rest.trim_start_matches(|ch: char| ch.is_whitespace() || matches!(ch, '=' | ':'));
        return parse_disc_number_from_cue_value(value);
    }
    None
}

pub(super) fn infer_cue_disc_number(cue_path: &Path, explicit_disc: Option<u32>) -> Option<u32> {
    let parent_disc = cue_path
        .parent()
        .and_then(|parent| parent.file_name())
        .and_then(|value| value.to_str())
        .and_then(infer_disc_from_designator);
    let stem_disc = cue_path
        .file_stem()
        .and_then(|value| value.to_str())
        .and_then(infer_disc_from_designator);

    let mut resolved = None;
    for disc in [explicit_disc, parent_disc, stem_disc]
        .into_iter()
        .flatten()
    {
        if disc == 0 {
            continue;
        }
        match resolved {
            None => resolved = Some(disc),
            Some(existing) if existing == disc => {}
            Some(_) => return None,
        }
    }
    resolved
}

pub(super) fn parse_cue_timestamp_to_frames(raw: &str) -> Option<u32> {
    let mut parts = raw.trim().split(':');
    let mm = parts.next()?.parse::<u32>().ok()?;
    let ss = parts.next()?.parse::<u32>().ok()?;
    let ff = parts.next()?.parse::<u32>().ok()?;
    if parts.next().is_some() {
        return None;
    }
    mm.checked_mul(60 * 75)?
        .checked_add(ss.checked_mul(75)?)?
        .checked_add(ff)
}

pub(super) fn frames_to_ms(frames: u32) -> u64 {
    ((frames as u64) * 1000) / 75
}

pub(super) fn parse_cue_sheet(text: &str) -> ParsedCueSheet {
    let text = text.strip_prefix('\u{feff}').unwrap_or(text);
    let mut parsed = ParsedCueSheet::default();
    let mut current_file_ref: Option<String> = None;
    let mut current_track: Option<ParsedCueTrack> = None;

    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }

        if parsed.disc_number.is_none() {
            parsed.disc_number = parse_cue_disc_number_line(line);
            if parsed.disc_number.is_some() {
                continue;
            }
        }

        if let Some(rest) = line.strip_prefix("FILE ") {
            let next_file_ref = parse_cue_file_ref(rest);
            if let Some(track) = current_track.as_mut()
                && track.index01_frames.is_none()
            {
                track.file_ref = next_file_ref.clone().unwrap_or_default();
                current_file_ref = next_file_ref;
                continue;
            }
            if let Some(track) = current_track.take() {
                parsed.tracks.push(track);
            }
            current_file_ref = next_file_ref;
            continue;
        }

        if let Some(rest) = line.strip_prefix("TRACK ") {
            if let Some(track) = current_track.take() {
                parsed.tracks.push(track);
            }

            let mut parts = rest.split_whitespace();
            let Some(track_no) = parts.next().and_then(|value| value.parse::<u32>().ok()) else {
                current_track = None;
                continue;
            };

            current_track = Some(ParsedCueTrack {
                track_no,
                file_ref: current_file_ref.clone().unwrap_or_default(),
                title: None,
                performer: None,
                comments: CueComments::default(),
                index00_frames: None,
                index01_frames: None,
            });
            continue;
        }

        if let Some(rest) = line.strip_prefix("TITLE ") {
            if let Some(track) = current_track.as_mut() {
                track.title = parse_cue_value(rest);
            } else {
                parsed.album_title = parse_cue_value(rest);
            }
            continue;
        }

        if let Some(rest) = line.strip_prefix("PERFORMER ") {
            if let Some(track) = current_track.as_mut() {
                track.performer = parse_cue_value(rest);
            } else {
                parsed.album_performer = parse_cue_value(rest);
            }
            continue;
        }

        if let Some((key, value)) = parse_cue_comment(line) {
            let comments = match current_track.as_mut() {
                Some(track) => &mut track.comments,
                None => &mut parsed.comments,
            };
            let slot = if key.eq_ignore_ascii_case("DATE") {
                &mut comments.date
            } else if key.eq_ignore_ascii_case("GENRE") {
                &mut comments.genre
            } else {
                continue;
            };
            *slot = parse_cue_value(value);
            continue;
        }

        if let Some(rest) = line.strip_prefix("INDEX ") {
            let Some(track) = current_track.as_mut() else {
                continue;
            };
            let mut parts = rest.split_whitespace();
            let Some(index_no) = parts.next().and_then(|value| value.parse::<u32>().ok()) else {
                continue;
            };
            let Some(frames) = parts.next().and_then(parse_cue_timestamp_to_frames) else {
                continue;
            };

            match index_no {
                0 => track.index00_frames = Some(frames),
                1 => track.index01_frames = Some(frames),
                _ => {}
            }
            continue;
        }
    }

    if let Some(track) = current_track.take() {
        parsed.tracks.push(track);
    }

    parsed
}

pub(super) fn build_audio_lookup(audio_entries: &[Entry]) -> AudioLookup {
    let mut by_path = HashMap::new();
    let mut by_name = HashMap::new();
    let mut by_stem = HashMap::new();
    let mut by_id = HashMap::new();

    for entry in audio_entries {
        let Some(entry_id) = entry.db_id else {
            continue;
        };

        let audio_ref = AudioEntryRef {
            entry_id,
            file_path: entry.full_path.clone(),
        };

        by_path.insert(
            normalize_path_for_lookup(&entry.full_path),
            audio_ref.clone(),
        );
        by_id.insert(entry_id, audio_ref.clone());

        if let Some(name) = entry
            .full_path
            .file_name()
            .and_then(|value| value.to_str())
            .map(normalize_lookup_key)
        {
            by_name.entry(name).or_insert(audio_ref.clone());
        }

        if let Some(stem) = entry
            .full_path
            .file_stem()
            .and_then(|value| value.to_str())
            .map(normalize_lookup_key)
        {
            by_stem
                .entry(stem)
                .or_insert_with(Vec::new)
                .push(audio_ref.clone());
        }
    }

    AudioLookup {
        by_path,
        by_name,
        by_stem,
        by_id,
    }
}

/// The text of the cue sheet, from the file `roots` allow it to lead to.
async fn read_cue_text(cue_entry: &Entry, roots: &Arc<MediaRoots>) -> anyhow::Result<String> {
    let (path, roots) = (cue_entry.full_path.clone(), Arc::clone(roots));
    let target = tokio::task::spawn_blocking(move || roots.resolve(&path))
        .await
        .context("cue path resolution task panicked")??;
    tokio::fs::read_to_string(target).await.map_err(Into::into)
}

/// The audio entries `lookup` holds at the paths a cue sheet's tracks name; none when the sheet
/// can't be read, as parsing it reports, and `None` when that may change on a later read.
pub(super) async fn cue_audio_entry_ids(
    cue_entry: &Entry,
    lookup: &AudioLookup,
    roots: &Arc<MediaRoots>,
) -> Option<Vec<DbId>> {
    let text = match read_cue_text(cue_entry, roots).await {
        Ok(text) => text,
        Err(err) => return (!super::ReadError::from(&err).transient).then(Vec::new),
    };
    let ids = parse_cue_sheet(&text)
        .tracks
        .iter()
        .filter(|track| !track.file_ref.trim().is_empty())
        .filter_map(|track| {
            lookup
                .by_path
                .get(&normalize_path_for_lookup(&cue_file_path(
                    &cue_entry.full_path,
                    &track.file_ref,
                )))
        })
        .map(|audio| audio.entry_id)
        .collect();
    Some(ids)
}

/// A cue sheet's tracks as read against a group's audio.
pub(super) struct SheetTracks {
    pub(super) tracks: Vec<TrackMetadata>,
    /// The audio its tracks play, which it claims.
    pub(super) claimed: HashSet<DbId>,
    /// The segment each of its tracks names, playable or not, as `(audio, source key)`.
    pub(super) named: Vec<(DbId, String)>,
}

/// Reads a cue sheet's tracks against the audio entries of `lookup`. A track whose file
/// reference names none of them plays the audio entry its stored cue track did, per `links`, when
/// that entry is among them, as when the audio was moved or renamed on its own.
pub(super) async fn parse_cue_metadata_for_entry(
    cue_entry: &Entry,
    lookup: &AudioLookup,
    links: Option<&HashMap<u32, DbId>>,
    roots: &Arc<MediaRoots>,
) -> anyhow::Result<SheetTracks> {
    let audio_by_path = &lookup.by_path;
    let audio_by_name = &lookup.by_name;
    let audio_by_stem = &lookup.by_stem;
    let cue_entry_id = cue_entry
        .db_id
        .ok_or_else(|| anyhow!("cue entry missing db_id for {:?}", cue_entry.full_path))?;
    let cue_text = read_cue_text(cue_entry, roots)
        .await
        .with_context(|| format!("failed to read cue file: {}", cue_entry.full_path.display()))?;

    let parsed_sheet = parse_cue_sheet(&cue_text);
    let source_hash = cue_entry
        .hash
        .clone()
        .unwrap_or_else(|| format!("{:032x}", xxh3::hash128_with_seed(cue_text.as_bytes(), 0)));

    let album_title = parsed_sheet.album_title.clone().or_else(|| {
        cue_entry
            .full_path
            .file_stem()
            .and_then(|value| value.to_str())
            .filter(|value| !value.trim().is_empty())
            .map(normalize_unicode_nfc)
    });
    let album_credits = parse_artist_credits(&parsed_sheet.album_performer, None);
    let inferred_disc = infer_cue_disc_number(&cue_entry.full_path, parsed_sheet.disc_number);

    let mut resolved_tracks = Vec::new();
    let mut named = Vec::new();
    let mut missing_index01_tracks = Vec::new();
    let mut unresolved_audio_tracks = Vec::new();
    for track in parsed_sheet.tracks {
        let linked = links
            .and_then(|links| links.get(&track.track_no))
            .and_then(|audio_id| lookup.by_id.get(audio_id));
        let audio_entry = resolve_audio_entry_for_cue_track(
            &cue_entry.full_path,
            &track.file_ref,
            linked,
            audio_by_path,
            audio_by_name,
            audio_by_stem,
        );
        named.extend(audio_entry.as_ref().map(|audio| {
            let key = build_cue_source_key(&cue_entry.id, track.track_no);
            (audio.entry_id, key)
        }));

        let Some(index01_frames) = track.index01_frames else {
            missing_index01_tracks.push(track.track_no);
            tracing::debug!(
                path = %cue_entry.full_path.display(),
                track_no = track.track_no,
                "skipping cue track without INDEX 01"
            );
            continue;
        };
        let Some(audio_entry) = audio_entry else {
            unresolved_audio_tracks.push((track.track_no, track.file_ref.clone()));
            tracing::debug!(
                path = %cue_entry.full_path.display(),
                track_no = track.track_no,
                file_ref = %track.file_ref,
                "skipping cue track because referenced audio file was not found in scanned entries"
            );
            continue;
        };

        resolved_tracks.push(ResolvedCueTrack {
            track_no: track.track_no,
            title: track.title,
            performer: track.performer,
            comments: track.comments,
            audio_entry,
            index00_frames: track.index00_frames,
            index01_frames,
        });
    }

    if !missing_index01_tracks.is_empty() {
        tracing::warn!(
            path = %cue_entry.full_path.display(),
            skipped_count = missing_index01_tracks.len(),
            "skipped cue tracks without INDEX 01"
        );
    }
    if !unresolved_audio_tracks.is_empty() {
        tracing::warn!(
            path = %cue_entry.full_path.display(),
            skipped_count = unresolved_audio_tracks.len(),
            "skipped cue tracks because referenced audio files were not found in scanned entries"
        );
    }

    if resolved_tracks.is_empty() {
        return Ok(SheetTracks {
            tracks: Vec::new(),
            claimed: HashSet::new(),
            named,
        });
    }

    let track_total = resolved_tracks.len() as u32;
    let mut claimed_audio_entries = HashSet::new();
    let mut metadata = Vec::with_capacity(resolved_tracks.len());

    // Read from each audio file itself, so segments keep their format and length even when the
    // file's embedded tags are missing or rejected.
    let mut audio_format: HashMap<DbId, SourceFormat> = HashMap::new();
    {
        let mut probed = HashSet::new();
        for track in &resolved_tracks {
            if !probed.insert(track.audio_entry.entry_id) {
                continue;
            }
            let (path, roots) = (track.audio_entry.file_path.clone(), Arc::clone(roots));
            if let Ok(Some(format)) =
                tokio::task::spawn_blocking(move || probe_audio_file(&roots.admits_file(&path)?))
                    .await
            {
                audio_format.insert(track.audio_entry.entry_id, format);
            }
        }
    }

    for (index, track) in resolved_tracks.iter().enumerate() {
        claimed_audio_entries.insert(track.audio_entry.entry_id);

        // A bound is stored only where it cuts the file: a track starting with its file has no
        // start, and the last on its file no end.
        let start_ms = frames_to_ms(track.index01_frames);
        let end_ms = resolved_tracks
            .iter()
            .skip(index + 1)
            .find(|candidate| candidate.audio_entry.entry_id == track.audio_entry.entry_id)
            .map(|candidate| frames_to_ms(candidate.index01_frames));
        let format = audio_format
            .get(&track.audio_entry.entry_id)
            .copied()
            .unwrap_or_default();
        let duration_ms = end_ms
            .or(format.file_duration_ms)
            .map(|end| end.saturating_sub(start_ms));

        let track_title = track
            .title
            .clone()
            .or_else(|| Some(format!("Track {:02}", track.track_no)));
        let mut credits = [&track.performer, &parsed_sheet.album_performer]
            .into_iter()
            .map(|performer| parse_artist_credits(performer, track.title.as_deref()))
            .find(|credits| !credits.artists.is_empty())
            .unwrap_or_default();
        credits.add_relations(album_credits.relations.iter().cloned());
        let date = track
            .comments
            .date
            .as_deref()
            .or(parsed_sheet.comments.date.as_deref());
        let genres = split_genres(track.comments.genre.as_deref())
            .or_else(|| split_genres(parsed_sheet.comments.genre.as_deref()));

        metadata.push(TrackMetadata {
            entry_db_id: track.audio_entry.entry_id,
            format,
            album: album_title.clone(),
            album_artists: (!album_credits.artists.is_empty())
                .then(|| album_credits.artists.clone()),
            date: date.and_then(normalize_release_date),
            year: extract_year(date, None).or_else(|| {
                extract_year_from_file_path_for_canonical(
                    &track.audio_entry.file_path.to_string_lossy(),
                )
            }),
            title: track_title,
            artists: (!credits.artists.is_empty()).then_some(credits.artists),
            artist_relations: credits.relations,
            disc: inferred_disc,
            disc_total: None,
            track: Some(track.track_no),
            track_total: Some(track_total),
            duration_ms,
            genres,
            label: None,
            catalog_number: None,
            sort_names: Default::default(),
            media_formats: Vec::new(),
            barcode: None,
            release_types: Default::default(),
            source_kind: Some(SOURCE_KIND_CUE.to_string()),
            source_key: build_cue_source_key(&cue_entry.id, track.track_no),
            segment_start_ms: (start_ms > 0).then_some(start_ms),
            segment_end_ms: end_ms,
            cue_sheet_entry_id: Some(cue_entry_id),
            cue_sheet_hash: Some(source_hash.clone()),
            cue_track_no: Some(track.track_no),
            cue_audio_entry_id: Some(track.audio_entry.entry_id),
            cue_index00_frames: track.index00_frames,
            cue_index01_frames: Some(track.index01_frames),
            track_gain_db: None,
            album_gain_db: None,
            embedded_lyrics: Default::default(),
        });
    }

    Ok(SheetTracks {
        tracks: metadata,
        claimed: claimed_audio_entries,
        named,
    })
}

fn probe_audio_file(path: &Path) -> Option<SourceFormat> {
    Some(super::read_tagged_file(path, false).ok()?.format)
}

/// The path a cue sheet's file reference names, relative to the sheet, with `..` resolved.
fn cue_file_path(cue_path: &Path, file_ref: &str) -> PathBuf {
    let candidate = PathBuf::from(file_ref.replace('\\', "/"));
    let joined = if candidate.is_absolute() {
        candidate
    } else {
        cue_path
            .parent()
            .unwrap_or_else(|| Path::new(""))
            .join(candidate)
    };
    let mut resolved = PathBuf::new();
    for component in joined.components() {
        match component {
            std::path::Component::ParentDir => {
                resolved.pop();
            }
            std::path::Component::CurDir => {}
            component => resolved.push(component),
        }
    }
    resolved
}

/// The audio entry a cue track's file reference names: the one at its exact path, else the one
/// its stored cue track played (`linked`), as after the audio moved, else one matching by name or
/// stem.
pub(super) fn resolve_audio_entry_for_cue_track(
    cue_path: &Path,
    file_ref: &str,
    linked: Option<&AudioEntryRef>,
    audio_by_path: &HashMap<String, AudioEntryRef>,
    audio_by_name: &HashMap<String, AudioEntryRef>,
    audio_by_stem: &HashMap<String, Vec<AudioEntryRef>>,
) -> Option<AudioEntryRef> {
    if file_ref.trim().is_empty() {
        return None;
    }
    let normalized_ref = file_ref.replace('\\', "/");
    let resolved = cue_file_path(cue_path, file_ref);

    let lookup_key = normalize_path_for_lookup(&resolved);
    if let Some(audio_entry) = audio_by_path.get(&lookup_key) {
        return Some(audio_entry.clone());
    }
    if let Some(audio_entry) = linked {
        return Some(audio_entry.clone());
    }

    let name_key = resolved
        .file_name()
        .and_then(|value| value.to_str())
        .map(normalize_lookup_key)?;
    if let Some(audio_entry) = audio_by_name.get(&name_key) {
        return Some(audio_entry.clone());
    }

    let stem_key = resolved
        .file_stem()
        .and_then(|value| value.to_str())
        .map(normalize_lookup_key)?;
    if let Some(candidates) = audio_by_stem.get(&stem_key)
        && candidates.len() == 1
    {
        return candidates.first().cloned();
    }

    // Keep a literal fallback for malformed CUE refs that include slash-like
    // characters inside filenames (e.g. "w/o"), which Path parsing treats as
    // separators.
    let raw_name_key = normalize_lookup_key(&normalized_ref);
    if let Some(audio_entry) = audio_by_name.get(&raw_name_key) {
        return Some(audio_entry.clone());
    }

    let raw_stem_key = normalized_ref
        .rsplit_once('.')
        .map(|(stem, _)| stem)
        .unwrap_or(normalized_ref.as_str());
    match audio_by_stem.get(&normalize_lookup_key(raw_stem_key)) {
        Some(candidates) if candidates.len() == 1 => candidates.first().cloned(),
        _ => None,
    }
}

pub(super) fn build_embedded_source_key(entry_public_id: &str) -> String {
    format!("entry:{entry_public_id}:embedded")
}

pub(super) fn build_cue_source_key(cue_entry_public_id: &str, track_no: u32) -> String {
    format!("cue:{cue_entry_public_id}:track:{track_no}")
}

pub(super) fn has_album(track: &TrackMetadata) -> bool {
    track
        .album
        .as_deref()
        .is_some_and(|album| !album.trim().is_empty())
}

/// What the read of a group's audio says of the cue tracks on it.
pub(super) struct AudioStates<'a> {
    /// The files whose tags a scan accepts, which give the cue tracks on them their album.
    pub(super) tagged: &'a HashSet<DbId>,
    pub(super) unplayable: &'a HashSet<DbId>,
}

impl AudioStates<'_> {
    /// Whether a sheet with `tracks` yields: whether a track of playable audio has an album.
    fn yields(&self, tracks: &[TrackMetadata]) -> bool {
        tracks.iter().any(|track| {
            let audio = track.entry_db_id;
            !self.unplayable.contains(&audio) && (has_album(track) || self.tagged.contains(&audio))
        })
    }
}

/// A cue sheet as the read found it.
pub(super) enum SheetRead {
    Parsed(SheetTracks),
    /// It couldn't be read or parsed.
    Failed {
        transient: bool,
    },
}

/// Entries joined into connected components.
#[derive(Default)]
pub(crate) struct Components(HashMap<DbId, DbId>);

impl Components {
    pub(crate) fn root(&mut self, entry: DbId) -> DbId {
        let mut top = entry;
        while let Some(&parent) = self.0.get(&top).filter(|&&parent| parent != top) {
            top = parent;
        }
        self.0.insert(entry, top);
        top
    }

    pub(crate) fn join(&mut self, a: DbId, b: DbId) {
        let (a, b) = (self.root(a), self.root(b));
        if a != b {
            self.0.insert(a, b);
        }
    }

    pub(crate) fn contains(&self, entry: DbId) -> bool {
        self.0.contains_key(&entry)
    }

    pub(crate) fn entries(&self) -> Vec<DbId> {
        self.0.keys().copied().collect()
    }
}

/// The sheets and audio whose claims wait on a full read: those linked, through the audio each
/// sheet names or its stored tracks play, as `links` gives them, to audio in `unread` or to a sheet
/// that couldn't be read for now. Such a sheet may name any audio beside it, so it links to all of
/// that too.
pub(super) fn deferred(
    sheets: &[(&Entry, SheetRead)],
    links: &super::CueLinks,
    lookup: &AudioLookup,
    unread: &HashSet<DbId>,
) -> HashSet<DbId> {
    let mut components = Components::default();
    let mut missed = Vec::new();
    for (cue_entry, read) in sheets {
        let Some(sheet) = cue_entry.db_id else {
            continue;
        };
        components.root(sheet);
        let stored = links.get(&sheet).into_iter().flat_map(HashMap::values);
        let named = match read {
            SheetRead::Parsed(sheet) => sheet.named.iter().map(|(audio, _)| *audio).collect(),
            SheetRead::Failed {
                transient: false, ..
            } => Vec::new(),
            SheetRead::Failed {
                transient: true, ..
            } => {
                missed.push(sheet);
                let folder = cue_entry.full_path.parent();
                lookup
                    .by_id
                    .values()
                    .filter(|audio| audio.file_path.parent() == folder)
                    .map(|audio| audio.entry_id)
                    .collect()
            }
        };
        for audio in stored.copied().chain(named) {
            components.join(sheet, audio);
        }
    }
    missed.extend(
        unread
            .iter()
            .copied()
            .filter(|&audio| components.contains(audio)),
    );
    let roots = missed
        .into_iter()
        .map(|entry| components.root(entry))
        .collect::<HashSet<_>>();
    components
        .entries()
        .into_iter()
        .filter(|&entry| roots.contains(&components.root(entry)))
        .collect()
}

/// The audio a group's cue sheets claim, each file going to the first sheet that yields and
/// claims none of the files an earlier one did.
#[derive(Default)]
pub(super) struct Claims {
    /// The tracks of the sheets that claimed their audio.
    pub(super) tracks: Vec<TrackMetadata>,
    /// The files a sheet claimed, read for their sheet rather than whole.
    pub(super) claimed: HashSet<DbId>,
    /// The sheets an earlier one outbid, with the segments each would have yielded, as
    /// `(audio, source key)`.
    pub(super) outbid: HashMap<DbId, Vec<(DbId, String)>>,
    /// The segments each sheet that claimed its audio names, as `(audio, source key)`, whether or
    /// not they yield.
    pub(super) references: HashMap<DbId, Vec<(DbId, String)>>,
    /// The sheets that yield nothing for want of an album.
    pub(super) untitled: HashSet<DbId>,
    /// The files that sheets yielding nothing played, which no other sheet takes: they keep their
    /// segments rather than be read whole.
    pub(super) unreadable: HashSet<DbId>,
}

impl Claims {
    /// Settles the claims of `sheets`, none of which waits on a full read. A sheet that yields
    /// nothing, as one that couldn't be read, as one in a legacy encoding can't, claims nothing,
    /// though the audio its stored tracks play, as `links` gives them, keeps their segments unless
    /// another sheet takes it; one naming audio an earlier sheet claimed is outbid.
    pub(super) fn settle<'a>(
        sheets: impl IntoIterator<Item = (&'a Entry, SheetRead)>,
        links: &super::CueLinks,
        states: &AudioStates<'_>,
        skipped: &mut Vec<super::SkipRecord>,
    ) -> Self {
        let mut claims = Self::default();
        let mut broken = Vec::new();
        for (cue_entry, read) in sheets {
            let Some(sheet) = cue_entry.db_id else {
                continue;
            };
            let stored = links.get(&sheet).into_iter().flat_map(HashMap::values);
            let SheetRead::Parsed(read) = read else {
                broken.extend(stored);
                continue;
            };
            let (tracks, audio) = (read.tracks, read.claimed);
            if !states.yields(&tracks) {
                broken.extend(stored);
                if tracks
                    .iter()
                    .any(|track| !states.unplayable.contains(&track.entry_db_id))
                {
                    claims.untitled.insert(sheet);
                }
                continue;
            }
            if audio.iter().any(|audio| claims.claimed.contains(audio)) {
                tracing::warn!(
                    path = %cue_entry.full_path.display(),
                    "skipping cue file because its audio entries are already claimed by another cue"
                );
                skipped.push(super::SkipRecord {
                    path: cue_entry.full_path.clone(),
                    reason: super::SkipReason::CueAlreadyClaimed,
                });
                claims.outbid.insert(sheet, read.named);
                continue;
            }
            claims.claimed.extend(audio);
            claims.tracks.extend(tracks);
            claims.references.insert(sheet, read.named);
        }
        claims.unreadable = broken
            .into_iter()
            .filter(|audio| !claims.claimed.contains(audio))
            .collect();
        claims
    }
}

pub(super) fn merge_embedded_into_cue_metadata(
    cue: &mut TrackMetadata,
    embedded: &TrackMetadata,
    preserve_cue_track_identity: bool,
) {
    /// Overwrites `dst` with `src` when `src` is `Some` (and non-empty for `Vec` values).
    fn merge_opt<T: Clone>(dst: &mut Option<T>, src: &Option<T>) {
        if src.is_some() {
            *dst = src.clone();
        }
    }

    fn merge_opt_vec<T: Clone>(dst: &mut Option<Vec<T>>, src: &Option<Vec<T>>) {
        if src.as_ref().is_some_and(|v| !v.is_empty()) {
            *dst = src.clone();
        }
    }

    // The sheet's probe of the audio failed, as it can for now, while this read of it didn't.
    if cue.format == SourceFormat::default() {
        cue.format = embedded.format;
        if cue.duration_ms.is_none() {
            cue.duration_ms = cue
                .format
                .file_duration_ms
                .map(|file_ms| file_ms.saturating_sub(cue.segment_start_ms.unwrap_or(0)));
        }
    }

    merge_opt(&mut cue.album, &embedded.album);
    merge_opt_vec(&mut cue.album_artists, &embedded.album_artists);
    // Each sort value applies only to a name equal to the one it sorts.
    cue.sort_names = embedded.sort_names.clone();
    if embedded.date.is_some() || embedded.year.is_some() {
        cue.date = embedded.date.clone();
        cue.year = embedded.year;
    }
    merge_opt_vec(&mut cue.genres, &embedded.genres);
    merge_opt(&mut cue.album_gain_db, &embedded.album_gain_db);
    merge_opt(&mut cue.barcode, &embedded.barcode);
    if !embedded.media_formats.is_empty() {
        cue.media_formats = embedded.media_formats.clone();
    }
    if !embedded.release_types.is_empty() {
        cue.release_types = embedded.release_types.clone();
    }
    for relation in &embedded.artist_relations {
        if !cue
            .artist_relations
            .iter()
            .any(|existing| existing == relation)
        {
            cue.artist_relations.push(relation.clone());
        }
    }

    if !preserve_cue_track_identity {
        merge_opt(&mut cue.title, &embedded.title);
        merge_opt(&mut cue.track_gain_db, &embedded.track_gain_db);
        merge_opt_vec(&mut cue.artists, &embedded.artists);
    }
}

pub(crate) fn sort_track_metadata(metadata: &mut [TrackMetadata]) {
    metadata.sort_by(|a, b| {
        let artist_key = |t: &TrackMetadata| {
            normalize_lookup_key(
                &t.album_artists
                    .as_ref()
                    .map(|value| value.join(", "))
                    .unwrap_or_default(),
            )
        };

        artist_key(a)
            .cmp(&artist_key(b))
            .then_with(|| a.year.unwrap_or(0).cmp(&b.year.unwrap_or(0)))
            .then_with(|| {
                let a_album = normalize_lookup_key(a.album.as_deref().unwrap_or(""));
                let b_album = normalize_lookup_key(b.album.as_deref().unwrap_or(""));
                a_album.cmp(&b_album)
            })
            .then_with(|| a.disc.unwrap_or(1).cmp(&b.disc.unwrap_or(1)))
            .then_with(|| a.track.unwrap_or(0).cmp(&b.track.unwrap_or(0)))
            .then_with(|| {
                let a_title = normalize_lookup_key(a.title.as_deref().unwrap_or(""));
                let b_title = normalize_lookup_key(b.title.as_deref().unwrap_or(""));
                a_title.cmp(&b_title)
            })
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::metadata::tests::file_entry;

    fn around(root: &Path) -> Arc<MediaRoots> {
        Arc::new(MediaRoots::around([root.to_path_buf()]))
    }

    fn test_track(entry_id: i64) -> super::TrackMetadata {
        super::TrackMetadata {
            entry_db_id: DbId(entry_id),
            format: Default::default(),
            album: None,
            album_artists: None,
            date: None,
            year: None,
            title: None,
            artists: None,
            artist_relations: Vec::new(),
            disc: None,
            disc_total: None,
            track: None,
            track_total: None,
            duration_ms: None,
            genres: None,
            label: None,
            catalog_number: None,
            sort_names: Default::default(),
            media_formats: Vec::new(),
            barcode: None,
            release_types: Default::default(),
            source_kind: None,
            source_key: format!("entry:{entry_id}:embedded"),
            segment_start_ms: None,
            segment_end_ms: None,
            cue_sheet_entry_id: None,
            cue_sheet_hash: None,
            cue_track_no: None,
            cue_audio_entry_id: None,
            cue_index00_frames: None,
            cue_index01_frames: None,
            track_gain_db: None,
            album_gain_db: None,
            embedded_lyrics: Default::default(),
        }
    }

    #[test]
    fn a_stored_link_wins_over_a_stem_match_once_the_named_file_is_gone() {
        let renamed = AudioEntryRef {
            entry_id: DbId(1),
            file_path: PathBuf::from("/music/Album/renamed.flac"),
        };
        let wav = AudioEntryRef {
            entry_id: DbId(2),
            file_path: PathBuf::from("/music/Album/first.wav"),
        };
        let mut by_path = HashMap::new();
        by_path.insert(normalize_path_for_lookup(&wav.file_path), wav.clone());
        let mut by_stem = HashMap::new();
        by_stem.insert(normalize_lookup_key("first"), vec![wav.clone()]);
        let cue = Path::new("/music/Album/album.cue");

        let moved = resolve_audio_entry_for_cue_track(
            cue,
            "first.flac",
            Some(&renamed),
            &by_path,
            &HashMap::new(),
            &by_stem,
        );
        assert_eq!(moved.map(|audio| audio.entry_id), Some(DbId(1)));
        let named = resolve_audio_entry_for_cue_track(
            cue,
            "first.wav",
            Some(&renamed),
            &by_path,
            &HashMap::new(),
            &by_stem,
        );
        assert_eq!(named.map(|audio| audio.entry_id), Some(DbId(2)));
    }

    #[test]
    fn merge_embedded_into_cue_takes_the_format_its_probe_missed() {
        let file = SourceFormat {
            container: Some(lyra_db::track_sources::SourceContainer::Flac),
            file_duration_ms: Some(12_000),
            ..SourceFormat::default()
        };
        let mut embedded = test_track(1);
        embedded.format = file;

        let mut tail = test_track(1);
        tail.segment_start_ms = Some(4_000);
        merge_embedded_into_cue_metadata(&mut tail, &embedded, true);
        assert_eq!(tail.format, file);
        assert_eq!(tail.duration_ms, Some(8_000));

        let mut cut = test_track(1);
        cut.segment_end_ms = Some(4_000);
        cut.duration_ms = Some(4_000);
        merge_embedded_into_cue_metadata(&mut cut, &embedded, true);
        assert_eq!(
            cut.duration_ms,
            Some(4_000),
            "an end still bounds the segment"
        );

        let mut probed = test_track(1);
        probed.format = SourceFormat {
            bitrate_bps: Some(900_000),
            ..file
        };
        merge_embedded_into_cue_metadata(&mut probed, &embedded, true);
        assert_eq!(
            probed.format.bitrate_bps,
            Some(900_000),
            "a probed format stays"
        );
    }

    #[test]
    fn merge_embedded_into_cue_prefers_embedded_descriptive_fields() {
        let mut cue = test_track(1);
        cue.album = Some("TV........................".to_string());
        cue.album_artists = Some(vec!["....".to_string()]);
        cue.title = Some("Cue Track".to_string());
        cue.artists = Some(vec!["Cue Performer".to_string()]);
        cue.disc = Some(2);
        cue.track = Some(32);
        cue.track_total = Some(32);

        let mut embedded = test_track(1);
        embedded.album = Some("TVアニメ「【推しの子】」オリジナルサウンドトラック".to_string());
        embedded.album_artists = Some(vec!["伊賀拓郎".to_string()]);
        embedded.date = Some("2023".to_string());
        embedded.year = Some(2023);
        embedded.title = Some("True Friends (w／o Gt.Solo)".to_string());
        embedded.artists = Some(vec!["Kengo Morimoto".to_string()]);
        embedded.genres = Some(vec!["Soundtrack".to_string()]);
        embedded.disc_total = Some(1);

        merge_embedded_into_cue_metadata(&mut cue, &embedded, false);

        assert_eq!(
            cue.album.as_deref(),
            Some("TVアニメ「【推しの子】」オリジナルサウンドトラック")
        );
        assert_eq!(cue.album_artists, Some(vec!["伊賀拓郎".to_string()]));
        assert_eq!(cue.date.as_deref(), Some("2023"));
        assert_eq!(cue.year, Some(2023));
        assert_eq!(cue.title.as_deref(), Some("True Friends (w／o Gt.Solo)"));
        assert_eq!(cue.artists, Some(vec!["Kengo Morimoto".to_string()]));
        assert_eq!(cue.genres, Some(vec!["Soundtrack".to_string()]));
        // Structural CUE fields stay authoritative.
        assert_eq!(cue.disc, Some(2));
        assert_eq!(cue.track, Some(32));
        assert_eq!(cue.track_total, Some(32));
        assert_eq!(cue.disc_total, None);
    }

    #[test]
    fn merge_embedded_into_cue_keeps_cue_fields_when_embedded_missing() {
        let mut cue = test_track(1);
        cue.album = Some("Cue Album".to_string());
        cue.title = Some("Cue Title".to_string());
        cue.artists = Some(vec!["Cue Artist".to_string()]);
        cue.year = Some(2024);

        let embedded = test_track(1);
        merge_embedded_into_cue_metadata(&mut cue, &embedded, false);

        assert_eq!(cue.album.as_deref(), Some("Cue Album"));
        assert_eq!(cue.title.as_deref(), Some("Cue Title"));
        assert_eq!(cue.artists, Some(vec!["Cue Artist".to_string()]));
        assert_eq!(cue.year, Some(2024));
    }

    #[test]
    fn merge_embedded_into_cue_preserves_cue_track_identity_for_single_file_cues() {
        let mut cue = test_track(1);
        cue.album = Some("Cue Album".to_string());
        cue.title = Some("Cue Track".to_string());
        cue.artists = Some(vec!["Cue Performer".to_string()]);

        let mut embedded = test_track(1);
        embedded.album = Some("Embedded Album".to_string());
        embedded.date = Some("2023".to_string());
        embedded.year = Some(2023);
        embedded.title = Some("Container Title".to_string());
        embedded.artists = Some(vec!["Container Artist".to_string()]);
        embedded.genres = Some(vec!["Soundtrack".to_string()]);

        merge_embedded_into_cue_metadata(&mut cue, &embedded, true);

        assert_eq!(cue.album.as_deref(), Some("Embedded Album"));
        assert_eq!(cue.date.as_deref(), Some("2023"));
        assert_eq!(cue.year, Some(2023));
        assert_eq!(cue.genres, Some(vec!["Soundtrack".to_string()]));
        assert_eq!(cue.title.as_deref(), Some("Cue Track"));
        assert_eq!(cue.artists, Some(vec!["Cue Performer".to_string()]));
    }

    #[test]
    fn merge_embedded_into_cue_keeps_the_embedded_release_types() {
        let mut embedded = test_track(1);
        embedded.release_types = lyra_metadata::parse_release_types(["album", "live"]);
        for preserve_cue_track_identity in [false, true] {
            let mut cue = test_track(1);
            merge_embedded_into_cue_metadata(&mut cue, &embedded, preserve_cue_track_identity);
            assert_eq!(cue.release_types, embedded.release_types);
        }
    }

    #[test]
    fn merge_embedded_into_cue_keeps_the_embedded_sort_tags() {
        let mut embedded = test_track(1);
        embedded.title = Some("Container Title".to_string());
        embedded.sort_names.titles = vec![lyra_metadata::SortName {
            name: "Container Title".to_string(),
            sort_name: "Title, Container".to_string(),
        }];
        for preserve_cue_track_identity in [false, true] {
            let mut cue = test_track(1);
            cue.title = Some("Cue Track".to_string());
            merge_embedded_into_cue_metadata(&mut cue, &embedded, preserve_cue_track_identity);
            assert_eq!(cue.sort_names, embedded.sort_names);
            // A sort value applies only to the title it sorts.
            let title = cue.title.as_deref().unwrap_or_default();
            assert_eq!(
                cue.sort_names.title(title).is_some(),
                !preserve_cue_track_identity
            );
        }
    }

    #[test]
    fn normalize_lookup_key_folds_slash_variants() {
        for slash in ['／', '\\', '\u{2044}', '\u{2215}', '\u{29f8}'] {
            assert_eq!(
                normalize_lookup_key(&format!("32. True Friends (w{slash}o Gt.Solo).wav")),
                "32. true friends (w/o gt.solo).wav",
                "{slash:?}"
            );
        }
    }

    #[test]
    fn parse_cue_sheet_reads_explicit_disc_number() {
        let cue = r#"
REM DISCNUMBER 2
FILE "01 intro.wav" WAVE
  TRACK 01 AUDIO
    INDEX 01 00:00:00
"#;

        let parsed = parse_cue_sheet(cue);
        assert_eq!(parsed.disc_number, Some(2));
    }

    #[test]
    fn parse_cue_sheet_reads_date_and_genre_comments() {
        let cue = r#"
rem date "1994-05-03"
REM GENRE Progressive Rock
REM COMMENT "ExactAudioCopy v1.6"
FILE "album.wav" WAVE
  TRACK 01 AUDIO
    Rem Genre "Jazz"
    INDEX 01 00:00:00
  TRACK 02 AUDIO
    REM DATE ""
    INDEX 01 00:01:00
"#;

        let parsed = parse_cue_sheet(cue);
        assert_eq!(parsed.comments.date.as_deref(), Some("1994-05-03"));
        assert_eq!(parsed.comments.genre.as_deref(), Some("Progressive Rock"));
        assert_eq!(parsed.tracks[0].comments.genre.as_deref(), Some("Jazz"));
        assert_eq!(parsed.tracks[0].comments.date, None);
        assert_eq!(parsed.tracks[1].comments.date, None);
        assert_eq!(parsed.tracks[1].comments.genre, None);
    }

    #[test]
    fn infer_cue_disc_number_rejects_conflicting_signals() {
        let inferred = infer_cue_disc_number(Path::new("/music/Disc 1/Album Disc 2.cue"), None);
        assert_eq!(inferred, None);
    }

    #[test]
    fn infer_cue_disc_number_uses_parent_folder_when_unambiguous() {
        let inferred = infer_cue_disc_number(
            Path::new(
                "/music/Disc 2/TVアニメ「【推しの子】」オリジナルサウンドトラック Disc 2.cue",
            ),
            None,
        );
        assert_eq!(inferred, Some(2));
    }

    #[test]
    fn infer_cue_disc_number_respects_explicit_disc_when_agreeing() {
        let inferred = infer_cue_disc_number(
            Path::new(
                "/music/Disc 2/TVアニメ「【推しの子】」オリジナルサウンドトラック Disc 2.cue",
            ),
            Some(2),
        );
        assert_eq!(inferred, Some(2));
    }

    #[test]
    fn parse_cue_sheet_keeps_track_open_across_file_line_until_index01() {
        let cue = r#"
FILE "01 first.wav" WAVE
  TRACK 01 AUDIO
    TITLE "First"
    INDEX 01 00:00:00
  TRACK 02 AUDIO
    TITLE "Second"
    INDEX 00 03:00:00
FILE "02 second.wav" WAVE
    INDEX 01 00:00:00
"#;

        let parsed = parse_cue_sheet(cue);
        assert_eq!(parsed.tracks.len(), 2);
        assert_eq!(parsed.tracks[1].track_no, 2);
        assert_eq!(parsed.tracks[1].file_ref, "02 second.wav");
        assert_eq!(
            parsed.tracks[1].index00_frames,
            parse_cue_timestamp_to_frames("03:00:00")
        );
        assert_eq!(
            parsed.tracks[1].index01_frames,
            parse_cue_timestamp_to_frames("00:00:00")
        );
    }

    #[test]
    fn parse_cue_timestamp_to_frames_rejects_overflowing_timestamps() {
        assert_eq!(
            parse_cue_timestamp_to_frames("00:00:4294967295"),
            Some(u32::MAX)
        );
        assert_eq!(parse_cue_timestamp_to_frames("00:01:4294967295"), None);
        assert_eq!(parse_cue_timestamp_to_frames("954438:00:00"), None);
    }

    #[test]
    fn parse_cue_sheet_does_not_carry_a_file_over_a_blank_file_line() {
        let parsed = parse_cue_sheet(
            "FILE \"a.wav\" WAVE\n  TRACK 01 AUDIO\n    INDEX 01 00:00:00\n  TRACK 02 AUDIO\n    INDEX 00 00:01:00\nFILE \"\" WAVE\n    INDEX 01 00:00:00\n",
        );
        assert_eq!(parsed.tracks[1].file_ref, "");
    }

    #[test]
    fn cue_file_paths_resolve_parent_directories() {
        assert_eq!(
            cue_file_path(
                Path::new("/music/Artist/Album/album.cue"),
                "..\\..\\Audio\\album.flac"
            ),
            PathBuf::from("/music/Audio/album.flac")
        );
    }

    #[test]
    fn resolve_audio_entry_matches_fullwidth_solidus_file_refs() {
        let audio = AudioEntryRef {
            entry_id: DbId(9),
            file_path: PathBuf::from("/music/oshi-no-ko/Disc 1/11. Mystery (w／o Perc.).flac"),
        };
        let mut by_stem = HashMap::new();
        by_stem.insert(
            normalize_lookup_key("11. Mystery (w／o Perc.)"),
            vec![audio.clone()],
        );

        let resolved = resolve_audio_entry_for_cue_track(
            Path::new(
                "/music/oshi-no-ko/Disc 1/TVアニメ「【推しの子】」オリジナルサウンドトラック Disc 1.cue",
            ),
            "11. Mystery (w/o Perc.).wav",
            None,
            &HashMap::new(),
            &HashMap::new(),
            &by_stem,
        );

        assert!(resolved.is_some());
        assert_eq!(resolved.unwrap().entry_id, audio.entry_id);
    }

    #[test]
    fn resolve_audio_entry_falls_back_to_stem_for_extension_mismatch() {
        let audio = AudioEntryRef {
            entry_id: DbId(1),
            file_path: PathBuf::from("/music/Persona 4 Dancing All Night/disc 1/01 Dance!.flac"),
        };
        let mut by_stem = HashMap::new();
        by_stem.insert(normalize_lookup_key("01 Dance!"), vec![audio.clone()]);

        let resolved = resolve_audio_entry_for_cue_track(
            Path::new("/music/Persona 4 Dancing All Night/Disc 1.cue"),
            "01 Dance!.wav",
            None,
            &HashMap::new(),
            &HashMap::new(),
            &by_stem,
        );

        assert!(resolved.is_some());
        assert_eq!(resolved.unwrap().entry_id, audio.entry_id);
    }

    #[test]
    fn resolve_audio_entry_stem_fallback_requires_unique_match() {
        let mut by_stem = HashMap::new();
        by_stem.insert(
            normalize_lookup_key("01 Intro"),
            vec![
                AudioEntryRef {
                    entry_id: DbId(1),
                    file_path: PathBuf::from("/music/disc 1/01 Intro.flac"),
                },
                AudioEntryRef {
                    entry_id: DbId(2),
                    file_path: PathBuf::from("/music/disc 2/01 Intro.flac"),
                },
            ],
        );

        let resolved = resolve_audio_entry_for_cue_track(
            Path::new("/music/album.cue"),
            "01 Intro.wav",
            None,
            &HashMap::new(),
            &HashMap::new(),
            &by_stem,
        );
        assert!(resolved.is_none());
    }

    fn untagged_wav(seconds: u32) -> Vec<u8> {
        wav_with_chunk(seconds, &[])
    }

    /// A WAV holding `chunk`, a whole RIFF chunk with its header, after its audio.
    fn wav_with_chunk(seconds: u32, chunk: &[u8]) -> Vec<u8> {
        let (channels, rate, bits) = (2u16, 44_100u32, 16u16);
        let block_align = channels * bits / 8;
        let data = vec![0u8; (rate * seconds) as usize * usize::from(block_align)];
        let mut body = b"WAVEfmt ".to_vec();
        body.extend(16u32.to_le_bytes());
        body.extend(1u16.to_le_bytes());
        body.extend(channels.to_le_bytes());
        body.extend(rate.to_le_bytes());
        body.extend((rate * u32::from(block_align)).to_le_bytes());
        body.extend(block_align.to_le_bytes());
        body.extend(bits.to_le_bytes());
        body.extend(b"data");
        body.extend((data.len() as u32).to_le_bytes());
        body.extend(data);
        body.extend(chunk);
        let mut file = b"RIFF".to_vec();
        file.extend((body.len() as u32).to_le_bytes());
        file.extend(body);
        file
    }

    #[tokio::test]
    async fn cue_segments_take_their_format_from_untagged_audio() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let audio_path = dir.path().join("album.wav");
        std::fs::write(&audio_path, untagged_wav(2))?;
        let cue_path = dir.path().join("album.cue");
        std::fs::write(
            &cue_path,
            "FILE \"album.wav\" WAVE\n  TRACK 01 AUDIO\n    TITLE \"One\"\n    INDEX 01 00:00:00\n  TRACK 02 AUDIO\n    TITLE \"Two\"\n    INDEX 01 00:01:00\n",
        )?;

        let lookup = build_audio_lookup(&[file_entry(1, &audio_path)]);
        let metadata = parse_cue_metadata_for_entry(
            &file_entry(2, &cue_path),
            &lookup,
            None,
            &around(dir.path()),
        )
        .await?
        .tracks;

        let wav = SourceFormat {
            container: Some(lyra_db::track_sources::SourceContainer::Wav),
            codec: Some(lyra_db::track_sources::SourceCodec::PcmS16Le),
            sample_rate_hz: Some(44_100),
            channel_count: Some(2),
            bit_depth: Some(16),
            bitrate_bps: Some(1_411_000),
            file_duration_ms: Some(2_000),
        };
        assert_eq!(metadata.len(), 2);
        assert!(metadata.iter().all(|track| track.format == wav));
        Ok(())
    }

    async fn cue_tracks_from(cue: &str) -> anyhow::Result<Vec<super::TrackMetadata>> {
        let dir = tempfile::tempdir()?;
        let audio_path = dir.path().join("album.wav");
        std::fs::write(&audio_path, untagged_wav(2))?;
        let cue_path = dir.path().join("album.cue");
        std::fs::write(&cue_path, cue)?;

        let lookup = build_audio_lookup(&[file_entry(1, &audio_path)]);
        let metadata = parse_cue_metadata_for_entry(
            &file_entry(2, &cue_path),
            &lookup,
            None,
            &around(dir.path()),
        )
        .await?
        .tracks;
        Ok(metadata)
    }

    fn segments(metadata: &[super::TrackMetadata]) -> Vec<(Option<u64>, Option<u64>, Option<u64>)> {
        metadata
            .iter()
            .map(|track| {
                (
                    track.segment_start_ms,
                    track.segment_end_ms,
                    track.duration_ms,
                )
            })
            .collect()
    }

    #[tokio::test]
    async fn a_disc_image_is_cut_only_between_its_tracks() -> anyhow::Result<()> {
        let metadata = cue_tracks_from(
            "FILE \"album.wav\" WAVE\n  TRACK 01 AUDIO\n    INDEX 01 00:00:00\n  TRACK 02 AUDIO\n    INDEX 01 00:00:30\n  TRACK 03 AUDIO\n    INDEX 01 00:01:00\n",
        )
        .await?;

        assert_eq!(
            segments(&metadata),
            vec![
                (None, Some(400), Some(400)),
                (Some(400), Some(1_000), Some(600)),
                (Some(1_000), None, Some(1_000)),
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn tracks_of_their_own_files_are_not_cut() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let (one, two) = (dir.path().join("one.wav"), dir.path().join("two.wav"));
        std::fs::write(&one, untagged_wav(2))?;
        std::fs::write(&two, untagged_wav(1))?;
        let cue_path = dir.path().join("album.cue");
        std::fs::write(
            &cue_path,
            "FILE \"one.wav\" WAVE\n  TRACK 01 AUDIO\n    INDEX 01 00:00:00\nFILE \"two.wav\" WAVE\n  TRACK 02 AUDIO\n    INDEX 01 00:00:00\n",
        )?;

        let lookup = build_audio_lookup(&[file_entry(1, &one), file_entry(3, &two)]);
        let metadata = parse_cue_metadata_for_entry(
            &file_entry(2, &cue_path),
            &lookup,
            None,
            &around(dir.path()),
        )
        .await?
        .tracks;

        assert_eq!(
            segments(&metadata),
            vec![(None, None, Some(2_000)), (None, None, Some(1_000))]
        );
        Ok(())
    }

    #[tokio::test]
    async fn cue_tracks_take_dates_and_genres_from_comments() -> anyhow::Result<()> {
        let metadata = cue_tracks_from(
            "REM DATE 1994-05-03\nREM GENRE \"Rock, Pop\"\nFILE \"album.wav\" WAVE\n  TRACK 01 AUDIO\n    INDEX 01 00:00:00\n  TRACK 02 AUDIO\n    REM DATE \"2001\"\n    REM GENRE Jazz\n    INDEX 01 00:01:00\n",
        )
        .await?;

        assert_eq!(metadata[0].date.as_deref(), Some("1994-05-03"));
        assert_eq!(metadata[0].year, Some(1994));
        assert_eq!(
            metadata[0].genres,
            Some(vec!["Rock".to_string(), "Pop".to_string()])
        );
        assert_eq!(metadata[1].date.as_deref(), Some("2001"));
        assert_eq!(metadata[1].year, Some(2001));
        assert_eq!(metadata[1].genres, Some(vec!["Jazz".to_string()]));
        Ok(())
    }

    #[tokio::test]
    async fn cue_tracks_ignore_undated_comments() -> anyhow::Result<()> {
        let metadata = cue_tracks_from(
            "REM DATE unknown\nREM GENRE \"\"\nFILE \"album.wav\" WAVE\n  TRACK 01 AUDIO\n    INDEX 01 00:00:00\n  TRACK 02 AUDIO\n    REM DATE \"May 1994\"\n    INDEX 01 00:01:00\n",
        )
        .await?;

        assert_eq!(
            (metadata[0].date.as_deref(), metadata[0].year),
            (None, None)
        );
        assert_eq!(metadata[0].genres, None);
        assert_eq!(
            (metadata[1].date.as_deref(), metadata[1].year),
            (None, Some(1994))
        );
        Ok(())
    }

    #[tokio::test]
    async fn cue_tracks_fall_back_past_blank_titles_and_performers() -> anyhow::Result<()> {
        let metadata = cue_tracks_from(
            "PERFORMER \"\"\nTITLE \"  \"\nFILE \"album.wav\" WAVE\n  TRACK 01 AUDIO\n    TITLE \"\"\n    PERFORMER \"\"\n    INDEX 01 00:00:00\n",
        )
        .await?;

        assert_eq!(metadata[0].album.as_deref(), Some("album"));
        assert_eq!(metadata[0].album_artists, None);
        assert_eq!(metadata[0].title.as_deref(), Some("Track 01"));
        assert_eq!(metadata[0].artists, None);

        let metadata = cue_tracks_from(
            "PERFORMER \"Disc Artist\"\nFILE \"album.wav\" WAVE\n  TRACK 01 AUDIO\n    PERFORMER \" \"\n    INDEX 01 00:00:00\n",
        )
        .await?;

        assert_eq!(metadata[0].artists, Some(vec!["Disc Artist".to_string()]));
        Ok(())
    }

    #[tokio::test]
    async fn cue_performers_parse_as_artist_tags_do() -> anyhow::Result<()> {
        let metadata = cue_tracks_from(
            "PERFORMER \"A (CV: B)\"\nFILE \"album.wav\" WAVE\n  TRACK 01 AUDIO\n    TITLE \"Song (feat. C)\"\n    PERFORMER \"nameless; とあ\"\n    INDEX 01 00:00:00\n  TRACK 02 AUDIO\n    TITLE \"Other (feat. C)\"\n    INDEX 01 00:01:00\n",
        )
        .await?;

        assert_eq!(metadata[0].album_artists, Some(vec!["A".to_string()]));
        assert_eq!(
            metadata[0].artists,
            Some(vec!["nameless".to_string(), "とあ".to_string()])
        );
        assert_eq!(
            metadata[1].artists,
            Some(vec!["A".to_string(), "C".to_string()])
        );
        for track in &metadata {
            assert_eq!(track.artist_relations.len(), 1);
            assert_eq!(track.artist_relations[0].source_artist, "B");
            assert_eq!(track.artist_relations[0].target_artist, "A");
        }
        Ok(())
    }

    #[tokio::test]
    async fn cue_performers_naming_no_artist_fall_back_to_the_album_performer() -> anyhow::Result<()>
    {
        let metadata = cue_tracks_from(
            "PERFORMER \"Disc Artist\"\nFILE \"album.wav\" WAVE\n  TRACK 01 AUDIO\n    PERFORMER \"；\"\n    INDEX 01 00:00:00\n",
        )
        .await?;

        assert_eq!(metadata[0].artists, Some(vec!["Disc Artist".to_string()]));
        Ok(())
    }

    async fn cue_tracks_in(
        dir: &Path,
        audio: &str,
        cue: &str,
        sheet: &str,
    ) -> anyhow::Result<Vec<super::TrackMetadata>> {
        std::fs::create_dir_all(dir)?;
        let audio_path = dir.join(audio);
        std::fs::write(&audio_path, untagged_wav(2))?;
        let cue_path = dir.join(cue);
        std::fs::write(&cue_path, sheet)?;

        let lookup = build_audio_lookup(&[file_entry(1, &audio_path)]);
        let metadata =
            parse_cue_metadata_for_entry(&file_entry(2, &cue_path), &lookup, None, &around(dir))
                .await?
                .tracks;
        Ok(metadata)
    }

    #[tokio::test]
    async fn cue_tracks_without_a_file_name_match_no_audio() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let metadata = cue_tracks_in(
            &dir.path().join("Album"),
            "Album.wav",
            "album.cue",
            "FILE \"\" WAVE\n  TRACK 01 AUDIO\n    INDEX 01 00:00:00\n",
        )
        .await?;

        assert!(metadata.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn cue_tracks_skip_a_blank_cue_file_stem_as_the_title() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let metadata = cue_tracks_in(
            dir.path(),
            "album.wav",
            " .cue",
            "FILE \"album.wav\" WAVE\n  TRACK 01 AUDIO\n    INDEX 01 00:00:00\n",
        )
        .await?;

        assert_eq!(metadata[0].album, None);
        Ok(())
    }

    #[tokio::test]
    async fn cue_segments_read_audio_whose_tags_are_malformed() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let audio_path = dir.path().join("album.wav");
        let mut id3 = b"ID3 ".to_vec();
        id3.extend(10u32.to_le_bytes());
        id3.extend(b"ID3\xff\xff\xff\xff\xff\xff\xff");
        std::fs::write(&audio_path, wav_with_chunk(2, &id3))?;
        let cue_path = dir.path().join("album.cue");
        std::fs::write(
            &cue_path,
            "FILE \"album.wav\" WAVE\n  TRACK 01 AUDIO\n    TITLE \"One\"\n    INDEX 01 00:00:00\n  TRACK 02 AUDIO\n    TITLE \"Two\"\n    INDEX 01 00:01:00\n",
        )?;
        assert!(super::super::read_audio_tags(audio_path.clone()).is_err());

        let lookup = build_audio_lookup(&[file_entry(1, &audio_path)]);
        let metadata = parse_cue_metadata_for_entry(
            &file_entry(2, &cue_path),
            &lookup,
            None,
            &around(dir.path()),
        )
        .await?
        .tracks;

        assert_eq!(metadata.len(), 2);
        assert_eq!(metadata[1].duration_ms, Some(1_000));
        assert_eq!(metadata[1].format.sample_rate_hz, Some(44_100));
        Ok(())
    }
}
