// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use crate::nanoid;
use agdb::{
    CountComparison,
    DbAny,
    DbElement,
    DbError,
    DbId,
    DbTypeMarker,
    DbValue,
    QueryBuilder,
};
use blake3::Hasher;
use serde::{
    Deserialize,
    Serialize,
};

use super::{
    DbAccess,
    NodeId,
};

const EDGE_LINE_IDX_KEY: &str = "line_idx";
const EDGE_WORD_IDX_KEY: &str = "word_idx";

/// Tags the user→personal-lyrics edge. The key is distinct from other owner keys so cascades
/// never cross domains, and the edge leaves the user so track→lyrics walks never reach users.
const LYRICS_OWNER_KEY: &str = "lyrics_owner";

/// Tags the track source→local-lyrics edge. Local rows hang off the source they were read for
/// and have no edge from the track, so they follow the source between tracks and go with it.
const LOCAL_LYRICS_KEY: &str = "local_lyrics";

/// Lowercase ISO-639-3 "unknown" — substituted for empty/whitespace input at upsert.
const LANGUAGE_UNKNOWN: &str = "und";

// Size caps sized to cover typical LRC / USLT payloads ~10× over and block
// pathological plugin input. Picked without corpus data; tune as it arrives.
pub const MAX_PLAIN_TEXT_BYTES: usize = 64 * 1024;
pub const MAX_LINE_TEXT_BYTES: usize = 2048;
pub const MAX_LINES_PER_LYRIC: usize = 10_000;
pub const MAX_WORDS_PER_LINE: usize = 500;

/// A stored language: blank or `und` as `und`, anything else as a validated ISO 639-3 code.
pub fn normalize_language(raw: &str) -> anyhow::Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case(LANGUAGE_UNKNOWN) {
        return Ok(LANGUAGE_UNKNOWN.to_string());
    }
    lyra_metadata::locale::validate_language(trimmed).map_err(Into::into)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, DbTypeMarker)]
#[serde(rename_all = "snake_case")]
pub enum LyricsKind {
    Personal,
    Shared,
    Provider,
    /// Read from the files of a track source by a library scan.
    Local,
}

impl LyricsKind {
    fn as_db_str(self) -> &'static str {
        match self {
            Self::Personal => "personal",
            Self::Shared => "shared",
            Self::Provider => "provider",
            Self::Local => "local",
        }
    }

    fn from_db_str(value: &str) -> Result<Self, DbError> {
        match value {
            "personal" => Ok(Self::Personal),
            "shared" => Ok(Self::Shared),
            "provider" => Ok(Self::Provider),
            "local" => Ok(Self::Local),
            _ => Err(DbError::serialization(
                agdb::DbErrorType::TypeError,
                format!("invalid LyricsKind value '{value}'"),
            )),
        }
    }
}

/// Where a local row was read: the audio file's own tags, or the `.lrc` file beside it.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, DbTypeMarker,
)]
#[serde(rename_all = "snake_case")]
pub enum LocalOrigin {
    Embedded,
    Sidecar,
}

impl LocalOrigin {
    fn as_db_str(self) -> &'static str {
        match self {
            Self::Embedded => "embedded",
            Self::Sidecar => "sidecar",
        }
    }
}

impl From<LocalOrigin> for DbValue {
    fn from(value: LocalOrigin) -> Self {
        Self::from(value.as_db_str())
    }
}

impl From<&LocalOrigin> for DbValue {
    fn from(value: &LocalOrigin) -> Self {
        (*value).into()
    }
}

impl TryFrom<DbValue> for LocalOrigin {
    type Error = DbError;

    fn try_from(value: DbValue) -> Result<Self, Self::Error> {
        match value.string()?.as_str() {
            "embedded" => Ok(Self::Embedded),
            "sidecar" => Ok(Self::Sidecar),
            other => Err(DbError::serialization(
                agdb::DbErrorType::TypeError,
                format!("invalid LocalOrigin value '{other}'"),
            )),
        }
    }
}

impl From<LyricsKind> for DbValue {
    fn from(value: LyricsKind) -> Self {
        Self::from(value.as_db_str())
    }
}

impl From<&LyricsKind> for DbValue {
    fn from(value: &LyricsKind) -> Self {
        (*value).into()
    }
}

impl TryFrom<DbValue> for LyricsKind {
    type Error = DbError;

    fn try_from(value: DbValue) -> Result<Self, Self::Error> {
        Self::from_db_str(value.string()?)
    }
}

#[derive(DbElement, Serialize, Deserialize, Clone, Debug)]
pub struct Lyrics {
    #[serde(skip)]
    pub db_id: Option<NodeId>,
    /// Server-assigned and kept across rewrites of the row.
    pub id: String,
    /// Present only for provider rows.
    pub provider_id: Option<String>,
    /// The provider's own id for the lyrics; present only for provider rows.
    pub provider_lyrics_id: Option<String>,
    pub language: String,
    /// Personal rows have an owner; see `LYRICS_OWNER_KEY`. Local rows have a track source; see
    /// `LOCAL_LYRICS_KEY`.
    pub kind: LyricsKind,
    /// Present only for local rows.
    pub origin: Option<LocalOrigin>,
    pub plain_text: String,
    pub line_count: u32,
    /// Count of lines with `ts_ms > 0`; gates the selector's synced tier.
    pub synced_line_count: u32,
    pub max_synced_ts_ms: u64,
    pub has_word_cues: bool,
    pub content_hash: String,
    pub last_checked_at_ms: u64,
    pub updated_at_ms: u64,
}

#[derive(DbElement, Serialize, Deserialize, Clone, Debug)]
pub struct LyricLine {
    #[serde(skip)]
    pub(crate) db_id: Option<NodeId>,
    pub(crate) id: String,
    pub ts_ms: u64,
    pub text: String,
}

#[derive(DbElement, Serialize, Deserialize, Clone, Debug)]
pub struct LyricWord {
    #[serde(skip)]
    pub(crate) db_id: Option<NodeId>,
    pub(crate) id: String,
    pub ts_ms: u64,
    pub char_start: u32,
    pub char_end: u32,
}

#[derive(Clone, Debug)]
pub struct WordInput {
    pub ts_ms: u64,
    pub char_start: u32,
    pub char_end: u32,
}

#[derive(Clone, Debug)]
pub struct LineInput {
    pub ts_ms: u64,
    pub text: String,
    pub words: Vec<WordInput>,
}

#[derive(Clone, Debug)]
pub struct LyricsInput {
    pub language: String,
    pub plain_text: String,
    pub lines: Vec<LineInput>,
    pub last_checked_at_ms: u64,
}

#[derive(Debug, Clone)]
pub struct LyricsDetail {
    pub lyrics: Lyrics,
    pub lines: Vec<LineDetail>,
}

#[derive(Debug, Clone)]
pub struct LineDetail {
    pub line: LyricLine,
    pub words: Vec<LyricWord>,
}

fn hash_bytes(hasher: &mut Hasher, bytes: &[u8]) {
    // Length-prefix so delimiter bytes inside a string can't reshape the hash.
    hasher.update(&(bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
}

fn compute_content_hash(input: &LyricsInput, kind: LyricsKind) -> String {
    let mut hasher = Hasher::new();
    // Mix kind so rows differing only in kind never share a hash.
    hash_bytes(&mut hasher, kind.as_db_str().as_bytes());
    hash_bytes(&mut hasher, input.language.as_bytes());
    hash_bytes(&mut hasher, input.plain_text.as_bytes());
    hasher.update(&(input.lines.len() as u64).to_be_bytes());
    for line in &input.lines {
        hasher.update(&line.ts_ms.to_be_bytes());
        hash_bytes(&mut hasher, line.text.as_bytes());
        hasher.update(&(line.words.len() as u64).to_be_bytes());
        for word in &line.words {
            hasher.update(&word.ts_ms.to_be_bytes());
            hasher.update(&word.char_start.to_be_bytes());
            hasher.update(&word.char_end.to_be_bytes());
        }
    }
    hasher.finalize().to_hex().to_string()
}

fn validate_line_text(lines: &[LineInput]) -> anyhow::Result<()> {
    for (idx, line) in lines.iter().enumerate() {
        if line.text.chars().any(char::is_control) {
            anyhow::bail!(
                "lyric line {idx} contains control characters (CR/LF/NUL/C0); reject at ingest"
            );
        }
    }
    Ok(())
}

fn validate_size_caps(input: &LyricsInput) -> anyhow::Result<()> {
    if input.plain_text.len() > MAX_PLAIN_TEXT_BYTES {
        anyhow::bail!(
            "plain_text length {} exceeds maximum {MAX_PLAIN_TEXT_BYTES} bytes",
            input.plain_text.len()
        );
    }
    if input.lines.len() > MAX_LINES_PER_LYRIC {
        anyhow::bail!(
            "lines.len() {} exceeds maximum {MAX_LINES_PER_LYRIC}",
            input.lines.len()
        );
    }
    for (idx, line) in input.lines.iter().enumerate() {
        if line.text.len() > MAX_LINE_TEXT_BYTES {
            anyhow::bail!(
                "lyric line {idx} text length {} exceeds maximum {MAX_LINE_TEXT_BYTES} bytes",
                line.text.len()
            );
        }
        if line.words.len() > MAX_WORDS_PER_LINE {
            anyhow::bail!(
                "lyric line {idx} word count {} exceeds maximum {MAX_WORDS_PER_LINE}",
                line.words.len()
            );
        }
    }
    Ok(())
}

fn validate_ts_ms(lines: &[LineInput], max_ts_ms: Option<u64>) -> anyhow::Result<()> {
    let Some(max) = max_ts_ms else {
        return Ok(());
    };
    for (idx, line) in lines.iter().enumerate() {
        if line.ts_ms > max {
            anyhow::bail!(
                "lyric line {idx} ts_ms {} exceeds maximum {max}",
                line.ts_ms
            );
        }
        for (word_idx, word) in line.words.iter().enumerate() {
            if word.ts_ms > max {
                anyhow::bail!(
                    "lyric line {idx} word {word_idx} ts_ms {} exceeds maximum {max}",
                    word.ts_ms
                );
            }
        }
    }
    Ok(())
}

fn validate_word_offsets(lines: &[LineInput]) -> anyhow::Result<()> {
    for (idx, line) in lines.iter().enumerate() {
        if line.words.is_empty() {
            continue;
        }
        let char_len = u32::try_from(line.text.chars().count()).unwrap_or(u32::MAX);
        let mut prev_end: u32 = 0;
        for (word_idx, word) in line.words.iter().enumerate() {
            if word.char_start >= word.char_end {
                anyhow::bail!(
                    "lyric line {idx} word {word_idx} has empty range (char_start {} >= char_end {})",
                    word.char_start,
                    word.char_end
                );
            }
            if word.char_end > char_len {
                anyhow::bail!(
                    "lyric line {idx} word {word_idx} char_end {} exceeds text length {char_len}",
                    word.char_end
                );
            }
            if word.char_start < prev_end {
                anyhow::bail!(
                    "lyric line {idx} word {word_idx} char_start {} overlaps previous word ending at {prev_end}",
                    word.char_start
                );
            }
            prev_end = word.char_end;
        }
    }
    Ok(())
}

/// The checks every stored row passes, whatever wrote it.
fn validate_input(input: &LyricsInput, max_ts_ms: Option<u64>) -> anyhow::Result<()> {
    validate_size_caps(input)?;
    validate_line_text(&input.lines)?;
    anyhow::ensure!(
        max_ts_ms.is_some() || input.lines.is_empty(),
        "max_ts_ms required when lines.len() > 0"
    );
    validate_ts_ms(&input.lines, max_ts_ms)?;
    validate_word_offsets(&input.lines)
}

/// Returns every row `viewer` may see: provider rows, the shared row, the local rows of the
/// track's sources, and the viewer's own personal row. Personal rows whose owner edge is missing
/// are corrupt and never returned.
pub fn get_visible_for_track(
    db: &impl DbAccess,
    track_id: DbId,
    viewer: Option<DbId>,
) -> anyhow::Result<Vec<Lyrics>> {
    let mut visible = Vec::new();
    for row in rows_for_track(db, track_id)? {
        match row.kind {
            LyricsKind::Provider | LyricsKind::Shared | LyricsKind::Local => visible.push(row),
            LyricsKind::Personal => {
                let Some(owner) = personal_owner(db, &row)? else {
                    continue;
                };
                if viewer == Some(owner) {
                    visible.push(row);
                }
            }
        }
    }
    Ok(visible)
}

/// Track-scoped lyrics walks must start at a Track: a user reaches its personal rows through the
/// `LYRICS_OWNER_KEY` edge at the same distance.
fn is_track(db: &impl DbAccess, track_id: DbId) -> anyhow::Result<bool> {
    Ok(super::tracks::get_by_id(db, track_id)?.is_some())
}

/// Every row of the track: those hanging off it, and the local rows of its sources, which only a
/// track has edges to.
fn rows_for_track(db: &impl DbAccess, track_id: DbId) -> anyhow::Result<Vec<Lyrics>> {
    let mut rows = track_rows(db, track_id)?;
    for source in super::graph::neighbor_ids(db, track_id, "TrackSource")? {
        rows.extend(local_for_source(db, source)?);
    }
    Ok(rows)
}

/// The rows hanging off the track itself: every kind but local.
fn track_rows(db: &impl DbAccess, track_id: DbId) -> anyhow::Result<Vec<Lyrics>> {
    if !is_track(db, track_id)? {
        return Ok(Vec::new());
    }
    Ok(db
        .exec(
            QueryBuilder::select()
                .elements::<Lyrics>()
                .search()
                .from(track_id)
                .where_()
                .neighbor()
                .end_where()
                .query(),
        )?
        .try_into()?)
}

/// The local rows read for the track source `source_id`, through its `LOCAL_LYRICS_KEY` edges.
pub fn local_for_source(db: &impl DbAccess, source_id: DbId) -> anyhow::Result<Vec<Lyrics>> {
    let rows: Vec<DbId> = db
        .exec(
            QueryBuilder::select()
                .search()
                .from(source_id)
                .where_()
                .edge()
                .and()
                .distance(CountComparison::Equal(1))
                .and()
                .keys(LOCAL_LYRICS_KEY)
                .end_where()
                .query(),
        )?
        .elements
        .into_iter()
        .map(|edge| edge.to)
        .collect();
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    Ok(db
        .exec(
            QueryBuilder::select()
                .elements::<Lyrics>()
                .ids(rows)
                .query(),
        )?
        .try_into()?)
}

fn rows_of_kind(
    db: &impl DbAccess,
    track_id: DbId,
    kind: LyricsKind,
) -> anyhow::Result<Vec<Lyrics>> {
    if !is_track(db, track_id)? {
        return Ok(Vec::new());
    }
    Ok(db
        .exec(
            QueryBuilder::select()
                .elements::<Lyrics>()
                .search()
                .from(track_id)
                .where_()
                .neighbor()
                .and()
                .key("kind")
                .value(kind)
                .end_where()
                .query(),
        )?
        .try_into()?)
}

/// What a track holds one lyrics row of at most: a provider's, the shared one, or a user's own.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Slot {
    Provider(String),
    Shared,
    Personal(DbId),
}

fn slot_of(db: &impl DbAccess, row: &Lyrics) -> anyhow::Result<Option<Slot>> {
    Ok(match row.kind {
        LyricsKind::Provider => row.provider_id.clone().map(Slot::Provider),
        LyricsKind::Shared => Some(Slot::Shared),
        LyricsKind::Personal => personal_owner(db, row)?.map(Slot::Personal),
        // A local row belongs to its track source and moves only with it.
        LyricsKind::Local => None,
    })
}

/// Moves `from`'s lyrics rows onto `to` for the slots `to` has none of; `to` keeps its own, and
/// the rows of `from` it already has a slot for stay with `from`.
pub fn retarget_missing(db: &mut impl DbAccess, from: DbId, to: DbId) -> anyhow::Result<()> {
    let mut taken = std::collections::HashSet::new();
    for row in track_rows(db, to)? {
        taken.extend(slot_of(db, &row)?);
    }
    for row in track_rows(db, from)? {
        let Some(slot) = slot_of(db, &row)? else {
            continue;
        };
        if !taken.insert(slot) {
            continue;
        }
        let Some(row_id) = row.db_id.clone().map(DbId::from) else {
            continue;
        };
        super::graph::remove_edges_between(db, from, row_id)?;
        db.exec_mut(QueryBuilder::insert().edges().from(to).to(row_id).query())?;
    }
    Ok(())
}

/// `(edge, owner)` for each incoming `LYRICS_OWNER_KEY` edge of `lyrics_db_id`.
fn owner_edges(db: &impl DbAccess, lyrics_db_id: DbId) -> anyhow::Result<Vec<(DbId, DbId)>> {
    Ok(db
        .exec(
            QueryBuilder::select()
                .search()
                .to(lyrics_db_id)
                .where_()
                .edge()
                .and()
                .distance(CountComparison::Equal(1))
                .and()
                .keys(LYRICS_OWNER_KEY)
                .end_where()
                .query(),
        )?
        .elements
        .into_iter()
        .map(|edge| (edge.id, edge.from))
        .collect())
}

/// Owner via the incoming `LYRICS_OWNER_KEY` edge; logs and returns `None` when missing.
fn personal_owner(db: &impl DbAccess, row: &Lyrics) -> anyhow::Result<Option<DbId>> {
    let lyrics_db_id = node_id(row)?;
    let owner = owner_edges(db, lyrics_db_id)?
        .first()
        .map(|&(_, owner)| owner);
    if owner.is_none() {
        tracing::error!(
            lyrics_id = lyrics_db_id.0,
            "personal lyrics row has no owner edge; hiding it"
        );
    }
    Ok(owner)
}

pub(crate) fn find_provider(
    db: &impl DbAccess,
    track_id: DbId,
    provider_id: &str,
) -> anyhow::Result<Option<Lyrics>> {
    if !is_track(db, track_id)? {
        return Ok(None);
    }
    let rows: Vec<Lyrics> = db
        .exec(
            QueryBuilder::select()
                .elements::<Lyrics>()
                .search()
                .from(track_id)
                .where_()
                .neighbor()
                .and()
                .key("kind")
                .value(LyricsKind::Provider)
                .and()
                .key("provider_id")
                .value(provider_id)
                .end_where()
                .query(),
        )?
        .try_into()?;
    Ok(rows.into_iter().next())
}

pub fn find_personal(
    db: &impl DbAccess,
    track_id: DbId,
    owner_db_id: DbId,
) -> anyhow::Result<Option<Lyrics>> {
    for row in rows_of_kind(db, track_id, LyricsKind::Personal)? {
        if personal_owner(db, &row)? == Some(owner_db_id) {
            return Ok(Some(row));
        }
    }
    Ok(None)
}

pub(crate) fn find_shared(db: &impl DbAccess, track_id: DbId) -> anyhow::Result<Option<Lyrics>> {
    Ok(rows_of_kind(db, track_id, LyricsKind::Shared)?
        .into_iter()
        .next())
}

/// The lyrics row `lyrics_id` names with the track it belongs to, when `viewer` may see it: a
/// personal row only to its owner. Anything other than a lyrics row reads as missing.
pub fn get_visible(
    db: &impl DbAccess,
    lyrics_id: DbId,
    viewer: Option<DbId>,
) -> anyhow::Result<Option<(super::Track, Lyrics)>> {
    if crate::graph::element_kind(db, lyrics_id)?.as_deref() != Some("Lyrics") {
        return Ok(None);
    }
    let Some(row) = get_by_id(db, lyrics_id)? else {
        return Ok(None);
    };
    if row.kind == LyricsKind::Personal
        && personal_owner(db, &row)?.is_none_or(|owner| viewer != Some(owner))
    {
        return Ok(None);
    }
    let incoming = db.exec(
        QueryBuilder::search()
            .to(lyrics_id)
            .where_()
            .neighbor()
            .query(),
    )?;
    for source in incoming.ids() {
        if let Some(track) = super::tracks::get_by_id(db, source)? {
            return Ok(Some((track, row)));
        }
        if row.kind == LyricsKind::Local && super::graph::is_kind(db, source, "TrackSource")? {
            for track_id in super::graph::inbound_neighbor_ids(db, source, "Track")? {
                if let Some(track) = super::tracks::get_by_id(db, track_id)? {
                    return Ok(Some((track, row)));
                }
            }
        }
    }
    Ok(None)
}

pub(crate) fn get_by_id(db: &impl DbAccess, lyrics_id: DbId) -> anyhow::Result<Option<Lyrics>> {
    let rows: Vec<Lyrics> = db
        .exec(QueryBuilder::select().ids(lyrics_id).query())?
        .try_into()?;
    Ok(rows.into_iter().next())
}

pub fn get_detail(db: &impl DbAccess, lyrics_id: DbId) -> anyhow::Result<Option<LyricsDetail>> {
    get_by_id(db, lyrics_id)?
        .map(|lyrics| detail_of(db, lyrics))
        .transpose()
}

/// `lyrics` with its lines, read from the row's node.
pub fn detail_of(db: &impl DbAccess, lyrics: Lyrics) -> anyhow::Result<LyricsDetail> {
    let lyrics_id = node_id(&lyrics)?;
    let lines = collect_lines(db, lyrics_id)?;
    let expected = lyrics.line_count as usize;
    if expected != lines.len() {
        tracing::warn!(
            lyrics_id = lyrics_id.0,
            expected,
            collected = lines.len(),
            "lyrics line_count drift; some children may have lost their line_idx edge property"
        );
    }
    Ok(LyricsDetail { lyrics, lines })
}

fn collect_lines(db: &impl DbAccess, lyrics_id: DbId) -> anyhow::Result<Vec<LineDetail>> {
    let outgoing = db.exec(
        QueryBuilder::select()
            .search()
            .from(lyrics_id)
            .where_()
            .edge()
            .and()
            .distance(CountComparison::Equal(1))
            .end_where()
            .query(),
    )?;

    let mut line_refs: Vec<(u32, DbId)> = Vec::new();
    for edge in outgoing.elements {
        if edge.from != lyrics_id {
            continue;
        }
        let to_id = edge.to;
        if to_id.0 == 0 {
            continue;
        }
        let idx = edge_u32(&edge, EDGE_LINE_IDX_KEY);
        let Some(idx) = idx else { continue };
        line_refs.push((idx, to_id));
    }
    line_refs.sort_by_key(|(idx, _)| *idx);

    let mut detail = Vec::with_capacity(line_refs.len());
    for (_, line_db_id) in line_refs {
        let line_rows: Vec<LyricLine> = db
            .exec(QueryBuilder::select().ids(line_db_id).query())?
            .try_into()?;
        let Some(line) = line_rows.into_iter().next() else {
            continue;
        };
        let words = collect_words(db, line_db_id)?;
        detail.push(LineDetail { line, words });
    }
    Ok(detail)
}

fn collect_words(db: &impl DbAccess, line_id: DbId) -> anyhow::Result<Vec<LyricWord>> {
    let outgoing = db.exec(
        QueryBuilder::select()
            .search()
            .from(line_id)
            .where_()
            .edge()
            .and()
            .distance(CountComparison::Equal(1))
            .end_where()
            .query(),
    )?;

    let mut word_refs: Vec<(u32, DbId)> = Vec::new();
    for edge in outgoing.elements {
        if edge.from != line_id {
            continue;
        }
        let to_id = edge.to;
        if to_id.0 == 0 {
            continue;
        }
        let Some(idx) = edge_u32(&edge, EDGE_WORD_IDX_KEY) else {
            continue;
        };
        word_refs.push((idx, to_id));
    }
    word_refs.sort_by_key(|(idx, _)| *idx);

    let mut words = Vec::with_capacity(word_refs.len());
    for (_, word_db_id) in word_refs {
        let rows: Vec<LyricWord> = db
            .exec(QueryBuilder::select().ids(word_db_id).query())?
            .try_into()?;
        if let Some(word) = rows.into_iter().next() {
            words.push(word);
        }
    }
    Ok(words)
}

fn edge_u32(edge: &DbElement, key: &str) -> Option<u32> {
    edge.values
        .iter()
        .find_map(|kv| match (&kv.key, &kv.value) {
            (DbValue::String(k), DbValue::U64(v)) if k == key => u32::try_from(*v).ok(),
            (DbValue::String(k), DbValue::I64(v)) if k == key => u32::try_from(*v).ok(),
            _ => None,
        })
}

/// Stamps `kind = Provider`. One active row is retained per `(track, provider)`;
/// a changed upstream ID replaces the existing row in place.
pub fn upsert_from_plugin(
    db: &mut DbAny,
    track_id: DbId,
    input: LyricsInput,
    provider_lyrics_id: String,
    provider_id: &str,
    max_ts_ms: Option<u64>,
) -> anyhow::Result<DbId> {
    anyhow::ensure!(
        !provider_lyrics_id.trim().is_empty(),
        "lyrics id cannot be empty"
    );
    crate::providers::validate_provider_id(provider_id)?;
    db.transaction_mut(|t| -> anyhow::Result<DbId> {
        upsert_inner(
            t,
            track_id,
            input,
            LyricsIdentity::Provider {
                provider_lyrics_id,
                provider_id,
            },
            max_ts_ms,
        )
    })
}

pub fn upsert_personal(
    db: &mut DbAny,
    track_id: DbId,
    input: LyricsInput,
    owner_db_id: DbId,
    max_ts_ms: Option<u64>,
) -> anyhow::Result<DbId> {
    db.transaction_mut(|t| -> anyhow::Result<DbId> {
        anyhow::ensure!(
            super::users::get_by_id(t, owner_db_id)?.is_some(),
            "personal lyrics owner {} is not a user",
            owner_db_id.0
        );
        upsert_inner(
            t,
            track_id,
            input,
            LyricsIdentity::Personal { owner_db_id },
            max_ts_ms,
        )
    })
}

pub fn upsert_shared(
    db: &mut DbAny,
    track_id: DbId,
    input: LyricsInput,
    max_ts_ms: Option<u64>,
) -> anyhow::Result<DbId> {
    db.transaction_mut(|t| -> anyhow::Result<DbId> {
        upsert_inner(t, track_id, input, LyricsIdentity::Shared, max_ts_ms)
    })
}

enum LyricsIdentity<'a> {
    Provider {
        provider_lyrics_id: String,
        provider_id: &'a str,
    },
    Personal {
        owner_db_id: DbId,
    },
    Shared,
    /// Keyed by the origin and the input's language, which must already be normalized.
    Local {
        source_id: DbId,
        origin: LocalOrigin,
    },
}

fn upsert_inner(
    db: &mut impl DbAccess,
    track_id: DbId,
    input: LyricsInput,
    identity: LyricsIdentity<'_>,
    max_ts_ms: Option<u64>,
) -> anyhow::Result<DbId> {
    validate_input(&input, max_ts_ms)?;
    write_row(db, track_id, input, identity)
}

/// Writes a row of `track_id`, or for a local identity of its track source, from validated input.
fn write_row(
    db: &mut impl DbAccess,
    track_id: DbId,
    mut input: LyricsInput,
    identity: LyricsIdentity<'_>,
) -> anyhow::Result<DbId> {
    let existing = match &identity {
        LyricsIdentity::Provider { provider_id, .. } => find_provider(db, track_id, provider_id)?,
        LyricsIdentity::Personal { owner_db_id } => find_personal(db, track_id, *owner_db_id)?,
        LyricsIdentity::Shared => find_shared(db, track_id)?,
        LyricsIdentity::Local { source_id, origin } => local_for_source(db, *source_id)?
            .into_iter()
            .find(|row| row.origin == Some(*origin) && row.language == input.language),
    };
    let existing_db_id = existing
        .as_ref()
        .and_then(|row| row.db_id.clone().map(Into::into));
    let id = existing.map_or_else(nanoid, |row| row.id);

    let (provider_id, provider_lyrics_id, kind, origin, parent) = match identity {
        LyricsIdentity::Provider {
            provider_lyrics_id,
            provider_id,
        } => (
            Some(provider_id.to_string()),
            Some(provider_lyrics_id),
            LyricsKind::Provider,
            None,
            Parent::Track(track_id),
        ),
        LyricsIdentity::Personal { owner_db_id } => (
            None,
            None,
            LyricsKind::Personal,
            None,
            Parent::Owned {
                track_id,
                owner_db_id,
            },
        ),
        LyricsIdentity::Shared => (
            None,
            None,
            LyricsKind::Shared,
            None,
            Parent::Track(track_id),
        ),
        LyricsIdentity::Local { source_id, origin } => (
            None,
            None,
            LyricsKind::Local,
            Some(origin),
            Parent::Source(source_id),
        ),
    };

    input.language = normalize_language(&input.language)?;
    let content_hash = compute_content_hash(&input, kind);
    let line_count = u32::try_from(input.lines.len()).unwrap_or(u32::MAX);
    let synced_line_count =
        u32::try_from(input.lines.iter().filter(|line| line.ts_ms > 0).count()).unwrap_or(u32::MAX);
    let max_synced_ts_ms = input.lines.iter().map(|line| line.ts_ms).max().unwrap_or(0);
    let has_word_cues = input.lines.iter().any(|line| !line.words.is_empty());
    let now = input.last_checked_at_ms;

    if let Some(existing_db_id) = existing_db_id {
        let existing_rows: Vec<Lyrics> = db
            .exec(QueryBuilder::select().ids(existing_db_id).query())?
            .try_into()?;
        let existing = existing_rows.into_iter().next();

        if let Some(existing) = existing
            && existing.content_hash == content_hash
        {
            let bumped = Lyrics {
                db_id: existing.db_id.clone(),
                id,
                provider_id: existing.provider_id,
                provider_lyrics_id,
                language: existing.language,
                kind: existing.kind,
                origin: existing.origin,
                plain_text: existing.plain_text,
                line_count: existing.line_count,
                synced_line_count: existing.synced_line_count,
                max_synced_ts_ms: existing.max_synced_ts_ms,
                has_word_cues: existing.has_word_cues,
                content_hash: existing.content_hash,
                last_checked_at_ms: now,
                updated_at_ms: existing.updated_at_ms,
            };
            db.exec_mut(QueryBuilder::insert().element(&bumped).query())?;
            return Ok(existing_db_id);
        }

        remove_children(db, existing_db_id)?;

        let lyrics = Lyrics {
            db_id: Some(NodeId::from(existing_db_id)),
            id,
            provider_id,
            provider_lyrics_id,
            language: input.language,
            kind,
            origin,
            plain_text: input.plain_text,
            line_count,
            synced_line_count,
            max_synced_ts_ms,
            has_word_cues,
            content_hash,
            last_checked_at_ms: now,
            updated_at_ms: now,
        };
        db.exec_mut(QueryBuilder::insert().element(&lyrics).query())?;

        insert_children(db, existing_db_id, &input.lines)?;
        return Ok(existing_db_id);
    }

    let lyrics = Lyrics {
        db_id: None,
        id,
        provider_id,
        provider_lyrics_id,
        language: input.language,
        kind,
        origin,
        plain_text: input.plain_text,
        line_count,
        synced_line_count,
        max_synced_ts_ms,
        has_word_cues,
        content_hash,
        last_checked_at_ms: now,
        updated_at_ms: now,
    };
    let lyrics_db_id = db
        .exec_mut(QueryBuilder::insert().element(&lyrics).query())?
        .elements
        .first()
        .map(|element| element.id)
        .ok_or_else(|| anyhow::anyhow!("lyrics insert returned no id"))?;

    match parent {
        Parent::Track(track_id) => link(db, track_id, lyrics_db_id, None)?,
        Parent::Owned {
            track_id,
            owner_db_id,
        } => {
            link(db, track_id, lyrics_db_id, None)?;
            link(db, owner_db_id, lyrics_db_id, Some(LYRICS_OWNER_KEY))?;
        }
        Parent::Source(source_id) => link(db, source_id, lyrics_db_id, Some(LOCAL_LYRICS_KEY))?,
    }

    insert_children(db, lyrics_db_id, &input.lines)?;
    Ok(lyrics_db_id)
}

/// What a new row hangs off: its track, its track and owner, or its track source.
enum Parent {
    Track(DbId),
    Owned { track_id: DbId, owner_db_id: DbId },
    Source(DbId),
}

fn link(
    db: &mut impl DbAccess,
    from: DbId,
    lyrics_db_id: DbId,
    key: Option<&str>,
) -> anyhow::Result<()> {
    let edge = QueryBuilder::insert().edges().from(from).to(lyrics_db_id);
    match key {
        Some(key) => db.exec_mut(edge.values_uniform([(key, 1_u64).into()]).query())?,
        None => db.exec_mut(edge.query())?,
    };
    Ok(())
}

fn insert_children(
    db: &mut impl DbAccess,
    lyrics_db_id: DbId,
    lines: &[LineInput],
) -> anyhow::Result<()> {
    for (idx, line) in lines.iter().enumerate() {
        let line_idx = u32::try_from(idx).unwrap_or(u32::MAX);
        let line_row = LyricLine {
            db_id: None,
            id: nanoid(),
            ts_ms: line.ts_ms,
            text: line.text.clone(),
        };
        let line_db_id = db
            .exec_mut(QueryBuilder::insert().element(&line_row).query())?
            .elements
            .first()
            .map(|element| element.id)
            .ok_or_else(|| anyhow::anyhow!("lyric line insert returned no id"))?;

        db.exec_mut(
            QueryBuilder::insert()
                .edges()
                .from(lyrics_db_id)
                .to(line_db_id)
                .values_uniform([(EDGE_LINE_IDX_KEY, u64::from(line_idx)).into()])
                .query(),
        )?;

        for (word_idx, word) in line.words.iter().enumerate() {
            let word_idx = u32::try_from(word_idx).unwrap_or(u32::MAX);
            let word_row = LyricWord {
                db_id: None,
                id: nanoid(),
                ts_ms: word.ts_ms,
                char_start: word.char_start,
                char_end: word.char_end,
            };
            let word_db_id = db
                .exec_mut(QueryBuilder::insert().element(&word_row).query())?
                .elements
                .first()
                .map(|element| element.id)
                .ok_or_else(|| anyhow::anyhow!("lyric word insert returned no id"))?;
            db.exec_mut(
                QueryBuilder::insert()
                    .edges()
                    .from(line_db_id)
                    .to(word_db_id)
                    .values_uniform([(EDGE_WORD_IDX_KEY, u64::from(word_idx)).into()])
                    .query(),
            )?;
        }
    }
    Ok(())
}

fn remove_children(db: &mut impl DbAccess, lyrics_db_id: DbId) -> anyhow::Result<()> {
    // Graph walk: Lyrics -[edge]-> LyricLine -[edge]-> LyricWord, so lines
    // sit at distance 2 and words at distance 4 from the Lyrics node.
    let line_ids: Vec<DbId> = db
        .exec(
            QueryBuilder::search()
                .from(lyrics_db_id)
                .where_()
                .distance(CountComparison::Equal(2))
                .and()
                .key("db_element_id")
                .value("LyricLine")
                .query(),
        )?
        .ids()
        .into_iter()
        .filter(|id| id.0 > 0)
        .collect();

    let word_ids: Vec<DbId> = if line_ids.is_empty() {
        Vec::new()
    } else {
        db.exec(
            QueryBuilder::search()
                .from(lyrics_db_id)
                .where_()
                .distance(CountComparison::Equal(4))
                .and()
                .key("db_element_id")
                .value("LyricWord")
                .query(),
        )?
        .ids()
        .into_iter()
        .filter(|id| id.0 > 0)
        .collect()
    };

    let mut to_remove = Vec::with_capacity(line_ids.len() + word_ids.len());
    to_remove.extend(word_ids);
    to_remove.extend(line_ids);

    if !to_remove.is_empty() {
        db.exec_mut(QueryBuilder::remove().ids(to_remove).query())?;
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn delete_by_db_id(db: &mut DbAny, lyrics_db_id: DbId) -> anyhow::Result<()> {
    db.transaction_mut(|t| remove_row(t, lyrics_db_id))
}

pub fn delete_personal(db: &mut DbAny, track_id: DbId, owner_db_id: DbId) -> anyhow::Result<bool> {
    db.transaction_mut(|t| -> anyhow::Result<bool> {
        let Some(row) = find_personal(t, track_id, owner_db_id)? else {
            return Ok(false);
        };
        remove_row(t, node_id(&row)?)?;
        Ok(true)
    })
}

pub fn delete_shared(db: &mut DbAny, track_id: DbId) -> anyhow::Result<bool> {
    db.transaction_mut(|t| -> anyhow::Result<bool> {
        let Some(row) = find_shared(t, track_id)? else {
            return Ok(false);
        };
        remove_row(t, node_id(&row)?)?;
        Ok(true)
    })
}

pub(crate) fn delete_personal_for_owner_in_txn(
    db: &mut impl DbAccess,
    owner_db_id: DbId,
) -> anyhow::Result<()> {
    let lyrics_ids: Vec<DbId> = db
        .exec(
            QueryBuilder::select()
                .search()
                .from(owner_db_id)
                .where_()
                .edge()
                .and()
                .distance(CountComparison::Equal(1))
                .and()
                .keys(LYRICS_OWNER_KEY)
                .end_where()
                .query(),
        )?
        .elements
        .into_iter()
        .map(|edge| edge.to)
        .collect();

    for lyrics_db_id in lyrics_ids {
        remove_row(db, lyrics_db_id)?;
    }
    Ok(())
}

/// Removes the rows hanging off the track, every kind but local, and returns whether it had any.
pub(crate) fn delete_for_track_in_txn(
    db: &mut impl DbAccess,
    track_id: DbId,
) -> anyhow::Result<bool> {
    if !is_track(db, track_id)? {
        return Ok(false);
    }
    let ids: Vec<DbId> = db
        .exec(
            QueryBuilder::search()
                .from(track_id)
                .where_()
                .distance(CountComparison::Equal(2))
                .and()
                .key("db_element_id")
                .value("Lyrics")
                .query(),
        )?
        .ids()
        .into_iter()
        .filter(|id| id.0 > 0)
        .collect();

    let any = !ids.is_empty();
    for lyrics_db_id in ids {
        remove_row(db, lyrics_db_id)?;
    }
    Ok(any)
}

/// [`delete_for_track_in_txn`] in a transaction of its own.
pub fn delete_for_track(db: &mut DbAny, track_id: DbId) -> anyhow::Result<bool> {
    db.transaction_mut(|t| -> anyhow::Result<bool> { delete_for_track_in_txn(t, track_id) })
}

fn remove_row(db: &mut impl DbAccess, lyrics_db_id: DbId) -> anyhow::Result<()> {
    remove_children(db, lyrics_db_id)?;
    db.exec_mut(QueryBuilder::remove().ids(lyrics_db_id).query())?;
    Ok(())
}

/// A row [`sync_local`] left out, with why.
#[derive(Debug)]
pub struct RejectedRow {
    /// As the row gave it.
    pub language: String,
    pub error: anyhow::Error,
}

/// Writes `rows` as the `origin` rows of the track source `source_id`, one per language, inside
/// the caller's transaction, and returns the rows it left out. A row whose content is unchanged
/// stays as it is. Of `rows` in one language the first that passes validation counts; one that
/// doesn't, or whose language is invalid, is left out, and the row stored in its language stays.
/// With `prune_missing`, a stored row in a language no row gave goes.
pub fn sync_local(
    db: &mut impl DbAccess,
    source_id: DbId,
    origin: LocalOrigin,
    rows: Vec<LyricsInput>,
    prune_missing: bool,
    max_ts_ms: Option<u64>,
) -> anyhow::Result<Vec<RejectedRow>> {
    let mut given = std::collections::HashSet::new();
    let mut written = std::collections::HashSet::new();
    let mut rejected = Vec::new();
    for mut input in rows {
        let checked = normalize_language(&input.language)
            .and_then(|language| validate_input(&input, max_ts_ms).map(|()| language));
        let language = match checked {
            Ok(language) => language,
            Err(error) => {
                if let Ok(language) = normalize_language(&input.language) {
                    given.insert(language);
                }
                rejected.push(RejectedRow {
                    language: input.language,
                    error,
                });
                continue;
            }
        };
        given.insert(language.clone());
        if !written.insert(language.clone()) {
            continue;
        }
        input.language = language;
        write_row(
            db,
            source_id,
            input,
            LyricsIdentity::Local { source_id, origin },
        )?;
    }
    if prune_missing {
        for row in local_for_source(db, source_id)? {
            if row.origin == Some(origin) && !given.contains(&row.language) {
                remove_row(db, node_id(&row)?)?;
            }
        }
    }
    Ok(rejected)
}

/// Removes the elements `ids`, raw, with the local rows of the track sources among them, which
/// nothing would reach once their source is gone. Every removal of track sources goes through it.
pub(crate) fn remove_with_local_rows(db: &mut impl DbAccess, ids: &[DbId]) -> anyhow::Result<()> {
    for source_id in super::graph::existing_ids(db, ids, "TrackSource")? {
        for row in local_for_source(db, source_id)? {
            remove_row(db, node_id(&row)?)?;
        }
    }
    if !ids.is_empty() {
        db.exec_mut(QueryBuilder::remove().ids(ids).query())?;
    }
    Ok(())
}

fn node_id(row: &Lyrics) -> anyhow::Result<DbId> {
    row.db_id
        .clone()
        .map(Into::into)
        .ok_or_else(|| anyhow::anyhow!("lyrics row selected without db_id"))
}

#[cfg(test)]
mod tests {
    use std::ops::{
        Deref,
        DerefMut,
    };

    use super::*;
    use crate::test_db;

    fn line(ts_ms: u64, text: &str) -> LineInput {
        LineInput {
            ts_ms,
            text: text.to_string(),
            words: Vec::new(),
        }
    }

    struct TestPluginInput {
        id: String,
        provider_id: String,
        input: LyricsInput,
    }

    impl Deref for TestPluginInput {
        type Target = LyricsInput;

        fn deref(&self) -> &Self::Target {
            &self.input
        }
    }

    impl DerefMut for TestPluginInput {
        fn deref_mut(&mut self) -> &mut Self::Target {
            &mut self.input
        }
    }

    fn plugin_input(id: &str, provider: &str, plain: &str) -> TestPluginInput {
        TestPluginInput {
            id: id.to_string(),
            provider_id: provider.to_string(),
            input: LyricsInput {
                language: "eng".to_string(),
                plain_text: plain.to_string(),
                lines: Vec::new(),
                last_checked_at_ms: 100,
            },
        }
    }

    fn upsert_from_plugin(
        db: &mut DbAny,
        track_id: DbId,
        input: TestPluginInput,
        max_ts_ms: Option<u64>,
    ) -> anyhow::Result<DbId> {
        super::upsert_from_plugin(
            db,
            track_id,
            input.input,
            input.id,
            &input.provider_id,
            max_ts_ms,
        )
    }

    #[test]
    fn plugin_upsert_creates_row_and_connects_to_track_and_lyrics_collection() -> anyhow::Result<()>
    {
        let mut db = test_db::new_test_db()?;
        let track_id = crate::fixtures::insert_track(&mut db, "song")?;

        let lyrics_db_id = upsert_from_plugin(
            &mut db,
            track_id,
            plugin_input("abc", "plug", "hello"),
            None,
        )?;

        let rows = rows_for_track(&db, track_id)?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].provider_lyrics_id.as_deref(), Some("abc"));
        assert_eq!(
            crate::lookup::find_node_id_by_id(&db, &rows[0].id)?,
            Some(lyrics_db_id),
            "a provider row's id resolves to its own node"
        );
        assert_eq!(rows[0].provider_id.as_deref(), Some("plug"));
        assert_eq!(rows[0].kind, LyricsKind::Provider);
        assert!(owner_edges(&db, lyrics_db_id)?.is_empty());
        assert_eq!(rows[0].plain_text, "hello");
        assert_eq!(rows[0].line_count, 0);
        assert_eq!(rows[0].synced_line_count, 0);
        assert_eq!(rows[0].max_synced_ts_ms, 0);
        assert!(!rows[0].has_word_cues);
        assert_eq!(rows[0].last_checked_at_ms, 100);
        assert_eq!(
            rows[0].db_id.as_ref().map(|n| DbId::from(n.clone())),
            Some(lyrics_db_id)
        );
        Ok(())
    }

    #[test]
    fn plugin_manual_provider_id_is_distinct_from_manual_lyrics_kind() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db().unwrap();
        let track_id = crate::fixtures::insert_track(&mut db, "song").unwrap();

        upsert_from_plugin(
            &mut db,
            track_id,
            plugin_input("x", "manual", "provider"),
            None,
        )?;
        upsert_shared(
            &mut db,
            track_id,
            plugin_input("ignored", "ignored", "shared").input,
            None,
        )?;
        let rows = rows_for_track(&db, track_id)?;
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().any(|row| row.kind == LyricsKind::Provider));
        assert!(rows.iter().any(|row| row.kind == LyricsKind::Shared));
        Ok(())
    }

    #[test]
    fn plugin_upsert_rejects_non_ascii_provider_id() {
        let mut db = test_db::new_test_db().unwrap();
        let track_id = crate::fixtures::insert_track(&mut db, "song").unwrap();

        // A Cyrillic homoglyph — blocked at the ASCII gate so the admin
        // UI can't surface spoofed provider names.
        let err = upsert_from_plugin(
            &mut db,
            track_id,
            plugin_input("x", "us\u{0435}r", ""),
            None,
        )
        .unwrap_err();
        assert!(err.to_string().contains("provider_id"), "error was: {err}");

        for bad in ["", "   ", " plug", "plug ", "a b", "plug\ttab"] {
            let err = upsert_from_plugin(&mut db, track_id, plugin_input("x", bad, ""), None)
                .unwrap_err();
            assert!(
                err.to_string().contains("provider_id"),
                "expected rejection for {bad:?}, got: {err}"
            );
        }
    }

    #[test]
    fn plugin_upsert_rejects_synced_lines_without_max_ts_ms() {
        let mut db = test_db::new_test_db().unwrap();
        let track_id = crate::fixtures::insert_track(&mut db, "song").unwrap();

        let mut input = plugin_input("x", "plug", "");
        input.lines = vec![line(1_000, "one"), line(2_000, "two")];
        let err = upsert_from_plugin(&mut db, track_id, input, None).unwrap_err();
        assert!(err.to_string().contains("max_ts_ms"), "error was: {err}");

        // Plain-text-only writes without a bound are still allowed.
        upsert_from_plugin(&mut db, track_id, plugin_input("p", "plug", "plain"), None).unwrap();
    }

    #[test]
    fn personal_upsert_stamps_kind_and_links_owner_edge() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let track_id = crate::fixtures::insert_track(&mut db, "song")?;
        let alice = test_db::insert_user(&mut db, "alice")?;

        let input = plugin_input("u-1", "ignored", "mine");
        let lyrics_db_id = upsert_personal(&mut db, track_id, input.input, alice, None)?;
        let input = plugin_input("u-1", "ignored", "mine, edited");
        assert_eq!(
            upsert_personal(&mut db, track_id, input.input, alice, None)?,
            lyrics_db_id
        );

        let rows = rows_for_track(&db, track_id)?;
        assert_eq!(rows.len(), 1);
        assert_eq!(
            crate::lookup::find_node_id_by_id(&db, &rows[0].id)?,
            Some(lyrics_db_id)
        );
        assert_eq!(rows[0].provider_id, None);
        assert_eq!(rows[0].kind, LyricsKind::Personal);
        assert_eq!(
            owner_edges(&db, lyrics_db_id)?
                .into_iter()
                .map(|(_, owner)| owner)
                .collect::<Vec<_>>(),
            vec![alice]
        );
        Ok(())
    }

    #[test]
    fn personal_upsert_rejects_non_user_owner() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let track_id = crate::fixtures::insert_track(&mut db, "song")?;
        let other_track = crate::fixtures::insert_track(&mut db, "other")?;

        let err = upsert_personal(
            &mut db,
            track_id,
            plugin_input("x", "ignored", "mine").input,
            other_track,
            None,
        )
        .unwrap_err();
        assert!(err.to_string().contains("not a user"), "error was: {err}");
        assert!(rows_for_track(&db, track_id)?.is_empty());
        Ok(())
    }

    #[test]
    fn visible_rows_never_include_another_users_personal_lyrics() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let track_id = crate::fixtures::insert_track(&mut db, "song")?;
        let alice = test_db::insert_user(&mut db, "alice")?;
        let bob = test_db::insert_user(&mut db, "bob")?;

        upsert_from_plugin(
            &mut db,
            track_id,
            plugin_input("p", "plug", "provider"),
            None,
        )?;
        upsert_shared(
            &mut db,
            track_id,
            plugin_input("s", "ignored", "shared").input,
            None,
        )?;
        upsert_personal(
            &mut db,
            track_id,
            plugin_input("a", "ignored", "alice").input,
            alice,
            None,
        )?;
        upsert_personal(
            &mut db,
            track_id,
            plugin_input("b", "ignored", "bob").input,
            bob,
            None,
        )?;

        let texts = |db: &DbAny, viewer| -> anyhow::Result<Vec<String>> {
            let mut texts: Vec<String> = get_visible_for_track(db, track_id, viewer)?
                .into_iter()
                .map(|row| row.plain_text)
                .collect();
            texts.sort();
            Ok(texts)
        };
        assert_eq!(texts(&db, Some(alice))?, ["alice", "provider", "shared"]);
        assert_eq!(texts(&db, Some(bob))?, ["bob", "provider", "shared"]);
        assert_eq!(texts(&db, None)?, ["provider", "shared"]);

        assert_eq!(
            find_personal(&db, track_id, alice)?.map(|row| row.plain_text),
            Some("alice".to_string())
        );
        assert!(delete_personal(&mut db, track_id, alice)?);
        assert!(find_personal(&db, track_id, alice)?.is_none());
        assert_eq!(texts(&db, Some(bob))?, ["bob", "provider", "shared"]);
        Ok(())
    }

    #[test]
    fn get_visible_resolves_rows_to_their_track_and_hides_other_users_personal_rows()
    -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let track_id = crate::fixtures::insert_track(&mut db, "song")?;
        let alice = test_db::insert_user(&mut db, "alice")?;
        let bob = test_db::insert_user(&mut db, "bob")?;

        let provider = upsert_from_plugin(
            &mut db,
            track_id,
            plugin_input("p", "plug", "provider"),
            None,
        )?;
        let personal = upsert_personal(
            &mut db,
            track_id,
            plugin_input("a", "ignored", "alice").input,
            alice,
            None,
        )?;

        let seen =
            |db: &DbAny, lyrics_id, viewer| -> anyhow::Result<Option<(Option<DbId>, String)>> {
                Ok(get_visible(db, lyrics_id, viewer)?
                    .map(|(track, row)| (track.db_id.map(DbId::from), row.plain_text)))
            };
        assert_eq!(
            seen(&db, provider, None)?,
            Some((Some(track_id), "provider".to_string()))
        );
        assert_eq!(
            seen(&db, personal, Some(alice))?,
            Some((Some(track_id), "alice".to_string()))
        );
        assert_eq!(seen(&db, personal, Some(bob))?, None);
        assert_eq!(seen(&db, personal, None)?, None);
        assert_eq!(
            seen(&db, track_id, Some(alice))?,
            None,
            "a track is no lyrics row"
        );
        Ok(())
    }

    #[test]
    fn personal_row_without_owner_edge_is_hidden_from_everyone() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let track_id = crate::fixtures::insert_track(&mut db, "song")?;
        let alice = test_db::insert_user(&mut db, "alice")?;
        let lyrics_db_id = upsert_personal(
            &mut db,
            track_id,
            plugin_input("a", "ignored", "orphaned").input,
            alice,
            None,
        )?;
        let edge_ids: Vec<DbId> = owner_edges(&db, lyrics_db_id)?
            .into_iter()
            .map(|(edge, _)| edge)
            .collect();
        assert_eq!(edge_ids.len(), 1);
        db.exec_mut(QueryBuilder::remove().ids(edge_ids).query())?;

        assert_eq!(rows_for_track(&db, track_id)?.len(), 1);
        assert!(get_visible_for_track(&db, track_id, Some(alice))?.is_empty());
        assert!(get_visible_for_track(&db, track_id, None)?.is_empty());
        assert!(find_personal(&db, track_id, alice)?.is_none());
        assert!(find_shared(&db, track_id)?.is_none());
        Ok(())
    }

    #[test]
    fn owner_edge_keeps_catalog_traversals_closed() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let library_a = test_db::insert_library(&mut db, "A", "/a")?;
        let library_b = test_db::insert_library(&mut db, "B", "/b")?;
        let release = crate::fixtures::insert_release(&mut db, "release")?;
        let track_id = crate::fixtures::insert_track(&mut db, "song")?;
        crate::fixtures::connect(&mut db, library_a, release)?;
        crate::fixtures::link_track(&mut db, release, track_id)?;
        let entry = crate::entries::Entry {
            db_id: None,
            id: nanoid(),
            full_path: "/b/other.flac".into(),
            kind: crate::entries::EntryKind::File,
            file_kind: Some("audio".to_string()),
            name: "other.flac".to_string(),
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
        let entry_id = db
            .exec_mut(QueryBuilder::insert().element(&entry).query())?
            .ids()[0];
        crate::fixtures::connect(&mut db, library_b, entry_id)?;
        let alice = test_db::insert_user(&mut db, "alice")?;
        crate::libraries::grant_access(
            &mut db,
            alice,
            library_b,
            crate::libraries::AccessKind::ReadWrite,
        )?;

        upsert_personal(
            &mut db,
            track_id,
            plugin_input("a", "ignored", "alice").input,
            alice,
            None,
        )?;

        assert!(crate::entries::load_existing(&db, library_a)?.is_empty());
        assert!(crate::entries::get_by_track(&db, track_id)?.is_empty());
        Ok(())
    }

    #[test]
    fn personal_and_shared_manual_rows_are_singletons_in_their_scopes() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let track_id = crate::fixtures::insert_track(&mut db, "song")?;

        let alice = test_db::insert_user(&mut db, "alice")?;
        let bob_user = test_db::insert_user(&mut db, "bob")?;
        let alice_first = upsert_personal(
            &mut db,
            track_id,
            plugin_input("ignored-a", "ignored", "alice one").input,
            alice,
            None,
        )?;
        let alice_row_id = find_personal(&db, track_id, alice)?
            .map(|row| row.id)
            .expect("alice personal row");
        let alice_second = upsert_personal(
            &mut db,
            track_id,
            plugin_input("ignored-b", "ignored", "alice two").input,
            alice,
            None,
        )?;
        let bob = upsert_personal(
            &mut db,
            track_id,
            plugin_input("ignored", "ignored", "bob").input,
            bob_user,
            None,
        )?;
        let shared_first = upsert_shared(
            &mut db,
            track_id,
            plugin_input("ignored-a", "ignored", "shared one").input,
            None,
        )?;
        let shared_second = upsert_shared(
            &mut db,
            track_id,
            plugin_input("ignored-b", "ignored", "shared two").input,
            None,
        )?;

        assert_eq!(alice_first, alice_second);
        assert_ne!(alice_second, bob);
        assert_eq!(shared_first, shared_second);
        let rows = rows_for_track(&db, track_id)?;
        assert_eq!(rows.len(), 3);
        assert_eq!(
            find_personal(&db, track_id, alice)?.map(|row| row.plain_text),
            Some("alice two".to_string())
        );
        assert_eq!(
            find_personal(&db, track_id, bob_user)?.map(|row| row.plain_text),
            Some("bob".to_string())
        );
        assert!(
            rows.iter()
                .any(|row| row.kind == LyricsKind::Shared && row.plain_text == "shared two")
        );
        assert_eq!(
            find_personal(&db, track_id, alice)?.map(|row| row.id),
            Some(alice_row_id),
            "rewriting a personal row keeps its id"
        );
        let row_ids: std::collections::HashSet<_> =
            rows.iter().map(|row| row.id.as_str()).collect();
        assert_eq!(row_ids.len(), rows.len(), "each lyrics row has its own id");
        for row in &rows {
            assert_eq!(
                crate::lookup::find_node_id_by_id(&db, &row.id)?,
                row.db_id.clone().map(DbId::from),
                "row id resolves to its own node"
            );
        }
        Ok(())
    }

    #[test]
    fn upsert_scopes_by_track_so_shared_id_does_not_cross_tracks() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let track_a = crate::fixtures::insert_track(&mut db, "a")?;
        let track_b = crate::fixtures::insert_track(&mut db, "b")?;

        let a_id = upsert_from_plugin(&mut db, track_a, plugin_input("x", "plug", "A"), None)?;
        let b_id = upsert_from_plugin(&mut db, track_b, plugin_input("x", "plug", "B"), None)?;

        assert_ne!(
            a_id, b_id,
            "same plugin id on two tracks must create two rows"
        );

        let a_rows = rows_for_track(&db, track_a)?;
        let b_rows = rows_for_track(&db, track_b)?;
        assert_eq!(a_rows.len(), 1);
        assert_eq!(b_rows.len(), 1);
        assert_eq!(a_rows[0].plain_text, "A");
        assert_eq!(b_rows[0].plain_text, "B");
        assert_ne!(
            a_rows[0].id, b_rows[0].id,
            "the same upstream id on two tracks gets two public ids"
        );
        assert_eq!(
            crate::lookup::find_node_id_by_id(&db, &a_rows[0].id)?,
            Some(a_id)
        );
        assert_eq!(
            crate::lookup::find_node_id_by_id(&db, &b_rows[0].id)?,
            Some(b_id)
        );
        Ok(())
    }

    #[test]
    fn upsert_scopes_by_provider_so_shared_id_stays_separate() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let track_id = crate::fixtures::insert_track(&mut db, "song")?;

        upsert_from_plugin(
            &mut db,
            track_id,
            plugin_input("x", "plug", "from-plug"),
            None,
        )?;
        upsert_from_plugin(
            &mut db,
            track_id,
            plugin_input("x", "embedded", "from-embedded"),
            None,
        )?;

        let mut rows = rows_for_track(&db, track_id)?;
        rows.sort_by(|a, b| a.provider_id.cmp(&b.provider_id));
        assert_eq!(
            rows.len(),
            2,
            "same id under different providers must stay separate"
        );
        assert_eq!(rows[0].provider_id.as_deref(), Some("embedded"));
        assert_eq!(rows[0].plain_text, "from-embedded");
        assert_eq!(rows[1].provider_id.as_deref(), Some("plug"));
        assert_eq!(rows[1].plain_text, "from-plug");
        Ok(())
    }

    #[test]
    fn personal_lyrics_coexist_with_provider_named_manual() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let track_id = crate::fixtures::insert_track(&mut db, "song")?;

        let alice = test_db::insert_user(&mut db, "alice")?;
        let user_input = plugin_input("shared-id", "manual", "user-authored");
        upsert_personal(&mut db, track_id, user_input.input, alice, None)?;

        let plugin_attempt = plugin_input("shared-id", "manual", "plugin-injected");
        upsert_from_plugin(&mut db, track_id, plugin_attempt, None)?;

        let rows = rows_for_track(&db, track_id)?;
        assert_eq!(rows.len(), 2);
        assert!(
            rows.iter().any(|row| {
                row.kind == LyricsKind::Personal && row.plain_text == "user-authored"
            })
        );
        assert!(rows.iter().any(|row| {
            row.kind == LyricsKind::Provider && row.plain_text == "plugin-injected"
        }));
        Ok(())
    }

    #[test]
    fn upsert_rejects_control_characters_in_line_text() {
        let mut db = test_db::new_test_db().unwrap();
        let track_id = crate::fixtures::insert_track(&mut db, "song").unwrap();

        let cases = [
            "clean\nsecond",
            "clean\rseparator",
            "nul\0inside",
            "bell\x07here",
        ];
        for bad in cases {
            let mut input = plugin_input("x", "plug", "");
            input.lines = vec![line(0, bad)];
            let err = upsert_from_plugin(&mut db, track_id, input, None).unwrap_err();
            assert!(
                err.to_string().contains("control characters"),
                "expected rejection for {bad:?}, got: {err}"
            );
        }

        let rows = rows_for_track(&db, track_id).unwrap();
        assert!(rows.is_empty(), "no bad input should have landed");
    }

    #[test]
    fn upsert_rejects_ts_ms_above_max() {
        let mut db = test_db::new_test_db().unwrap();
        let track_id = crate::fixtures::insert_track(&mut db, "song").unwrap();

        let mut input = plugin_input("x", "plug", "");
        input.lines = vec![line(100_000, "ok"), line(u64::MAX, "forged")];

        let err = upsert_from_plugin(&mut db, track_id, input, Some(200_000)).unwrap_err();
        assert!(
            err.to_string().contains("exceeds maximum"),
            "error was: {err}"
        );

        let rows = rows_for_track(&db, track_id).unwrap();
        assert!(rows.is_empty());
    }

    #[test]
    fn upsert_normalizes_empty_language_to_und() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let track_id = crate::fixtures::insert_track(&mut db, "song")?;

        let mut input = plugin_input("abc", "plug", "hello");
        input.language = "   ".to_string();
        upsert_from_plugin(&mut db, track_id, input, None)?;

        let rows = rows_for_track(&db, track_id)?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].language, "und");
        Ok(())
    }

    #[test]
    fn upsert_casefolds_language() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let track_id = crate::fixtures::insert_track(&mut db, "song")?;

        let mut input = plugin_input("abc", "plug", "hello");
        input.language = "  ENG  ".to_string();
        upsert_from_plugin(&mut db, track_id, input, None)?;

        let rows = rows_for_track(&db, track_id)?;
        assert_eq!(rows[0].language, "eng");
        Ok(())
    }

    #[test]
    fn lyrics_language_uses_shared_locale_normalization() -> anyhow::Result<()> {
        assert_eq!(normalize_language("en")?, "eng");
        assert_eq!(normalize_language("Japanese")?, "jpn");
        assert_eq!(normalize_language("und")?, "und");
        assert!(normalize_language("not-a-language").is_err());
        Ok(())
    }

    #[test]
    fn upsert_rejects_invalid_word_ranges() {
        let mut db = test_db::new_test_db().unwrap();
        let track_id = crate::fixtures::insert_track(&mut db, "song").unwrap();

        let make = |words: Vec<WordInput>| {
            let mut input = plugin_input("x", "plug", "");
            input.lines = vec![LineInput {
                ts_ms: 100,
                text: "hello".to_string(),
                words,
            }];
            input
        };

        // char_start >= char_end
        let err = upsert_from_plugin(
            &mut db,
            track_id,
            make(vec![WordInput {
                ts_ms: 0,
                char_start: 2,
                char_end: 2,
            }]),
            Some(10_000),
        )
        .unwrap_err();
        assert!(err.to_string().contains("empty range"), "got: {err}");

        // char_end > text.chars().count()
        let err = upsert_from_plugin(
            &mut db,
            track_id,
            make(vec![WordInput {
                ts_ms: 0,
                char_start: 0,
                char_end: 99,
            }]),
            Some(10_000),
        )
        .unwrap_err();
        assert!(
            err.to_string().contains("exceeds text length"),
            "got: {err}"
        );

        // Overlapping words
        let err = upsert_from_plugin(
            &mut db,
            track_id,
            make(vec![
                WordInput {
                    ts_ms: 0,
                    char_start: 0,
                    char_end: 3,
                },
                WordInput {
                    ts_ms: 10,
                    char_start: 2,
                    char_end: 5,
                },
            ]),
            Some(10_000),
        )
        .unwrap_err();
        assert!(err.to_string().contains("overlaps"), "got: {err}");

        assert!(rows_for_track(&db, track_id).unwrap().is_empty());
    }

    #[test]
    fn content_hash_length_prefixes_strings() {
        let mut shifted_plain = plugin_input("x", "plug", "ab\x1fcd");
        shifted_plain.lines = vec![line(0, "")];
        let mut different_shape = plugin_input("x", "plug", "ab");
        different_shape.lines = vec![line(0, "cd")];

        let h1 = compute_content_hash(&shifted_plain, LyricsKind::Provider);
        let h2 = compute_content_hash(&different_shape, LyricsKind::Provider);
        assert_ne!(
            h1, h2,
            "length-prefixing must distinguish payloads that would otherwise hash identically under delimiter-only encoding"
        );
    }

    #[test]
    fn upsert_rejects_oversize_plain_text() {
        let mut db = test_db::new_test_db().unwrap();
        let track_id = crate::fixtures::insert_track(&mut db, "song").unwrap();

        let big = "a".repeat(MAX_PLAIN_TEXT_BYTES + 1);
        let input = plugin_input("x", "plug", &big);
        let err = upsert_from_plugin(&mut db, track_id, input, None).unwrap_err();
        assert!(err.to_string().contains("plain_text"), "got: {err}");
    }

    #[test]
    fn upsert_rejects_oversize_line_count() {
        let mut db = test_db::new_test_db().unwrap();
        let track_id = crate::fixtures::insert_track(&mut db, "song").unwrap();

        let mut input = plugin_input("x", "plug", "");
        input.lines = (0..(MAX_LINES_PER_LYRIC + 1))
            .map(|i| line(i as u64, "x"))
            .collect();
        let err = upsert_from_plugin(&mut db, track_id, input, None).unwrap_err();
        assert!(err.to_string().contains("lines.len()"), "got: {err}");
    }

    #[test]
    fn upsert_rejects_oversize_line_text() {
        let mut db = test_db::new_test_db().unwrap();
        let track_id = crate::fixtures::insert_track(&mut db, "song").unwrap();

        let mut input = plugin_input("x", "plug", "");
        input.lines = vec![line(0, &"x".repeat(MAX_LINE_TEXT_BYTES + 1))];
        let err = upsert_from_plugin(&mut db, track_id, input, None).unwrap_err();
        assert!(err.to_string().contains("text length"), "got: {err}");
    }

    #[test]
    fn provider_upsert_replaces_changed_upstream_id() {
        let mut db = test_db::new_test_db().unwrap();
        let track_id = crate::fixtures::insert_track(&mut db, "song").unwrap();

        let first_id = upsert_from_plugin(
            &mut db,
            track_id,
            plugin_input("old-upstream", "plug", "old"),
            None,
        )
        .unwrap();
        let first_public_id = rows_for_track(&db, track_id).unwrap()[0].id.clone();
        let replacement_id = upsert_from_plugin(
            &mut db,
            track_id,
            plugin_input("new-upstream", "plug", "old"),
            None,
        )
        .unwrap();
        assert_eq!(replacement_id, first_id);
        let rows = rows_for_track(&db, track_id).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].id, first_public_id,
            "the public id survives the change"
        );
        assert_eq!(rows[0].provider_lyrics_id.as_deref(), Some("new-upstream"));
        assert_eq!(rows[0].plain_text, "old");
    }

    #[test]
    fn upsert_accepts_valid_adjacent_word_ranges() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let track_id = crate::fixtures::insert_track(&mut db, "song")?;

        let mut input = plugin_input("x", "plug", "");
        input.lines = vec![LineInput {
            ts_ms: 100,
            text: "ab cd".to_string(),
            words: vec![
                WordInput {
                    ts_ms: 0,
                    char_start: 0,
                    char_end: 2,
                },
                WordInput {
                    ts_ms: 50,
                    char_start: 3,
                    char_end: 5,
                },
            ],
        }];
        upsert_from_plugin(&mut db, track_id, input, Some(10_000))?;
        assert_eq!(rows_for_track(&db, track_id)?.len(), 1);
        Ok(())
    }

    #[test]
    fn upsert_same_content_is_noop_but_bumps_last_checked_at() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let track_id = crate::fixtures::insert_track(&mut db, "song")?;

        let first = upsert_from_plugin(
            &mut db,
            track_id,
            plugin_input("abc", "plug", "hello"),
            None,
        )?;

        let mut second_input = plugin_input("abc", "plug", "hello");
        second_input.last_checked_at_ms = 200;
        let second = upsert_from_plugin(&mut db, track_id, second_input, None)?;

        assert_eq!(first, second);

        let rows = rows_for_track(&db, track_id)?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].last_checked_at_ms, 200);
        assert_eq!(
            rows[0].updated_at_ms, 100,
            "updated_at_ms must not bump on no-op"
        );
        Ok(())
    }

    #[test]
    fn upsert_changed_content_replaces_children_and_bumps_updated_at() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let track_id = crate::fixtures::insert_track(&mut db, "song")?;

        let bound = Some(10_000);
        let mut first_input = plugin_input("abc", "plug", "");
        first_input.lines = vec![line(0, "one"), line(1000, "two")];
        let lyrics_id = upsert_from_plugin(&mut db, track_id, first_input, bound)?;

        let detail = get_detail(&db, lyrics_id)?.expect("lyrics");
        assert_eq!(detail.lines.len(), 2);
        assert_eq!(detail.lines[0].line.text, "one");
        assert_eq!(detail.lines[1].line.ts_ms, 1000);
        assert_eq!(detail.lyrics.line_count, 2);
        assert_eq!(detail.lyrics.max_synced_ts_ms, 1000);

        let mut second_input = plugin_input("abc", "plug", "");
        second_input.lines = vec![line(0, "alpha"), line(500, "beta"), line(2000, "gamma")];
        second_input.last_checked_at_ms = 500;
        upsert_from_plugin(&mut db, track_id, second_input, bound)?;

        let detail = get_detail(&db, lyrics_id)?.expect("lyrics");
        assert_eq!(detail.lines.len(), 3);
        assert_eq!(detail.lines[0].line.text, "alpha");
        assert_eq!(detail.lines[2].line.ts_ms, 2000);
        assert_eq!(detail.lyrics.line_count, 3);
        assert_eq!(detail.lyrics.max_synced_ts_ms, 2000);
        assert_eq!(detail.lyrics.updated_at_ms, 500);
        Ok(())
    }

    #[test]
    fn upsert_with_word_cues_flips_has_word_cues() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let track_id = crate::fixtures::insert_track(&mut db, "song")?;

        let mut input = plugin_input("xyz", "plug", "");
        input.lines = vec![LineInput {
            ts_ms: 0,
            text: "ohayou".to_string(),
            words: vec![
                WordInput {
                    ts_ms: 0,
                    char_start: 0,
                    char_end: 1,
                },
                WordInput {
                    ts_ms: 100,
                    char_start: 1,
                    char_end: 3,
                },
                WordInput {
                    ts_ms: 200,
                    char_start: 3,
                    char_end: 6,
                },
            ],
        }];
        let lyrics_id = upsert_from_plugin(&mut db, track_id, input, Some(10_000))?;

        let detail = get_detail(&db, lyrics_id)?.expect("lyrics");
        assert!(detail.lyrics.has_word_cues);
        assert_eq!(detail.lines[0].words.len(), 3);
        assert_eq!(detail.lines[0].words[1].char_start, 1);
        assert_eq!(detail.lines[0].words[2].ts_ms, 200);
        Ok(())
    }

    #[test]
    fn multiple_providers_on_same_track_coexist() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let track_id = crate::fixtures::insert_track(&mut db, "song")?;

        upsert_from_plugin(
            &mut db,
            track_id,
            plugin_input("l-1", "plug", "from plug"),
            None,
        )?;
        upsert_from_plugin(
            &mut db,
            track_id,
            plugin_input("e-1", "embedded", "from embedded"),
            None,
        )?;
        let alice = test_db::insert_user(&mut db, "alice")?;
        upsert_personal(
            &mut db,
            track_id,
            plugin_input("u-1", "anything", "from user").input,
            alice,
            None,
        )?;

        let mut rows = rows_for_track(&db, track_id)?;
        rows.sort_by(|a, b| a.provider_id.cmp(&b.provider_id));
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].provider_id, None);
        assert_eq!(rows[0].kind, LyricsKind::Personal);
        assert_eq!(rows[1].provider_id.as_deref(), Some("embedded"));
        assert_eq!(rows[2].provider_id.as_deref(), Some("plug"));
        Ok(())
    }

    #[test]
    fn delete_for_track_removes_lyrics_and_children() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let track_id = crate::fixtures::insert_track(&mut db, "song")?;

        let mut input = plugin_input("abc", "plug", "");
        input.lines = vec![LineInput {
            ts_ms: 0,
            text: "one".to_string(),
            words: vec![WordInput {
                ts_ms: 0,
                char_start: 0,
                char_end: 3,
            }],
        }];
        upsert_from_plugin(&mut db, track_id, input, Some(10_000))?;

        assert_eq!(rows_for_track(&db, track_id)?.len(), 1);
        delete_for_track(&mut db, track_id)?;
        assert!(rows_for_track(&db, track_id)?.is_empty());
        Ok(())
    }

    #[test]
    fn track_scoped_walks_ignore_a_users_personal_lyrics() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let track_id = crate::fixtures::insert_track(&mut db, "song")?;
        let alice = test_db::insert_user(&mut db, "alice")?;
        upsert_personal(
            &mut db,
            track_id,
            plugin_input("a", "ignored", "alice").input,
            alice,
            None,
        )?;

        assert!(rows_for_track(&db, alice)?.is_empty());
        delete_for_track(&mut db, alice)?;
        assert!(find_personal(&db, track_id, alice)?.is_some());
        Ok(())
    }

    #[test]
    fn cascade_remove_entities_removes_lyrics_for_orphan_track() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let track_id = crate::fixtures::insert_track(&mut db, "song")?;

        let mut input = plugin_input("abc", "plug", "");
        input.lines = vec![LineInput {
            ts_ms: 0,
            text: "one".to_string(),
            words: vec![WordInput {
                ts_ms: 0,
                char_start: 0,
                char_end: 3,
            }],
        }];
        let lyrics_db_id = upsert_from_plugin(&mut db, track_id, input, Some(10_000))?;

        crate::metadata::cascade_remove_entities(&mut db, &[track_id])?;

        let still_present = match db.exec(QueryBuilder::select().ids(lyrics_db_id).query()) {
            Ok(result) => !result.elements.is_empty(),
            Err(_) => false,
        };
        assert!(
            !still_present,
            "lyrics node leaked after cascade_remove_entities removed its track",
        );
        Ok(())
    }

    fn local_input(language: &str, plain: &str, lines: Vec<LineInput>) -> LyricsInput {
        LyricsInput {
            language: language.to_string(),
            plain_text: plain.to_string(),
            lines,
            last_checked_at_ms: 100,
        }
    }

    /// A track playing a file of a library through one source, as `(library, track, entry,
    /// source)`.
    fn sourced_track(db: &mut DbAny, name: &str) -> anyhow::Result<(DbId, DbId, DbId, DbId)> {
        let library = test_db::insert_library(db, "Music", "/music")?;
        let track = crate::fixtures::insert_track(db, name)?;
        let entry = crate::fixtures::insert_file_entry(db, library, name)?;
        let source = crate::fixtures::insert_track_source(db, track, entry, name)?;
        Ok((library, track, entry, source))
    }

    /// The languages of the rows left out.
    fn sync_local_rows(
        db: &mut DbAny,
        source: DbId,
        origin: LocalOrigin,
        rows: Vec<LyricsInput>,
        prune_missing: bool,
    ) -> anyhow::Result<Vec<String>> {
        let rejected = db.transaction_mut(|t| {
            sync_local(t, source, origin, rows, prune_missing, Some(60_000))
        })?;
        Ok(rejected.into_iter().map(|row| row.language).collect())
    }

    fn exists(db: &DbAny, id: DbId) -> bool {
        db.exec(QueryBuilder::select().ids(id).query())
            .is_ok_and(|result| !result.elements.is_empty())
    }

    /// The ids of a row's node, lines and words.
    fn row_nodes(db: &DbAny, row: &Lyrics) -> anyhow::Result<Vec<DbId>> {
        let id = node_id(row)?;
        let mut ids = vec![id];
        ids.extend(
            db.exec(
                QueryBuilder::search()
                    .from(id)
                    .where_()
                    .node()
                    .and()
                    .distance(CountComparison::GreaterThan(0))
                    .query(),
            )?
            .ids(),
        );
        Ok(ids)
    }

    #[test]
    fn local_rows_hang_off_their_source_and_read_from_the_track() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let (_, track, _, source) = sourced_track(&mut db, "song.flac")?;

        sync_local_rows(
            &mut db,
            source,
            LocalOrigin::Embedded,
            vec![
                local_input("eng", "Words", Vec::new()),
                local_input("jpn", "", vec![line(1_000, "一"), line(2_000, "二")]),
            ],
            true,
        )?;

        let rows = local_for_source(&db, source)?;
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|row| row.kind == LyricsKind::Local
            && row.origin == Some(LocalOrigin::Embedded)
            && row.provider_id.is_none()));
        assert!(track_rows(&db, track)?.is_empty(), "no edge from the track");
        assert_eq!(get_visible_for_track(&db, track, None)?.len(), 2);
        let synced = rows.iter().find(|row| row.language == "jpn").expect("jpn");
        let (owner, _) = get_visible(&db, node_id(synced)?, None)?.expect("visible");
        assert_eq!(owner.db_id.map(DbId::from), Some(track));
        assert_eq!(
            get_detail(&db, node_id(synced)?)?
                .expect("detail")
                .lines
                .len(),
            2
        );
        Ok(())
    }

    #[test]
    fn local_sync_keeps_unchanged_rows_and_drops_removed_languages() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let (_, _, _, source) = sourced_track(&mut db, "song.flac")?;
        let embedded = |plain: &str| local_input("eng", plain, Vec::new());
        sync_local_rows(
            &mut db,
            source,
            LocalOrigin::Embedded,
            vec![embedded("Words"), local_input("fra", "Mots", Vec::new())],
            true,
        )?;
        sync_local_rows(
            &mut db,
            source,
            LocalOrigin::Sidecar,
            vec![embedded("Sidecar words")],
            true,
        )?;
        let before = local_for_source(&db, source)?;
        let eng = |rows: &[Lyrics], origin| {
            rows.iter()
                .find(|row| row.language == "eng" && row.origin == Some(origin))
                .cloned()
                .expect("eng row")
        };

        let mut again = embedded("Words");
        again.last_checked_at_ms = 900;
        sync_local_rows(&mut db, source, LocalOrigin::Embedded, vec![again], true)?;

        let after = local_for_source(&db, source)?;
        assert_eq!(
            after.len(),
            2,
            "the French row went; the sidecar row stayed"
        );
        let (old, new) = (
            eng(&before, LocalOrigin::Embedded),
            eng(&after, LocalOrigin::Embedded),
        );
        assert_eq!(new.id, old.id);
        assert_eq!(new.updated_at_ms, old.updated_at_ms, "unchanged content");
        assert_eq!(
            eng(&after, LocalOrigin::Sidecar).plain_text,
            "Sidecar words",
            "another origin's rows are left alone"
        );
        Ok(())
    }

    #[test]
    fn a_rejected_local_row_keeps_what_was_stored() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let (_, _, _, source) = sourced_track(&mut db, "song.flac")?;
        let stored = |db: &DbAny| -> anyhow::Result<Vec<(String, String)>> {
            let mut rows = local_for_source(db, source)?
                .into_iter()
                .map(|row| (row.language, row.plain_text))
                .collect::<Vec<_>>();
            rows.sort();
            Ok(rows)
        };
        let pair = |language: &str, text: &str| (language.to_string(), text.to_string());
        sync_local_rows(
            &mut db,
            source,
            LocalOrigin::Embedded,
            vec![
                local_input("eng", "Words", Vec::new()),
                local_input("fra", "Mots", Vec::new()),
            ],
            true,
        )?;
        let oversize = || local_input("eng", &"x".repeat(MAX_PLAIN_TEXT_BYTES + 1), Vec::new());

        let rejected = sync_local_rows(
            &mut db,
            source,
            LocalOrigin::Embedded,
            vec![oversize(), local_input("fra", "Mots changés", Vec::new())],
            false,
        )?;
        assert_eq!(rejected, ["eng"]);
        assert_eq!(
            stored(&db)?,
            [pair("eng", "Words"), pair("fra", "Mots changés")],
            "a rejected row keeps its language's row, and the others still change"
        );

        sync_local_rows(
            &mut db,
            source,
            LocalOrigin::Embedded,
            vec![oversize(), local_input("eng", "New words", Vec::new())],
            true,
        )?;
        assert_eq!(
            stored(&db)?,
            [pair("eng", "New words")],
            "a later valid row of a rejected language counts; French, not given, goes"
        );

        sync_local_rows(
            &mut db,
            source,
            LocalOrigin::Embedded,
            vec![oversize()],
            true,
        )?;
        assert_eq!(stored(&db)?, [pair("eng", "New words")]);
        Ok(())
    }

    #[test]
    fn rows_stored_before_local_lyrics_read_back() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let row = db
            .exec_mut(
                QueryBuilder::insert()
                    .nodes()
                    .values([[
                        ("db_element_id", "Lyrics").into(),
                        ("id", "old").into(),
                        ("language", "eng").into(),
                        ("kind", "shared").into(),
                        ("plain_text", "Words").into(),
                        ("line_count", 0_u64).into(),
                        ("synced_line_count", 0_u64).into(),
                        ("max_synced_ts_ms", 0_u64).into(),
                        ("has_word_cues", false).into(),
                        ("content_hash", "hash").into(),
                        ("last_checked_at_ms", 1_u64).into(),
                        ("updated_at_ms", 1_u64).into(),
                    ]])
                    .query(),
            )?
            .ids()[0];

        let read = get_by_id(&db, row)?.expect("row");
        assert_eq!((read.kind, read.origin), (LyricsKind::Shared, None));
        Ok(())
    }

    #[test]
    fn deleting_a_tracks_lyrics_leaves_its_local_rows() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let (_, track, _, source) = sourced_track(&mut db, "song.flac")?;
        upsert_shared(
            &mut db,
            track,
            local_input("eng", "Shared", Vec::new()),
            None,
        )?;
        sync_local_rows(
            &mut db,
            source,
            LocalOrigin::Sidecar,
            vec![local_input("und", "Local", Vec::new())],
            true,
        )?;

        assert!(delete_for_track(&mut db, track)?);
        let rows = get_visible_for_track(&db, track, None)?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].kind, LyricsKind::Local);
        assert!(
            !delete_for_track(&mut db, track)?,
            "only local rows are left"
        );
        Ok(())
    }

    #[test]
    fn a_collected_source_takes_its_local_rows_with_it() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let (_, track, _, source) = sourced_track(&mut db, "song.flac")?;
        let mut words = line(1_000, "one two");
        words.words = vec![WordInput {
            ts_ms: 1_000,
            char_start: 0,
            char_end: 3,
        }];
        sync_local_rows(
            &mut db,
            source,
            LocalOrigin::Embedded,
            vec![local_input("eng", "", vec![words, line(2_000, "three")])],
            true,
        )?;
        let nodes = row_nodes(&db, &local_for_source(&db, source)?[0])?;
        assert_eq!(nodes.len(), 4, "the row, two lines and a word");

        db.transaction_mut(|t| -> anyhow::Result<()> {
            crate::graph::remove_edges_between(t, track, source)?;
            crate::orphans::collect(
                t,
                crate::orphans::Candidates {
                    tracks: vec![track],
                    track_sources: vec![source],
                    ..Default::default()
                },
            )
        })?;

        assert!(!exists(&db, source));
        assert!(nodes.iter().all(|&id| !exists(&db, id)), "nothing orphaned");
        crate::orphans::testing::assert_collected(&db)
    }

    #[test]
    fn deleting_a_library_takes_the_local_rows_of_its_sources() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let (library, _, _, source) = sourced_track(&mut db, "song.flac")?;
        sync_local_rows(
            &mut db,
            source,
            LocalOrigin::Sidecar,
            vec![local_input("und", "", vec![line(1_000, "one")])],
            true,
        )?;
        let nodes = row_nodes(&db, &local_for_source(&db, source)?[0])?;
        let library = crate::libraries::get_by_id(&db, library)?.expect("library");

        db.transaction_mut(|t| crate::libraries::delete(t, &library))?;

        assert!(nodes.iter().all(|&id| !exists(&db, id)), "nothing orphaned");
        crate::orphans::testing::assert_collected(&db)
    }

    #[test]
    fn a_purged_missing_entry_takes_the_local_rows_of_its_sources() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let (library, _, entry, source) = sourced_track(&mut db, "song.flac")?;
        sync_local_rows(
            &mut db,
            source,
            LocalOrigin::Embedded,
            vec![local_input("und", "Words", Vec::new())],
            true,
        )?;
        let nodes = row_nodes(&db, &local_for_source(&db, source)?[0])?;
        crate::entries::set_missing(&mut db, &[entry], 1)?;
        let library = crate::libraries::get_by_id(&db, library)?.expect("library");

        assert_eq!(
            crate::entries::remove_missing(&mut db, &library, &[entry])?,
            1
        );

        assert!(nodes.iter().all(|&id| !exists(&db, id)), "nothing orphaned");
        crate::orphans::testing::assert_collected(&db)
    }

    #[test]
    fn delete_by_db_id_removes_only_target() -> anyhow::Result<()> {
        let mut db = test_db::new_test_db()?;
        let track_id = crate::fixtures::insert_track(&mut db, "song")?;

        let first_id =
            upsert_from_plugin(&mut db, track_id, plugin_input("a", "plug", "first"), None)?;
        let _second_id = upsert_from_plugin(
            &mut db,
            track_id,
            plugin_input("b", "embedded", "second"),
            None,
        )?;

        delete_by_db_id(&mut db, first_id)?;

        let rows = rows_for_track(&db, track_id)?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].provider_id.as_deref(), Some("embedded"));
        Ok(())
    }
}
