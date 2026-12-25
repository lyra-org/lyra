// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use crate::{
    ExecOutside,
    OutsideCatalogMut,
};

use std::{
    collections::{
        HashMap,
        HashSet,
    },
    fmt,
    time::{
        SystemTime,
        UNIX_EPOCH,
    },
};

use crate::nanoid;
use agdb::{
    CountComparison,
    DbElement,
    DbError,
    DbId,
    DbKeyValue,
    DbTypeMarker,
    DbValue,
    QueryBuilder,
};

use crate::{
    DbAccess,
    NodeId,
    genres,
    graph,
    playlists,
    releases,
    tracks,
    users,
};

pub(crate) const ALGORITHM_VERSION: u32 = 1;

const PROFILE_PREFIX: &str = "cover_profile";
const CANDIDATE_PREFIX: &str = "cover_candidate";
const WINNER_PREFIX: &str = "cover_winner";
const ROLE_KEY: &str = "role";
const WINNER_KIND_KEY: &str = "winner_kind";
const LISTEN_COUNT_KEY: &str = "listen_count";
const USER_LISTEN_COUNT_KEY: &str = "user_listen_count";
const INSTANCE_LISTEN_COUNT_KEY: &str = "instance_listen_count";
const LAST_LISTENED_AT_MS_KEY: &str = "last_listened_at_ms";
const RANDOM_SCORE_KEY: &str = "random_score";
const HAS_COVER_KEY: &str = "has_cover";
const UPDATED_AT_MS_KEY: &str = "updated_at_ms";

#[derive(DbElement, Clone, Debug)]
pub struct DisplayCoverProfile {
    pub(crate) db_id: Option<NodeId>,
    pub(crate) id: String,
    pub(crate) identity: String,
    pub(crate) target_kind: DisplayCoverTargetKind,
    pub(crate) scope: DisplayCoverScope,
    pub(crate) algorithm_version: u32,
    pub user_total_listens: u64,
    pub instance_total_listens: u64,
    pub active_listener_count: u64,
    pub(crate) dirty: Option<bool>,
    pub(crate) updated_at_ms: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, DbTypeMarker)]
pub enum DisplayCoverTargetKind {
    Genre,
    Playlist,
}

impl DisplayCoverTargetKind {
    pub(crate) const fn as_db_str(self) -> &'static str {
        match self {
            Self::Genre => "genre",
            Self::Playlist => "playlist",
        }
    }

    fn from_db_str(value: &str) -> Result<Self, DbError> {
        match value {
            "genre" => Ok(Self::Genre),
            "playlist" => Ok(Self::Playlist),
            _ => Err(DbError::serialization(
                agdb::DbErrorType::TypeError,
                format!("invalid DisplayCoverTargetKind value '{value}'"),
            )),
        }
    }
}

impl fmt::Display for DisplayCoverTargetKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_db_str())
    }
}

impl From<DisplayCoverTargetKind> for DbValue {
    fn from(value: DisplayCoverTargetKind) -> Self {
        Self::from(value.as_db_str())
    }
}

impl From<&DisplayCoverTargetKind> for DbValue {
    fn from(value: &DisplayCoverTargetKind) -> Self {
        (*value).into()
    }
}

impl TryFrom<DbValue> for DisplayCoverTargetKind {
    type Error = DbError;

    fn try_from(value: DbValue) -> Result<Self, Self::Error> {
        Self::from_db_str(value.string()?)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, DbTypeMarker)]
pub enum DisplayCoverScope {
    User,
    Instance,
}

impl DisplayCoverScope {
    pub(crate) const fn as_db_str(self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Instance => "instance",
        }
    }

    fn from_db_str(value: &str) -> Result<Self, DbError> {
        match value {
            "user" => Ok(Self::User),
            "instance" => Ok(Self::Instance),
            _ => Err(DbError::serialization(
                agdb::DbErrorType::TypeError,
                format!("invalid DisplayCoverScope value '{value}'"),
            )),
        }
    }
}

impl fmt::Display for DisplayCoverScope {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_db_str())
    }
}

impl From<DisplayCoverScope> for DbValue {
    fn from(value: DisplayCoverScope) -> Self {
        Self::from(value.as_db_str())
    }
}

impl From<&DisplayCoverScope> for DbValue {
    fn from(value: &DisplayCoverScope) -> Self {
        (*value).into()
    }
}

impl TryFrom<DbValue> for DisplayCoverScope {
    type Error = DbError;

    fn try_from(value: DbValue) -> Result<Self, Self::Error> {
        Self::from_db_str(value.string()?)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DisplayCoverWinnerKind {
    Personal,
    Instance,
    Random,
}

impl DisplayCoverWinnerKind {
    pub(crate) const fn as_db_str(self) -> &'static str {
        match self {
            Self::Personal => "personal",
            Self::Instance => "instance",
            Self::Random => "random",
        }
    }
}

#[derive(Clone, Debug)]
pub struct DisplayCoverWinner {
    pub release_db_id: DbId,
    pub listen_count: u64,
    pub(crate) random_score: u64,
}

#[derive(Clone, Debug)]
struct DisplayCoverCandidate {
    edge_id: DbId,
    user_listen_count: u64,
    instance_listen_count: u64,
    last_listened_at_ms: Option<u64>,
    random_score: u64,
}

#[derive(Clone, Copy, Debug)]
enum CandidateIncrementScope {
    User,
    Instance,
}

struct CandidateUpdate<'a> {
    profile_db_id: DbId,
    profile_public_id: &'a str,
    release_db_id: DbId,
    release_public_id: &'a str,
    random_score: u64,
    now_ms: u64,
    increment: Option<(CandidateIncrementScope, u64)>,
}

struct WinnerUpdate<'a> {
    profile_db_id: DbId,
    profile_public_id: &'a str,
    release_db_id: DbId,
    winner_kind: DisplayCoverWinnerKind,
    listen_count: u64,
    random_score: u64,
    now_ms: u64,
}

pub(crate) struct DisplayCoverTarget<'a> {
    pub(crate) kind: DisplayCoverTargetKind,
    pub(crate) db_id: DbId,
    pub(crate) public_id: &'a str,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock drift")
        .as_millis() as u64
}

pub(crate) fn profile_identity(
    scope: DisplayCoverScope,
    target_kind: DisplayCoverTargetKind,
    user_public_id: Option<&str>,
    target_public_id: &str,
) -> String {
    match scope {
        DisplayCoverScope::User => format!(
            "{PROFILE_PREFIX}:{}:{}:{}:{}",
            scope.as_db_str(),
            target_kind.as_db_str(),
            user_public_id.expect("user profile identity requires user id"),
            target_public_id
        ),
        DisplayCoverScope::Instance => format!(
            "{PROFILE_PREFIX}:{}:{}:{}",
            scope.as_db_str(),
            target_kind.as_db_str(),
            target_public_id
        ),
    }
}

fn candidate_identity(profile_public_id: &str, release_public_id: &str) -> String {
    format!("{CANDIDATE_PREFIX}:{profile_public_id}:{release_public_id}")
}

fn winner_identity(profile_public_id: &str, winner_kind: DisplayCoverWinnerKind) -> String {
    format!(
        "{WINNER_PREFIX}:{}:{}",
        profile_public_id,
        winner_kind.as_db_str()
    )
}

pub fn deterministic_random_score(
    target_kind: DisplayCoverTargetKind,
    target_public_id: &str,
    release_public_id: &str,
) -> u64 {
    let input = format!(
        "{}:{target_public_id}:{release_public_id}:{ALGORITHM_VERSION}",
        target_kind.as_db_str()
    );
    let hash = blake3::hash(input.as_bytes());
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&hash.as_bytes()[..8]);
    u64::from_le_bytes(bytes)
}

fn value<'a>(element: &'a DbElement, key: &str) -> Option<&'a DbValue> {
    element.values.iter().find_map(|kv| {
        if matches!(&kv.key, DbValue::String(found) if found == key) {
            Some(&kv.value)
        } else {
            None
        }
    })
}

fn u64_value(element: &DbElement, key: &str) -> Option<u64> {
    match value(element, key)? {
        DbValue::U64(value) => Some(*value),
        DbValue::I64(value) => u64::try_from(*value).ok(),
        _ => None,
    }
}

fn find_edge_by_identity(db: &impl DbAccess, identity: &str) -> anyhow::Result<Option<DbElement>> {
    Ok(db
        .exec(
            QueryBuilder::select()
                .search()
                .index("identity")
                .value(identity)
                .limit(1)
                .where_()
                .edge()
                .query(),
        )?
        .elements
        .into_iter()
        .next())
}

pub(crate) fn find_profile_by_identity(
    db: &impl DbAccess,
    identity: &str,
) -> anyhow::Result<Option<(DbId, DisplayCoverProfile)>> {
    let profile: Option<DisplayCoverProfile> =
        graph::fetch_typed_by_index(db, "identity", identity, "DisplayCoverProfile")?;
    Ok(profile.and_then(|profile| Some((profile.db_id.clone()?.into(), profile))))
}

pub fn get_profile(
    db: &impl DbAccess,
    scope: DisplayCoverScope,
    target_kind: DisplayCoverTargetKind,
    user_public_id: Option<&str>,
    target_public_id: &str,
) -> anyhow::Result<Option<(DbId, DisplayCoverProfile)>> {
    let identity = profile_identity(scope, target_kind, user_public_id, target_public_id);
    find_profile_by_identity(db, &identity)
}

fn save_profile(
    db: &mut impl OutsideCatalogMut,
    profile_db_id: DbId,
    profile: &DisplayCoverProfile,
) -> anyhow::Result<()> {
    let mut profile = profile.clone();
    profile.db_id = Some(profile_db_id.into());
    db.exec_outside(QueryBuilder::insert().element(&profile).query())?;
    Ok(())
}

pub(crate) fn ensure_profile(
    db: &mut impl OutsideCatalogMut,
    scope: DisplayCoverScope,
    target: &DisplayCoverTarget<'_>,
    user_public_id: Option<&str>,
    now_ms: u64,
) -> anyhow::Result<(DbId, DisplayCoverProfile)> {
    let identity = profile_identity(scope, target.kind, user_public_id, target.public_id);
    if let Some((profile_db_id, mut profile)) = find_profile_by_identity(db, &identity)? {
        if profile.algorithm_version != ALGORITHM_VERSION {
            profile.algorithm_version = ALGORITHM_VERSION;
            profile.dirty = Some(true);
            profile.updated_at_ms = now_ms;
            save_profile(db, profile_db_id, &profile)?;
        }
        return Ok((profile_db_id, profile));
    }

    let profile = DisplayCoverProfile {
        db_id: None,
        id: nanoid(),
        identity,
        target_kind: target.kind,
        scope,
        algorithm_version: ALGORITHM_VERSION,
        user_total_listens: 0,
        instance_total_listens: 0,
        active_listener_count: 0,
        dirty: Some(false),
        updated_at_ms: now_ms,
    };
    let profile_db_id = db
        .exec_outside(QueryBuilder::insert().element(&profile).query())?
        .ids()
        .first()
        .copied()
        .ok_or_else(|| anyhow::anyhow!("display cover profile insert returned no id"))?;
    db.exec_outside(
        QueryBuilder::insert()
            .edges()
            .from(target.db_id)
            .to(profile_db_id)
            .query(),
    )?;

    Ok((profile_db_id, profile))
}

fn update_profile_listens(
    db: &mut impl OutsideCatalogMut,
    profile_db_id: DbId,
    mut profile: DisplayCoverProfile,
    active_listener_delta: u64,
    now_ms: u64,
) -> anyhow::Result<DisplayCoverProfile> {
    match profile.scope {
        DisplayCoverScope::User => {
            profile.user_total_listens = profile.user_total_listens.saturating_add(1);
        }
        DisplayCoverScope::Instance => {
            profile.instance_total_listens = profile.instance_total_listens.saturating_add(1);
            profile.active_listener_count = profile
                .active_listener_count
                .saturating_add(active_listener_delta);
        }
    }
    profile.dirty = Some(false);
    profile.updated_at_ms = now_ms;
    save_profile(db, profile_db_id, &profile)?;
    Ok(profile)
}

fn candidate_from_edge(edge: &DbElement) -> DisplayCoverCandidate {
    DisplayCoverCandidate {
        edge_id: edge.id,
        user_listen_count: u64_value(edge, USER_LISTEN_COUNT_KEY).unwrap_or(0),
        instance_listen_count: u64_value(edge, INSTANCE_LISTEN_COUNT_KEY).unwrap_or(0),
        last_listened_at_ms: u64_value(edge, LAST_LISTENED_AT_MS_KEY),
        random_score: u64_value(edge, RANDOM_SCORE_KEY).unwrap_or(u64::MAX),
    }
}

fn get_candidate(
    db: &impl DbAccess,
    profile_public_id: &str,
    release_public_id: &str,
) -> anyhow::Result<Option<DisplayCoverCandidate>> {
    Ok(find_edge_by_identity(
        db,
        &candidate_identity(profile_public_id, release_public_id),
    )?
    .as_ref()
    .map(candidate_from_edge))
}

fn candidate_values(
    identity: &str,
    candidate: &DisplayCoverCandidate,
    now_ms: u64,
) -> Vec<DbKeyValue> {
    let mut values = vec![
        DbKeyValue {
            key: DbValue::from("identity"),
            value: DbValue::from(identity),
        },
        DbKeyValue {
            key: DbValue::from(ROLE_KEY),
            value: DbValue::from("candidate"),
        },
        DbKeyValue {
            key: DbValue::from(USER_LISTEN_COUNT_KEY),
            value: DbValue::from(candidate.user_listen_count),
        },
        DbKeyValue {
            key: DbValue::from(INSTANCE_LISTEN_COUNT_KEY),
            value: DbValue::from(candidate.instance_listen_count),
        },
        DbKeyValue {
            key: DbValue::from(RANDOM_SCORE_KEY),
            value: DbValue::from(candidate.random_score),
        },
        DbKeyValue {
            key: DbValue::from(HAS_COVER_KEY),
            value: DbValue::from(1_u64),
        },
        DbKeyValue {
            key: DbValue::from(UPDATED_AT_MS_KEY),
            value: DbValue::from(now_ms),
        },
    ];
    if let Some(last_listened_at_ms) = candidate.last_listened_at_ms {
        values.push(DbKeyValue {
            key: DbValue::from(LAST_LISTENED_AT_MS_KEY),
            value: DbValue::from(last_listened_at_ms),
        });
    }
    values
}

fn upsert_candidate(
    db: &mut impl OutsideCatalogMut,
    update: CandidateUpdate<'_>,
) -> anyhow::Result<DisplayCoverCandidate> {
    let identity = candidate_identity(update.profile_public_id, update.release_public_id);
    let mut candidate = get_candidate(db, update.profile_public_id, update.release_public_id)?
        .unwrap_or(DisplayCoverCandidate {
            edge_id: DbId(0),
            user_listen_count: 0,
            instance_listen_count: 0,
            last_listened_at_ms: None,
            random_score: update.random_score,
        });
    candidate.random_score = candidate.random_score.min(update.random_score);
    if let Some((scope, listened_at_ms)) = update.increment {
        match scope {
            CandidateIncrementScope::User => {
                candidate.user_listen_count = candidate.user_listen_count.saturating_add(1);
            }
            CandidateIncrementScope::Instance => {
                candidate.instance_listen_count = candidate.instance_listen_count.saturating_add(1);
            }
        }
        candidate.last_listened_at_ms = Some(
            candidate
                .last_listened_at_ms
                .unwrap_or(0)
                .max(listened_at_ms),
        );
    }

    if candidate.edge_id.0 == 0 {
        candidate.edge_id = db
            .exec_outside(
                QueryBuilder::insert()
                    .edges()
                    .from(update.profile_db_id)
                    .to(update.release_db_id)
                    .query(),
            )?
            .ids()
            .first()
            .copied()
            .ok_or_else(|| anyhow::anyhow!("display cover candidate edge missing id"))?;
    }
    db.exec_outside(
        QueryBuilder::insert()
            .values_uniform(candidate_values(&identity, &candidate, update.now_ms))
            .ids(candidate.edge_id)
            .query(),
    )?;
    Ok(candidate)
}

fn winner_from_edge(edge: &DbElement) -> DisplayCoverWinner {
    DisplayCoverWinner {
        release_db_id: edge.to,
        listen_count: u64_value(edge, LISTEN_COUNT_KEY).unwrap_or(0),
        random_score: u64_value(edge, RANDOM_SCORE_KEY).unwrap_or(u64::MAX),
    }
}

pub fn get_winner(
    db: &impl DbAccess,
    profile: &DisplayCoverProfile,
    winner_kind: DisplayCoverWinnerKind,
) -> anyhow::Result<Option<DisplayCoverWinner>> {
    Ok(
        find_edge_by_identity(db, &winner_identity(&profile.id, winner_kind))?
            .as_ref()
            .map(winner_from_edge),
    )
}

/// The releases a profile holds as candidates, by ascending random score, so the
/// first is the one its random winner points at while it stays current.
pub fn candidates_by_random_score(
    db: &impl DbAccess,
    profile_db_id: DbId,
) -> anyhow::Result<Vec<DbId>> {
    let edges = db
        .exec(
            QueryBuilder::select()
                .search()
                .from(profile_db_id)
                .where_()
                .edge()
                .and()
                .distance(CountComparison::Equal(1))
                .and()
                .key(ROLE_KEY)
                .value("candidate")
                .query(),
        )?
        .elements;
    let mut candidates = edges
        .iter()
        .map(|edge| {
            (
                u64_value(edge, RANDOM_SCORE_KEY).unwrap_or(u64::MAX),
                edge.to,
            )
        })
        .collect::<Vec<_>>();
    candidates.sort_by_key(|(random_score, release_db_id)| (*random_score, release_db_id.0));
    Ok(candidates
        .into_iter()
        .map(|(_, release_db_id)| release_db_id)
        .collect())
}

fn winner_values(
    identity: &str,
    winner_kind: DisplayCoverWinnerKind,
    listen_count: u64,
    random_score: u64,
    now_ms: u64,
) -> Vec<DbKeyValue> {
    vec![
        DbKeyValue {
            key: DbValue::from("identity"),
            value: DbValue::from(identity),
        },
        DbKeyValue {
            key: DbValue::from(ROLE_KEY),
            value: DbValue::from("winner"),
        },
        DbKeyValue {
            key: DbValue::from(WINNER_KIND_KEY),
            value: DbValue::from(winner_kind.as_db_str()),
        },
        DbKeyValue {
            key: DbValue::from(LISTEN_COUNT_KEY),
            value: DbValue::from(listen_count),
        },
        DbKeyValue {
            key: DbValue::from(RANDOM_SCORE_KEY),
            value: DbValue::from(random_score),
        },
        DbKeyValue {
            key: DbValue::from(UPDATED_AT_MS_KEY),
            value: DbValue::from(now_ms),
        },
    ]
}

fn remove_winner(db: &mut impl OutsideCatalogMut, identity: &str) -> anyhow::Result<()> {
    if let Some(existing) = find_edge_by_identity(db, identity)? {
        db.exec_outside(QueryBuilder::remove().ids(existing.id).query())?;
    }
    Ok(())
}

fn replace_winner(
    db: &mut impl OutsideCatalogMut,
    update: &WinnerUpdate<'_>,
) -> anyhow::Result<()> {
    let identity = winner_identity(update.profile_public_id, update.winner_kind);
    remove_winner(db, &identity)?;
    let edge_id = db
        .exec_outside(
            QueryBuilder::insert()
                .edges()
                .from(update.profile_db_id)
                .to(update.release_db_id)
                .query(),
        )?
        .ids()
        .first()
        .copied()
        .ok_or_else(|| anyhow::anyhow!("display cover winner edge missing id"))?;
    db.exec_outside(
        QueryBuilder::insert()
            .values_uniform(winner_values(
                &identity,
                update.winner_kind,
                update.listen_count,
                update.random_score,
                update.now_ms,
            ))
            .ids(edge_id)
            .query(),
    )?;
    Ok(())
}

fn set_winner_if_better(
    db: &mut impl OutsideCatalogMut,
    profile: &DisplayCoverProfile,
    update: WinnerUpdate<'_>,
) -> anyhow::Result<()> {
    let current = get_winner(db, profile, update.winner_kind)?;
    let replace = match (update.winner_kind, current.as_ref()) {
        (_, None) => true,
        (DisplayCoverWinnerKind::Random, Some(current)) => {
            update.random_score < current.random_score
        }
        (_, Some(current)) => update.listen_count > current.listen_count,
    };
    if replace {
        replace_winner(db, &update)?;
    }
    Ok(())
}

fn candidate_update<'a>(
    profile_db_id: DbId,
    profile_public_id: &'a str,
    release_db_id: DbId,
    release_public_id: &'a str,
    random_score: u64,
    now_ms: u64,
    increment: Option<(CandidateIncrementScope, u64)>,
) -> CandidateUpdate<'a> {
    CandidateUpdate {
        profile_db_id,
        profile_public_id,
        release_db_id,
        release_public_id,
        random_score,
        now_ms,
        increment,
    }
}

fn winner_update<'a>(
    profile_db_id: DbId,
    profile_public_id: &'a str,
    release_db_id: DbId,
    winner_kind: DisplayCoverWinnerKind,
    listen_count: u64,
    random_score: u64,
    now_ms: u64,
) -> WinnerUpdate<'a> {
    WinnerUpdate {
        profile_db_id,
        profile_public_id,
        release_db_id,
        winner_kind,
        listen_count,
        random_score,
        now_ms,
    }
}

fn release_target(
    db: &impl DbAccess,
    release_db_id: DbId,
) -> anyhow::Result<Option<(String, releases::Release)>> {
    let Some(release) = releases::get_by_id(db, release_db_id)? else {
        return Ok(None);
    };
    Ok(Some((release.id.clone(), release)))
}

fn genre_target(
    db: &impl DbAccess,
    genre_db_id: DbId,
) -> anyhow::Result<Option<(String, genres::Genre)>> {
    let Some(genre) = genres::get_by_id(db, genre_db_id)? else {
        return Ok(None);
    };
    Ok(Some((genre.id.clone(), genre)))
}

pub(crate) fn ensure_genre_release_random_candidate(
    db: &mut impl OutsideCatalogMut,
    genre_db_id: DbId,
    release_db_id: DbId,
    now_ms: u64,
) -> anyhow::Result<()> {
    if super::get(db, release_db_id)?.is_none() {
        return Ok(());
    }
    let Some((genre_public_id, _)) = genre_target(db, genre_db_id)? else {
        return Ok(());
    };
    let Some((release_public_id, _)) = release_target(db, release_db_id)? else {
        return Ok(());
    };
    let target = DisplayCoverTarget {
        kind: DisplayCoverTargetKind::Genre,
        db_id: genre_db_id,
        public_id: &genre_public_id,
    };
    let (profile_db_id, profile) =
        ensure_profile(db, DisplayCoverScope::Instance, &target, None, now_ms)?;
    let random_score = deterministic_random_score(
        DisplayCoverTargetKind::Genre,
        &genre_public_id,
        &release_public_id,
    );
    upsert_candidate(
        db,
        candidate_update(
            profile_db_id,
            &profile.id,
            release_db_id,
            &release_public_id,
            random_score,
            now_ms,
            None,
        ),
    )?;
    set_winner_if_better(
        db,
        &profile,
        winner_update(
            profile_db_id,
            &profile.id,
            release_db_id,
            DisplayCoverWinnerKind::Random,
            0,
            random_score,
            now_ms,
        ),
    )?;
    Ok(())
}

pub fn sync_release_random_candidates(
    db: &mut impl OutsideCatalogMut,
    release_db_id: DbId,
) -> anyhow::Result<()> {
    if releases::get_by_id(db, release_db_id)?.is_none() || super::get(db, release_db_id)?.is_none()
    {
        return Ok(());
    }
    let now_ms = now_ms();
    for genre in genres::get_for_release(db, release_db_id)? {
        let Some(genre_db_id) = genre.db_id.map(DbId::from) else {
            continue;
        };
        ensure_genre_release_random_candidate(db, genre_db_id, release_db_id, now_ms)?;
    }
    Ok(())
}

/// Releases reachable from a playlist's entries that currently have a cover,
/// paired with their deterministic score and ordered by it, so the first
/// entry is the display winner and the rest stand in for it, in order, for
/// viewers who cannot see it.
pub fn playlist_cover_sources(
    db: &impl DbAccess,
    playlist_db_id: DbId,
) -> anyhow::Result<Vec<(u64, DbId)>> {
    let Some(playlist) = playlists::get_by_id(db, playlist_db_id)? else {
        return Ok(Vec::new());
    };
    let track_db_ids = playlists::get_tracks(db, playlist_db_id)?
        .into_iter()
        .map(|entry| entry.track_db_id)
        .collect::<Vec<_>>();
    covered_releases(db, &playlist.id, &track_db_ids)
}

/// The releases holding any of the tracks that currently have a cover, scored for the playlist
/// and ordered as [`playlist_cover_sources`] orders them.
fn covered_releases(
    db: &impl DbAccess,
    playlist_public_id: &str,
    track_db_ids: &[DbId],
) -> anyhow::Result<Vec<(u64, DbId)>> {
    let mut sources = Vec::new();
    let mut seen = HashSet::new();
    for release in releases::get_by_tracks(db, track_db_ids)?
        .into_values()
        .flatten()
    {
        let Some(release_db_id) = release.db_id.clone().map(DbId::from) else {
            continue;
        };
        if !seen.insert(release_db_id) || super::get(db, release_db_id)?.is_none() {
            continue;
        }
        let random_score = deterministic_random_score(
            DisplayCoverTargetKind::Playlist,
            playlist_public_id,
            &release.id,
        );
        sources.push((random_score, release.id, release_db_id));
    }
    sources.sort_by(|left, right| left.0.cmp(&right.0).then_with(|| left.1.cmp(&right.1)));
    Ok(sources
        .into_iter()
        .map(|(random_score, _, release_db_id)| (random_score, release_db_id))
        .collect())
}

/// Recompute a playlist's display cover from its current membership.
///
/// Playlist membership is authoritative and fully known at call time, so the
/// winner is replaced outright rather than accumulated through candidate edges
/// the way listen-driven genre winners are.
pub fn sync_playlist_cover(
    db: &mut impl OutsideCatalogMut,
    playlist_db_id: DbId,
) -> anyhow::Result<()> {
    #[cfg(any(test, feature = "testing"))]
    PLAYLIST_COVER_SYNC_COUNT.with(|count| count.set(count.get().saturating_add(1)));

    let Some(playlist) = playlists::get_by_id(db, playlist_db_id)? else {
        return Ok(());
    };
    let now_ms = now_ms();
    let target = DisplayCoverTarget {
        kind: DisplayCoverTargetKind::Playlist,
        db_id: playlist_db_id,
        public_id: &playlist.id,
    };
    let (profile_db_id, mut profile) =
        ensure_profile(db, DisplayCoverScope::Instance, &target, None, now_ms)?;

    let winner = playlist_cover_sources(db, playlist_db_id)?
        .into_iter()
        .next();

    match winner {
        Some((random_score, release_db_id)) => replace_winner(
            db,
            &winner_update(
                profile_db_id,
                &profile.id,
                release_db_id,
                DisplayCoverWinnerKind::Random,
                0,
                random_score,
                now_ms,
            ),
        ),
        None => remove_winner(
            db,
            &winner_identity(&profile.id, DisplayCoverWinnerKind::Random),
        ),
    }?;
    mark_profile_current(db, profile_db_id, &mut profile, now_ms)
}

fn mark_profile_current(
    db: &mut impl OutsideCatalogMut,
    profile_db_id: DbId,
    profile: &mut DisplayCoverProfile,
    now_ms: u64,
) -> anyhow::Result<()> {
    if profile_is_clean(profile) {
        return Ok(());
    }
    profile.algorithm_version = ALGORITHM_VERSION;
    profile.dirty = Some(false);
    profile.updated_at_ms = now_ms;
    save_profile(db, profile_db_id, profile)
}

/// Remove a playlist's display-cover profile before deleting the playlist node.
/// The playlist's public id is required to locate the separately rooted profile.
pub(crate) fn remove_playlist_cover_profile(
    db: &mut impl OutsideCatalogMut,
    playlist_db_id: DbId,
) -> anyhow::Result<()> {
    let Some(playlist) = playlists::get_by_id(db, playlist_db_id)? else {
        return Ok(());
    };
    let identity = profile_identity(
        DisplayCoverScope::Instance,
        DisplayCoverTargetKind::Playlist,
        None,
        &playlist.id,
    );
    let Some((profile_db_id, _)) = find_profile_by_identity(db, &identity)? else {
        return Ok(());
    };
    db.exec_outside(QueryBuilder::remove().ids(profile_db_id).query())?;
    Ok(())
}

/// Remove every display-cover profile of a genre before deleting the genre node.
pub(crate) fn remove_genre_cover_profiles(
    db: &mut impl OutsideCatalogMut,
    genre_db_id: DbId,
) -> anyhow::Result<()> {
    let profiles = graph::neighbor_ids(db, genre_db_id, "DisplayCoverProfile")?;
    if !profiles.is_empty() {
        db.exec_outside(QueryBuilder::remove().ids(profiles).query())?;
    }
    Ok(())
}

/// Offer a single release to a playlist's display cover.
///
/// The winner is the minimum deterministic score over the playlist's covered
/// releases, so a newly covered release only has to beat a current incumbent.
/// Dirty profiles delegate to [`sync_playlist_cover`] before they can be marked
/// current.
pub(crate) fn offer_playlist_cover_candidate(
    db: &mut impl OutsideCatalogMut,
    playlist_db_id: DbId,
    release_db_id: DbId,
) -> anyhow::Result<()> {
    let Some(playlist) = playlists::get_by_id(db, playlist_db_id)? else {
        return Ok(());
    };
    let Some(release) = releases::get_by_id(db, release_db_id)? else {
        return Ok(());
    };
    if super::get(db, release_db_id)?.is_none() {
        return Ok(());
    }

    let now_ms = now_ms();
    let target = DisplayCoverTarget {
        kind: DisplayCoverTargetKind::Playlist,
        db_id: playlist_db_id,
        public_id: &playlist.id,
    };
    let (profile_db_id, profile) =
        ensure_profile(db, DisplayCoverScope::Instance, &target, None, now_ms)?;
    if !profile_is_clean(&profile) {
        return sync_playlist_cover(db, playlist_db_id);
    }
    let random_score =
        deterministic_random_score(DisplayCoverTargetKind::Playlist, &playlist.id, &release.id);
    set_winner_if_better(
        db,
        &profile,
        winner_update(
            profile_db_id,
            &profile.id,
            release_db_id,
            DisplayCoverWinnerKind::Random,
            0,
            random_score,
            now_ms,
        ),
    )?;
    Ok(())
}

/// Tracks joined a playlist: offer the best of their releases as its cover, without rescanning the
/// entries it already held.
pub fn offer_tracks_to_playlist_cover(
    db: &mut impl OutsideCatalogMut,
    playlist_db_id: DbId,
    track_db_ids: &[DbId],
) -> anyhow::Result<()> {
    let Some(playlist) = playlists::get_by_id(db, playlist_db_id)? else {
        return Ok(());
    };
    match covered_releases(db, &playlist.id, track_db_ids)?.first() {
        Some(&(_, release_db_id)) => {
            offer_playlist_cover_candidate(db, playlist_db_id, release_db_id)
        }
        None => Ok(()),
    }
}

/// Entries of these tracks left a playlist: recompute its cover if it may have come from one of
/// them. The winner has the lowest score of all, so it stands while its own tracks do.
pub fn withdraw_tracks_from_playlist_cover(
    db: &mut impl OutsideCatalogMut,
    playlist_db_id: DbId,
    track_db_ids: &[DbId],
) -> anyhow::Result<()> {
    let Some(playlist) = playlists::get_by_id(db, playlist_db_id)? else {
        return Ok(());
    };
    let profile = get_profile(
        db,
        DisplayCoverScope::Instance,
        DisplayCoverTargetKind::Playlist,
        None,
        &playlist.id,
    )?;
    if let Some((_, profile)) = profile
        && profile_is_clean(&profile)
    {
        let Some(winner) = get_winner(db, &profile, DisplayCoverWinnerKind::Random)? else {
            return Ok(());
        };
        let won_through_removed = releases::get_by_tracks(db, track_db_ids)?
            .into_values()
            .flatten()
            .any(|release| release.db_id.map(DbId::from) == Some(winner.release_db_id));
        if !won_through_removed {
            return Ok(());
        }
    }
    sync_playlist_cover(db, playlist_db_id)
}

/// Playlists holding at least one track of `release_db_id`.
fn playlists_for_release(db: &impl DbAccess, release_db_id: DbId) -> anyhow::Result<Vec<DbId>> {
    let mut playlist_db_ids = Vec::new();
    let mut seen = HashSet::new();
    for track in tracks::get_direct(db, release_db_id)? {
        let Some(track_db_id) = track.db_id.clone().map(DbId::from) else {
            continue;
        };
        for playlist_db_id in playlists::get_by_track(db, track_db_id)? {
            if seen.insert(playlist_db_id) {
                playlist_db_ids.push(playlist_db_id);
            }
        }
    }
    Ok(playlist_db_ids)
}

/// A release gained a cover: offer it to every playlist holding one of its
/// tracks without rescanning each playlist's entries.
pub fn offer_release_to_playlist_covers(
    db: &mut impl OutsideCatalogMut,
    release_db_id: DbId,
) -> anyhow::Result<()> {
    for playlist_db_id in playlists_for_release(db, release_db_id)? {
        offer_playlist_cover_candidate(db, playlist_db_id, release_db_id)?;
    }
    Ok(())
}

/// A release lost its cover, so playlists holding its current tracks need a
/// full recompute in case it was their winner.
pub(crate) fn resync_playlist_covers_for_release(
    db: &mut impl OutsideCatalogMut,
    release_db_id: DbId,
) -> anyhow::Result<()> {
    for playlist_db_id in playlists_for_release(db, release_db_id)? {
        sync_playlist_cover(db, playlist_db_id)?;
    }
    Ok(())
}

/// Counts the user's listen of the track towards the display covers of its releases' genres. The
/// caller records it in the transaction that stores the listen, for a `track_db_id` it loaded.
pub fn record_genre_listen(
    db: &mut impl OutsideCatalogMut,
    track_db_id: DbId,
    user_db_id: DbId,
    listened_at_ms: u64,
) -> anyhow::Result<()> {
    let mut held = Vec::new();
    for release in releases::holding_track(db, track_db_id)? {
        let Some(release_db_id) = release.db_id.clone().map(DbId::from) else {
            continue;
        };
        let genres = genres::get_for_release(db, release_db_id)?;
        if !genres.is_empty() {
            held.push((release_db_id, release.id, genres));
        }
    }
    if held.is_empty() {
        return Ok(());
    }
    let Some(user) = users::get_by_id(db, user_db_id)? else {
        return Ok(());
    };
    let mut seen_release_genres = HashSet::new();
    let mut incremented_genres = HashSet::new();
    for (release_db_id, release_public_id, genres) in held {
        let has_cover = super::get(db, release_db_id)?.is_some();
        for genre in genres {
            let Some(genre_db_id) = genre.db_id.clone().map(DbId::from) else {
                continue;
            };
            if !seen_release_genres.insert((release_db_id, genre_db_id)) {
                continue;
            }
            let target = DisplayCoverTarget {
                kind: DisplayCoverTargetKind::Genre,
                db_id: genre_db_id,
                public_id: &genre.id,
            };
            let (user_profile_db_id, user_profile) = ensure_profile(
                db,
                DisplayCoverScope::User,
                &target,
                Some(&user.id),
                listened_at_ms,
            )?;
            let user_was_inactive = user_profile.user_total_listens == 0;
            let (instance_profile_db_id, instance_profile) = ensure_profile(
                db,
                DisplayCoverScope::Instance,
                &target,
                None,
                listened_at_ms,
            )?;

            let increment_totals = incremented_genres.insert(genre_db_id);
            let user_profile = if increment_totals {
                update_profile_listens(db, user_profile_db_id, user_profile, 0, listened_at_ms)?
            } else {
                user_profile
            };
            let instance_profile = if increment_totals {
                update_profile_listens(
                    db,
                    instance_profile_db_id,
                    instance_profile,
                    u64::from(user_was_inactive),
                    listened_at_ms,
                )?
            } else {
                instance_profile
            };

            if !has_cover {
                continue;
            }

            let random_score = deterministic_random_score(
                DisplayCoverTargetKind::Genre,
                &genre.id,
                &release_public_id,
            );
            let user_candidate = upsert_candidate(
                db,
                candidate_update(
                    user_profile_db_id,
                    &user_profile.id,
                    release_db_id,
                    &release_public_id,
                    random_score,
                    listened_at_ms,
                    Some((CandidateIncrementScope::User, listened_at_ms)),
                ),
            )?;
            set_winner_if_better(
                db,
                &user_profile,
                winner_update(
                    user_profile_db_id,
                    &user_profile.id,
                    release_db_id,
                    DisplayCoverWinnerKind::Personal,
                    user_candidate.user_listen_count,
                    random_score,
                    listened_at_ms,
                ),
            )?;

            let instance_candidate = upsert_candidate(
                db,
                candidate_update(
                    instance_profile_db_id,
                    &instance_profile.id,
                    release_db_id,
                    &release_public_id,
                    random_score,
                    listened_at_ms,
                    Some((CandidateIncrementScope::Instance, listened_at_ms)),
                ),
            )?;
            set_winner_if_better(
                db,
                &instance_profile,
                winner_update(
                    instance_profile_db_id,
                    &instance_profile.id,
                    release_db_id,
                    DisplayCoverWinnerKind::Instance,
                    instance_candidate.instance_listen_count,
                    random_score,
                    listened_at_ms,
                ),
            )?;
            set_winner_if_better(
                db,
                &instance_profile,
                winner_update(
                    instance_profile_db_id,
                    &instance_profile.id,
                    release_db_id,
                    DisplayCoverWinnerKind::Random,
                    0,
                    random_score,
                    listened_at_ms,
                ),
            )?;
        }
    }
    Ok(())
}

/// The display cover edges that point at `release_db_id`, with their role, and the genre profile
/// each leaves from. Edges of playlist profiles are left out.
fn genre_profile_edges_to(
    db: &impl DbAccess,
    release_db_id: DbId,
) -> anyhow::Result<Vec<(DbElement, DbId, DisplayCoverProfile)>> {
    let edges = db
        .exec(
            QueryBuilder::select()
                .search()
                .to(release_db_id)
                .where_()
                .edge()
                .and()
                .distance(CountComparison::Equal(1))
                .and()
                .keys([ROLE_KEY])
                .query(),
        )?
        .elements;
    let mut profiles = HashMap::new();
    let mut found = Vec::new();
    for edge in edges {
        if edge.to != release_db_id {
            continue;
        }
        let profile_db_id = edge.from;
        let profile = match profiles.get(&profile_db_id) {
            Some(profile) => profile,
            None => {
                let profile: Option<DisplayCoverProfile> =
                    graph::fetch_typed_by_id(db, profile_db_id, "DisplayCoverProfile")?;
                profiles.entry(profile_db_id).or_insert(profile)
            }
        };
        if let Some(profile) = profile
            && profile.target_kind == DisplayCoverTargetKind::Genre
        {
            found.push((edge, profile_db_id, profile.clone()));
        }
    }
    Ok(found)
}

fn is_role(edge: &DbElement, role: &str) -> bool {
    matches!(value(edge, ROLE_KEY), Some(DbValue::String(found)) if found == role)
}

/// A profile's candidate as its winners are ranked.
struct RankedCandidate {
    release_db_id: DbId,
    user_listen_count: u64,
    instance_listen_count: u64,
    random_score: u64,
}

fn ranked_candidates(
    db: &impl DbAccess,
    profile_db_id: DbId,
    leaving: DbId,
) -> anyhow::Result<Vec<RankedCandidate>> {
    let edges = db
        .exec(
            QueryBuilder::select()
                .search()
                .from(profile_db_id)
                .where_()
                .edge()
                .and()
                .distance(CountComparison::Equal(1))
                .and()
                .key(ROLE_KEY)
                .value("candidate")
                .query(),
        )?
        .elements;
    Ok(edges
        .iter()
        .filter(|edge| edge.to != leaving)
        .map(|edge| {
            let candidate = candidate_from_edge(edge);
            RankedCandidate {
                release_db_id: edge.to,
                user_listen_count: candidate.user_listen_count,
                instance_listen_count: candidate.instance_listen_count,
                random_score: candidate.random_score,
            }
        })
        .collect())
}

/// Moves the profile's winners that point at `leaving` to the best of its other candidates that
/// still has a cover, ranked as the winner kind ranks them, or removes them when none is left.
fn replace_winners_on(
    db: &mut impl OutsideCatalogMut,
    profile_db_id: DbId,
    profile: &DisplayCoverProfile,
    leaving: DbId,
    now_ms: u64,
) -> anyhow::Result<()> {
    let mut candidates = None;
    for kind in [
        DisplayCoverWinnerKind::Personal,
        DisplayCoverWinnerKind::Instance,
        DisplayCoverWinnerKind::Random,
    ] {
        if get_winner(db, profile, kind)?.is_none_or(|winner| winner.release_db_id != leaving) {
            continue;
        }
        let candidates = match &mut candidates {
            Some(candidates) => candidates,
            None => candidates.insert(ranked_candidates(db, profile_db_id, leaving)?),
        };
        let listens = |candidate: &RankedCandidate| match kind {
            DisplayCoverWinnerKind::Personal => candidate.user_listen_count,
            DisplayCoverWinnerKind::Instance => candidate.instance_listen_count,
            DisplayCoverWinnerKind::Random => 0,
        };
        candidates.sort_by(|left, right| {
            listens(right)
                .cmp(&listens(left))
                .then(left.random_score.cmp(&right.random_score))
                .then(left.release_db_id.0.cmp(&right.release_db_id.0))
        });
        let mut next = None;
        for candidate in candidates.iter() {
            if kind != DisplayCoverWinnerKind::Random && listens(candidate) == 0 {
                break;
            }
            if super::get(db, candidate.release_db_id)?.is_some() {
                next = Some(candidate);
                break;
            }
        }
        match next {
            Some(candidate) => replace_winner(
                db,
                &winner_update(
                    profile_db_id,
                    &profile.id,
                    candidate.release_db_id,
                    kind,
                    listens(candidate),
                    candidate.random_score,
                    now_ms,
                ),
            )?,
            None => remove_winner(db, &winner_identity(&profile.id, kind))?,
        }
    }
    Ok(())
}

/// Repairs the genre display covers of a release that lost its cover: each winner that showed it
/// moves to the next candidate with a cover, in the same transaction, so the genre shows that one
/// at once. Only the profiles whose winner it was are touched.
pub(crate) fn repair_genre_covers_for_release(
    db: &mut impl OutsideCatalogMut,
    release_db_id: DbId,
) -> anyhow::Result<()> {
    let now_ms = now_ms();
    let mut repaired = HashSet::new();
    for (edge, profile_db_id, profile) in genre_profile_edges_to(db, release_db_id)? {
        if is_role(&edge, "winner") && repaired.insert(profile_db_id) {
            replace_winners_on(db, profile_db_id, &profile, release_db_id, now_ms)?;
        }
    }
    Ok(())
}

/// Lets a release that gained a cover again compete for the listen-driven genre wins it holds
/// candidates for, with the listen counts those candidates kept: it wins wherever it now ranks
/// first. The counts are not changed.
pub(crate) fn reclaim_genre_wins_for_release(
    db: &mut impl OutsideCatalogMut,
    release_db_id: DbId,
) -> anyhow::Result<()> {
    let now_ms = now_ms();
    for (edge, profile_db_id, profile) in genre_profile_edges_to(db, release_db_id)? {
        if !is_role(&edge, "candidate") {
            continue;
        }
        let candidate = candidate_from_edge(&edge);
        let (kind, listen_count) = match profile.scope {
            DisplayCoverScope::User => (
                DisplayCoverWinnerKind::Personal,
                candidate.user_listen_count,
            ),
            DisplayCoverScope::Instance => (
                DisplayCoverWinnerKind::Instance,
                candidate.instance_listen_count,
            ),
        };
        if listen_count == 0 {
            continue;
        }
        set_winner_if_better(
            db,
            &profile,
            winner_update(
                profile_db_id,
                &profile.id,
                release_db_id,
                kind,
                listen_count,
                candidate.random_score,
                now_ms,
            ),
        )?;
    }
    Ok(())
}

/// Takes a release that is leaving `genre_db_id` out of the genre's display covers: its
/// candidates go, and each winner that showed it moves to the next candidate with a cover.
pub(crate) fn remove_release_from_genre_covers(
    db: &mut impl OutsideCatalogMut,
    genre_db_id: DbId,
    release_db_id: DbId,
) -> anyhow::Result<()> {
    let now_ms = now_ms();
    let mut repaired = HashSet::new();
    for (edge, profile_db_id, profile) in genre_profile_edges_to(db, release_db_id)? {
        if !graph::edge_exists(db, genre_db_id, profile_db_id)? {
            continue;
        }
        if is_role(&edge, "candidate") {
            db.exec_outside(QueryBuilder::remove().ids(edge.id).query())?;
        }
        if repaired.insert(profile_db_id) {
            replace_winners_on(db, profile_db_id, &profile, release_db_id, now_ms)?;
        }
    }
    Ok(())
}

pub(crate) fn offer_release_to_playlists_with_track(
    db: &mut impl OutsideCatalogMut,
    release_db_id: DbId,
    track_db_id: DbId,
) -> anyhow::Result<()> {
    for playlist_db_id in playlists::get_by_track(db, track_db_id)? {
        offer_playlist_cover_candidate(db, playlist_db_id, release_db_id)?;
    }
    Ok(())
}

pub(crate) fn resync_playlists_with_track(
    db: &mut impl OutsideCatalogMut,
    track_db_id: DbId,
) -> anyhow::Result<()> {
    for playlist_db_id in playlists::get_by_track(db, track_db_id)? {
        sync_playlist_cover(db, playlist_db_id)?;
    }
    Ok(())
}

pub fn playlist_ids_for_tracks(
    db: &impl DbAccess,
    track_db_ids: &[DbId],
) -> anyhow::Result<Vec<DbId>> {
    let tracks = tracks::get_by_ids(db, track_db_ids)?;
    let mut playlist_db_ids = Vec::new();
    let mut seen = HashSet::new();
    for track_db_id in tracks.keys().copied() {
        for playlist_db_id in playlists::get_by_track(db, track_db_id)? {
            if seen.insert(playlist_db_id) {
                playlist_db_ids.push(playlist_db_id);
            }
        }
    }
    Ok(playlist_db_ids)
}

pub fn sync_playlist_covers<'a>(
    db: &mut impl OutsideCatalogMut,
    playlist_db_ids: impl IntoIterator<Item = &'a DbId>,
) -> anyhow::Result<()> {
    for &playlist_db_id in playlist_db_ids {
        sync_playlist_cover(db, playlist_db_id)?;
    }
    Ok(())
}

#[cfg(any(test, feature = "testing"))]
std::thread_local! {
    static PLAYLIST_COVER_SYNC_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(any(test, feature = "testing"))]
pub fn reset_playlist_cover_sync_count() {
    PLAYLIST_COVER_SYNC_COUNT.with(|count| count.set(0));
}

#[cfg(any(test, feature = "testing"))]
pub fn playlist_cover_sync_count() -> usize {
    PLAYLIST_COVER_SYNC_COUNT.with(std::cell::Cell::get)
}

pub fn profile_is_clean(profile: &DisplayCoverProfile) -> bool {
    profile.algorithm_version == ALGORITHM_VERSION && !profile.dirty.unwrap_or(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::DbAccessMut;
    use crate::{
        covers,
        fixtures::{
            insert_release,
            insert_track,
            link_track,
            test_user,
        },
        genres,
        releases,
        test_db::new_test_db,
        users,
    };

    fn insert_cover(
        db: &mut impl DbAccessMut,
        release_db_id: DbId,
        id: &str,
    ) -> anyhow::Result<()> {
        covers::upsert(
            db,
            release_db_id,
            covers::CoverSource::Local,
            covers::Cover {
                db_id: None,
                id: id.to_string(),
                path: format!("/tmp/{id}.jpg"),
                mime_type: "image/jpeg".to_string(),
                hash: "a".repeat(64),
                blurhash: None,
                provider_id: None,
            },
        )?;
        Ok(())
    }

    #[test]
    fn genre_listen_updates_personal_and_instance_winners() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = users::create(&mut db, &test_user("covers")?)?;
        let genre_db_id = genres::resolve_by_name(&mut db, "Rock")?;
        let release_a = insert_release(&mut db, "A")?;
        let release_b = insert_release(&mut db, "B")?;
        let track_a = insert_track(&mut db, "A1")?;
        let track_b = insert_track(&mut db, "B1")?;
        link_track(&mut db, release_a, track_a)?;
        link_track(&mut db, release_b, track_b)?;
        genres::link_to_release(&mut db, genre_db_id, release_a)?;
        genres::link_to_release(&mut db, genre_db_id, release_b)?;
        insert_cover(&mut db, release_a, "a")?;
        insert_cover(&mut db, release_b, "b")?;

        record_genre_listen(&mut db, track_a, user_db_id, 1_000)?;
        record_genre_listen(&mut db, track_b, user_db_id, 2_000)?;
        record_genre_listen(&mut db, track_b, user_db_id, 3_000)?;

        let user = users::get_by_id(&db, user_db_id)?.expect("user should exist");
        let genre = genres::get_by_id(&db, genre_db_id)?.expect("genre should exist");
        let (_, profile) = get_profile(
            &db,
            DisplayCoverScope::User,
            DisplayCoverTargetKind::Genre,
            Some(&user.id),
            &genre.id,
        )?
        .expect("user profile should exist");
        let winner = get_winner(&db, &profile, DisplayCoverWinnerKind::Personal)?
            .expect("personal winner should exist");

        assert_eq!(winner.release_db_id, release_b);
        assert_eq!(winner.listen_count, 2);

        let (_, instance_profile) = get_profile(
            &db,
            DisplayCoverScope::Instance,
            DisplayCoverTargetKind::Genre,
            None,
            &genre.id,
        )?
        .expect("instance profile should exist");
        let instance = get_winner(&db, &instance_profile, DisplayCoverWinnerKind::Instance)?
            .expect("instance winner should exist");
        assert_eq!(instance.release_db_id, release_b);
        assert_eq!(instance.listen_count, 2);
        assert_eq!(instance_profile.instance_total_listens, 3);
        assert_eq!(instance_profile.active_listener_count, 1);
        Ok(())
    }

    fn insert_playlist(
        db: &mut impl DbAccessMut,
        user_db_id: DbId,
    ) -> anyhow::Result<(DbId, String)> {
        let playlist = crate::playlists::Playlist {
            db_id: None,
            id: nanoid(),
            name: "Display Cover Playlist".to_string(),
            description: None,
            is_public: None,
            created_at_ms: None,
            updated_at_ms: None,
            revision: 1,
            created_request_id: None,
        };
        let playlist_db_id = crate::playlists::create(db, &playlist, user_db_id, &[])?;
        Ok((playlist_db_id, playlist.id))
    }

    #[test]
    fn playlist_cover_tracks_membership() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = users::create(&mut db, &test_user("playlist-covers")?)?;
        let release_db_id = insert_release(&mut db, "Covered")?;
        let track_db_id = insert_track(&mut db, "Covered Track")?;
        link_track(&mut db, release_db_id, track_db_id)?;
        insert_cover(&mut db, release_db_id, "playlist-winner")?;

        let (playlist_db_id, playlist_public_id) = insert_playlist(&mut db, user_db_id)?;
        let entry =
            db.transaction_mut(|t| crate::playlists::add_track(t, playlist_db_id, track_db_id))?;
        sync_playlist_cover(&mut db, playlist_db_id)?;

        let (_, profile) = get_profile(
            &db,
            DisplayCoverScope::Instance,
            DisplayCoverTargetKind::Playlist,
            None,
            &playlist_public_id,
        )?
        .expect("playlist profile should exist");
        let winner = get_winner(&db, &profile, DisplayCoverWinnerKind::Random)?
            .expect("playlist winner should exist");
        assert_eq!(winner.release_db_id, release_db_id);

        crate::playlists::remove_track(&mut db, entry.edge_id)?;
        sync_playlist_cover(&mut db, playlist_db_id)?;

        let (_, profile) = get_profile(
            &db,
            DisplayCoverScope::Instance,
            DisplayCoverTargetKind::Playlist,
            None,
            &playlist_public_id,
        )?
        .expect("playlist profile should still exist");
        assert!(
            get_winner(&db, &profile, DisplayCoverWinnerKind::Random)?.is_none(),
            "winner should be cleared once the playlist holds no covered release"
        );

        Ok(())
    }

    /// Adds and removals compare only what changed, and end on the cover a full rescan picks.
    #[test]
    fn playlist_cover_follows_entries_without_rescans() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = users::create(&mut db, &test_user("playlist-increments")?)?;
        let (playlist_db_id, playlist_public_id) = insert_playlist(&mut db, user_db_id)?;
        let mut tracks = Vec::new();
        for index in 0..8 {
            let release = insert_release(&mut db, &format!("Release {index}"))?;
            let track = insert_track(&mut db, &format!("Track {index}"))?;
            link_track(&mut db, release, track)?;
            if index != 3 {
                insert_cover(&mut db, release, &format!("cover-{index}"))?;
            }
            tracks.push(track);
        }
        let shown = |db: &agdb::DbAny| -> anyhow::Result<Option<DbId>> {
            let Some((_, profile)) = get_profile(
                db,
                DisplayCoverScope::Instance,
                DisplayCoverTargetKind::Playlist,
                None,
                &playlist_public_id,
            )?
            else {
                return Ok(None);
            };
            Ok(get_winner(db, &profile, DisplayCoverWinnerKind::Random)?
                .map(|winner| winner.release_db_id))
        };
        let rescanned = |db: &agdb::DbAny| -> anyhow::Result<Option<DbId>> {
            Ok(playlist_cover_sources(db, playlist_db_id)?
                .first()
                .map(|(_, release)| *release))
        };

        reset_playlist_cover_sync_count();
        for added in [&tracks[3..4], &tracks[..3], &tracks[4..], &tracks[..1]] {
            crate::playlists::add_tracks(&mut db, playlist_db_id, added, None)?;
            offer_tracks_to_playlist_cover(&mut db, playlist_db_id, added)?;
            assert_eq!(shown(&db)?, rescanned(&db)?);
        }
        assert_eq!(playlist_cover_sync_count(), 0, "an add rescans nothing");

        loop {
            let entries = crate::playlists::get_tracks(&db, playlist_db_id)?;
            let Some(entry) = entries.first() else {
                break;
            };
            let from_winner = releases::get_by_track(&db, entry.track_db_id)?
                .into_iter()
                .any(|release| release.db_id.map(DbId::from) == shown(&db).ok().flatten());
            reset_playlist_cover_sync_count();
            crate::playlists::remove_tracks(&mut db, playlist_db_id, &[entry.edge_id])?;
            withdraw_tracks_from_playlist_cover(&mut db, playlist_db_id, &[entry.track_db_id])?;
            assert_eq!(shown(&db)?, rescanned(&db)?);
            assert_eq!(playlist_cover_sync_count(), usize::from(from_winner));
        }
        assert_eq!(shown(&db)?, None);
        Ok(())
    }

    #[test]
    fn playlist_sync_leaves_profile_current() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = users::create(&mut db, &test_user("playlist-dirty")?)?;
        let release_db_id = insert_release(&mut db, "Covered")?;
        let track_db_id = insert_track(&mut db, "Covered Track")?;
        link_track(&mut db, release_db_id, track_db_id)?;
        insert_cover(&mut db, release_db_id, "clean")?;

        let (playlist_db_id, playlist_public_id) = insert_playlist(&mut db, user_db_id)?;
        db.transaction_mut(|t| crate::playlists::add_track(t, playlist_db_id, track_db_id))?;
        sync_playlist_cover(&mut db, playlist_db_id)?;

        // Simulate the state an ALGORITHM_VERSION bump leaves behind. Without a
        // listen-driven writer, nothing else would ever clear this, and the
        // playlist would report no cover forever.
        let (profile_db_id, mut profile) = get_profile(
            &db,
            DisplayCoverScope::Instance,
            DisplayCoverTargetKind::Playlist,
            None,
            &playlist_public_id,
        )?
        .expect("playlist profile should exist");
        profile.dirty = Some(true);
        save_profile(&mut db, profile_db_id, &profile)?;

        sync_playlist_cover(&mut db, playlist_db_id)?;

        let (_, profile) = get_profile(
            &db,
            DisplayCoverScope::Instance,
            DisplayCoverTargetKind::Playlist,
            None,
            &playlist_public_id,
        )?
        .expect("playlist profile should exist");
        assert!(
            profile_is_clean(&profile),
            "a recomputed playlist profile is current by construction"
        );

        Ok(())
    }

    #[test]
    fn playlist_offer_recomputes_an_old_algorithm_profile() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = users::create(&mut db, &test_user("playlist-version")?)?;
        let release_a = insert_release(&mut db, "A")?;
        let release_b = insert_release(&mut db, "B")?;
        let track_a = insert_track(&mut db, "A1")?;
        let track_b = insert_track(&mut db, "B1")?;
        link_track(&mut db, release_a, track_a)?;
        link_track(&mut db, release_b, track_b)?;
        insert_cover(&mut db, release_a, "version-a")?;
        insert_cover(&mut db, release_b, "version-b")?;

        let (playlist_db_id, playlist_public_id) = insert_playlist(&mut db, user_db_id)?;
        for track_db_id in [track_a, track_b] {
            db.transaction_mut(|t| crate::playlists::add_track(t, playlist_db_id, track_db_id))?;
        }
        sync_playlist_cover(&mut db, playlist_db_id)?;

        let release_a_public_id = releases::get_by_id(&db, release_a)?.unwrap().id;
        let release_b_public_id = releases::get_by_id(&db, release_b)?.unwrap().id;
        let (expected, stale) = if deterministic_random_score(
            DisplayCoverTargetKind::Playlist,
            &playlist_public_id,
            &release_a_public_id,
        ) < deterministic_random_score(
            DisplayCoverTargetKind::Playlist,
            &playlist_public_id,
            &release_b_public_id,
        ) {
            (release_a, release_b)
        } else {
            (release_b, release_a)
        };

        let (profile_db_id, mut profile) = get_profile(
            &db,
            DisplayCoverScope::Instance,
            DisplayCoverTargetKind::Playlist,
            None,
            &playlist_public_id,
        )?
        .expect("playlist profile should exist");
        replace_winner(
            &mut db,
            &winner_update(
                profile_db_id,
                &profile.id,
                stale,
                DisplayCoverWinnerKind::Random,
                0,
                0,
                now_ms(),
            ),
        )?;
        profile.algorithm_version = 0;
        profile.dirty = Some(false);
        save_profile(&mut db, profile_db_id, &profile)?;

        offer_playlist_cover_candidate(&mut db, playlist_db_id, expected)?;

        let (_, profile) = get_profile(
            &db,
            DisplayCoverScope::Instance,
            DisplayCoverTargetKind::Playlist,
            None,
            &playlist_public_id,
        )?
        .expect("playlist profile should still exist");
        assert!(profile_is_clean(&profile));
        let winner = get_winner(&db, &profile, DisplayCoverWinnerKind::Random)?
            .expect("playlist winner should exist");
        assert_eq!(winner.release_db_id, expected);

        Ok(())
    }

    #[test]
    fn removing_a_track_node_resyncs_its_playlist_cover() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = users::create(&mut db, &test_user("playlist-cascade")?)?;
        let release_db_id = insert_release(&mut db, "Covered")?;
        let playlist_track_db_id = insert_track(&mut db, "Playlist Track")?;
        let surviving_track_db_id = insert_track(&mut db, "Surviving Track")?;
        link_track(&mut db, release_db_id, playlist_track_db_id)?;
        link_track(&mut db, release_db_id, surviving_track_db_id)?;
        insert_cover(&mut db, release_db_id, "cascade")?;

        let (playlist_db_id, playlist_public_id) = insert_playlist(&mut db, user_db_id)?;
        db.transaction_mut(|t| {
            crate::playlists::add_track(t, playlist_db_id, playlist_track_db_id)
        })?;
        sync_playlist_cover(&mut db, playlist_db_id)?;

        crate::metadata::cascade_remove_entities(&mut db, &[playlist_track_db_id])?;

        assert!(crate::playlists::get_tracks(&db, playlist_db_id)?.is_empty());
        let (_, profile) = get_profile(
            &db,
            DisplayCoverScope::Instance,
            DisplayCoverTargetKind::Playlist,
            None,
            &playlist_public_id,
        )?
        .expect("playlist profile should still exist");
        assert!(get_winner(&db, &profile, DisplayCoverWinnerKind::Random)?.is_none());
        assert!(releases::get_by_id(&db, release_db_id)?.is_some());

        Ok(())
    }

    /// Removing many releases at once syncs each playlist once, including one holding a track that
    /// outlives its release.
    #[test]
    fn removing_covered_releases_syncs_each_playlist_once() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = users::create(&mut db, &test_user("playlist-release-cascade")?)?;
        let (all, _) = insert_playlist(&mut db, user_db_id)?;
        let (outliving, _) = insert_playlist(&mut db, user_db_id)?;
        let mut removed = Vec::new();
        for index in 0..6 {
            let release = insert_release(&mut db, &format!("Release {index}"))?;
            insert_cover(&mut db, release, &format!("cascade-{index}"))?;
            for place in 0..2 {
                let track = insert_track(&mut db, &format!("Track {index}.{place}"))?;
                link_track(&mut db, release, track)?;
                db.transaction_mut(|t| crate::playlists::add_track(t, all, track))?;
                if index == 0 && place == 0 {
                    db.transaction_mut(|t| crate::playlists::add_track(t, outliving, track))?;
                } else if index < 4 {
                    removed.push(track);
                }
            }
            if index < 4 {
                removed.push(release);
            }
        }
        for playlist in [all, outliving] {
            sync_playlist_cover(&mut db, playlist)?;
        }
        let revision = |db: &agdb::DbAny| -> anyhow::Result<u64> {
            Ok(playlists::get_by_id(db, outliving)?
                .expect("playlist")
                .revision)
        };
        let before = revision(&db)?;

        reset_playlist_cover_sync_count();
        db.transaction_mut(|t| crate::metadata::cascade_remove_entities(t, &removed))?;
        assert_eq!(playlist_cover_sync_count(), 2);

        let winner = |playlist_db_id| -> anyhow::Result<Option<DbId>> {
            let playlist = playlists::get_by_id(&db, playlist_db_id)?.expect("playlist");
            let (_, profile) = get_profile(
                &db,
                DisplayCoverScope::Instance,
                DisplayCoverTargetKind::Playlist,
                None,
                &playlist.id,
            )?
            .expect("profile");
            Ok(get_winner(&db, &profile, DisplayCoverWinnerKind::Random)?
                .map(|winner| winner.release_db_id))
        };
        let sources = playlist_cover_sources(&db, all)?;
        assert_eq!(sources.len(), 2);
        assert_eq!(winner(all)?, Some(sources[0].1));
        assert_eq!(winner(outliving)?, None);
        assert_eq!(revision(&db)?, before, "its entries stay as they were");
        Ok(())
    }

    #[test]
    fn deleting_a_playlist_removes_its_cover_profile() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = users::create(&mut db, &test_user("playlist-delete")?)?;
        let release_db_id = insert_release(&mut db, "Covered")?;
        let track_db_id = insert_track(&mut db, "Covered Track")?;
        link_track(&mut db, release_db_id, track_db_id)?;
        insert_cover(&mut db, release_db_id, "doomed")?;

        let (playlist_db_id, playlist_public_id) = insert_playlist(&mut db, user_db_id)?;
        db.transaction_mut(|t| crate::playlists::add_track(t, playlist_db_id, track_db_id))?;
        sync_playlist_cover(&mut db, playlist_db_id)?;
        assert!(
            get_profile(
                &db,
                DisplayCoverScope::Instance,
                DisplayCoverTargetKind::Playlist,
                None,
                &playlist_public_id,
            )?
            .is_some()
        );

        crate::playlists::delete(&mut db, playlist_db_id)?;

        assert!(
            get_profile(
                &db,
                DisplayCoverScope::Instance,
                DisplayCoverTargetKind::Playlist,
                None,
                &playlist_public_id,
            )?
            .is_none(),
            "profile must not outlive the playlist that owns it"
        );

        Ok(())
    }

    #[test]
    fn playlist_cover_winner_is_deterministic() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = users::create(&mut db, &test_user("playlist-random")?)?;
        let release_a = insert_release(&mut db, "A")?;
        let release_b = insert_release(&mut db, "B")?;
        let track_a = insert_track(&mut db, "A1")?;
        let track_b = insert_track(&mut db, "B1")?;
        link_track(&mut db, release_a, track_a)?;
        link_track(&mut db, release_b, track_b)?;
        insert_cover(&mut db, release_a, "a")?;
        insert_cover(&mut db, release_b, "b")?;

        let (playlist_db_id, playlist_public_id) = insert_playlist(&mut db, user_db_id)?;
        for track_db_id in [track_a, track_b] {
            db.transaction_mut(|t| crate::playlists::add_track(t, playlist_db_id, track_db_id))?;
        }
        sync_playlist_cover(&mut db, playlist_db_id)?;

        let release_a_public_id = releases::get_by_id(&db, release_a)?.unwrap().id;
        let release_b_public_id = releases::get_by_id(&db, release_b)?.unwrap().id;
        let expected = if deterministic_random_score(
            DisplayCoverTargetKind::Playlist,
            &playlist_public_id,
            &release_a_public_id,
        ) < deterministic_random_score(
            DisplayCoverTargetKind::Playlist,
            &playlist_public_id,
            &release_b_public_id,
        ) {
            release_a
        } else {
            release_b
        };

        let (_, profile) = get_profile(
            &db,
            DisplayCoverScope::Instance,
            DisplayCoverTargetKind::Playlist,
            None,
            &playlist_public_id,
        )?
        .expect("playlist profile should exist");
        let winner = get_winner(&db, &profile, DisplayCoverWinnerKind::Random)?
            .expect("playlist winner should exist");
        assert_eq!(winner.release_db_id, expected);

        // Re-syncing an unchanged playlist must not move the winner.
        sync_playlist_cover(&mut db, playlist_db_id)?;
        let winner = get_winner(&db, &profile, DisplayCoverWinnerKind::Random)?
            .expect("playlist winner should still exist");
        assert_eq!(winner.release_db_id, expected);

        // The fallback sources share the winner's ordering.
        let runner_up = if expected == release_a {
            release_b
        } else {
            release_a
        };
        let sources = playlist_cover_sources(&db, playlist_db_id)?
            .into_iter()
            .map(|(_, release_db_id)| release_db_id)
            .collect::<Vec<_>>();
        assert_eq!(sources, vec![expected, runner_up]);

        Ok(())
    }

    /// Three releases in `genre`, each with a cover and a track the user played `plays` times.
    fn played_genre(
        db: &mut impl DbAccessMut,
        genre: &str,
        plays: [u64; 3],
    ) -> anyhow::Result<(DbId, DbId, [DbId; 3])> {
        let user_db_id = users::create(db, &test_user("listener")?)?;
        let genre_db_id = genres::resolve_by_name(db, genre)?;
        let mut releases = [DbId(0); 3];
        let mut listened_at = 1_000;
        for (index, title) in ["A", "B", "C"].into_iter().enumerate() {
            let release = insert_release(db, title)?;
            let track = insert_track(db, title)?;
            link_track(db, release, track)?;
            genres::link_to_release(db, genre_db_id, release)?;
            insert_cover(db, release, title)?;
            for _ in 0..plays[index] {
                listened_at += 1;
                record_genre_listen(db, track, user_db_id, listened_at)?;
            }
            releases[index] = release;
        }
        Ok((user_db_id, genre_db_id, releases))
    }

    /// The release each winner kind of the genre's user and instance profiles shows, and whether
    /// both profiles are clean.
    fn genre_winners(
        db: &impl DbAccess,
        user_db_id: DbId,
        genre_db_id: DbId,
    ) -> anyhow::Result<([Option<DbId>; 3], bool)> {
        let user = users::get_by_id(db, user_db_id)?.expect("user");
        let genre = genres::get_by_id(db, genre_db_id)?.expect("genre");
        let (_, user_profile) = get_profile(
            db,
            DisplayCoverScope::User,
            DisplayCoverTargetKind::Genre,
            Some(&user.id),
            &genre.id,
        )?
        .expect("user profile");
        let (_, instance) = get_profile(
            db,
            DisplayCoverScope::Instance,
            DisplayCoverTargetKind::Genre,
            None,
            &genre.id,
        )?
        .expect("instance profile");
        let winner = |profile: &DisplayCoverProfile, kind| -> anyhow::Result<Option<DbId>> {
            Ok(get_winner(db, profile, kind)?.map(|winner| winner.release_db_id))
        };
        Ok((
            [
                winner(&user_profile, DisplayCoverWinnerKind::Personal)?,
                winner(&instance, DisplayCoverWinnerKind::Instance)?,
                winner(&instance, DisplayCoverWinnerKind::Random)?,
            ],
            profile_is_clean(&user_profile) && profile_is_clean(&instance),
        ))
    }

    fn by_random_score(db: &impl DbAccess, genre_db_id: DbId, releases: &[DbId]) -> Vec<DbId> {
        let genre = genres::get_by_id(db, genre_db_id)
            .expect("genre")
            .expect("genre");
        let mut scored = releases
            .iter()
            .map(|release| {
                let public_id = releases::get_by_id(db, *release)
                    .expect("release")
                    .expect("release")
                    .id;
                (
                    deterministic_random_score(
                        DisplayCoverTargetKind::Genre,
                        &genre.id,
                        &public_id,
                    ),
                    *release,
                )
            })
            .collect::<Vec<_>>();
        scored.sort();
        scored.into_iter().map(|(_, release)| release).collect()
    }

    #[test]
    fn removing_a_winners_cover_moves_its_wins_to_the_next_release() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let (user, genre, [a, b, c]) = played_genre(&mut db, "Rock", [3, 2, 1])?;
        let random = by_random_score(&db, genre, &[a, b, c]);
        assert_eq!(
            genre_winners(&db, user, genre)?,
            ([Some(a), Some(a), Some(random[0])], true)
        );

        db.transaction_mut(|t| covers::remove(t, a, covers::CoverSource::Local))?;
        db.transaction_mut(|t| covers::remove(t, random[0], covers::CoverSource::Local))?;

        let left = [a, b, c]
            .into_iter()
            .filter(|release| *release != a && *release != random[0])
            .collect::<Vec<_>>();
        let listened = if random[0] == b { c } else { b };
        assert_eq!(
            genre_winners(&db, user, genre)?,
            (
                [
                    Some(listened),
                    Some(listened),
                    Some(by_random_score(&db, genre, &left)[0])
                ],
                true
            ),
            "every winner moves on, and the profiles stay clean"
        );
        Ok(())
    }

    #[test]
    fn a_release_whose_cover_returns_wins_back_its_places() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let (user, genre, [a, b, c]) = played_genre(&mut db, "Rock", [20, 5, 0])?;
        db.transaction_mut(|t| covers::remove(t, a, covers::CoverSource::Local))?;
        let (winners, _) = genre_winners(&db, user, genre)?;
        assert_eq!(winners[..2], [Some(b), Some(b)], "B stands in");

        insert_cover(&mut db, a, "A again")?;

        let random = by_random_score(&db, genre, &[a, b, c])[0];
        assert_eq!(
            genre_winners(&db, user, genre)?,
            ([Some(a), Some(a), Some(random)], true),
            "A ranks first again on its kept listens"
        );
        Ok(())
    }

    #[test]
    fn a_cover_returning_to_a_genre_without_winners_wins_again() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let (user, genre, releases) = played_genre(&mut db, "Rock", [20, 0, 0])?;
        for release in releases {
            db.transaction_mut(|t| covers::remove(t, release, covers::CoverSource::Local))?;
        }
        assert_eq!(genre_winners(&db, user, genre)?, ([None, None, None], true));

        insert_cover(&mut db, releases[0], "A again")?;

        assert_eq!(
            genre_winners(&db, user, genre)?,
            ([Some(releases[0]); 3], true)
        );
        Ok(())
    }

    #[test]
    fn a_release_leaving_a_genre_leaves_only_its_display_covers() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let (user, rock, [a, b, c]) = played_genre(&mut db, "Rock", [3, 2, 1])?;
        let pop = genres::resolve_by_name(&mut db, "Pop")?;
        genres::link_to_release(&mut db, pop, a)?;
        let pop_random = genre_winners_random(&db, pop)?;

        genres::sync_release_genre_ids(&mut db, a, &[pop])?;

        let (winners, clean) = genre_winners(&db, user, rock)?;
        assert!(clean);
        assert_eq!(winners[..2], [Some(b), Some(b)]);
        assert_eq!(winners[2], Some(by_random_score(&db, rock, &[b, c])[0]));
        let rock_profile = get_profile(
            &db,
            DisplayCoverScope::Instance,
            DisplayCoverTargetKind::Genre,
            None,
            &genres::get_by_id(&db, rock)?.expect("genre").id,
        )?
        .expect("instance profile")
        .0;
        assert!(!candidates_by_random_score(&db, rock_profile)?.contains(&a));
        assert_eq!(genre_winners_random(&db, pop)?, pop_random, "Pop keeps A");
        Ok(())
    }

    fn genre_winners_random(db: &impl DbAccess, genre_db_id: DbId) -> anyhow::Result<Option<DbId>> {
        let genre = genres::get_by_id(db, genre_db_id)?.expect("genre");
        let Some((_, profile)) = get_profile(
            db,
            DisplayCoverScope::Instance,
            DisplayCoverTargetKind::Genre,
            None,
            &genre.id,
        )?
        else {
            return Ok(None);
        };
        Ok(get_winner(db, &profile, DisplayCoverWinnerKind::Random)?.map(|w| w.release_db_id))
    }

    #[test]
    fn deleting_a_winning_release_moves_its_wins_on() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let (user, genre, [a, b, c]) = played_genre(&mut db, "Rock", [3, 2, 1])?;

        db.transaction_mut(|t| crate::metadata::cascade_remove_entities(t, &[a]))?;

        assert_eq!(
            genre_winners(&db, user, genre)?,
            (
                [
                    Some(b),
                    Some(b),
                    Some(by_random_score(&db, genre, &[b, c])[0])
                ],
                true
            )
        );
        Ok(())
    }

    #[test]
    fn linking_a_track_keeps_the_genres_profiles_clean() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let (user, genre, [a, ..]) = played_genre(&mut db, "Rock", [1, 1, 1])?;
        let track = insert_track(&mut db, "A2")?;
        releases::link_track(&mut db, a, track)?;
        assert!(genre_winners(&db, user, genre)?.1);
        Ok(())
    }
}
