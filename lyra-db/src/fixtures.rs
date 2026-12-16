// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Inserts catalog entities and users directly, for data that tests run against.

use crate::DbAccessMut;

use super::roots::{
    self,
    Root,
};
use crate::nanoid;
use agdb::{
    DbId,
    QueryBuilder,
};

pub fn insert_track(db: &mut impl DbAccessMut, title: &str) -> anyhow::Result<DbId> {
    let track = super::tracks::Track {
        db_id: None,
        id: nanoid(),
        track_title: title.to_string(),
        sort_title: None,
        year: None,
        disc: None,
        disc_total: None,
        track: None,
        track_total: None,
        duration_ms: None,
        locked: None,
        created_at_ms: None,
        file_created_at_ms: None,
    };
    let track_id = db
        .exec_mut(QueryBuilder::insert().element(&track).query())?
        .ids()[0];
    roots::link(db, Root::Tracks, track_id)?;
    Ok(track_id)
}

pub fn insert_release(db: &mut impl DbAccessMut, title: &str) -> anyhow::Result<DbId> {
    let release = super::releases::Release {
        db_id: None,
        id: nanoid(),
        release_title: title.to_string(),
        sort_title: None,
        release_type: None,
        secondary_types: None,
        release_date: None,
        media_formats: None,
        barcode: None,
        description: None,
        locked: None,
        created_at_ms: None,
        file_created_at_ms: None,
    };
    let release_id = db
        .exec_mut(QueryBuilder::insert().element(&release).query())?
        .ids()[0];
    roots::link(db, Root::Releases, release_id)?;
    Ok(release_id)
}

/// An artist nothing references yet, a candidate for collection as a created one is.
pub fn insert_artist(db: &mut impl DbAccessMut, name: &str) -> anyhow::Result<DbId> {
    let artist = super::artists::Artist {
        db_id: None,
        id: nanoid(),
        artist_name: name.to_string(),
        scan_name: name.to_lowercase(),
        scan_aliases: Vec::new(),
        sort_name: None,
        artist_type: None,
        description: None,
        credited: false,
        locked: None,
        created_at_ms: None,
    };
    let artist_id = db
        .exec_mut(QueryBuilder::insert().element(&artist).query())?
        .ids()[0];
    roots::link(db, Root::Artists, artist_id)?;
    roots::link(db, Root::ArtistCandidates, artist_id)?;
    Ok(artist_id)
}

/// A whole-track listen of the track by the user, started at `started_at_ms`, counted towards
/// genre display covers as recording one does.
pub fn insert_listen(
    db: &mut impl DbAccessMut,
    user_db_id: DbId,
    track_db_id: DbId,
    started_at_ms: u64,
) -> anyhow::Result<DbId> {
    let listen = super::Listen {
        db_id: None,
        id: nanoid(),
        play_id: nanoid(),
        started_at_ms,
        played_ms: Some(180_000),
        created_at_ms: started_at_ms,
    };
    let listen_db_id = super::listens::insert(db, &listen, track_db_id, user_db_id)?;
    super::covers::display::record_genre_listen(db, track_db_id, user_db_id, started_at_ms)?;
    Ok(listen_db_id)
}

/// A valid argon2 hash that no test password matches.
pub const UNUSABLE_PASSWORD_HASH: &str = "$argon2id$v=19$m=19456,t=2,p=1$bHlyYWZpeHR1cmVzYWx0MDE$vcPx0NcnfcSiooHKqtJm/SsMVaSrfBboPZLCEwgKyaA";

pub fn test_user(username: &str) -> anyhow::Result<super::users::User> {
    Ok(super::users::User {
        db_id: None,
        id: nanoid(),
        username: username.to_string(),
        password: UNUSABLE_PASSWORD_HASH.to_string(),
    })
}

pub fn connect(db: &mut impl DbAccessMut, from: DbId, to: DbId) -> anyhow::Result<()> {
    db.exec_mut(QueryBuilder::insert().edges().from(from).to(to).query())?;
    Ok(())
}

/// Makes the release hold the track, as [`link_track`](super::releases::link_track) stores it,
/// without offering the release's cover to playlists.
pub fn link_track(
    db: &mut impl DbAccessMut,
    release_db_id: DbId,
    track_db_id: DbId,
) -> anyhow::Result<()> {
    super::graph::ensure_owned_edge(db, release_db_id, track_db_id)?;
    Ok(())
}

/// Puts the track on a new release in `library`, which is how a library holds a track.
pub fn place_track(
    db: &mut impl DbAccessMut,
    library: DbId,
    track_db_id: DbId,
) -> anyhow::Result<DbId> {
    let release = insert_release(db, "Release")?;
    connect(db, library, release)?;
    link_track(db, release, track_db_id)?;
    Ok(release)
}

/// An audio file entry named `name`, held by `parent`, a library or directory entry.
pub fn insert_file_entry(
    db: &mut impl DbAccessMut,
    parent: DbId,
    name: &str,
) -> anyhow::Result<DbId> {
    let entry = super::entries::Entry {
        db_id: None,
        id: nanoid(),
        full_path: format!("/music/{name}").into(),
        kind: super::entries::EntryKind::File,
        file_kind: Some("audio".to_string()),
        name: name.to_string(),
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
    let entry_db_id = db
        .exec_mut(QueryBuilder::insert().element(&entry).query())?
        .ids()[0];
    connect(db, parent, entry_db_id)?;
    Ok(entry_db_id)
}

/// A primary embedded-tags source of `track` playing `entry`, keyed `key`.
pub fn insert_track_source(
    db: &mut impl DbAccessMut,
    track: DbId,
    entry: DbId,
    key: &str,
) -> anyhow::Result<DbId> {
    super::track_sources::upsert(
        db,
        track,
        entry,
        super::track_sources::TrackSourceUpsert {
            source_kind: "embedded_tags".to_string(),
            source_key: key.to_string(),
            is_primary: true,
            start_ms: None,
            end_ms: None,
            format: Default::default(),
            gain: Default::default(),
        },
        None,
    )
}

#[cfg(any(test, feature = "testing"))]
pub fn connect_credit(
    db: &mut impl DbAccessMut,
    owner: DbId,
    artist: DbId,
    credit_type: super::CreditType,
    detail: Option<&str>,
    artist_order: u64,
) -> anyhow::Result<()> {
    super::credits::link(
        db,
        owner,
        artist,
        &super::Credit {
            credit_type,
            detail: detail.map(str::to_string),
            artist_order,
        },
    )?;
    Ok(())
}

/// A playback of the user's whose queue of one new track plays from `source`, with a paused
/// session of that track.
#[cfg(any(test, feature = "testing"))]
pub fn insert_sourced_playback(
    db: &mut impl DbAccessMut,
    user_db_id: DbId,
    source: super::playbacks::QueueSource,
) -> anyhow::Result<DbId> {
    let track_db_id = insert_track(db, "Queued")?;
    let track_id = super::lookup::find_id_by_db_id(db, track_db_id)?
        .ok_or_else(|| anyhow::anyhow!("track {} has no public id", track_db_id.0))?;
    let session_db_id = super::playback_sessions::create(
        db,
        &super::PlaybackSession {
            db_id: None,
            id: nanoid(),
            client_name: None,
            plugin_id: None,
            position_ms: 0,
            duration_ms: None,
            played_ms: 0,
            last_position_ms: 0,
            state: super::PlaybackState::Paused,
            play_id: nanoid(),
            latency_allowance_used_ms: 0,
            rate_permille: 1000,
            counts_as_listen: true,
            last_position_at_ms: 1,
            updated_at_ms: 1,
            live_until_ms: 1,
            created_at_ms: 1,
        },
        track_db_id,
        user_db_id,
    )?;
    super::playbacks::create(
        db,
        &super::playbacks::Playback {
            db_id: None,
            id: nanoid(),
            source: super::playbacks::PlaybackSource::Queue(super::playbacks::Queue {
                revision: 1,
                track_ids: vec![track_id],
                current_index: 0,
                repeat_mode: super::playbacks::RepeatMode::None,
                unshuffled_track_ids: None,
                source: Some(source),
            }),
            created_play_id: None,
            created_at_ms: 1,
            updated_at_ms: 1,
        },
        user_db_id,
        session_db_id,
    )
}

/// What the playback's queue plays from.
#[cfg(any(test, feature = "testing"))]
pub fn queue_source(
    db: &impl crate::DbAccess,
    playback_db_id: DbId,
) -> anyhow::Result<Option<super::playbacks::QueueSource>> {
    Ok(super::playbacks::get_by_id(db, playback_db_id)?
        .and_then(|playback| playback.queue()?.source.clone()))
}
