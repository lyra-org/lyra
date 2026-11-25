// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::time::{
    SystemTime,
    UNIX_EPOCH,
};

use agdb::{
    DbAny,
    DbId,
};
use serde::Deserialize;

use crate::services::auth::Principal;
use lyra_db::lyrics::{
    LineInput,
    LyricsDetail,
    LyricsInput,
    WordInput,
};

pub(crate) const LYRICS_UPLOAD_MAX_BYTES: usize = 64 * 1024;

#[derive(Debug, thiserror::Error)]
pub(crate) enum LyricsUploadError {
    #[error("{0}")]
    BadRequest(String),
    #[error("{0}")]
    NotFound(String),
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

#[derive(Deserialize)]
struct LyricsJsonRequest {
    language: String,
    plain_text: String,
    #[serde(default)]
    lines: Vec<LyricsLineRequest>,
}

#[derive(Deserialize)]
struct LyricsLineRequest {
    ts_ms: u64,
    text: String,
    #[serde(default)]
    words: Vec<LyricsWordRequest>,
}

#[derive(Deserialize)]
struct LyricsWordRequest {
    ts_ms: u64,
    char_start: u32,
    char_end: u32,
}

impl LyricsJsonRequest {
    fn into_input(self, now_ms: u64) -> Result<LyricsInput, LyricsUploadError> {
        Ok(LyricsInput {
            language: self.language,
            plain_text: self.plain_text,
            lines: self
                .lines
                .into_iter()
                .map(|line| LineInput {
                    ts_ms: line.ts_ms,
                    text: line.text,
                    words: line
                        .words
                        .into_iter()
                        .map(|word| WordInput {
                            ts_ms: word.ts_ms,
                            char_start: word.char_start,
                            char_end: word.char_end,
                        })
                        .collect(),
                })
                .collect(),
            last_checked_at_ms: now_ms,
        })
    }
}

pub(crate) fn now_ms() -> Result<u64, LyricsUploadError> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| LyricsUploadError::BadRequest("system clock is before unix epoch".into()))?;
    Ok(now.as_millis() as u64)
}

pub(crate) fn input_from_upload(
    content_type: &str,
    body: &[u8],
    language: Option<String>,
    now_ms: u64,
) -> Result<LyricsInput, LyricsUploadError> {
    if body.len() > LYRICS_UPLOAD_MAX_BYTES {
        return Err(LyricsUploadError::BadRequest(format!(
            "lyrics upload exceeds maximum {LYRICS_UPLOAD_MAX_BYTES} bytes"
        )));
    }

    match content_type {
        "application/json" => serde_json::from_slice::<LyricsJsonRequest>(body)
            .map_err(|err| LyricsUploadError::BadRequest(format!("invalid lyrics JSON: {err}")))?
            .into_input(now_ms),
        "application/lrc" | "text/x-lrc" => {
            let text = std::str::from_utf8(body).map_err(|_| {
                LyricsUploadError::BadRequest("LRC upload must be valid UTF-8".into())
            })?;
            lrc_to_input(text, language.unwrap_or_else(|| "und".to_string()), now_ms)
        }
        "text/plain" => {
            let text = std::str::from_utf8(body).map_err(|_| {
                LyricsUploadError::BadRequest("plain lyrics upload must be valid UTF-8".into())
            })?;
            Ok(plain_text_to_input(
                text,
                language.unwrap_or_else(|| "und".to_string()),
                now_ms,
            ))
        }
        other => Err(LyricsUploadError::BadRequest(format!(
            "unsupported lyrics Content-Type: {other}. Supported: application/json, application/lrc, text/x-lrc, text/plain"
        ))),
    }
}

pub(crate) fn upsert_plugin_lyrics(
    db: &mut DbAny,
    track_db_id: DbId,
    input: LyricsInput,
    lyrics_id: String,
    provider_id: &str,
) -> Result<DbId, LyricsUploadError> {
    let track = lyra_db::tracks::get_by_id(db, track_db_id)?.ok_or_else(|| {
        LyricsUploadError::NotFound(format!("Track not found: {}", track_db_id.0))
    })?;
    lyra_db::lyrics::upsert_from_plugin(
        db,
        track_db_id,
        input,
        lyrics_id,
        provider_id,
        track.duration_ms,
    )
    .map_err(|err| LyricsUploadError::BadRequest(err.to_string()))
}

pub(crate) fn delete_personal_lyrics_for_track_by_db_id(
    db: &mut DbAny,
    track_db_id: DbId,
    owner: &Principal,
) -> Result<bool, LyricsUploadError> {
    let owner_db_id = owner.require(db).map_err(anyhow::Error::from)?;
    if lyra_db::tracks::get_by_id(db, track_db_id)?.is_none() {
        return Ok(false);
    }
    lyra_db::lyrics::delete_personal(db, track_db_id, owner_db_id).map_err(Into::into)
}

/// Returns whether the track had any lyrics.
pub(crate) fn delete_all_lyrics_for_track(
    db: &mut DbAny,
    track_db_id: DbId,
) -> Result<bool, LyricsUploadError> {
    Ok(lyra_db::lyrics::delete_for_track(db, track_db_id)?)
}

pub(crate) fn upsert_personal_lyrics_by_db_id(
    db: &mut DbAny,
    track_db_id: DbId,
    expected_track_public_id: &str,
    owner: &Principal,
    input: LyricsInput,
) -> Result<LyricsDetail, LyricsUploadError> {
    let owner_db_id = owner.require(db).map_err(anyhow::Error::from)?;
    let track = lyra_db::tracks::get_by_id(db, track_db_id)?.ok_or_else(|| {
        LyricsUploadError::NotFound(format!("Track not found: {expected_track_public_id}"))
    })?;
    if track.id != expected_track_public_id {
        return Err(LyricsUploadError::NotFound(format!(
            "Track not found: {expected_track_public_id}"
        )));
    }

    let lyrics_db_id =
        lyra_db::lyrics::upsert_personal(db, track_db_id, input, owner_db_id, track.duration_ms)
            .map_err(|err| LyricsUploadError::BadRequest(err.to_string()))?;
    lyra_db::lyrics::get_detail(db, lyrics_db_id)?
        .ok_or_else(|| LyricsUploadError::NotFound("lyrics not found after upsert".to_string()))
}

pub(crate) fn upsert_shared_lyrics_by_db_id(
    db: &mut DbAny,
    track_db_id: DbId,
    input: LyricsInput,
) -> Result<LyricsDetail, LyricsUploadError> {
    let track = lyra_db::tracks::get_by_id(db, track_db_id)?.ok_or_else(|| {
        LyricsUploadError::NotFound(format!("Track not found: {}", track_db_id.0))
    })?;
    let lyrics_db_id = lyra_db::lyrics::upsert_shared(db, track_db_id, input, track.duration_ms)
        .map_err(|err| LyricsUploadError::BadRequest(err.to_string()))?;
    lyra_db::lyrics::get_detail(db, lyrics_db_id)?
        .ok_or_else(|| LyricsUploadError::NotFound("lyrics not found after upsert".to_string()))
}

pub(crate) fn delete_shared_lyrics_for_track_by_db_id(
    db: &mut DbAny,
    track_db_id: DbId,
) -> Result<bool, LyricsUploadError> {
    lyra_db::tracks::get_by_id(db, track_db_id)?.ok_or_else(|| {
        LyricsUploadError::NotFound(format!("Track not found: {}", track_db_id.0))
    })?;
    lyra_db::lyrics::delete_shared(db, track_db_id).map_err(Into::into)
}

fn plain_text_to_input(contents: &str, language: String, now_ms: u64) -> LyricsInput {
    LyricsInput {
        language,
        plain_text: contents.to_string(),
        lines: Vec::new(),
        last_checked_at_ms: now_ms,
    }
}

/// Parse LRC text into a `LyricsInput`, as [`super::lrc::parse`] reads it.
pub(crate) fn lrc_to_input(
    contents: &str,
    language: String,
    now_ms: u64,
) -> Result<LyricsInput, LyricsUploadError> {
    let lines = super::lrc::parse(contents).map_err(LyricsUploadError::BadRequest)?;
    Ok(LyricsInput {
        language,
        plain_text: super::lrc::plain_text(&lines),
        lines,
        last_checked_at_ms: now_ms,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn create_principal(db: &mut DbAny, username: &str) -> anyhow::Result<Principal> {
        let user_db_id = lyra_db::test_db::insert_user(db, username)?;
        Ok(Principal::for_user(
            db,
            user_db_id,
            Vec::new(),
            Default::default(),
        ))
    }

    #[test]
    fn lrc_to_input_ignores_metadata_and_sorts_lines() {
        let input = lrc_to_input(
            "[ar:artist]\n[00:03.00]third\n[00:01.00]first\n[00:02.00]second",
            "eng".to_string(),
            42,
        )
        .unwrap();

        assert_eq!(input.language, "eng");
        assert_eq!(input.last_checked_at_ms, 42);
        assert_eq!(input.plain_text, "first\nsecond\nthird");
        assert_eq!(
            input
                .lines
                .iter()
                .map(|line| line.ts_ms)
                .collect::<Vec<_>>(),
            vec![1_000, 2_000, 3_000]
        );
    }

    #[test]
    fn lrc_to_input_rejects_non_timestamped_lyrics() {
        assert!(lrc_to_input("plain lyric line", "und".to_string(), 0).is_err());
    }

    #[test]
    fn lrc_to_input_threads_word_cues_into_each_line() {
        let input = lrc_to_input(
            "[00:01.00]<00:01.00>Hello <00:01.50>world<00:02.00>",
            "eng".to_string(),
            0,
        )
        .unwrap();

        assert_eq!(input.lines.len(), 1);
        let line = &input.lines[0];
        assert_eq!(line.ts_ms, 1_000);
        assert_eq!(line.text, "Hello world");
        assert_eq!(line.words.len(), 2);
        assert_eq!(line.words[0].ts_ms, 1_000);
        assert_eq!(line.words[1].ts_ms, 1_500);
        assert_eq!(input.plain_text, "Hello world");
    }

    #[test]
    fn an_upload_ending_in_a_word_cue_is_stored() -> anyhow::Result<()> {
        let mut db = lyra_db::test_db::new_test_db()?;
        let track_id = lyra_db::fixtures::insert_track(&mut db, "song")?;
        let input = input_from_upload(
            "application/lrc",
            b"[00:01.00]<00:01.00>Hello <00:01.50>world<00:02.00>",
            None,
            1,
        )
        .map_err(|err| anyhow::anyhow!("{err}"))?;

        let detail = lyra_db::lyrics::upsert_shared(&mut db, track_id, input, Some(10_000))
            .and_then(|id| lyra_db::lyrics::get_detail(&db, id))?
            .expect("stored");

        assert_eq!(detail.lines[0].words.len(), 2);
        Ok(())
    }

    #[test]
    fn lrc_to_input_clones_words_for_repeated_line_timestamps() {
        let input =
            lrc_to_input("[00:01.00][00:02.00]<00:00.10>Hello", "eng".to_string(), 0).unwrap();

        assert_eq!(input.lines.len(), 2);
        for line in &input.lines {
            assert_eq!(line.text, "Hello");
            assert_eq!(line.words.len(), 1);
            assert_eq!(line.words[0].ts_ms, 100);
        }
    }

    #[test]
    fn text_plain_upload_stores_non_timestamped_plain_text() {
        let input = input_from_upload(
            "text/plain",
            b"[00:01.00]not lrc\nplain lyric line",
            Some("ENG".to_string()),
            42,
        )
        .unwrap();

        assert_eq!(input.language, "ENG");
        assert_eq!(input.last_checked_at_ms, 42);
        assert_eq!(input.plain_text, "[00:01.00]not lrc\nplain lyric line");
        assert!(input.lines.is_empty());
    }

    #[test]
    fn personal_delete_is_owner_scoped_without_an_access_check() -> anyhow::Result<()> {
        let mut db = lyra_db::test_db::new_test_db()?;
        let track_id = lyra_db::fixtures::insert_track(&mut db, "song")?;
        let alice_input = plain_text_to_input("alice", "eng".to_string(), 1);
        let bob_input = plain_text_to_input("bob", "eng".to_string(), 2);
        let track_public_id = lyra_db::tracks::get_by_id(&db, track_id)?.unwrap().id;
        let alice = create_principal(&mut db, "alice")?;
        let bob = create_principal(&mut db, "bob")?;
        upsert_personal_lyrics_by_db_id(&mut db, track_id, &track_public_id, &alice, alice_input)?;
        upsert_personal_lyrics_by_db_id(&mut db, track_id, &track_public_id, &bob, bob_input)?;

        assert!(delete_personal_lyrics_for_track_by_db_id(
            &mut db, track_id, &alice
        )?);
        assert!(!delete_personal_lyrics_for_track_by_db_id(
            &mut db, track_id, &alice
        )?);
        assert!(!delete_personal_lyrics_for_track_by_db_id(
            &mut db,
            DbId(999_999),
            &alice
        )?);
        let bob_db_id = bob.require(&db)?;
        assert!(!delete_personal_lyrics_for_track_by_db_id(
            &mut db, bob_db_id, &alice
        )?);
        let rows = lyra_db::lyrics::get_visible_for_track(&db, track_id, Some(bob_db_id))?;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].plain_text, "bob");
        assert!(lyra_db::lyrics::find_personal(&db, track_id, bob_db_id)?.is_some());
        Ok(())
    }

    #[test]
    fn personal_upsert_rejects_a_reused_track_db_id() -> anyhow::Result<()> {
        let mut db = lyra_db::test_db::new_test_db()?;
        let track_db_id = lyra_db::fixtures::insert_track(&mut db, "original")?;
        let original = lyra_db::tracks::get_by_id(&db, track_db_id)?.expect("original track");
        let original_public_id = original.id.clone();
        let mut replacement = original;
        replacement.db_id = None;
        replacement.id = "replacement-track-public-id".to_string();
        replacement.track_title = "replacement".to_string();

        let alice = create_principal(&mut db, "alice")?;
        db.exec_mut(agdb::QueryBuilder::remove().ids(track_db_id).query())?;
        let replacement_db_id = db
            .exec_mut(agdb::QueryBuilder::insert().element(&replacement).query())?
            .ids()[0];
        assert_eq!(replacement_db_id, track_db_id);

        let error = upsert_personal_lyrics_by_db_id(
            &mut db,
            track_db_id,
            &original_public_id,
            &alice,
            plain_text_to_input("stale", "eng".to_string(), 1),
        )
        .expect_err("stale public ID must reject the replacement track");
        assert!(matches!(error, LyricsUploadError::NotFound(_)));
        assert!(lyra_db::lyrics::find_personal(&db, track_db_id, alice.require(&db)?)?.is_none());
        Ok(())
    }

    fn is_stale_principal(error: &LyricsUploadError) -> bool {
        matches!(
            error,
            LyricsUploadError::Internal(error)
                if matches!(
                    error.downcast_ref::<crate::services::auth::AuthError>(),
                    Some(crate::services::auth::AuthError::InvalidBearerCredential)
                )
        )
    }

    #[test]
    fn stale_principal_cannot_touch_lyrics_of_a_user_with_its_recycled_db_id() -> anyhow::Result<()>
    {
        let mut db = lyra_db::test_db::new_test_db()?;
        let track_id = lyra_db::fixtures::insert_track(&mut db, "song")?;
        let track_public_id = lyra_db::tracks::get_by_id(&db, track_id)?.unwrap().id;
        let stale = create_principal(&mut db, "deleted")?;
        let stale_db_id = stale.require(&db)?;
        lyra_db::users::delete_user(&mut db, stale_db_id)?;
        let current = create_principal(&mut db, "current")?;
        assert_eq!(current.require(&db)?, stale_db_id, "agdb reuses freed ids");
        upsert_personal_lyrics_by_db_id(
            &mut db,
            track_id,
            &track_public_id,
            &current,
            plain_text_to_input("current", "eng".to_string(), 1),
        )?;

        assert!(super::super::visible_for_track(&db, track_id, Some(&stale)).is_err());
        let error = upsert_personal_lyrics_by_db_id(
            &mut db,
            track_id,
            &track_public_id,
            &stale,
            plain_text_to_input("overwritten", "eng".to_string(), 2),
        )
        .expect_err("stale principal must not write personal lyrics");
        assert!(is_stale_principal(&error), "got {error:?}");
        let error = delete_personal_lyrics_for_track_by_db_id(&mut db, track_id, &stale)
            .expect_err("stale principal must not delete personal lyrics");
        assert!(is_stale_principal(&error), "got {error:?}");

        let visible = super::super::visible_for_track(&db, track_id, Some(&current))?;
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].plain_text, "current");
        Ok(())
    }
}
