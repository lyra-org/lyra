// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Lyrics provider dispatcher. A provider answers with what its service has; which candidate
//! fits the track and when the provider is asked again are decided here.

use lyra_db::DbAccess;

use std::{
    sync::Arc,
    time::Duration,
};

use agdb::DbId;
use anyhow::{
    Context,
    Result,
    bail,
};
use tokio_util::sync::CancellationToken;

use crate::{
    services::STATE,
    services::metadata::lyrics::{
        lrc,
        pause::Pause,
        retry,
        scorer::{
            self,
            LocalTrackContext,
            LyricsHandlerCandidate,
            ScoreInput,
        },
        selection,
        upload,
    },
    services::plugin_dispatch::{
        MetadataRefreshRequest,
        RuntimeCalls,
        TransitionWait,
        call_metadata_handler,
    },
    services::providers::{
        ExternalIdsByScheme,
        IdSchemes,
        LyricsInFlight,
        LyricsInFlightKey,
        ProviderCallStage,
        ProviderLookup,
        ProviderLyricsSpec,
        ProviderRequireSpec,
        active_providers,
        id_schemes,
        lyrics_in_flight,
        provider_registry,
        requirements_match_with,
        with_provider_call,
    },
};
use lyra_db::{
    external_ids::ExternalId,
    lyrics::{
        LyricsInput,
        lookups::{
            self,
            LookupAnswer,
        },
    },
    roots::{
        self,
        Root,
    },
};

/// The most candidates a hit may carry.
pub(crate) const MAX_CANDIDATES: usize = 20;
pub(crate) const DEFAULT_HANDLER_TIMEOUT: Duration = Duration::from_secs(15);
pub(crate) const MAX_CONCURRENT_DISPATCHES: usize = 4;

/// What a provider is told about a track.
#[derive(Clone, Debug, serde::Serialize)]
struct LyricsTrackContext {
    track_id: String,
    track_name: String,
    artist_name: String,
    album_name: Option<String>,
    duration_ms: Option<u64>,
    external_ids: ExternalIdsByScheme,
    force_refresh: bool,
}

/// The stored facts a track's lyrics are looked up by.
#[derive(Clone, Debug)]
struct LookupInputs {
    track_name: String,
    artist_name: String,
    album_name: Option<String>,
    duration_ms: Option<u64>,
    external_ids: Vec<ExternalId>,
}

impl LookupInputs {
    fn read(db: &impl DbAccess, track_db_id: DbId, track: &lyra_db::Track) -> Result<Self> {
        let artist_name = lyra_db::artists::get(db, track_db_id)?
            .iter()
            .map(|artist| artist.artist_name.trim())
            .find(|name| !name.is_empty())
            .unwrap_or_default()
            .to_string();
        let album_name = lyra_db::releases::get_by_track(db, track_db_id)?
            .into_iter()
            .next()
            .map(|release| release.release_title);
        Ok(Self {
            track_name: track.track_title.clone(),
            artist_name,
            album_name,
            duration_ms: track.duration_ms,
            external_ids: lyra_db::external_ids::get_for_entity(db, track_db_id)?,
        })
    }

    /// Changes whenever one of the facts does. IDs count as stored, not as the schemes a provider
    /// is told them by: those come and go with the plugins that register them. A mark that a
    /// provider found no match isn't an ID.
    fn fingerprint(&self) -> Result<String> {
        let mut external_ids: Vec<_> = self
            .external_ids
            .iter()
            .filter(|id| !id.id_value.is_empty())
            .map(|id| (&id.provider_id, &id.id_type, &id.id_value, id.source))
            .collect();
        external_ids.sort_unstable_by_key(|&(provider_id, id_type, value, _)| {
            (provider_id, id_type, value)
        });
        let facts = serde_json::to_vec(&(
            &self.track_name,
            &self.artist_name,
            &self.album_name,
            self.duration_ms,
            external_ids,
        ))?;
        Ok(blake3::hash(&facts).to_hex().to_string())
    }
}

/// Closed kind set. Anything else surfaces as a Lua error.
#[derive(Clone, Debug)]
enum LyricsHandlerResult {
    Answer(LyricsAnswer),
    RateLimited { retry_after_ms: Option<u64> },
}

/// What a provider says its service has for a track.
#[derive(Clone, Debug)]
enum LyricsAnswer {
    /// From one to [`MAX_CANDIDATES`] candidates.
    Hit {
        candidates: Vec<LyricsHandlerCandidate>,
    },
    Miss {
        retry_after_ms: Option<u64>,
    },
    Instrumental {
        retry_after_ms: Option<u64>,
    },
}

fn parse_handler_result(value: serde_json::Value) -> Result<LyricsHandlerResult> {
    let serde_json::Value::Object(mut object) = value else {
        bail!("provider:lyrics handler must return a table/object");
    };
    let kind = object
        .remove("kind")
        .and_then(|value| value.as_str().map(str::to_string))
        .ok_or_else(|| {
            anyhow::anyhow!("provider:lyrics handler return is missing string 'kind'")
        })?;

    match kind.as_str() {
        "hit" => {
            let candidates = object
                .remove("candidates")
                .ok_or_else(|| anyhow::anyhow!("provider:lyrics 'hit' requires candidates"))?;
            let candidates: Vec<LyricsHandlerCandidate> = serde_json::from_value(candidates)
                .map_err(|err| {
                    anyhow::anyhow!(
                        "provider:lyrics 'hit' candidates did not match LyricsHandlerCandidate: {err}"
                    )
                })?;
            if candidates.is_empty() {
                bail!("provider:lyrics 'hit' must include at least one candidate");
            }
            if candidates.len() > MAX_CANDIDATES {
                bail!("provider:lyrics 'hit' may include at most {MAX_CANDIDATES} candidates");
            }
            Ok(LyricsHandlerResult::Answer(LyricsAnswer::Hit {
                candidates,
            }))
        }
        "miss" => Ok(LyricsHandlerResult::Answer(LyricsAnswer::Miss {
            retry_after_ms: take_retry_after_ms(&mut object, &kind)?,
        })),
        "instrumental" => Ok(LyricsHandlerResult::Answer(LyricsAnswer::Instrumental {
            retry_after_ms: take_retry_after_ms(&mut object, &kind)?,
        })),
        "rate_limited" => Ok(LyricsHandlerResult::RateLimited {
            retry_after_ms: take_retry_after_ms(&mut object, &kind)?,
        }),
        other => bail!(
            "provider:lyrics handler 'kind' must be one of 'hit', 'miss', 'instrumental', 'rate_limited' (got '{other}')"
        ),
    }
}

fn take_retry_after_ms(
    object: &mut serde_json::Map<String, serde_json::Value>,
    kind: &str,
) -> Result<Option<u64>> {
    let Some(value) = object
        .remove("retry_after_ms")
        .filter(|value| !value.is_null())
    else {
        return Ok(None);
    };
    let Some(ms) = value.as_u64() else {
        bail!(
            "provider:lyrics '{kind}' retry_after_ms must be a non-negative integer when set, got {value}"
        );
    };
    Ok(Some(ms))
}

struct InFlightGuard {
    in_flight: LyricsInFlight,
    key: LyricsInFlightKey,
}

impl InFlightGuard {
    fn try_acquire(track_db_id: DbId, provider_id: &Arc<str>) -> Option<Self> {
        let in_flight = lyrics_in_flight();
        let key = (track_db_id.0, provider_id.clone());
        if !in_flight
            .lock()
            .expect("in-flight mutex poisoned")
            .insert(key.clone())
        {
            return None;
        }
        Some(Self { in_flight, key })
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if let Ok(mut set) = self.in_flight.lock() {
            set.remove(&self.key);
        }
    }
}

/// Spawns the handler's rescans, which end with its cancel token: one at the start, then one after
/// each pause that left a lookup undone. The first waits for `published`, its own scope going
/// live: a rescan dispatches through the published scope, and the handler isn't there until then.
pub(crate) fn register_handler(
    registry: &mut crate::services::providers::ProviderRegistry,
    published: CancellationToken,
    provider_id: &str,
    spec: ProviderLyricsSpec,
) {
    let pause = spec.pause.clone();
    let Some(cancel) = registry.set_lyrics_handler(provider_id, spec) else {
        return;
    };

    let provider_id: Arc<str> = Arc::from(provider_id);
    tokio::spawn(async move {
        let rescans = async {
            published.cancelled().await;
            loop {
                if let Err(err) = rescan(&provider_id, cancel.clone()).await {
                    tracing::warn!(
                        provider = provider_id.as_ref(),
                        error = %err,
                        "lyrics rescan failed"
                    );
                }
                pause.catch_up_due().await;
            }
        };
        cancel.run_until_cancelled(rescans).await;
    });
}

/// The providers a dispatch could not finish for its track.
#[derive(Debug, Default)]
pub(crate) struct LyricsDispatchOutcome {
    pub(crate) failed: Vec<(Arc<str>, anyhow::Error)>,
    /// Skipped because a lookup for this track and provider was already running.
    pub(crate) in_progress: Vec<Arc<str>>,
    /// Refused by the provider's service for now, or skipped because it recently refused another
    /// lookup.
    pub(crate) rate_limited: Vec<Arc<str>>,
}

impl LyricsDispatchOutcome {
    fn into_result(self) -> Result<()> {
        if self.failed.is_empty() {
            return Ok(());
        }
        let failures: Vec<String> = self
            .failed
            .iter()
            .map(|(provider_id, error)| format!("{provider_id}: {error:#}"))
            .collect();
        bail!("lyrics dispatch failed: {}", failures.join("; "));
    }
}

/// [`dispatch_for_track_identity`], failing when any provider failed.
pub(crate) async fn dispatch_for_track(
    track_db_id: DbId,
    force_refresh: bool,
    wait: TransitionWait,
) -> Result<()> {
    dispatch_for_track_identity(track_db_id, None, force_refresh, wait)
        .await?
        .into_result()
}

/// Run every matching handler of an active provider in provider order. Not
/// stop-on-first-hit — each gate-passing `Hit` writes a row; `selection.rs`
/// picks the winner. Unless `force_refresh`, a provider still waiting after a
/// lookup of the same inputs is left out; its handler isn't called.
pub(crate) async fn dispatch_for_track_identity(
    track_db_id: DbId,
    expected_public_id: Option<&str>,
    force_refresh: bool,
    wait: TransitionWait,
) -> Result<LyricsDispatchOutcome> {
    let mut outcome = LyricsDispatchOutcome::default();
    for provider_id in lyrics_provider_ids().await? {
        let asked = ask(
            &provider_id,
            track_db_id,
            expected_public_id,
            force_refresh,
            wait.clone(),
        )
        .await?;
        match asked {
            Asked::Done => {}
            Asked::Failed(error) => outcome.failed.push((provider_id, error)),
            Asked::InProgress => outcome.in_progress.push(provider_id),
            Asked::RateLimited(pause) => {
                pause.request_catch_up();
                outcome.rate_limited.push(provider_id);
            }
        }
    }

    Ok(outcome)
}

/// How asking one provider about a track went.
enum Asked {
    /// Its answer is dealt with, or there was nothing to ask it.
    Done,
    Failed(anyhow::Error),
    /// Another lookup for this track and provider is running.
    InProgress,
    /// The track is unasked until the pause ends.
    RateLimited(Arc<Pause>),
}

async fn ask(
    provider_id: &Arc<str>,
    track_db_id: DbId,
    expected_public_id: Option<&str>,
    force_refresh: bool,
    wait: TransitionWait,
) -> Result<Asked> {
    let Some(_guard) = InFlightGuard::try_acquire(track_db_id, provider_id) else {
        tracing::debug!(
            provider = provider_id.as_ref(),
            track_db_id = track_db_id.0,
            "lyrics dispatch deduped: another caller has this (track, provider) in flight"
        );
        return Ok(Asked::InProgress);
    };

    // Read under the guard, so a lookup that just ended counts, as do changes to the track since
    // the last provider's turn.
    let schemes = id_schemes().await;
    let now = upload::now_ms()?;
    let lookup = STATE.db.read(|db| -> Result<_> {
        let Some(lookup) = TrackLookup::read(db, &schemes, track_db_id, force_refresh)? else {
            return Ok(None);
        };
        let is_expected =
            expected_public_id.is_none_or(|expected| expected == lookup.context.track_id);
        let is_left_alone = !force_refresh && lookup.is_waiting(db, provider_id, now)?;
        Ok((is_expected && !is_left_alone).then_some(lookup))
    })?;
    let Some(lookup) = lookup else {
        return Ok(Asked::Done);
    };
    Ok(dispatch_one(wait, provider_id, &lookup)
        .await
        .unwrap_or_else(Asked::Failed))
}

/// The active providers with a lyrics handler, in provider order.
async fn lyrics_provider_ids() -> Result<Vec<Arc<str>>> {
    let providers = STATE.db.read(|db| active_providers(db))?;
    let registry = provider_registry().read_owned().await;
    Ok(providers
        .iter()
        .filter(|provider| registry.has_lyrics_handler(&provider.provider_id))
        .map(|provider| Arc::from(provider.provider_id.as_str()))
        .collect())
}

/// A track as one provider is asked about it.
struct TrackLookup {
    track_db_id: DbId,
    context: LyricsTrackContext,
    /// Fingerprint of the [`LookupInputs`] behind `context`.
    fingerprint: String,
    preferred_languages: Vec<String>,
    local: LocalTrackContext,
}

impl TrackLookup {
    fn read(
        db: &impl DbAccess,
        schemes: &IdSchemes,
        track_db_id: DbId,
        force_refresh: bool,
    ) -> Result<Option<Self>> {
        let Some(track) = lyra_db::tracks::get_by_id(db, track_db_id)? else {
            return Ok(None);
        };
        let inputs = LookupInputs::read(db, track_db_id, &track)?;
        // Library language stands in for a per-track language preference.
        let preferred_languages = lyra_db::libraries::get_for_entity(db, track_db_id)
            .unwrap_or_default()
            .into_iter()
            .filter_map(|library| library.language)
            .filter(|language| !language.trim().is_empty())
            .collect();
        Ok(Some(Self {
            track_db_id,
            fingerprint: inputs.fingerprint()?,
            preferred_languages,
            local: LocalTrackContext {
                track_title: inputs.track_name.clone(),
                artist_name: inputs.artist_name.clone(),
                duration_ms: inputs.duration_ms,
            },
            context: LyricsTrackContext {
                track_id: track.id,
                external_ids: schemes.resolve(&inputs.external_ids),
                track_name: inputs.track_name,
                artist_name: inputs.artist_name,
                album_name: inputs.album_name,
                duration_ms: inputs.duration_ms,
                force_refresh,
            },
        }))
    }

    /// Whether an answer about the lookup still is one about the track: its db id may have passed
    /// to another, or what it was looked up by may have changed.
    fn is_current(&self, db: &impl DbAccess) -> Result<bool> {
        let Some(track) = lyra_db::tracks::get_by_id(db, self.track_db_id)? else {
            return Ok(false);
        };
        Ok(track.id == self.context.track_id
            && LookupInputs::read(db, self.track_db_id, &track)?.fingerprint()? == self.fingerprint)
    }

    /// Whether the provider still waits after a lookup of the same inputs.
    fn is_waiting(&self, db: &impl DbAccess, provider_id: &str, now_ms: u64) -> Result<bool> {
        Ok(
            lookups::get(db, self.track_db_id, provider_id)?.is_some_and(|previous| {
                previous.inputs == self.fingerprint && retry::is_waiting(&previous, now_ms)
            }),
        )
    }
}

/// What came of a provider's turn.
enum Turn {
    /// With the cancel token of the spec that answered.
    Answered(LyricsAnswer, CancellationToken),
    Unasked,
    RateLimited(Arc<Pause>),
}

/// Calls the handler registered when the provider's turn comes, unless it is paused, then records
/// its answer. The spec's cancel token ends the call, and the recording after it, when the spec is
/// replaced or torn down.
async fn dispatch_one(
    wait: TransitionWait,
    provider_id: &str,
    lookup: &TrackLookup,
) -> Result<Asked> {
    let track_db_id = lookup.track_db_id;
    let turn = with_provider_call(
        provider_id,
        ProviderCallStage::Lyrics,
        wait,
        |registry| {
            let spec = registry.get_lyrics_handler(provider_id)?;
            Some(if !require_matches(&lookup.context, &spec.require) {
                ProviderLookup::Answer(Turn::Unasked)
            } else if spec.pause.is_on() {
                ProviderLookup::Answer(Turn::RateLimited(spec.pause.clone()))
            } else {
                ProviderLookup::Call(spec.clone())
            })
        },
        |spec, calls| async move {
            let result = unless_cancelled(
                &spec.cancel,
                provider_id,
                track_db_id,
                call_lyrics_handler(&calls, &spec, lookup),
            )
            .await
            .transpose()?
            .flatten();
            Ok(match result {
                None => Turn::Unasked,
                Some(LyricsHandlerResult::Answer(answer)) => Turn::Answered(answer, spec.cancel),
                Some(LyricsHandlerResult::RateLimited { retry_after_ms }) => {
                    // Begun while the provider's calls still wait their turn, so the next one
                    // finds it.
                    let pause = spec.pause.begin(retry_after_ms);
                    tracing::info!(
                        provider = provider_id,
                        pause_ms = pause.as_millis() as u64,
                        "lyrics lookups paused: rate limited"
                    );
                    Turn::RateLimited(spec.pause)
                }
            })
        },
    )
    .await;
    let (answer, cancel) = match turn {
        Ok(Turn::Answered(answer, cancel)) => (answer, cancel),
        Ok(Turn::Unasked) => return Ok(Asked::Done),
        Ok(Turn::RateLimited(pause)) => return Ok(Asked::RateLimited(pause)),
        // Enumerated with a handler, so a lookup that finds none now leaves this track unasked.
        Err(error) => return Err(error.into()),
    };

    unless_cancelled(
        &cancel,
        provider_id,
        track_db_id,
        record_answer(provider_id, answer, lookup),
    )
    .await
    .unwrap_or(Ok(()))?;
    Ok(Asked::Done)
}

async fn unless_cancelled<T>(
    cancel: &CancellationToken,
    provider_id: &str,
    track_db_id: DbId,
    work: impl std::future::Future<Output = T>,
) -> Option<T> {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => {
            tracing::debug!(
                provider = provider_id,
                track_db_id = track_db_id.0,
                "lyrics dispatch cancelled before completion"
            );
            None
        }
        output = work => Some(output),
    }
}

async fn call_lyrics_handler<C: RuntimeCalls>(
    calls: &C,
    spec: &ProviderLyricsSpec,
    lookup: &TrackLookup,
) -> Result<Option<LyricsHandlerResult>> {
    let timeout = if spec.timeout.is_zero() {
        DEFAULT_HANDLER_TIMEOUT
    } else {
        spec.timeout
    };
    if !STATE.db.read(|db| lookup.is_current(db))? {
        return Ok(None);
    }
    let request = MetadataRefreshRequest {
        handler: spec.handler,
        context: serde_json::to_value(&lookup.context)?,
        timeout,
        until_settled: Default::default(),
    };
    let result = call_metadata_handler(calls, "lyrics handler", request).await?;
    let value = result
        .values
        .into_iter()
        .next()
        .context("lyrics handler returned no value")?;
    parse_handler_result(value).map(Some)
}

/// Stores the lyrics a hit brings, or, for [`retry`], that the provider had none to store.
async fn record_answer(
    provider_id: &str,
    answer: LyricsAnswer,
    lookup: &TrackLookup,
) -> Result<()> {
    let track_db_id = lookup.track_db_id;
    match answer {
        LyricsAnswer::Hit { candidates } => match choose(lookup, &candidates)? {
            Choice::Candidate(id, input) => record_hit(provider_id, lookup, id, input).await,
            Choice::NoneFits => {
                tracing::debug!(
                    provider = provider_id,
                    track_db_id = track_db_id.0,
                    "lyrics handler hit has no fitting candidate with words; dropped"
                );
                record_nothing(provider_id, lookup, LookupAnswer::NothingUsable, None).await
            }
            Choice::NoneStorable(error) => {
                record_nothing(provider_id, lookup, LookupAnswer::NothingUsable, None).await?;
                Err(error.context("lyrics handler hit has no candidate that can be stored"))
            }
        },
        LyricsAnswer::Miss { retry_after_ms } => {
            tracing::trace!(
                provider = provider_id,
                track_db_id = track_db_id.0,
                "lyrics handler miss"
            );
            record_nothing(
                provider_id,
                lookup,
                LookupAnswer::NothingUsable,
                retry_after_ms,
            )
            .await
        }
        LyricsAnswer::Instrumental { retry_after_ms } => {
            tracing::trace!(
                provider = provider_id,
                track_db_id = track_db_id.0,
                "lyrics handler reports instrumental"
            );
            record_nothing(
                provider_id,
                lookup,
                LookupAnswer::Instrumental,
                retry_after_ms,
            )
            .await
        }
    }
}

enum Choice {
    /// The provider's id for the lyrics, and the lyrics.
    Candidate(String, LyricsInput),
    /// No candidate with words passes the scorer's gates.
    NoneFits,
    /// Some pass, but each is malformed; why the best one is.
    NoneStorable(anyhow::Error),
}

/// The best candidate for the track that can be stored.
fn choose(lookup: &TrackLookup, candidates: &[LyricsHandlerCandidate]) -> Result<Choice> {
    let now = upload::now_ms()?;
    let ranked = scorer::rank(ScoreInput {
        local_track: &lookup.local,
        candidates,
        preferred_languages: &lookup.preferred_languages,
    });
    let mut malformed = None;
    for ranked in ranked {
        let candidate = ranked.candidate;
        if candidate.lyrics.is_blank() {
            continue;
        }
        let checked =
            candidate
                .lyrics
                .clone()
                .into_lyrics_input(now)
                .and_then(|(id, mut input)| {
                    if !ranked.length_matches {
                        drop_times(&mut input);
                    } else if let Some(duration_ms) = lookup.local.duration_ms {
                        pull_in_late_times(&mut input, duration_ms);
                    }
                    lyra_db::lyrics::ensure_storable(&input, lookup.local.duration_ms)?;
                    Ok((id, input))
                });
        match checked {
            Ok((id, input)) => return Ok(Choice::Candidate(id, input)),
            Err(error) => {
                malformed.get_or_insert(error);
            }
        }
    }
    Ok(malformed.map_or(Choice::NoneFits, Choice::NoneStorable))
}

/// Leaves the words alone, taken from the lines when the plain text has none.
fn drop_times(input: &mut LyricsInput) {
    if input.plain_text.trim().is_empty() {
        input.plain_text = lrc::plain_text(&input.lines);
    }
    input.lines.clear();
}

/// Moves times past the track's end to it, as far past as a fitting candidate may be longer than
/// the track. Times beyond that aren't of a version that fits.
fn pull_in_late_times(input: &mut LyricsInput, duration_ms: u64) {
    let latest = duration_ms.saturating_add(scorer::DURATION_DELTA_MS_MAX);
    let pull_in = |ts_ms: &mut u64| {
        if *ts_ms <= latest {
            *ts_ms = (*ts_ms).min(duration_ms);
        }
    };
    for line in &mut input.lines {
        pull_in(&mut line.ts_ms);
        for word in &mut line.words {
            pull_in(&mut word.ts_ms);
        }
    }
}

async fn record_hit(
    provider_id: &str,
    lookup: &TrackLookup,
    lyrics_id: String,
    lyrics_input: LyricsInput,
) -> Result<()> {
    let track_db_id = lookup.track_db_id;
    write_for_track(provider_id, lookup, |db| {
        upload::upsert_plugin_lyrics(db, track_db_id, lyrics_input, lyrics_id, provider_id)
            .map_err(|err| anyhow::anyhow!("upsert_plugin_lyrics failed: {err}"))?;
        lookups::remove(db, track_db_id, provider_id)
    })
    .await
}

async fn record_nothing(
    provider_id: &str,
    lookup: &TrackLookup,
    answer: LookupAnswer,
    retry_after_ms: Option<u64>,
) -> Result<()> {
    let track_db_id = lookup.track_db_id;
    let now = upload::now_ms()?;
    write_for_track(provider_id, lookup, |db| {
        let previous = lookups::get(db, track_db_id, provider_id)?;
        let next = retry::next_lookup(
            previous.as_ref(),
            provider_id,
            &lookup.fingerprint,
            answer,
            retry_after_ms,
            now,
        );
        lookups::set(db, track_db_id, next)
    })
    .await
}

/// Writes what a lookup brought, unless its track is gone or looked up by something else by now.
async fn write_for_track(
    provider_id: &str,
    lookup: &TrackLookup,
    write: impl FnOnce(&mut lyra_db::OutsideCatalogWrite<'_, '_>) -> Result<()>,
) -> Result<()> {
    STATE
        .db
        .write_outside_catalog(|db| {
            if !lookup.is_current(db)? {
                tracing::debug!(
                    provider = provider_id,
                    track_db_id = lookup.track_db_id.0,
                    track_public_id = lookup.context.track_id,
                    "lyrics handler result dropped: the track changed during dispatch"
                );
                return Ok(());
            }
            write(db)
        })
        .await
}

fn require_matches(context: &LyricsTrackContext, require: &ProviderRequireSpec) -> bool {
    requirements_match_with(require, |path| context_path_present(context, path))
}

fn context_path_present(context: &LyricsTrackContext, path: &str) -> bool {
    let mut parts = path.split('.');
    let head = match parts.next() {
        Some(h) => h,
        None => return false,
    };
    match head {
        "track_name" => !context.track_name.trim().is_empty() && parts.next().is_none(),
        "artist_name" => !context.artist_name.trim().is_empty() && parts.next().is_none(),
        "album_name" => {
            context
                .album_name
                .as_deref()
                .is_some_and(|s| !s.trim().is_empty())
                && parts.next().is_none()
        }
        "duration_ms" => context.duration_ms.is_some() && parts.next().is_none(),
        "external_ids" => match parts.next() {
            None => !context.external_ids.is_empty(),
            Some(scheme) => parts.next().is_none() && context.external_ids.contains_key(scheme),
        },
        _ => false,
    }
}

/// Whether the track has lyrics a rescan leaves alone: manual or provider ones, or local ones
/// with meaningful synced lines. Plain local text still asks the providers.
fn has_lyrics(
    db: &impl DbAccess,
    track_db_id: DbId,
    providers: &crate::services::providers::ActiveProviders,
    duration_ms: Option<u64>,
) -> Result<bool> {
    let mut candidates = selection::visible_for_track(db, track_db_id, None)?;
    candidates.retain(|lyrics| {
        lyrics.kind != lyra_db::lyrics::LyricsKind::Local
            || selection::has_meaningful_synced(lyrics, duration_ms)
    });
    let ranking = selection::Ranking::default();
    Ok(selection::pick_preferred(&candidates, providers, ranking, duration_ms).is_some())
}

/// Whether the provider still waits after a lookup of the track as it is now.
fn is_waiting(
    db: &impl DbAccess,
    provider_id: &str,
    track_db_id: DbId,
    track: &lyra_db::Track,
    now_ms: u64,
) -> Result<bool> {
    let previous = lookups::get(db, track_db_id, provider_id)?
        .filter(|previous| retry::is_waiting(previous, now_ms));
    let Some(previous) = previous else {
        return Ok(false);
    };
    Ok(LookupInputs::read(db, track_db_id, track)?.fingerprint()? == previous.inputs)
}

/// The tracks a rescan asks the provider about, with their public ids: those without lyrics that
/// it doesn't wait on. None once `cancel` ends the read.
fn tracks_to_ask(
    db: &impl DbAccess,
    provider_id: &str,
    now_ms: u64,
    cancel: &CancellationToken,
) -> Result<Vec<(DbId, String)>> {
    let tracks: Vec<lyra_db::Track> = roots::members(db, Root::Tracks)?;
    let providers = active_providers(db)?;
    let mut to_ask = Vec::new();
    for track in tracks {
        if cancel.is_cancelled() {
            return Ok(Vec::new());
        }
        let Some(track_db_id) = track.db_id.clone().map(DbId::from) else {
            continue;
        };
        if has_lyrics(db, track_db_id, &providers, track.duration_ms)?
            || is_waiting(db, provider_id, track_db_id, &track, now_ms)?
        {
            continue;
        }
        to_ask.push((track_db_id, track.id));
    }
    Ok(to_ask)
}

/// Asks the provider about the tracks of [`tracks_to_ask`] while it is enabled, sitting out its
/// pauses. `cancel` ends the reads and waits before a lookup.
async fn rescan(provider_id: &Arc<str>, cancel: CancellationToken) -> Result<()> {
    if !lyrics_provider_ids().await?.contains(provider_id) {
        return Ok(());
    }
    // Reads every track of the server, off the async workers.
    let tracks = tokio::task::spawn_blocking({
        let (db, cancel, now) = (STATE.db.get(), cancel.clone(), upload::now_ms()?);
        let provider_id = provider_id.clone();
        move || db.read(|db| tracks_to_ask(db, &provider_id, now, &cancel))
    })
    .await
    .context("reading the tracks to rescan panicked")??;

    for (track_db_id, track_public_id) in tracks {
        loop {
            if !lyrics_provider_ids().await?.contains(provider_id) {
                return Ok(());
            }
            let asked = ask(
                provider_id,
                track_db_id,
                Some(&track_public_id),
                false,
                TransitionWait::background(cancel.clone()),
            )
            .await;
            match asked {
                Ok(Asked::RateLimited(pause)) => {
                    pause.ended().await;
                    continue;
                }
                Ok(Asked::Done | Asked::InProgress) => {}
                Ok(Asked::Failed(err)) | Err(err) => {
                    tracing::warn!(
                        provider = provider_id.as_ref(),
                        track_db_id = track_db_id.0,
                        error = %format!("{err:#}"),
                        "lyrics rescan lookup failed"
                    );
                }
            }
            break;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::metadata::lyrics::payload::{
        PluginLyricLineInput,
        PluginLyricsInput,
    };
    use crate::services::plugin_dispatch::PluginCallbackHandle;
    use crate::services::plugin_scope::PluginId;
    use crate::services::providers::teardown_plugin_providers;
    use crate::services::testing::{
        FakePluginDispatch,
        FakeResponse,
    };
    use lyra_db::DbAccessMut;

    use tokio::sync::Semaphore;

    #[test]
    fn a_rescan_skips_tracks_with_lyrics_but_plain_local_text() -> anyhow::Result<()> {
        use lyra_db::lyrics::{
            LineInput,
            LocalOrigin,
            LyricsInput,
        };

        let mut db = lyra_db::test_db::new_test_db()?;
        let library = lyra_db::test_db::insert_library(&mut db, "Music", "/music")?;
        let providers = crate::services::providers::ActiveProviders::from_configs(vec![
            lyra_db::ProviderConfig {
                db_id: None,
                provider_id: "plug".to_string(),
                position: 0,
                enabled: true,
            },
        ]);
        let input = |lines: Vec<LineInput>| LyricsInput {
            language: "und".to_string(),
            plain_text: "Words".to_string(),
            lines,
            last_checked_at_ms: 1,
        };
        let line = |ts_ms| LineInput {
            ts_ms,
            text: "Line".to_string(),
            words: Vec::new(),
        };
        let mut track_with = |name: &str, lines: Vec<LineInput>| -> anyhow::Result<DbId> {
            let track = lyra_db::fixtures::insert_track(&mut db, name)?;
            let entry = lyra_db::fixtures::insert_file_entry(&mut db, library, name)?;
            let source = lyra_db::fixtures::insert_track_source(&mut db, track, entry, name)?;
            let rows = vec![input(lines)];
            db.transaction_mut(|t| {
                lyra_db::lyrics::sync_local(
                    t,
                    source,
                    LocalOrigin::Embedded,
                    rows,
                    true,
                    Some(10_000),
                )
            })?;
            Ok(track)
        };
        let plain = track_with("plain.flac", Vec::new())?;
        let synced = track_with("synced.flac", vec![line(1_000), line(8_000)])?;
        let provided = track_with("provided.flac", Vec::new())?;
        lyra_db::lyrics::upsert_from_plugin(
            &mut db,
            provided,
            input(Vec::new()),
            "fetched".to_string(),
            "plug",
            None,
        )?;

        assert!(!has_lyrics(&db, plain, &providers, Some(10_000))?);
        assert!(has_lyrics(&db, synced, &providers, Some(10_000))?);
        assert!(
            has_lyrics(&db, provided, &providers, Some(10_000))?,
            "a provider's lyrics count though plain local text ranks above them"
        );
        Ok(())
    }

    #[test]
    fn require_paths_check_external_ids_by_scheme() {
        let context = LyricsTrackContext {
            track_id: "track-1".to_string(),
            track_name: "Track".to_string(),
            artist_name: "Artist".to_string(),
            album_name: None,
            duration_ms: None,
            external_ids: ExternalIdsByScheme::from([(
                "example:thing".to_string(),
                "thing-1".to_string(),
            )]),
            force_refresh: false,
        };

        assert!(context_path_present(&context, "external_ids"));
        assert!(context_path_present(&context, "external_ids.example:thing"));
        assert!(!context_path_present(
            &context,
            "external_ids.example:other"
        ));
        assert!(!context_path_present(&context, "identifiers.example:thing"));
    }

    fn lyrics_payload(text: &str) -> PluginLyricsInput {
        PluginLyricsInput {
            id: "test-payload".to_string(),
            language: "eng".to_string(),
            plain_text: text.to_string(),
            lines: vec![PluginLyricLineInput {
                ts_ms: 1_000,
                text: text.to_string(),
                words: Vec::new(),
            }],
        }
    }

    fn test_plugin_id() -> PluginId {
        PluginId::new("test_plugin").expect("valid plugin id")
    }

    fn miss() -> FakeResponse {
        FakeResponse::Value(serde_json::json!({ "kind": "miss" }))
    }

    fn match_hit() -> FakeResponse {
        FakeResponse::Value(serde_json::json!({
            "kind": "hit",
            "candidates": [{
                "lyrics": lyrics_payload("la la la"),
                "title": "A Long Song Title Here",
                "artist": "An Artist Group Name",
                "duration_ms": 180_000,
                "language": "eng",
            }],
        }))
    }

    async fn install_track_in_state_db(title: &str, artist: &str, duration_ms: u64) -> DbId {
        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let track_id = lyra_db::fixtures::insert_track(db, title)?;
                let mut track = lyra_db::tracks::get_by_id(db, track_id)?.expect("track");
                track.duration_ms = Some(duration_ms);
                db.exec_mut(agdb::QueryBuilder::insert().element(&track).query())?;
                let artist_id = lyra_db::fixtures::insert_artist(db, artist)?;
                lyra_db::fixtures::connect(db, track_id, artist_id)?;
                Ok(track_id)
            })
            .await
            .expect("install track")
    }

    async fn initialize_test_runtime() -> anyhow::Result<Arc<FakePluginDispatch>> {
        crate::services::testing::init_library_test_state(std::path::PathBuf::from(".")).await?;
        Ok(FakePluginDispatch::install())
    }

    fn handler(callback: PluginCallbackHandle) -> ProviderLyricsSpec {
        ProviderLyricsSpec::new(
            Duration::from_secs(5),
            ProviderRequireSpec::default(),
            callback,
        )
    }

    async fn install_handler_for_test(
        provider_id: &str,
        handler: ProviderLyricsSpec,
    ) -> CancellationToken {
        install_plugin_handler_for_test(test_plugin_id(), provider_id, handler).await
    }

    /// Declares the handler's provider and skips `register_handler`'s startup
    /// rescan to keep tests deterministic.
    async fn install_plugin_handler_for_test(
        plugin_id: PluginId,
        provider_id: &str,
        handler: ProviderLyricsSpec,
    ) -> CancellationToken {
        STATE
            .db
            .write(|db| lyra_db::providers::register(db, provider_id))
            .await
            .expect("register provider");
        let registry = provider_registry();
        let mut registry = registry.write().await;
        registry
            .register(plugin_id, provider_id.to_string(), None)
            .expect("register provider");
        registry
            .set_lyrics_handler(provider_id, handler)
            .expect("lyrics handler stored")
    }

    #[tokio::test]
    async fn disabled_providers_are_not_dispatched() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        let track_id = install_track_in_state_db("Disabled Track", "Artist", 180_000).await;
        let callback = dispatch.add(FakeResponse::Error("upstream 503".to_string()));
        install_handler_for_test("disabled", handler(callback)).await;
        STATE
            .db
            .write(|db| lyra_db::providers::set_enabled(db, "disabled", false))
            .await?;

        dispatch_for_track(track_id, true, TransitionWait::interactive()).await?;
        assert!(dispatch.calls(callback).is_empty());
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn failures_are_reported_without_skipping_other_providers() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        let track_id = install_track_in_state_db("Failure Track", "Artist", 180_000).await;
        let mut success_id = None;
        for (provider, response) in [
            ("a_error", FakeResponse::Error("upstream 503".to_string())),
            ("b_timeout", FakeResponse::Stall),
            ("c_success", miss()),
        ] {
            let callback = dispatch.add(response);
            success_id = Some(callback);
            let mut handler = handler(callback);
            handler.timeout = Duration::from_millis(5);
            install_handler_for_test(provider, handler).await;
        }

        let success_id = success_id.expect("success handler");

        let outcome =
            dispatch_for_track_identity(track_id, None, false, TransitionWait::interactive())
                .await?;
        let failed: Vec<(&str, String)> = outcome
            .failed
            .iter()
            .map(|(provider_id, error)| (provider_id.as_ref(), format!("{error:#}")))
            .collect();
        assert_eq!(failed.len(), 2, "{failed:?}");
        assert_eq!(failed[0].0, "a_error");
        assert!(failed[0].1.contains("upstream 503"), "{failed:?}");
        assert_eq!(failed[1].0, "b_timeout");
        assert!(
            failed[1].1.contains("lyrics handler timed out"),
            "{failed:?}"
        );
        assert!(outcome.in_progress.is_empty());
        assert_eq!(dispatch.calls(success_id).len(), 1);

        let error = dispatch_for_track(track_id, true, TransitionWait::interactive())
            .await
            .unwrap_err()
            .to_string();
        assert!(
            error.starts_with("lyrics dispatch failed: a_error: "),
            "{error}"
        );
        assert!(error.contains("upstream 503"), "{error}");
        assert!(
            error.contains("; b_timeout: lyrics handler timed out"),
            "{error}"
        );
        assert_eq!(dispatch.calls(success_id).len(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn snapshot_dispatch_skips_deleted_and_reused_track_ids() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        let track_id = install_track_in_state_db("Original", "Artist", 180_000).await;
        let callback = dispatch.add(miss());
        install_handler_for_test("snapshot", handler(callback)).await;
        let mut original = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let track = lyra_db::tracks::get_by_id(db, track_id)?.unwrap();
                db.exec_mut(agdb::QueryBuilder::remove().ids(track_id).query())?;
                Ok(track)
            })
            .await?;

        dispatch_for_track_identity(
            track_id,
            Some(&original.id),
            false,
            TransitionWait::interactive(),
        )
        .await?;
        let original_public_id = original.id.clone();
        original.db_id = None;
        original.id = "replacement-public-id".into();
        let replacement_id = STATE
            .db
            .write(|db| db.exec_mut(agdb::QueryBuilder::insert().element(&original).query()))
            .await?
            .ids()[0];
        assert_eq!(replacement_id, track_id);
        let outcome = dispatch_for_track_identity(
            track_id,
            Some(&original_public_id),
            false,
            TransitionWait::interactive(),
        )
        .await?;
        assert!(outcome.failed.is_empty() && outcome.in_progress.is_empty());
        assert!(dispatch.calls(callback).is_empty());
        dispatch_for_track(track_id, false, TransitionWait::interactive()).await?;
        assert_eq!(dispatch.calls(callback).len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn hit_path_writes_lyrics_row_with_no_lock_held_during_handler() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        let track_id =
            install_track_in_state_db("A Long Song Title Here", "An Artist Group Name", 180_000)
                .await;
        let release = Arc::new(Semaphore::new(0));
        let callback = dispatch.add(FakeResponse::Held(release.clone(), Box::new(match_hit())));
        install_handler_for_test("test_hit", handler(callback)).await;

        let running = tokio::spawn(async move {
            dispatch_for_track(track_id, false, TransitionWait::interactive()).await
        });
        dispatch.wait_for_calls(callback, 1).await;
        assert!(
            STATE.db.get().try_writer().is_some(),
            "handler must run with no write holding its turn"
        );
        let stamp = STATE.db.read(|db| db.catalog_stamp());
        release.add_permits(1);
        running.await??;
        assert_eq!(
            STATE.db.read(|db| db.catalog_stamp()),
            stamp,
            "the catalog index holds no lyrics, so a hit must not make it stale"
        );

        let lyrics = STATE
            .db
            .read(|db| lyra_db::lyrics::get_visible_for_track(db, track_id, None))?;
        assert!(
            lyrics
                .iter()
                .any(|l| l.provider_id.as_deref() == Some("test_hit")),
            "lyrics row from test_hit must exist"
        );
        Ok(())
    }

    #[tokio::test]
    async fn hit_is_dropped_when_track_db_id_is_reused_during_handler() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        let track_id =
            install_track_in_state_db("A Long Song Title Here", "An Artist Group Name", 180_000)
                .await;
        let release = Arc::new(Semaphore::new(0));
        let callback = dispatch.add(FakeResponse::Held(release.clone(), Box::new(match_hit())));
        install_handler_for_test("test_recycled_track", handler(callback)).await;

        let running = tokio::spawn(async move {
            dispatch_for_track(track_id, false, TransitionWait::interactive()).await
        });
        dispatch.wait_for_calls(callback, 1).await;
        let replacement_public_id = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let mut replacement = lyra_db::tracks::get_by_id(db, track_id)?
                    .ok_or_else(|| anyhow::anyhow!("original track missing"))?;
                replacement.db_id = None;
                replacement.id = "replacement-track-public-id".to_string();
                replacement.track_title = "Replacement Track".to_string();
                db.exec_mut(agdb::QueryBuilder::remove().ids(track_id).query())?;
                let replacement_id = db
                    .exec_mut(agdb::QueryBuilder::insert().element(&replacement).query())?
                    .ids()[0];
                assert_eq!(
                    replacement_id, track_id,
                    "test requires agdb to reuse the deleted track's numeric ID"
                );
                Ok(replacement.id)
            })
            .await?;
        release.add_permits(1);
        running.await??;

        STATE.db.read(|db| -> anyhow::Result<()> {
            let current = lyra_db::tracks::get_by_id(db, track_id)?
                .ok_or_else(|| anyhow::anyhow!("replacement track missing"))?;
            assert_eq!(current.id, replacement_public_id);
            assert!(
                lyra_db::lyrics::get_visible_for_track(db, track_id, None)?.is_empty(),
                "stale provider result must not be written to the replacement track"
            );
            Ok(())
        })
    }

    #[tokio::test]
    async fn force_refresh_threads_through_to_handler() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        let track_id =
            install_track_in_state_db("Title For Force", "Artist For Force", 200_000).await;
        let callback = dispatch.add(miss());
        install_handler_for_test("test_force", handler(callback)).await;

        dispatch_for_track(track_id, true, TransitionWait::interactive()).await?;
        let calls = dispatch.calls(callback);
        assert_eq!(calls.len(), 1);
        assert_eq!(
            calls[0]["force_refresh"],
            serde_json::Value::Bool(true),
            "handler must observe force_refresh = true"
        );
        Ok(())
    }

    /// Makes `response` the provider's answer from now on.
    async fn answer_with(
        dispatch: &FakePluginDispatch,
        provider_id: &str,
        response: FakeResponse,
    ) -> PluginCallbackHandle {
        let callback = dispatch.add(response);
        provider_registry()
            .write()
            .await
            .set_lyrics_handler(provider_id, handler(callback));
        callback
    }

    fn candidate(duration_ms: u64, text: &str) -> serde_json::Value {
        serde_json::json!({
            "lyrics": lyrics_payload(text),
            "title": "A Long Song Title Here",
            "artist": "An Artist Group Name",
            "duration_ms": duration_ms,
            "language": "eng",
        })
    }

    fn hit(candidates: Vec<serde_json::Value>) -> FakeResponse {
        FakeResponse::Value(serde_json::json!({ "kind": "hit", "candidates": candidates }))
    }

    async fn install_matching_track() -> DbId {
        install_track_in_state_db("A Long Song Title Here", "An Artist Group Name", 180_000).await
    }

    async fn rescan_for(provider_id: &str) -> Result<()> {
        rescan(&Arc::from(provider_id), CancellationToken::new()).await
    }

    async fn look_up(track_id: DbId, force_refresh: bool) -> Result<()> {
        dispatch_for_track(track_id, force_refresh, TransitionWait::interactive()).await
    }

    /// The provider's stored answer about the track, with its streak.
    fn stored_answer(
        track_id: DbId,
        provider_id: &str,
    ) -> anyhow::Result<Option<(LookupAnswer, u64)>> {
        Ok(STATE
            .db
            .read(|db| lookups::get(db, track_id, provider_id))?
            .map(|lookup| (lookup.answer, lookup.streak)))
    }

    fn stored_texts(track_id: DbId) -> anyhow::Result<Vec<String>> {
        Ok(STATE
            .db
            .read(|db| lyra_db::lyrics::get_visible_for_track(db, track_id, None))?
            .into_iter()
            .map(|lyrics| lyrics.plain_text)
            .collect())
    }

    /// The times of the track's only lyrics: each line's, then its words'.
    fn stored_times(track_id: DbId) -> anyhow::Result<Vec<u64>> {
        let detail = STATE.db.read(|db| -> anyhow::Result<_> {
            let lyrics = lyra_db::lyrics::get_visible_for_track(db, track_id, None)?;
            lyra_db::lyrics::detail_of(db, lyrics.into_iter().next().context("no lyrics")?)
        })?;
        Ok(detail
            .lines
            .into_iter()
            .flat_map(|line| {
                std::iter::once(line.line.ts_ms).chain(line.words.into_iter().map(|w| w.ts_ms))
            })
            .collect())
    }

    /// Everything stored about the provider's lookup of the track.
    fn stored_lookup(track_id: DbId, provider_id: &str) -> anyhow::Result<String> {
        let lookup = STATE
            .db
            .read(|db| lookups::get(db, track_id, provider_id))?
            .context("no lookup")?;
        Ok(format!("{lookup:?}"))
    }

    /// Dates the provider's stored answer `ago_ms` back.
    async fn age_answer(track_id: DbId, provider_id: &str, ago_ms: u64) -> anyhow::Result<()> {
        STATE
            .db
            .write_outside_catalog(|db| {
                let mut lookup = lookups::get(db, track_id, provider_id)?.context("no lookup")?;
                lookup.answered_at_ms -= ago_ms;
                lookups::set(db, track_id, lookup)
            })
            .await
    }

    async fn retitle(track_id: DbId, title: &str) -> anyhow::Result<()> {
        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                let mut track = lyra_db::tracks::get_by_id(db, track_id)?.context("track")?;
                track.track_title = title.to_string();
                lyra_db::tracks::update(db, &track)
            })
            .await
    }

    /// Stores `value` as the track's `thing` id of the provider `ids`.
    async fn store_id(track_id: DbId, value: &str) -> anyhow::Result<DbId> {
        let source = lyra_db::IdSource::Resolved;
        STATE
            .db
            .write(|db| lyra_db::external_ids::upsert(db, track_id, "ids", "thing", value, source))
            .await
    }

    /// Registers the scheme of the ids [`store_id`] stores.
    async fn register_id_scheme() -> anyhow::Result<()> {
        let registry = provider_registry();
        let mut registry = registry.write().await;
        registry
            .register(PluginId::new("ids")?, "ids".to_string(), None)
            .map_err(anyhow::Error::msg)?;
        let spec = crate::services::providers::ProviderIdSpec {
            id_type: "thing".to_string(),
            entity: crate::services::EntityType::Track,
            unique: false,
            scheme: "example:thing".to_string(),
            label: None,
        };
        registry
            .set_id_registration("ids", spec, || None)
            .map_err(anyhow::Error::msg)?;
        Ok(())
    }

    #[tokio::test]
    async fn a_fitting_candidate_counts_wherever_it_stands_up_to_the_limit() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        let track_id = install_matching_track().await;
        install_handler_for_test("many", handler(dispatch.add(miss()))).await;
        let mut candidates = vec![candidate(240_000, "too long"); MAX_CANDIDATES - 1];
        candidates.push(candidate(181_000, "fits"));

        answer_with(&dispatch, "many", hit(candidates.clone())).await;
        look_up(track_id, false).await?;
        assert_eq!(stored_texts(track_id)?, ["fits"]);

        candidates.push(candidate(180_000, "one too many"));
        answer_with(&dispatch, "many", hit(candidates)).await;
        let error = look_up(track_id, false).await.unwrap_err().to_string();
        assert!(error.contains("at most 20 candidates"), "{error}");
        assert_eq!(stored_texts(track_id)?, ["fits"]);
        assert_eq!(stored_answer(track_id, "many")?, None);
        Ok(())
    }

    #[tokio::test]
    async fn a_provider_with_nothing_usable_is_left_alone_until_its_wait_ends() -> anyhow::Result<()>
    {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        install_handler_for_test("waits", handler(dispatch.add(miss()))).await;

        for response in [miss, || hit(vec![candidate(240_000, "too long")])] {
            let track_id = install_matching_track().await;
            let callback = answer_with(&dispatch, "waits", response()).await;
            look_up(track_id, false).await?;
            look_up(track_id, false).await?;
            assert_eq!(dispatch.calls(callback).len(), 1);
            assert_eq!(
                stored_answer(track_id, "waits")?,
                Some((LookupAnswer::NothingUsable, 1))
            );

            look_up(track_id, true).await?;
            assert_eq!(dispatch.calls(callback).len(), 2, "a refresh asks anyway");
            assert_eq!(
                stored_answer(track_id, "waits")?,
                Some((LookupAnswer::NothingUsable, 2)),
                "and records its answer"
            );

            age_answer(track_id, "waits", 2 * 60 * 60 * 1000).await?;
            look_up(track_id, false).await?;
            assert_eq!(dispatch.calls(callback).len(), 3);
            assert_eq!(
                stored_answer(track_id, "waits")?,
                Some((LookupAnswer::NothingUsable, 3))
            );
            assert!(stored_texts(track_id)?.is_empty());
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_provider_names_its_own_wait_with_an_answer() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        install_handler_for_test("names", handler(dispatch.add(miss()))).await;
        let answer = |kind: &str, wait: serde_json::Value| {
            FakeResponse::Value(serde_json::json!({ "kind": kind, "retry_after_ms": wait }))
        };

        for kind in ["miss", "instrumental"] {
            let track_id = install_matching_track().await;
            let callback = answer_with(&dispatch, "names", answer(kind, 0.into())).await;
            look_up(track_id, false).await?;
            look_up(track_id, false).await?;
            assert_eq!(dispatch.calls(callback).len(), 2, "{kind}: no wait");

            let callback = answer_with(&dispatch, "names", answer(kind, 60_000.into())).await;
            look_up(track_id, false).await?;
            look_up(track_id, false).await?;
            assert_eq!(dispatch.calls(callback).len(), 1, "{kind}: a minute's wait");
            age_answer(track_id, "names", 60_000).await?;
            look_up(track_id, false).await?;
            assert_eq!(
                dispatch.calls(callback).len(),
                2,
                "{kind}: the wait is over"
            );

            let stored = stored_lookup(track_id, "names")?;
            for wait in [serde_json::json!(-1), serde_json::json!(1.5), "1".into()] {
                answer_with(&dispatch, "names", answer(kind, wait)).await;
                let error = look_up(track_id, true).await.unwrap_err().to_string();
                assert!(error.contains("non-negative integer"), "{error}");
            }
            assert_eq!(stored_lookup(track_id, "names")?, stored);
        }
        Ok(())
    }

    #[tokio::test]
    async fn only_answers_about_the_track_change_a_wait() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        let track_id = install_matching_track().await;
        let instrumental = FakeResponse::Value(serde_json::json!({ "kind": "instrumental" }));
        install_handler_for_test("answers", handler(dispatch.add(instrumental))).await;
        look_up(track_id, false).await?;
        assert_eq!(
            stored_answer(track_id, "answers")?,
            Some((LookupAnswer::Instrumental, 1))
        );
        // Earlier than any answer the lookups below could record.
        age_answer(track_id, "answers", 1_000).await?;
        let answered = stored_lookup(track_id, "answers")?;

        let limited = FakeResponse::Value(serde_json::json!({ "kind": "rate_limited" }));
        answer_with(&dispatch, "answers", limited).await;
        look_up(track_id, true).await?;
        assert_eq!(stored_lookup(track_id, "answers")?, answered);

        let failing = FakeResponse::Error("upstream 503".to_string());
        answer_with(&dispatch, "answers", failing).await;
        look_up(track_id, true).await.expect_err("handler error");
        assert_eq!(stored_lookup(track_id, "answers")?, answered);

        let stalled = answer_with(&dispatch, "answers", FakeResponse::Stall).await;
        let cancelled = tokio::spawn(look_up(track_id, true));
        dispatch.wait_for_calls(stalled, 1).await;
        // Replacing the handler cancels its calls.
        answer_with(&dispatch, "answers", match_hit()).await;
        cancelled.await??;
        assert_eq!(stored_lookup(track_id, "answers")?, answered);

        look_up(track_id, true).await?;
        assert_eq!(stored_texts(track_id)?, ["la la la"]);
        assert_eq!(stored_answer(track_id, "answers")?, None);
        Ok(())
    }

    #[tokio::test]
    async fn a_lookup_without_an_answer_starts_no_wait() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        let track_id = install_matching_track().await;
        let limited = FakeResponse::Value(serde_json::json!({ "kind": "rate_limited" }));
        install_handler_for_test("silent", handler(dispatch.add(limited))).await;
        look_up(track_id, false).await?;
        assert_eq!(stored_answer(track_id, "silent")?, None);

        let failing = FakeResponse::Error("upstream 503".to_string());
        answer_with(&dispatch, "silent", failing).await;
        look_up(track_id, false).await.expect_err("handler error");
        assert_eq!(stored_answer(track_id, "silent")?, None);

        let stalled = answer_with(&dispatch, "silent", FakeResponse::Stall).await;
        let cancelled = tokio::spawn(look_up(track_id, false));
        dispatch.wait_for_calls(stalled, 1).await;
        // Replacing the handler cancels its calls.
        answer_with(&dispatch, "silent", match_hit()).await;
        cancelled.await??;
        assert_eq!(stored_answer(track_id, "silent")?, None);

        look_up(track_id, false).await?;
        assert_eq!(stored_texts(track_id)?, ["la la la"]);
        Ok(())
    }

    fn rate_limited(retry_after_ms: u64) -> FakeResponse {
        FakeResponse::Value(serde_json::json!({
            "kind": "rate_limited",
            "retry_after_ms": retry_after_ms,
        }))
    }

    #[tokio::test(start_paused = true)]
    async fn a_rate_limit_holds_up_the_provider_for_every_track_until_it_ends() -> anyhow::Result<()>
    {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        let limited = dispatch.add(rate_limited(60_000));
        let other = dispatch.add(miss());
        install_handler_for_test("a_limited", handler(limited)).await;
        install_handler_for_test("b_other", handler(other)).await;
        let refresh = |track_id| {
            dispatch_for_track_identity(track_id, None, true, TransitionWait::interactive())
        };
        let (first, second) = (
            install_matching_track().await,
            install_matching_track().await,
        );

        for track_id in [first, second] {
            let outcome = refresh(track_id).await?;
            assert_eq!(outcome.rate_limited, [Arc::<str>::from("a_limited")]);
            assert!(outcome.failed.is_empty());
            assert_eq!(stored_answer(track_id, "a_limited")?, None);
        }
        assert_eq!(dispatch.calls(limited).len(), 1);
        assert_eq!(dispatch.calls(other).len(), 2);

        tokio::time::sleep(Duration::from_secs(60)).await;
        refresh(second).await?;
        assert_eq!(dispatch.calls(limited).len(), 2, "the pause is over");

        let anew = answer_with(&dispatch, "a_limited", miss()).await;
        assert!(refresh(second).await?.rate_limited.is_empty());
        assert_eq!(dispatch.calls(anew).len(), 1, "a new handler has no pause");
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_lookup_already_in_line_finds_the_pause() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        let release = Arc::new(Semaphore::new(0));
        let held = FakeResponse::Held(release.clone(), Box::new(rate_limited(60_000)));
        let callback = dispatch.add(held);
        install_handler_for_test("in_line", handler(callback)).await;
        let (first, second) = (
            install_matching_track().await,
            install_matching_track().await,
        );

        let first = tokio::spawn(look_up(first, false));
        dispatch.wait_for_calls(callback, 1).await;
        let second = tokio::spawn(look_up(second, false));
        // The paused clock moves only once both tasks wait, the second for its turn.
        tokio::time::sleep(Duration::from_secs(1)).await;
        release.add_permits(2);
        first.await??;
        second.await??;
        assert_eq!(dispatch.calls(callback).len(), 1);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_rescan_sits_out_a_pause_and_asks_again() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        let tracks = [
            install_matching_track().await,
            install_matching_track().await,
        ];
        let callback = dispatch.add(FakeResponse::FirstThen(
            Box::new(rate_limited(90_000)),
            Box::new(miss()),
        ));
        install_handler_for_test("rescanned", handler(callback)).await;

        let started = tokio::time::Instant::now();
        rescan_for("rescanned").await?;
        assert!(started.elapsed() >= Duration::from_secs(90));
        assert_eq!(dispatch.calls(callback).len(), 3);
        for track_id in tracks {
            assert_eq!(
                stored_answer(track_id, "rescanned")?,
                Some((LookupAnswer::NothingUsable, 1))
            );
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_rescan_ends_with_its_provider_disabled_during_a_pause() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        install_matching_track().await;
        let callback = dispatch.add(rate_limited(60_000));
        install_handler_for_test("switched_off", handler(callback)).await;

        let running = tokio::spawn(rescan_for("switched_off"));
        dispatch.wait_for_calls(callback, 1).await;
        STATE
            .db
            .write(|db| lyra_db::providers::set_enabled(db, "switched_off", false))
            .await?;
        running.await??;
        assert_eq!(dispatch.calls(callback).len(), 1);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn tracks_left_out_by_a_pause_are_caught_up_after_it() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        install_handler_for_test("caught_up", handler(dispatch.add(miss()))).await;
        let callback = dispatch.add(FakeResponse::FirstThen(
            Box::new(rate_limited(60_000)),
            Box::new(miss()),
        ));
        let published = CancellationToken::new();
        published.cancel();
        register_handler(
            &mut *provider_registry().write().await,
            published,
            "caught_up",
            handler(callback),
        );
        tokio::time::sleep(Duration::from_secs(1)).await;

        let tracks = [
            install_matching_track().await,
            install_matching_track().await,
        ];
        for track_id in tracks {
            look_up(track_id, false).await?;
        }
        assert_eq!(dispatch.calls(callback).len(), 1);

        tokio::time::sleep(Duration::from_secs(61)).await;
        assert_eq!(dispatch.calls(callback).len(), 3);
        for track_id in tracks {
            assert!(stored_answer(track_id, "caught_up")?.is_some());
        }
        tokio::time::sleep(Duration::from_secs(600)).await;
        assert_eq!(dispatch.calls(callback).len(), 3);
        Ok(())
    }

    #[tokio::test]
    async fn a_malformed_candidate_gives_way_to_the_next_or_waits_as_nothing_usable()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        let track_id = install_matching_track().await;
        let mut malformed = candidate(180_000, "past the end");
        malformed["lyrics"]["lines"][0]["ts_ms"] = 200_000.into();
        let only_malformed = hit(vec![malformed.clone()]);
        install_handler_for_test("malformed", handler(dispatch.add(only_malformed))).await;

        let error = look_up(track_id, false).await.unwrap_err().to_string();
        assert!(error.contains("exceeds maximum 180000"), "{error}");
        assert_eq!(
            stored_answer(track_id, "malformed")?,
            Some((LookupAnswer::NothingUsable, 1))
        );

        let with_another = hit(vec![malformed, candidate(182_000, "fits")]);
        answer_with(&dispatch, "malformed", with_another).await;
        look_up(track_id, true).await?;
        assert_eq!(stored_texts(track_id)?, ["fits"]);
        assert_eq!(stored_answer(track_id, "malformed")?, None);
        Ok(())
    }

    #[tokio::test]
    async fn times_just_past_the_end_move_to_it() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        let track_id = install_matching_track().await;
        let mut longer = candidate(184_000, "last");
        longer["lyrics"]["lines"] = serde_json::json!([
            { "ts_ms": 179_000, "text": "before" },
            {
                "ts_ms": 181_000,
                "text": "last",
                "words": [{ "ts_ms": 185_000, "char_start": 0, "char_end": 4 }],
            },
        ]);
        install_handler_for_test("longer", handler(dispatch.add(hit(vec![longer.clone()])))).await;
        look_up(track_id, false).await?;
        assert_eq!(stored_times(track_id)?, [179_000, 180_000, 180_000]);

        longer["lyrics"]["lines"][1]["words"][0]["ts_ms"] = 185_001.into();
        answer_with(&dispatch, "longer", hit(vec![longer])).await;
        let error = look_up(track_id, true).await.unwrap_err();
        assert!(format!("{error:#}").contains("exceeds maximum 180000"));
        Ok(())
    }

    #[tokio::test]
    async fn a_candidate_of_unknown_length_brings_only_its_words() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        install_handler_for_test("unknown", handler(dispatch.add(miss()))).await;
        let without_length = |plain_text: &str| {
            let mut timed = candidate(180_000, plain_text);
            timed["duration_ms"] = serde_json::Value::Null;
            timed["lyrics"]["lines"] = serde_json::json!([
                { "ts_ms": 1_000, "text": "One" },
                { "ts_ms": 900_000, "text": "Two" },
            ]);
            timed
        };

        for (plain_text, stored) in [("All words", "All words"), (" ", "One\nTwo")] {
            let track_id = install_matching_track().await;
            answer_with(&dispatch, "unknown", hit(vec![without_length(plain_text)])).await;
            look_up(track_id, false).await?;
            assert_eq!(stored_texts(track_id)?, [stored]);
            assert!(stored_times(track_id)?.is_empty());
        }

        let track_id = install_matching_track().await;
        let known = hit(vec![without_length("Unknown"), candidate(184_000, "Known")]);
        answer_with(&dispatch, "unknown", known).await;
        look_up(track_id, false).await?;
        assert_eq!(stored_texts(track_id)?, ["Known"]);
        Ok(())
    }

    #[tokio::test]
    async fn a_candidate_without_words_never_counts() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        let track_id = install_matching_track().await;
        let blank = || candidate(180_000, " \n");
        let only_blank = hit(vec![blank()]);
        install_handler_for_test("blank", handler(dispatch.add(only_blank))).await;
        look_up(track_id, false).await?;
        assert!(stored_texts(track_id)?.is_empty());
        assert_eq!(
            stored_answer(track_id, "blank")?,
            Some((LookupAnswer::NothingUsable, 1))
        );

        let with_another = hit(vec![blank(), candidate(182_000, "words")]);
        answer_with(&dispatch, "blank", with_another).await;
        look_up(track_id, true).await?;
        assert_eq!(stored_texts(track_id)?, ["words"]);
        Ok(())
    }

    #[tokio::test]
    async fn a_rescan_asks_about_waiting_tracks_only_once_they_change() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        let track_id = install_matching_track().await;
        let callback = dispatch.add(miss());
        install_handler_for_test("rescanned", handler(callback)).await;

        rescan_for("rescanned").await?;
        rescan_for("rescanned").await?;
        assert_eq!(dispatch.calls(callback).len(), 1);

        retitle(track_id, "Corrected Title").await?;
        rescan_for("rescanned").await?;
        let calls = dispatch.calls(callback);
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[1]["track_name"], "Corrected Title");
        assert_eq!(
            stored_answer(track_id, "rescanned")?,
            Some((LookupAnswer::NothingUsable, 1)),
            "the wait starts over"
        );

        let other = dispatch.add(miss());
        install_handler_for_test("rescanned_too", handler(other)).await;
        retitle(track_id, "Corrected Again").await?;
        rescan_for("rescanned_too").await?;
        assert_eq!(dispatch.calls(other).len(), 1);
        assert_eq!(
            dispatch.calls(callback).len(),
            2,
            "only the rescanned provider is asked"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_wait_outlasts_id_schemes_coming_and_going_but_not_a_new_id() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        let track_id = install_matching_track().await;
        store_id(track_id, "first").await?;
        let callback = dispatch.add(miss());
        install_handler_for_test("waits", handler(callback)).await;
        rescan_for("waits").await?;
        assert_eq!(
            dispatch.calls(callback)[0]["external_ids"],
            serde_json::json!({})
        );

        register_id_scheme().await?;
        rescan_for("waits").await?;
        look_up(track_id, false).await?;
        assert_eq!(dispatch.calls(callback).len(), 1);

        store_id(track_id, "second").await?;
        rescan_for("waits").await?;
        let calls = dispatch.calls(callback);
        assert_eq!(calls.len(), 2);
        assert_eq!(
            calls[1]["external_ids"],
            serde_json::json!({ "example:thing": "second" })
        );
        Ok(())
    }

    #[tokio::test]
    async fn an_answer_about_what_the_track_no_longer_is_goes_unrecorded() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        let hit_track = install_matching_track().await;
        let miss_track = install_matching_track().await;
        let next = dispatch.add(miss());
        install_handler_for_test("a_held", handler(dispatch.add(miss()))).await;
        install_handler_for_test("b_next", handler(next)).await;

        for (track_id, response, asked) in [(hit_track, match_hit(), 1), (miss_track, miss(), 2)] {
            let release = Arc::new(Semaphore::new(0));
            let held = FakeResponse::Held(release.clone(), Box::new(response));
            let held = answer_with(&dispatch, "a_held", held).await;
            let running = tokio::spawn(look_up(track_id, false));
            dispatch.wait_for_calls(held, 1).await;
            retitle(track_id, "Corrected Title").await?;
            release.add_permits(1);
            running.await??;

            assert!(stored_texts(track_id)?.is_empty());
            assert_eq!(stored_answer(track_id, "a_held")?, None);
            let calls = dispatch.calls(next);
            assert_eq!(calls.len(), asked);
            assert_eq!(
                calls[asked - 1]["track_name"],
                "Corrected Title",
                "the next provider is asked about the track as it is by then"
            );
            assert_eq!(
                stored_answer(track_id, "b_next")?,
                Some((LookupAnswer::NothingUsable, 1))
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn an_answer_counts_though_an_id_scheme_is_registered_meanwhile() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        let track_id = install_matching_track().await;
        store_id(track_id, "first").await?;
        let release = Arc::new(Semaphore::new(0));
        let held = dispatch.add(FakeResponse::Held(release.clone(), Box::new(match_hit())));
        install_handler_for_test("held", handler(held)).await;

        let running = tokio::spawn(look_up(track_id, false));
        dispatch.wait_for_calls(held, 1).await;
        register_id_scheme().await?;
        release.add_permits(1);
        running.await??;
        assert_eq!(stored_texts(track_id)?, ["la la la"]);
        Ok(())
    }

    #[test]
    fn a_track_waits_after_a_lookup_of_it_as_it_is() -> anyhow::Result<()> {
        const NOW: u64 = 100 * 60 * 60 * 1000;
        let mut db = lyra_db::test_db::new_test_db()?;
        let track_id = lyra_db::fixtures::insert_track(&mut db, "Song")?;
        let track = lyra_db::tracks::get_by_id(&db, track_id)?.context("track")?;
        let inputs = LookupInputs::read(&db, track_id, &track)?.fingerprint()?;
        let waits = |db: &_, track: &_, now| is_waiting(db, "a", track_id, track, now);
        let miss = |provider_id: &str, inputs: &str| {
            retry::next_lookup(
                None,
                provider_id,
                inputs,
                LookupAnswer::NothingUsable,
                None,
                NOW,
            )
        };

        lookups::set(&mut db, track_id, miss("b", &inputs))?;
        assert!(!waits(&db, &track, NOW)?, "only another provider was asked");
        lookups::set(&mut db, track_id, miss("a", &inputs))?;
        assert!(waits(&db, &track, NOW)?);
        assert!(!waits(&db, &track, NOW + 60 * 60 * 1000)?, "it is over");

        let mut retitled = track.clone();
        retitled.track_title.push('!');
        assert!(!waits(&db, &retitled, NOW)?);
        Ok(())
    }

    #[tokio::test]
    async fn a_cancelled_rescan_asks_about_no_track() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let _dispatch = initialize_test_runtime().await?;
        let track_id = install_matching_track().await;
        let to_ask = |cancel: &CancellationToken| -> anyhow::Result<Vec<DbId>> {
            let tracks = STATE.db.read(|db| tracks_to_ask(db, "asked", 0, cancel))?;
            Ok(tracks.into_iter().map(|(id, _)| id).collect())
        };
        let cancel = CancellationToken::new();
        assert_eq!(to_ask(&cancel)?, [track_id]);
        cancel.cancel();
        assert!(to_ask(&cancel)?.is_empty());
        Ok(())
    }

    #[test]
    fn every_input_a_provider_is_told_changes_the_fingerprint() -> anyhow::Result<()> {
        let external_id = |value: &str| ExternalId {
            db_id: None,
            provider_id: "ids".to_string(),
            id_type: "thing".to_string(),
            id_value: value.to_string(),
            source: lyra_db::IdSource::Resolved,
            resolved_value: None,
        };
        let inputs = LookupInputs {
            track_name: "Track".to_string(),
            artist_name: "Artist".to_string(),
            album_name: None,
            duration_ms: Some(180_000),
            external_ids: vec![external_id("1")],
        };
        let changes: [fn(&mut LookupInputs); 6] = [
            |inputs| inputs.track_name.push('!'),
            |inputs| inputs.artist_name.push('!'),
            |inputs| inputs.album_name = Some("Album".to_string()),
            |inputs| inputs.duration_ms = Some(181_000),
            |inputs| inputs.external_ids[0].id_value.push('!'),
            |inputs| inputs.external_ids[0].source = lyra_db::IdSource::Manual,
        ];
        let mut fingerprints = std::collections::HashSet::from([inputs.fingerprint()?]);
        for change in changes {
            let mut changed = inputs.clone();
            change(&mut changed);
            assert!(fingerprints.insert(changed.fingerprint()?), "{changed:?}");
        }

        // A provider's mark that it found no match tells the others nothing.
        let mut marked = inputs.clone();
        marked.external_ids.push(external_id(""));
        assert_eq!(marked.fingerprint()?, inputs.fingerprint()?);
        Ok(())
    }

    #[tokio::test]
    async fn in_flight_dedupe_skips_concurrent_call_for_same_key() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        let track_id =
            install_track_in_state_db("Title For Dedupe", "Artist For Dedupe", 200_000).await;
        let release = Arc::new(Semaphore::new(0));
        let callback = dispatch.add(FakeResponse::Held(release.clone(), Box::new(miss())));
        install_handler_for_test("test_dedupe", handler(callback)).await;

        let first = tokio::spawn(async move {
            dispatch_for_track(track_id, false, TransitionWait::interactive()).await
        });
        dispatch.wait_for_calls(callback, 1).await;
        dispatch_for_track(track_id, false, TransitionWait::interactive()).await?;
        let outcome =
            dispatch_for_track_identity(track_id, None, false, TransitionWait::interactive())
                .await?;
        assert_eq!(
            dispatch.calls(callback).len(),
            1,
            "concurrent dispatches must dedupe (handler called exactly once)"
        );
        assert_eq!(outcome.in_progress, vec![Arc::<str>::from("test_dedupe")]);
        assert!(outcome.failed.is_empty());

        release.add_permits(1);
        first.await.expect("join first")?;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_provider_unregistered_after_enumeration_is_reported_as_failed() -> anyhow::Result<()>
    {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        let track_id = install_track_in_state_db("Title", "Artist", 200_000).await;
        let release = Arc::new(Semaphore::new(0));
        let held = dispatch.add(FakeResponse::Held(release.clone(), Box::new(miss())));
        let vanishing = dispatch.add(miss());
        install_handler_for_test("a_held", handler(held)).await;
        install_handler_for_test("b_vanishing", handler(vanishing)).await;

        let run = tokio::spawn(async move {
            dispatch_for_track_identity(track_id, None, false, TransitionWait::interactive()).await
        });
        dispatch.wait_for_calls(held, 1).await;
        teardown_plugin_providers(&test_plugin_id()).await;
        release.add_permits(1);
        let outcome = run.await.expect("join")?;

        assert!(dispatch.calls(vanishing).is_empty());
        let failed: Vec<&str> = outcome
            .failed
            .iter()
            .map(|(provider_id, _)| provider_id.as_ref())
            .collect();
        assert_eq!(failed, ["b_vanishing"]);
        assert!(outcome.in_progress.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn cancellation_aborts_parked_dispatches() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;

        for i in 0..100 {
            install_track_in_state_db(
                &format!("Cancel Title {i}"),
                &format!("Cancel Artist {i}"),
                180_000,
            )
            .await;
        }

        let callback = dispatch.add(FakeResponse::Stall);
        let mut spec = handler(callback);
        spec.timeout = Duration::from_secs(60);
        let cancel = install_handler_for_test("test_cancel", spec).await;

        let handle = tokio::spawn(async move { rescan(&Arc::from("test_cancel"), cancel).await });
        dispatch.wait_for_calls(callback, 1).await;
        let started_at_cancel = dispatch.calls(callback).len();
        teardown_plugin_providers(&test_plugin_id()).await;

        handle.await.expect("rescan join")?;
        assert_eq!(dispatch.calls(callback).len(), started_at_cancel);
        Ok(())
    }

    #[tokio::test]
    async fn teardown_removes_and_cancels_only_the_plugin_handlers() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        let torn_down_cancel =
            install_handler_for_test("test_torn_down", handler(dispatch.add(miss()))).await;
        let kept_cancel = install_plugin_handler_for_test(
            PluginId::new("other_plugin")?,
            "test_kept",
            handler(dispatch.add(miss())),
        )
        .await;

        teardown_plugin_providers(&test_plugin_id()).await;

        let registry = provider_registry().read_owned().await;
        assert!(registry.get_lyrics_handler("test_torn_down").is_none());
        assert!(torn_down_cancel.is_cancelled());
        assert!(registry.get_lyrics_handler("test_kept").is_some());
        assert!(!kept_cancel.is_cancelled());
        Ok(())
    }

    #[tokio::test]
    async fn a_dispatch_waiting_its_turn_reaches_the_handler_registered_by_then()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        let track_id = install_track_in_state_db("Waiting", "Artist", 180_000).await;
        let old = dispatch.add(miss());
        let old_cancel = install_handler_for_test("test_waiting", handler(old)).await;
        let entered = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(Semaphore::new(0));
        let running = tokio::spawn({
            let (entered, release) = (entered.clone(), release.clone());
            async move {
                with_provider_call(
                    "test_waiting",
                    ProviderCallStage::Lyrics,
                    TransitionWait::interactive(),
                    |_| Some(ProviderLookup::Call(())),
                    |(), _| async {
                        entered.notify_one();
                        release.acquire().await.expect("gate").forget();
                        Ok(())
                    },
                )
                .await
            }
        });
        entered.notified().await;
        let waiting = tokio::spawn(async move {
            dispatch_for_track(track_id, false, TransitionWait::interactive()).await
        });
        tokio::task::yield_now().await;

        let new = dispatch.add(miss());
        provider_registry()
            .write()
            .await
            .set_lyrics_handler("test_waiting", handler(new));
        assert!(old_cancel.is_cancelled());
        release.add_permits(1);
        running.await.expect("join")?;
        waiting.await.expect("join")?;

        assert!(dispatch.calls(old).is_empty());
        assert_eq!(dispatch.calls(new).len(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn reset_leaves_no_handlers_or_in_flight_dispatches() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        let dispatch = initialize_test_runtime().await?;
        let cancel = install_handler_for_test("test_reset", handler(dispatch.add(miss()))).await;
        let provider_id: Arc<str> = Arc::from("test_reset");
        let stale = InFlightGuard::try_acquire(DbId(1), &provider_id).expect("in-flight slot");

        initialize_test_runtime().await?;

        assert!(
            provider_registry()
                .read()
                .await
                .get_lyrics_handler("test_reset")
                .is_none()
        );
        assert!(cancel.is_cancelled());
        assert!(lyrics_in_flight().lock().expect("in-flight").is_empty());
        drop(stale);
        assert!(InFlightGuard::try_acquire(DbId(1), &provider_id).is_some());
        Ok(())
    }
}
