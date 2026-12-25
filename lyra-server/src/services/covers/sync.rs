// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_db::{
    DbAccess,
    DbAccessMut,
};

use std::{
    path::{
        Path,
        PathBuf,
    },
    sync::Arc,
};

use agdb::DbId;
use anyhow::{
    Context,
    Result,
    anyhow,
};
use futures::{
    StreamExt,
    TryStreamExt,
};
use lyra_db::nanoid;
use tokio::{
    fs,
    io::AsyncWriteExt,
    sync::Semaphore,
    task::JoinSet,
};

use tokio_util::sync::CancellationToken;

use crate::services::plugin_dispatch::{
    CallSource,
    Published,
};
use crate::services::providers::{
    active_providers,
    id_schemes,
    provider_registry,
    registry_for,
};
use crate::services::{
    file_work,
    libraries::MediaRoots,
};
use lyra_db::{
    Artist,
    Cover,
    Release,
    Track,
    covers::CoverSource,
};

use super::{
    CoverPaths,
    CoverSyncOptions,
    CoverUpdate,
    folders::AudioFolders,
    image::{
        BACKGROUND_DECODES,
        DecodeClass,
        MAX_COVER_BYTES,
        ValidatedCover,
        cover_blurhash,
        cover_mime_from_path,
        decode,
        read_cover_hash,
        validate_cover,
    },
    providers::{
        EntityType,
        artist_context_value,
        cover_external_ids,
        library_for_release,
        release_context_value,
        resolve_provider_artist_cover_url,
        resolve_provider_release_cover_url,
    },
    resolve::{
        CoverDirs,
        any_cover_file,
        configured_cover_dir_for_artist,
        configured_cover_dir_for_release,
        cover_dirs_for_release,
        covers_locked,
        find_local_cover,
        has_stored_cover,
        search_cover_files,
        search_local_cover,
        search_local_covers,
        stored_cover_files,
        stored_cover_roots,
    },
    stale::{
        StoredCover,
        confirmed_gone,
        confirmed_stale,
        lists_fully,
    },
};

/// Downloads the cover at `url` that the provider's cover handler for
/// `entity_type` returned, on behalf of the plugin that still owns that
/// handler, with the extension its bytes call for.
///
/// Registering a cover handler is the `harmony.http` scope gate, so the
/// download needs no scope check of its own, and it reaches only the hosts
/// the owning plugin lists. The owner is looked up here,
/// not when the URL was produced, so that URLs queued by a batch sync are
/// skipped once their plugin unloads or loses the handler.
pub(super) async fn download_cover(
    provider_id: &str,
    entity_type: EntityType,
    url: &str,
    class: DecodeClass,
) -> Result<ValidatedCover> {
    let plugin_id = provider_registry()
        .read()
        .await
        .cover_handler_owner(provider_id, entity_type)
        .cloned()
        .ok_or_else(|| {
            anyhow!(
                "provider '{provider_id}' no longer has a {} cover handler",
                entity_type.as_str()
            )
        })?;
    let request = harmony_http::Request::get(url).max_body_bytes(MAX_COVER_BYTES);
    let response = harmony_http::request_as(plugin_id.as_str(), request)
        .await
        .with_context(|| format!("failed to download cover from {url}"))?;
    if !(200..300).contains(&response.status) {
        return Err(anyhow!(
            "cover download failed with status {} for {url}",
            response.status
        ));
    }
    decode(class, move || validate_cover(response.body))
        .await?
        .with_context(|| format!("cover from {url} is not a usable image"))
}

async fn write_cover_image(path: &Path, bytes: &[u8]) -> Result<()> {
    let temp = path.with_file_name(format!(".lyra-cover-tmp-{}", nanoid()));
    let written = async {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .await
                .context("failed to create the cover directory")?;
        }
        let mut file = fs::File::create(&temp)
            .await
            .context("failed to create a temporary cover file")?;
        file.write_all(bytes)
            .await
            .context("failed to write a temporary cover file")?;
        file.flush().await?;
        fs::rename(&temp, path)
            .await
            .context("failed to finalize the cover file")
    }
    .await;
    if let Err(err) = &written {
        tracing::warn!(path = %path.display(), error = %format!("{err:#}"), "failed to store a cover");
        let _ = fs::remove_file(&temp).await;
    }
    written
}

/// A new image file under the covers root, not yet recorded as anyone's cover. Dropped before
/// it is recorded, it deletes its file. Every stored file gets its own name, so a replaced cover
/// never changes under another owner.
pub(super) struct PreparedCover {
    source: CoverSource,
    pending: Option<Cover>,
}

impl PreparedCover {
    pub(super) async fn write(
        dir: &Path,
        source: CoverSource,
        cover: &ValidatedCover,
        provider_id: Option<&str>,
    ) -> Result<Self> {
        let target = dir.join(format!(
            "{}-{}.{}",
            source.as_str(),
            nanoid(),
            cover.extension
        ));
        // Neither a record nor the discard list knows the file until it is recorded, so a process
        // killed in between leaves it behind.
        write_cover_image(&target, &cover.bytes).await?;
        Ok(Self {
            source,
            pending: Some(Cover {
                db_id: None,
                id: nanoid(),
                path: target.to_string_lossy().into_owned(),
                mime_type: cover.mime_type().to_string(),
                hash: cover.hash.clone(),
                blurhash: cover.blurhash.clone(),
                provider_id: provider_id.map(str::to_string),
            }),
        })
    }

    /// Records the file as the owner's cover from its source, in the write in which the caller
    /// confirmed the write still applies, and discards the file of the cover it replaces once
    /// nothing refers to it. The file stays only once [`Self::keep`] is called after that write
    /// committed.
    pub(super) fn record(
        &self,
        db: &mut impl DbAccessMut,
        owner_id: DbId,
        select: bool,
    ) -> Result<Cover> {
        let cover = self
            .pending
            .clone()
            .ok_or_else(|| anyhow!("prepared cover already recorded"))?;
        let upserted = lyra_db::covers::upsert(db, owner_id, self.source, cover)?;
        if select {
            lyra_db::covers::select(db, owner_id, Some(self.source))?;
        }
        super::discard_listed_cover_files(db);
        Ok(upserted.cover)
    }

    /// Keeps the file, once the write that recorded it committed.
    pub(super) fn keep(mut self) {
        self.pending = None;
    }
}

impl Drop for PreparedCover {
    fn drop(&mut self) {
        if let Some(cover) = self.pending.take() {
            let _ = std::fs::remove_file(cover.path);
        }
    }
}

/// What an automatic provider sync saw when it decided to fetch a cover, checked again in the
/// write before the download is recorded.
#[derive(Clone)]
struct ProviderSyncBasis {
    options: CoverSyncOptions,
    owner_id: DbId,
    owner_public_id: String,
    /// The stored provider cover's file, which a user's choice made meanwhile would change.
    provider_cover: Option<String>,
    /// A stored local cover that didn't stand in for a cover when the sync decided to fetch.
    discounted_local: Option<DiscountedLocal>,
}

impl ProviderSyncBasis {
    fn discounting_local(mut self, discounted_local: Option<DiscountedLocal>) -> Self {
        self.discounted_local = discounted_local;
        self
    }
}

/// A local cover rejected when a provider sync started, with what it takes to judge it again once
/// the download is in, as a merge meanwhile can make it the release's after all.
#[derive(Clone)]
struct DiscountedLocal {
    path: PathBuf,
    folders: Arc<AudioFolders>,
    library_root: Option<PathBuf>,
}

impl DiscountedLocal {
    fn of(
        path: Option<PathBuf>,
        folders: &Arc<AudioFolders>,
        library_root: Option<&Path>,
    ) -> Option<Self> {
        path.map(|path| Self {
            path,
            folders: folders.clone(),
            library_root: library_root.map(Path::to_path_buf),
        })
    }

    fn still_rejected(&self, db: &impl DbAccess, owner_id: DbId) -> Result<bool> {
        let tracks = lyra_db::tracks::get_direct(db, owner_id)?;
        let dirs = cover_dirs_for_release(
            db,
            &self.folders,
            owner_id,
            &tracks,
            self.library_root.as_deref(),
        )?;
        Ok(dirs.rejects(&self.folders, &self.path))
    }
}

/// The basis on which an automatic provider sync may fetch a cover for the owner: never for a
/// locked owner or when skipping covers, and otherwise only when it has no cover at all, as
/// `has_cover` tells from a look at the files, unless the stored provider cover is to be replaced.
fn provider_sync_basis(
    db: &impl DbAccess,
    owner_id: DbId,
    owner_public_id: &str,
    has_cover: bool,
    options: CoverSyncOptions,
) -> Result<Option<ProviderSyncBasis>> {
    if covers_locked(db, owner_id)? {
        return Ok(None);
    }
    match options.update {
        CoverUpdate::Skip => return Ok(None),
        CoverUpdate::Missing if has_cover => return Ok(None),
        CoverUpdate::Missing | CoverUpdate::Replace => {}
    }
    Ok(Some(ProviderSyncBasis {
        options,
        owner_id,
        owner_public_id: owner_public_id.to_string(),
        provider_cover: lyra_db::covers::get_source(db, owner_id, CoverSource::Provider)?
            .map(|cover| cover.path),
        discounted_local: None,
    }))
}

/// Whether an automatic provider sync would fetch a cover for the artist now: it is unlocked,
/// and the options replace its cover or it has none.
pub(crate) async fn artist_cover_wanted(
    db: &lyra_db::DbAsync,
    artist_id: DbId,
    artist_public_id: &str,
    options: CoverSyncOptions,
) -> Result<bool> {
    let (files, roots) = db.read(|db| -> Result<_> {
        Ok((
            stored_cover_files(db, artist_id, None)?,
            stored_cover_roots(db)?,
        ))
    })?;
    let has_cover = search_cover_files(files, roots).await?;
    Ok(db
        .read(|db| provider_sync_basis(db, artist_id, artist_public_id, has_cover, options))?
        .is_some())
}

/// Whether the basis still holds: the same entity, still unlocked, with no cover arrived
/// meanwhile unless replacing, and the provider cover as the sync found it.
fn provider_sync_still_allowed(db: &impl DbAccess, basis: &ProviderSyncBasis) -> Result<bool> {
    if lyra_db::lookup::find_node_id_by_id(db, &basis.owner_public_id)? != Some(basis.owner_id)
        || covers_locked(db, basis.owner_id)?
    {
        return Ok(false);
    }
    // In the write, since a cover arriving during the download must win.
    if basis.options.update != CoverUpdate::Replace {
        let rejected_local = match &basis.discounted_local {
            Some(discounted) if discounted.still_rejected(db, basis.owner_id)? => {
                Some(discounted.path.as_path())
            }
            _ => None,
        };
        if has_stored_cover(db, basis.owner_id, rejected_local)? {
            return Ok(false);
        }
    }
    let provider_cover = lyra_db::covers::get_source(db, basis.owner_id, CoverSource::Provider)?
        .map(|cover| cover.path);
    Ok(provider_cover == basis.provider_cover)
}

/// Records a downloaded provider cover when the sync's basis still holds. Returns the stored
/// file, or none when the entity changed meanwhile.
async fn save_provider_cover(
    db: &lyra_db::DbAsync,
    basis: &ProviderSyncBasis,
    target_dir: &Path,
    provider_id: &str,
    cover: &ValidatedCover,
) -> Result<Option<PathBuf>> {
    let prepared =
        PreparedCover::write(target_dir, CoverSource::Provider, cover, Some(provider_id)).await?;
    let cover = db
        .write(|db| {
            if !provider_sync_still_allowed(db, basis)? {
                return Ok(None);
            }
            prepared.record(db, basis.owner_id, false).map(Some)
        })
        .await?;
    let Some(cover) = cover else {
        return Ok(None);
    };
    prepared.keep();
    Ok(Some(PathBuf::from(cover.path)))
}

/// The release a cover sync is for, with the tracks and artists it reads around it.
pub(crate) struct ReleaseCoverSubject<'a> {
    pub(crate) release: &'a Release,
    pub(crate) tracks: &'a [Track],
    pub(crate) artists: &'a [Artist],
}

pub(crate) async fn sync_release_cover_for_tracks<S: CallSource>(
    source: &S,
    db: &lyra_db::DbAsync,
    folders: &Arc<AudioFolders>,
    subject: ReleaseCoverSubject<'_>,
    paths: CoverPaths<'_>,
    options: CoverSyncOptions,
) -> Result<bool> {
    let ReleaseCoverSubject {
        release,
        tracks,
        artists,
    } = subject;
    let Some(release_id) = release.db_id.clone().map(Into::<DbId>::into) else {
        return Ok(false);
    };

    let schemes = registry_for(source).await.read().await.id_schemes();
    let (dirs, files, rejected_local, roots, stored_roots) = db.read(|db| -> Result<_> {
        let dirs = cover_dirs_for_release(db, folders, release_id, tracks, paths.library_root)?;
        let rejected_local = rejected_local_file(db, release_id, &dirs, folders)?;
        let files = stored_cover_files(db, release_id, rejected_local.as_deref())?;
        Ok((
            dirs.owned,
            files,
            rejected_local,
            MediaRoots::for_principal(db, None)?.for_covers(),
            stored_cover_roots(db)?,
        ))
    })?;
    let has_cover = search_local_cover(dirs, roots).await?.is_some()
        || search_cover_files(files, stored_roots).await?;
    let (basis, provider_contexts) = db.read(|db| -> Result<_> {
        let sorted_providers = active_providers(db)?;
        let library = library_for_release(db, release_id)?;
        let external_ids = cover_external_ids(db, release_id, &schemes)?;
        let basis =
            provider_sync_basis(db, release_id, &release.id, has_cover, options)?.map(|basis| {
                basis.discounting_local(DiscountedLocal::of(
                    rejected_local,
                    folders,
                    paths.library_root,
                ))
            });

        let release_context =
            release_context_value(release, tracks, artists, &external_ids, library.as_ref())?;
        let provider_contexts = sorted_providers
            .into_iter()
            .map(|provider| (provider.provider_id, release_context.clone()))
            .collect::<Vec<_>>();

        Ok((basis, provider_contexts))
    })?;

    let Some(basis) = basis.filter(|_| !provider_contexts.is_empty()) else {
        return Ok(false);
    };

    let target_dir = configured_cover_dir_for_release(paths.covers_root, release_id);

    for (provider_id, release_context) in provider_contexts {
        let cover_url = match resolve_provider_release_cover_url(
            source,
            &provider_id,
            &release_context,
            options.bypass_cache,
        )
        .await
        {
            Ok(Some(url)) => url,
            Ok(None) => continue,
            Err(err) => {
                tracing::warn!(
                    provider = %provider_id,
                    error = %err,
                    "provider cover lookup failed while syncing release cover"
                );
                continue;
            }
        };

        let cover = match download_cover(
            &provider_id,
            EntityType::Release,
            &cover_url,
            DecodeClass::Background,
        )
        .await
        {
            Ok(value) => value,
            Err(err) => {
                tracing::warn!(
                    provider = %provider_id,
                    cover_url = %cover_url,
                    error = %err,
                    "failed to download cover"
                );
                continue;
            }
        };

        let Some(target) =
            save_provider_cover(db, &basis, &target_dir, &provider_id, &cover).await?
        else {
            return Ok(false);
        };
        tracing::info!(
            provider = %provider_id,
            release = %release.release_title,
            cover_path = %target.display(),
            "synced release cover from provider cover handler"
        );
        return Ok(true);
    }

    Ok(false)
}

pub(crate) async fn sync_artist_cover<S: CallSource>(
    source: &S,
    db: &lyra_db::DbAsync,
    artist: &Artist,
    paths: CoverPaths<'_>,
    options: CoverSyncOptions,
    provider_filter: Option<&str>,
) -> Result<bool> {
    let Some(artist_id) = artist.db_id.clone().map(Into::<DbId>::into) else {
        return Ok(false);
    };

    let schemes = registry_for(source).await.read().await.id_schemes();
    let (files, roots) = db.read(|db| -> Result<_> {
        Ok((
            stored_cover_files(db, artist_id, None)?,
            stored_cover_roots(db)?,
        ))
    })?;
    let has_cover = search_cover_files(files, roots).await?;
    let (basis, provider_contexts) = db.read(|db| -> Result<_> {
        let sorted_providers = active_providers(db)?.only(provider_filter);
        let basis = provider_sync_basis(db, artist_id, &artist.id, has_cover, options)?;
        let artist_context =
            artist_context_value(artist, &cover_external_ids(db, artist_id, &schemes)?)?;
        let provider_contexts = sorted_providers
            .into_iter()
            .map(|provider| (provider.provider_id, artist_context.clone()))
            .collect::<Vec<_>>();

        Ok((basis, provider_contexts))
    })?;

    let Some(basis) = basis.filter(|_| !provider_contexts.is_empty()) else {
        return Ok(false);
    };

    let target_dir = configured_cover_dir_for_artist(paths.covers_root, artist_id);

    for (provider_id, artist_context) in provider_contexts {
        let cover_url = match resolve_provider_artist_cover_url(
            source,
            &provider_id,
            &artist_context,
            options.bypass_cache,
        )
        .await
        {
            Ok(Some(url)) => url,
            Ok(None) => continue,
            Err(err) => {
                tracing::warn!(
                    provider = %provider_id,
                    error = %err,
                    "provider cover lookup failed while syncing artist cover"
                );
                continue;
            }
        };

        let cover = match download_cover(
            &provider_id,
            EntityType::Artist,
            &cover_url,
            DecodeClass::Background,
        )
        .await
        {
            Ok(value) => value,
            Err(err) => {
                tracing::warn!(
                    provider = %provider_id,
                    cover_url = %cover_url,
                    error = %err,
                    "failed to download cover"
                );
                continue;
            }
        };

        let Some(target) =
            save_provider_cover(db, &basis, &target_dir, &provider_id, &cover).await?
        else {
            return Ok(false);
        };
        tracing::info!(
            provider = %provider_id,
            artist = %artist.artist_name,
            cover_path = %target.display(),
            "synced artist cover from provider cover handler"
        );
        return Ok(true);
    }

    Ok(false)
}

struct CoverResolveContext {
    basis: ProviderSyncBasis,
    release_title: String,
    target_dir: PathBuf,
    provider_contexts: Vec<(String, serde_json::Value)>,
}

struct CoverDownloadTask {
    basis: ProviderSyncBasis,
    release_title: String,
    provider_id: String,
    cover_url: String,
    target_dir: PathBuf,
}

async fn execute_cover_download(db: lyra_db::DbAsync, task: CoverDownloadTask) -> bool {
    let cover = match download_cover(
        &task.provider_id,
        EntityType::Release,
        &task.cover_url,
        DecodeClass::Background,
    )
    .await
    {
        Ok(value) => value,
        Err(err) => {
            tracing::warn!(
                provider = %task.provider_id,
                cover_url = %task.cover_url,
                error = %err,
                "failed to download cover"
            );
            return false;
        }
    };

    let target = match save_provider_cover(
        &db,
        &task.basis,
        &task.target_dir,
        &task.provider_id,
        &cover,
    )
    .await
    {
        Ok(Some(target)) => target,
        Ok(None) => return false,
        Err(err) => {
            tracing::warn!(
                provider = %task.provider_id,
                cover_url = %task.cover_url,
                error = %err,
                "failed to save cover image"
            );
            return false;
        }
    };

    tracing::info!(
        provider = %task.provider_id,
        release = %task.release_title,
        cover_path = %target.display(),
        "synced release cover from provider cover handler"
    );
    true
}

/// A release's local cover as a search found it, identified by a public id as well, since by the
/// time it is recorded the database id can name another node.
struct FoundCover {
    owner_id: DbId,
    owner_public_id: String,
    path: PathBuf,
    /// The stored local cover this replaces because the folders reject it, whose replacing takes
    /// the same evidence as dropping it would.
    replaces: Option<RejectedLocalCover>,
}

/// Which of a library's releases a local cover search looks at.
#[derive(Clone, Copy, PartialEq, Eq)]
enum LocalCoverScope {
    Every,
    /// Only those whose stored local cover the folders reject, sparing every other cover a read
    /// of its image.
    Rejected,
}

/// How many releases a library's local cover pass judges in one read, so each read stays
/// short.
const LOCAL_COVER_BATCH: usize = 64;

/// What searching a library's releases for local covers came to.
struct ResolvedCovers {
    found: Vec<FoundCover>,
    /// Stored local covers of releases where nothing replaced them.
    rejected: Vec<RejectedLocalCover>,
    /// The errors of the searches that failed.
    failed: Vec<anyhow::Error>,
    folders: AudioFolders,
}

/// A stored local cover that the folder rule no longer allows, with the folders that must list
/// before it is dropped.
struct RejectedLocalCover {
    stored: StoredCover,
    evidence: Vec<PathBuf>,
}

/// The file of the release's stored local cover, if `dirs` rejects it.
fn rejected_local_file(
    db: &impl lyra_db::DbAccess,
    release_id: DbId,
    dirs: &CoverDirs,
    folders: &AudioFolders,
) -> Result<Option<PathBuf>> {
    Ok(
        lyra_db::covers::get_source(db, release_id, CoverSource::Local)?
            .map(|cover| PathBuf::from(cover.path))
            .filter(|path| dirs.rejects(folders, path)),
    )
}

impl RejectedLocalCover {
    /// The release's stored local cover, if `dirs` rejects it.
    fn find(
        db: &impl lyra_db::DbAccess,
        release_id: DbId,
        dirs: &CoverDirs,
        folders: &AudioFolders,
    ) -> Result<Option<Self>> {
        Ok(StoredCover::candidates(db, release_id)?
            .into_iter()
            .find(|stored| stored.source() == CoverSource::Local)
            .filter(|stored| dirs.rejects(folders, stored.path()))
            .map(|stored| Self {
                evidence: dirs.evidence_for(stored.path()),
                stored,
            }))
    }

    /// Whether every folder the rejection rests on lists, read off the async threads.
    fn evidence_lists(&self) -> bool {
        self.evidence.iter().all(|dir| lists_fully(dir))
    }

    /// The release's folders as they are now, if the record may still be acted on: the same
    /// cover, an unlocked release, still rejected, and resting on no folder that wasn't listed.
    /// To be called in the write.
    fn still_stands(
        &self,
        db: &impl DbAccess,
        folders: &AudioFolders,
        library_root: Option<&Path>,
    ) -> Result<Option<CoverDirs>> {
        let owner_id = self.stored.owner_db_id();
        if self.stored.current(db)?.is_none() || covers_locked(db, owner_id)? {
            return Ok(None);
        }
        let tracks = lyra_db::tracks::get_direct(db, owner_id)?;
        let dirs = cover_dirs_for_release(db, folders, owner_id, &tracks, library_root)?;
        let path = self.stored.path();
        let listed = dirs
            .evidence_for(path)
            .iter()
            .all(|dir| self.evidence.contains(dir));
        Ok((listed && dirs.rejects(folders, path)).then_some(dirs))
    }
}

/// Whether automatic local cover writes may touch the owner read as `owner_public_id`: it is the
/// same entity and unlocked.
fn local_cover_writable(
    db: &impl lyra_db::DbAccess,
    owner_id: DbId,
    owner_public_id: &str,
) -> Result<bool> {
    Ok(
        lyra_db::lookup::find_id_by_db_id(db, owner_id)?.as_deref() == Some(owner_public_id)
            && !covers_locked(db, owner_id)?,
    )
}

/// The local covers of the library's unlocked releases, as far as `scope` goes.
async fn resolve_local_covers_for_library(
    db: &lyra_db::DbAsync,
    library_id: DbId,
    library_root: Option<&Path>,
    scope: LocalCoverScope,
) -> Result<ResolvedCovers> {
    let (mut searches, mut failed) = (Vec::new(), Vec::new());
    let (releases, folders, roots) = db.read(|db| -> Result<_> {
        Ok((
            lyra_db::releases::get_direct(db, library_id)?,
            AudioFolders::of_library(db, library_id)?,
            MediaRoots::for_principal(db, None)?.for_covers(),
        ))
    })?;
    for batch in releases.chunks(LOCAL_COVER_BATCH) {
        db.read(|db| -> Result<()> {
            for release in batch {
                let Some(release_id) = release.db_id.clone().map(Into::<DbId>::into) else {
                    continue;
                };
                if release.locked.unwrap_or(false)
                    || lyra_db::lookup::find_id_by_db_id(db, release_id)?.as_deref()
                        != Some(release.id.as_str())
                    || (scope == LocalCoverScope::Rejected
                        && lyra_db::covers::get_source(db, release_id, CoverSource::Local)?
                            .is_none())
                {
                    continue;
                }
                let tracks = lyra_db::tracks::get_direct(db, release_id)?;
                match cover_dirs_for_release(db, &folders, release_id, &tracks, library_root) {
                    Ok(dirs) => {
                        let rejected = RejectedLocalCover::find(db, release_id, &dirs, &folders)?;
                        if scope == LocalCoverScope::Every || rejected.is_some() {
                            searches.push(((release_id, release.id.clone(), rejected), dirs.owned));
                        }
                    }
                    Err(err) => failed.push(err),
                }
            }
            Ok(())
        })?;
    }
    let mut resolved = ResolvedCovers {
        found: Vec::new(),
        rejected: Vec::new(),
        failed,
        folders,
    };
    for ((owner_id, owner_public_id, rejected), found) in
        search_local_covers(searches, roots).await?
    {
        match found {
            Ok(Some(path)) => resolved.found.push(FoundCover {
                owner_id,
                owner_public_id,
                path,
                replaces: rejected,
            }),
            Ok(None) => resolved.rejected.extend(rejected),
            Err(err) => resolved.failed.push(err),
        }
    }
    Ok(resolved)
}

/// Records the local covers `resolved` found and drops those it rejected, returning how many it
/// recorded, or an error naming the searches that failed once the rest are done.
async fn persist_resolved_covers(
    db: &lyra_db::DbAsync,
    library_id: DbId,
    library_root: Option<&Path>,
    resolved: ResolvedCovers,
) -> Result<usize> {
    let ResolvedCovers {
        found,
        rejected,
        failed: mut unresolved,
        folders,
    } = resolved;
    let persisted = if found.is_empty() {
        Ok(0)
    } else {
        sync_local_cover_metadata_from_resolved(db, found, &folders, library_root).await
    };
    match drop_rejected_local_covers(db, rejected, &folders, library_root).await {
        Ok(removed) => tracing::debug!(
            library_id = library_id.0,
            removed,
            "dropped local covers from folders that aren't their release's"
        ),
        Err(err) => unresolved.push(err),
    }
    match (persisted, unresolved.first()) {
        (persisted, None) => persisted,
        (persisted, Some(first)) => {
            let unresolved = anyhow::anyhow!(
                "{} release covers could not be resolved; first: {first:#}",
                unresolved.len()
            );
            Err(match persisted {
                Ok(_) => unresolved,
                Err(err) => err.context(unresolved),
            })
        }
    }
}

/// Checks the library's stored local covers against who its folders belong to now, as a scan's
/// last step, since a scan passes over releases whose audio is unchanged. A cover that no longer
/// passes gives way to one in the release's own folders, or is dropped. Returns how many were
/// replaced. Dropping the pass at an await leaves no write half done, and the next scan redoes it.
pub(crate) async fn revalidate_local_covers_for_library(
    db: &lyra_db::DbAsync,
    library_id: DbId,
    library_root: Option<&Path>,
) -> Result<usize> {
    let resolved =
        resolve_local_covers_for_library(db, library_id, library_root, LocalCoverScope::Rejected)
            .await?;
    persist_resolved_covers(db, library_id, library_root, resolved).await
}

/// Drops the stored local covers `rejected` names, provided the folders that decide it all list,
/// and returns how many it removed. A cover changed since it was read, an owner locked since, or
/// one whose folders turned out to be the release's after all or now include one not listed keeps
/// its record. Only the record goes: the image is a file of the library's.
async fn drop_rejected_local_covers(
    db: &lyra_db::DbAsync,
    rejected: Vec<RejectedLocalCover>,
    folders: &AudioFolders,
    library_root: Option<&Path>,
) -> Result<usize> {
    if rejected.is_empty() {
        return Ok(0);
    }
    let listed = file_work::map(rejected, |rejected| {
        rejected.evidence_lists().then_some(rejected)
    })
    .await
    .context("cover folder listing task panicked")?;

    let removed = db
        .write(|db| -> Result<usize> {
            let mut removed = 0;
            for rejected in listed.into_iter().flatten() {
                if rejected.still_stands(db, folders, library_root)?.is_none() {
                    continue;
                }
                let owner_id = rejected.stored.owner_db_id();
                let detached = lyra_db::covers::remove(db, owner_id, CoverSource::Local)?;
                removed += usize::from(detached.is_some());
            }
            Ok(removed)
        })
        .await?;
    db.read(|db| super::discard_listed_cover_files(db));
    Ok(removed)
}

/// A cancelled pass stops early and returns what it did so far, leaving the caller to check.
pub(crate) async fn sync_release_covers_for_library(
    db: &lyra_db::DbAsync,
    paths: CoverPaths<'_>,
    library_id: DbId,
    options: CoverSyncOptions,
    provider_filter: Option<&str>,
    cancel: &CancellationToken,
) -> Result<usize> {
    let schemes = id_schemes().await;
    let read = db.read(|db| -> Result<_> {
        let sorted_providers = active_providers(db)?.only(provider_filter);
        if sorted_providers.is_empty() {
            return Ok(None);
        }

        let folders = Arc::new(AudioFolders::of_library(db, library_id)?);
        let mut searches = Vec::new();
        for release in lyra_db::releases::get_direct(db, library_id)? {
            let Some(release_id) = release.db_id.map(Into::<DbId>::into) else {
                continue;
            };

            let tracks = lyra_db::tracks::get_direct(db, release_id)?;
            // The metadata pass after this one reports a cover search that fails.
            let Ok(dirs) =
                cover_dirs_for_release(db, &folders, release_id, &tracks, paths.library_root)
            else {
                continue;
            };
            let rejected_local = rejected_local_file(db, release_id, &dirs, &folders)?;
            let stored = stored_cover_files(db, release_id, rejected_local.as_deref())?;
            searches.push(((release_id, release.id, stored, rejected_local), dirs.owned));
        }

        let roots = stored_cover_roots(db)?;
        Ok(Some((sorted_providers, searches, roots, folders)))
    })?;
    let Some((sorted_providers, searches, roots, folders)) = read else {
        return Ok(0);
    };
    let roots = Arc::new(roots);
    let searched = file_work::map(
        searches,
        move |((release_id, public_id, stored, rejected_local), dirs)| {
            let local_cover = find_local_cover(&dirs, &roots).ok()?;
            let has_cover = local_cover.is_some() || any_cover_file(&stored, &roots);
            Some((release_id, public_id, has_cover, rejected_local))
        },
    )
    .await
    .context("cover file search task panicked")?;

    let resolve_contexts = db.read(|db| -> Result<_> {
        let mut contexts = Vec::new();
        for (release_id, public_id, has_cover, rejected_local) in searched.into_iter().flatten() {
            let Some(release) = lyra_db::releases::get_by_id(db, release_id)?
                .filter(|release| release.id == public_id)
            else {
                continue;
            };
            let Some(basis) = provider_sync_basis(db, release_id, &release.id, has_cover, options)?
                .map(|basis| {
                    basis.discounting_local(DiscountedLocal::of(
                        rejected_local,
                        &folders,
                        paths.library_root,
                    ))
                })
            else {
                continue;
            };

            let tracks = lyra_db::tracks::get_direct(db, release_id)?;
            let artists = lyra_db::artists::get(db, release_id)?;
            let library = library_for_release(db, release_id)?;
            let target_dir = configured_cover_dir_for_release(paths.covers_root, release_id);
            let external_ids = cover_external_ids(db, release_id, &schemes)?;
            let ctx = release_context_value(
                &release,
                &tracks,
                &artists,
                &external_ids,
                library.as_ref(),
            )?;
            let provider_contexts = sorted_providers
                .iter()
                .map(|provider| (provider.provider_id.clone(), ctx.clone()))
                .collect();

            contexts.push(CoverResolveContext {
                basis,
                release_title: release.release_title.clone(),
                target_dir,
                provider_contexts,
            });
        }

        Ok(contexts)
    })?;

    if resolve_contexts.is_empty() {
        return Ok(0);
    }

    let mut downloads = Vec::new();
    for ctx in resolve_contexts {
        if cancel.is_cancelled() {
            return Ok(0);
        }
        for (provider_id, release_context) in &ctx.provider_contexts {
            let cover_url = match resolve_provider_release_cover_url(
                &Published::background(cancel.clone()),
                provider_id,
                release_context,
                options.bypass_cache,
            )
            .await
            {
                Ok(Some(url)) => url,
                Ok(None) => continue,
                Err(err) => {
                    tracing::warn!(
                        provider = %provider_id,
                        error = %err,
                        "provider cover lookup failed while syncing release cover"
                    );
                    continue;
                }
            };

            downloads.push(CoverDownloadTask {
                basis: ctx.basis.clone(),
                release_title: ctx.release_title.clone(),
                provider_id: provider_id.clone(),
                cover_url,
                target_dir: ctx.target_dir.clone(),
            });
            break; // first provider with a URL wins
        }
    }

    if downloads.is_empty() {
        return Ok(0);
    }

    let concurrency = Arc::new(Semaphore::new(8));
    let mut tasks = JoinSet::new();

    for dl in downloads {
        let permit = tokio::select! {
            biased;
            () = cancel.cancelled() => break,
            permit = concurrency.clone().acquire_owned() => {
                permit.map_err(|_| anyhow!("download semaphore closed"))?
            }
        };
        let db = db.clone();
        tasks.spawn(async move {
            let result = execute_cover_download(db, dl).await;
            drop(permit);
            result
        });
    }

    let mut synced = 0usize;
    while let Some(result) = tasks.join_next().await {
        match result {
            Ok(true) => synced += 1,
            Ok(false) => {}
            Err(err) => {
                tracing::warn!(error = %err, "cover download task panicked");
            }
        }
    }

    Ok(synced)
}

async fn cover_file_metadata(path: &Path) -> Result<(String, Option<String>, String)> {
    let hash = {
        let path = path.to_path_buf();
        file_work::run(move || read_cover_hash(&path))
            .await
            .context("cover metadata computation task panicked")??
    };
    // Only syncs record a library file as a cover.
    let blurhash = cover_blurhash(path.to_path_buf(), DecodeClass::Background).await?;
    Ok((hash, blurhash, cover_mime_from_path(path).to_string()))
}

/// Records the image at `cover_path` as the local cover of the owner read as `owner_public_id`,
/// unless it was removed or locked since. Returns whether the record changed.
pub(super) async fn upsert_local_cover_metadata(
    db: &lyra_db::DbAsync,
    owner_id: DbId,
    owner_public_id: &str,
    cover_path: &Path,
) -> Result<bool> {
    if !cover_path.is_file() {
        return Ok(false);
    }

    let (hash, blurhash, mime_type) = cover_file_metadata(cover_path).await?;
    let path_str = cover_path.to_string_lossy().into_owned();
    let applies = |db: &dyn DbAccess| -> Result<bool> {
        if !local_cover_writable(&db, owner_id, owner_public_id)? {
            return Ok(false);
        }
        Ok(
            !lyra_db::covers::get_source(&db, owner_id, CoverSource::Local)?
                .is_some_and(|existing| existing.hash == hash && existing.path == path_str),
        )
    };
    // An unchanged cover takes no write, which would count as a catalog change.
    if !db.read(|db| applies(db))? {
        return Ok(false);
    }
    db.write(|db| {
        if !applies(db)? {
            return Ok(false);
        }
        let cover = Cover {
            db_id: None,
            id: nanoid(),
            path: path_str.clone(),
            mime_type,
            hash: hash.clone(),
            blurhash,
            provider_id: None,
        };
        lyra_db::covers::upsert(db, owner_id, CoverSource::Local, cover)?;
        Ok(true)
    })
    .await
}

/// Records the release's library cover as its local cover, leaving a locked release alone. With
/// none to record, drops a stored local cover that isn't the release's, then removes its covers
/// from any source whose file is confirmed gone. Returns the cover found and whether its record
/// changed. Judging folders takes every album in them to have been applied, as a scan's have by
/// its artifact stage.
pub(crate) async fn record_local_release_cover(
    db: &lyra_db::DbAsync,
    folders: &AudioFolders,
    release_id: DbId,
    library_root: Option<&Path>,
) -> Result<Option<(PathBuf, bool)>> {
    let read = db.read(|db| -> Result<_> {
        let Some(release) = lyra_db::releases::get_by_id(db, release_id)? else {
            return Ok(None);
        };
        if release.locked.unwrap_or(false) {
            return Ok(None);
        }
        let tracks = lyra_db::tracks::get_direct(db, release_id)?;
        let dirs = cover_dirs_for_release(db, folders, release_id, &tracks, library_root)?;
        let rejected = RejectedLocalCover::find(db, release_id, &dirs, folders)?;
        let roots = MediaRoots::for_principal(db, None)?.for_covers();
        Ok(Some((release.id, dirs.owned, rejected, roots)))
    })?;
    let Some((public_id, dirs, rejected, roots)) = read else {
        return Ok(None);
    };
    let recorded = match search_local_cover(dirs, roots).await? {
        Some(cover_path) => {
            let changed = match rejected {
                Some(rejected) => {
                    let found = FoundCover {
                        owner_id: release_id,
                        owner_public_id: public_id,
                        path: cover_path.clone(),
                        replaces: Some(rejected),
                    };
                    sync_local_cover_metadata_from_resolved(db, vec![found], folders, library_root)
                        .await?
                        > 0
                }
                None => {
                    upsert_local_cover_metadata(db, release_id, &public_id, &cover_path).await?
                }
            };
            Some((cover_path, changed))
        }
        None => {
            drop_rejected_local_covers(db, rejected.into_iter().collect(), folders, library_root)
                .await?;
            None
        }
    };
    forget_gone_covers(db, release_id).await?;
    Ok(recorded)
}

/// Removes the owner's covers from every source whose file is confirmed gone, unless the owner is
/// locked, so it shows its next cover. Returns how many were removed.
pub(crate) async fn forget_gone_covers(db: &lyra_db::DbAsync, owner_id: DbId) -> Result<usize> {
    let candidates = db.read(|db| -> Result<_> {
        if covers_locked(db, owner_id)? {
            return Ok(None);
        }
        Ok(Some(StoredCover::candidates(db, owner_id)?))
    })?;
    let Some(candidates) = candidates else {
        return Ok(0);
    };
    let stale = confirmed_stale(candidates).await?;
    if stale.is_empty() {
        return Ok(0);
    }
    db.write(|db| {
        // An owner locked since the read keeps its covers.
        if covers_locked(db, owner_id)? {
            return Ok(0);
        }
        super::stale::remove_stale(db, &stale)
    })
    .await
}

/// A library's stored covers whose file is confirmed gone, as the sweep found them.
#[derive(Default)]
struct GoneCovers {
    /// Local covers, each with the library file found to replace it.
    replaced: Vec<(StoredCover, PathBuf)>,
    /// Those with no file to replace them.
    removed: Vec<StoredCover>,
    /// The errors of the searches that failed.
    failed: Vec<anyhow::Error>,
}

/// Those of `candidates` whose file is confirmed gone.
async fn gone_among(candidates: Vec<StoredCover>) -> Result<Vec<StoredCover>> {
    let checked = file_work::map(candidates, |candidate| {
        confirmed_gone(candidate.path()).then_some(candidate)
    })
    .await
    .context("cover file search task panicked")?;
    Ok(checked.into_iter().flatten().collect())
}

async fn find_gone_covers(
    db: &lyra_db::DbAsync,
    library_id: DbId,
    library_root: Option<&Path>,
) -> Result<GoneCovers> {
    let (release_covers, artist_covers) = db.read(|db| -> Result<_> {
        // A missing release's or artist's cover is as likely gone with its files as replaced.
        let availability = crate::services::catalog::Availability::of(db)?;
        let mut release_covers = Vec::new();
        for release in lyra_db::releases::get_direct(db, library_id)? {
            let Some(release_id) = release.db_id.map(DbId::from) else {
                continue;
            };
            if release.locked.unwrap_or(false) || !availability.release(release_id) {
                continue;
            }
            release_covers.extend(StoredCover::candidates(db, release_id)?);
        }
        let mut artist_covers = Vec::new();
        for artist in lyra_db::artists::get_by_library(db, library_id)? {
            let Some(artist_id) = artist.db_id.map(DbId::from) else {
                continue;
            };
            if artist.locked.unwrap_or(false) || !availability.artist(artist_id) {
                continue;
            }
            artist_covers.extend(StoredCover::candidates(db, artist_id)?);
        }
        Ok((release_covers, artist_covers))
    })?;

    let mut gone = GoneCovers {
        removed: gone_among(artist_covers).await?,
        ..GoneCovers::default()
    };
    let (local, other): (Vec<_>, Vec<_>) = gone_among(release_covers)
        .await?
        .into_iter()
        .partition(|stale| stale.source() == CoverSource::Local);
    gone.removed.extend(other);

    let mut searches = Vec::new();
    let roots = db.read(|db| -> Result<_> {
        let folders = if local.is_empty() {
            AudioFolders::default()
        } else {
            AudioFolders::of_library(db, library_id)?
        };
        for stale in local {
            if stale.current(db)?.is_none() {
                continue;
            }
            let owner_id = stale.owner_db_id();
            let tracks = lyra_db::tracks::get_direct(db, owner_id)?;
            match cover_dirs_for_release(db, &folders, owner_id, &tracks, library_root) {
                Ok(dirs) => searches.push((stale, dirs.owned)),
                Err(err) => gone.failed.push(err),
            }
        }
        Ok(MediaRoots::for_principal(db, None)?.for_covers())
    })?;
    for (stale, found) in search_local_covers(searches, roots).await? {
        match found {
            Ok(Some(path)) => gone.replaced.push((stale, path)),
            Ok(None) => gone.removed.push(stale),
            Err(err) => gone.failed.push(err),
        }
    }
    Ok(gone)
}

/// Searches again for the covers of `library_id`'s releases and artists whose file is confirmed
/// gone, as a library sync's last step, since a sync passes over releases whose audio is
/// unchanged. A local cover found again in the library replaces the record; any other is removed,
/// so the owner shows its next cover. Locked owners, and covers changed since they were found gone,
/// are left alone, and failures are logged rather than stopping the rest. Returns how many covers
/// were removed. Dropping the pass at an await leaves no write half done, and the next sync redoes
/// it.
pub(crate) async fn refresh_gone_covers_for_library(
    db: &lyra_db::DbAsync,
    library_id: DbId,
    library_root: Option<&Path>,
) -> Result<usize> {
    let gone = find_gone_covers(db, library_id, library_root).await?;
    Ok(apply_gone_covers(db, library_id, gone).await)
}

async fn apply_gone_covers(db: &lyra_db::DbAsync, library_id: DbId, gone: GoneCovers) -> usize {
    let GoneCovers {
        replaced,
        removed,
        mut failed,
    } = gone;
    let hashed = file_work::map(replaced, |(stale, path)| {
        let hash = read_cover_hash(&path)?;
        Ok((stale, path, hash))
    })
    .await;
    let computed = match hashed {
        Ok(hashed) => {
            futures::stream::iter(hashed)
                .map(|hashed: Result<_>| async move {
                    let (stale, path, hash) = hashed?;
                    let cover = Cover {
                        db_id: None,
                        id: nanoid(),
                        mime_type: cover_mime_from_path(&path).to_string(),
                        blurhash: cover_blurhash(path.clone(), DecodeClass::Background).await?,
                        path: path.to_string_lossy().into_owned(),
                        hash,
                        provider_id: None,
                    };
                    Ok((stale, cover))
                })
                .buffered(BACKGROUND_DECODES)
                .collect::<Vec<Result<_>>>()
                .await
        }
        Err(err) => vec![Err(anyhow!("cover metadata task failed: {err}"))],
    };

    // A write each, so one that fails leaves the others to apply.
    for replacement in computed {
        let result = match replacement {
            Ok((stale, cover)) => {
                db.write(|db| -> Result<()> {
                    // A cover changed, or whose file came back, since the read keeps its record.
                    if stale.still_gone(db)? && !covers_locked(db, stale.owner_db_id())? {
                        lyra_db::covers::upsert(
                            db,
                            stale.owner_db_id(),
                            CoverSource::Local,
                            cover,
                        )?;
                    }
                    Ok(())
                })
                .await
            }
            Err(err) => Err(err),
        };
        if let Err(err) = result {
            failed.push(err);
        }
    }
    let mut removed_count = 0;
    for stale in &removed {
        let result = db
            .write(|db| {
                if covers_locked(db, stale.owner_db_id())? {
                    return Ok(0);
                }
                super::stale::remove_stale(db, std::slice::from_ref(stale))
            })
            .await;
        match result {
            Ok(count) => removed_count += count,
            Err(err) => failed.push(err),
        }
    }

    if let Some(first) = failed.first() {
        tracing::warn!(
            library_id = library_id.0,
            failed = failed.len(),
            error = %format_args!("{first:#}"),
            "covers whose file is gone could not all be searched for, replaced or removed"
        );
    }
    removed_count
}

/// The file and hash of a stored cover, to tell whether it changed since a read.
type StoredFile = Option<(String, String)>;

fn stored_local_file(db: &impl lyra_db::DbAccess, owner_id: DbId) -> Result<StoredFile> {
    Ok(
        lyra_db::covers::get_source(db, owner_id, CoverSource::Local)?
            .map(|cover| (cover.path, cover.hash)),
    )
}

struct PendingCover {
    found: FoundCover,
    stored: StoredFile,
}

struct ComputedCover {
    owner_id: DbId,
    owner_public_id: String,
    replaces: Option<RejectedLocalCover>,
    stored: StoredFile,
    path: String,
    mime_type: String,
    hash: String,
    blurhash: Option<String>,
}

async fn sync_local_cover_metadata_from_resolved(
    db: &lyra_db::DbAsync,
    resolved: Vec<FoundCover>,
    folders: &AudioFolders,
    library_root: Option<&Path>,
) -> Result<usize> {
    let pending = db.read(|db| {
        resolved
            .into_iter()
            .map(|found| {
                let stored = stored_local_file(db, found.owner_id)?;
                Ok(PendingCover { found, stored })
            })
            .collect::<Result<Vec<_>>>()
    })?;

    let checked = file_work::map(pending, |PendingCover { found, stored }| {
        if found
            .replaces
            .as_ref()
            .is_some_and(|rejected| !rejected.evidence_lists())
        {
            return None;
        }
        let hash = match read_cover_hash(&found.path) {
            Ok(hash) => hash,
            Err(err) => return Some(Err(err)),
        };
        let path = found.path.to_string_lossy().into_owned();
        if stored
            .as_ref()
            .is_some_and(|known| known.0 == path && known.1 == hash)
        {
            return None;
        }
        let computed = ComputedCover {
            owner_id: found.owner_id,
            owner_public_id: found.owner_public_id,
            replaces: found.replaces,
            stored,
            mime_type: cover_mime_from_path(&found.path).to_string(),
            blurhash: None,
            path,
            hash,
        };
        Some(Ok((computed, found.path)))
    })
    .await
    .context("cover metadata task panicked")?;
    let (mut changed, mut unreadable) = (Vec::new(), Vec::new());
    for checked in checked.into_iter().flatten() {
        match checked {
            Ok(changed_cover) => changed.push(changed_cover),
            Err(err) => unreadable.push(err),
        }
    }
    let computed = futures::stream::iter(changed)
        .map(|(mut computed, source)| async move {
            computed.blurhash = cover_blurhash(source, DecodeClass::Background).await?;
            anyhow::Ok(computed)
        })
        .buffered(BACKGROUND_DECODES)
        .try_collect::<Vec<_>>()
        .await?;
    if computed.is_empty() && unreadable.is_empty() {
        return Ok(0);
    }

    let count = db
        .write(|db| {
            let mut allowed = Vec::with_capacity(computed.len());
            for c in computed {
                if let Some(rejected) = &c.replaces {
                    let Some(dirs) = rejected.still_stands(db, folders, library_root)? else {
                        continue;
                    };
                    if !Path::new(&c.path)
                        .parent()
                        .is_some_and(|dir| dirs.owns(dir))
                    {
                        continue;
                    }
                }
                allowed.push(c);
            }
            let mut count = 0;
            for c in allowed {
                // A release removed or locked since the scan read it, or whose local cover
                // changed, keeps what it has.
                if !local_cover_writable(db, c.owner_id, &c.owner_public_id)?
                    || stored_local_file(db, c.owner_id)? != c.stored
                {
                    continue;
                }
                let cover = Cover {
                    db_id: None,
                    id: nanoid(),
                    path: c.path,
                    mime_type: c.mime_type,
                    hash: c.hash,
                    blurhash: c.blurhash,
                    provider_id: None,
                };
                lyra_db::covers::upsert(db, c.owner_id, CoverSource::Local, cover)?;
                count += 1;
            }
            anyhow::Ok(count)
        })
        .await?;

    tracing::info!(count, "persisted release cover metadata");
    if let Some(first) = unreadable.first() {
        anyhow::bail!(
            "{} release covers could not be read; first: {first:#}",
            unreadable.len()
        );
    }
    Ok(count)
}

/// Fetches provider covers for the library's releases that may get one, then records the local
/// covers found beside their audio files.
/// A cancelled pass stops early and returns what it did so far, leaving the caller to check.
pub(crate) async fn sync_and_persist_release_covers_for_library(
    db: &lyra_db::DbAsync,
    paths: CoverPaths<'_>,
    library_id: DbId,
    options: CoverSyncOptions,
    provider_filter: Option<&str>,
    cancel: &CancellationToken,
) -> Result<usize> {
    sync_release_covers_for_library(db, paths, library_id, options, provider_filter, cancel)
        .await?;
    // No write here pauses partway, so dropping the local pass leaves none half done.
    let local = async {
        let resolved = resolve_local_covers_for_library(
            db,
            library_id,
            paths.library_root,
            LocalCoverScope::Every,
        )
        .await?;
        persist_resolved_covers(db, library_id, paths.library_root, resolved).await
    };
    let persisted = tokio::select! {
        biased;
        () = cancel.cancelled() => return Ok(0),
        persisted = local => persisted?,
    };
    tracing::debug!(
        library_id = library_id.0,
        persisted,
        "synced library release cover metadata"
    );
    Ok(persisted)
}

#[cfg(test)]
mod tests {
    use std::fs as std_fs;

    use super::*;
    use lyra_db::fixtures::insert_release;
    use lyra_db::test_db::new_test_db;

    /// A provider cover as a download gives it.
    fn downloaded_cover() -> ValidatedCover {
        let mut bytes = std::io::Cursor::new(Vec::new());
        ::image::RgbImage::new(1, 1)
            .write_to(&mut bytes, ::image::ImageFormat::Png)
            .expect("encode png");
        validate_cover(bytes.into_inner()).expect("a cover")
    }

    const PNG_1X1: &[u8] = &[
        0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D, 0x49, 0x48, 0x44,
        0x52, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x04, 0x00, 0x00, 0x00, 0xB5,
        0x1C, 0x0C, 0x02, 0x00, 0x00, 0x00, 0x0B, 0x49, 0x44, 0x41, 0x54, 0x78, 0xDA, 0x63, 0xFC,
        0xFF, 0x1F, 0x00, 0x03, 0x03, 0x02, 0x00, 0xEF, 0xBF, 0x55, 0x3A, 0x00, 0x00, 0x00, 0x00,
        0x49, 0x45, 0x4E, 0x44, 0xAE, 0x42, 0x60, 0x82,
    ];

    fn write_test_cover() -> anyhow::Result<PathBuf> {
        let path = std::env::temp_dir().join(format!("lyra-test-cover-{}.png", nanoid()));
        std_fs::write(&path, PNG_1X1)?;
        Ok(path)
    }

    #[tokio::test]
    async fn download_cover_refuses_a_provider_without_a_registered_cover_handler()
    -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;

        let error = download_cover(
            "unregistered-cover-provider",
            EntityType::Release,
            "http://127.0.0.1:9/cover.png",
            DecodeClass::Background,
        )
        .await
        .expect_err("no plugin owns the handler the URL came from");

        assert!(
            error
                .to_string()
                .contains("no longer has a release cover handler"),
            "{error:#}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_failed_cover_write_names_no_path() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let blocker = dir.path().join("Private");
        std_fs::write(&blocker, "a file where the cover directory goes")?;
        let error = write_cover_image(&blocker.join("cover.png"), b"image")
            .await
            .expect_err("the directory can't be made");
        assert!(!format!("{error:#}").contains("Private"), "{error:#}");
        Ok(())
    }

    #[tokio::test]
    async fn recording_the_same_local_cover_twice_changes_nothing() -> anyhow::Result<()> {
        let db = lyra_db::DbAsync::new(new_test_db()?);
        let release_id = db.write(|db| insert_release(db, "Release")).await?;
        let cover_path = write_test_cover()?;

        let public_id = release_public_id(&db, release_id).await?;
        let inserted =
            upsert_local_cover_metadata(&db, release_id, &public_id, &cover_path).await?;
        let inserted_again =
            upsert_local_cover_metadata(&db, release_id, &public_id, &cover_path).await?;

        assert!(inserted);
        assert!(!inserted_again);

        let _ = std_fs::remove_file(cover_path);
        Ok(())
    }

    async fn release_public_id(db: &lyra_db::DbAsync, release_id: DbId) -> anyhow::Result<String> {
        Ok(db
            .read(|db| lyra_db::releases::get_by_id(db, release_id))?
            .expect("release exists")
            .id)
    }

    async fn found_cover(
        db: &lyra_db::DbAsync,
        owner_id: DbId,
        path: &Path,
    ) -> anyhow::Result<FoundCover> {
        Ok(FoundCover {
            owner_id,
            owner_public_id: release_public_id(db, owner_id).await?,
            path: path.to_path_buf(),
            replaces: None,
        })
    }

    #[tokio::test]
    async fn resolved_covers_are_recorded_only_when_they_changed() -> anyhow::Result<()> {
        let db = lyra_db::DbAsync::new(new_test_db()?);
        let release_id = db.write(|db| insert_release(db, "Release")).await?;
        let root = tempfile::tempdir()?;
        let cover_path = root.path().join("cover.png");
        std_fs::write(&cover_path, PNG_1X1)?;
        let sync = || async {
            let found = found_cover(&db, release_id, &cover_path).await?;
            sync_local_cover_metadata_from_resolved(
                &db,
                vec![found],
                &AudioFolders::default(),
                None,
            )
            .await
        };

        assert_eq!(sync().await?, 1);
        let changes = db.read(|db| db.catalog_stamp());
        assert_eq!(sync().await?, 0);
        assert_eq!(
            db.read(|db| db.catalog_stamp()),
            changes,
            "an unchanged cover takes no write"
        );

        std_fs::write(&cover_path, [PNG_1X1, b"changed"].concat())?;
        assert_eq!(sync().await?, 1);

        std_fs::remove_file(&cover_path)?;
        let err = sync()
            .await
            .expect_err("a file gone since it was found can't be read");
        assert!(err.to_string().contains("could not be read"), "{err:#}");
        Ok(())
    }

    #[tokio::test]
    async fn a_local_cover_stays_off_an_id_reused_since_the_read() -> anyhow::Result<()> {
        let db = lyra_db::DbAsync::new(new_test_db()?);
        let release_id = db.write(|db| insert_release(db, "Release")).await?;
        let root = tempfile::tempdir()?;
        let cover_path = root.path().join("cover.png");
        std_fs::write(&cover_path, PNG_1X1)?;
        let found = found_cover(&db, release_id, &cover_path).await?;
        let public_id = found.owner_public_id.clone();

        db.write(|db| db.exec_mut(agdb::QueryBuilder::remove().ids(release_id).query()))
            .await?;
        let reused = db.write(|db| insert_release(db, "Reused")).await?;
        assert_eq!(
            reused, release_id,
            "agdb hands the freed id to the next node"
        );

        assert_eq!(
            sync_local_cover_metadata_from_resolved(
                &db,
                vec![found],
                &AudioFolders::default(),
                None
            )
            .await?,
            0
        );
        assert!(!upsert_local_cover_metadata(&db, release_id, &public_id, &cover_path).await?);
        assert!(
            db.read(|db| lyra_db::covers::get(db, release_id))?
                .is_none(),
            "the new release took the old one's cover"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_release_locked_since_the_read_keeps_its_covers() -> anyhow::Result<()> {
        let db = lyra_db::DbAsync::new(new_test_db()?);
        let release_id = db.write(|db| insert_release(db, "Release")).await?;
        let root = tempfile::tempdir()?;
        let cover_path = root.path().join("cover.png");
        std_fs::write(&cover_path, PNG_1X1)?;
        let found = found_cover(&db, release_id, &cover_path).await?;
        let public_id = found.owner_public_id.clone();

        db.write(|db| -> anyhow::Result<()> {
            let mut release =
                lyra_db::releases::get_by_id(db, release_id)?.expect("release exists");
            release.locked = Some(true);
            lyra_db::releases::update(db, &release)?;
            Ok(())
        })
        .await?;

        assert_eq!(
            sync_local_cover_metadata_from_resolved(
                &db,
                vec![found],
                &AudioFolders::default(),
                None
            )
            .await?,
            0
        );
        assert!(!upsert_local_cover_metadata(&db, release_id, &public_id, &cover_path).await?);
        assert!(
            db.read(|db| lyra_db::covers::get(db, release_id))?
                .is_none()
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_provider_cover_is_kept_beside_the_library_cover() -> anyhow::Result<()> {
        let db = lyra_db::DbAsync::new(new_test_db()?);
        let release_id = db.write(|db| insert_release(db, "Release")).await?;
        let root = tempfile::tempdir()?;
        let library_cover = root
            .path()
            .join("library")
            .join("Release")
            .join("cover.png");
        std_fs::create_dir_all(library_cover.parent().unwrap())?;
        std_fs::write(&library_cover, PNG_1X1)?;
        let public_id = release_public_id(&db, release_id).await?;
        upsert_local_cover_metadata(&db, release_id, &public_id, &library_cover).await?;

        let covers_root = root.path().join("covers");
        let target_dir = configured_cover_dir_for_release(&covers_root, release_id);
        let replace = CoverSyncOptions {
            update: CoverUpdate::Replace,
            bypass_cache: false,
        };
        let mut saved = Vec::new();
        for _ in 0..2 {
            let basis = db
                .read(|db| -> anyhow::Result<_> {
                    let public_id = lyra_db::releases::get_by_id(db, release_id)?
                        .expect("release exists")
                        .id;
                    provider_sync_basis(db, release_id, &public_id, false, replace)
                })?
                .expect("replacing is allowed");
            saved.push(
                save_provider_cover(&db, &basis, &target_dir, "provider", &downloaded_cover())
                    .await?
                    .expect("the basis still holds"),
            );
        }
        let (first, second) = (&saved[0], &saved[1]);

        assert!(
            first.is_file(),
            "the replaced provider file waits on the list"
        );
        super::super::discards::discard_listed(&db, &covers_root).await?;
        assert!(library_cover.is_file());
        assert!(!first.exists(), "the replaced provider file is discarded");
        assert!(second.is_file());
        let (local, provider) = db.read(|db| -> anyhow::Result<_> {
            Ok((
                lyra_db::covers::get_source(db, release_id, CoverSource::Local)?,
                lyra_db::covers::get_source(db, release_id, CoverSource::Provider)?,
            ))
        })?;
        let local = local.expect("the local cover stays recorded");
        assert_eq!(PathBuf::from(local.path), library_cover);
        let provider = provider.expect("the provider cover is recorded");
        assert_eq!(&PathBuf::from(&provider.path), second);
        assert_eq!(provider.provider_id.as_deref(), Some("provider"));
        Ok(())
    }

    #[tokio::test]
    async fn a_locked_release_gets_no_local_cover_recorded() -> anyhow::Result<()> {
        let db = lyra_db::DbAsync::new(new_test_db()?);
        let release_id = db
            .write(|db| -> anyhow::Result<_> {
                let release_id = insert_release(db, "Release")?;
                let mut release =
                    lyra_db::releases::get_by_id(db, release_id)?.expect("release exists");
                release.locked = Some(true);
                lyra_db::releases::update(db, &release)?;
                Ok(release_id)
            })
            .await?;

        assert!(
            record_local_release_cover(&db, &AudioFolders::default(), release_id, None)
                .await?
                .is_none()
        );
        assert!(
            db.read(|db| lyra_db::covers::sources(db, release_id))?
                .is_empty()
        );
        Ok(())
    }

    #[tokio::test]
    async fn provider_sync_records_only_while_its_basis_holds() -> anyhow::Result<()> {
        let db = lyra_db::DbAsync::new(new_test_db()?);
        let release_id = db.write(|db| insert_release(db, "Release")).await?;
        let public_id = db
            .read(|db| lyra_db::releases::get_by_id(db, release_id))?
            .expect("release exists")
            .id;
        let root = tempfile::tempdir()?;
        let covers_root = root.path().join("covers");
        let target_dir = configured_cover_dir_for_release(&covers_root, release_id);
        let fetch_missing = CoverSyncOptions::default();
        let replace = CoverSyncOptions {
            update: CoverUpdate::Replace,
            bypass_cache: false,
        };
        let basis = |options| {
            let db = db.clone();
            let public_id = public_id.clone();
            async move { db.read(|db| provider_sync_basis(db, release_id, &public_id, false, options)) }
        };
        let save = |basis: ProviderSyncBasis| {
            let db = db.clone();
            let target_dir = target_dir.clone();
            async move {
                save_provider_cover(&db, &basis, &target_dir, "provider", &downloaded_cover()).await
            }
        };

        assert!(
            db.read(|db| provider_sync_basis(db, release_id, &public_id, true, fetch_missing))?
                .is_none(),
            "a local cover means no fetch"
        );
        assert!(
            basis(CoverSyncOptions::SKIP).await?.is_none(),
            "skipping covers fetches none, even for a cover-less release"
        );

        // A cover arrives while a fetch for a cover-less release is under way.
        let missing = basis(fetch_missing).await?.expect("no cover yet");
        let replacing = basis(replace).await?.expect("replacing is allowed");
        save(replacing).await?.expect("the first replace records");
        assert!(save(missing).await?.is_none());

        // The provider cover changes, as a user's choice would, while a replace is under way.
        let stale = basis(replace).await?.expect("replacing is allowed");
        let current = basis(replace).await?.expect("replacing is allowed");
        save(current).await?.expect("recorded");
        assert!(save(stale).await?.is_none());

        // The release is locked while a replace is under way.
        let unlocked = basis(replace).await?.expect("replacing is allowed");
        db.write(|db| -> anyhow::Result<()> {
            let mut release =
                lyra_db::releases::get_by_id(db, release_id)?.expect("release exists");
            release.locked = Some(true);
            lyra_db::releases::update(db, &release)?;
            Ok(())
        })
        .await?;
        assert!(save(unlocked).await?.is_none());
        assert!(basis(replace).await?.is_none());
        Ok(())
    }

    /// A release whose local cover is recorded at `cover` and pinned, with the file removed.
    async fn pinned_local_cover(db: &lyra_db::DbAsync, cover: &Path) -> anyhow::Result<DbId> {
        let release_id = db.write(|db| insert_release(db, "Release")).await?;
        std_fs::create_dir_all(cover.parent().expect("parent"))?;
        std_fs::write(cover, PNG_1X1)?;
        let public_id = release_public_id(db, release_id).await?;
        upsert_local_cover_metadata(db, release_id, &public_id, cover).await?;
        db.write(|db| lyra_db::covers::select(db, release_id, Some(CoverSource::Local)))
            .await?;
        Ok(release_id)
    }

    async fn local_pin(db: &lyra_db::DbAsync, release_id: DbId) -> anyhow::Result<bool> {
        db.read(|db| {
            Ok(
                lyra_db::covers::get_source(db, release_id, CoverSource::Local)?.is_some()
                    && lyra_db::covers::selection(db, release_id)? == Some(CoverSource::Local),
            )
        })
    }

    #[tokio::test]
    async fn a_missing_disc_folder_keeps_the_local_cover_and_pin() -> anyhow::Result<()> {
        let db = lyra_db::DbAsync::new(new_test_db()?);
        let root = tempfile::tempdir()?;
        let album = root.path().join("Album");
        std_fs::create_dir_all(album.join("CD1"))?;
        let release_id = pinned_local_cover(&db, &album.join("CD2").join("cover.png")).await?;
        // The disc folder goes away, as an unmounted disc would, while its sibling and parent
        // stay reachable.
        std_fs::remove_dir_all(album.join("CD2"))?;

        assert!(
            record_local_release_cover(
                &db,
                &AudioFolders::default(),
                release_id,
                Some(root.path())
            )
            .await?
            .is_none()
        );
        assert!(local_pin(&db, release_id).await?);
        Ok(())
    }

    #[tokio::test]
    async fn a_folder_that_fails_to_list_keeps_the_local_cover() -> anyhow::Result<()> {
        use std::os::unix::fs::PermissionsExt;

        let db = lyra_db::DbAsync::new(new_test_db()?);
        let root = tempfile::tempdir()?;
        let folder = root.path().join("Album");
        let release_id = pinned_local_cover(&db, &folder.join("cover.png")).await?;
        std_fs::remove_file(folder.join("cover.png"))?;
        std_fs::set_permissions(&folder, std_fs::Permissions::from_mode(0o000))?;
        if std_fs::read_dir(&folder).is_ok() {
            std_fs::set_permissions(&folder, std_fs::Permissions::from_mode(0o755))?;
            return Ok(());
        }

        let result = record_local_release_cover(
            &db,
            &AudioFolders::default(),
            release_id,
            Some(root.path()),
        )
        .await;
        std_fs::set_permissions(&folder, std_fs::Permissions::from_mode(0o755))?;
        assert!(result?.is_none());
        assert!(local_pin(&db, release_id).await?);
        Ok(())
    }

    /// A read file at `path` in the library, on a new track of `release`, which is returned.
    fn insert_library_track(
        db: &mut impl DbAccessMut,
        library: DbId,
        release: DbId,
        path: &Path,
    ) -> anyhow::Result<DbId> {
        use agdb::QueryBuilder;

        let name = path.file_name().expect("file").to_string_lossy();
        let entry = lyra_db::Entry {
            db_id: None,
            id: nanoid(),
            full_path: path.to_path_buf(),
            kind: lyra_db::entries::EntryKind::File,
            file_kind: Some("audio".to_string()),
            name: name.into_owned(),
            hash: None,
            size: 1,
            file_modified_at_ms: 1,
            file_created_at_ms: 1,
            synced_at_ms: Some(1),
            missing_at_ms: None,
            rejected_at_ms: None,
            lrc_size: None,
            lrc_modified_at_ms: None,
        };
        let entry = db
            .exec_mut(QueryBuilder::insert().element(&entry).query())?
            .ids()[0];
        let source = lyra_db::TrackSource {
            db_id: None,
            id: nanoid(),
            source_kind: "embedded_tags".to_string(),
            identity: format!("entry:{}:embedded", entry.0),
            is_primary: true,
            start_ms: None,
            end_ms: None,
            container: None,
            codec: None,
            codec_version: None,
            sample_rate_hz: None,
            channel_count: None,
            bit_depth: None,
            bitrate_bps: None,
            file_duration_ms: None,
            pinned: None,
            track_gain_db: None,
            album_gain_db: None,
        };
        let source = db
            .exec_mut(QueryBuilder::insert().element(&source).query())?
            .ids()[0];
        let track = lyra_db::fixtures::insert_track(db, "Track")?;
        for (from, to) in [
            (library, entry),
            (release, track),
            (track, source),
            (source, entry),
        ] {
            lyra_db::fixtures::link_track(db, from, to)?;
        }
        Ok(track)
    }

    /// A release with tracks in `Set/A` and `Disc/B`, the latter not there, and a pinned local
    /// cover at `Set/cover.png`, a folder it shares with another release. `Set/A` holds an image
    /// that could replace it.
    struct SplitRelease {
        db: lyra_db::DbAsync,
        root: tempfile::TempDir,
        library: DbId,
        release: DbId,
        other: DbId,
        wrong: PathBuf,
        replacement: PathBuf,
        set_a_track: DbId,
    }

    impl SplitRelease {
        async fn new() -> anyhow::Result<Self> {
            let db = lyra_db::DbAsync::new(new_test_db()?);
            let root = tempfile::tempdir()?;
            let wrong = root.path().join("Set/cover.png");
            let replacement = root.path().join("Set/A/cover.png");
            std_fs::create_dir_all(replacement.parent().expect("parent"))?;
            std_fs::write(&wrong, PNG_1X1)?;
            std_fs::write(&replacement, PNG_1X1)?;
            let (library, release, other, set_a_track) = db
                .write(|db| -> anyhow::Result<_> {
                    let library = lyra_db::test_db::insert_library(
                        db,
                        "Music",
                        root.path().to_str().expect("UTF-8 temp path"),
                    )?;
                    let release = insert_release(db, "Release")?;
                    let other = insert_release(db, "Other")?;
                    for owner in [release, other] {
                        lyra_db::fixtures::connect(db, library, owner)?;
                    }
                    let set_a_track = insert_library_track(
                        db,
                        library,
                        release,
                        &root.path().join("Set/A/one.flac"),
                    )?;
                    insert_library_track(
                        db,
                        library,
                        release,
                        &root.path().join("Disc/B/two.flac"),
                    )?;
                    insert_library_track(
                        db,
                        library,
                        other,
                        &root.path().join("Set/C/three.flac"),
                    )?;
                    Ok((library, release, other, set_a_track))
                })
                .await?;
            stored(&db, release, CoverSource::Local, &wrong).await?;
            db.write(|db| lyra_db::covers::select(db, release, Some(CoverSource::Local)))
                .await?;
            Ok(Self {
                db,
                root,
                library,
                release,
                other,
                wrong,
                replacement,
                set_a_track,
            })
        }

        async fn local_path(&self) -> anyhow::Result<Option<PathBuf>> {
            Ok(self
                .db
                .read(|db| lyra_db::covers::get_source(db, self.release, CoverSource::Local))?
                .map(|cover| PathBuf::from(cover.path)))
        }

        async fn resolve(&self) -> anyhow::Result<ResolvedCovers> {
            resolve_local_covers_for_library(
                &self.db,
                self.library,
                Some(self.root.path()),
                LocalCoverScope::Rejected,
            )
            .await
        }

        async fn persist(&self, resolved: ResolvedCovers) -> anyhow::Result<usize> {
            persist_resolved_covers(&self.db, self.library, Some(self.root.path()), resolved).await
        }
    }

    #[tokio::test]
    async fn a_replacement_waits_for_every_folder_as_a_drop_does() -> anyhow::Result<()> {
        let split = SplitRelease::new().await?;

        let resolved = split.resolve().await?;
        assert_eq!(resolved.found.len(), 1, "the image in Set/A is found");
        split.persist(resolved).await?;
        assert_eq!(split.local_path().await?, Some(split.wrong.clone()));
        assert!(local_pin(&split.db, split.release).await?);

        std_fs::create_dir_all(split.root.path().join("Disc/B"))?;
        let resolved = split.resolve().await?;
        split.persist(resolved).await?;
        assert_eq!(split.local_path().await?, Some(split.replacement.clone()));
        Ok(())
    }

    #[tokio::test]
    async fn per_release_recording_defers_a_replacement_too() -> anyhow::Result<()> {
        let split = SplitRelease::new().await?;
        let folders = split
            .db
            .read(|db| -> anyhow::Result<_> { AudioFolders::of_library(db, split.library) })?;
        let record = || {
            record_local_release_cover(&split.db, &folders, split.release, Some(split.root.path()))
        };

        let recorded = record().await?.expect("the image in Set/A is found");
        assert_eq!(recorded, (split.replacement.clone(), false));
        assert_eq!(split.local_path().await?, Some(split.wrong.clone()));
        assert!(local_pin(&split.db, split.release).await?);

        std_fs::create_dir_all(split.root.path().join("Disc/B"))?;
        let recorded = record().await?.expect("the image in Set/A is found");
        assert_eq!(recorded, (split.replacement.clone(), true));
        assert_eq!(split.local_path().await?, Some(split.replacement.clone()));
        Ok(())
    }

    #[tokio::test]
    async fn a_replacement_is_judged_again_by_current_ownership() -> anyhow::Result<()> {
        let split = SplitRelease::new().await?;
        std_fs::create_dir_all(split.root.path().join("Disc/B"))?;

        // A merge brings the release a track on a disc that isn't mounted.
        let resolved = split.resolve().await?;
        split
            .db
            .write(|db| {
                insert_library_track(
                    db,
                    split.library,
                    split.release,
                    &split.root.path().join("Unmounted/four.flac"),
                )
            })
            .await?;
        split.persist(resolved).await?;
        assert_eq!(split.local_path().await?, Some(split.wrong.clone()));

        // The folder holding the replacement stops being the release's alone.
        let split = SplitRelease::new().await?;
        std_fs::create_dir_all(split.root.path().join("Disc/B"))?;
        let resolved = split.resolve().await?;
        split
            .db
            .write(|db| lyra_db::fixtures::link_track(db, split.other, split.set_a_track))
            .await?;
        split.persist(resolved).await?;
        assert_eq!(split.local_path().await?, Some(split.wrong.clone()));
        Ok(())
    }

    #[tokio::test]
    async fn a_nested_library_with_no_entries_for_a_folder_cannot_reject_its_cover()
    -> anyhow::Result<()> {
        let db = lyra_db::DbAsync::new(new_test_db()?);
        let root = tempfile::tempdir()?;
        let inner = root.path().join("inner");
        let cover = inner.join("Album/cover.png");
        std_fs::create_dir_all(cover.parent().expect("parent"))?;
        std_fs::write(&cover, PNG_1X1)?;
        std_fs::create_dir_all(root.path().join("Elsewhere"))?;
        let (outer_library, release) = db
            .write(|db| -> anyhow::Result<_> {
                let inner_library = lyra_db::test_db::insert_library(
                    db,
                    "Inner",
                    inner.to_str().expect("UTF-8 temp path"),
                )?;
                let outer_library = lyra_db::test_db::insert_library(
                    db,
                    "Outer",
                    root.path().to_str().expect("UTF-8 temp path"),
                )?;
                let release = insert_release(db, "Release")?;
                for library in [inner_library, outer_library] {
                    lyra_db::fixtures::connect(db, library, release)?;
                }
                insert_library_track(db, inner_library, release, &inner.join("Album/one.flac"))?;
                insert_library_track(
                    db,
                    outer_library,
                    release,
                    &root.path().join("Elsewhere/two.flac"),
                )?;
                Ok((outer_library, release))
            })
            .await?;
        stored(&db, release, CoverSource::Local, &cover).await?;

        for scope in [LocalCoverScope::Every, LocalCoverScope::Rejected] {
            let resolved =
                resolve_local_covers_for_library(&db, outer_library, Some(root.path()), scope)
                    .await?;
            persist_resolved_covers(&db, outer_library, Some(root.path()), resolved).await?;
            assert!(
                db.read(|db| lyra_db::covers::get_source(db, release, CoverSource::Local))?
                    .is_some(),
                "a folder this library has no entries for is no evidence"
            );
        }
        Ok(())
    }

    /// Two releases sharing `Mix`, the winner with a local cover from it, which the folders reject.
    struct DisputedCover {
        db: lyra_db::DbAsync,
        root: tempfile::TempDir,
        library: DbId,
        winner: DbId,
        loser: DbId,
        public_id: String,
        cover: PathBuf,
    }

    impl DisputedCover {
        async fn new() -> anyhow::Result<Self> {
            let db = lyra_db::DbAsync::new(new_test_db()?);
            let root = tempfile::tempdir()?;
            let cover = root.path().join("Mix/cover.png");
            std_fs::create_dir_all(cover.parent().expect("parent"))?;
            std_fs::write(&cover, PNG_1X1)?;
            let (library, winner, loser) = db
                .write(|db| -> anyhow::Result<_> {
                    let library = lyra_db::test_db::insert_library(
                        db,
                        "Music",
                        root.path().to_str().expect("UTF-8 temp path"),
                    )?;
                    let winner = insert_release(db, "Winner")?;
                    let loser = insert_release(db, "Loser")?;
                    for (release, name) in [(winner, "one.flac"), (loser, "two.flac")] {
                        lyra_db::fixtures::connect(db, library, release)?;
                        insert_library_track(
                            db,
                            library,
                            release,
                            &root.path().join("Mix").join(name),
                        )?;
                    }
                    Ok((library, winner, loser))
                })
                .await?;
            let public_id = release_public_id(&db, winner).await?;
            upsert_local_cover_metadata(&db, winner, &public_id, &cover).await?;
            Ok(Self {
                db,
                root,
                library,
                winner,
                loser,
                public_id,
                cover,
            })
        }

        /// What a sync decides on before downloading, discounting the cover if the folders do.
        async fn basis(&self) -> anyhow::Result<ProviderSyncBasis> {
            self.db.read(|db| {
                let folders = Arc::new(AudioFolders::of_library(db, self.library)?);
                let tracks = lyra_db::tracks::get_direct(db, self.winner)?;
                let root = Some(self.root.path());
                let dirs = cover_dirs_for_release(db, &folders, self.winner, &tracks, root)?;
                let rejected = rejected_local_file(db, self.winner, &dirs, &folders)?;
                assert_eq!(rejected.as_deref(), Some(self.cover.as_path()));
                Ok(provider_sync_basis(
                    db,
                    self.winner,
                    &self.public_id,
                    false,
                    CoverSyncOptions::default(),
                )?
                .expect("no cover seen")
                .discounting_local(DiscountedLocal::of(rejected, &folders, root)))
            })
        }

        async fn save(&self, basis: &ProviderSyncBasis) -> anyhow::Result<Option<PathBuf>> {
            let covers_root = self.root.path().join("covers");
            save_provider_cover(
                &self.db,
                basis,
                &configured_cover_dir_for_release(&covers_root, self.winner),
                "provider",
                &downloaded_cover(),
            )
            .await
        }

        async fn merge(&self) -> anyhow::Result<()> {
            self.db
                .write(|db| {
                    crate::services::metadata::folding::merge_release_into(
                        db,
                        self.winner,
                        self.loser,
                        &mut Default::default(),
                    )
                })
                .await?;
            Ok(())
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_rejected_local_cover_gives_way_to_a_provider_download() -> anyhow::Result<()> {
        let disputed = DisputedCover::new().await?;
        let mut undiscounted = disputed.basis().await?;
        undiscounted.discounted_local = None;
        assert!(
            disputed.save(&undiscounted).await?.is_none(),
            "a local cover not discounted wins over the download"
        );

        let basis = disputed.basis().await?;
        assert!(disputed.save(&basis).await?.is_some());
        assert!(
            disputed.save(&basis).await?.is_none(),
            "the provider cover now stored still counts"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_merge_during_a_download_makes_the_local_cover_count_again() -> anyhow::Result<()> {
        let disputed = DisputedCover::new().await?;
        let basis = disputed.basis().await?;

        disputed.merge().await?;
        let saved = disputed.save(&basis).await?;

        assert!(saved.is_none(), "the local cover is valid again");
        assert!(
            disputed
                .db
                .read(|db| {
                    lyra_db::covers::get_source(db, disputed.winner, CoverSource::Provider)
                })?
                .is_none()
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_folder_relevant_only_since_the_listing_defers_the_drop() -> anyhow::Result<()> {
        let db = lyra_db::DbAsync::new(new_test_db()?);
        let root = tempfile::tempdir()?;
        let wrong = root.path().join("Mix/cover.png");
        std_fs::create_dir_all(wrong.parent().expect("parent"))?;
        std_fs::write(&wrong, PNG_1X1)?;
        let (library, release) = db
            .write(|db| -> anyhow::Result<_> {
                let library = lyra_db::test_db::insert_library(
                    db,
                    "Music",
                    root.path().to_str().expect("UTF-8 temp path"),
                )?;
                let release = insert_release(db, "Release")?;
                let other = insert_release(db, "Other")?;
                lyra_db::fixtures::connect(db, library, release)?;
                lyra_db::fixtures::connect(db, library, other)?;
                insert_library_track(db, library, release, &root.path().join("Mix/one.flac"))?;
                insert_library_track(db, library, other, &root.path().join("Mix/two.flac"))?;
                Ok((library, release))
            })
            .await?;
        stored(&db, release, CoverSource::Local, &wrong).await?;
        let judged = async || -> anyhow::Result<(AudioFolders, Option<RejectedLocalCover>)> {
            db.read(|db| {
                let folders = AudioFolders::of_library(db, library)?;
                let tracks = lyra_db::tracks::get_direct(db, release)?;
                let dirs =
                    cover_dirs_for_release(db, &folders, release, &tracks, Some(root.path()))?;
                let rejected = RejectedLocalCover::find(db, release, &dirs, &folders)?;
                Ok((folders, rejected))
            })
        };
        let (folders, rejected) = judged().await?;
        let rejected = rejected.expect("the shared folder rejects the record");

        // A merge brings the release tracks on a disc that isn't mounted.
        db.write(|db| {
            insert_library_track(
                db,
                library,
                release,
                &root.path().join("Unmounted/three.flac"),
            )
        })
        .await?;
        let removed =
            drop_rejected_local_covers(&db, vec![rejected], &folders, Some(root.path())).await?;
        assert_eq!(removed, 0, "the new folder was never listed");
        assert!(
            db.read(|db| lyra_db::covers::get_source(db, release, CoverSource::Local))?
                .is_some()
        );

        std_fs::create_dir_all(root.path().join("Unmounted"))?;
        let (folders, rejected) = judged().await?;
        let rejected = rejected.expect("still not the release's");
        let removed =
            drop_rejected_local_covers(&db, vec![rejected], &folders, Some(root.path())).await?;
        assert_eq!(removed, 1, "with every folder listed it goes");
        Ok(())
    }

    #[tokio::test]
    async fn a_cover_gone_from_a_listed_folder_is_forgotten() -> anyhow::Result<()> {
        let db = lyra_db::DbAsync::new(new_test_db()?);
        let root = tempfile::tempdir()?;
        let folder = root.path().join("Album");
        let release_id = pinned_local_cover(&db, &folder.join("cover.png")).await?;
        std_fs::remove_file(folder.join("cover.png"))?;

        assert!(
            record_local_release_cover(
                &db,
                &AudioFolders::default(),
                release_id,
                Some(root.path())
            )
            .await?
            .is_none()
        );
        assert!(
            db.read(|db| lyra_db::covers::sources(db, release_id))?
                .is_empty(),
            "the record and its pin go"
        );
        Ok(())
    }

    /// Stores a cover for `owner` from `source` at `path`, which may not exist.
    async fn stored(
        db: &lyra_db::DbAsync,
        owner: DbId,
        source: CoverSource,
        path: &Path,
    ) -> anyhow::Result<Cover> {
        Ok(db
            .write(|db| {
                lyra_db::covers::upsert(
                    db,
                    owner,
                    source,
                    Cover {
                        db_id: None,
                        id: nanoid(),
                        path: path.to_string_lossy().into_owned(),
                        mime_type: "image/png".to_string(),
                        hash: source.as_str().to_string(),
                        blurhash: None,
                        provider_id: None,
                    },
                )
            })
            .await?
            .cover)
    }

    async fn shown_source(
        db: &lyra_db::DbAsync,
        owner: DbId,
    ) -> anyhow::Result<Option<CoverSource>> {
        let sources = db.read(|db| lyra_db::covers::sources(db, owner))?;
        Ok(lyra_db::covers::shown(&sources).map(|sourced| sourced.source))
    }

    #[tokio::test]
    async fn an_entity_sync_forgets_every_source_confirmed_gone() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;
        let dir = tempfile::tempdir()?;
        let db = lyra_db::DbAsync::new(new_test_db()?);
        let (release, locked) = db
            .write(|db| -> anyhow::Result<_> {
                let release = insert_release(db, "Album")?;
                let locked = lyra_db::fixtures::insert_artist(db, "Locked")?;
                let mut artist = lyra_db::artists::get_by_id(db, locked)?.expect("artist");
                artist.locked = Some(true);
                lyra_db::artists::update(db, &artist)?;
                Ok((release, locked))
            })
            .await?;
        let local = write_test_cover()?;
        stored(&db, release, CoverSource::Local, &local).await?;
        stored(
            &db,
            release,
            CoverSource::Manual,
            &dir.path().join("manual.png"),
        )
        .await?;
        stored(
            &db,
            release,
            CoverSource::Provider,
            &dir.path().join("unmounted/provider.png"),
        )
        .await?;
        stored(
            &db,
            locked,
            CoverSource::Provider,
            &dir.path().join("gone.png"),
        )
        .await?;

        assert_eq!(forget_gone_covers(&db, release).await?, 1);
        assert_eq!(
            shown_source(&db, release).await?,
            Some(CoverSource::Provider),
            "the manual cover is gone, the unmounted provider cover is no evidence"
        );
        assert_eq!(
            forget_gone_covers(&db, locked).await?,
            0,
            "a lock keeps covers"
        );
        let _ = std_fs::remove_file(local);
        Ok(())
    }

    #[tokio::test]
    async fn a_library_sweep_forgets_gone_covers_of_releases_and_artists() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;
        let dir = tempfile::tempdir()?;
        let db = lyra_db::DbAsync::new(new_test_db()?);
        let (library, release, unmounted, artist) = db
            .write(|db| -> anyhow::Result<_> {
                let library = lyra_db::test_db::insert_library(db, "Music", "/music")?;
                let release = insert_release(db, "Album")?;
                let unmounted = insert_release(db, "Unmounted")?;
                for owner in [release, unmounted] {
                    lyra_db::fixtures::connect(db, library, owner)?;
                }
                let artist = lyra_db::fixtures::insert_artist(db, "Artist")?;
                lyra_db::fixtures::connect_credit(
                    db,
                    release,
                    artist,
                    lyra_db::CreditType::Artist,
                    None,
                    0,
                )?;
                Ok((library, release, unmounted, artist))
            })
            .await?;
        let local = write_test_cover()?;
        stored(&db, release, CoverSource::Local, &local).await?;
        stored(
            &db,
            release,
            CoverSource::Provider,
            &dir.path().join("gone.png"),
        )
        .await?;
        stored(
            &db,
            unmounted,
            CoverSource::Local,
            &dir.path().join("unmounted/cover.png"),
        )
        .await?;
        stored(
            &db,
            artist,
            CoverSource::Provider,
            &dir.path().join("artist.png"),
        )
        .await?;

        let removed = refresh_gone_covers_for_library(&db, library, None).await?;
        assert_eq!(removed, 2);
        assert_eq!(shown_source(&db, release).await?, Some(CoverSource::Local));
        assert_eq!(shown_source(&db, artist).await?, None);
        assert_eq!(
            shown_source(&db, unmounted).await?,
            Some(CoverSource::Local),
            "an unmounted folder is no evidence"
        );
        let _ = std_fs::remove_file(local);
        Ok(())
    }

    /// A release with a local cover whose file is confirmed gone, as the sweep reads it.
    async fn release_with_gone_local_cover(
        db: &lyra_db::DbAsync,
        dir: &Path,
        title: &str,
    ) -> anyhow::Result<(DbId, StoredCover)> {
        let release = db
            .write(|db| -> anyhow::Result<_> { insert_release(db, title) })
            .await?;
        stored(
            db,
            release,
            CoverSource::Local,
            &dir.join(format!("{title}.png")),
        )
        .await?;
        let candidates = db.read(|db| StoredCover::candidates(db, release))?;
        let mut stale = confirmed_stale(candidates).await?;
        assert_eq!(stale.len(), 1);
        Ok((release, stale.remove(0)))
    }

    #[tokio::test]
    async fn a_cover_stored_since_the_sweep_read_is_not_overwritten() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;
        let dir = tempfile::tempdir()?;
        let db = lyra_db::DbAsync::new(new_test_db()?);
        let (release, stale) = release_with_gone_local_cover(&db, dir.path(), "Album").await?;
        let found = write_test_cover()?;

        let refreshed = write_test_cover()?;
        stored(&db, release, CoverSource::Local, &refreshed).await?;
        let gone = GoneCovers {
            replaced: vec![(stale, found.clone())],
            ..GoneCovers::default()
        };
        apply_gone_covers(&db, DbId(0), gone).await;

        let stored = db
            .read(|db| lyra_db::covers::get(db, release))?
            .map(|cover| cover.path);
        assert_eq!(stored, Some(refreshed.to_string_lossy().into_owned()));
        let _ = std_fs::remove_file(found);
        let _ = std_fs::remove_file(refreshed);
        Ok(())
    }

    #[tokio::test]
    async fn a_cover_whose_file_came_back_is_not_replaced() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;
        let dir = tempfile::tempdir()?;
        let db = lyra_db::DbAsync::new(new_test_db()?);
        let (release, stale) = release_with_gone_local_cover(&db, dir.path(), "Album").await?;
        let found = write_test_cover()?;

        let original = dir.path().join("Album.png");
        std_fs::write(&original, PNG_1X1)?;
        let gone = GoneCovers {
            replaced: vec![(stale, found.clone())],
            ..GoneCovers::default()
        };
        apply_gone_covers(&db, DbId(0), gone).await;

        let stored = db
            .read(|db| lyra_db::covers::get(db, release))?
            .map(|cover| cover.path);
        assert_eq!(stored, Some(original.to_string_lossy().into_owned()));
        let _ = std_fs::remove_file(found);
        Ok(())
    }

    #[tokio::test]
    async fn an_unreadable_replacement_does_not_stop_the_other_removals() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;
        let dir = tempfile::tempdir()?;
        let db = lyra_db::DbAsync::new(new_test_db()?);
        let (unreadable, unreadable_stale) =
            release_with_gone_local_cover(&db, dir.path(), "Unreadable").await?;
        let (removed, removed_stale) =
            release_with_gone_local_cover(&db, dir.path(), "Removed").await?;
        let gone = GoneCovers {
            replaced: vec![(unreadable_stale, dir.path().join("vanished.png"))],
            removed: vec![removed_stale],
            failed: Vec::new(),
        };

        assert_eq!(apply_gone_covers(&db, DbId(0), gone).await, 1);
        let (removed, unreadable) = db.read(|db| -> anyhow::Result<_> {
            Ok((
                lyra_db::covers::get(db, removed)?,
                lyra_db::covers::get(db, unreadable)?,
            ))
        })?;
        assert!(removed.is_none());
        assert!(
            unreadable.is_some(),
            "the stale cover stays for the next sync"
        );
        Ok(())
    }
}
