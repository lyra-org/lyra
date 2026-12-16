// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! A user's choice of the cover an artist, release or playlist shows: its stored covers per
//! source, uploading or removing a manual cover, adopting a provider's cover, and pinning a
//! source.

use lyra_db::DbAccess;

use std::path::{
    Path,
    PathBuf,
};

use agdb::DbId;
use lyra_db::{
    Cover,
    DbAsync,
    Permission,
    covers::CoverSource,
};

use super::{
    display::{
        CoverFilter,
        playlists::generated_cover_for_playlist,
    },
    image::{
        DecodeClass,
        MAX_COVER_BYTES,
    },
    providers::{
        EntityType,
        search_artist_cover_candidates,
        search_release_cover_candidates,
    },
    resolve::{
        configured_cover_dir_for_artist,
        configured_cover_dir_for_playlist,
        configured_cover_dir_for_release,
        configured_covers_root,
    },
    sync::{
        PreparedCover,
        download_cover,
    },
};
use crate::services::{
    auth::{
        Principal,
        Recheck,
        access,
    },
    catalog::Viewer,
    providers::provider_registry,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum CoverOwnerKind {
    Release,
    Artist,
    Playlist,
}

impl CoverOwnerKind {
    fn label(self) -> &'static str {
        match self {
            Self::Release => "Release",
            Self::Artist => "Artist",
            Self::Playlist => "Playlist",
        }
    }

    fn entity_type(self) -> Option<EntityType> {
        match self {
            Self::Release => Some(EntityType::Release),
            Self::Artist => Some(EntityType::Artist),
            Self::Playlist => None,
        }
    }

    fn cover_dir(self, covers_root: &Path, owner_db_id: DbId) -> PathBuf {
        match self {
            Self::Release => configured_cover_dir_for_release(covers_root, owner_db_id),
            Self::Artist => configured_cover_dir_for_artist(covers_root, owner_db_id),
            Self::Playlist => configured_cover_dir_for_playlist(covers_root, owner_db_id),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct CoverCandidate {
    /// The stored source, or none for a playlist's generated cover.
    pub(crate) source: Option<CoverSource>,
    pub(crate) cover: Cover,
    /// Whether the image file is there; a stored cover without it is never shown.
    pub(crate) available: bool,
    pub(crate) active: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct CoverCandidates {
    pub(crate) candidates: Vec<CoverCandidate>,
    pub(crate) selection: Option<CoverSource>,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum CoverSelectionError {
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    Forbidden(String),
    #[error("{0}")]
    Invalid(String),
    #[error("no {} cover is stored", .0.as_str())]
    SourceMissing(CoverSource),
    #[error("{0}")]
    Upstream(String),
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

impl From<agdb::DbError> for CoverSelectionError {
    fn from(error: agdb::DbError) -> Self {
        Self::Internal(error.into())
    }
}

impl From<Recheck> for CoverSelectionError {
    fn from(error: Recheck) -> Self {
        match error {
            Recheck::Internal(error) => Self::Internal(error),
            other => Self::Forbidden(other.to_string()),
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Access {
    Read,
    Write,
}

/// The owner `id` names, if the principal may read it or, for `Access::Write`, change its covers:
/// artists and releases with `ManageMetadata` and visibility, playlists as their owner. A
/// playlist the principal cannot see is not found rather than forbidden.
fn resolve_owner(
    db: &impl DbAccess,
    principal: &Principal,
    kind: CoverOwnerKind,
    id: &str,
    access: Access,
) -> Result<DbId, CoverSelectionError> {
    let not_found = || CoverSelectionError::NotFound(format!("{} not found: {id}", kind.label()));
    // A write checks the caller as the database has it now: a request outlives the moment it
    // was authorized, and an upload or download may take a while.
    let current;
    let principal = match (access, kind) {
        (Access::Read, _) => principal,
        (Access::Write, CoverOwnerKind::Playlist) => {
            current = principal.recheck(db)?;
            &current
        }
        (Access::Write, _) => {
            current = principal.current_with(db, Permission::ManageMetadata)?;
            &current
        }
    };
    let owner_db_id = lyra_db::lookup::find_node_id_by_id(db, id)?.ok_or_else(not_found)?;
    match kind {
        CoverOwnerKind::Release | CoverOwnerKind::Artist => {
            let visible = match kind {
                CoverOwnerKind::Release => {
                    lyra_db::releases::get_by_id(db, owner_db_id)?.is_some()
                        && access::entity_accessible(db, principal, owner_db_id)?
                }
                _ => {
                    lyra_db::artists::get_by_id(db, owner_db_id)?.is_some()
                        && access::artist_accessible(db, principal, owner_db_id)?
                }
            };
            if !visible {
                return Err(not_found());
            }
        }
        CoverOwnerKind::Playlist => {
            if lyra_db::playlists::get_by_id(db, owner_db_id)?.is_none()
                || !access::playlist_accessible(db, principal, owner_db_id)?
            {
                return Err(not_found());
            }
            if access == Access::Write && !access::playlist_owned(db, principal, owner_db_id)? {
                return Err(CoverSelectionError::Forbidden(
                    "you do not own this playlist".to_string(),
                ));
            }
        }
    }
    Ok(owner_db_id)
}

fn require_selectable(kind: CoverOwnerKind) -> Result<EntityType, CoverSelectionError> {
    kind.entity_type().ok_or_else(|| {
        CoverSelectionError::Invalid(format!(
            "{} covers have no provider source to choose from",
            kind.label().to_ascii_lowercase()
        ))
    })
}

/// Whether the cover's image file is there, as candidates report it.
fn cover_file_available(cover: &Cover) -> bool {
    std::fs::metadata(&cover.path).is_ok_and(|meta| meta.is_file())
}

fn collect_candidates(
    db: &impl DbAccess,
    principal: &Principal,
    kind: CoverOwnerKind,
    owner_db_id: DbId,
) -> anyhow::Result<CoverCandidates> {
    let stored = lyra_db::covers::sources(db, owner_db_id)?;
    let selection = stored
        .iter()
        .find(|sourced| sourced.selected)
        .map(|sourced| sourced.source);
    let shown_id = lyra_db::covers::shown(&stored).map(|sourced| sourced.cover.id.clone());
    let mut candidates = stored
        .into_iter()
        .map(|sourced| CoverCandidate {
            source: Some(sourced.source),
            available: cover_file_available(&sourced.cover),
            active: shown_id.as_deref() == Some(sourced.cover.id.as_str()),
            cover: sourced.cover,
        })
        .collect::<Vec<_>>();
    if kind == CoverOwnerKind::Playlist
        && let Some(playlist) = lyra_db::playlists::get_by_id(db, owner_db_id)?
    {
        let viewer = Viewer::user(db, principal.clone())?;
        if let Some(generated) =
            generated_cover_for_playlist(db, &CoverFilter::new(&viewer), &playlist)?
        {
            candidates.push(CoverCandidate {
                source: None,
                available: true,
                active: shown_id.is_none(),
                cover: generated.cover,
            });
        }
    }
    Ok(CoverCandidates {
        candidates,
        selection,
    })
}

/// The owner's stored covers per source, which one it shows, and the source it pinned. A change
/// answers with these as a read after its write, so looking for the files never holds the turn
/// to write.
pub(crate) async fn candidates(
    db: &DbAsync,
    principal: &Principal,
    kind: CoverOwnerKind,
    id: &str,
) -> Result<CoverCandidates, CoverSelectionError> {
    db.read(|db| {
        let owner_db_id = resolve_owner(db, principal, kind, id, Access::Read)?;
        Ok(collect_candidates(db, principal, kind, owner_db_id)?)
    })
}

/// Records a prepared cover once the principal is confirmed, in the same write, to still be
/// allowed to change the covers of the same entity `id` named when the request began.
async fn record_for_owner(
    db: &DbAsync,
    principal: &Principal,
    kind: CoverOwnerKind,
    id: &str,
    owner_db_id: DbId,
    prepared: PreparedCover,
    select: bool,
) -> Result<CoverCandidates, CoverSelectionError> {
    db.write(|db| {
        if resolve_owner(db, principal, kind, id, Access::Write)? != owner_db_id {
            return Err(CoverSelectionError::NotFound(format!(
                "{} not found: {id}",
                kind.label()
            )));
        }
        prepared.record(db, owner_db_id, select)?;
        Ok(())
    })
    .await?;
    prepared.keep();
    candidates(db, principal, kind, id).await
}

/// Stores `bytes`, which must be at most [`MAX_COVER_BYTES`] and decode as a JPEG, PNG or WebP
/// image, as the owner's manual cover and, for artists and releases, pins it.
pub(crate) async fn set_manual(
    db: &DbAsync,
    principal: &Principal,
    kind: CoverOwnerKind,
    id: &str,
    bytes: Vec<u8>,
) -> Result<CoverCandidates, CoverSelectionError> {
    if bytes.len() > MAX_COVER_BYTES {
        return Err(CoverSelectionError::Invalid(format!(
            "the image is {} bytes, over the {MAX_COVER_BYTES} byte limit",
            bytes.len()
        )));
    }
    let owner_db_id = db.read(|db| resolve_owner(db, principal, kind, id, Access::Write))?;
    let cover = super::image::decode(DecodeClass::Foreground, move || {
        super::image::validate_cover(bytes)
    })
    .await?
    .map_err(|err| CoverSelectionError::Invalid(format!("{err:#}")))?;

    let prepared = PreparedCover::write(
        &kind.cover_dir(&configured_covers_root(), owner_db_id),
        CoverSource::Manual,
        &cover,
        None,
    )
    .await?;
    record_for_owner(
        db,
        principal,
        kind,
        id,
        owner_db_id,
        prepared,
        kind != CoverOwnerKind::Playlist,
    )
    .await
}

/// Removes the owner's manual cover, and the pin with it when it pointed there.
pub(crate) async fn remove_manual(
    db: &DbAsync,
    principal: &Principal,
    kind: CoverOwnerKind,
    id: &str,
) -> Result<CoverCandidates, CoverSelectionError> {
    db.write(|db| {
        let owner_db_id = resolve_owner(db, principal, kind, id, Access::Write)?;
        let detached = lyra_db::covers::remove(db, owner_db_id, CoverSource::Manual)?;
        if detached.is_none() {
            return Err(CoverSelectionError::NotFound(
                "no manual cover is stored".to_string(),
            ));
        }
        Ok(())
    })
    .await?;
    db.read(|db| super::discard_listed_cover_files(db));
    candidates(db, principal, kind, id).await
}

/// Downloads `url` as the owner's provider cover and pins it. The URL must be one of the
/// candidates a fresh search of the provider's own cover handler offers for the owner.
pub(crate) async fn set_provider(
    db: &DbAsync,
    principal: &Principal,
    kind: CoverOwnerKind,
    id: &str,
    provider_id: &str,
    url: &str,
) -> Result<CoverCandidates, CoverSelectionError> {
    let entity_type = require_selectable(kind)?;
    let owner_db_id = db.read(|db| resolve_owner(db, principal, kind, id, Access::Write))?;
    if provider_registry()
        .read()
        .await
        .cover_handler_owner(provider_id, entity_type)
        .is_none()
    {
        return Err(CoverSelectionError::Invalid(format!(
            "provider '{provider_id}' has no {} cover handler",
            entity_type.as_str()
        )));
    }

    let found = match kind {
        CoverOwnerKind::Release => {
            search_release_cover_candidates(db, id, Some(provider_id), true).await?
        }
        _ => search_artist_cover_candidates(db, id, Some(provider_id), true).await?,
    };
    let offered = found
        .iter()
        .filter(|result| result.provider_id == provider_id)
        .flat_map(|result| &result.candidates)
        .any(|candidate| candidate.url == url);
    if !offered {
        return Err(CoverSelectionError::Invalid(format!(
            "the URL is not one of provider '{provider_id}''s cover candidates for this {}",
            entity_type.as_str()
        )));
    }

    let cover = download_cover(provider_id, entity_type, url, DecodeClass::Foreground)
        .await
        .map_err(|err| CoverSelectionError::Upstream(format!("{err:#}")))?;
    let prepared = PreparedCover::write(
        &kind.cover_dir(&configured_covers_root(), owner_db_id),
        CoverSource::Provider,
        &cover,
        Some(provider_id),
    )
    .await?;
    record_for_owner(db, principal, kind, id, owner_db_id, prepared, true).await
}

/// Pins the stored `source` as the cover the owner shows, or with `None` returns it to the
/// automatic precedence: manual, then provider, then local.
pub(crate) async fn select(
    db: &DbAsync,
    principal: &Principal,
    kind: CoverOwnerKind,
    id: &str,
    source: Option<CoverSource>,
) -> Result<CoverCandidates, CoverSelectionError> {
    require_selectable(kind)?;
    db.write(|db| {
        let owner_db_id = resolve_owner(db, principal, kind, id, Access::Write)?;
        let selected = lyra_db::covers::select(db, owner_db_id, source)?;
        if !selected {
            return Err(CoverSelectionError::SourceMissing(
                source.expect("clearing the pin always succeeds"),
            ));
        }
        Ok(())
    })
    .await?;
    candidates(db, principal, kind, id).await
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::services::{
        STATE,
        plugin_scope::PluginId,
        providers::ProviderCoverSpec,
        testing::{
            FakePluginDispatch,
            FakeResponse,
            init_default_test_state,
            runtime_test_lock,
            user_principal,
        },
    };
    use lyra_db::fixtures::{
        insert_release,
        test_user,
    };

    /// A 1x1 PNG that decodes.
    fn png() -> Vec<u8> {
        let mut bytes = std::io::Cursor::new(Vec::new());
        ::image::RgbImage::new(1, 1)
            .write_to(&mut bytes, ::image::ImageFormat::Png)
            .expect("encode png");
        bytes.into_inner()
    }

    async fn user(name: &str, admin: bool) -> anyhow::Result<Principal> {
        let user_db_id = STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                lyra_db::roles::ensure_builtin_roles(db)?;
                let user_db_id = lyra_db::users::create(db, &test_user(name)?)?;
                if admin {
                    lyra_db::roles::ensure_user_has_role(
                        db,
                        user_db_id,
                        lyra_db::roles::BUILTIN_ADMIN_ROLE,
                    )?;
                }
                Ok(user_db_id)
            })
            .await?;
        user_principal(user_db_id).await
    }

    /// A release with a cover beside its audio files in `library`.
    async fn release_with_local_cover(library: &Path) -> anyhow::Result<(DbId, String, PathBuf)> {
        let release_db_id = STATE.db.write(|db| insert_release(db, "Release")).await?;
        let public_id = STATE
            .db
            .read(|db| lyra_db::releases::get_by_id(db, release_db_id))?
            .expect("release exists")
            .id;
        let library_cover = library.join("Release").join("cover.png");
        std::fs::create_dir_all(library_cover.parent().expect("parent"))?;
        std::fs::write(&library_cover, png())?;
        super::super::sync::upsert_local_cover_metadata(
            &STATE.db.get(),
            release_db_id,
            &public_id,
            &library_cover,
        )
        .await?;
        Ok((release_db_id, public_id, library_cover))
    }

    /// Stores a provider cover the way an automatic provider sync does.
    async fn store_provider_cover(release_db_id: DbId) -> anyhow::Result<Cover> {
        let covers_root = configured_covers_root();
        let prepared = PreparedCover::write(
            &configured_cover_dir_for_release(&covers_root, release_db_id),
            CoverSource::Provider,
            &super::super::image::validate_cover(png())?,
            Some("provider"),
        )
        .await?;
        let cover = STATE
            .db
            .write(|db| prepared.record(db, release_db_id, false))
            .await?;
        prepared.keep();
        Ok(cover)
    }

    fn active(found: &CoverCandidates) -> Option<Option<CoverSource>> {
        found
            .candidates
            .iter()
            .find(|candidate| candidate.active)
            .map(|candidate| candidate.source)
    }

    /// Whether every candidate reports its file there.
    fn all_available(found: &CoverCandidates) -> bool {
        found.candidates.iter().all(|candidate| candidate.available)
    }

    fn stored(found: &CoverCandidates, source: CoverSource) -> Option<&Cover> {
        found
            .candidates
            .iter()
            .find(|candidate| candidate.source == Some(source))
            .map(|candidate| &candidate.cover)
    }

    #[tokio::test]
    async fn switching_to_a_provider_cover_and_back_keeps_every_cover() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let library = tempfile::tempdir()?;
        let admin = user("admin", true).await?;
        let (release_db_id, id, library_cover) = release_with_local_cover(library.path()).await?;
        let found = candidates(&STATE.db.get(), &admin, CoverOwnerKind::Release, &id).await?;
        assert_eq!(active(&found), Some(Some(CoverSource::Local)));

        let provider = store_provider_cover(release_db_id).await?;
        let found = select(
            &STATE.db.get(),
            &admin,
            CoverOwnerKind::Release,
            &id,
            Some(CoverSource::Provider),
        )
        .await?;
        assert_eq!(found.selection, Some(CoverSource::Provider));
        assert_eq!(active(&found), Some(Some(CoverSource::Provider)));
        assert!(all_available(&found));
        assert_eq!(
            stored(&found, CoverSource::Provider).map(|cover| cover.provider_id.as_deref()),
            Some(Some("provider"))
        );

        let found = select(
            &STATE.db.get(),
            &admin,
            CoverOwnerKind::Release,
            &id,
            Some(CoverSource::Local),
        )
        .await?;
        assert_eq!(found.selection, Some(CoverSource::Local));
        assert_eq!(active(&found), Some(Some(CoverSource::Local)));
        let local = stored(&found, CoverSource::Local).expect("the local cover is kept");
        assert_eq!(PathBuf::from(&local.path), library_cover);
        assert_eq!(
            stored(&found, CoverSource::Provider).map(|cover| cover.path.clone()),
            Some(provider.path.clone()),
            "the provider cover is kept"
        );
        assert_eq!(std::fs::read(&library_cover)?, png());
        assert!(Path::new(&provider.path).is_file());
        assert_eq!(
            STATE
                .db
                .read(|db| lyra_db::covers::get(db, release_db_id))?
                .map(|cover| cover.path),
            Some(library_cover.to_string_lossy().into_owned()),
            "inc=covers shows the pinned cover"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_manual_cover_wins_until_removed() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let library = tempfile::tempdir()?;
        let admin = user("admin", true).await?;
        let (release_db_id, id, library_cover) = release_with_local_cover(library.path()).await?;
        store_provider_cover(release_db_id).await?;
        let found = candidates(&STATE.db.get(), &admin, CoverOwnerKind::Release, &id).await?;
        assert_eq!(
            active(&found),
            Some(Some(CoverSource::Provider)),
            "provider covers come before local ones"
        );

        let found =
            set_manual(&STATE.db.get(), &admin, CoverOwnerKind::Release, &id, png()).await?;
        assert_eq!(found.selection, Some(CoverSource::Manual));
        assert_eq!(active(&found), Some(Some(CoverSource::Manual)));
        assert!(all_available(&found));
        let first_manual = stored(&found, CoverSource::Manual)
            .expect("manual cover")
            .path
            .clone();
        assert!(first_manual.starts_with(&*configured_covers_root().to_string_lossy()));

        let found =
            set_manual(&STATE.db.get(), &admin, CoverOwnerKind::Release, &id, png()).await?;
        let second_manual = stored(&found, CoverSource::Manual)
            .expect("manual cover")
            .path
            .clone();
        super::super::discards_settled().await;
        assert!(
            !Path::new(&first_manual).exists(),
            "the replaced upload is discarded"
        );
        assert!(Path::new(&second_manual).is_file());

        let found = remove_manual(&STATE.db.get(), &admin, CoverOwnerKind::Release, &id).await?;
        assert_eq!(found.selection, None);
        assert!(stored(&found, CoverSource::Manual).is_none());
        assert!(all_available(&found));
        super::super::discards_settled().await;
        assert!(!Path::new(&second_manual).exists());
        assert_eq!(active(&found), Some(Some(CoverSource::Provider)));
        assert!(library_cover.is_file());

        let error = remove_manual(&STATE.db.get(), &admin, CoverOwnerKind::Release, &id)
            .await
            .expect_err("nothing left to remove");
        assert!(matches!(error, CoverSelectionError::NotFound(_)), "{error}");
        Ok(())
    }

    #[tokio::test]
    async fn uploads_and_pins_are_checked() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let library = tempfile::tempdir()?;
        let admin = user("admin", true).await?;
        let listener = user("listener", false).await?;
        let (_, id, _) = release_with_local_cover(library.path()).await?;

        let error = set_manual(
            &STATE.db.get(),
            &admin,
            CoverOwnerKind::Release,
            &id,
            b"not an image".to_vec(),
        )
        .await
        .expect_err("bytes that do not decode are refused");
        assert!(matches!(error, CoverSelectionError::Invalid(_)), "{error}");
        let error = set_manual(
            &STATE.db.get(),
            &admin,
            CoverOwnerKind::Release,
            &id,
            vec![0; MAX_COVER_BYTES + 1],
        )
        .await
        .expect_err("an image over the limit is refused");
        assert!(matches!(error, CoverSelectionError::Invalid(_)), "{error}");

        let error = select(
            &STATE.db.get(),
            &admin,
            CoverOwnerKind::Release,
            &id,
            Some(CoverSource::Provider),
        )
        .await
        .expect_err("no provider cover is stored");
        assert!(
            matches!(
                error,
                CoverSelectionError::SourceMissing(CoverSource::Provider)
            ),
            "{error}"
        );

        let error = set_manual(
            &STATE.db.get(),
            &listener,
            CoverOwnerKind::Release,
            &id,
            png(),
        )
        .await
        .expect_err("changing a release cover needs ManageMetadata");
        assert!(
            matches!(error, CoverSelectionError::Forbidden(_)),
            "{error}"
        );
        let error = select(
            &STATE.db.get(),
            &listener,
            CoverOwnerKind::Release,
            &id,
            None,
        )
        .await
        .expect_err("clearing a pin needs ManageMetadata");
        assert!(
            matches!(error, CoverSelectionError::Forbidden(_)),
            "{error}"
        );
        let error = candidates(&STATE.db.get(), &listener, CoverOwnerKind::Release, &id)
            .await
            .expect_err("the release is in no library the listener sees");
        assert!(matches!(error, CoverSelectionError::NotFound(_)), "{error}");
        Ok(())
    }

    #[tokio::test]
    async fn only_a_playlists_owner_changes_its_cover() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let owner = user("owner", false).await?;
        let admin = user("admin", true).await?;
        let stranger = user("stranger", false).await?;
        let owner_db_id = STATE.db.read(|db| owner.require(db))?;
        let playlist_db_id = STATE
            .db
            .write(|db| {
                lyra_db::playlists::create(
                    db,
                    &lyra_db::Playlist {
                        db_id: None,
                        id: lyra_db::nanoid(),
                        name: "Mix".to_string(),
                        description: None,
                        is_public: Some(false),
                        created_at_ms: None,
                        updated_at_ms: None,
                        revision: 1,
                        created_request_id: None,
                    },
                    owner_db_id,
                    &[],
                )
            })
            .await?;
        let id = STATE
            .db
            .read(|db| lyra_db::playlists::get_by_id(db, playlist_db_id))?
            .expect("playlist exists")
            .id;

        let error = set_manual(
            &STATE.db.get(),
            &admin,
            CoverOwnerKind::Playlist,
            &id,
            png(),
        )
        .await
        .expect_err("an admin does not own the playlist");
        assert!(
            matches!(error, CoverSelectionError::Forbidden(_)),
            "{error}"
        );
        let error = remove_manual(&STATE.db.get(), &stranger, CoverOwnerKind::Playlist, &id)
            .await
            .expect_err("another user's private playlist is hidden");
        assert!(matches!(error, CoverSelectionError::NotFound(_)), "{error}");
        let revision = async || -> anyhow::Result<u64> {
            STATE
                .db
                .read(|db| lyra_db::playlists::revision(db, playlist_db_id))
        };
        assert_eq!(revision().await?, 1, "refused changes change nothing");

        // Setting and removing the cover each change the playlist.
        set_manual(
            &STATE.db.get(),
            &owner,
            CoverOwnerKind::Playlist,
            &id,
            png(),
        )
        .await?;
        assert_eq!(revision().await?, 2);
        remove_manual(&STATE.db.get(), &owner, CoverOwnerKind::Playlist, &id).await?;
        assert_eq!(revision().await?, 3);
        let found = set_manual(
            &STATE.db.get(),
            &owner,
            CoverOwnerKind::Playlist,
            &id,
            png(),
        )
        .await?;
        assert_eq!(revision().await?, 4);
        assert_eq!(found.selection, None, "playlists have no pin");
        assert_eq!(active(&found), Some(Some(CoverSource::Manual)));
        let path = stored(&found, CoverSource::Manual)
            .expect("manual cover")
            .path
            .clone();
        assert!(path.contains("playlists"));
        assert!(
            candidates(&STATE.db.get(), &admin, CoverOwnerKind::Playlist, &id)
                .await
                .is_ok()
        );

        let error = select(&STATE.db.get(), &owner, CoverOwnerKind::Playlist, &id, None)
            .await
            .expect_err("playlists have no provider source to choose from");
        assert!(matches!(error, CoverSelectionError::Invalid(_)), "{error}");

        STATE
            .db
            .write(|db| -> anyhow::Result<_> {
                Ok(crate::services::playlists::delete(
                    db,
                    agdb::QueryId::Id(playlist_db_id),
                    None,
                )?)
            })
            .await?;
        super::super::discards_settled().await;
        assert!(
            !Path::new(&path).exists(),
            "deleting the playlist discards its upload"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_pinned_cover_whose_file_is_gone_gives_way_once_served() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let library = tempfile::tempdir()?;
        let admin = user("admin", true).await?;
        let (release_db_id, id, library_cover) = release_with_local_cover(library.path()).await?;
        let provider = store_provider_cover(release_db_id).await?;
        select(
            &STATE.db.get(),
            &admin,
            CoverOwnerKind::Release,
            &id,
            Some(CoverSource::Local),
        )
        .await?;
        std::fs::remove_file(&library_cover)?;

        let found = candidates(&STATE.db.get(), &admin, CoverOwnerKind::Release, &id).await?;
        assert_eq!(found.selection, Some(CoverSource::Local));
        assert_eq!(
            active(&found),
            Some(Some(CoverSource::Local)),
            "listings read the stored records"
        );
        let local = found
            .candidates
            .iter()
            .find(|candidate| candidate.source == Some(CoverSource::Local))
            .expect("the local record stays until served");
        assert!(!local.available, "candidates report the missing file");

        let filter = CoverFilter::new(&Viewer::System);
        let (served, stored) = STATE.db.read(|db| -> anyhow::Result<_> {
            let served = super::super::lookup::resolve(db, &filter, &[release_db_id])?;
            let stored = super::super::stale::candidates_of(db, &served)?;
            Ok((served, stored))
        })?;
        let (served, stale) = super::super::stale::keep_present(served, stored).await?;
        assert!(served.is_empty(), "the image is not served");
        let found = STATE
            .db
            .write(|db| {
                super::super::stale::remove_stale(db, &stale)?;
                super::super::lookup::resolve(db, &filter, &[release_db_id])
            })
            .await?;
        assert_eq!(
            found
                .get(&release_db_id)
                .map(|cover| cover.cover.path.clone()),
            Some(provider.path.clone()),
            "the next source shows"
        );

        let found = candidates(&STATE.db.get(), &admin, CoverOwnerKind::Release, &id).await?;
        assert_eq!(found.selection, None, "the pin went with the record");
        assert_eq!(active(&found), Some(Some(CoverSource::Provider)));
        Ok(())
    }

    #[tokio::test]
    async fn a_write_lands_only_on_the_entity_the_request_named() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let library = tempfile::tempdir()?;
        let admin = user("admin", true).await?;
        let (_, id, _) = release_with_local_cover(library.path()).await?;
        let other = STATE.db.write(|db| insert_release(db, "Other")).await?;
        let covers_root = configured_covers_root();
        let dir = configured_cover_dir_for_release(&covers_root, other);
        let prepared = PreparedCover::write(
            &dir,
            CoverSource::Manual,
            &super::super::image::validate_cover(png())?,
            None,
        )
        .await?;

        // As when `id`'s release was deleted and its database id reused while the upload ran.
        let error = record_for_owner(
            &STATE.db.get(),
            &admin,
            CoverOwnerKind::Release,
            &id,
            other,
            prepared,
            true,
        )
        .await
        .expect_err("the id names another entity now");
        assert!(matches!(error, CoverSelectionError::NotFound(_)), "{error}");
        assert_eq!(
            std::fs::read_dir(&dir)?.count(),
            0,
            "the unrecorded file is removed"
        );
        assert!(
            STATE
                .db
                .read(|db| lyra_db::covers::sources(db, other))?
                .is_empty()
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_write_checks_the_caller_as_it_is_when_recording() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let library = tempfile::tempdir()?;
        let (release_db_id, id, _) = release_with_local_cover(library.path()).await?;
        let covers_root = configured_covers_root();
        let dir = configured_cover_dir_for_release(&covers_root, release_db_id);
        let image = super::super::image::validate_cover(png())?;
        let prepare = || PreparedCover::write(&dir, CoverSource::Manual, &image, None);

        // Demoted from admin while the upload ran.
        let demoted = user("demoted", true).await?;
        STATE
            .db
            .write(|db| -> anyhow::Result<()> {
                let user_db_id = demoted.require(db)?;
                let role = lyra_db::roles::get_by_name(db, lyra_db::roles::BUILTIN_USER_ROLE)?
                    .and_then(|role| role.db_id)
                    .expect("user role");
                lyra_db::roles::assign_role_to_user(db, user_db_id, role)?;
                Ok(())
            })
            .await?;
        let error = record_for_owner(
            &STATE.db.get(),
            &demoted,
            CoverOwnerKind::Release,
            &id,
            release_db_id,
            prepare().await?,
            true,
        )
        .await
        .expect_err("the caller lost ManageMetadata");
        assert!(
            matches!(error, CoverSelectionError::Forbidden(_)),
            "{error}"
        );

        // Deleted while the upload ran.
        let deleted = user("deleted", true).await?;
        STATE
            .db
            .write(|db| -> anyhow::Result<()> {
                let user_db_id = deleted.require(db)?;
                lyra_db::users::delete_user(db, user_db_id)?;
                Ok(())
            })
            .await?;
        let error = record_for_owner(
            &STATE.db.get(),
            &deleted,
            CoverOwnerKind::Release,
            &id,
            release_db_id,
            prepare().await?,
            true,
        )
        .await
        .expect_err("the caller no longer exists");
        assert!(
            matches!(error, CoverSelectionError::Forbidden(_)),
            "{error}"
        );

        assert!(
            STATE
                .db
                .read(|db| lyra_db::covers::get_source(db, release_db_id, CoverSource::Manual))?
                .is_none()
        );
        assert_eq!(
            std::fs::read_dir(&dir)?.count(),
            0,
            "no unrecorded file is left"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_provider_url_must_be_one_of_its_candidates() -> anyhow::Result<()> {
        let _guard = runtime_test_lock().await;
        init_default_test_state()?;
        let dispatch = FakePluginDispatch::install();
        let library = tempfile::tempdir()?;
        let admin = user("admin", true).await?;
        let (release_db_id, id, _) = release_with_local_cover(library.path()).await?;

        let error = set_provider(
            &STATE.db.get(),
            &admin,
            CoverOwnerKind::Release,
            &id,
            "provider",
            "http://127.0.0.1:9/cover.png",
        )
        .await
        .expect_err("the provider has no cover handler");
        assert!(matches!(error, CoverSelectionError::Invalid(_)), "{error}");

        let callback = dispatch.add(FakeResponse::Value(serde_json::json!({
            "candidates": [{ "url": "http://127.0.0.1:9/offered.png" }],
            "selected_index": 1,
        })));
        STATE
            .db
            .write(|db| lyra_db::providers::register(db, "provider"))
            .await?;
        {
            let registry = provider_registry();
            let mut registry = registry.write().await;
            registry.register(
                PluginId::new("test_plugin").expect("valid plugin id"),
                "provider".to_string(),
                None,
            )?;
            registry.set_cover_handler(
                "provider",
                EntityType::Release,
                ProviderCoverSpec {
                    timeout: Duration::from_secs(5),
                    require: Default::default(),
                    handler: callback,
                },
            );
        }

        search_release_cover_candidates(&STATE.db.get(), &id, Some("provider"), false).await?;
        assert_eq!(dispatch.calls(callback).len(), 1);
        let error = set_provider(
            &STATE.db.get(),
            &admin,
            CoverOwnerKind::Release,
            &id,
            "provider",
            "http://127.0.0.1:9/elsewhere.png",
        )
        .await
        .expect_err("the URL is not a candidate");
        assert!(error.to_string().contains("not one of provider"), "{error}");
        assert_eq!(
            dispatch.calls(callback).len(),
            2,
            "the URL is checked against a fresh search, not the cached one"
        );
        assert!(
            STATE
                .db
                .read(|db| lyra_db::covers::get_source(db, release_db_id, CoverSource::Provider))?
                .is_none()
        );
        Ok(())
    }

    #[test]
    fn an_artist_is_not_seen_through_a_related_one() -> anyhow::Result<()> {
        use lyra_db::{
            CreditType,
            artists::relations::{
                self,
                ArtistRelationType,
            },
            fixtures::{
                connect,
                connect_credit,
                insert_artist,
            },
        };

        let mut db = lyra_db::test_db::new_test_db()?;
        let library = lyra_db::test_db::insert_library(&mut db, "Shown", "/covers/shown")?;
        let release = insert_release(&mut db, "Release")?;
        connect(&mut db, library, release)?;
        let actor = insert_artist(&mut db, "Actor")?;
        connect_credit(&mut db, release, actor, CreditType::Artist, None, 0)?;
        let character = insert_artist(&mut db, "Character")?;
        relations::link(
            &mut db,
            actor,
            character,
            ArtistRelationType::VoiceActor,
            None,
        )?;
        let user = lyra_db::users::create(&mut db, &test_user("listener")?)?;
        let public_id = |id| -> anyhow::Result<String> {
            Ok(lyra_db::lookup::find_id_by_db_id(&db, id)?.expect("a public id"))
        };
        let listener = Principal::for_user(
            &db,
            user,
            Vec::new(),
            std::collections::HashSet::from([public_id(library)?]),
        );

        let owner = |artist| -> anyhow::Result<_> {
            Ok(resolve_owner(
                &db,
                &listener,
                CoverOwnerKind::Artist,
                &public_id(artist)?,
                Access::Read,
            ))
        };
        assert_eq!(owner(actor)??, actor);
        assert!(matches!(
            owner(character)?,
            Err(CoverSelectionError::NotFound(_))
        ));
        Ok(())
    }
}
