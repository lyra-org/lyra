// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! What a queue plays from, held to what its reader can see.

use agdb::DbId;
use lyra_db::playbacks::QueueSource;

use super::PlaybackError;
use crate::services::{
    auth::{
        Principal,
        access::PlaylistView,
    },
    catalog::Viewer,
};

/// Why a source can't go with a queue.
#[derive(Debug, thiserror::Error)]
pub(crate) enum SourceError {
    #[error("{0} not found: {1}")]
    NotFound(&'static str, String),
    #[error(transparent)]
    Internal(#[from] anyhow::Error),
}

impl From<SourceError> for PlaybackError {
    fn from(error: SourceError) -> Self {
        match error {
            SourceError::Internal(error) => Self::Internal(error),
            error @ SourceError::NotFound(..) => Self::InvalidQueue(error.to_string()),
        }
    }
}

/// Checks that the entity the source names exists and `principal`'s user sees it.
pub(crate) fn validate(
    db: &impl lyra_db::DbAccess,
    principal: &Principal,
    source: &QueueSource,
) -> Result<(), SourceError> {
    let viewer = Viewer::user(db, principal.clone()).map_err(anyhow::Error::from)?;
    if !visible(db, &viewer, source)? {
        return Err(SourceError::NotFound(
            source.kind(),
            source.entity_id().unwrap_or_default().to_string(),
        ));
    }
    Ok(())
}

/// The stored source as the user reads it: `None` once its entity is gone or hidden from them,
/// with playlists seen through `playlists`.
pub(crate) fn readable(
    db: &impl lyra_db::DbAccess,
    user_db_id: DbId,
    playlists: PlaylistView,
    source: Option<QueueSource>,
) -> anyhow::Result<Option<QueueSource>> {
    let Some(source) = source else {
        return Ok(None);
    };
    if source.entity_id().is_none() {
        return Ok(Some(source));
    }
    let Some(principal) = Principal::load(db, user_db_id)? else {
        return Ok(None);
    };
    let viewer = match playlists {
        PlaylistView::Role => Viewer::user(db, principal),
        PlaylistView::Listener => Viewer::listener(db, principal),
    }
    .map_err(anyhow::Error::from)?;
    Ok(visible(db, &viewer, &source)?.then_some(source))
}

/// Whether the entity the source names exists as its kind and the viewer sees it: exactly when
/// the kind's REST detail endpoint finds it for the viewer. Playlists and releases go through the
/// same checks as their detail endpoints. Artists, genres and labels read the graph by the rules
/// the detail endpoints read from the catalog index, which a write guard would have to rebuild: an
/// artist credited on a release the viewer sees or on a track of one, and a genre or label on a
/// release the viewer sees, admins seeing every artist and every genre or label on a release.
fn visible(
    db: &impl lyra_db::DbAccess,
    viewer: &Viewer,
    source: &QueueSource,
) -> anyhow::Result<bool> {
    let (Some(id), Some(entity_type)) = (source.entity_id(), source.entity_type()) else {
        return Ok(true);
    };
    let Some(entity_db_id) = lyra_db::lookup::find_node_id_by_id(db, id)? else {
        return Ok(false);
    };
    if !lyra_db::graph::is_kind(db, entity_db_id, entity_type)? {
        return Ok(false);
    }
    match source {
        QueueSource::Playlist { .. } => viewer.sees_playlist(db, entity_db_id),
        QueueSource::Release { .. } => viewer.sees_entity(db, entity_db_id),
        QueueSource::Artist { .. } => viewer.sees_artist(db, entity_db_id),
        QueueSource::Genre { .. } => {
            sees_any_release(db, viewer, lyra_db::genres::get_releases(db, entity_db_id)?)
        }
        QueueSource::Label { .. } => {
            sees_any_release(db, viewer, lyra_db::labels::get_releases(db, entity_db_id)?)
        }
        QueueSource::Favorites {} | QueueSource::Search {} | QueueSource::Mix {} => Ok(true),
    }
}

fn sees_any_release(
    db: &impl lyra_db::DbAccess,
    viewer: &Viewer,
    releases: Vec<DbId>,
) -> anyhow::Result<bool> {
    for release_db_id in releases {
        if viewer.sees_entity(db, release_db_id)? {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use agdb::DbAny;
    use lyra_db::{
        fixtures::{
            connect,
            insert_artist,
            insert_release,
            insert_track,
            link_track,
            test_user,
        },
        test_db::{
            connect_artist,
            insert_library,
            new_test_db,
        },
    };

    use super::*;

    /// A listener granted one library, and one entity of every kind on each side of it.
    struct Catalog {
        db: DbAny,
        listener: DbId,
        admin: DbId,
        visible: [QueueSource; 5],
        hidden: [QueueSource; 5],
    }

    /// The kinds of source naming an entity.
    #[derive(Clone, Copy)]
    enum Kind {
        Playlist,
        Release,
        Artist,
        Genre,
        Label,
    }

    impl Kind {
        fn source(self, id: String) -> QueueSource {
            match self {
                Self::Playlist => QueueSource::Playlist { id },
                Self::Release => QueueSource::Release { id },
                Self::Artist => QueueSource::Artist { id },
                Self::Genre => QueueSource::Genre { id },
                Self::Label => QueueSource::Label { id },
            }
        }
    }

    fn id_of(db: &DbAny, db_id: DbId) -> anyhow::Result<String> {
        Ok(lyra_db::lookup::find_id_by_db_id(db, db_id)?.expect("public id"))
    }

    fn catalog() -> anyhow::Result<Catalog> {
        let mut db = new_test_db()?;
        let listener = lyra_db::users::create(&mut db, &test_user("listener")?)?;
        let admin = lyra_db::users::create(&mut db, &test_user("admin")?)?;
        lyra_db::roles::ensure_builtin_roles(&mut db)?;
        lyra_db::roles::ensure_user_has_role(&mut db, admin, lyra_db::roles::BUILTIN_ADMIN_ROLE)?;
        let open = insert_library(&mut db, "Open", "/tmp/lyra-source-open")?;
        let locked = insert_library(&mut db, "Locked", "/tmp/lyra-source-locked")?;
        lyra_db::libraries::grant_access(
            &mut db,
            listener,
            open,
            lyra_db::libraries::AccessKind::ReadWrite,
        )?;
        let mut side = |library: DbId,
                        name: &str,
                        owner: DbId,
                        public: bool|
         -> anyhow::Result<[QueueSource; 5]> {
            let release = insert_release(&mut db, name)?;
            connect(&mut db, library, release)?;
            let artist = insert_artist(&mut db, name)?;
            connect_artist(&mut db, release, artist)?;
            lyra_db::genres::sync_release_genres(&mut db, release, &[name.to_string()])?;
            lyra_db::labels::sync_release_labels(
                &mut db,
                release,
                &[lyra_db::labels::LabelInput {
                    name: name.to_string(),
                    catalog_number: None,
                    external_id: None,
                }],
            )?;
            let playlist = lyra_db::playlists::create(
                &mut db,
                &lyra_db::Playlist {
                    db_id: None,
                    id: lyra_db::nanoid(),
                    name: name.to_string(),
                    description: None,
                    is_public: Some(public),
                    created_at_ms: None,
                    updated_at_ms: None,
                },
                owner,
            )?;
            let genre = lyra_db::genres::find_by_name(&db, name)?.expect("genre");
            let label = lyra_db::labels::find_by_name(&db, name)?.expect("label");
            Ok([
                Kind::Playlist.source(id_of(&db, playlist)?),
                Kind::Release.source(id_of(&db, release)?),
                Kind::Artist.source(id_of(&db, artist)?),
                Kind::Genre.source(id_of(&db, genre)?),
                Kind::Label.source(id_of(&db, label)?),
            ])
        };
        let visible = side(open, "Open", listener, false)?;
        let hidden = side(locked, "Locked", admin, false)?;
        Ok(Catalog {
            db,
            listener,
            admin,
            visible,
            hidden,
        })
    }

    fn principal(db: &DbAny, user: DbId) -> anyhow::Result<Principal> {
        Ok(Principal::load(db, user)?.expect("user"))
    }

    fn read(db: &DbAny, user: DbId, source: &QueueSource) -> anyhow::Result<Option<QueueSource>> {
        readable(db, user, PlaylistView::Role, Some(source.clone()))
    }

    /// Whether the kind's REST detail endpoint finds the entity for the principal, by the checks
    /// it makes.
    fn detail_finds(
        db: &DbAny,
        principal: &Principal,
        kind: Kind,
        entity_db_id: DbId,
    ) -> anyhow::Result<bool> {
        use crate::services::{
            auth::access,
            catalog::{
                artists::Artists,
                genres::Genres,
                lookups,
            },
        };
        let viewer = Viewer::user(db, principal.clone())?;
        Ok(match kind {
            Kind::Playlist => {
                lyra_db::playlists::get_by_id(db, entity_db_id)?.is_some()
                    && access::playlist_accessible(db, principal, entity_db_id)?
            }
            Kind::Release => {
                access::entity_accessible(db, principal, entity_db_id)?
                    && crate::services::releases::get_details(
                        db,
                        &viewer,
                        entity_db_id,
                        Default::default(),
                    )?
                    .is_some()
            }
            Kind::Artist => {
                lookups::visible::<Artists>(db, &viewer, &[entity_db_id])?.contains(&entity_db_id)
            }
            Kind::Genre => {
                lookups::visible::<Genres>(db, &viewer, &[entity_db_id])?.contains(&entity_db_id)
            }
            Kind::Label => !lookups::visible_label_releases(db, &viewer, entity_db_id)?.is_empty(),
        })
    }

    #[test]
    fn a_source_is_seen_exactly_when_its_detail_endpoint_finds_it() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let listener = lyra_db::users::create(&mut db, &test_user("listener")?)?;
        let admin = lyra_db::users::create(&mut db, &test_user("admin")?)?;
        lyra_db::roles::ensure_builtin_roles(&mut db)?;
        lyra_db::roles::ensure_user_has_role(&mut db, admin, lyra_db::roles::BUILTIN_ADMIN_ROLE)?;
        let open = insert_library(&mut db, "Open", "/tmp/lyra-detail-open")?;
        let locked = insert_library(&mut db, "Locked", "/tmp/lyra-detail-locked")?;
        lyra_db::libraries::grant_access(
            &mut db,
            listener,
            open,
            lyra_db::libraries::AccessKind::ReadWrite,
        )?;
        let mut entities = Vec::new();
        for (name, library) in [
            ("open", Some(open)),
            ("locked", Some(locked)),
            ("loose", None),
        ] {
            let release = insert_release(&mut db, name)?;
            if let Some(library) = library {
                connect(&mut db, library, release)?;
            }
            let artist = insert_artist(&mut db, name)?;
            connect_artist(&mut db, release, artist)?;
            let track = insert_track(&mut db, name)?;
            link_track(&mut db, release, track)?;
            let track_artist = insert_artist(&mut db, &format!("{name} track"))?;
            connect_artist(&mut db, track, track_artist)?;
            lyra_db::genres::sync_release_genres(&mut db, release, &[name.to_string()])?;
            lyra_db::labels::sync_release_labels(
                &mut db,
                release,
                &[lyra_db::labels::LabelInput {
                    name: name.to_string(),
                    catalog_number: None,
                    external_id: None,
                }],
            )?;
            entities.extend([
                (Kind::Release, name.to_string(), release),
                (Kind::Artist, name.to_string(), artist),
                (Kind::Artist, format!("{name} track"), track_artist),
                (
                    Kind::Genre,
                    name.to_string(),
                    lyra_db::genres::find_by_name(&db, name)?.expect("genre"),
                ),
                (
                    Kind::Label,
                    name.to_string(),
                    lyra_db::labels::find_by_name(&db, name)?.expect("label"),
                ),
            ]);
        }
        let uncredited = insert_artist(&mut db, "uncredited")?;
        let empty_genre = lyra_db::genres::resolve_by_name(&mut db, "empty")?;
        let empty_label = lyra_db::labels::resolve(
            &mut db,
            &lyra_db::labels::ResolveLabel {
                name: "empty",
                external_id: None,
            },
        )?;
        entities.extend([
            (Kind::Artist, "uncredited".to_string(), uncredited),
            (Kind::Genre, "empty".to_string(), empty_genre),
            (Kind::Label, "empty".to_string(), empty_label),
        ]);
        for (owner, public) in [(listener, false), (admin, false), (admin, true)] {
            let playlist = lyra_db::playlists::create(
                &mut db,
                &lyra_db::Playlist {
                    db_id: None,
                    id: lyra_db::nanoid(),
                    name: format!("{owner:?} {public}"),
                    description: None,
                    is_public: Some(public),
                    created_at_ms: None,
                    updated_at_ms: None,
                },
                owner,
            )?;
            entities.push((Kind::Playlist, format!("{owner:?} {public}"), playlist));
        }

        let mut seen = std::collections::HashMap::new();
        for (user, role) in [(admin, "admin"), (listener, "listener")] {
            let principal = principal(&db, user)?;
            for (kind, name, entity_db_id) in &entities {
                let source = kind.source(id_of(&db, *entity_db_id)?);
                let expected = detail_finds(&db, &principal, *kind, *entity_db_id)?;
                assert_eq!(
                    validate(&db, &principal, &source).is_ok(),
                    expected,
                    "{role} writing {} {name}",
                    source.kind()
                );
                assert_eq!(
                    read(&db, user, &source)?.is_some(),
                    expected,
                    "{role} reading {} {name}",
                    source.kind()
                );
                seen.insert((role, source.kind().to_string(), name.clone()), expected);
            }
        }
        let found =
            |role: &str, kind: &str, name: &str| seen[&(role, kind.to_string(), name.to_string())];
        for kind in ["genre", "label"] {
            for role in ["admin", "listener"] {
                assert!(!found(role, kind, "empty"), "{role} finds no empty {kind}");
            }
        }
        assert!(found("admin", "artist", "uncredited"));
        assert!(!found("listener", "artist", "uncredited"));
        for (kind, name) in [
            ("release", "open"),
            ("artist", "open"),
            ("artist", "open track"),
            ("genre", "open"),
            ("label", "open"),
        ] {
            assert!(
                found("listener", kind, name),
                "the listener finds {kind} {name}"
            );
        }
        for (kind, name) in [
            ("release", "loose"),
            ("artist", "locked track"),
            ("genre", "locked"),
            ("label", "loose"),
        ] {
            assert!(found("admin", kind, name), "an admin finds {kind} {name}");
            assert!(
                !found("listener", kind, name),
                "the listener misses {kind} {name}"
            );
        }
        Ok(())
    }

    #[test]
    fn each_kind_is_seen_by_its_rest_rule() -> anyhow::Result<()> {
        let catalog = catalog()?;
        let db = &catalog.db;
        let listener = principal(db, catalog.listener)?;
        let admin = principal(db, catalog.admin)?;
        for source in &catalog.visible {
            validate(db, &listener, source)?;
            assert_eq!(read(db, catalog.listener, source)?.as_ref(), Some(source));
        }
        for source in &catalog.hidden {
            let error = validate(db, &listener, source).expect_err("hidden from the listener");
            assert_eq!(
                error.to_string(),
                format!(
                    "{} not found: {}",
                    source.kind(),
                    source.entity_id().unwrap()
                )
            );
            assert_eq!(
                read(db, catalog.listener, source)?,
                None,
                "{}",
                source.kind()
            );
            validate(db, &admin, source)?;
            assert_eq!(read(db, catalog.admin, source)?.as_ref(), Some(source));
        }
        Ok(())
    }

    #[test]
    fn playlists_follow_the_view_they_are_read_with() -> anyhow::Result<()> {
        let mut catalog = catalog()?;
        let playlist = catalog.hidden[0].clone();
        let playlist_db_id =
            lyra_db::lookup::find_node_id_by_id(&catalog.db, playlist.entity_id().unwrap())?
                .unwrap();
        let mut stored = lyra_db::playlists::get_by_id(&catalog.db, playlist_db_id)?.unwrap();
        stored.is_public = Some(true);
        lyra_db::playlists::update(&mut catalog.db, &stored)?;
        let db = &catalog.db;
        validate(db, &principal(db, catalog.listener)?, &playlist)?;
        for view in [PlaylistView::Role, PlaylistView::Listener] {
            assert_eq!(
                readable(db, catalog.listener, view, Some(playlist.clone()))?,
                Some(playlist.clone())
            );
        }
        let private = catalog.visible[0].clone();
        assert_eq!(
            readable(
                db,
                catalog.admin,
                PlaylistView::Listener,
                Some(private.clone())
            )?,
            None,
            "as a listener, an admin sees another user's playlist only while it is public"
        );
        assert_eq!(read(db, catalog.admin, &private)?, Some(private));
        Ok(())
    }

    #[test]
    fn an_id_must_name_an_entity_of_its_kind() -> anyhow::Result<()> {
        let catalog = catalog()?;
        let db = &catalog.db;
        let admin = principal(db, catalog.admin)?;
        let [playlist, release, ..] = catalog.visible.clone();
        for wrong in [
            Kind::Playlist.source(release.entity_id().unwrap().to_string()),
            Kind::Artist.source(playlist.entity_id().unwrap().to_string()),
            Kind::Release.source("missing".to_string()),
        ] {
            assert!(matches!(
                validate(db, &admin, &wrong),
                Err(SourceError::NotFound(..))
            ));
            assert_eq!(read(db, catalog.admin, &wrong)?, None);
        }
        Ok(())
    }

    #[test]
    fn a_list_source_is_seen_by_everyone() -> anyhow::Result<()> {
        let catalog = catalog()?;
        let db = &catalog.db;
        let listener = principal(db, catalog.listener)?;
        for source in [
            QueueSource::Favorites {},
            QueueSource::Search {},
            QueueSource::Mix {},
        ] {
            validate(db, &listener, &source)?;
            assert_eq!(read(db, catalog.listener, &source)?, Some(source));
        }
        Ok(())
    }
}
