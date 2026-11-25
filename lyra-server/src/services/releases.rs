// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::collections::HashMap;

use agdb::{
    DbAny,
    DbId,
};

use lyra_db::{
    Entry,
    Release,
    Track,
};

use super::{
    catalog::{
        Viewer,
        lookups,
    },
    entities::{
        ResolvedCreditedArtist,
        relations,
    },
    entries as entry_service,
    playback_sources::ListedSource,
};

pub(crate) mod chains;
mod similarity;

pub(crate) use similarity::{
    DEFAULT_SIMILAR_RELEASE_LIMIT,
    MAX_SIMILAR_RELEASE_LIMIT,
    SimilarReleaseOptions,
    similar,
    similar_on,
};

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ReleaseIncludes {
    pub(crate) artists: bool,
    pub(crate) tracks: bool,
    pub(crate) track_artists: bool,
    pub(crate) track_sources: bool,
    pub(crate) entries: bool,
}

pub(crate) struct ReleaseDetails {
    pub(crate) release_db_id: DbId,
    pub(crate) release: Release,
    pub(crate) artists: Option<Vec<ResolvedCreditedArtist>>,
    pub(crate) tracks: Option<Vec<Track>>,
    pub(crate) track_artists: Option<HashMap<DbId, Vec<ResolvedCreditedArtist>>>,
    pub(crate) track_sources: Option<HashMap<DbId, Vec<ListedSource>>>,
    pub(crate) entries: Option<Vec<Entry>>,
}

pub(crate) fn list_details_for_releases(
    db: &DbAny,
    viewer: &Viewer,
    includes: ReleaseIncludes,
    releases: Vec<Release>,
) -> anyhow::Result<Vec<ReleaseDetails>> {
    let release_ids = relations::db_ids_from_releases(&releases);
    let needs_release_tracks =
        includes.tracks || includes.track_artists || includes.track_sources || includes.entries;
    let needs_release_artists = includes.artists || includes.track_artists;

    let mut tracks_by_release = if needs_release_tracks {
        relations::release_tracks_by_release(db, &release_ids)?
    } else {
        HashMap::new()
    };
    let artists_by_release = if needs_release_artists {
        Some(relations::release_credited_artists_by_release(
            db,
            &release_ids,
        )?)
    } else {
        None
    };
    let sources_by_track = if includes.track_sources {
        let mut track_ids = tracks_by_release
            .values()
            .flat_map(|tracks| relations::db_ids_from_tracks(tracks))
            .collect::<Vec<_>>();
        track_ids.sort_unstable();
        track_ids.dedup();
        Some(lookups::sources_by_track(db, viewer, &track_ids)?)
    } else {
        None
    };
    let mut details = Vec::with_capacity(releases.len());
    for release in releases {
        let release_db_id = release
            .db_id
            .clone()
            .map(DbId::from)
            .ok_or_else(|| anyhow::anyhow!("release missing db id"))?;

        let release_tracks = if needs_release_tracks {
            tracks_by_release.remove(&release_db_id).unwrap_or_default()
        } else {
            Vec::new()
        };
        let artists = artists_by_release
            .as_ref()
            .filter(|_| includes.artists)
            .map(|m| m.get(&release_db_id).cloned().unwrap_or_default());
        let track_artists = if includes.track_artists {
            let track_ids = relations::db_ids_from_tracks(&release_tracks);
            Some(relations::track_credited_artists_by_track(
                db,
                &track_ids,
                None,
                artists_by_release.as_ref(),
                Some(release_db_id),
            )?)
        } else {
            None
        };
        let track_sources = sources_by_track.as_ref().map(|sources_by_track| {
            relations::db_ids_from_tracks(&release_tracks)
                .into_iter()
                .filter_map(|track| Some((track, sources_by_track.get(&track)?.clone())))
                .collect()
        });
        let entries = if includes.entries {
            Some(entry_service::visible(
                db,
                viewer,
                relations::unique_entries_for_tracks(db, &release_tracks)?,
            )?)
        } else {
            None
        };
        let tracks = if includes.tracks {
            Some(release_tracks)
        } else {
            None
        };

        details.push(ReleaseDetails {
            release_db_id,
            release,
            artists,
            tracks,
            track_artists,
            track_sources,
            entries,
        });
    }

    Ok(details)
}

pub(crate) fn get_details(
    db: &DbAny,
    viewer: &Viewer,
    release_db_id: DbId,
    includes: ReleaseIncludes,
) -> anyhow::Result<Option<ReleaseDetails>> {
    let Some(release) = lyra_db::releases::get_by_id(db, release_db_id)? else {
        return Ok(None);
    };

    Ok(
        list_details_for_releases(db, viewer, includes, vec![release])?
            .into_iter()
            .next(),
    )
}

#[cfg(test)]
mod tests {
    use agdb::{
        DbAny,
        DbId,
        QueryBuilder,
    };
    use lyra_db::roots::{
        self,
        Root,
    };

    use super::*;
    use crate::services::auth::Principal;
    use crate::services::catalog::{
        self,
        pipeline::Catalog,
        releases::{
            ReleaseFilter,
            ReleaseKey,
            Releases,
        },
    };
    use crate::services::entities::ArtistCreditSource;
    use anyhow::Context;
    use lyra_db::Artist;
    use lyra_db::fixtures::{
        connect,
        insert_file_entry,
        insert_track,
        test_user,
    };
    use lyra_db::nanoid;
    use lyra_db::test_db::{
        connect_artist,
        insert_library,
        new_test_db,
    };
    use std::collections::HashSet;

    fn list_details_with_query(
        db: &DbAny,
        includes: ReleaseIncludes,
        query: &catalog::Query<Releases>,
    ) -> anyhow::Result<Vec<ReleaseDetails>> {
        let ids = catalog::order(db, &catalog::Viewer::System, query)?;
        let releases = Releases::hydrate(db, &ids)?;
        list_details_for_releases(
            db,
            &catalog::Viewer::System,
            includes,
            releases.into_iter().map(|release| release.item).collect(),
        )
    }

    fn insert_release(
        db: &mut DbAny,
        title: &str,
        sort_title: Option<&str>,
        year: Option<u32>,
        genres: Option<Vec<&str>>,
    ) -> anyhow::Result<DbId> {
        let genre_strings: Option<Vec<String>> =
            genres.map(|values| values.into_iter().map(ToString::to_string).collect());
        let release = Release {
            db_id: None,
            id: nanoid(),
            release_title: title.to_string(),
            sort_title: sort_title.map(ToString::to_string),
            release_type: None,
            secondary_types: None,
            release_date: year.map(|year| format!("{year:04}")),
            media_formats: None,
            barcode: None,
            description: None,
            locked: None,
            created_at_ms: None,
            file_created_at_ms: None,
        };

        let result = db.exec_mut(QueryBuilder::insert().element(&release).query())?;
        let release_db_id = result
            .ids()
            .first()
            .copied()
            .ok_or_else(|| anyhow::anyhow!("release insert returned no id"))?;
        roots::link(db, Root::Releases, release_db_id)?;

        if let Some(genre_names) = &genre_strings {
            lyra_db::genres::sync_release_genres(db, release_db_id, genre_names)?;
        }

        Ok(release_db_id)
    }

    #[test]
    fn list_details_with_query_filters_by_search_year_and_genre() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        insert_release(
            &mut db,
            "Blue Train",
            Some("Blue Train"),
            Some(1957),
            Some(vec!["Jazz"]),
        )?;
        insert_release(
            &mut db,
            "Blue Sky Noise",
            Some("Blue Sky Noise"),
            Some(2010),
            Some(vec!["Rock"]),
        )?;
        insert_release(
            &mut db,
            "Red Release",
            Some("Red Release"),
            Some(2010),
            Some(vec!["Rock"]),
        )?;

        let rock = lyra_db::genres::find_by_name(&db, "rock")?.context("rock genre")?;
        let mut query = catalog::Query::<Releases>::new(ReleaseFilter {
            years: vec![2010],
            genres: vec![rock],
            ..ReleaseFilter::default()
        });
        query.matching.search = Some("blue".to_string());
        let details = list_details_with_query(&db, ReleaseIncludes::default(), &query)?;

        assert_eq!(details.len(), 1);
        assert_eq!(details[0].release.release_title, "Blue Sky Noise");
        Ok(())
    }

    #[test]
    fn get_details_returns_none_for_missing_release() -> anyhow::Result<()> {
        let db = new_test_db()?;
        let result = get_details(
            &db,
            &catalog::Viewer::System,
            DbId(999_999),
            ReleaseIncludes::default(),
        )?;
        assert!(result.is_none());
        Ok(())
    }

    #[test]
    fn get_details_hydrates_tracks_and_artists() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let release_id = insert_release(&mut db, "Kind of Blue", None, Some(1959), None)?;

        let track = Track {
            db_id: None,
            id: nanoid(),
            track_title: "So What".to_string(),
            sort_title: None,
            year: None,
            disc: Some(1),
            disc_total: None,
            track: Some(1),
            track_total: None,
            duration_ms: Some(540_000),
            track_gain_db: None,
            album_gain_db: None,
            locked: None,
            created_at_ms: None,
            file_created_at_ms: None,
        };
        let qr = db.exec_mut(QueryBuilder::insert().element(&track).query())?;
        let track_id = *qr.ids().first().unwrap();
        roots::link(&mut db, Root::Tracks, track_id)?;
        lyra_db::fixtures::link_track(&mut db, release_id, track_id)?;

        let artist = Artist {
            db_id: None,
            id: nanoid(),
            artist_name: "Miles Davis".to_string(),
            scan_name: "miles davis".to_string(),
            scan_aliases: Vec::new(),
            sort_name: None,
            artist_type: None,
            description: None,
            credited: false,
            locked: None,
            created_at_ms: None,
        };
        let qr = db.exec_mut(QueryBuilder::insert().element(&artist).query())?;
        let artist_id = *qr.ids().first().unwrap();
        roots::link(&mut db, Root::Artists, artist_id)?;
        connect_artist(&mut db, release_id, artist_id)?;

        let includes = ReleaseIncludes {
            artists: true,
            tracks: true,
            track_artists: false,
            track_sources: false,
            entries: false,
        };
        let details = get_details(&db, &catalog::Viewer::System, release_id, includes)?
            .expect("release should exist");

        assert_eq!(details.release.release_title, "Kind of Blue");
        assert_eq!(details.release_db_id, release_id);

        let tracks = details.tracks.expect("tracks should be included");
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].track_title, "So What");

        let artists = details.artists.expect("artists should be included");
        assert_eq!(artists.len(), 1);
        assert_eq!(artists[0].artist.artist_name, "Miles Davis");
        assert_eq!(artists[0].credit.credit_type, lyra_db::CreditType::Artist);
        assert_eq!(artists[0].source, ArtistCreditSource::Release);

        assert!(details.entries.is_none());
        Ok(())
    }

    #[test]
    fn get_details_omits_includes_when_disabled() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let release_id = insert_release(&mut db, "Test Release", None, None, None)?;

        let includes = ReleaseIncludes {
            artists: false,
            tracks: false,
            track_artists: false,
            track_sources: false,
            entries: false,
        };
        let details = get_details(&db, &catalog::Viewer::System, release_id, includes)?
            .expect("release should exist");
        assert!(details.artists.is_none());
        assert!(details.tracks.is_none());
        assert!(details.entries.is_none());
        Ok(())
    }

    fn entry_names(details: ReleaseDetails) -> Vec<String> {
        let mut names = details
            .entries
            .expect("entries should be included")
            .into_iter()
            .map(|entry| entry.name)
            .collect::<Vec<_>>();
        names.sort();
        names
    }

    #[test]
    fn release_entries_stop_at_the_libraries_the_viewer_sees() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let user_db_id = lyra_db::users::create(&mut db, &test_user("listener")?)?;
        let shown = insert_library(&mut db, "Shown", "/music/shown")?;
        let hidden = insert_library(&mut db, "Hidden", "/music/hidden")?;
        let shown_public_id = lyra_db::libraries::get_by_id(&db, shown)?.unwrap().id;
        let release_id = insert_release(&mut db, "Spanning", None, None, None)?;
        connect(&mut db, shown, release_id)?;
        connect(&mut db, hidden, release_id)?;

        let shown_file = insert_file_entry(&mut db, shown, "shown.flac")?;
        let hidden_file = insert_file_entry(&mut db, hidden, "hidden.flac")?;
        let shared = insert_track(&mut db, "Shared")?;
        let second = insert_track(&mut db, "Second")?;
        for track in [shared, second] {
            lyra_db::fixtures::link_track(&mut db, release_id, track)?;
            connect(&mut db, shown, track)?;
            connect(&mut db, track, shown_file)?;
        }
        connect(&mut db, hidden, shared)?;
        connect(&mut db, shared, hidden_file)?;

        let includes = ReleaseIncludes {
            entries: true,
            ..ReleaseIncludes::default()
        };
        // Managing libraries doesn't lift library restriction; only Admin does.
        let manager = catalog::Viewer::user(
            &db,
            Principal::for_user(
                &db,
                user_db_id,
                vec![lyra_db::Permission::ManageLibraries],
                HashSet::from([shown_public_id]),
            ),
        )?;
        let admin = catalog::Viewer::user(
            &db,
            Principal::for_user(
                &db,
                user_db_id,
                vec![lyra_db::Permission::Admin],
                HashSet::new(),
            ),
        )?;

        assert_eq!(
            entry_names(get_details(&db, &manager, release_id, includes)?.unwrap()),
            ["shown.flac"],
            "the shown file appears once, and the hidden library's not at all"
        );
        for viewer in [&admin, &catalog::Viewer::System] {
            assert_eq!(
                entry_names(get_details(&db, viewer, release_id, includes)?.unwrap()),
                ["hidden.flac", "shown.flac"]
            );
        }
        Ok(())
    }

    #[test]
    fn list_details_with_query_applies_sorting() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        insert_release(&mut db, "First", Some("alpha"), None, None)?;
        insert_release(&mut db, "Second", Some("charlie"), None, None)?;
        insert_release(&mut db, "Third", Some("bravo"), None, None)?;

        let mut query = catalog::Query::<Releases>::new(ReleaseFilter::default());
        query.sort = vec![(ReleaseKey::SortName, catalog::Direction::Descending)];
        let details = list_details_with_query(&db, ReleaseIncludes::default(), &query)?;
        let titles: Vec<String> = details
            .into_iter()
            .map(|detail| detail.release.release_title)
            .collect();

        assert_eq!(titles, vec!["Second", "Third", "First"]);
        Ok(())
    }
}
