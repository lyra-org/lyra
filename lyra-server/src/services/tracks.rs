// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use agdb::{
    DbAny,
    DbId,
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
    playback_sources::ListedSource,
};
use lyra_db::{
    Release,
    Track,
};

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct TrackIncludes {
    pub(crate) releases: bool,
    pub(crate) artists: bool,
    pub(crate) sources: bool,
}

pub(crate) struct TrackDetails {
    pub(crate) track: Track,
    /// The releases holding the track that the viewer sees.
    pub(crate) releases: Option<Vec<Release>>,
    /// The track's artists, else those of the releases holding it that the viewer sees.
    pub(crate) artists: Option<Vec<ResolvedCreditedArtist>>,
    /// The track's sources whose files the viewer sees, in the order playback tries them.
    pub(crate) sources: Option<Vec<ListedSource>>,
}

/// The details of `tracks`, with the includes the viewer sees. They read the catalog index, so the
/// caller must not hold a catalog write guard.
pub(crate) fn list_details_for_tracks(
    db: &DbAny,
    viewer: &Viewer,
    includes: TrackIncludes,
    tracks: Vec<Track>,
) -> anyhow::Result<Vec<TrackDetails>> {
    let track_ids = relations::db_ids_from_tracks(&tracks);

    let releases_by_track = includes
        .releases
        .then(|| relations::visible_releases_by_track(db, viewer, &track_ids))
        .transpose()?;
    let artists_by_track = includes
        .artists
        .then(|| {
            relations::visible_track_credited_artists_by_track(
                db,
                viewer,
                &track_ids,
                releases_by_track.as_ref(),
            )
        })
        .transpose()?;
    let sources_by_track = includes
        .sources
        .then(|| lookups::sources_by_track(db, viewer, &track_ids))
        .transpose()?;

    let mut details = Vec::with_capacity(tracks.len());
    for track in tracks {
        let track_db_id = track
            .db_id
            .clone()
            .map(DbId::from)
            .ok_or_else(|| anyhow::anyhow!("track missing db id"))?;
        let releases = releases_by_track
            .as_ref()
            .map(|m| m.get(&track_db_id).cloned().unwrap_or_default());
        let artists = artists_by_track
            .as_ref()
            .map(|m| m.get(&track_db_id).cloned().unwrap_or_default());
        let sources = sources_by_track
            .as_ref()
            .map(|m| m.get(&track_db_id).cloned().unwrap_or_default());

        details.push(TrackDetails {
            track,
            releases,
            artists,
            sources,
        });
    }

    Ok(details)
}

pub(crate) fn get_details(
    db: &DbAny,
    viewer: &Viewer,
    track_db_id: DbId,
    includes: TrackIncludes,
) -> anyhow::Result<Option<TrackDetails>> {
    let Some(track) = lyra_db::tracks::get_by_id(db, track_db_id)? else {
        return Ok(None);
    };

    Ok(list_details_for_tracks(db, viewer, includes, vec![track])?
        .into_iter()
        .next())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::entities::ArtistCreditSource;
    use lyra_db::fixtures::{
        insert_artist,
        insert_release,
        insert_track,
        link_track,
    };
    use lyra_db::roots::{
        self,
        Root,
    };
    use lyra_db::test_db::{
        connect_artist,
        new_test_db,
    };

    fn list_details(db: &DbAny, includes: TrackIncludes) -> anyhow::Result<Vec<TrackDetails>> {
        let tracks = roots::members(db, Root::Tracks)?;
        list_details_for_tracks(db, &Viewer::System, includes, tracks)
    }

    #[test]
    fn list_details_returns_tracks_with_releases_and_artists() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let release_id = insert_release(&mut db, "Blue Train")?;
        let track_id = insert_track(&mut db, "Blue Train")?;
        let artist_id = insert_artist(&mut db, "Coltrane")?;

        link_track(&mut db, release_id, track_id)?;
        connect_artist(&mut db, track_id, artist_id)?;

        let includes = TrackIncludes {
            releases: true,
            artists: true,
            sources: false,
        };
        let details = list_details(&db, includes)?;

        assert_eq!(details.len(), 1);
        assert_eq!(details[0].track.track_title, "Blue Train");
        assert_eq!(
            details[0].track.db_id.clone().map(DbId::from),
            Some(track_id)
        );

        let releases = details[0].releases.as_ref().expect("releases included");
        assert_eq!(releases.len(), 1);
        assert_eq!(releases[0].release_title, "Blue Train");

        let artists = details[0].artists.as_ref().expect("artists included");
        assert_eq!(artists.len(), 1);
        assert_eq!(artists[0].artist.artist_name, "Coltrane");
        assert_eq!(artists[0].credit.credit_type, lyra_db::CreditType::Artist);
        assert_eq!(artists[0].source, ArtistCreditSource::Track);

        Ok(())
    }

    #[test]
    fn list_details_omits_includes_when_disabled() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        insert_track(&mut db, "Lone Track")?;

        let includes = TrackIncludes {
            releases: false,
            artists: false,
            sources: false,
        };
        let details = list_details(&db, includes)?;

        assert_eq!(details.len(), 1);
        assert!(details[0].releases.is_none());
        assert!(details[0].artists.is_none());
        Ok(())
    }

    #[test]
    fn get_details_returns_none_for_missing_track() -> anyhow::Result<()> {
        let db = new_test_db()?;
        let result = get_details(
            &db,
            &Viewer::System,
            DbId(999_999),
            TrackIncludes::default(),
        )?;
        assert!(result.is_none());
        Ok(())
    }

    #[test]
    fn get_details_hydrates_releases_and_artists() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let release_id = insert_release(&mut db, "Mingus Ah Um")?;
        let track_id = insert_track(&mut db, "Goodbye Pork Pie Hat")?;
        let artist_id = insert_artist(&mut db, "Mingus")?;

        link_track(&mut db, release_id, track_id)?;
        connect_artist(&mut db, track_id, artist_id)?;

        let includes = TrackIncludes {
            releases: true,
            artists: true,
            sources: false,
        };
        let details =
            get_details(&db, &Viewer::System, track_id, includes)?.expect("track should exist");

        assert_eq!(details.track.track_title, "Goodbye Pork Pie Hat");

        let releases = details.releases.expect("releases included");
        assert_eq!(releases.len(), 1);
        assert_eq!(releases[0].release_title, "Mingus Ah Um");

        let artists = details.artists.expect("artists included");
        assert_eq!(artists.len(), 1);
        assert_eq!(artists[0].artist.artist_name, "Mingus");
        assert_eq!(artists[0].credit.credit_type, lyra_db::CreditType::Artist);
        assert_eq!(artists[0].source, ArtistCreditSource::Track);

        Ok(())
    }

    #[test]
    fn get_details_resolves_artists_from_release_when_track_has_none() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let release_id = insert_release(&mut db, "Release")?;
        let track_id = insert_track(&mut db, "Track")?;
        let artist_id = insert_artist(&mut db, "Release Artist")?;

        link_track(&mut db, release_id, track_id)?;
        connect_artist(&mut db, release_id, artist_id)?;
        // No direct track -> artist edge

        let includes = TrackIncludes {
            releases: false,
            artists: true,
            sources: false,
        };
        let details =
            get_details(&db, &Viewer::System, track_id, includes)?.expect("track should exist");

        let artists = details.artists.expect("artists included");
        assert_eq!(artists.len(), 1);
        assert_eq!(artists[0].artist.artist_name, "Release Artist");
        assert_eq!(artists[0].credit.credit_type, lyra_db::CreditType::Artist);
        assert_eq!(artists[0].source, ArtistCreditSource::Release);

        Ok(())
    }

    #[test]
    fn list_details_gives_a_repeated_track_the_same_includes() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let release_id = insert_release(&mut db, "Mingus Ah Um")?;
        let track_id = insert_track(&mut db, "Fables of Faubus")?;
        let artist_id = insert_artist(&mut db, "Mingus")?;
        link_track(&mut db, release_id, track_id)?;
        connect_artist(&mut db, release_id, artist_id)?;
        let track = lyra_db::tracks::get_by_id(&db, track_id)?.expect("track should exist");

        for releases in [true, false] {
            let includes = TrackIncludes {
                releases,
                artists: true,
                sources: false,
            };
            let details = list_details_for_tracks(
                &db,
                &Viewer::System,
                includes,
                vec![track.clone(), track.clone()],
            )?;
            assert_eq!(details.len(), 2);
            for detail in details {
                let release_titles = detail.releases.map(|releases| {
                    releases
                        .into_iter()
                        .map(|release| release.release_title)
                        .collect::<Vec<_>>()
                });
                assert_eq!(
                    release_titles,
                    releases.then(|| vec!["Mingus Ah Um".to_string()])
                );
                let artists = detail.artists.expect("artists included");
                assert_eq!(artists.len(), 1);
                assert_eq!(artists[0].artist.artist_name, "Mingus");
                assert_eq!(artists[0].source, ArtistCreditSource::Release);
            }
        }
        Ok(())
    }
}
