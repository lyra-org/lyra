// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::collections::{
    HashMap,
    HashSet,
};

use agdb::{
    DbAny,
    DbId,
};

use crate::services::catalog::{
    Viewer,
    lookups,
};
use lyra_db::{
    Artist,
    ArtistRelationType,
};

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct ArtistIncludes {
    pub(crate) relations: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RelationDirection {
    Incoming,
    Outgoing,
}

#[derive(Clone, Debug)]
pub(crate) struct ResolvedRelation {
    pub(crate) relation_type: ArtistRelationType,
    pub(crate) attributes: Option<String>,
    pub(crate) direction: RelationDirection,
    pub(crate) artist: Artist,
}

pub(crate) struct ArtistDetails {
    pub(crate) artist: Artist,
    /// The artist's relations to artists the viewer sees.
    pub(crate) relations: Option<Vec<ResolvedRelation>>,
}

pub(crate) fn get_relations(
    db: &DbAny,
    artist_db_id: DbId,
) -> anyhow::Result<Vec<ResolvedRelation>> {
    let mut resolved = Vec::new();

    let incoming = lyra_db::artists::relations::get_relations_to(db, artist_db_id, None)?;
    for (relation, peer_id) in incoming {
        if let Some(peer_artist) = lyra_db::artists::get_by_id(db, peer_id)? {
            resolved.push(ResolvedRelation {
                relation_type: relation.relation_type,
                attributes: relation.attributes,
                direction: RelationDirection::Incoming,
                artist: peer_artist,
            });
        }
    }

    let outgoing = lyra_db::artists::relations::get_relations_from(db, artist_db_id, None)?;
    for (relation, peer_id) in outgoing {
        if let Some(peer_artist) = lyra_db::artists::get_by_id(db, peer_id)? {
            resolved.push(ResolvedRelation {
                relation_type: relation.relation_type,
                attributes: relation.attributes,
                direction: RelationDirection::Outgoing,
                artist: peer_artist,
            });
        }
    }

    Ok(resolved)
}

pub(crate) fn get_relations_many(
    db: &DbAny,
    artist_db_ids: &[DbId],
) -> anyhow::Result<HashMap<DbId, Vec<ResolvedRelation>>> {
    let mut relations_by_artist_id = HashMap::new();
    let mut seen = HashSet::new();

    for artist_db_id in artist_db_ids.iter().copied() {
        if artist_db_id.0 <= 0 || !seen.insert(artist_db_id) {
            continue;
        }

        relations_by_artist_id.insert(artist_db_id, get_relations(db, artist_db_id)?);
    }

    Ok(relations_by_artist_id)
}

/// The details of `artists`; the relations include reads the catalog index, so the caller must
/// not hold a catalog write guard.
pub(crate) fn list_details_for_artists(
    db: &DbAny,
    viewer: &Viewer,
    includes: ArtistIncludes,
    artists: Vec<Artist>,
) -> anyhow::Result<Vec<ArtistDetails>> {
    let mut relations_by_artist = if includes.relations {
        let artist_ids = artists
            .iter()
            .filter_map(|artist| artist.db_id.clone().map(DbId::from))
            .collect::<Vec<_>>();
        lookups::artist_relations(db, viewer, &artist_ids)?
    } else {
        HashMap::new()
    };
    artists
        .into_iter()
        .map(|artist| {
            let artist_db_id = artist
                .db_id
                .clone()
                .map(DbId::from)
                .ok_or_else(|| anyhow::anyhow!("artist missing db id"))?;
            let relations = includes.relations.then(|| {
                relations_by_artist
                    .remove(&artist_db_id)
                    .unwrap_or_default()
            });
            Ok(ArtistDetails { artist, relations })
        })
        .collect()
}

pub(crate) fn get_details(
    db: &DbAny,
    viewer: &Viewer,
    artist_db_id: DbId,
    includes: ArtistIncludes,
) -> anyhow::Result<Option<ArtistDetails>> {
    let Some(artist) = lyra_db::artists::get_by_id(db, artist_db_id)? else {
        return Ok(None);
    };

    Ok(
        list_details_for_artists(db, viewer, includes, vec![artist])?
            .into_iter()
            .next(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::catalog::{
        self,
        CreditTypeFilter,
        artists::{
            ArtistFilter,
            Artists,
        },
        pipeline::Catalog,
    };
    use lyra_db::artists::relations::link as link_artist_relation;
    use lyra_db::fixtures::{
        connect,
        insert_artist,
        insert_release,
        insert_track,
    };
    use lyra_db::test_db::{
        connect_artist,
        insert_credited_artist,
        insert_library,
        new_test_db,
    };

    fn list_details(db: &DbAny, includes: ArtistIncludes) -> anyhow::Result<Vec<ArtistDetails>> {
        list_details_for_artists(
            db,
            &catalog::Viewer::System,
            includes,
            credited_names(db, ArtistFilter::default())?,
        )
    }

    /// The artists a system query with `filter` returns.
    fn credited_names(db: &DbAny, filter: ArtistFilter) -> anyhow::Result<Vec<Artist>> {
        let query = catalog::Query::<Artists>::new(filter);
        let ids = catalog::order(db, &catalog::Viewer::System, &query)?;
        Ok(Artists::hydrate(db, &ids)?
            .into_iter()
            .map(|artist| artist.item)
            .collect())
    }

    /// One page of a system browse with `filter`: its names and the total.
    fn browse(
        db: &DbAny,
        filter: ArtistFilter,
        offset: u64,
        limit: u64,
    ) -> anyhow::Result<(Vec<String>, u64)> {
        let query = catalog::Query::<Artists>::new(filter);
        let page = catalog::page(db, &catalog::Viewer::System, &query, offset, Some(limit))?;
        Ok((
            page.items
                .into_iter()
                .map(|artist| artist.item.artist_name)
                .collect(),
            page.total,
        ))
    }

    fn set_artist_type(
        db: &mut DbAny,
        artist_db_id: DbId,
        artist_type: lyra_db::ArtistType,
    ) -> anyhow::Result<()> {
        let mut artist = lyra_db::artists::get_by_id(db, artist_db_id)?
            .ok_or_else(|| anyhow::anyhow!("artist should exist"))?;
        artist.set_artist_type(artist_type);
        lyra_db::artists::update(db, &artist)
    }

    #[test]
    fn list_details_omits_relations_unless_included() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let solo = insert_credited_artist(&mut db, "Solo Artist")?;
        let band = insert_credited_artist(&mut db, "Band")?;
        link_artist_relation(
            &mut db,
            solo,
            band,
            lyra_db::ArtistRelationType::MemberOf,
            None,
        )?;

        let details = list_details(&db, ArtistIncludes::default())?;
        assert_eq!(details.len(), 2);
        assert!(details.iter().all(|detail| detail.relations.is_none()));

        let details = list_details(&db, ArtistIncludes { relations: true })?;
        let related = details
            .iter()
            .map(|detail| {
                let relations = detail.relations.as_ref().expect("relations included");
                (
                    detail.artist.artist_name.as_str(),
                    relations
                        .iter()
                        .map(|relation| relation.artist.artist_name.as_str())
                        .collect::<Vec<_>>(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            related,
            [("Band", vec!["Solo Artist"]), ("Solo Artist", vec!["Band"])]
        );
        Ok(())
    }

    #[test]
    fn get_details_returns_none_for_missing_artist() -> anyhow::Result<()> {
        let db = new_test_db()?;
        let result = get_details(
            &db,
            &catalog::Viewer::System,
            DbId(999_999),
            ArtistIncludes::default(),
        )?;
        assert!(result.is_none());
        Ok(())
    }

    #[test]
    fn get_relations_returns_incoming_and_outgoing_artist_relations() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let person_id = insert_artist(&mut db, "Voice Actor")?;
        let character_id = insert_artist(&mut db, "Character")?;

        link_artist_relation(
            &mut db,
            person_id,
            character_id,
            lyra_db::ArtistRelationType::VoiceActor,
            None,
        )?;

        let incoming = get_relations(&db, character_id)?;
        assert_eq!(incoming.len(), 1);
        assert_eq!(incoming[0].artist.artist_name, "Voice Actor");
        assert_eq!(incoming[0].direction, RelationDirection::Incoming);
        assert_eq!(
            incoming[0].relation_type,
            lyra_db::ArtistRelationType::VoiceActor
        );

        let outgoing = get_relations(&db, person_id)?;
        assert_eq!(outgoing.len(), 1);
        assert_eq!(outgoing[0].artist.artist_name, "Character");
        assert_eq!(outgoing[0].direction, RelationDirection::Outgoing);
        assert_eq!(
            outgoing[0].relation_type,
            lyra_db::ArtistRelationType::VoiceActor
        );

        Ok(())
    }

    #[test]
    fn get_relations_many_returns_entries_per_requested_artist() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let person_id = insert_artist(&mut db, "Voice Actor")?;
        let character_id = insert_artist(&mut db, "Character")?;

        link_artist_relation(
            &mut db,
            person_id,
            character_id,
            lyra_db::ArtistRelationType::VoiceActor,
            None,
        )?;

        let related = get_relations_many(&db, &[person_id, character_id, person_id])?;
        assert_eq!(related.len(), 2);
        assert_eq!(related.get(&person_id).map(Vec::len), Some(1));
        assert_eq!(related.get(&character_id).map(Vec::len), Some(1));

        Ok(())
    }

    #[test]
    fn browsing_pages_and_counts_only_credited_artists() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        for name in ["Alpha", "Delta", "Foxtrot"] {
            insert_credited_artist(&mut db, name)?;
        }
        for name in ["Bravo", "Charlie", "Echo"] {
            insert_artist(&mut db, name)?;
        }

        assert_eq!(
            browse(&db, ArtistFilter::default(), 0, 2)?,
            (vec!["Alpha".to_string(), "Delta".to_string()], 3)
        );
        assert_eq!(
            browse(&db, ArtistFilter::default(), 2, 2)?,
            (vec!["Foxtrot".to_string()], 3)
        );
        Ok(())
    }

    #[test]
    fn uncredited_artists_stay_reachable_outside_browsing() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let credited = insert_credited_artist(&mut db, "Credited")?;
        let uncredited = insert_artist(&mut db, "Uncredited")?;
        for artist in [credited, uncredited] {
            set_artist_type(&mut db, artist, lyra_db::ArtistType::Person)?;
        }
        let by_type = ArtistFilter {
            artist_type: Some(lyra_db::ArtistType::Person),
            ..ArtistFilter::default()
        };
        assert_eq!(browse(&db, by_type, 0, 10)?.0, ["Credited"]);

        let by_id = ArtistFilter {
            ids: Some(vec![uncredited]),
            ..ArtistFilter::default()
        };
        assert_eq!(browse(&db, by_id, 0, 10)?.0, ["Uncredited"]);
        let by_id_and_type = ArtistFilter {
            ids: Some(vec![credited, uncredited]),
            artist_type: Some(lyra_db::ArtistType::Person),
            ..ArtistFilter::default()
        };
        assert_eq!(
            browse(&db, by_id_and_type, 0, 10)?.0,
            ["Credited", "Uncredited"],
            "a type filter on a lookup by id ignores credits"
        );
        assert!(
            get_details(
                &db,
                &catalog::Viewer::System,
                uncredited,
                ArtistIncludes::default()
            )?
            .is_some()
        );

        let user = lyra_db::test_db::insert_user(&mut db, "admin")?;
        lyra_db::favorites::add(
            &mut db,
            user,
            uncredited,
            lyra_db::favorites::FavoriteKind::Artist,
            1,
        )?;
        let viewer = catalog::Viewer::user(
            &db,
            crate::services::auth::Principal::for_user(
                &db,
                user,
                vec![lyra_db::Permission::Admin],
                HashSet::new(),
            ),
        )?;
        lyra_db::ratings::upsert(
            &mut db,
            user,
            uncredited,
            lyra_db::ratings::RatingValue::new(3).unwrap(),
            1,
        )?;
        let names = |personal| -> anyhow::Result<Vec<String>> {
            let query = catalog::Query::<Artists>::new(ArtistFilter {
                personal,
                ..ArtistFilter::default()
            });
            let ids = catalog::order(&db, &viewer, &query)?;
            Ok(Artists::hydrate(&db, &ids)?
                .into_iter()
                .map(|artist| artist.item.artist_name)
                .collect())
        };
        let favorite = |favorite| catalog::PersonalFilter {
            favorite: Some(favorite),
            ..catalog::PersonalFilter::default()
        };
        let rated = |rated| catalog::PersonalFilter {
            rating: lyra_db::ratings::RatingFilter::new(Some(rated), None, None).unwrap(),
            ..catalog::PersonalFilter::default()
        };
        assert_eq!(
            names(favorite(true))?,
            ["Uncredited"],
            "favorites are not browsing"
        );
        assert_eq!(names(favorite(false))?, ["Credited"]);
        assert_eq!(
            names(rated(true))?,
            ["Uncredited"],
            "ratings are not browsing"
        );
        assert_eq!(names(rated(false))?, ["Credited"]);
        Ok(())
    }

    #[test]
    fn a_voice_actor_without_credits_is_reached_only_through_relations() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let character_id = insert_credited_artist(&mut db, "Character")?;
        let actor_id = insert_artist(&mut db, "Voice Actor")?;
        link_artist_relation(
            &mut db,
            actor_id,
            character_id,
            lyra_db::ArtistRelationType::VoiceActor,
            None,
        )?;

        // Intended: relations do not credit, so browsing leaves the actor out.
        assert_eq!(
            browse(&db, ArtistFilter::default(), 0, 10)?.0,
            ["Character"]
        );
        let relations = get_relations(&db, character_id)?;
        assert_eq!(relations.len(), 1);
        assert_eq!(relations[0].artist.artist_name, "Voice Actor");
        Ok(())
    }

    #[test]
    fn catalog_filters_by_credit_type_and_artist_type() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let release_id = insert_release(&mut db, "Query Release")?;

        let release_artist_id = insert_artist(&mut db, "Release Artist")?;
        set_artist_type(&mut db, release_artist_id, lyra_db::ArtistType::Person)?;
        connect_artist(&mut db, release_id, release_artist_id)?;

        let composer_id = insert_artist(&mut db, "Composer Person")?;
        set_artist_type(&mut db, composer_id, lyra_db::ArtistType::Person)?;
        lyra_db::fixtures::connect_credit(
            &mut db,
            release_id,
            composer_id,
            lyra_db::CreditType::Composer,
            None,
            0,
        )?;

        let group_composer_id = insert_artist(&mut db, "Composer Group")?;
        set_artist_type(&mut db, group_composer_id, lyra_db::ArtistType::Group)?;
        lyra_db::fixtures::connect_credit(
            &mut db,
            release_id,
            group_composer_id,
            lyra_db::CreditType::Composer,
            None,
            0,
        )?;

        let artists = credited_names(
            &db,
            ArtistFilter {
                releases: Some(vec![release_id]),
                artist_type: Some(lyra_db::ArtistType::Person),
                credit_types: CreditTypeFilter {
                    only: None,
                    excluding: vec![lyra_db::CreditType::Artist],
                },
                ..ArtistFilter::default()
            },
        )?;

        let names: Vec<&str> = artists
            .iter()
            .map(|artist| artist.artist_name.as_str())
            .collect();
        assert_eq!(names, vec!["Composer Person"]);
        Ok(())
    }

    #[test]
    fn catalog_track_scope_falls_back_to_release_credits() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let release_id = insert_release(&mut db, "Fallback Release")?;
        let track_id = insert_track(&mut db, "Fallback Track")?;
        lyra_db::fixtures::link_track(&mut db, release_id, track_id)?;

        let composer_id = insert_artist(&mut db, "Fallback Composer")?;
        set_artist_type(&mut db, composer_id, lyra_db::ArtistType::Person)?;
        lyra_db::fixtures::connect_credit(
            &mut db,
            release_id,
            composer_id,
            lyra_db::CreditType::Composer,
            None,
            0,
        )?;

        let artists = credited_names(
            &db,
            ArtistFilter {
                tracks: Some(vec![track_id]),
                artist_type: Some(lyra_db::ArtistType::Person),
                credit_types: CreditTypeFilter {
                    only: Some(vec![lyra_db::CreditType::Composer]),
                    excluding: Vec::new(),
                },
                ..ArtistFilter::default()
            },
        )?;

        let names: Vec<&str> = artists
            .iter()
            .map(|artist| artist.artist_name.as_str())
            .collect();
        assert_eq!(names, vec!["Fallback Composer"]);
        Ok(())
    }

    #[test]
    fn catalog_library_scope_dedupes_artists() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let library_id = insert_library(&mut db, "Music", "/music")?;
        let release_id = insert_release(&mut db, "Library Release")?;
        let track_id = insert_track(&mut db, "Library Track")?;
        connect(&mut db, library_id, release_id)?;
        lyra_db::fixtures::link_track(&mut db, release_id, track_id)?;

        let composer_id = insert_artist(&mut db, "Shared Composer")?;
        set_artist_type(&mut db, composer_id, lyra_db::ArtistType::Person)?;
        lyra_db::fixtures::connect_credit(
            &mut db,
            release_id,
            composer_id,
            lyra_db::CreditType::Composer,
            None,
            0,
        )?;
        lyra_db::fixtures::connect_credit(
            &mut db,
            track_id,
            composer_id,
            lyra_db::CreditType::Composer,
            Some("piano"),
            0,
        )?;

        let artists = credited_names(
            &db,
            ArtistFilter {
                library: Some(library_id),
                artist_type: Some(lyra_db::ArtistType::Person),
                credit_types: CreditTypeFilter {
                    only: Some(vec![lyra_db::CreditType::Composer]),
                    excluding: Vec::new(),
                },
                ..ArtistFilter::default()
            },
        )?;

        let names: Vec<&str> = artists
            .iter()
            .map(|artist| artist.artist_name.as_str())
            .collect();
        assert_eq!(names, vec!["Shared Composer"]);
        Ok(())
    }
}
