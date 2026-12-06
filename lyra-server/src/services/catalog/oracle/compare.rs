// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Random catalogs queried through the index and through the scanning pipeline, which must agree.

use std::sync::Arc;

use super::*;
use crate::services::catalog::{
    index::Snapshot,
    pipeline::Context,
};
use crate::services::{
    auth::Principal,
    catalog::{
        self,
        NameRange,
    },
};
use lyra_db::{
    ArtistType,
    fixtures::{
        connect,
        connect_credit,
        insert_artist,
        insert_listen,
        insert_release,
        insert_track,
    },
    ratings::{
        RatingFilter,
        RatingValue,
    },
    test_db::{
        insert_library,
        insert_user,
        new_test_db,
    },
};

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, bound: usize) -> usize {
        (self.next() % bound as u64) as usize
    }

    fn chance(&mut self, percent: u64) -> bool {
        self.next() % 100 < percent
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }
}

const ARTIST_NAMES: &[&str] = &[
    "Beyoncé",
    "Beyonce Tribute",
    "AC/DC",
    "Guns N' Roses",
    "Sigur Rós",
    "東京事変",
    "!!!",
    "$uicideboy$",
    "Mötley Crüe",
    "The Blue Notes",
    "blue",
    "Ayumi",
    "Édith Piaf",
    "ZZ Top",
    "あいみょん",
    "アイドル",
    "ガールズ",
    "カーペンターズ",
];
const WORDS: &[&str] = &[
    "Blue",
    "Moon",
    "Rose",
    "Train",
    "Tokyo",
    "夜に駆ける",
    "Été",
    "Don’t",
    "Stop",
    "Rock",
    "Roll",
    "Live",
    "(Remix)",
    "AC",
    "DC",
    "Ayu",
    "Ayumi",
    "Zero",
    "Zz",
    "Écho",
    "あお",
    "アイ",
    "バス",
    "ハナ",
    "ハート",
];
const GENRES: &[&str] = &[
    "Rock",
    "Jazz",
    "Acid Jazz",
    "Ambient",
    "J-Pop",
    "Électro",
    "はな",
    "ハナ",
    "バス",
];
const TAGS: &[&str] = &["Vinyl", "vinyl", "Live"];

struct Fixture {
    db: DbAny,
    user: DbId,
    libraries: Vec<(DbId, String)>,
    tracks: Vec<DbId>,
    releases: Vec<DbId>,
    artists: Vec<DbId>,
    genres: Vec<DbId>,
}

fn title(rng: &mut Rng) -> String {
    (0..1 + rng.below(3))
        .map(|_| *rng.pick(WORDS))
        .collect::<Vec<_>>()
        .join(" ")
}

fn fixture(seed: u64) -> anyhow::Result<Fixture> {
    let mut rng = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mut db = new_test_db()?;
    let user = insert_user(&mut db, "oracle")?;
    let mut libraries = Vec::new();
    for index in 0..3 {
        let library = insert_library(
            &mut db,
            &format!("Library {index}"),
            &format!("/oracle/{index}"),
        )?;
        let public = lyra_db::libraries::get_by_id(&db, library)?
            .expect("library exists")
            .id;
        libraries.push((library, public));
    }

    let mut artists = Vec::new();
    for name in ARTIST_NAMES {
        let artist_db_id = insert_artist(&mut db, name)?;
        let mut artist = lyra_db::artists::get_by_id(&db, artist_db_id)?.expect("artist exists");
        if rng.chance(30) {
            artist.sort_name = Some(format!("{} sort", rng.pick(WORDS)));
        }
        if rng.chance(50) {
            artist.artist_type = Some(*rng.pick(&[ArtistType::Person, ArtistType::Group]));
        }
        if rng.chance(20) {
            artist.scan_aliases = vec![rng.pick(WORDS).to_lowercase()];
        }
        lyra_db::artists::update(&mut db, &artist)?;
        artists.push(artist_db_id);
    }

    let credit = |db: &mut DbAny, rng: &mut Rng, owner: DbId, artists: &[DbId]| {
        for order in 0..rng.below(3) {
            let artist = *rng.pick(artists);
            let credit_type = *rng.pick(&[
                CreditType::Artist,
                CreditType::Artist,
                CreditType::Composer,
                CreditType::Producer,
            ]);
            connect_credit(db, owner, artist, credit_type, None, order as u64 % 2)?;
        }
        anyhow::Ok(())
    };

    let mut releases = Vec::new();
    let mut release_titles: Vec<String> = Vec::new();
    for index in 0..14 {
        // The last few share the titles of the first, one in another case.
        let generated = title(&mut rng);
        let release_title = match index {
            11 | 12 => release_titles[index - 11].clone(),
            13 => release_titles[0].to_uppercase(),
            _ => generated,
        };
        let release_db_id = insert_release(&mut db, &release_title)?;
        release_titles.push(release_title);
        let mut release =
            lyra_db::releases::get_by_id(&db, release_db_id)?.expect("release exists");
        if rng.chance(25) {
            release.sort_title = Some(title(&mut rng));
        }
        release.release_date = match rng.below(4) {
            0 => None,
            1 => Some(format!("{}", 1990 + rng.below(4))),
            2 => Some(format!("{}-0{}", 1990 + rng.below(4), 1 + rng.below(9))),
            _ => Some(format!(
                "{}-0{}-1{}",
                1990 + rng.below(4),
                1 + rng.below(9),
                rng.below(9)
            )),
        };
        release.file_created_at_ms = rng.chance(80).then(|| rng.below(5) as u64);
        lyra_db::releases::update(&mut db, &release)?;
        for (library, _) in &libraries {
            if rng.chance(40) {
                connect(&mut db, *library, release_db_id)?;
            }
        }
        // Every genre is on some release: each of the first takes one in turn, beside those
        // picked at random.
        let genres = (0..rng.below(3))
            .map(|_| rng.pick(GENRES).to_string())
            .chain(GENRES.get(index).map(ToString::to_string))
            .collect::<HashSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        lyra_db::genres::sync_release_genres(&mut db, release_db_id, &genres)?;
        credit(&mut db, &mut rng, release_db_id, &artists)?;
        releases.push(release_db_id);
    }

    let mut tracks = Vec::new();
    for _ in 0..60 {
        let track_db_id = insert_track(&mut db, &title(&mut rng))?;
        let mut track = lyra_db::tracks::get_by_id(&db, track_db_id)?.expect("track exists");
        if rng.chance(20) {
            track.sort_title = Some(title(&mut rng));
        }
        track.year = rng.chance(70).then(|| 1990 + rng.below(4) as u32);
        track.duration_ms = rng.chance(90).then(|| 1000 * rng.below(5) as u64);
        track.disc = rng.chance(60).then(|| 1 + rng.below(2) as u32);
        track.track = rng.chance(80).then(|| 1 + rng.below(6) as u32);
        track.file_created_at_ms = rng.chance(80).then(|| rng.below(5) as u64);
        lyra_db::tracks::update(&mut db, &track)?;
        for _ in 0..rng.below(3) {
            let release = *rng.pick(&releases);
            if !lyra_db::graph::edge_exists(&db, release, track_db_id)? {
                lyra_db::releases::link_track(&mut db, release, track_db_id)?;
            }
        }
        credit(&mut db, &mut rng, track_db_id, &artists)?;
        tracks.push(track_db_id);
    }

    // Some tracks play from files, any of which may be missing; a track with none plays.
    for track in &tracks {
        if !rng.chance(40) {
            continue;
        }
        for source in 0..1 + rng.below(2) {
            let name = format!("{}-{source}.flac", track.0);
            let entry = lyra_db::fixtures::insert_file_entry(&mut db, libraries[0].0, &name)?;
            if rng.chance(60) {
                lyra_db::entries::set_missing(&mut db, &[entry], 1)?;
            }
            db.transaction_mut(|t| {
                lyra_db::track_sources::upsert(
                    t,
                    *track,
                    entry,
                    lyra_db::track_sources::TrackSourceUpsert {
                        source_kind: "embedded_tags".into(),
                        source_key: format!("oracle:{name}"),
                        is_primary: source == 0,
                        start_ms: None,
                        end_ms: None,
                        format: Default::default(),
                        gain: Default::default(),
                    },
                    None,
                )
            })?;
        }
    }

    for release in &releases {
        let on = lyra_db::graph::neighbor_ids(&db, *release, "Track")?;
        if on.len() >= 2 && rng.chance(60) {
            // A track sits in one chain at most, so some of these are refused.
            let _ = lyra_db::chains::replace_for_release(&mut db, *release, &[on[..2].to_vec()])?;
        }
    }
    for track in &tracks {
        if rng.chance(30) {
            insert_listen(&mut db, user, *track, rng.below(1000) as u64)?;
        }
        if rng.chance(15) {
            lyra_db::favorites::add(
                &mut db,
                user,
                *track,
                FavoriteKind::Track,
                rng.below(9) as i64,
            )?;
        }
    }
    for (targets, kind) in [
        (&releases, FavoriteKind::Release),
        (&artists, FavoriteKind::Artist),
    ] {
        for target in targets {
            if rng.chance(25) {
                lyra_db::favorites::add(&mut db, user, *target, kind, rng.below(9) as i64)?;
            }
        }
    }
    for target in tracks.iter().chain(&releases).chain(&artists) {
        if rng.chance(25) {
            let value = RatingValue::new(1 + rng.below(5) as u8).expect("a rating");
            lyra_db::ratings::upsert(&mut db, user, *target, value, rng.below(9) as i64)?;
        }
        if rng.chance(30) {
            let name = *rng.pick(TAGS);
            lyra_db::tags::create(&mut db, user, *target, name, "blue", rng.below(9) as i64)?;
        }
    }
    let genres = GENRES
        .iter()
        .filter_map(|name| lyra_db::genres::find_by_name(&db, name).transpose())
        .collect::<anyhow::Result<Vec<_>>>()?;
    for genre in &genres {
        db.exec_mut(
            agdb::QueryBuilder::insert()
                .values_uniform([("created_at_ms", rng.below(5) as u64).into()])
                .ids(*genre)
                .query(),
        )?;
    }
    // A few partly playable releases whose every playable track was listened to, which
    // `listened` with `available` tells apart from those listened to in full.
    let mut partly_listened = 0;
    for release in &releases {
        let on = lyra_db::graph::neighbor_ids(&db, *release, "Track")?;
        let mut playable = Vec::new();
        for track in &on {
            if lyra_db::track_sources::track_available(&db, *track)? {
                playable.push(*track);
            }
        }
        if partly_listened < 3 && !playable.is_empty() && playable.len() < on.len() {
            for track in playable {
                insert_listen(&mut db, user, track, 1000)?;
            }
            partly_listened += 1;
        }
    }
    Ok(Fixture {
        db,
        user,
        libraries,
        tracks,
        releases,
        artists,
        genres,
    })
}

impl Fixture {
    fn viewers(&self) -> Vec<(String, Viewer)> {
        let mut viewers = vec![("system".to_string(), Viewer::System)];
        let user = |permissions, libraries: &[usize]| {
            Viewer::user(
                &self.db,
                Principal::for_user(
                    &self.db,
                    self.user,
                    permissions,
                    libraries
                        .iter()
                        .map(|index| self.libraries[*index].1.clone())
                        .collect(),
                ),
            )
            .expect("a user")
        };
        viewers.push((
            "admin".to_string(),
            user(vec![lyra_db::Permission::Admin], &[]),
        ));
        for libraries in [&[][..], &[0], &[1, 2]] {
            viewers.push((
                format!("libraries {libraries:?}"),
                user(Vec::new(), libraries),
            ));
        }
        viewers
    }
}

const SEARCHES: &[&str] = &[
    "blue",
    "BEYONCÉ",
    "beyonce",
    "ac dc",
    "acdc",
    "guns n roses",
    "!!!",
    "駆け",
    "ro",
    "ete",
    "dont stop",
    "blue moon",
    "'",
    "ayu",
];

/// Names each query is also checked with, without a search and with one.
const NAMES: &[&str] = &["BLUE", "blue moon", "ac dc", "beyonce", "!!!", "'"];

/// Which queries [`check`] runs for each filter.
#[derive(Clone, Copy)]
enum Queries {
    /// Each sort alone.
    Sorts,
    /// Each sort, a search under each sort, and each of [`SEARCHES`] and [`NAMES`] unsorted. Only
    /// queries with neither a name nor a search are paged.
    Targeted,
    /// [`Queries::Targeted`] with every name under every sort, and every query paged.
    Exhaustive,
}

fn check<C: Old>(
    fixture: &Fixture,
    kind: &str,
    filters: Vec<C::Filter>,
    sorts: &[SortSpec<C::Key>],
    count_keys: &[C::Key],
    queries: Queries,
    min_matched: usize,
) -> anyhow::Result<()>
where
    C::Filter: Clone + std::fmt::Debug,
{
    let db = &fixture.db;
    // The catalog does not change while it is queried, so one snapshot serves every query.
    let index = Arc::new(Snapshot::build(db)?);
    let (searches, names): (&[&str], &[&str]) = match queries {
        Queries::Sorts => (&[], &[]),
        Queries::Targeted | Queries::Exhaustive => (SEARCHES, NAMES),
    };
    let exhaustive = matches!(queries, Queries::Exhaustive);
    let mut matched = 0;
    for (who, viewer) in fixture.viewers() {
        for filter in &filters {
            let cx = Context::with_available(Arc::clone(&index), db, &viewer, C::available(filter));
            let mut reads = Reads::default();
            let unsorted = [
                Vec::new(),
                vec![(C::Key::NAME_ORDER, Direction::Descending)],
            ];
            let searched_sorts = if searches.is_empty() { &[] } else { sorts };
            let named_sorts = if exhaustive { sorts } else { &unsorted[..] };
            let queries = sorts
                .iter()
                .map(|sort| (None, None, sort, 7))
                .chain(
                    searched_sorts
                        .iter()
                        .map(|sort| (None, Some("blue"), sort, 7)),
                )
                .chain(searches.iter().flat_map(|search| {
                    unsorted
                        .iter()
                        .map(move |sort| (None, Some(*search), sort, 0))
                }))
                .chain(names.iter().flat_map(|name| {
                    named_sorts
                        .iter()
                        .map(move |sort| (Some(*name), None, sort, 7))
                        .chain(
                            unsorted
                                .iter()
                                .map(move |sort| (Some(*name), Some("blue"), sort, 0)),
                        )
                }));
            let mut ranged = 0;
            for (name, search, sort, seed) in queries {
                let mut query = Query::<C>::new(filter.clone());
                query.matching.name = name.map(str::to_string);
                query.matching.search = search.map(str::to_string);
                query.sort = sort.clone();
                query.seed = seed;
                // Descending sorts take turns bounding names by a Latin prefix, a range between
                // accented and kana bounds, and a kana prefix.
                if search.is_none()
                    && let [(_, Direction::Descending)] = sort.as_slice()
                {
                    let bound = |bound: &str| Some(bound.to_string());
                    ranged += 1;
                    query.matching.names = match ranged % 3 {
                        0 => NameRange::new(bound("b"), None, None),
                        1 => NameRange::new(None, bound("É"), bound("ぱ")),
                        _ => NameRange::new(bound("ハ"), None, None),
                    };
                }
                let expected = order(db, &viewer, &query, kind, &mut reads);
                let found = catalog::pipeline::leading_in(&cx, &query, None);
                match (&expected, &found) {
                    (Ok(expected), Ok(found)) => {
                        assert_eq!(
                            found, expected,
                            "{kind} for {who}, {filter:?}, name {name:?}, search {search:?}, sort {sort:?}"
                        );
                        matched += usize::from(!found.is_empty());
                    }
                    (Err(_), Err(_)) => {}
                    _ => panic!(
                        "{kind} for {who}, {filter:?}, name {name:?}, search {search:?}, sort {sort:?}: {:?} \
                         against {:?}",
                        found.as_ref().err(),
                        expected.as_ref().err()
                    ),
                }
                if let Ok(order) = &found
                    && (exhaustive || (name.is_none() && search.is_none()))
                {
                    for (offset, limit) in [(0, 3), (2, 5), (4, 0)] {
                        let page = catalog::pipeline::page_in(&cx, &query, offset, Some(limit))?;
                        assert_eq!(page.total, order.len() as u64);
                        let ids = order
                            .iter()
                            .skip(offset as usize)
                            .take(limit as usize)
                            .copied()
                            .collect::<Vec<_>>();
                        assert_eq!(page.items.len(), ids.len());
                    }
                }
            }
            let ids = C::old_candidates(db, &viewer, filter)
                .ok()
                .unwrap_or_default();
            if let (Ok(rows), Ok(numbers)) = (
                C::old_rows(db, &viewer, filter, ids.clone(), count_keys),
                catalog::pipeline::numbers_in::<C>(&cx, filter, ids, count_keys),
            ) {
                for row in rows {
                    let expected = row
                        .values
                        .iter()
                        .map(|value| match value {
                            Some(SortValue::Number(number)) => Some(*number),
                            _ => None,
                        })
                        .collect::<Vec<_>>();
                    assert_eq!(
                        numbers.get(&row.id),
                        Some(&expected),
                        "{kind} counts for {who}, {filter:?}"
                    );
                }
            }
        }
    }
    assert!(
        matched >= min_matched,
        "{kind} queries found too little: {matched}"
    );
    Ok(())
}

/// Every entity tagged with any of `names`.
fn tagged(names: &[&str]) -> PersonalFilter {
    PersonalFilter {
        tags: names.iter().map(ToString::to_string).collect(),
        ..PersonalFilter::default()
    }
}

fn rating(min: u8, max: u8) -> RatingFilter {
    RatingFilter::new(None, RatingValue::new(min), RatingValue::new(max)).expect("a range")
}

/// Every rated, or every unrated, entity.
fn rated(rated: bool) -> RatingFilter {
    RatingFilter::new(Some(rated), None, None).expect("a filter")
}

fn sorts<K: SortKey>(keys: &[K]) -> Vec<SortSpec<K>> {
    let mut sorts = vec![Vec::new()];
    for key in keys {
        for direction in [Direction::Ascending, Direction::Descending] {
            sorts.push(vec![(*key, direction)]);
        }
    }
    sorts
}

const SEEDS: std::ops::Range<u64> = 1..3;

/// Credits of the types in `only`, when given, and none in `excluding`.
fn credit_types(only: Option<&[CreditType]>, excluding: &[CreditType]) -> CreditTypeFilter {
    CreditTypeFilter {
        only: only.map(<[CreditType]>::to_vec),
        excluding: excluding.to_vec(),
    }
}

#[test]
fn tracks_match_the_scanning_pipeline() -> anyhow::Result<()> {
    compare_tracks(1..2, Queries::Targeted)
}

fn compare_tracks(seeds: impl Iterator<Item = u64>, queries: Queries) -> anyhow::Result<()> {
    for seed in seeds {
        let fixture = fixture(seed)?;
        let credit = |role, excluding| ArtistCredit {
            role,
            excluding,
            ..ArtistCredit::any(fixture.artists[..4].to_vec())
        };
        let filters = vec![
            TrackFilter::default(),
            TrackFilter {
                library: Some(fixture.libraries[0].0),
                ..Default::default()
            },
            TrackFilter {
                available: Some(true),
                ..Default::default()
            },
            TrackFilter {
                available: Some(false),
                ..Default::default()
            },
            TrackFilter {
                ids: Some(fixture.tracks[..30].to_vec()),
                available: Some(true),
                ..Default::default()
            },
            TrackFilter {
                ids: Some(fixture.tracks[..30].to_vec()),
                available: Some(false),
                ..Default::default()
            },
            TrackFilter {
                releases: Some(vec![fixture.releases[0]]),
                ..Default::default()
            },
            TrackFilter {
                ids: Some(fixture.tracks[..20].to_vec()),
                releases: Some(fixture.releases[..6].to_vec()),
                exclude_ids: fixture.tracks[..3].to_vec(),
                ..Default::default()
            },
            TrackFilter {
                ids: Some(fixture.tracks[10..40].to_vec()),
                genres: fixture.genres[..2].to_vec(),
                ..Default::default()
            },
            TrackFilter {
                artists: Some(credit(CreditRole::Any, None)),
                years: vec![1990, 1992],
                ..Default::default()
            },
            TrackFilter {
                library: Some(fixture.libraries[0].0),
                year_range: YearRange::new(Some(1991), None)?,
                ..Default::default()
            },
            TrackFilter {
                year_range: YearRange::new(None, Some(1991))?,
                ..Default::default()
            },
            TrackFilter {
                years: vec![1990, 1992],
                year_range: YearRange::new(Some(1991), Some(1992))?,
                ..Default::default()
            },
            TrackFilter {
                artists: Some(credit(CreditRole::Release, Some(CreditRole::Track))),
                exclude_artists: fixture.artists[5..7].to_vec(),
                ..Default::default()
            },
            TrackFilter {
                personal: PersonalFilter {
                    favorite: Some(false),
                    listened: Some(true),
                    ..PersonalFilter::default()
                },
                ..Default::default()
            },
            TrackFilter {
                personal: PersonalFilter {
                    favorite: Some(true),
                    rating: rating(2, 4),
                    ..PersonalFilter::default()
                },
                ..Default::default()
            },
            TrackFilter {
                personal: PersonalFilter {
                    rating: rated(false),
                    ..PersonalFilter::default()
                },
                ..Default::default()
            },
            TrackFilter {
                library: Some(fixture.libraries[1].0),
                personal: tagged(&["Vinyl", "Live"]),
                ..Default::default()
            },
        ];
        use TrackKey::*;
        let mut sort_specs = sorts(&[
            Name,
            SortName,
            DateCreated,
            Year,
            Duration,
            Disc,
            Track,
            ReleaseTitle,
            ArtistName,
            ReleaseArtistName,
            ListenCount,
            LastPlayedAt,
            Rating,
            RatedAt,
            FavoritedAt,
            Random,
            Id,
        ]);
        sort_specs.push(vec![
            (Disc, Direction::Ascending),
            (Track, Direction::Descending),
            (SortName, Direction::Ascending),
        ]);
        sort_specs.push(vec![
            (Year, Direction::Descending),
            (Random, Direction::Ascending),
        ]);
        for direction in [Direction::Ascending, Direction::Descending] {
            sort_specs.push(vec![
                (ReleaseTitle, direction),
                (Disc, Direction::Ascending),
                (Track, Direction::Ascending),
            ]);
        }
        check::<Tracks>(
            &fixture,
            "Track",
            filters,
            &sort_specs,
            &[
                Duration,
                Year,
                ListenCount,
                LastPlayedAt,
                Rating,
                RatedAt,
                FavoritedAt,
            ],
            queries,
            101,
        )?;
        // Credit filters change which items match, not how they order or match a name, so their
        // sorts alone cover them.
        check::<Tracks>(
            &fixture,
            "Track",
            vec![
                TrackFilter {
                    artists: Some(ArtistCredit {
                        credit_types: credit_types(
                            Some(&[CreditType::Composer, CreditType::Producer]),
                            &[],
                        ),
                        ..credit(CreditRole::Any, None)
                    }),
                    ..Default::default()
                },
                TrackFilter {
                    releases: Some(fixture.releases[..6].to_vec()),
                    artists: Some(ArtistCredit {
                        credit_types: credit_types(None, &[CreditType::Artist]),
                        ..credit(CreditRole::Release, None)
                    }),
                    ..Default::default()
                },
                TrackFilter {
                    artists: Some(ArtistCredit {
                        credit_types: credit_types(Some(&[CreditType::Producer]), &[]),
                        ..credit(CreditRole::Track, Some(CreditRole::Release))
                    }),
                    exclude_artists: fixture.artists[5..7].to_vec(),
                    ..Default::default()
                },
                TrackFilter {
                    artists: Some(ArtistCredit {
                        credit_types: credit_types(Some(&[]), &[]),
                        ..credit(CreditRole::Any, None)
                    }),
                    ..Default::default()
                },
            ],
            &sorts(&[Name, ArtistName, Id]),
            &[
                Duration,
                Year,
                ListenCount,
                LastPlayedAt,
                Rating,
                RatedAt,
                FavoritedAt,
            ],
            Queries::Sorts,
            20,
        )?;
    }
    Ok(())
}

#[test]
fn releases_match_the_scanning_pipeline() -> anyhow::Result<()> {
    compare_releases(1..2, Queries::Targeted)
}

fn compare_releases(seeds: impl Iterator<Item = u64>, queries: Queries) -> anyhow::Result<()> {
    for seed in seeds {
        let fixture = fixture(seed)?;
        let filters = vec![
            ReleaseFilter::default(),
            ReleaseFilter {
                library: Some(fixture.libraries[1].0),
                genres: fixture.genres[..1].to_vec(),
                ..Default::default()
            },
            ReleaseFilter {
                ids: Some(fixture.releases[..8].to_vec()),
                exclude_ids: fixture.releases[..2].to_vec(),
                ..Default::default()
            },
            ReleaseFilter {
                artists: Some(ArtistCredit {
                    role: CreditRole::Track,
                    ..ArtistCredit::any(fixture.artists[..5].to_vec())
                }),
                years: vec![1991],
                ..Default::default()
            },
            ReleaseFilter {
                exclude_artists: fixture.artists[..3].to_vec(),
                personal: PersonalFilter {
                    listened: Some(false),
                    ..PersonalFilter::default()
                },
                ..Default::default()
            },
            ReleaseFilter {
                personal: PersonalFilter {
                    favorite: Some(true),
                    listened: Some(true),
                    rating: rating(1, 3),
                    ..PersonalFilter::default()
                },
                ..Default::default()
            },
            ReleaseFilter {
                personal: PersonalFilter {
                    rating: rated(true),
                    ..PersonalFilter::default()
                },
                ..Default::default()
            },
            ReleaseFilter {
                personal: tagged(&["vinyl"]),
                ..Default::default()
            },
        ];
        use ReleaseKey::*;
        check::<Releases>(
            &fixture,
            "Release",
            filters,
            &sorts(&[
                Name,
                SortName,
                DateCreated,
                ReleaseDate,
                Year,
                TotalDuration,
                TrackCount,
                ArtistName,
                ListenCount,
                LastPlayedAt,
                Rating,
                RatedAt,
                FavoritedAt,
                Random,
                Id,
            ]),
            &[
                TrackCount,
                TotalDuration,
                ListenCount,
                LastPlayedAt,
                Rating,
                RatedAt,
                FavoritedAt,
            ],
            queries,
            101,
        )?;
        // Credit filters change which items match, not how they order or match a name, so their
        // sorts alone cover them.
        check::<Releases>(
            &fixture,
            "Release",
            vec![
                ReleaseFilter {
                    artists: Some(ArtistCredit {
                        credit_types: credit_types(Some(&[CreditType::Artist]), &[]),
                        ..ArtistCredit::any(fixture.artists[..5].to_vec())
                    }),
                    ..Default::default()
                },
                ReleaseFilter {
                    library: Some(fixture.libraries[0].0),
                    artists: Some(ArtistCredit {
                        role: CreditRole::Track,
                        excluding: Some(CreditRole::Release),
                        credit_types: credit_types(None, &[CreditType::Composer]),
                        ..ArtistCredit::any(fixture.artists[..5].to_vec())
                    }),
                    ..Default::default()
                },
                ReleaseFilter {
                    artists: Some(ArtistCredit {
                        role: CreditRole::Release,
                        credit_types: credit_types(
                            Some(&[CreditType::Producer, CreditType::Composer]),
                            &[CreditType::Composer],
                        ),
                        ..ArtistCredit::any(fixture.artists[..5].to_vec())
                    }),
                    exclude_artists: fixture.artists[6..8].to_vec(),
                    ..Default::default()
                },
                ReleaseFilter {
                    artists: Some(ArtistCredit {
                        role: CreditRole::Track,
                        credit_types: credit_types(Some(&[]), &[]),
                        ..ArtistCredit::any(fixture.artists[..5].to_vec())
                    }),
                    ..Default::default()
                },
            ],
            &sorts(&[Name, ArtistName, Id]),
            &[
                TrackCount,
                TotalDuration,
                ListenCount,
                LastPlayedAt,
                Rating,
                RatedAt,
                FavoritedAt,
            ],
            Queries::Sorts,
            20,
        )?;
        // Availability narrows the tracks a release counts and which of their credits count, so
        // these sort by the totals it changes.
        check::<Releases>(
            &fixture,
            "Release",
            vec![
                ReleaseFilter {
                    available: Some(true),
                    artists: Some(ArtistCredit {
                        role: CreditRole::Track,
                        ..ArtistCredit::any(fixture.artists[..6].to_vec())
                    }),
                    ..Default::default()
                },
                ReleaseFilter {
                    available: Some(true),
                    artists: Some(ArtistCredit {
                        role: CreditRole::Release,
                        excluding: Some(CreditRole::Track),
                        ..ArtistCredit::any(fixture.artists[..6].to_vec())
                    }),
                    ..Default::default()
                },
                ReleaseFilter {
                    available: Some(false),
                    artists: Some(ArtistCredit {
                        role: CreditRole::Track,
                        excluding: Some(CreditRole::Release),
                        credit_types: credit_types(
                            Some(&[CreditType::Artist, CreditType::Producer]),
                            &[],
                        ),
                        ..ArtistCredit::any(fixture.artists[..6].to_vec())
                    }),
                    ..Default::default()
                },
                ReleaseFilter {
                    available: Some(false),
                    exclude_artists: fixture.artists[..4].to_vec(),
                    ..Default::default()
                },
                ReleaseFilter {
                    available: Some(true),
                    personal: PersonalFilter {
                        listened: Some(true),
                        ..PersonalFilter::default()
                    },
                    ..Default::default()
                },
                ReleaseFilter {
                    available: Some(true),
                    personal: PersonalFilter {
                        listened: Some(false),
                        ..PersonalFilter::default()
                    },
                    ..Default::default()
                },
                ReleaseFilter {
                    available: Some(false),
                    personal: PersonalFilter {
                        listened: Some(true),
                        ..PersonalFilter::default()
                    },
                    ..Default::default()
                },
            ],
            &sorts(&[Name, TrackCount, TotalDuration, ListenCount, Id]),
            &[
                TrackCount,
                TotalDuration,
                ListenCount,
                LastPlayedAt,
                Rating,
                RatedAt,
                FavoritedAt,
            ],
            Queries::Sorts,
            20,
        )?;
    }
    Ok(())
}

#[test]
fn artists_match_the_scanning_pipeline() -> anyhow::Result<()> {
    compare_artists(1..2, Queries::Targeted)
}

fn compare_artists(seeds: impl Iterator<Item = u64>, queries: Queries) -> anyhow::Result<()> {
    for seed in seeds {
        let fixture = fixture(seed)?;
        let filters = vec![
            ArtistFilter::default(),
            ArtistFilter {
                ids: Some(fixture.artists[..8].to_vec()),
                exclude_ids: fixture.artists[..1].to_vec(),
                ..Default::default()
            },
            ArtistFilter {
                library: Some(fixture.libraries[2].0),
                credit_role: Some(CreditRole::Release),
                ..Default::default()
            },
            ArtistFilter {
                releases: Some(fixture.releases[..5].to_vec()),
                exclude_credit_role: Some(CreditRole::Track),
                ..Default::default()
            },
            ArtistFilter {
                tracks: Some(fixture.tracks[..30].to_vec()),
                credit_types: credit_types(Some(&[CreditType::Artist, CreditType::Composer]), &[]),
                ..Default::default()
            },
            ArtistFilter {
                genres: fixture.genres[..2].to_vec(),
                credit_types: credit_types(None, &[CreditType::Producer]),
                artist_type: Some(ArtistType::Group),
                ..Default::default()
            },
            ArtistFilter {
                ids: Some(fixture.artists.clone()),
                artist_type: Some(ArtistType::Person),
                ..Default::default()
            },
            ArtistFilter {
                personal: PersonalFilter {
                    favorite: Some(true),
                    ..PersonalFilter::default()
                },
                ..Default::default()
            },
            ArtistFilter {
                personal: PersonalFilter {
                    favorite: Some(false),
                    listened: Some(true),
                    rating: rating(3, 5),
                    ..PersonalFilter::default()
                },
                ..Default::default()
            },
            ArtistFilter {
                personal: PersonalFilter {
                    favorite: Some(false),
                    rating: rated(false),
                    ..PersonalFilter::default()
                },
                ..Default::default()
            },
            ArtistFilter {
                library: Some(fixture.libraries[0].0),
                personal: tagged(&["Vinyl", "Live"]),
                ..Default::default()
            },
        ];
        use ArtistKey::*;
        check::<Artists>(
            &fixture,
            "Artist",
            filters,
            &sorts(&[
                Name,
                SortName,
                DateCreated,
                ReleaseCount,
                TrackCount,
                TotalDuration,
                ListenCount,
                LastPlayedAt,
                Rating,
                RatedAt,
                FavoritedAt,
                Random,
                Id,
            ]),
            &[
                ReleaseCount,
                TrackCount,
                TotalDuration,
                ListenCount,
                LastPlayedAt,
                Rating,
                RatedAt,
                FavoritedAt,
            ],
            queries,
            101,
        )?;
    }
    Ok(())
}

#[test]
fn genres_match_the_scanning_pipeline() -> anyhow::Result<()> {
    compare_genres(1..2, Queries::Targeted)
}

fn compare_genres(seeds: impl Iterator<Item = u64>, queries: Queries) -> anyhow::Result<()> {
    for seed in seeds {
        let fixture = fixture(seed)?;
        let filters = vec![
            GenreFilter::default(),
            GenreFilter {
                library: Some(fixture.libraries[0].0),
                ..Default::default()
            },
            GenreFilter {
                library: Some(fixture.libraries[1].0),
                ..Default::default()
            },
            GenreFilter {
                ids: Some(fixture.genres[..3].to_vec()),
                releases: Some(Match::new(ReleaseFilter {
                    ids: Some(fixture.releases[..7].to_vec()),
                    ..Default::default()
                })),
                exclude_ids: fixture.genres[..1].to_vec(),
                ..Default::default()
            },
            GenreFilter {
                tracks: Some(Match::new(TrackFilter {
                    personal: PersonalFilter {
                        favorite: Some(true),
                        ..PersonalFilter::default()
                    },
                    ..Default::default()
                })),
                ..Default::default()
            },
            GenreFilter {
                library: Some(fixture.libraries[0].0),
                tracks: Some(Match {
                    search: Some("blue".to_string()),
                    ..Match::default()
                }),
                ..Default::default()
            },
            GenreFilter {
                releases: Some(Match::new(ReleaseFilter {
                    artists: Some(ArtistCredit::any(fixture.artists[..6].to_vec())),
                    ..Default::default()
                })),
                tracks: Some(Match::new(TrackFilter {
                    years: vec![1990, 1992],
                    personal: tagged(&["Vinyl"]),
                    ..Default::default()
                })),
                ..Default::default()
            },
            GenreFilter {
                releases: Some(Match {
                    name: Some("blue".to_string()),
                    ..Match::default()
                }),
                ..Default::default()
            },
            GenreFilter {
                tracks: Some(Match::new(TrackFilter {
                    releases: Some(fixture.releases[..4].to_vec()),
                    ..Default::default()
                })),
                ..Default::default()
            },
            GenreFilter {
                tracks: Some(Match::new(TrackFilter {
                    library: Some(fixture.libraries[1].0),
                    genres: fixture.genres[..2].to_vec(),
                    ..Default::default()
                })),
                ..Default::default()
            },
            GenreFilter {
                available: Some(false),
                ..Default::default()
            },
            GenreFilter {
                available: Some(true),
                library: Some(fixture.libraries[0].0),
                ..Default::default()
            },
            GenreFilter {
                available: Some(false),
                tracks: Some(Match::new(TrackFilter {
                    releases: Some(fixture.releases[..6].to_vec()),
                    ..Default::default()
                })),
                ..Default::default()
            },
            GenreFilter {
                available: Some(true),
                releases: Some(Match::new(ReleaseFilter {
                    available: Some(true),
                    genres: fixture.genres[..2].to_vec(),
                    ..Default::default()
                })),
                tracks: Some(Match::new(TrackFilter {
                    personal: tagged(&["Vinyl", "Live"]),
                    ..Default::default()
                })),
                ..Default::default()
            },
            GenreFilter {
                available: Some(false),
                releases: Some(Match {
                    search: Some("blue".to_string()),
                    ..Match::default()
                }),
                ..Default::default()
            },
        ];
        use GenreKey::*;
        check::<Genres>(
            &fixture,
            "Genre",
            filters,
            &sorts(&[
                Name,
                DateCreated,
                ReleaseCount,
                TrackCount,
                TotalDuration,
                ListenCount,
                LastPlayedAt,
                Random,
                Id,
            ]),
            &[
                ReleaseCount,
                TrackCount,
                TotalDuration,
                ListenCount,
                LastPlayedAt,
            ],
            queries,
            101,
        )?;
    }
    Ok(())
}

/// Every kind over more generated catalogs than the tests above, with every name under every sort
/// and every query paged. Run it with
/// `cargo test --release -p lyra-server --lib -- catalog::oracle --ignored`, and set
/// `CATALOG_ORACLE_SEEDS` to the number of catalogs to sweep.
#[test]
#[ignore = "an exhaustive sweep for release builds"]
fn every_query_matches_the_scanning_pipeline() -> anyhow::Result<()> {
    let seeds = std::env::var("CATALOG_ORACLE_SEEDS").map_or(Ok(4), |seeds| seeds.parse())?;
    compare_tracks(1..=seeds, Queries::Exhaustive)?;
    compare_releases(1..=seeds, Queries::Exhaustive)?;
    compare_artists(1..=seeds, Queries::Exhaustive)?;
    compare_genres(1..=seeds, Queries::Exhaustive)
}

/// The items `matching` keeps for `viewer`, by the scanning pipeline.
fn kept<C: Old>(
    fixture: &Fixture,
    viewer: &Viewer,
    matching: &Match<C>,
    kind: &str,
) -> Result<HashSet<DbId>, CatalogError> {
    matched(&fixture.db, viewer, matching, kind)
}

/// Each value a facet reads keeps, as a filter, some of the items it was read from, and together
/// they keep every item holding a value.
fn inverts<C: Old>(
    fixture: &Fixture,
    viewer: &Viewer,
    matching: &Match<C>,
    kind: &str,
    values: &[String],
    holding: impl Fn(&DbId) -> bool,
    narrowed: impl Fn(&Match<C>, &str) -> Match<C>,
) -> anyhow::Result<()> {
    let all = kept(fixture, viewer, matching, kind)?;
    let mut covered = HashSet::new();
    for value in values {
        let found = kept(fixture, viewer, &narrowed(matching, value), kind)?;
        assert!(!found.is_empty(), "{kind} value {value} keeps nothing");
        assert!(found.is_subset(&all), "{kind} value {value} keeps more");
        covered.extend(found);
    }
    let holding = all.into_iter().filter(holding).collect::<HashSet<_>>();
    assert_eq!(covered, holding, "{kind} values cover what holds one");
    Ok(())
}

#[test]
fn facets_invert_their_filters() -> anyhow::Result<()> {
    use crate::services::catalog::facets;
    for seed in SEEDS {
        let fixture = fixture(seed)?;
        let db = &fixture.db;
        let years_of = |kind: &str| -> anyhow::Result<HashMap<DbId, u64>> {
            let ids = match kind {
                "Track" => fixture.tracks.clone(),
                _ => fixture.releases.clone(),
            };
            let field = if kind == "Track" {
                "year"
            } else {
                "release_date"
            };
            Ok(lyra_db::graph::select_fields(db, &ids, &[field])?
                .into_iter()
                .filter_map(|(id, fields)| {
                    let year = match kind {
                        "Track" => fields.number("year")?,
                        _ => u64::from(lyra_db::releases::release_year(Some(
                            fields.text("release_date")?,
                        ))?),
                    };
                    Some((id, year))
                })
                .collect())
        };
        let (track_years, release_years) = (years_of("Track")?, years_of("Release")?);
        let mut tagged_ids = HashSet::new();
        for name in TAGS {
            tagged_ids.extend(lyra_db::tags::get_targets_by_tag(db, fixture.user, name)?);
        }
        let track_matches: [Match<Tracks>; 6] = [
            Match::default(),
            Match::new(TrackFilter {
                library: Some(fixture.libraries[0].0),
                ..Default::default()
            }),
            Match {
                search: Some("blue".to_string()),
                ..Match::default()
            },
            // Tracks on several releases reach genres only through the releases kept.
            Match::new(TrackFilter {
                releases: Some(fixture.releases[..4].to_vec()),
                ..Default::default()
            }),
            Match::new(TrackFilter {
                available: Some(false),
                library: Some(fixture.libraries[1].0),
                ..Default::default()
            }),
            Match::new(TrackFilter {
                available: Some(true),
                ..Default::default()
            }),
        ];
        let release_matches = [
            Match::default(),
            Match::new(ReleaseFilter {
                genres: fixture.genres[..2].to_vec(),
                ..Default::default()
            }),
        ];
        let artist_matches = [
            Match::default(),
            Match::new(ArtistFilter {
                library: Some(fixture.libraries[2].0),
                ..Default::default()
            }),
        ];
        for (_, viewer) in fixture.viewers().into_iter().skip(1) {
            for matching in &track_matches {
                let genre_ids = catalog::order::<Genres>(
                    db,
                    &viewer,
                    &Query::new(GenreFilter {
                        available: matching.filter.available,
                        tracks: Some(matching.clone()),
                        ..Default::default()
                    }),
                )?
                .iter()
                .map(|genre| genre.0.to_string())
                .collect::<Vec<_>>();
                let mut in_any_genre = matching.clone();
                in_any_genre.filter.genres = fixture.genres.clone();
                let holding_genre = kept(&fixture, &viewer, &in_any_genre, "Track")?;
                inverts::<Tracks>(
                    &fixture,
                    &viewer,
                    matching,
                    "Track",
                    &genre_ids,
                    |id| holding_genre.contains(id),
                    |matching, genre| {
                        let mut narrowed = matching.clone();
                        narrowed.filter.genres = vec![DbId(genre.parse().expect("a genre id"))];
                        narrowed
                    },
                )?;
                let years = facets::years(db, &viewer, matching)?
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>();
                inverts::<Tracks>(
                    &fixture,
                    &viewer,
                    matching,
                    "Track",
                    &years,
                    |id| track_years.contains_key(id),
                    |matching, year| {
                        let mut narrowed = matching.clone();
                        narrowed.filter.years = vec![year.parse().expect("a year")];
                        narrowed
                    },
                )?;
                inverts::<Tracks>(
                    &fixture,
                    &viewer,
                    matching,
                    "Track",
                    &facets::tags(db, &viewer, matching)?,
                    |id| tagged_ids.contains(id),
                    |matching, tag| {
                        let mut narrowed = matching.clone();
                        narrowed.filter.personal = tagged(&[tag]);
                        narrowed
                    },
                )?;
            }
            for matching in &release_matches {
                let years = facets::years(db, &viewer, matching)?
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>();
                inverts::<Releases>(
                    &fixture,
                    &viewer,
                    matching,
                    "Release",
                    &years,
                    |id| release_years.contains_key(id),
                    |matching, year| {
                        let mut narrowed = matching.clone();
                        narrowed.filter.years = vec![year.parse().expect("a year")];
                        narrowed
                    },
                )?;
                inverts::<Releases>(
                    &fixture,
                    &viewer,
                    matching,
                    "Release",
                    &facets::tags(db, &viewer, matching)?,
                    |id| tagged_ids.contains(id),
                    |matching, tag| {
                        let mut narrowed = matching.clone();
                        narrowed.filter.personal = tagged(&[tag]);
                        narrowed
                    },
                )?;
            }
            for matching in &artist_matches {
                inverts::<Artists>(
                    &fixture,
                    &viewer,
                    matching,
                    "Artist",
                    &facets::tags(db, &viewer, matching)?,
                    |id| tagged_ids.contains(id),
                    |matching, tag| {
                        let mut narrowed = matching.clone();
                        narrowed.filter.personal = tagged(&[tag]);
                        narrowed
                    },
                )?;
            }
        }
    }
    Ok(())
}
