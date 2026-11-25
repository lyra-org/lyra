// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! The default metadata mapping reads the multi-valued `AlbumArtists` key before `AlbumArtist`, as
//! it reads `TrackArtists` before `TrackArtist`. A stored mapping with an `AlbumArtist` rule for
//! `album_artists` gains an `AlbumArtists` rule for `album_artists` just before the first such
//! rule, moving one placed after it rather than adding another.

use agdb::{
    DbAnyTransactionMut,
    DbValue,
    QueryBuilder,
};
use serde_json::{
    Value,
    json,
};

pub(super) fn run(t: &mut DbAnyTransactionMut<'_>) -> anyhow::Result<()> {
    let found = t.exec(
        QueryBuilder::select()
            .values(["rules_json"])
            .search()
            .from("server")
            .where_()
            .key("db_element_id")
            .value("MetadataMappingConfigNode")
            .query(),
    )?;
    for node in found.elements {
        let Some(DbValue::String(rules_json)) = node
            .values
            .iter()
            .find(|kv| kv.key.string().is_ok_and(|key| key == "rules_json"))
            .map(|kv| &kv.value)
        else {
            anyhow::bail!("mapping config {} has no rules_json string", node.id.0);
        };
        let mut rules: Vec<Value> = serde_json::from_str(rules_json)?;
        let Some(single) = rules
            .iter()
            .position(|rule| album_artists_rule(rule, "AlbumArtist"))
        else {
            continue;
        };
        let multi = rules
            .iter()
            .position(|rule| album_artists_rule(rule, "AlbumArtists"));
        let rule = match multi {
            Some(multi) if multi < single => continue,
            Some(multi) => rules.remove(multi),
            None => json!({ "source_key": "AlbumArtists", "destination": "album_artists" }),
        };
        rules.insert(single, rule);
        t.exec_mut(
            QueryBuilder::insert()
                .values_uniform([("rules_json", serde_json::to_string(&rules)?).into()])
                .ids(node.id)
                .query(),
        )?;
    }
    Ok(())
}

fn album_artists_rule(rule: &Value, source_key: &str) -> bool {
    rule["source_key"] == source_key && rule["destination"] == "album_artists"
}

#[cfg(test)]
mod tests {
    use agdb::{
        DbAny,
        QueryBuilder,
    };

    use crate::{
        metadata::mapping_config,
        test_db::new_test_db,
    };

    fn seed(db: &mut DbAny, rules_json: &str) -> anyhow::Result<()> {
        let server = db
            .exec_mut(
                QueryBuilder::insert()
                    .nodes()
                    .values([[
                        ("db_element_id", "ServerInfo").into(),
                        ("id", "server").into(),
                    ]])
                    .query(),
            )?
            .ids()[0];
        db.exec_mut(
            QueryBuilder::insert()
                .edges()
                .from("server")
                .to(server)
                .query(),
        )?;
        let config = db
            .exec_mut(
                QueryBuilder::insert()
                    .nodes()
                    .values([[
                        ("db_element_id", "MetadataMappingConfigNode").into(),
                        ("id", "mapping").into(),
                        ("rules_json", rules_json).into(),
                    ]])
                    .query(),
            )?
            .ids()[0];
        db.exec_mut(
            QueryBuilder::insert()
                .edges()
                .from(server)
                .to(config)
                .query(),
        )?;
        Ok(())
    }

    /// The rules a mapping stored as `rules_json` holds after the step, by source key and
    /// destination.
    fn migrated(rules_json: &str) -> anyhow::Result<Vec<(String, String)>> {
        let mut db = new_test_db()?;
        seed(&mut db, rules_json)?;
        db.transaction_mut(super::run)?;
        mapping_config::get(&db)?
            .expect("mapping config")
            .rules
            .into_iter()
            .map(|rule| {
                let destination = serde_json::to_value(rule.destination)?;
                Ok((
                    rule.source_key,
                    destination.as_str().unwrap_or_default().to_string(),
                ))
            })
            .collect()
    }

    fn rules(rules: &[(&str, &str)]) -> Vec<(String, String)> {
        rules
            .iter()
            .map(|&(key, destination)| (key.to_string(), destination.to_string()))
            .collect()
    }

    #[test]
    fn the_previous_default_gains_an_album_artists_rule_before_album_artist() -> anyhow::Result<()>
    {
        let before = r#"[{"source_key":"AlbumTitle","destination":"album"},{"source_key":"TrackTitle","destination":"title"},{"source_key":"AlbumArtist","destination":"album_artists"},{"source_key":"TrackArtists","destination":"artists"},{"source_key":"TrackArtist","destination":"artists"},{"source_key":"ReleaseDate","destination":"date"}]"#;
        assert_eq!(
            migrated(before)?,
            rules(&[
                ("AlbumTitle", "album"),
                ("TrackTitle", "title"),
                ("AlbumArtists", "album_artists"),
                ("AlbumArtist", "album_artists"),
                ("TrackArtists", "artists"),
                ("TrackArtist", "artists"),
                ("ReleaseDate", "date"),
            ])
        );
        Ok(())
    }

    #[test]
    fn the_rule_goes_before_the_first_album_artist_rule() -> anyhow::Result<()> {
        let before = r#"[{"source_key":"TrackArtist","destination":"album_artists"},{"source_key":"AlbumArtist","destination":"album_artists"},{"source_key":"AlbumArtist","destination":"album_artists"}]"#;
        assert_eq!(
            migrated(before)?,
            rules(&[
                ("TrackArtist", "album_artists"),
                ("AlbumArtists", "album_artists"),
                ("AlbumArtist", "album_artists"),
                ("AlbumArtist", "album_artists"),
            ])
        );
        Ok(())
    }

    #[test]
    fn an_album_artists_rule_elsewhere_still_gets_one_ahead() -> anyhow::Result<()> {
        let for_artists = r#"[{"source_key":"AlbumArtists","destination":"artists"},{"source_key":"AlbumArtist","destination":"album_artists"}]"#;
        assert_eq!(
            migrated(for_artists)?,
            rules(&[
                ("AlbumArtists", "artists"),
                ("AlbumArtists", "album_artists"),
                ("AlbumArtist", "album_artists"),
            ])
        );
        let after = r#"[{"source_key":"AlbumArtist","destination":"album_artists"},{"source_key":"Genre","destination":"genre"},{"source_key":"AlbumArtists","destination":"album_artists"}]"#;
        assert_eq!(
            migrated(after)?,
            rules(&[
                ("AlbumArtists", "album_artists"),
                ("AlbumArtist", "album_artists"),
                ("Genre", "genre"),
            ])
        );
        Ok(())
    }

    #[test]
    fn mappings_needing_no_rule_keep_theirs() -> anyhow::Result<()> {
        for before in [
            &[("AlbumTitle", "album")][..],
            &[("AlbumArtist", "artists")],
            &[
                ("AlbumArtists", "album_artists"),
                ("AlbumArtist", "album_artists"),
            ],
            &[],
        ] {
            let rules_json = serde_json::to_string(
                &before
                    .iter()
                    .map(|(key, destination)| {
                        serde_json::json!({ "source_key": key, "destination": destination })
                    })
                    .collect::<Vec<_>>(),
            )?;
            assert_eq!(migrated(&rules_json)?, rules(before));
        }
        Ok(())
    }

    #[test]
    fn a_database_without_a_mapping_is_left_alone() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        db.transaction_mut(super::run)?;
        assert!(mapping_config::get(&db)?.is_none());
        Ok(())
    }
}
