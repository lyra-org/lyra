// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! A subscription's stored plugin entries carry the digest of each offered
//! release's `plugin.json`, which only listing the repository again learns.
//! The entries go, and each subscription is left unrefreshed, so the update
//! check lists it again right after startup.

use agdb::{
    DbAnyTransactionMut,
    QueryBuilder,
};

pub(super) fn run(t: &mut DbAnyTransactionMut<'_>) -> anyhow::Result<()> {
    t.exec_mut(
        QueryBuilder::remove()
            .search()
            .from("plugin_repositories")
            .where_()
            .key("db_element_id")
            .value("PluginRepositoryEntry")
            .query(),
    )?;
    t.exec_mut(
        QueryBuilder::remove()
            .values(["refreshed_at_ms"])
            .search()
            .from("plugin_repositories")
            .where_()
            .neighbor()
            .and()
            .key("db_element_id")
            .value("PluginRepository")
            .and()
            .keys("refreshed_at_ms")
            .query(),
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use agdb::{
        DbAny,
        DbId,
        DbKeyValue,
        QueryBuilder,
    };

    use crate::{
        plugin_repositories::{
            entries,
            list,
        },
        test_db::new_test_db,
    };

    fn insert(db: &mut DbAny, from: impl Into<agdb::QueryId>, values: Vec<DbKeyValue>) -> DbId {
        let id = db
            .exec_mut(QueryBuilder::insert().nodes().values([values]).query())
            .unwrap()
            .ids()[0];
        db.exec_mut(QueryBuilder::insert().edges().from(from).to(id).query())
            .unwrap();
        id
    }

    fn seed_repository(db: &mut DbAny, id: &str, refreshed_at_ms: Option<u64>) -> DbId {
        let mut values: Vec<DbKeyValue> = vec![
            ("db_element_id", "PluginRepository").into(),
            ("id", id).into(),
            ("origin", format!("https://example.com/{id}")).into(),
            ("name", id).into(),
            ("description", "").into(),
            ("commit", "a".repeat(40)).into(),
        ];
        values.extend(refreshed_at_ms.map(|at| ("refreshed_at_ms", at).into()));
        let repository = insert(db, "plugin_repositories", values);
        insert(
            db,
            repository,
            vec![
                ("db_element_id", "PluginRepositoryEntry").into(),
                ("plugin_id", format!("{id}-plugin")).into(),
                ("version", "1.0.0").into(),
                ("commit", "b".repeat(40)).into(),
                ("scopes", vec!["harmony.http".to_string()]).into(),
                ("position", 0_u64).into(),
            ],
        );
        repository
    }

    #[test]
    fn entries_go_and_subscriptions_are_due_for_a_refresh() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let refreshed = seed_repository(&mut db, "refreshed", Some(1_000));
        let unrefreshed = seed_repository(&mut db, "unrefreshed", None);
        assert_eq!(entries(&db, refreshed)?.len(), 1);

        db.transaction_mut(super::run)?;

        let repositories = list(&db)?;
        assert_eq!(repositories.len(), 2);
        for repository in &repositories {
            assert_eq!(repository.refreshed_at_ms, None, "{}", repository.id);
            assert_eq!(repository.commit, Some("a".repeat(40)));
        }
        assert!(entries(&db, refreshed)?.is_empty());
        assert!(entries(&db, unrefreshed)?.is_empty());
        Ok(())
    }
}
