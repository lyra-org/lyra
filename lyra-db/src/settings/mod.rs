// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use crate::{
    ExecOutside,
    OutsideCatalogMut,
};

use crate::nanoid;
use agdb::{
    DbElement,
    DbId,
    QueryBuilder,
};
use anyhow::anyhow;
use serde::Serialize;

use super::{
    DbAccess,
    NodeId,
};

pub mod plugins;
pub mod server;

#[derive(DbElement, Serialize, Clone, Debug)]
pub struct SettingEntry {
    #[serde(skip)]
    pub db_id: Option<NodeId>,
    pub id: String,
    pub key: String,
    pub value: String,
}

fn find_setting_entries<A: DbAccess>(
    db: &A,
    parent_id: DbId,
    key: Option<&str>,
) -> anyhow::Result<Vec<SettingEntry>> {
    let entries: Vec<SettingEntry> = match key {
        Some(key) => db
            .exec(
                QueryBuilder::select()
                    .elements::<SettingEntry>()
                    .search()
                    .from(parent_id)
                    .where_()
                    .neighbor()
                    .and()
                    .key("key")
                    .value(key)
                    .end_where()
                    .query(),
            )?
            .try_into()?,
        None => db
            .exec(
                QueryBuilder::select()
                    .elements::<SettingEntry>()
                    .search()
                    .from(parent_id)
                    .where_()
                    .neighbor()
                    .end_where()
                    .query(),
            )?
            .try_into()?,
    };

    Ok(entries)
}

pub fn get_all_settings<A: DbAccess>(db: &A, parent_id: DbId) -> anyhow::Result<Vec<SettingEntry>> {
    find_setting_entries(db, parent_id, None)
}

pub fn upsert_setting<A: OutsideCatalogMut>(
    db: &mut A,
    parent_id: DbId,
    key: String,
    value: String,
) -> anyhow::Result<DbId> {
    let existing_entries = find_setting_entries(db, parent_id, Some(key.as_str()))?;
    let existing_entry = match existing_entries.as_slice() {
        [] => None,
        [existing] => Some(existing),
        _ => {
            return Err(anyhow!(
                "multiple setting entries found for parent_id={} key='{}'",
                parent_id.0,
                key
            ));
        }
    };
    let existing_db_id = existing_entry.and_then(|entry| entry.db_id.clone());
    let is_new_entry = existing_db_id.is_none();

    let entry = SettingEntry {
        db_id: existing_db_id.clone(),
        id: existing_entry
            .map(|entry| entry.id.clone())
            .unwrap_or_else(nanoid),
        key,
        value,
    };
    let result = db.exec_outside(QueryBuilder::insert().element(&entry).query())?;
    let entry_db_id = existing_db_id
        .map(Into::<DbId>::into)
        .or_else(|| result.ids().first().copied())
        .ok_or_else(|| anyhow!("settings upsert returned no id"))?;

    if is_new_entry {
        db.exec_outside(
            QueryBuilder::insert()
                .edges()
                .from(parent_id)
                .to(entry_db_id)
                .query(),
        )?;
    }

    Ok(entry_db_id)
}

pub fn remove_setting<A: OutsideCatalogMut>(
    db: &mut A,
    parent_id: DbId,
    key: &str,
) -> anyhow::Result<()> {
    let entries = find_setting_entries(db, parent_id, Some(key))?;
    let entry_db_id = match entries.as_slice() {
        [] => None,
        [entry] => Some(entry.db_id.clone().ok_or_else(|| {
            anyhow!(
                "setting entry missing db_id for parent_id={} key='{}'",
                parent_id.0,
                key
            )
        })?),
        _ => {
            return Err(anyhow!(
                "multiple setting entries found for parent_id={} key='{}'",
                parent_id.0,
                key
            ));
        }
    };

    if let Some(entry_db_id) = entry_db_id {
        db.exec_outside(QueryBuilder::remove().ids(DbId::from(entry_db_id)).query())?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_db::new_test_db;

    fn get_or_create(
        db: &mut impl OutsideCatalogMut,
        plugin_id: &str,
    ) -> anyhow::Result<plugins::PluginSettings> {
        plugins::get_or_create(db, plugin_id)
    }

    fn upsert(
        db: &mut impl OutsideCatalogMut,
        parent_id: DbId,
        key: String,
        value: String,
    ) -> anyhow::Result<DbId> {
        upsert_setting(db, parent_id, key, value)
    }

    fn get_single(
        db: &impl DbAccess,
        parent_id: DbId,
        key: &str,
    ) -> anyhow::Result<Option<SettingEntry>> {
        let mut entries = find_setting_entries(db, parent_id, Some(key))?;
        match entries.len() {
            0 => Ok(None),
            1 => Ok(entries.pop()),
            _ => Err(anyhow!(
                "multiple setting entries found for parent_id={} key='{}'",
                parent_id.0,
                key
            )),
        }
    }

    fn remove(db: &mut impl OutsideCatalogMut, parent_id: DbId, key: &str) -> anyhow::Result<()> {
        remove_setting(db, parent_id, key)
    }

    #[test]
    fn upsert_and_get_round_trips() -> anyhow::Result<()> {
        let mut db = new_test_db()?;

        let plugin = get_or_create(&mut db, "listenbrainz")?;
        let plugin_db_id: DbId = plugin.db_id.unwrap().into();

        upsert(&mut db, plugin_db_id, "token".into(), "\"abc123\"".into())?;

        let entry = get_single(&db, plugin_db_id, "token")?;
        assert!(entry.is_some());
        assert_eq!(entry.unwrap().value, "\"abc123\"");

        upsert(&mut db, plugin_db_id, "token".into(), "\"updated\"".into())?;

        let entry = get_single(&db, plugin_db_id, "token")?;
        assert_eq!(entry.unwrap().value, "\"updated\"");

        Ok(())
    }

    #[test]
    fn upsert_preserves_existing_entry_id() -> anyhow::Result<()> {
        let mut db = new_test_db()?;

        let plugin = get_or_create(&mut db, "listenbrainz")?;
        let plugin_db_id: DbId = plugin.db_id.unwrap().into();

        upsert(&mut db, plugin_db_id, "token".into(), "\"abc123\"".into())?;
        let original = get_single(&db, plugin_db_id, "token")?.expect("setting should exist");

        upsert(&mut db, plugin_db_id, "token".into(), "\"updated\"".into())?;
        let updated = get_single(&db, plugin_db_id, "token")?.expect("setting should exist");

        assert_eq!(original.id, updated.id);
        assert_eq!(
            original.db_id.map(DbId::from),
            updated.db_id.map(DbId::from)
        );

        Ok(())
    }

    #[test]
    fn remove_setting_deletes_existing_entries() -> anyhow::Result<()> {
        let mut db = new_test_db()?;

        let plugin = get_or_create(&mut db, "test-plugin")?;
        let plugin_db_id: DbId = plugin.db_id.unwrap().into();

        upsert(&mut db, plugin_db_id, "key_a".into(), "\"a\"".into())?;
        remove(&mut db, plugin_db_id, "key_a")?;

        let entry = get_single(&db, plugin_db_id, "key_a")?;
        assert!(entry.is_none());

        Ok(())
    }
}
