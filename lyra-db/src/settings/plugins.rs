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
    CountComparison,
    DbElement,
    DbId,
    QueryBuilder,
};
use anyhow::anyhow;
use serde::Serialize;

use crate::{
    DbAccess,
    NodeId,
};

#[derive(DbElement, Serialize, Clone, Debug)]
pub struct PluginSettings {
    #[serde(skip)]
    pub db_id: Option<NodeId>,
    pub(crate) id: String,
    pub(crate) plugin_id: String,
}

#[derive(DbElement, Serialize, Clone, Debug)]
pub struct UserPluginSettings {
    #[serde(skip)]
    pub db_id: Option<NodeId>,
    pub(crate) id: String,
    pub(crate) plugin_id: String,
}

pub fn find<A: DbAccess>(db: &A, plugin_id: &str) -> anyhow::Result<Option<PluginSettings>> {
    let mut existing: Vec<PluginSettings> = db
        .exec(
            QueryBuilder::select()
                .elements::<PluginSettings>()
                .search()
                .from("plugin_settings")
                .where_()
                .neighbor()
                .and()
                .key("plugin_id")
                .value(plugin_id)
                .end_where()
                .query(),
        )?
        .try_into()?;

    match existing.len() {
        0 => Ok(None),
        1 => Ok(existing.pop()),
        _ => Err(anyhow!(
            "multiple plugin settings nodes found for plugin_id '{plugin_id}'"
        )),
    }
}

fn insert<A: OutsideCatalogMut>(db: &mut A, plugin_id: &str) -> anyhow::Result<PluginSettings> {
    let id = nanoid();
    let node = PluginSettings {
        db_id: None,
        id: id.clone(),
        plugin_id: plugin_id.to_string(),
    };
    let result = db.exec_outside(QueryBuilder::insert().element(&node).query())?;
    let result_id = result.ids()[0];
    db.exec_outside(
        QueryBuilder::insert()
            .edges()
            .from("plugin_settings")
            .to(result_id)
            .query(),
    )?;

    Ok(PluginSettings {
        db_id: Some(result_id.into()),
        id,
        plugin_id: plugin_id.to_string(),
    })
}

pub fn get_or_create<A: OutsideCatalogMut>(
    db: &mut A,
    plugin_id: &str,
) -> anyhow::Result<PluginSettings> {
    if let Some(found) = find(db, plugin_id)? {
        return Ok(found);
    }

    insert(db, plugin_id)
}

pub fn remove<A: OutsideCatalogMut>(db: &mut A, plugin_id: &str) -> anyhow::Result<()> {
    let Some(plugin) = find(db, plugin_id)? else {
        return Ok(());
    };

    let plugin_db_id = plugin
        .db_id
        .ok_or_else(|| anyhow!("plugin settings node missing db_id: {plugin_id}"))?;
    let plugin_db_id = DbId::from(plugin_db_id);
    let entry_ids: Vec<DbId> = super::find_setting_entries(db, plugin_db_id, None)?
        .into_iter()
        .map(|entry| {
            entry.db_id.map(DbId::from).ok_or_else(|| {
                anyhow!("setting entry missing db_id while removing plugin settings: {plugin_id}")
            })
        })
        .collect::<anyhow::Result<_>>()?;

    if !entry_ids.is_empty() {
        db.exec_outside(QueryBuilder::remove().ids(&entry_ids).query())?;
    }

    db.exec_outside(QueryBuilder::remove().ids(plugin_db_id).query())?;
    Ok(())
}

pub fn find_user<A: DbAccess>(
    db: &A,
    user_db_id: DbId,
    plugin_id: &str,
) -> anyhow::Result<Option<UserPluginSettings>> {
    let mut results: Vec<UserPluginSettings> = db
        .exec(
            QueryBuilder::select()
                .elements::<UserPluginSettings>()
                .search()
                .to(user_db_id)
                .where_()
                .distance(CountComparison::Equal(2))
                .and()
                .node()
                .and()
                .key("db_element_id")
                .value("UserPluginSettings")
                .and()
                .key("plugin_id")
                .value(plugin_id)
                .end_where()
                .query(),
        )?
        .try_into()?;

    match results.len() {
        0 => Ok(None),
        1 => Ok(results.pop()),
        _ => Err(anyhow!(
            "multiple user plugin settings nodes found for user_db_id={} plugin_id='{plugin_id}'",
            user_db_id.0
        )),
    }
}

fn insert_user<A: OutsideCatalogMut>(
    db: &mut A,
    user_db_id: DbId,
    plugin_id: &str,
) -> anyhow::Result<UserPluginSettings> {
    let id = nanoid();
    let node = UserPluginSettings {
        db_id: None,
        id: id.clone(),
        plugin_id: plugin_id.to_string(),
    };
    let result = db.exec_outside(QueryBuilder::insert().element(&node).query())?;
    let result_id = result.ids()[0];
    db.exec_outside(
        QueryBuilder::insert()
            .edges()
            .from(result_id)
            .to(user_db_id)
            .query(),
    )?;

    Ok(UserPluginSettings {
        db_id: Some(result_id.into()),
        id,
        plugin_id: plugin_id.to_string(),
    })
}

pub fn get_or_create_user<A: OutsideCatalogMut>(
    db: &mut A,
    user_db_id: DbId,
    plugin_id: &str,
) -> anyhow::Result<UserPluginSettings> {
    if let Some(found) = find_user(db, user_db_id, plugin_id)? {
        return Ok(found);
    }

    insert_user(db, user_db_id, plugin_id)
}

pub fn remove_user<A: OutsideCatalogMut>(
    db: &mut A,
    user_db_id: DbId,
    plugin_id: &str,
) -> anyhow::Result<()> {
    let Some(node) = find_user(db, user_db_id, plugin_id)? else {
        return Ok(());
    };

    let node_db_id = node.db_id.ok_or_else(|| {
        anyhow!(
            "user plugin settings node missing db_id: user={} plugin={plugin_id}",
            user_db_id.0
        )
    })?;
    let node_db_id = DbId::from(node_db_id);
    let entry_ids: Vec<DbId> = super::find_setting_entries(db, node_db_id, None)?
        .into_iter()
        .map(|entry| {
            entry.db_id.map(DbId::from).ok_or_else(|| {
                anyhow!(
                    "setting entry missing db_id while removing user plugin settings: user={} plugin={plugin_id}",
                    user_db_id.0
                )
            })
        })
        .collect::<anyhow::Result<_>>()?;

    if !entry_ids.is_empty() {
        db.exec_outside(QueryBuilder::remove().ids(&entry_ids).query())?;
    }

    db.exec_outside(QueryBuilder::remove().ids(node_db_id).query())?;
    Ok(())
}

pub(crate) fn remove_all_for_user<A: OutsideCatalogMut>(
    db: &mut A,
    user_db_id: DbId,
) -> anyhow::Result<()> {
    let nodes: Vec<UserPluginSettings> = db
        .exec(
            QueryBuilder::select()
                .elements::<UserPluginSettings>()
                .search()
                .to(user_db_id)
                .where_()
                .distance(CountComparison::Equal(2))
                .and()
                .node()
                .and()
                .key("db_element_id")
                .value("UserPluginSettings")
                .end_where()
                .query(),
        )?
        .try_into()?;

    for node in nodes {
        let Some(node_id) = node.db_id.map(DbId::from) else {
            continue;
        };

        let entry_ids: Vec<DbId> = super::find_setting_entries(db, node_id, None)?
            .into_iter()
            .filter_map(|entry| entry.db_id.map(DbId::from))
            .collect();

        if !entry_ids.is_empty() {
            db.exec_outside(QueryBuilder::remove().ids(&entry_ids).query())?;
        }

        db.exec_outside(QueryBuilder::remove().ids(node_id).query())?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        settings::upsert_setting,
        test_db::new_test_db,
    };

    #[test]
    fn get_or_create_is_idempotent() -> anyhow::Result<()> {
        let mut db = new_test_db()?;

        let created = get_or_create(&mut db, "musicbrainz")?;
        let fetched = get_or_create(&mut db, "musicbrainz")?;

        assert_eq!(created.db_id.map(DbId::from), fetched.db_id.map(DbId::from));
        assert_eq!(created.id, fetched.id);
        assert_eq!(created.plugin_id, "musicbrainz");
        Ok(())
    }

    #[test]
    fn remove_plugin_settings_deletes_child_entries() -> anyhow::Result<()> {
        let mut db = new_test_db()?;

        let plugin = get_or_create(&mut db, "test-plugin")?;
        let plugin_db_id: DbId = plugin.db_id.unwrap().into();
        let entry_db_id = upsert_setting(&mut db, plugin_db_id, "key_a".into(), "\"a\"".into())?;

        db.transaction_mut(|t| remove(t, "test-plugin"))?;

        assert!(find(&db, "test-plugin")?.is_none());
        assert!(
            db.exec(QueryBuilder::select().ids(entry_db_id).query())
                .is_err()
        );

        Ok(())
    }
}
