// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! A sync run's record now counts the files it skipped, as `skipped_file_count`; runs recorded
//! before skipped none that they kept.

use agdb::{
    DbAnyTransactionMut,
    QueryBuilder,
};

pub(super) fn run(t: &mut DbAnyTransactionMut<'_>) -> anyhow::Result<()> {
    let runs = t
        .exec(
            QueryBuilder::search()
                .from("sync_runs")
                .where_()
                .neighbor()
                .and()
                .key("db_element_id")
                .value("SyncRunRecord")
                .query(),
        )?
        .ids();
    if runs.is_empty() {
        return Ok(());
    }
    t.exec_mut(
        QueryBuilder::insert()
            .values_uniform([("skipped_file_count", 0_u64).into()])
            .ids(runs)
            .query(),
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use agdb::{
        DbKeyValue,
        QueryBuilder,
    };

    use crate::{
        sync_runs::get_by_id,
        test_db::new_test_db,
    };

    #[test]
    fn earlier_runs_count_no_skipped_files() -> anyhow::Result<()> {
        let mut db = new_test_db()?;
        let values: Vec<DbKeyValue> = vec![
            ("db_element_id", "SyncRunRecord").into(),
            ("id", "run").into(),
            ("library_id", "library").into(),
            ("kind", "library_sync").into(),
            ("status", "succeeded").into(),
            ("started_at_ms", 1_u64).into(),
            ("updated_at_ms", 2_u64).into(),
            ("finished_at_ms", 2_u64).into(),
            ("cancellation_requested", false).into(),
            ("sequence", 3_u64).into(),
            ("progress_mode", "determinate").into(),
            ("total_state", "final").into(),
            ("completed_units", 4_u64).into(),
            ("failed_units", 0_u64).into(),
            ("skipped_units", 1_u64).into(),
            ("total_units", 5_u64).into(),
            ("active_units", 0_u64).into(),
            ("failure_count", 0_u64).into(),
        ];
        let run = db
            .exec_mut(QueryBuilder::insert().nodes().values([values]).query())?
            .ids()[0];
        db.exec_mut(
            QueryBuilder::insert()
                .edges()
                .from("sync_runs")
                .to(run)
                .query(),
        )?;

        db.transaction_mut(super::run)?;

        let run = get_by_id(&db, "run")?.expect("run exists");
        assert_eq!(run.skipped_file_count, 0);
        assert_eq!(run.skipped_units, 1);
        Ok(())
    }
}
