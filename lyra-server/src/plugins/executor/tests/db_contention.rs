use super::*;
use std::{
    future::Future,
    process::Command,
    task::Context as TaskContext,
    time::{
        Duration,
        Instant,
    },
};

// A regressed synchronous binding can deadlock the entire executor thread. Isolate
// these tests so failure terminates the child rather than hanging the test suite.
fn bounded(test: fn() -> Result<()>) -> Result<()> {
    let thread = std::thread::current();
    let name = thread.name().context("test has a name")?;
    if std::env::var("LYRA_DB_CONTENTION_TEST").as_deref() == Ok(name) {
        return test();
    }
    let mut child = Command::new(std::env::current_exe()?)
        .args(["--exact", name, "--nocapture"])
        .env("LYRA_DB_CONTENTION_TEST", name)
        .spawn()?;
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(status) = child.try_wait()? {
            anyhow::ensure!(status.success(), "contention test failed: {status}");
            return Ok(());
        }
        if Instant::now() >= deadline {
            child.kill()?;
            child.wait()?;
            anyhow::bail!("plugin executor stalled under database contention");
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn fixture() -> Result<(PluginExecutor, lyra_db::DbAsync)> {
    let db = lyra_db::DbAsync::new(lyra_db::test_db::new_test_db()?);
    let runtime = PluginExecutor::with_database(
        Arc::from(vec![manifest(
            "demo",
            &[
                "harmony.task",
                "lyra.datastore",
                "lyra.tracks",
                "lyra.genres",
            ],
        )]),
        default_server_info(),
        db.clone(),
    )?;
    runtime.run_plugin_source(
        "demo",
        "init.luau",
        &br#"
        task = require("@harmony/task")
        store = require("@lyra/datastore").get_or_create("contention")
        tracks = require("@lyra/tracks")
        genres = require("@lyra/genres")
    "#[..],
    )?;
    Ok((runtime, db))
}

#[test]
fn database_waits_yield_to_other_plugin_tasks() -> Result<()> {
    bounded(|| {
        let (runtime, db) = fixture()?;
        let held_writer = futures::executor::block_on(db.writer());
        runtime.run_plugin_source(
            "demo",
            "writer.luau",
            &br#"
            task.spawn(function()
                store:set_many({first = {value = 1}, second = {value = {value = 2}}})
                writer_done = true
            end)
        "#[..],
        )?;
        runtime.poll_background_tasks();
        runtime.run_plugin_source(
            "demo",
            "readers.luau",
            &br#"
            task.spawn(function()
                tracks.query({})
                reader_done = true
            end)
            task.spawn(function()
                local values = store:get_many({"first", "missing", "second"})
                assert(values[1] == nil and values[2] == nil and values[3] == nil)
                datastore_reader_done = true
            end)
            task.spawn(function()
                genres.find_by_name("missing")
                genre_reader_done = true
            end)
        "#[..],
        )?;
        runtime.poll_background_tasks();
        assert_eq!(runtime.eval_plugin_source("demo", "progress.luau",
            &b"return 42, reader_done, writer_done, datastore_reader_done, genre_reader_done"[..])?,
            vec![luau::Value::Number(42.0), luau::Value::Boolean(true), luau::Value::Nil, luau::Value::Boolean(true), luau::Value::Boolean(true)]);

        let mut api_writer = Box::pin(db.write(|_| Ok::<_, agdb::DbError>(())));
        let waker = futures::task::noop_waker();
        let mut context = TaskContext::from_waker(&waker);
        assert!(api_writer.as_mut().poll(&mut context).is_pending());
        drop(held_writer);
        for _ in 0..8 {
            runtime.poll_background_tasks();
        }
        assert!(api_writer.as_mut().poll(&mut context).is_ready());
        assert_eq!(
            runtime.eval_plugin_source(
                "demo",
                "done.luau",
                &br#"
                local values = store:get_many({"first", "missing", "second"})
                return reader_done, writer_done, datastore_reader_done, genre_reader_done,
                    values[1] == 1 and values[2] == nil and values[3].value == 2
            "#[..]
            )?,
            vec![luau::Value::Boolean(true); 5]
        );
        Ok(())
    })
}

#[test]
fn cancelling_database_waits_releases_reserved_permits() -> Result<()> {
    bounded(|| {
        let (runtime, db) = fixture()?;
        let held_writer = futures::executor::block_on(db.writer());
        let values = runtime.eval_plugin_source(
            "demo",
            "cancelled.luau",
            &b"return task.spawn(function() store:set_many({cancelled = {value = true}}); resumed = true end)"[..],
        )?;
        let luau::Value::Thread(thread) = &values[0] else {
            anyhow::bail!("task.spawn did not return a thread");
        };
        runtime.poll_background_tasks();
        drop(held_writer);
        assert!(
            db.try_writer().is_none(),
            "pending coroutine must have reserved the write turn"
        );
        assert!(
            runtime
                .vm
                .data()
                .get::<Scheduler>()?
                .cancel_luau_thread(thread)
        );
        let writer = db
            .try_writer()
            .context("cancelled future must return its reserved write turn")?;
        drop(writer);
        runtime.poll_background_tasks();
        assert_eq!(
            runtime.eval_plugin_source(
                "demo",
                "check.luau",
                &b"return resumed, store:get('cancelled'), 42"[..]
            )?,
            vec![
                luau::Value::Nil,
                luau::Value::Nil,
                luau::Value::Number(42.0)
            ]
        );

        let (runtime, db) = fixture()?;
        let held_writer = futures::executor::block_on(db.writer());
        runtime.run_plugin_source(
            "demo",
            "reader.luau",
            &b"task.spawn(function() store:get('cancelled'); resumed = true end)"[..],
        )?;
        runtime.poll_background_tasks();
        assert_eq!(
            runtime.eval_plugin_source("demo", "check.luau", &b"return resumed"[..])?,
            vec![luau::Value::Boolean(true)],
            "a read must not wait for the write turn"
        );
        drop(held_writer);
        Ok(())
    })
}
