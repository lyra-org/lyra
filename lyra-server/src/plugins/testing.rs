// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! State setup for tests of the plugin layer and the layers above it.

#[cfg(test)]
pub(crate) use self::signals::{
    GATE_OPEN,
    HELD,
    TICKS,
    TestModules,
    counted,
    signal_functions,
    signal_modules,
};
#[cfg(test)]
pub(crate) use self::test_state::{
    init_default_test_state,
    init_library_test_state,
    init_test_state_with_file_settings,
};
use crate::{
    plugins,
    services::{
        self,
        libraries::LibraryConfig,
        settings::server::FileSettings,
    },
};

/// `principal` acting through the default credential, for tests that give a dispatch a principal
/// whose credential nothing checks.
#[cfg(test)]
pub(crate) fn acting_as(principal: services::auth::Principal) -> services::auth::ResolvedAuth {
    services::auth::ResolvedAuth {
        principal,
        credential: services::auth::AuthCredential::Default,
        client_name: None,
    }
}

/// A `lyra` requirement for test manifests that matches the running server
/// alone, including a pre-release, which `*` would not match.
#[cfg(test)]
pub(crate) const HOST_REQUIREMENT: &str = concat!("=", env!("CARGO_PKG_VERSION"));

/// Opens a memory database seeded with `library` and the `settings` file layer
/// the way the server opens its own and publishes it to every layer. Call while
/// holding [`services::testing::runtime_test_lock`].
pub(crate) fn initialize_state(
    library: Option<LibraryConfig>,
    settings: FileSettings,
) -> anyhow::Result<()> {
    let (boot, created, resolved) = services::testing::open_memory_state(library, settings)?;
    created
        .db
        .try_writer()
        .ok_or_else(|| anyhow::anyhow!("database was shared before it was seeded"))?
        .write(|db| plugins::repositories::seed_default(db))?;
    services::STATE.initialize(boot, created, resolved)?;
    #[cfg(test)]
    plugins::STATE.publish_idle(Default::default());
    Ok(())
}

/// [`services::testing::start_runtime`] plus the outbound user agent.
pub(crate) async fn start_runtime() -> anyhow::Result<()> {
    harmony_http::set_default_user_agent(services::STATE.boot.get().build.user_agent());
    services::testing::start_runtime().await
}

/// The runtime published to the current generation.
#[cfg(test)]
pub(crate) fn published_runtime() -> anyhow::Result<plugins::bootstrap::PluginRuntime> {
    use anyhow::Context;
    plugins::STATE.runtime().context("published plugin runtime")
}

/// Writes a plugin `id` with `scopes` whose entrypoint is `init` into `directory`.
#[cfg(test)]
pub(crate) fn write_plugin(
    directory: &std::path::Path,
    id: &str,
    scopes: &[&str],
    init: &str,
) -> anyhow::Result<()> {
    std::fs::create_dir_all(directory)?;
    std::fs::write(
        directory.join("plugin.json"),
        serde_json::json!({
            "schema_version": 1,
            "id": id,
            "name": id,
            "version": "1.0.0",
            "lyra": HOST_REQUIREMENT,
            "description": "",
            "entrypoint": "init.luau",
            "scopes": scope_entries(scopes),
        })
        .to_string(),
    )?;
    std::fs::write(directory.join("init.luau"), init)?;
    Ok(())
}

/// `scopes` as a manifest's entries, the outbound HTTP scope allowing every host.
#[cfg(test)]
pub(crate) fn scope_entries(scopes: &[&str]) -> Vec<serde_json::Value> {
    scopes
        .iter()
        .map(|scope| match *scope {
            harmony_http::SCOPE => serde_json::json!({
                "id": scope,
                "reason": "Sends requests.",
                "hosts": ["*"],
            }),
            scope => serde_json::json!(scope),
        })
        .collect()
}

/// Makes reloads discover the plugins in `plugins_dir`.
#[cfg(test)]
pub(crate) fn use_plugins_dir(plugins_dir: &std::path::Path) {
    let boot = services::STATE.boot.get();
    services::STATE
        .boot
        .replace(std::sync::Arc::new(services::boot::Boot {
            plugins_dir: plugins_dir.to_path_buf(),
            ..(*boot).clone()
        }));
}

/// Signals between a test and the plugin Luau it runs, through a stand-in `@harmony/crypt`.
#[cfg(test)]
mod signals {
    use std::{
        sync::{
            Arc,
            LazyLock,
        },
        time::Duration,
    };

    use anyhow::Context;
    use harmony_core::{
        FunctionSpec,
        ModuleExport,
        ModuleSpec,
    };
    use tokio::sync::watch;

    /// Sets the stand-ins for modules the runtimes built from then on load, until dropped, and
    /// resets the signals.
    pub(crate) struct TestModules;

    impl TestModules {
        pub(crate) fn set(modules: fn() -> Vec<ModuleSpec>) -> Self {
            TICKS.send_replace(0);
            HELD.send_replace(0);
            GATE_OPEN.send_replace(true);
            *crate::plugins::bootstrap::TEST_MODULES
                .lock()
                .expect("test modules poisoned") = Some(modules);
            Self
        }
    }

    impl Drop for TestModules {
        fn drop(&mut self) {
            GATE_OPEN.send_replace(true);
            *crate::plugins::bootstrap::TEST_MODULES
                .lock()
                .expect("test modules poisoned") = None;
        }
    }

    /// Calls of `tick`.
    pub(crate) static TICKS: LazyLock<watch::Sender<usize>> =
        LazyLock::new(|| watch::Sender::new(0));
    /// Calls of `hold` that reached the gate.
    pub(crate) static HELD: LazyLock<watch::Sender<usize>> =
        LazyLock::new(|| watch::Sender::new(0));
    /// Whether `hold` returns; while it's closed, each call waits for it to open.
    pub(crate) static GATE_OPEN: LazyLock<watch::Sender<bool>> =
        LazyLock::new(|| watch::Sender::new(true));

    /// Adds `tick`, which counts in [`TICKS`], and `hold`, which counts in [`HELD`] and returns
    /// once [`GATE_OPEN`] holds.
    pub(crate) fn signal_functions(module: ModuleSpec) -> ModuleSpec {
        module
            .function(FunctionSpec::new("tick").call(|_frame| {
                TICKS.send_modify(|ticks| *ticks += 1);
                Ok(())
            }))
            .function(FunctionSpec::new("hold").call_async(Arc::new(|_frame| {
                Ok(harmony_luau::ScheduledFuture::new(async {
                    HELD.send_modify(|held| *held += 1);
                    let _ = GATE_OPEN.subscribe().wait_for(|open| *open).await;
                    Ok(())
                }))
            })))
    }

    /// The signals alone, for [`TestModules::set`].
    pub(crate) fn signal_modules() -> Vec<ModuleSpec> {
        vec![
            signal_functions(ModuleSpec::new("harmony/crypt"))
                .install(|_| Ok(ModuleExport::new(()))),
        ]
    }

    /// Waits until `signal` has counted to `count`.
    pub(crate) async fn counted(
        signal: &watch::Sender<usize>,
        count: usize,
        what: &str,
    ) -> anyhow::Result<()> {
        let mut counter = signal.subscribe();
        tokio::time::timeout(
            Duration::from_secs(10),
            counter.wait_for(|counted| *counted >= count),
        )
        .await
        .with_context(|| format!("{what} never happened"))??;
        Ok(())
    }
}

#[cfg(test)]
mod test_state {
    use std::path::PathBuf;

    use super::{
        initialize_state,
        start_runtime,
    };
    use crate::services::{
        settings::server::FileSettings,
        testing::library_config,
    };

    /// Default config over an in-memory DB.
    pub(crate) fn init_default_test_state() -> anyhow::Result<()> {
        initialize_state(None, FileSettings::default())
    }

    /// [`init_default_test_state`] with `settings` as the `config.json`
    /// layer, for tests that need file-locked server settings.
    pub(crate) fn init_test_state_with_file_settings(settings: FileSettings) -> anyhow::Result<()> {
        initialize_state(None, settings)
    }

    /// State over a library at `directory`, started like the runtime.
    pub(crate) async fn init_library_test_state(directory: PathBuf) -> anyhow::Result<()> {
        initialize_state(
            Some(library_config(directory, None, None)?),
            FileSettings::default(),
        )?;
        start_runtime().await
    }
}
