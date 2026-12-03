// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! The implementation of the `lyra` binary. It promises no API: its public items exist only for
//! the consumers in this repository, `main.rs` through [`run`], `lyra-docgen` through the `docgen`
//! feature, and `lyra-harmony-test` through the `testing` feature.
#![cfg_attr(all(test, feature = "nightly"), feature(test))]

use std::{
    net::SocketAddr,
    path::PathBuf,
    sync::Arc,
    time::Duration,
};

use agdb::DbAny;
use anyhow::{
    Context,
    Result,
    bail,
};
use tokio::{
    net::TcpListener,
    sync::Notify,
};
use tracing_subscriber::{
    layer::SubscriberExt,
    util::SubscriberInitExt,
};

mod config;
mod plugins;
mod routes;
mod services;
#[cfg(any(test, feature = "testing"))]
pub mod testing;

use plugins::bootstrap as plugin_bootstrap;
use services::boot::BuildInfo;
use services::hls::init as hls_init;
use services::libraries::LibraryConfig;
use services::settings::server::{
    self as server_settings,
    SettingSource,
};

/// Runs the command the process arguments name.
pub async fn run() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match parse_command_args(&args)? {
        Command::Serve { capture } => run_server(build_info(), capture).await,
        Command::Db(DbCommand::Optimize) => run_db_optimize().await,
        Command::Settings(SettingsCommand::Reset) => run_settings_reset().await,
        Command::Plugins(PluginsCommand::Add { url, git_ref }) => {
            run_plugins_add(build_info(), &url, git_ref.as_deref()).await
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Command {
    Serve { capture: Option<CaptureArgs> },
    Db(DbCommand),
    Plugins(PluginsCommand),
    Settings(SettingsCommand),
}

#[derive(Debug, PartialEq, Eq)]
enum SettingsCommand {
    Reset,
}

#[derive(Debug, PartialEq, Eq)]
enum DbCommand {
    Optimize,
}

#[derive(Debug, PartialEq, Eq)]
enum PluginsCommand {
    Add {
        url: String,
        git_ref: Option<String>,
    },
}

fn parse_command_args(args: &[String]) -> Result<Command> {
    match args {
        [command] if command == "serve" => Ok(Command::Serve { capture: None }),
        [
            command,
            capture_flag,
            output_path,
            library_flag,
            library_path,
        ] if command == "serve" && capture_flag == "--capture" && library_flag == "--library" => {
            Ok(Command::Serve {
                capture: Some(CaptureArgs {
                    output_path: output_path.clone(),
                    library_path: PathBuf::from(library_path),
                }),
            })
        }
        [command, capture_flag, _output_path]
            if command == "serve" && capture_flag == "--capture" =>
        {
            bail!("--capture requires --library <library-dir>\n{}", usage())
        }
        [command, action] if command == "db" && action == "optimize" => {
            Ok(Command::Db(DbCommand::Optimize))
        }
        [command, action] if command == "settings" && action == "reset" => {
            Ok(Command::Settings(SettingsCommand::Reset))
        }
        [command, action, url] if command == "plugins" && action == "add" => {
            Ok(Command::Plugins(PluginsCommand::Add {
                url: url.clone(),
                git_ref: None,
            }))
        }
        [command, action, url, flag, git_ref]
            if command == "plugins" && action == "add" && flag == "--ref" =>
        {
            Ok(Command::Plugins(PluginsCommand::Add {
                url: url.clone(),
                git_ref: Some(git_ref.clone()),
            }))
        }
        _ => bail!(usage()),
    }
}

fn usage() -> &'static str {
    "usage:\n  lyra serve [--capture <output-path> --library <library-dir>]\n  lyra db optimize\n  lyra settings reset\n  lyra plugins add <url> [--ref <ref>]"
}

/// This build's identity, resolved by `build.rs`.
fn build_info() -> BuildInfo {
    BuildInfo {
        commit_hash: env!("LYRA_GIT_HASH").to_string(),
    }
}

async fn run_server(build: BuildInfo, capture: Option<CaptureArgs>) -> Result<()> {
    let _tracing_guard = init_tracing();
    services::transcoding::check_encoders()?;
    let loaded = config::load()?;
    // Validate the file before touching the port, directories, or database.
    let library = configured_library(&loaded.file)?;
    let file_settings = server_settings::normalize_file(&loaded.file.settings)?;
    let tls_files = loaded.boot.tls.clone().map(|tls| services::boot::TlsFiles {
        cert: tls.cert,
        key: tls.key,
    });
    let tls = match &tls_files {
        Some(files) => Some(routes::ServerTls::load(files.clone()).await?),
        None => None,
    };
    // Bind first: a port collision with a running server must fail fast
    // instead of blocking on that server's DB process lock.
    let listener = bind_configured_listener(loaded.boot.port).await?;
    loaded.boot.ensure_directories()?;
    let plugins_dir = config::plugins_dir();
    config::storage::ensure_writable_directory(
        &plugins_dir,
        "plugins directory (LYRA_PLUGINS_DIR)",
    )?;
    let mut created =
        lyra_db::create(&loaded.boot.db).map_err(config::storage::explain_db_open_error)?;
    plugins::repositories::seed_default(
        created
            .unshared_mut()
            .ok_or_else(|| anyhow::anyhow!("database was shared before it was seeded"))?,
    )?;
    let default_server_name = server_settings::default_server_name(&config::host_name());
    let resolved = services::state::resolve_settings(
        &mut created,
        &loaded.boot.data_dir,
        &default_server_name,
        library,
        file_settings,
    )?;
    let boot = services::boot::Boot {
        port: loaded.boot.port,
        tls: tls_files,
        transcode_cache_dir: loaded.boot.transcode_cache_dir(),
        cover_cache_dir: loaded.boot.cover_cache_dir(),
        hls_dir: loaded.boot.hls_dir(),
        require_setup_code: loaded.boot.require_setup_code,
        default_server_name,
        data_dir: loaded.boot.data_dir,
        db: loaded.boot.db,
        plugins_dir,
        build,
    };
    services::STATE.initialize(boot, created, resolved)?;
    serve(capture, listener, tls).await
}

/// The library `file` seeds, validated before anything is touched.
fn configured_library(file: &config::ConfigFile) -> Result<Option<LibraryConfig>> {
    file.library
        .as_ref()
        .map(|library| {
            LibraryConfig::resolve(
                library.path.clone(),
                library.name.as_deref(),
                library.language.as_deref(),
                library.country.as_deref(),
            )
        })
        .transpose()
}

async fn bind_configured_listener(port: u16) -> Result<TcpListener> {
    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    TcpListener::bind(addr)
        .await
        .with_context(|| format!("configured port {port} is already in use or unavailable"))
}

/// `serve --capture <output-path> --library <dir>`: syncs the library at
/// `library_path` and writes the provider capture to `output_path` instead
/// of serving.
#[derive(Clone, Debug, PartialEq, Eq)]
struct CaptureArgs {
    output_path: String,
    library_path: PathBuf,
}

async fn serve(
    capture: Option<CaptureArgs>,
    listener: TcpListener,
    tls: Option<routes::ServerTls>,
) -> Result<()> {
    let capture_mode = capture.is_some();
    let shutdown_token = services::shutdown::reset();
    let config = services::STATE.config();
    log_setting_overrides();
    harmony_http::set_default_user_agent(services::STATE.boot.get().build.user_agent());
    hls_init::initialize().await;
    services::transcoding::initialize().await;

    let db = services::STATE.db.get();
    let maintenance_shutdown = if capture_mode {
        None
    } else {
        Some(services::maintenance::spawn(db.clone()))
    };
    services::auth::ensure_default_user(&config).await?;
    {
        let mut db_write = services::STATE.db.write().await;
        lyra_db::server::ensure(&mut db_write)?;
        // What a previous run, or a migration, listed and didn't get to.
        services::covers::discard_listed_cover_files(&*db_write);
    }

    let plugin_runtime = plugin_bootstrap::initialize_harmony().await?;

    if let Some(capture) = capture {
        // sync_library dispatches handlers through the published runtime; publish first.
        plugin_bootstrap::exec_for_capture(plugin_runtime.clone()).await?;
        crate::plugins::STATE.publish_runtime(&crate::services::STATE.generation(), plugin_runtime);
        let library = services::libraries::prepare_capture_library(capture.library_path).await?;
        let library_db_id = library
            .db_id
            .ok_or_else(|| anyhow::anyhow!("capture library missing db_id"))?;
        return services::providers::run_capture(library_db_id, &capture.output_path).await;
    }

    // Capture runs end with the process, so only a serving server restarts a crashed runtime.
    let plugin_supervisor = plugins::supervisor::spawn(services::shutdown::token())?;
    services::catalog::index::warm();
    let core_api = routes::build_core_api();

    let app = routes::plugin_api::install(core_api.router, core_api.reserved).await?;
    let app = app.layer(axum::middleware::from_fn(routes::reingest_request_gate));

    let shutdown = Arc::new(Notify::new());
    let shutdown_bg = shutdown.clone();
    let config_for_bg = config.clone();
    let bg_handle = tokio::spawn(async move {
        // Starting plugins publishes the runtime and activates plugin routes,
        // which the library sync needs: it dispatches through the runtime.
        match crate::plugins::STATE
            .generation()
            .registries
            .start_plugins(plugin_runtime, services::shutdown::token())
            .await
        {
            Ok(plugins::lifecycle::PublishOutcome::ShuttingDown) => return,
            Ok(_) => {}
            Err(err) => {
                tracing::error!(error = %format!("{err:#}"), "plugin initialization failed");
                return;
            }
        }
        let update_checks = tokio::spawn(plugins::repositories::run_update_checks(
            services::shutdown::token(),
        ));

        if let Err(err) = services::libraries::prepare_configured_library(&config_for_bg).await {
            tracing::error!(error = %err, "configured library preparation failed");
        }

        services::providers::run_provider_sync_loop(shutdown_bg).await;
        log_task_failure("plugin update checks", update_checks.await);
    });

    let discovery = tokio::spawn(services::discovery::run(
        listener.local_addr()?.port(),
        services::shutdown::token(),
    ));

    services::auth::setup_code::issue().await?;
    routes::serve_app(app, config.as_ref(), listener, tls, shutdown_token).await?;

    tracing::info!("server stopped, running shutdown cleanup");
    services::shutdown::cancel();
    if let Some(ref maintenance_shutdown) = maintenance_shutdown {
        maintenance_shutdown.notify_one();
    }
    shutdown.notify_one();
    services::drain_library_syncs().await;
    services::metadata::mapping_admin::wait_for_reingest().await;
    stop_background_sync(bg_handle, BACKGROUND_SYNC_DRAIN_TIMEOUT).await;
    log_task_failure("local network discovery", discovery.await);
    // A restart in progress ends before the plugins it would start are torn down.
    log_task_failure("plugin supervisor", plugin_supervisor.await);

    services::hls::state::teardown_all_hls_jobs().await;
    plugin_bootstrap::teardown_loaded_plugins().await;

    if let Some(reason) = services::shutdown::failure() {
        anyhow::bail!("server stopped after a fatal error: {reason}");
    }
    Ok(())
}

/// How long shutdown waits for the background sync to stop on its own, at most through the
/// provider calls it is in. It stops at the next check; this bounds what no check interrupts.
const BACKGROUND_SYNC_DRAIN_TIMEOUT: Duration = Duration::from_secs(15);

/// Waits for the background sync, aborting it when it outlasts `timeout`.
async fn stop_background_sync(mut handle: tokio::task::JoinHandle<()>, timeout: Duration) {
    match tokio::time::timeout(timeout, &mut handle).await {
        Ok(result) => log_task_failure("background sync", result),
        Err(_) => {
            tracing::warn!("background sync still running at shutdown, aborting it");
            handle.abort();
            let _ = handle.await;
        }
    }
}

fn log_task_failure(task: &'static str, result: Result<(), tokio::task::JoinError>) {
    if let Err(err) = result {
        tracing::error!(task, error = %err, "server task failed");
    }
}

/// One line per setting that differs from its default, so an operator can
/// see at startup which values came from the database or `config.json`.
fn log_setting_overrides() {
    let settings = services::STATE.settings.get();
    for setting in settings
        .effective
        .iter()
        .filter(|setting| setting.source != SettingSource::Default)
    {
        tracing::info!(
            key = setting.definition.key,
            value = %setting.value,
            source = ?setting.source,
            locked = setting.locked,
            "server setting overrides default"
        );
    }
}

/// Log lines queued for stderr before new ones are dropped. The queue is allocated whole
/// up front, so tracing_appender's default of 128,000 lines would hold about 4 MiB for the
/// life of the process.
const LOG_QUEUE_LINES: usize = 8_192;

fn init_tracing() -> tracing_appender::non_blocking::WorkerGuard {
    // Non-blocking: a plugin warn-loop can't stall the scheduler on sync stderr.
    let (non_blocking, guard) = tracing_appender::non_blocking::NonBlockingBuilder::default()
        .buffered_lines_limit(LOG_QUEUE_LINES)
        .finish(std::io::stderr());
    // Tracing isn't up yet, and a bad filter mustn't stop the recovery commands either.
    let log = config::log_filter(std::env::var(tracing_subscriber::EnvFilter::DEFAULT_ENV))
        .unwrap_or_else(|error| {
            eprintln!("ignoring {error}; using the default log filter");
            config::LogFilter::default()
        });

    tracing_subscriber::registry()
        .with(log.filter)
        .with(routes::trace::raw_query_guard(&log.directives))
        .with(tracing_subscriber::fmt::layer().with_writer(non_blocking))
        .init();

    guard
}

/// Ids of the Luau definition sources the server renders, for `lyra-docgen`.
#[cfg(feature = "docgen")]
pub fn lyra_doc_source_ids() -> impl Iterator<Item = &'static str> {
    plugins::lyra_doc_source_ids()
}

/// Renders the Luau definitions for `id`, or `None` for an unknown id.
#[cfg(feature = "docgen")]
pub fn render_lyra_doc_source(id: &str) -> Result<Option<String>> {
    plugins::render_lyra_doc_source(id)
}

/// The REST API's OpenAPI document.
#[cfg(feature = "docgen")]
pub fn openapi_spec() -> impl serde::Serialize {
    routes::build_openapi_spec()
}

/// The WebSocket API's AsyncAPI document.
#[cfg(feature = "docgen")]
pub fn asyncapi_spec() -> impl serde::Serialize {
    let mut spec = services::remote::messages::WsApiSpec::asyncapi_spec();
    spec.info.version = env!("CARGO_PKG_VERSION").to_string();
    spec
}

/// Installs plugins from a Git repository into the plugins directory.
/// Disk-only: the next server start (or a runtime reload through the API)
/// loads them, so this works whether or not the server is running.
async fn run_plugins_add(build: BuildInfo, url: &str, git_ref: Option<&str>) -> Result<()> {
    let report = plugins::repositories::install_to_disk(
        url,
        git_ref,
        plugins::repositories::Selection::All,
        &build,
        &config::plugins_dir(),
    )
    .await
    .map_err(|err| anyhow::anyhow!("{err}"))?;

    for plugin in &report.installed {
        println!(
            "installed {} v{} ({})",
            plugin.id, plugin.version, plugin.commit
        );
        if !plugin.scopes.is_empty() {
            println!("  scopes: {}", plugin.scopes.join(", "));
        }
        if !plugin.hosts.is_empty() {
            println!(
                "  hosts: {}",
                plugins::scopes::describe_hosts(&plugin.hosts)
            );
        }
    }
    for held in &report.held {
        eprintln!("held {} v{}: {}", held.id, held.release.version, held.hold);
    }
    for failure in &report.failed {
        eprintln!("failed to install {}: {}", failure.id, failure.error);
    }
    let unmet = report.held.len() + report.failed.len();
    if unmet > 0 {
        anyhow::bail!("{unmet} plugin(s) were not installed");
    }

    println!("restart the server (or POST /api/plugins/reload) to load them");
    Ok(())
}

/// A persistent database opened for a CLI subcommand: the process lock is
/// held for as long as the value lives. Opens in `DbFile` regardless of the
/// configured kind, skips schema init, and refuses a database this version
/// would migrate or restamp.
struct CliDb {
    db: DbAny,
    path: std::path::PathBuf,
    _lock: Option<lyra_db::process_lock::DbProcessLock>,
}

/// `command` is the CLI command name (for example `db optimize`) used in
/// diagnostics; `verb` describes the action in "nothing to <verb>" errors.
fn open_cli_db(command: &'static str, verb: &str) -> Result<CliDb> {
    open_cli_db_at(&config::load()?.boot.db, command, verb)
}

fn open_cli_db_at(
    config: &lyra_db::bootstrap::DbConfig,
    command: &'static str,
    verb: &str,
) -> Result<CliDb> {
    if matches!(config.kind, lyra_db::bootstrap::DbKind::Memory) {
        anyhow::bail!(
            "nothing to {verb}: db kind is memory; configure DbKind::File or DbKind::Mmap to use this command"
        );
    }

    let path = config.path.clone();
    if !path.is_file() {
        anyhow::bail!("nothing to {verb}: no database file at {}", path.display());
    }

    let lock = lyra_db::process_lock::acquire(
        config,
        lyra_db::process_lock::LockMode::NonBlocking { command },
    )
    .map_err(config::storage::explain_db_open_error)?;
    let db = lyra_db::bootstrap::open(
        lyra_db::bootstrap::DbKind::File,
        path.to_string_lossy().as_ref(),
    )?;
    lyra_db::bootstrap::ensure_current(&db)?;
    Ok(CliDb {
        db,
        path,
        _lock: lock,
    })
}

/// Force-compact the DB from the CLI.
async fn run_db_optimize() -> Result<()> {
    let _tracing_guard = init_tracing();
    let CliDb {
        mut db,
        path: db_path,
        _lock,
    } = open_cli_db("db optimize", "optimize")?;
    tracing::info!(path = %db_path.display(), "optimizing db");

    // After the open: WAL recovery may have grown the file before optimize runs.
    let before_logical = db.size();
    let before_file = std::fs::metadata(&db_path)
        .with_context(|| {
            format!(
                "failed to read db metadata at {} after open",
                db_path.display()
            )
        })?
        .len();

    db.optimize_storage()
        .map_err(|err| anyhow::anyhow!("optimize_storage failed: {err}"))?;
    let after_logical = db.size();
    drop(db);
    let after_file = std::fs::metadata(&db_path)
        .with_context(|| {
            format!(
                "failed to read db metadata at {} after optimize",
                db_path.display()
            )
        })?
        .len();

    let reclaimed = before_file.saturating_sub(after_file);
    eprintln!("optimize_storage complete:");
    eprintln!("  logical bytes: {before_logical} -> {after_logical}");
    eprintln!("  file bytes:    {before_file} -> {after_file} (reclaimed {reclaimed})");

    Ok(())
}

/// Clears every stored server setting so a database whose entries no longer
/// validate can start again.
async fn run_settings_reset() -> Result<()> {
    let _tracing_guard = init_tracing();
    let mut cli = open_cli_db("settings reset", "reset")?;
    let removed = server_settings::reset_stored(&mut cli.db)?;

    if removed.is_empty() {
        eprintln!("no stored server settings to remove");
    } else {
        eprintln!("removed {} stored server setting(s):", removed.len());
        for key in removed {
            eprintln!("  {key}");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_background_sync_past_its_deadline_is_aborted() {
        let dropped = std::sync::Arc::new(());
        let held = dropped.clone();
        let sync = tokio::spawn(async move {
            let _held = held;
            std::future::pending::<()>().await;
        });

        super::stop_background_sync(sync, std::time::Duration::from_secs(1)).await;

        assert_eq!(std::sync::Arc::strong_count(&dropped), 1);
    }

    #[test]
    fn default_log_filter_shows_lyra_and_harmony_crates_at_info() {
        use tracing::Level;

        let log = config::LogFilter::default();
        let subscriber = tracing_subscriber::registry().with(log.filter);
        tracing::subscriber::with_default(subscriber, || {
            assert!(tracing::enabled!(target: "lyra_db::bootstrap", Level::INFO));
            assert!(!tracing::enabled!(target: "lyra_db::bootstrap", Level::DEBUG));
            assert!(tracing::enabled!(target: "lyra_server::plugins", Level::INFO));
            assert!(tracing::enabled!(target: "harmony::plugin", Level::INFO));
            assert!(tracing::enabled!(target: "harmony_core::scheduler", Level::INFO));
            assert!(tracing::enabled!(target: "tower_http::trace", Level::DEBUG));
            assert!(tracing::enabled!(target: "hyper::proto", Level::WARN));
            assert!(!tracing::enabled!(target: "hyper::proto", Level::INFO));
        });
    }

    #[test]
    fn missing_library_resolves_to_none() -> anyhow::Result<()> {
        assert!(configured_library(&config::ConfigFile::parse("{}")?)?.is_none());
        Ok(())
    }

    fn args(parts: &[&str]) -> Vec<String> {
        parts.iter().map(ToString::to_string).collect()
    }

    #[test]
    fn parse_serve_command_without_capture() {
        let parsed = parse_command_args(&args(&["serve"])).expect("parse serve command");
        assert_eq!(parsed, Command::Serve { capture: None });
    }

    #[test]
    fn parse_serve_command_with_capture() {
        let parsed = parse_command_args(&args(&[
            "serve",
            "--capture",
            "out.json",
            "--library",
            "/music",
        ]))
        .expect("parse serve capture command");
        assert_eq!(
            parsed,
            Command::Serve {
                capture: Some(CaptureArgs {
                    output_path: "out.json".to_string(),
                    library_path: PathBuf::from("/music"),
                }),
            }
        );
    }

    #[test]
    fn parse_serve_capture_requires_library_flag() {
        let err = parse_command_args(&args(&["serve", "--capture", "out.json"]))
            .expect_err("capture without library should fail");
        assert!(err.to_string().contains("--library"), "{err}");
    }

    #[test]
    fn parse_serve_capture_with_misplaced_library_flag_is_usage() {
        let err = parse_command_args(&args(&["serve", "--capture", "--library", "/music"]))
            .expect_err("misplaced flags should fail");
        assert!(!err.to_string().contains("requires"), "{err}");
    }

    #[test]
    fn parse_db_optimize_command() {
        let parsed = parse_command_args(&args(&["db", "optimize"])).expect("parse db optimize");
        assert_eq!(parsed, Command::Db(DbCommand::Optimize));
    }

    #[test]
    fn parse_settings_reset_command() {
        let parsed =
            parse_command_args(&args(&["settings", "reset"])).expect("parse settings reset");
        assert_eq!(parsed, Command::Settings(SettingsCommand::Reset));
        assert!(parse_command_args(&args(&["settings"])).is_err());
    }

    #[test]
    fn parse_plugins_add_command() {
        let parsed = parse_command_args(&args(&["plugins", "add", "https://github.com/o/r"]))
            .expect("parse plugins add");
        assert_eq!(
            parsed,
            Command::Plugins(PluginsCommand::Add {
                url: "https://github.com/o/r".to_string(),
                git_ref: None,
            })
        );
    }

    #[test]
    fn parse_plugins_add_command_with_ref() {
        let parsed = parse_command_args(&args(&[
            "plugins",
            "add",
            "https://github.com/o/r",
            "--ref",
            "v2",
        ]))
        .expect("parse plugins add with ref");
        assert_eq!(
            parsed,
            Command::Plugins(PluginsCommand::Add {
                url: "https://github.com/o/r".to_string(),
                git_ref: Some("v2".to_string()),
            })
        );
    }

    fn cli_config(dir: &std::path::Path) -> lyra_db::bootstrap::DbConfig {
        lyra_db::bootstrap::DbConfig {
            kind: lyra_db::bootstrap::DbKind::File,
            path: dir.join("lyra.db"),
        }
    }

    #[test]
    fn cli_opens_a_current_database() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = cli_config(dir.path());
        drop(lyra_db::bootstrap::create(&config)?);
        open_cli_db_at(&config, "settings reset", "reset")?;
        Ok(())
    }

    #[test]
    fn cli_refuses_a_database_that_is_not_current() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let config = cli_config(dir.path());
        let mut db = lyra_db::bootstrap::open(config.kind, config.path.to_string_lossy().as_ref())?;
        db.exec_mut(
            agdb::QueryBuilder::insert()
                .nodes()
                .aliases("tracks")
                .query(),
        )?;
        drop(db);
        let error = open_cli_db_at(&config, "settings reset", "reset")
            .err()
            .expect("an unstamped database should be refused");
        assert!(
            error
                .to_string()
                .starts_with("database has no Lyra version; "),
            "{error}"
        );

        let config = cli_config(&dir.path().join("empty"));
        std::fs::create_dir(dir.path().join("empty"))?;
        drop(lyra_db::bootstrap::open(
            config.kind,
            config.path.to_string_lossy().as_ref(),
        )?);
        let error = open_cli_db_at(&config, "settings reset", "reset")
            .err()
            .expect("an empty database should be refused");
        assert_eq!(error.to_string(), "database is empty");
        Ok(())
    }
}
