// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use anyhow::Result;
use std::{
    ffi::OsString,
    path::PathBuf,
};

mod boot;
mod file;
mod log;
pub(crate) mod storage;

pub(crate) use boot::{
    BootConfig,
    BootEnv,
};
pub(crate) use file::ConfigFile;
pub(crate) use log::{
    LogFilter,
    log_filter,
};

const LYRA_PLUGINS_DIR_ENV: &str = "LYRA_PLUGINS_DIR";

fn non_empty_path(raw: Option<OsString>) -> Option<PathBuf> {
    raw.map(PathBuf::from)
        .filter(|path| !path.as_os_str().is_empty())
}

/// Where plugins are installed and discovered: `LYRA_PLUGINS_DIR`, else `plugins`.
pub(crate) fn plugins_dir() -> PathBuf {
    non_empty_path(std::env::var_os(LYRA_PLUGINS_DIR_ENV))
        .unwrap_or_else(|| PathBuf::from("plugins"))
}

/// The host name the operating system reports, or an empty one where it reports none.
#[cfg(unix)]
pub(crate) fn host_name() -> String {
    rustix::system::uname()
        .nodename()
        .to_string_lossy()
        .into_owned()
}

#[cfg(windows)]
pub(crate) fn host_name() -> String {
    std::env::var("COMPUTERNAME").unwrap_or_default()
}

#[cfg(not(any(unix, windows)))]
pub(crate) fn host_name() -> String {
    String::new()
}

/// Everything read at startup: the boot values plus the file they came from.
/// The runtime config is resolved later, once the database is open.
pub(crate) struct LoadedConfig {
    pub(crate) boot: BootConfig,
    pub(crate) file: ConfigFile,
}

/// Locates and parses the config file and resolves boot values. Touches no
/// directories; the serving path creates them via
/// [`BootConfig::ensure_directories`].
pub(crate) fn load() -> Result<LoadedConfig> {
    let file = ConfigFile::load()?.unwrap_or_default();
    let boot = BootConfig::resolve(&file, BootEnv::from_process())?;
    Ok(LoadedConfig { boot, file })
}

#[cfg(test)]
pub(super) fn temp_dir(label: &str) -> std::io::Result<tempfile::TempDir> {
    tempfile::Builder::new()
        .prefix(&format!("lyra-{label}-"))
        .tempdir()
}
