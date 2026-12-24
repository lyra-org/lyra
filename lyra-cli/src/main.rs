// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> anyhow::Result<()> {
    // mimalloc otherwise purges freed memory only from later allocations, which an idle server
    // does not make. Options are plain globals, so this runs before any other thread exists.
    mimalloc::option_set(mimalloc::sys::mi_option_purge_delay, 0);
    // The image sets the commit when it runs, so commits that differ only elsewhere share a binary.
    let commit_hash =
        std::env::var("LYRA_GIT_HASH").unwrap_or_else(|_| env!("LYRA_GIT_HASH").to_string());
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(lyra_server::run(lyra_server::BuildInfo { commit_hash }))
}
