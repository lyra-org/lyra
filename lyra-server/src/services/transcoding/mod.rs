// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

//! Progressive transcodes: the encodes behind streamed and downloaded audio, and the short-lived
//! on-disk cache they write into.

pub(crate) mod cache;
pub(crate) mod capacity;
#[cfg(test)]
pub(crate) mod testing;

/// Fails when the FFmpeg this process links lacks an encoder a delivery can ask for.
pub(crate) fn check_encoders() -> anyhow::Result<()> {
    let missing = lyra_ffmpeg::missing_encoders();
    anyhow::ensure!(
        missing.is_empty(),
        "FFmpeg lacks audio encoders Lyra encodes with: {}",
        missing.join(", ")
    );
    Ok(())
}

/// Empties the transcode cache directory left by a previous run and starts the sweeper for the
/// current generation's cache.
pub(crate) async fn initialize() {
    let dir = crate::services::STATE
        .boot
        .get()
        .transcode_cache_dir
        .clone();
    match tokio::fs::remove_dir_all(&dir).await {
        Ok(()) => tracing::info!(path = %dir.display(), "emptied the transcode cache"),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => tracing::warn!(
            path = %dir.display(),
            error = %err,
            "failed to empty the transcode cache"
        ),
    }
    cache::spawn_sweeper(&crate::services::STATE.generation().transcode_cache);
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn startup_empties_the_cache_directory() -> anyhow::Result<()> {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state()?;
        let dir = crate::services::STATE
            .boot
            .get()
            .transcode_cache_dir
            .clone();
        std::fs::create_dir_all(&dir)?;
        std::fs::write(dir.join("leftover-1.part"), b"partial")?;
        std::fs::write(dir.join("leftover.mp3"), b"finished")?;

        super::initialize().await;

        assert!(!dir.exists());
        Ok(())
    }
}
