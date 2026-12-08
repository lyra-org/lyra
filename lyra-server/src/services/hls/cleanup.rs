// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::{
    collections::HashSet,
    io::ErrorKind,
    path::{
        Path as FsPath,
        PathBuf,
    },
    sync::atomic::{
        AtomicBool,
        Ordering,
    },
    time::{
        Duration,
        Instant,
    },
};
use tokio::{
    sync::Mutex,
    time::sleep,
};

use crate::services::STATE;

use super::state::{
    HLS_JOB_TEMP_DIR_PREFIX,
    HLS_JOBS,
    HlsJob,
    HlsJobKey,
    cleanup_hls_dir,
    detach_stale_hls_sessions,
    hls_registry_counts,
    teardown_hls_jobs,
};

const HLS_SESSION_TTL: Duration = Duration::from_secs(15 * 60);
const HLS_JOB_IDLE_GRACE: Duration = Duration::from_secs(30);
const HLS_CLEANUP_INTERVAL: Duration = Duration::from_secs(30);

/// Generation-owned HLS cleanup worker state: the started flag plus the
/// start lock that serializes worker spawn.
#[derive(Default)]
pub(crate) struct HlsCleanupState {
    worker_started: AtomicBool,
    start_lock: Mutex<()>,
}

pub(crate) fn reset_cleanup_worker_state() {
    crate::services::STATE
        .generation()
        .hls_cleanup
        .worker_started
        .store(false, Ordering::Release);
}

#[derive(Clone)]
struct HlsJobDiskSnapshot {
    job_key: HlsJobKey,
    dir_path: PathBuf,
    idle_since: Option<Instant>,
    has_active_sessions: bool,
}

#[derive(Clone)]
pub(crate) struct InactiveHlsJobUsage {
    pub(crate) job_key: HlsJobKey,
    pub(crate) idle_since: Instant,
    pub(crate) size_bytes: u64,
}

fn hls_temp_disk_budget_bytes() -> Option<u64> {
    STATE
        .config()
        .hls
        .temp_disk_budget_bytes
        .filter(|budget| *budget > 0)
}

fn hls_cleanup_startup_purge_enabled() -> bool {
    STATE.config().hls.cleanup_startup_purge
}

fn is_hls_temp_job_dir_name(name: &str) -> bool {
    name.starts_with(HLS_JOB_TEMP_DIR_PREFIX) && name.len() > HLS_JOB_TEMP_DIR_PREFIX.len()
}

/// Collects `(path, metadata)` pairs from a single directory level, logging
/// and skipping entries that vanish or fail.  Shared by orphan-purge and
/// disk-budget accounting so the read_dir/next_entry error handling lives in
/// one place.
async fn collect_dir_entries(dir: &FsPath, context: &str) -> Vec<(PathBuf, std::fs::Metadata)> {
    let mut entries = match tokio::fs::read_dir(dir).await {
        Ok(entries) => entries,
        Err(err) if err.kind() == ErrorKind::NotFound => return Vec::new(),
        Err(err) => {
            tracing::warn!(
                path = %dir.display(),
                error = %err,
                "failed to read directory for {context}"
            );
            return Vec::new();
        }
    };

    let mut result = Vec::new();
    loop {
        match entries.next_entry().await {
            Ok(Some(entry)) => {
                let entry_path = entry.path();
                match entry.metadata().await {
                    Ok(metadata) => result.push((entry_path, metadata)),
                    Err(err) if err.kind() == ErrorKind::NotFound => {}
                    Err(err) => {
                        tracing::warn!(
                            path = %entry_path.display(),
                            error = %err,
                            "failed to read entry metadata for {context}"
                        );
                    }
                }
            }
            Ok(None) => break,
            Err(err) => {
                tracing::warn!(
                    path = %dir.display(),
                    error = %err,
                    "failed to iterate directory for {context}"
                );
                break;
            }
        }
    }

    result
}

pub(crate) async fn purge_orphaned_hls_temp_dirs(
    root: &FsPath,
    active_job_dirs: &HashSet<PathBuf>,
) -> usize {
    let mut purged_dirs = 0usize;

    for (entry_path, metadata) in collect_dir_entries(root, "HLS startup purge").await {
        let Some(entry_name) = entry_path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        if !is_hls_temp_job_dir_name(entry_name) || active_job_dirs.contains(&entry_path) {
            continue;
        }
        if metadata.is_dir() {
            cleanup_hls_dir(&entry_path).await;
            purged_dirs = purged_dirs.saturating_add(1);
        }
    }

    purged_dirs
}

async fn cleanup_hls_startup_orphaned_dirs() {
    if !hls_cleanup_startup_purge_enabled() {
        return;
    }

    let active_job_dirs = {
        let jobs = HLS_JOBS.read().await;
        jobs.values()
            .map(|job| job.dir_path.clone())
            .collect::<HashSet<_>>()
    };

    let hls_dir = STATE.boot.get().hls_dir.clone();
    let purged_dirs = purge_orphaned_hls_temp_dirs(&hls_dir, &active_job_dirs).await;
    if purged_dirs > 0 {
        tracing::info!(
            purged_dirs,
            path = %hls_dir.display(),
            "purged orphaned HLS temp outputs on startup"
        );
    }
}

async fn hls_dir_size_bytes(dir_path: &FsPath) -> u64 {
    let mut total_bytes = 0u64;
    let mut stack = vec![dir_path.to_path_buf()];

    while let Some(path) = stack.pop() {
        for (entry_path, metadata) in collect_dir_entries(&path, "HLS disk budget accounting").await
        {
            if metadata.is_dir() {
                stack.push(entry_path);
            } else if metadata.is_file() {
                total_bytes = total_bytes.saturating_add(metadata.len());
            }
        }
    }

    total_bytes
}

pub(crate) fn pick_jobs_to_evict_for_budget(
    mut inactive_jobs: Vec<InactiveHlsJobUsage>,
    total_bytes: u64,
    budget_bytes: u64,
) -> Vec<InactiveHlsJobUsage> {
    if total_bytes <= budget_bytes {
        return Vec::new();
    }

    inactive_jobs.sort_by_key(|job| job.idle_since);

    let mut remaining_bytes = total_bytes;
    let mut selected = Vec::new();
    for job in inactive_jobs {
        if remaining_bytes <= budget_bytes {
            break;
        }

        remaining_bytes = remaining_bytes.saturating_sub(job.size_bytes);
        selected.push(job);
    }

    selected
}

pub(crate) async fn enforce_hls_temp_disk_budget_with_limit(budget_bytes: Option<u64>) {
    let Some(budget_bytes) = budget_bytes else {
        return;
    };

    let snapshots = {
        let jobs = HLS_JOBS.read().await;
        jobs.iter()
            .map(|(job_key, job)| HlsJobDiskSnapshot {
                job_key: job_key.clone(),
                dir_path: job.dir_path.clone(),
                idle_since: job.idle_since,
                has_active_sessions: !job.session_ids.is_empty(),
            })
            .collect::<Vec<_>>()
    };

    if snapshots.is_empty() {
        return;
    }

    let mut total_bytes = 0u64;
    let mut inactive_jobs = Vec::new();
    let now = Instant::now();

    for snapshot in snapshots {
        let size_bytes = hls_dir_size_bytes(&snapshot.dir_path).await;
        total_bytes = total_bytes.saturating_add(size_bytes);

        if !snapshot.has_active_sessions {
            inactive_jobs.push(InactiveHlsJobUsage {
                job_key: snapshot.job_key,
                idle_since: snapshot.idle_since.unwrap_or(now),
                size_bytes,
            });
        }
    }

    if total_bytes <= budget_bytes {
        return;
    }

    let eviction_candidates =
        pick_jobs_to_evict_for_budget(inactive_jobs, total_bytes, budget_bytes);
    if eviction_candidates.is_empty() {
        tracing::warn!(
            budget_bytes,
            total_bytes,
            "temp disk budget for HLS exceeded but no inactive jobs are available for eviction"
        );
        return;
    }

    let mut evicted_bytes = 0u64;
    let (evicted_job_count, teardown) = {
        let mut jobs = HLS_JOBS.write().await;
        let evicted_jobs = eviction_candidates
            .into_iter()
            .filter_map(|candidate| {
                jobs.get(&candidate.job_key)
                    .filter(|job| job.session_ids.is_empty())?;
                let job = jobs.remove(&candidate.job_key)?;
                evicted_bytes = evicted_bytes.saturating_add(candidate.size_bytes);
                Some(job)
            })
            .collect::<Vec<_>>();
        (evicted_jobs.len(), teardown_hls_jobs(evicted_jobs))
    };
    teardown.await;

    if evicted_job_count == 0 {
        tracing::warn!(
            budget_bytes,
            total_bytes,
            "temp disk budget for HLS exceeded but inactive eviction candidates became active"
        );
        return;
    }

    let remaining_bytes = total_bytes.saturating_sub(evicted_bytes);
    let (active_jobs, active_sessions) = hls_registry_counts().await;
    if remaining_bytes > budget_bytes {
        tracing::warn!(
            budget_bytes,
            total_bytes,
            evicted_bytes,
            evicted_job_count,
            remaining_bytes,
            active_jobs,
            active_sessions,
            "temp disk budget for HLS still exceeded after evicting inactive outputs"
        );
    } else {
        tracing::info!(
            budget_bytes,
            total_bytes,
            evicted_bytes,
            evicted_job_count,
            remaining_bytes,
            active_jobs,
            active_sessions,
            "evicted inactive HLS outputs to enforce temp disk budget"
        );
    }
}

async fn enforce_hls_temp_disk_budget() {
    enforce_hls_temp_disk_budget_with_limit(hls_temp_disk_budget_bytes()).await;
}

async fn cleanup_idle_hls_jobs(now: Instant) {
    let is_idle = |job: &HlsJob| {
        job.session_ids.is_empty()
            && job
                .idle_since
                .is_some_and(|idle_since| now.duration_since(idle_since) >= HLS_JOB_IDLE_GRACE)
    };
    // Measured while the jobs are still registered: a job held out of the registry across an
    // await is one the server's shutdown could miss.
    let candidates = {
        let jobs = HLS_JOBS.read().await;
        jobs.iter()
            .filter(|(_, job)| is_idle(job))
            .map(|(job_key, job)| (job_key.clone(), job.dir_path.clone()))
            .collect::<Vec<_>>()
    };
    if candidates.is_empty() {
        return;
    }
    let mut sized = Vec::with_capacity(candidates.len());
    for (job_key, dir_path) in candidates {
        sized.push((job_key, hls_dir_size_bytes(&dir_path).await));
    }

    let mut reclaimed_bytes = 0u64;
    let (removed_jobs, teardown) = {
        let mut jobs = HLS_JOBS.write().await;
        let idle_jobs = sized
            .into_iter()
            .filter_map(|(job_key, size_bytes)| {
                jobs.get(&job_key).filter(|job| is_idle(job))?;
                let job = jobs.remove(&job_key)?;
                reclaimed_bytes = reclaimed_bytes.saturating_add(size_bytes);
                Some(job)
            })
            .collect::<Vec<_>>();
        (idle_jobs.len(), teardown_hls_jobs(idle_jobs))
    };
    teardown.await;

    if removed_jobs > 0 {
        let (active_jobs, active_sessions) = hls_registry_counts().await;
        tracing::info!(
            removed_jobs,
            reclaimed_bytes,
            active_jobs,
            active_sessions,
            "cleaned up idle HLS jobs"
        );
    }
}

pub(crate) async fn cleanup_stale_hls_sessions() {
    let now = Instant::now();
    detach_stale_hls_sessions(now, HLS_SESSION_TTL).await;
    cleanup_idle_hls_jobs(now).await;
    enforce_hls_temp_disk_budget().await;
}

pub(crate) async fn ensure_hls_cleanup_worker_started() {
    let generation = crate::services::STATE.generation();
    let state = &generation.hls_cleanup;
    if state.worker_started.load(Ordering::Acquire) {
        return;
    }

    let _start_guard = state.start_lock.lock().await;
    if state.worker_started.load(Ordering::Acquire) {
        return;
    }

    cleanup_hls_startup_orphaned_dirs().await;

    tokio::spawn(async {
        loop {
            // Its own task, so a pass that panics leaves the next one to run.
            if let Err(err) = tokio::spawn(cleanup_stale_hls_sessions()).await {
                tracing::error!(error = %err, "HLS cleanup pass failed");
            }
            sleep(HLS_CLEANUP_INTERVAL).await;
        }
    });

    state.worker_started.store(true, Ordering::Release);
}

#[cfg(test)]
mod tests {
    use super::super::codec::{
        HlsCodecProfile,
        HlsOutputConfig,
    };
    use super::super::state::{
        HLS_SESSIONS,
        HlsJobKey,
        test_helpers::*,
    };
    use super::*;
    use crate::services::delivery::decision::RateControl;
    use lyra_transcode::AudioCodec;
    use std::time::{
        Duration,
        Instant,
        SystemTime,
        UNIX_EPOCH,
    };

    #[test]
    fn pick_jobs_to_evict_for_budget_prefers_oldest_inactive_jobs() {
        let profile = HlsCodecProfile::from_requested(Some(AudioCodec::Aac)).expect("aac profile");

        let oldest_key = HlsJobKey::new(
            "track-pub-1".to_string(),
            crate::services::playback_sources::SourceVersion::fixed("source-pub-1001"),
            None,
            None,
            HlsOutputConfig::new(
                profile,
                Some(RateControl::TargetBitrate { bitrate_kbps: 192 }),
                None,
                None,
            ),
        );
        let middle_key = HlsJobKey::new(
            "track-pub-2".to_string(),
            crate::services::playback_sources::SourceVersion::fixed("source-pub-1002"),
            None,
            None,
            HlsOutputConfig::new(
                profile,
                Some(RateControl::TargetBitrate { bitrate_kbps: 192 }),
                None,
                None,
            ),
        );
        let newest_key = HlsJobKey::new(
            "track-pub-3".to_string(),
            crate::services::playback_sources::SourceVersion::fixed("source-pub-1003"),
            None,
            None,
            HlsOutputConfig::new(
                profile,
                Some(RateControl::TargetBitrate { bitrate_kbps: 192 }),
                None,
                None,
            ),
        );

        let now = Instant::now();
        let selected = pick_jobs_to_evict_for_budget(
            vec![
                InactiveHlsJobUsage {
                    job_key: newest_key.clone(),
                    idle_since: now - Duration::from_secs(10),
                    size_bytes: 20,
                },
                InactiveHlsJobUsage {
                    job_key: oldest_key.clone(),
                    idle_since: now - Duration::from_secs(45),
                    size_bytes: 45,
                },
                InactiveHlsJobUsage {
                    job_key: middle_key.clone(),
                    idle_since: now - Duration::from_secs(25),
                    size_bytes: 30,
                },
            ],
            95,
            25,
        );

        let selected_keys = selected
            .into_iter()
            .map(|usage| usage.job_key)
            .collect::<Vec<_>>();

        assert_eq!(selected_keys, vec![oldest_key, middle_key]);
    }

    #[tokio::test]
    async fn cleanup_stale_hls_sessions_detaches_expired_session_and_marks_job_idle() {
        let _guard = crate::services::testing::runtime_test_lock().await;
        crate::services::testing::init_default_test_state().expect("init test state");
        reset_hls_state_for_test().await;

        let track_public_id = "track-pub-333".to_string();
        let session_id = "stale-session".to_string();
        let test_dir = unique_test_dir("lyra-hls-cleanup-stale-session-test");
        tokio::fs::create_dir_all(&test_dir)
            .await
            .expect("test dir created");

        let profile = HlsCodecProfile::from_requested(Some(AudioCodec::Aac)).expect("aac profile");
        let job_key = HlsJobKey::new(
            track_public_id.clone(),
            crate::services::playback_sources::SourceVersion::fixed("source-pub-3331"),
            None,
            None,
            HlsOutputConfig::new(
                profile,
                Some(RateControl::TargetBitrate { bitrate_kbps: 192 }),
                None,
                None,
            ),
        );
        let mut job = build_test_job(test_dir.clone());
        job.session_ids.insert(session_id.clone());
        {
            let mut jobs = HLS_JOBS.write().await;
            jobs.insert(job_key.clone(), job);
        }
        {
            let mut sessions = HLS_SESSIONS.write().await;
            let mut session = test_session(job_key.clone(), 1);
            session.activity = super::super::state::SessionActivity::since(
                Instant::now() - HLS_SESSION_TTL - Duration::from_secs(1),
            );
            sessions.insert(session_id.clone(), session);
        }

        cleanup_stale_hls_sessions().await;

        assert!(
            HLS_SESSIONS.read().await.get(&session_id).is_none(),
            "stale session should be removed"
        );
        let jobs = HLS_JOBS.read().await;
        let job_after = jobs
            .get(&job_key)
            .expect("job should remain for idle-grace handling");
        assert!(
            job_after.session_ids.is_empty(),
            "stale session should detach from job"
        );
        assert!(
            job_after.idle_since.is_some(),
            "job should be marked idle after stale detach"
        );
        drop(jobs);

        reset_hls_state_for_test().await;
    }

    /// A request waiting on a session keeps it, and with it its job, from session cleanup and
    /// from disk-budget eviction, however long it waits.
    #[tokio::test]
    async fn a_session_in_use_is_kept_with_its_job() {
        let _guard = crate::services::testing::runtime_test_lock().await;
        reset_hls_state_for_test().await;

        let test_dir = unique_test_dir("lyra-hls-session-in-use-test");
        tokio::fs::create_dir_all(&test_dir)
            .await
            .expect("test dir created");
        tokio::fs::write(test_dir.join("segment-00000.ts"), vec![0u8; 64])
            .await
            .expect("segment written");
        let profile = HlsCodecProfile::from_requested(Some(AudioCodec::Aac)).expect("aac profile");
        let job_key = HlsJobKey::new(
            "track-pub-334".to_string(),
            crate::services::playback_sources::SourceVersion::fixed("source-pub-3341"),
            None,
            None,
            HlsOutputConfig::new(profile, None, None, None),
        );
        let mut job = build_test_job(test_dir.clone());
        job.session_ids.insert("waiting-session".to_string());
        HLS_JOBS.write().await.insert(job_key.clone(), job);
        let session = test_session(job_key.clone(), 1);
        let in_use = session.activity.begin_use();
        HLS_SESSIONS
            .write()
            .await
            .insert("waiting-session".to_string(), session);

        let later = Instant::now() + HLS_SESSION_TTL + Duration::from_secs(1);
        detach_stale_hls_sessions(later, HLS_SESSION_TTL).await;
        cleanup_idle_hls_jobs(later + HLS_JOB_IDLE_GRACE).await;
        enforce_hls_temp_disk_budget_with_limit(Some(1)).await;
        assert!(HLS_SESSIONS.read().await.contains_key("waiting-session"));
        assert!(
            HLS_JOBS.read().await[&job_key]
                .session_ids
                .contains("waiting-session")
        );

        let activity =
            std::sync::Arc::clone(&HLS_SESSIONS.read().await["waiting-session"].activity);
        let ending = Instant::now();
        drop(in_use);
        assert!(
            activity.last_access() >= ending,
            "the request's end counts as an access"
        );
        detach_stale_hls_sessions(activity.last_access() + HLS_SESSION_TTL, HLS_SESSION_TTL).await;
        assert!(!HLS_SESSIONS.read().await.contains_key("waiting-session"));

        reset_hls_state_for_test().await;
    }

    #[tokio::test]
    async fn enforce_hls_temp_disk_budget_evicts_oldest_inactive_job() {
        let _guard = crate::services::testing::runtime_test_lock().await;
        reset_hls_state_for_test().await;

        let older_dir = unique_test_dir("lyra-hls-budget-older");
        let newer_dir = unique_test_dir("lyra-hls-budget-newer");
        tokio::fs::create_dir_all(&older_dir)
            .await
            .expect("older dir created");
        tokio::fs::create_dir_all(&newer_dir)
            .await
            .expect("newer dir created");
        tokio::fs::write(older_dir.join("segment-00001.ts"), vec![0u8; 40])
            .await
            .expect("older file written");
        tokio::fs::write(newer_dir.join("segment-00001.ts"), vec![0u8; 20])
            .await
            .expect("newer file written");

        let profile = HlsCodecProfile::from_requested(Some(AudioCodec::Aac)).expect("aac profile");
        let older_key = HlsJobKey::new(
            "track-pub-901".to_string(),
            crate::services::playback_sources::SourceVersion::fixed("source-pub-9011"),
            None,
            None,
            HlsOutputConfig::new(
                profile,
                Some(RateControl::TargetBitrate { bitrate_kbps: 192 }),
                None,
                None,
            ),
        );
        let newer_key = HlsJobKey::new(
            "track-pub-902".to_string(),
            crate::services::playback_sources::SourceVersion::fixed("source-pub-9021"),
            None,
            None,
            HlsOutputConfig::new(
                profile,
                Some(RateControl::TargetBitrate { bitrate_kbps: 192 }),
                None,
                None,
            ),
        );

        let mut older_job = build_test_job(older_dir.clone());
        older_job.idle_since = Some(Instant::now() - Duration::from_secs(50));
        let mut newer_job = build_test_job(newer_dir.clone());
        newer_job.idle_since = Some(Instant::now() - Duration::from_secs(10));

        {
            let mut jobs = HLS_JOBS.write().await;
            jobs.insert(older_key.clone(), older_job);
            jobs.insert(newer_key.clone(), newer_job);
        }

        enforce_hls_temp_disk_budget_with_limit(Some(30)).await;

        let jobs = HLS_JOBS.read().await;
        assert!(
            !jobs.contains_key(&older_key),
            "oldest inactive job should be evicted first"
        );
        assert!(
            jobs.contains_key(&newer_key),
            "newer inactive job should remain"
        );
        drop(jobs);

        assert!(tokio::fs::metadata(&older_dir).await.is_err());
        assert!(tokio::fs::metadata(&newer_dir).await.is_ok());

        reset_hls_state_for_test().await;
    }

    #[tokio::test]
    async fn purge_orphaned_hls_temp_dirs_removes_only_managed_inactive_dirs() {
        let test_root = std::env::temp_dir().join(format!(
            "lyra-hls-startup-purge-test-{}",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("valid timestamp")
                .as_nanos()
        ));
        tokio::fs::create_dir_all(&test_root)
            .await
            .expect("test root created");

        let orphan_dir = test_root.join("lyra-hls-job-1-orphan");
        let active_dir = test_root.join("lyra-hls-job-1-active");
        let unmanaged_dir = test_root.join("not-hls-job-dir");

        tokio::fs::create_dir_all(&orphan_dir)
            .await
            .expect("orphan dir created");
        tokio::fs::create_dir_all(&active_dir)
            .await
            .expect("active dir created");
        tokio::fs::create_dir_all(&unmanaged_dir)
            .await
            .expect("unmanaged dir created");

        tokio::fs::write(orphan_dir.join("segment-00001.ts"), b"x")
            .await
            .expect("orphan file created");
        tokio::fs::write(active_dir.join("segment-00001.ts"), b"x")
            .await
            .expect("active file created");
        tokio::fs::write(unmanaged_dir.join("tmp.txt"), b"x")
            .await
            .expect("unmanaged file created");

        let mut active_job_dirs = std::collections::HashSet::new();
        active_job_dirs.insert(active_dir.clone());

        purge_orphaned_hls_temp_dirs(&test_root, &active_job_dirs).await;

        assert!(tokio::fs::metadata(&orphan_dir).await.is_err());
        assert!(tokio::fs::metadata(&active_dir).await.is_ok());
        assert!(tokio::fs::metadata(&unmanaged_dir).await.is_ok());

        let _ = tokio::fs::remove_dir_all(&test_root).await;
    }
}
