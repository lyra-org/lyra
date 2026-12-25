// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use std::collections::HashSet;

use lyra_transcode::HlsFile;
use tokio::time::Instant;

/// The files of a job completed, by whichever of its encodes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct ReadySegments {
    init: bool,
    media: HashSet<u64>,
}

impl ReadySegments {
    pub(crate) fn contains(&self, file: HlsFile) -> bool {
        match file {
            HlsFile::Init => self.init,
            HlsFile::Segment(index) => self.media.contains(&index),
        }
    }

    /// Whether every segment of a playlist of `segments` is.
    pub(crate) fn contains_all(&self, segments: u64) -> bool {
        self.media.len() as u64 >= segments
    }

    pub(crate) fn mark_ready(&mut self, file: HlsFile) {
        match file {
            HlsFile::Init => self.init = true,
            HlsFile::Segment(index) => {
                self.media.insert(index);
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum EncodeState {
    Running,
    /// The encode ended and completed every segment it will.
    Finished,
    /// The encode failed, stalled or was cut short; it completes no more segments.
    Failed,
    /// The job left the registry and its files are being removed.
    TornDown,
}

/// What a job's encodes, one at a time, have done so far, which segment requests wait on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HlsProgress {
    pub(crate) ready: ReadySegments,
    pub(crate) state: EncodeState,
    /// When the encode last completed a file, or went on after a pause.
    pub(crate) last_active_at: Option<Instant>,
    /// Whether the encode holds back until a listener or a transcoding permit lets it go on.
    pub(crate) paused: bool,
    /// Whether the source's file was no longer the one the rendition is of when an encode opened
    /// it, which failed the job.
    pub(crate) source_changed: bool,
}

impl HlsProgress {
    pub(crate) fn running() -> Self {
        Self {
            ready: ReadySegments::default(),
            state: EncodeState::Running,
            last_active_at: None,
            paused: false,
            source_changed: false,
        }
    }

    /// Takes `file` as completed at `now` while the encode runs, returning whether that is news:
    /// not of a file an encode before it completed.
    pub(crate) fn complete(&mut self, file: HlsFile, now: Instant) -> bool {
        if self.state != EncodeState::Running {
            return false;
        }
        self.last_active_at = Some(now);
        let news = !self.ready.contains(file);
        self.ready.mark_ready(file);
        news
    }

    pub(crate) fn pause(&mut self) {
        self.paused = true;
    }

    pub(crate) fn resume(&mut self, now: Instant) {
        self.paused = false;
        self.last_active_at = Some(now);
    }

    /// Notes that another encode of the job is about to start.
    pub(crate) fn start_over(&mut self) {
        self.paused = false;
        self.last_active_at = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn files_are_ready_one_by_one() {
        let mut ready = ReadySegments::default();
        ready.mark_ready(HlsFile::Segment(2));
        assert!(ready.contains(HlsFile::Segment(2)));
        assert!(!ready.contains(HlsFile::Segment(1)));
        assert!(!ready.contains(HlsFile::Init));

        ready.mark_ready(HlsFile::Init);
        assert!(ready.contains(HlsFile::Init));
        ready.mark_ready(HlsFile::Segment(0));
        assert!(!ready.contains_all(3));
        ready.mark_ready(HlsFile::Segment(1));
        assert!(ready.contains_all(3));
    }

    #[test]
    fn files_completed_once_the_encode_has_ended_are_not_taken() {
        let mut progress = HlsProgress::running();
        assert!(progress.complete(HlsFile::Segment(0), Instant::now()));
        // Completed again, it is no news, and shows that the encode is at work.
        let completed_at = Instant::now();
        assert!(!progress.complete(HlsFile::Segment(0), completed_at));
        assert_eq!(progress.last_active_at, Some(completed_at));

        for state in [
            EncodeState::Finished,
            EncodeState::Failed,
            EncodeState::TornDown,
        ] {
            progress.state = state;
            assert!(
                !progress.complete(HlsFile::Segment(1), Instant::now()),
                "{state:?}"
            );
            assert!(!progress.ready.contains(HlsFile::Segment(1)), "{state:?}");
            assert_eq!(progress.last_active_at, Some(completed_at), "{state:?}");
        }
    }
}
