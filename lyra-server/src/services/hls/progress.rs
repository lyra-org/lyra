// This Source Code Form is subject to the terms of the Lyra Public License,
// v1.0. If a copy of the Lyra Public License was not distributed with this file,
// You can obtain one here:
// www.meshiplaw.com/lyra.

use lyra_transcode::HlsFile;
use tokio::time::Instant;

/// The files of a job its encode has completed. An encode completes them in order, so the
/// media segments are a prefix of the playlist's.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ReadySegments {
    init: bool,
    media: u64,
}

impl ReadySegments {
    pub(crate) fn contains(&self, file: HlsFile) -> bool {
        match file {
            HlsFile::Init => self.init,
            HlsFile::Segment(index) => index < self.media,
        }
    }

    /// Marks `file` complete, and with a media segment every segment before it.
    pub(crate) fn mark_ready(&mut self, file: HlsFile) {
        match file {
            HlsFile::Init => self.init = true,
            HlsFile::Segment(index) => self.media = self.media.max(index + 1),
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

/// What a job's encode has done so far, which segment requests wait on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HlsProgress {
    pub(crate) ready: ReadySegments,
    pub(crate) state: EncodeState,
    /// When the encode last completed a file it hadn't before.
    pub(crate) last_completed_at: Option<Instant>,
}

impl HlsProgress {
    pub(crate) fn running() -> Self {
        Self {
            ready: ReadySegments::default(),
            state: EncodeState::Running,
            last_completed_at: None,
        }
    }

    /// Takes `file` as completed at `now` while the encode runs, returning whether that is news.
    pub(crate) fn complete(&mut self, file: HlsFile, now: Instant) -> bool {
        let before = self.ready;
        if self.state == EncodeState::Running {
            self.ready.mark_ready(file);
        }
        let news = self.ready != before;
        if news {
            self.last_completed_at = Some(now);
        }
        news
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn marking_a_segment_ready_covers_the_segments_before_it() {
        let mut ready = ReadySegments::default();
        assert!(!ready.contains(HlsFile::Segment(0)));

        ready.mark_ready(HlsFile::Segment(2));
        assert!(ready.contains(HlsFile::Segment(0)));
        assert!(ready.contains(HlsFile::Segment(2)));
        assert!(!ready.contains(HlsFile::Segment(3)));
        assert!(!ready.contains(HlsFile::Init));

        ready.mark_ready(HlsFile::Segment(1));
        assert!(!ready.contains(HlsFile::Segment(3)));
        ready.mark_ready(HlsFile::Init);
        assert!(ready.contains(HlsFile::Init));
    }

    #[test]
    fn files_completed_once_the_encode_has_ended_are_not_taken() {
        let mut progress = HlsProgress::running();
        let completed_at = Instant::now();
        assert!(progress.complete(HlsFile::Segment(0), completed_at));
        assert!(!progress.complete(HlsFile::Segment(0), Instant::now()));
        assert_eq!(progress.last_completed_at, Some(completed_at));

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
            assert_eq!(progress.last_completed_at, Some(completed_at), "{state:?}");
        }
    }
}
