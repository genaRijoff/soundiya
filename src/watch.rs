//! How much of a YouTube track was heard, for the account's watch history (`ytwatch on`).

use std::time::Duration;

/// A track heard for less than this is not told of.
const WATCHED_AFTER_MS: u64 = 30_000;

/// What to tell YouTube of: `heard_ms` of the video were heard, up to `position_ms` in it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Watch {
    pub video: String,
    pub heard_ms: u64,
    pub position_ms: u64,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Tell {
    /// Heard long enough to count as watched.
    Begun(Watch),
    /// Another track, or none, came after a video told of.
    Over(Watch),
}

/// Counts by the clock while the music plays, so a seek is not taken for listening. The same
/// video again (on repeat, or a seek back) is one watch.
#[derive(Default)]
pub struct Heard {
    now: Option<Watch>,
    told: bool,
}

impl Heard {
    /// `video` is the current track's, `passed` the time since the last call.
    pub fn tick(
        &mut self,
        video: Option<&str>,
        playing: bool,
        position_ms: u64,
        passed: Duration,
    ) -> Option<Tell> {
        if self.now.as_ref().map(|w| w.video.as_str()) != video {
            let before = self.now.take();
            self.now = video.map(|video| Watch {
                video: video.to_owned(),
                heard_ms: 0,
                position_ms: 0,
            });
            return std::mem::take(&mut self.told)
                .then_some(before)
                .flatten()
                .map(Tell::Over);
        }
        let watch = self.now.as_mut().filter(|_| playing)?;
        watch.heard_ms += passed.as_millis().min(1000) as u64;
        watch.position_ms = position_ms;
        if self.told || watch.heard_ms < WATCHED_AFTER_MS {
            return None;
        }
        self.told = true;
        Some(Tell::Begun(watch.clone()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const TICK: Duration = Duration::from_millis(250);

    /// Plays `seconds` of `video` from `from` seconds in; what was to be told on the way.
    fn play(heard: &mut Heard, video: &str, from: u64, seconds: u64) -> Vec<Tell> {
        (0..=seconds * 4)
            .filter_map(|i| heard.tick(Some(video), true, from * 1000 + i * 250, TICK))
            .collect()
    }

    #[test]
    fn a_video_is_told_of_after_half_a_minute_and_once_more_when_it_is_over() {
        let mut heard = Heard::default();
        let begun = play(&mut heard, "aaaaaaaaaaa", 0, 60);
        assert_eq!(
            begun,
            [Tell::Begun(Watch {
                video: "aaaaaaaaaaa".into(),
                heard_ms: 30_000,
                position_ms: 30_000
            })]
        );
        assert_eq!(
            heard.tick(None, false, 0, TICK),
            Some(Tell::Over(Watch {
                video: "aaaaaaaaaaa".into(),
                heard_ms: 60_000,
                position_ms: 60_000
            }))
        );
        assert_eq!(heard.tick(None, false, 0, TICK), None);
    }

    #[test]
    fn a_seek_a_pause_and_a_short_listen_do_not_count() {
        let mut heard = Heard::default();
        assert!(play(&mut heard, "aaaaaaaaaaa", 0, 10).is_empty());
        // Ten minutes further: still ten seconds heard.
        assert!(play(&mut heard, "aaaaaaaaaaa", 600, 10).is_empty());
        for _ in 0..1000 {
            assert_eq!(heard.tick(Some("aaaaaaaaaaa"), false, 610_000, TICK), None);
        }
        // Another track: the first one was never told of, so nothing to end.
        assert!(play(&mut heard, "bbbbbbbbbbb", 0, 20).is_empty());
        // A clock that jumped (the speaker slept) is not an hour of listening.
        assert_eq!(
            heard.tick(Some("bbbbbbbbbbb"), true, 20_000, Duration::from_secs(3600)),
            None
        );
    }

    #[test]
    fn the_same_video_on_repeat_is_one_watch() {
        let mut heard = Heard::default();
        assert_eq!(play(&mut heard, "aaaaaaaaaaa", 0, 40).len(), 1);
        assert!(play(&mut heard, "aaaaaaaaaaa", 0, 40).is_empty());
        assert!(
            matches!(heard.tick(Some("bbbbbbbbbbb"), true, 0, TICK), Some(Tell::Over(w)) if w.heard_ms > 79_000)
        );
    }
}
