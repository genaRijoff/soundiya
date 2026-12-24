//! «Моя волна» of Yandex Music: the kind of music asked for, and how the queue goes on without
//! an end. The requests themselves are in `yandex`.
use std::{
    path::Path,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const FILE: &str = "yandex-wave.json";
/// The next tracks are asked for when fewer than this many are left.
const AHEAD: usize = 3;
/// After an answer without new tracks: the pause while music still plays, and once it ran out.
const PAUSE: Duration = Duration::from_secs(60);
const PAUSE_DRY: Duration = Duration::from_secs(15);
/// Tries in a row, once the music ran out, before the wave is given up.
const MAX_MISSES: u32 = 8;

const DIVERSITY: [&str; 4] = ["default", "favorite", "discover", "popular"];
const MOOD: [&str; 5] = ["all", "active", "fun", "calm", "sad"];
const LANGUAGE: [&str; 3] = ["any", "russian", "not-russian"];

/// What the wave plays, as in the app: its character, mood and language.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct Settings {
    pub diversity: &'static str,
    pub mood: &'static str,
    pub language: &'static str,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            diversity: DIVERSITY[0],
            mood: MOOD[0],
            language: LANGUAGE[0],
        }
    }
}

impl Settings {
    fn of(diversity: &str, mood: &str, language: &str) -> Option<Self> {
        let known = |all: &[&'static str], word: &str| all.iter().copied().find(|w| *w == word);
        Some(Self {
            diversity: known(&DIVERSITY, diversity)?,
            mood: known(&MOOD, mood)?,
            language: known(&LANGUAGE, language)?,
        })
    }

    /// `favorite calm any`: the character, the mood and the language.
    pub fn read(argument: &str) -> Option<Self> {
        let words: Vec<&str> = argument.split_whitespace().collect();
        match words[..] {
            [diversity, mood, language] => Self::of(diversity, mood, language),
            _ => None,
        }
    }

    pub fn load(state_dir: &Path) -> Self {
        let kept = std::fs::read(state_dir.join(FILE)).unwrap_or_default();
        let kept: serde_json::Value = serde_json::from_slice(&kept).unwrap_or_default();
        let word = |name: &str| kept[name].as_str().unwrap_or_default();
        Self::of(word("diversity"), word("mood"), word("language")).unwrap_or_default()
    }

    pub fn save(&self, state_dir: &Path) -> Result<(), String> {
        let failed = |e: std::io::Error| format!("{FILE}: {e}");
        let temporary = state_dir.join(format!(".{FILE}.tmp"));
        let text = serde_json::to_vec(self).map_err(|e| e.to_string())?;
        std::fs::write(&temporary, text).map_err(failed)?;
        std::fs::rename(&temporary, state_dir.join(FILE)).map_err(failed)
    }

    /// What a session of the wave grows from; a setting left at "any" is not named.
    pub fn seeds(&self) -> Vec<String> {
        let mut seeds = vec!["user:onyourwave".to_owned()];
        for (name, word, any) in [
            ("settingDiversity", self.diversity, DIVERSITY[0]),
            ("settingMoodEnergy", self.mood, MOOD[0]),
            ("settingLanguage", self.language, LANGUAGE[0]),
        ] {
            if word != any {
                seeds.push(format!("{name}:{word}"));
            }
        }
        seeds
    }
}

/// How the queue of the wave is kept going.
#[derive(Default)]
pub struct Endless {
    /// The queue is the wave.
    on: bool,
    /// The request for a queue that will be the wave.
    request: u64,
    /// The latest request for more tracks; an answer to an earlier one is dropped.
    turn: u64,
    asking: bool,
    not_before: Option<Instant>,
    misses: u32,
    /// The queue ran out before new tracks came: they start as soon as they do.
    dry: bool,
}

impl Endless {
    pub fn on(&self) -> bool {
        self.on
    }
    pub fn dry(&self) -> bool {
        self.dry
    }
    /// The wave was asked for with this request.
    pub fn wanted(&mut self, request: u64) {
        self.request = request;
    }
    /// A new queue is loaded, the wave or another.
    pub fn loaded(&mut self, request: u64) {
        *self = Self {
            on: request == self.request,
            request: self.request,
            turn: self.turn + 1,
            ..Self::default()
        };
    }
    /// The queue ended.
    pub fn ran_out(&mut self) {
        self.dry = self.on;
        self.not_before = None;
    }
    /// The listener wants silence: nothing starts by itself any more.
    pub fn hush(&mut self) {
        self.dry = false;
    }
    /// Whether to ask for more now, with `left` tracks still to come.
    pub fn due(&self, left: usize, playing: bool, now: Instant) -> bool {
        self.on
            && !self.asking
            && left < AHEAD
            && (playing || self.dry)
            && self.not_before.is_none_or(|at| now >= at)
    }
    /// A request for more goes out; its number.
    pub fn ask(&mut self) -> u64 {
        self.turn += 1;
        self.asking = true;
        self.turn
    }
    /// The answer to request `turn` came; `false` if it is no longer waited for.
    pub fn answered(&mut self, turn: u64) -> bool {
        let ours = self.on && turn == self.turn;
        self.asking &= !ours;
        ours
    }
    /// New tracks are in the queue; whether the first of them should start now.
    pub fn grew(&mut self) -> bool {
        (self.misses, self.not_before) = (0, None);
        std::mem::take(&mut self.dry)
    }
    /// Nothing new came; `false` when the wave is given up.
    pub fn missed(&mut self, now: Instant) -> bool {
        self.misses += 1;
        self.not_before = Some(now + if self.dry { PAUSE_DRY } else { PAUSE });
        if self.dry && self.misses >= MAX_MISSES {
            (self.on, self.dry) = (false, false);
        }
        self.on
    }
}

/// The time as the wave's events carry it: `2024-01-01T12:00:00.000Z`.
pub fn now() -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    utc(now.as_millis() as u64)
}

fn utc(ms: u64) -> String {
    let (seconds, ms) = (ms / 1000, ms % 1000);
    let (days, seconds) = (seconds / 86_400, seconds % 86_400);
    // The civil date of a day number (Howard Hinnant's days algorithm), from 1970 on.
    let z = days + 719_468;
    let (era, day_of_era) = (z / 146_097, z % 146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let mp = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = year_of_era + era * 400 + u64::from(month <= 2);
    let (hour, minute, second) = (seconds / 3600, seconds / 60 % 60, seconds % 60);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{ms:03}Z")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_are_known_words_and_name_the_seeds() {
        let calm = Settings::read("favorite calm any").unwrap();
        assert_eq!(
            calm.seeds(),
            [
                "user:onyourwave",
                "settingDiversity:favorite",
                "settingMoodEnergy:calm"
            ]
        );
        assert_eq!(Settings::default().seeds(), ["user:onyourwave"]);
        for bad in [
            "",
            "favorite",
            "favorite calm",
            "calm favorite any",
            "favorite calm any more",
        ] {
            assert_eq!(Settings::read(bad), None, "{bad}");
        }
    }

    #[test]
    fn settings_outlive_a_restart() {
        let dir = std::env::temp_dir().join(format!("wave-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        assert_eq!(Settings::load(&dir), Settings::default());
        let set = Settings::read("discover fun not-russian").unwrap();
        set.save(&dir).unwrap();
        assert_eq!(Settings::load(&dir), set);
        std::fs::write(
            dir.join(FILE),
            r#"{"diversity":"x","mood":"fun","language":"any"}"#,
        )
        .unwrap();
        assert_eq!(Settings::load(&dir), Settings::default());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[test]
    fn events_carry_the_time_in_utc() {
        assert_eq!(utc(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(utc(1_704_110_400_000), "2024-01-01T12:00:00.000Z");
        assert_eq!(utc(1_709_251_199_999), "2024-02-29T23:59:59.999Z");
        assert_eq!(utc(1_709_251_200_000), "2024-03-01T00:00:00.000Z");
    }

    #[test]
    fn more_is_asked_for_ahead_once_at_a_time() {
        let now = Instant::now();
        let mut wave = Endless::default();
        assert!(!wave.due(0, true, now), "another queue");
        wave.wanted(7);
        wave.loaded(6);
        assert!(!wave.on(), "another request's queue");
        wave.loaded(7);
        assert!(wave.on() && !wave.due(AHEAD, true, now) && wave.due(AHEAD - 1, true, now));
        assert!(!wave.due(0, false, now), "nothing plays");
        let first = wave.ask();
        assert!(!wave.due(0, true, now), "asked already");
        // The settings changed meanwhile: only the later answer counts.
        let second = wave.ask();
        assert!(!wave.answered(first) && wave.answered(second));
        assert!(!wave.grew() && wave.due(0, true, now));
        // Nothing came: a pause, but not a minute of silence once the music has run out.
        let turn = wave.ask();
        assert!(wave.answered(turn) && wave.missed(now));
        assert!(!wave.due(0, true, now) && wave.due(0, true, now + PAUSE));
        wave.ran_out();
        assert!(wave.due(0, false, now), "at once");
        assert!(wave.grew(), "and the music goes on");
        // Silence asked for meanwhile stays silence.
        wave.ran_out();
        wave.hush();
        assert!(!wave.due(0, false, now) && !wave.grew());
        // Another queue: the wave's answer comes too late.
        let turn = wave.ask();
        wave.loaded(8);
        assert!(!wave.answered(turn) && !wave.on());
    }

    #[test]
    fn a_wave_that_gives_nothing_is_given_up() {
        let now = Instant::now();
        let mut wave = Endless::default();
        wave.wanted(1);
        wave.loaded(1);
        for _ in 0..20 {
            assert!(wave.missed(now), "music still plays");
        }
        wave.loaded(1);
        wave.ran_out();
        let tries = (1..).find(|_| !wave.missed(now)).unwrap();
        assert_eq!(tries, MAX_MISSES);
        assert!(!wave.on() && !wave.dry());
    }
}
