use std::{collections::VecDeque, io, net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::mpsc,
    time::Instant,
};

pub const CONTROL: &str = "/run/soundiya.control";
const MAX_FRAME: usize = 512 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Intent {
    Play(String),
    /// A playlist or album by name; falls back to a track search when none is found.
    Playlist(String),
    /// SoundCloud's charts: `trending` picks the rising list instead of the top one.
    Chart { trending: bool, genre: &'static str },
    /// More tracks like the one that plays.
    Related,
    /// Alice says which track plays.
    NowPlaying,
    Favorites,
    Resume,
    Pause,
    Next,
    Previous,
    /// The Alice button: pause what plays, resume what is paused.
    Toggle,
    /// The phrase names Yandex ("... на Яндекс Музыке"): Alice plays it herself.
    Handover,
    /// Seek within the current track by this many seconds (negative: back).
    Seek(i32),
    /// Play the current track from the beginning.
    Restart,
    /// Repeat the current track endlessly (`true`) or stop doing so.
    Loop(bool),
    /// Pause the music after this many seconds ("выключись через 30 минут").
    SleepIn(u32),
    /// Forget the pending `SleepIn`.
    CancelSleep,
    /// Play this entry of the current queue (0-based); console only.
    Jump(usize),
    /// Play these tracks (SoundCloud ids) in this order; console only (the bot's panel).
    Tracks(Vec<u64>),
    /// Play the playlist or album with this id; console only.
    PlaylistId(u64),
    /// "передай Маше, что я буду через час": the rest of the phrase as said, for the
    /// Telegram bot (see `mailbox`); Alice keeps it when no bot collects.
    Message(String),
    /// "узнай, сколько лететь до Луны": the question as said, for the bot to answer (see
    /// `asks`); Alice keeps it when no bot asks or the topic is hers.
    Ask(String),
    /// A phrase of a conversation with the bot's agent ("позови Витю", then anything that is
    /// not a command); see `talking`.
    Talk(crate::asks::Kind, String),
    /// "включи на ютубе Сплин", "ютуб, Сплин": a YouTube search to play.
    YouTube(String),
    /// "включи мои лайки на ютубе", "включи ютуб": the signed-in user's liked videos.
    YouTubeLikes,
    /// These YouTube videos, in this order (the bot's panel).
    YouTubeVideos(Vec<String>),
    /// A YouTube playlist by id (the bot's panel).
    YouTubePlaylist(String),
    /// A Yandex Music search to play; console only, as what follows. By voice Yandex Music is
    /// Alice's own.
    Yandex(String),
    /// The account's liked Yandex Music tracks.
    YandexLikes,
    /// These Yandex Music tracks, in this order (the bot's panel).
    YandexTracks(Vec<String>),
    /// An album, an artist or a playlist of Yandex Music by id (the bot's panel).
    YandexList(crate::yandex::Kind, String),
    /// «Моя волна»: music without an end.
    YandexWave,
    /// The wave's settings were changed: what comes next follows them.
    YandexTuned,
    /// This Yandex Music track is not to be recommended: on to the next one if it plays.
    YandexDisliked(String),
}
pub struct Event {
    pub intent: Intent,
    pub received: Instant,
    pub from_voice: bool,
}

/// Lower case, no punctuation, single spaces; the polite and filler words around a command
/// are dropped so "Алиса, а можешь пожалуйста включить Radiohead?" reads like "включи radiohead".
fn normalize(text: &str) -> String {
    let lower = text.to_lowercase().replace('ё', "е");
    let plain: String = lower
        .chars()
        .map(|c| if matches!(c, ',' | '!' | '?' | '"' | '«' | '»' | ';' | ':' | '(' | ')' | '…') { ' ' } else { c })
        .collect();
    let mut words: Vec<&str> = plain
        .split_whitespace()
        .filter(|w| !matches!(*w, "пожалуйста" | "плиз"))
        .collect();
    const LEADING: [&str; 12] = [
        "алиса", "ну", "слушай", "пожалуйста", "а", "и", "так", "тогда", "скажи", "эй", "окей", "ладно",
    ];
    const TRAILING: [&str; 7] = ["пожалуйста", "плиз", "сейчас", "мне", "нам", "пожалуйста-пожалуйста", "быстрее"];
    while words.first().is_some_and(|w| LEADING.contains(w)) {
        words.remove(0);
    }
    while words.last().is_some_and(|w| TRAILING.contains(w)) {
        words.pop();
    }
    words.join(" ").trim_matches('.').trim().to_owned()
}

const LIKES: &[&str] = &["лайк", "поставь лайк", "добавь в избранное", "сохрани песню", "мне нравится", "лайкни"];
const PAUSE: &[&str] = &[
    "стоп", "пауза", "выключи", "выключись", "отключи", "останови", "остановись", "останови музыку",
    "останови воспроизведение", "выключи музыку", "выключи песню", "отключи музыку", "поставь на паузу",
    "поставь паузу", "на паузу", "приостанови", "приостанови музыку", "хватит", "хватит музыки",
    "стоп музыка", "музыку на паузу",
];
const NEXT: &[&str] = &[
    "дальше", "следующий", "следующая", "следующую", "следующий трек", "следующая песня",
    "следующую песню", "переключи", "переключи трек", "переключи песню", "пропусти", "пропусти трек",
    "пропусти песню", "скип", "другую песню", "другой трек", "включи другую", "включи другое",
    "включи следующий", "включи следующую", "включи следующий трек", "включи следующую песню",
    "давай дальше", "давай следующую",
    "трек вперед", "песню вперед", "песня вперед", "на трек вперед", "на песню вперед",
];
const PREVIOUS: &[&str] = &[
    "назад", "предыдущий", "предыдущая", "предыдущую", "предыдущий трек", "предыдущая песня",
    "предыдущую песню", "прошлая песня", "прошлую песню", "прошлый трек", "вернись", "верни предыдущую",
    "обратно", "обратно назад", "обратно назад песню", "назад песню", "назад трек", "вернуть назад",
    "верни предыдущий", "включи предыдущий", "включи предыдущую", "включи прошлую", "поставь предыдущую",
    "трек назад", "песню назад", "песня назад", "на трек назад", "на песню назад", "назад на трек",
    "назад на песню", "верни трек", "верни песню",
];
const RESUME: &[&str] = &[
    "продолжи", "продолжай", "продолжи музыку", "продолжай музыку", "продолжить", "продолжить музыку",
    "играй дальше", "верни музыку", "включи музыку", "включи обратно", "сними с паузы", "сними паузу",
    "возобнови", "возобнови музыку", "играй", "играй музыку",
];
const FAVORITES: &[&str] = &[
    "избранное", "любимое", "любимые", "любимые треки", "любимую музыку", "мою музыку", "мою любимую музыку",
    "мои лайки", "мои треки", "мои песни", "лайкнутое", "то что мне нравится", "моя музыка",
    // Yandex's name for liked tracks; said without a verb it stays a like, which Alice handles.
    "мне нравится",
];
const RELATED: &[&str] = &[
    "похожее", "похожие", "похожую музыку", "похожие треки", "похожие песни", "что нибудь похожее",
    "что-нибудь похожее", "что то похожее", "что-то похожее", "такое же", "такую же музыку",
    "такие же песни", "еще такое", "еще похожее",
];
const TOP: &[&str] = &[
    "популярное", "популярную музыку", "что нибудь популярное", "что-нибудь популярное", "топ", "чарты",
    "хиты", "что популярно", "что сейчас популярно", "топ треков", "топ чартов",
];
const TRENDING: &[&str] = &["тренды", "в тренде", "горячее", "новинки", "что в тренде", "новое", "свежее"];
const GENRES: &[(&str, &str)] = &[
    ("хип-хоп", "hiphoprap"), ("хип хоп", "hiphoprap"), ("рэп", "hiphoprap"), ("реп", "hiphoprap"),
    ("рок", "rock"), ("поп", "pop"), ("электрон", "electronic"), ("танцевальн", "danceedm"),
    ("метал", "metal"), ("джаз", "jazzblues"), ("блюз", "jazzblues"), ("классик", "classical"),
    ("классич", "classical"),
    ("регги", "reggae"), ("кантри", "country"), ("хаус", "house"), ("техно", "techno"),
    ("транс", "trance"), ("трэп", "trap"), ("трап", "trap"), ("эмбиент", "ambient"),
    ("латин", "latin"), ("саундтрек", "soundtrack"),
];

/// The SoundCloud genre a phrase such as "популярный рэп" names.
pub fn genre_of(text: &str) -> Option<&'static str> {
    GENRES
        .iter()
        // A stem plus an ending, so "поп" matches "попсу" but not "популярное".
        .find(|(stem, _)| {
            text.split_whitespace()
                .any(|w| w.starts_with(stem) && w.chars().count() <= stem.chars().count() + 5)
        })
        .map(|(_, id)| *id)
}

/// Seconds in a spoken duration: "20 секунд", "двадцать пять секунд", "минуту", "полторы минуты",
/// "1 минуту 30 секунд". A number without a unit counts as seconds.
/// A spoken number: digits or a word, "полторы" and "пол" included.
fn spoken_number(word: &str) -> Option<f64> {
    if let Ok(n) = word.parse::<u32>() {
        return Some(f64::from(n));
    }
    Some(match word {
        "ноль" => 0.0,
        "один" | "одна" | "одну" => 1.0,
        "два" | "две" | "пару" => 2.0,
        "три" => 3.0,
        "четыре" => 4.0,
        "пять" => 5.0,
        "шесть" => 6.0,
        "семь" => 7.0,
        "восемь" => 8.0,
        "девять" => 9.0,
        "десять" => 10.0,
        "одиннадцать" => 11.0,
        "двенадцать" => 12.0,
        "тринадцать" => 13.0,
        "четырнадцать" => 14.0,
        "пятнадцать" => 15.0,
        "шестнадцать" => 16.0,
        "семнадцать" => 17.0,
        "восемнадцать" => 18.0,
        "девятнадцать" => 19.0,
        "двадцать" => 20.0,
        "тридцать" => 30.0,
        "сорок" => 40.0,
        "пятьдесят" => 50.0,
        "шестьдесят" => 60.0,
        "семьдесят" => 70.0,
        "восемьдесят" => 80.0,
        "девяносто" => 90.0,
        "полторы" | "полтора" => 1.5,
        "пол" => 0.5,
        _ => return None,
    })
}

/// "двадцать пять": tens followed by units add up; any other number replaces the last one.
fn add_number(pending: Option<f64>, n: f64) -> f64 {
    match pending {
        Some(p) if p >= 20.0 && p % 10.0 == 0.0 && n < 10.0 => p + n,
        _ => n,
    }
}

fn duration(words: &[&str]) -> Option<u32> {
    let mut total = 0.0;
    let mut pending: Option<f64> = None;
    for word in words {
        if let Some(n) = spoken_number(word) {
            pending = Some(add_number(pending, n));
        } else if word.starts_with("полминут") {
            total += 30.0;
        } else if word.starts_with("сек") {
            total += pending.take().unwrap_or(1.0);
        } else if word.starts_with("мин") {
            total += pending.take().unwrap_or(1.0) * 60.0;
        }
    }
    total += pending.unwrap_or(0.0);
    (total > 0.0).then(|| total.min(3600.0) as u32)
}

/// "через полтора часа", "на 40 минут", "через час двадцать": seconds, at most 12 hours.
/// A number without a unit counts as minutes ("выключись через 30").
fn sleep_duration(words: &[&str]) -> Option<u32> {
    let mut total = 0.0;
    let mut pending: Option<f64> = None;
    for word in words {
        if let Some(n) = spoken_number(word) {
            pending = Some(add_number(pending, n));
        } else if word.starts_with("полчас") {
            total += 1800.0;
        } else if word.starts_with("час") {
            total += pending.take().unwrap_or(1.0) * 3600.0;
        } else if word.starts_with("мин") {
            total += pending.take().unwrap_or(1.0) * 60.0;
        } else if word.starts_with("сек") {
            total += pending.take().unwrap_or(1.0);
        }
    }
    total += pending.unwrap_or(0.0) * 60.0;
    (total >= 1.0).then(|| total.min(12.0 * 3600.0) as u32)
}

/// Russian plural: 1 минуту, 2 минуты, 5 минут.
fn plural<'a>(n: u32, one: &'a str, few: &'a str, many: &'a str) -> &'a str {
    match (n % 10, n % 100) {
        (1, r) if r != 11 => one,
        (2..=4, r) if !(12..=14).contains(&r) => few,
        _ => many,
    }
}

/// "30 минут", "1 час 20 минут", "2 часа" for Alice to read out.
pub fn spoken_duration(seconds: u32) -> String {
    let (hours, minutes) = (seconds / 3600, seconds % 3600 / 60);
    let mut parts = Vec::new();
    if hours > 0 {
        parts.push(format!("{hours} {}", plural(hours, "час", "часа", "часов")));
    }
    if minutes > 0 {
        parts.push(format!("{minutes} {}", plural(minutes, "минуту", "минуты", "минут")));
    }
    if parts.is_empty() {
        parts.push(format!("{seconds} {}", plural(seconds, "секунду", "секунды", "секунд")));
    }
    parts.join(" ")
}

/// "выключись через 30 минут", "выключи музыку через час", "таймер сна на 40 минут",
/// "отмени таймер сна", "не выключайся". A bare "отмени таймер" stays with Alice: it may be
/// her kitchen timer.
fn sleep(text: &str) -> Option<Intent> {
    let words: Vec<&str> = text.split_whitespace().collect();
    if words.len() > 10 {
        return None;
    }
    let has = |prefix: &str| words.iter().any(|w| w.starts_with(prefix));
    let timer = has("таймер") && (words.contains(&"сна") || has("выключ") || has("отключ"));
    let off = has("выключ") || has("отключ") || has("останов") || has("пауз") || has("усни") || has("засни");
    let at = words.iter().position(|w| *w == "через").or_else(|| {
        timer.then(|| words.iter().position(|w| *w == "на")).flatten()
    });
    // Only the music or the station itself: "выключи свет через 10 минут" is Alice's.
    const ABOUT: &[&str] = &[
        "выключи", "выключись", "выключай", "отключи", "отключись", "останови", "остановись", "поставь",
        "на", "паузу", "пауза", "музыку", "музыка", "песню", "воспроизведение", "плеер", "усни", "засни",
        "колонку", "станцию", "таймер", "сна", "выключения", "отключения", "сон", "мне", "все", "всё",
    ];
    if let Some(at) = at
        && (off || timer)
        && words[..at].iter().all(|w| ABOUT.contains(w))
        && let Some(seconds) = sleep_duration(&words[at + 1..])
    {
        return Some(Intent::SleepIn(seconds));
    }
    let cancel = ["отмени", "отключи", "выключи", "убери", "сбрось", "удали", "останови"];
    if (timer && words.first().is_some_and(|w| cancel.contains(w)))
        || words == ["не", "выключайся"]
        || (words.first() == Some(&"отмени") && has("выключени"))
    {
        return Some(Intent::CancelSleep);
    }
    None
}

/// "перемотай на 20 секунд вперед", "назад на 10 секунд", "с начала".
fn seek(text: &str) -> Option<Intent> {
    let words: Vec<&str> = text.split_whitespace().collect();
    let has = |prefix: &str| words.iter().any(|w| w.starts_with(prefix));
    if words.len() <= 4 && (text.contains("с начала") || has("сначала") || has("заново") || text.contains("в начало")) {
        return Some(Intent::Restart);
    }
    // A bare "вперёд" is a short skip ahead, like a bare "назад" is the previous track.
    if words == ["вперед"] {
        return Some(Intent::Seek(30));
    }
    let verb = ["перемот", "промот", "отмот", "мотни", "мотай", "прокрут", "перекрут"].iter().any(|p| has(p));
    let back = has("назад") || has("отмот");
    let amount = duration(&words);
    // A bare "назад" is the previous track; it needs a duration to become a seek.
    if !verb && !(amount.is_some() && (back || has("вперед"))) {
        return None;
    }
    let seconds = i32::try_from(amount.unwrap_or(30)).unwrap_or(30);
    Some(Intent::Seek(if back { -seconds } else { seconds }))
}

/// "поставь на повтор", "зациклить песню", "выключи повтор", "повтори эту песню".
fn repeat(text: &str) -> Option<Intent> {
    let words: Vec<&str> = text.split_whitespace().collect();
    if words.len() > 8 || words.first().is_some_and(|w| ["почему", "зачем", "как", "что", "кто", "когда", "где"].contains(w)) {
        return None;
    }
    let has = |prefix: &str| words.iter().any(|w| w.starts_with(prefix));
    // "повтори" alone asks Alice to say her last sentence again; "повтори эту песню" plays it again.
    if words.first() == Some(&"повтори") && (has("песн") || has("трек") || has("композиц")) {
        return Some(Intent::Restart);
    }
    let subject = words.iter().any(|w| matches!(*w, "повтор" | "повтора" | "повторе" | "повторять" | "повторяй" | "повторяет"))
        || has("зацикл")
        || has("бесконечн");
    if !subject {
        return None;
    }
    let off = ["выключи", "отключи", "убери", "отмени", "без", "не", "хватит", "прекрати", "останови"]
        .iter()
        .any(|p| words.contains(p));
    Some(Intent::Loop(!off))
}

fn now_playing(text: &str) -> bool {
    let words: Vec<&str> = text.split_whitespace().collect();
    let has = |part: &str| words.iter().any(|w| w.starts_with(part));
    if words.len() > 8 {
        return false;
    }
    (text.starts_with("что") && (has("играет") || has("играют") || text.contains("за песня") || text.contains("за трек") || text.contains("за музыка") || text.contains("за мелодия")))
        || (text.starts_with("как называется") && (has("песня") || has("трек") || has("композиция") || has("мелодия")))
        || (text.starts_with("кто") && (has("поет") || has("поют") || has("исполняет") || has("исполнитель") || has("автор")))
        || text.starts_with("название песни")
        || text.starts_with("название трека")
        || text.starts_with("что за исполнитель")
}

const VERBS: &[&str] = &[
    "давай послушаем", "давай включим", "давай поставим", "давай запустим", "я хочу послушать",
    "хочу послушать", "хочу услышать", "дай послушать", "можешь включить", "можешь поставить",
    "можешь запустить", "можешь сыграть", "включить", "включай", "включи", "вруби", "врубай", "врубить",
    "поставить", "поставь", "запустить", "запусти", "сыграй", "играй", "проиграй", "заведи",
    "воспроизведи", "найди", "найти", "послушаем", "послушать", "поищи", "покажи",
];
/// Verbs that Alice also uses for things that are not music.
const SOFT_VERBS: &[&str] = &["найди", "найти", "поищи", "покажи", "заведи"];

/// Words that may come before "передай" or between it and the name.
const MESSAGE_FILLER: &[&str] = &[
    "алиса",
    "а",
    "ну",
    "слушай",
    "пожалуйста",
    "можешь",
    "давай",
];
/// Longest first: "отправь голосовое сообщение" before "отправь голосовое".
const MESSAGE_TRIGGERS: &[&[&str]] = &[
    &["отправь", "голосовое", "сообщение"],
    &["отправь", "голосовое"],
    &["отправь", "сообщение"],
    &["напиши", "сообщение"],
    &["передайте"],
    &["передай"],
];

/// "Алиса, узнай …": longest first.
const ASK_TRIGGERS: &[&[&str]] = &[&["узнайте"], &["узнай"], &["узнать"]];

/// The words of a phrase with where each starts, and the same words in plain lower case.
fn phrase_words(text: &str) -> (Vec<(usize, &str)>, Vec<String>) {
    let mut words: Vec<(usize, &str)> = Vec::new();
    let mut start = None;
    for (i, c) in text.char_indices() {
        if c.is_whitespace() {
            if let Some(s) = start.take() {
                words.push((s, &text[s..i]));
            }
        } else if start.is_none() {
            start = Some(i);
        }
    }
    if let Some(s) = start {
        words.push((s, &text[s..]));
    }
    let plain: Vec<String> = words
        .iter()
        .map(|(_, w)| {
            w.trim_matches(|c: char| !c.is_alphanumeric())
                .to_lowercase()
                .replace('ё', "е")
        })
        .collect();
    (words, plain)
}

/// Where the words after one of `triggers` begin, the fillers around it skipped.
fn after_trigger(plain: &[String], triggers: &[&[&str]]) -> Option<usize> {
    let skip = |mut i: usize| {
        while plain
            .get(i)
            .is_some_and(|w| MESSAGE_FILLER.contains(&w.as_str()))
        {
            i += 1;
        }
        i
    };
    let at = skip(0);
    let trigger = triggers.iter().find(|t| {
        t.iter()
            .enumerate()
            .all(|(k, word)| plain.get(at + k).is_some_and(|w| w == word))
    })?;
    Some(skip(at + trigger.len()))
}

/// The phrase from word `first` on, exactly as recognized, without the closing punctuation.
fn rest_of(text: &str, words: &[(usize, &str)], first: usize) -> String {
    text[words[first].0..]
        .trim_end_matches(|c: char| c.is_whitespace() || ".!?".contains(c))
        .to_owned()
}

/// "Алиса, передай пожалуйста Маше, что я буду через час" -> "Маше, что я буду через час":
/// the rest of the phrase exactly as recognized, at least a name and a word.
pub fn message(text: &str) -> Option<String> {
    let (words, plain) = phrase_words(text);
    let first = after_trigger(&plain, MESSAGE_TRIGGERS)?;
    if words.len() < first + 2 {
        return None;
    }
    Some(rest_of(text, &words, first))
}

/// "Алиса, узнай, сколько лететь до Луны?" -> "сколько лететь до Луны": the question exactly
/// as recognized, at least one word.
pub fn ask(text: &str) -> Option<String> {
    let (words, plain) = phrase_words(text);
    let first = after_trigger(&plain, ASK_TRIGGERS)?;
    if words.len() < first + 1 {
        return None;
    }
    let question = rest_of(text, &words, first);
    let question = question.trim_start_matches(|c: char| c.is_whitespace() || ",:—-".contains(c));
    (!question.is_empty()).then(|| question.to_owned())
}

/// The phrase heard so far starts with "узнай": a question is being said.
fn asking(text: &str) -> bool {
    let (_, plain) = phrase_words(text);
    after_trigger(&plain, ASK_TRIGGERS).is_some()
}

/// The forms a name takes in a phrase: "витя" → витя, вити, вите, витю, витей, витею;
/// "олег" → олег, олега, олегу, олегом, олеге. `name` is lower case (`asks::parse_name`).
fn name_forms(name: &str) -> Vec<String> {
    let mut chars: Vec<char> = name.chars().collect();
    let last = chars.last().copied().unwrap_or(' ');
    let endings: &[&str] = match last {
        'я' => &["я", "и", "е", "ю", "ей", "ею"],
        'а' => &["а", "ы", "и", "е", "у", "ой", "ою"],
        'й' => &["й", "я", "ю", "ем", "е"],
        'ь' => &["ь", "я", "ю", "ем", "е", "и"],
        c if "бвгджзклмнпрстфхцчшщ".contains(c) => &["", "а", "у", "ом", "е"],
        _ => &[""],
    };
    if matches!(last, 'я' | 'а' | 'й' | 'ь') {
        chars.pop();
    }
    let stem: String = chars.into_iter().collect();
    let mut forms: Vec<String> = endings.iter().map(|e| format!("{stem}{e}")).collect();
    if !forms.iter().any(|f| f == name) {
        forms.push(name.to_owned());
    }
    forms
}

/// Words that call the agent along with its name anywhere in a short phrase ("позови Витю",
/// "давай поговорим с Витей"); a plain mention ("включи Машу и Медведя") is no call.
const CALLS: &[&str] = &[
    "позови", "позовите", "зови", "покличь", "позвать", "поговорим", "поговорить", "поболтаем",
    "поболтать", "побеседуем", "побеседовать", "привет", "приветик", "здравствуй",
    "здравствуйте", "где",
];
/// After the name, a call with nothing to answer yet ("Витя, давай поговорим", "Витя, ты тут?").
const CALL_REST: &[&str] = &[
    "давай", "хочу", "можно", "ты", "тут", "здесь", "с", "со", "мной", "иди", "сюда", "ну",
];
/// Words that may open a phrase before the name or a question ("Алиса, а Витя …").
const OPENERS: &[&str] = &["алиса", "эй", "а", "ну", "слушай"];
/// Words around a goodbye that do not change it ("ладно, всё, пока, Витя").
const BYE_FILLER: &[&str] = &[
    "алиса", "а", "ну", "ладно", "ок", "окей", "все", "спасибо", "тогда", "давай", "тебе",
    "большое", "уже",
];
/// The goodbyes that end a conversation, once `BYE_FILLER` and the name are left out.
const BYES: &[&str] = &[
    "пока", "пока пока", "до свидания", "досвидания", "до встречи", "до завтра", "хватит",
    "стоп", "закончим", "заканчиваем", "закончили", "конец", "хватит болтать",
    "хватит разговаривать", "закончим разговор", "конец разговора", "замолчи", "помолчи",
    "отстань", "отбой", "выключись", "спокойной ночи", "иди спать", "мне пора", "я пошел",
    "я пошла", "я спать",
];
/// Commands to the station or the home: the conversation is over and Alice takes them.
const COMMAND_VERBS: &[&str] = &[
    "включи", "выключи", "включай", "выключай", "включить", "выключить", "отключи", "поставь",
    "запусти", "открой", "закрой", "убавь", "прибавь", "увеличь", "уменьши", "найди", "покажи",
    "позвони", "напомни", "разбуди", "вруби", "останови", "продолжи", "перемотай", "установи",
];

/// "ладно, всё, пока" ends the conversation; "спасибо" alone does not (the agent answers it).
fn goodbye(plain: &[String], forms: &[String]) -> bool {
    let rest: Vec<&str> = plain
        .iter()
        .map(String::as_str)
        .filter(|w| !BYE_FILLER.contains(w) && !forms.iter().any(|f| f == w))
        .collect();
    if rest.is_empty() {
        return plain.iter().any(|w| w == "все");
    }
    BYES.contains(&rest.join(" ").as_str())
}

/// "сыграй со мной в города": a game with the agent, not music.
fn playing_with(plain: &[String]) -> bool {
    plain.iter().enumerate().any(|(i, w)| {
        matches!(w.as_str(), "поиграем" | "поиграй" | "поиграть" | "сыграем" | "сыграть")
            || (matches!(w.as_str(), "сыграй" | "играй" | "играть")
                && plain
                    .get(i + 1)
                    .is_some_and(|next| matches!(next.as_str(), "в" | "со" | "с")))
    })
}

/// What a phrase means for a conversation with the bot's agent.
#[derive(Debug, PartialEq, Eq)]
pub enum Talking {
    /// For the agent.
    Talk(crate::asks::Kind, String),
    /// A command while a conversation went on: it is over, and the phrase goes on as usual.
    Over,
    /// Nothing to do with a conversation (or Alice's volume): as usual, and one going on goes on.
    Aside,
}

/// Reads `text` for the agent called `name` (lower case) where the conversation `talk` stands:
/// "Алиса, позови Витю" or "Алиса, Витя, почему небо синее?" starts one (with the question
/// said, if any); while one goes on, a goodbye ends it, a command is `Over` and anything else
/// is for the agent. `TALK` (`Called`): the phrase is the first of the conversation.
pub fn talking(text: &str, name: &str, talk: crate::asks::Talk) -> Talking {
    use crate::asks::{Kind, Talk};
    let (words, plain) = phrase_words(text);
    let forms = name_forms(name);
    let first = plain
        .iter()
        .position(|w| !OPENERS.contains(&w.as_str()))
        .unwrap_or(plain.len());
    if first == plain.len() {
        return Talking::Aside;
    }
    let said = |from: usize| {
        let rest = rest_of(text, &words, from);
        rest.trim_start_matches(|c: char| c.is_whitespace() || ",:—-".contains(c))
            .to_owned()
    };
    // Said as it was, "Алиса" left out: the agent gets "а почему …" whole.
    let alice = plain.iter().take_while(|w| w.as_str() == "алиса").count();
    let whole = || said(alice.min(plain.len() - 1));
    let named = plain.iter().position(|w| forms.contains(w));
    let call = named.and_then(|at| {
        if at == first {
            // "Витя, почему …", or "Витя, давай поговорим" with nothing to answer yet.
            let rest = &plain[at + 1..];
            let calls = |w: &String| CALLS.contains(&w.as_str()) || CALL_REST.contains(&w.as_str());
            Some(if rest.iter().all(calls) {
                String::new()
            } else {
                said(at + 1)
            })
        } else {
            (plain.len() <= 7 && plain.iter().any(|w| CALLS.contains(&w.as_str())))
                .then(String::new)
        }
    });
    match talk {
        Talk::Off => match call {
            Some(question) => Talking::Talk(Kind::Start, question),
            None => Talking::Aside,
        },
        Talk::On | Talk::Called => {
            let kind = if talk == Talk::Called { Kind::Start } else { Kind::Say };
            if goodbye(&plain, &forms) {
                return Talking::Talk(Kind::Bye, whole());
            }
            if call.is_some() {
                return Talking::Talk(kind, whole());
            }
            match intent(text) {
                Some(Intent::Ask(question)) => return Talking::Talk(kind, question),
                Some(Intent::Play(_)) if playing_with(&plain) => {}
                Some(_) => return Talking::Over,
                None => {}
            }
            if native_volume_request(text) {
                return Talking::Aside;
            }
            if COMMAND_VERBS.contains(&plain[first].as_str()) {
                return Talking::Over;
            }
            Talking::Talk(kind, whole())
        }
    }
}

/// The name of the agent heard while the phrase is still being said: the bot may get ready.
fn calling(text: &str, name: &str) -> bool {
    let (_, plain) = phrase_words(text);
    let forms = name_forms(name);
    plain.iter().any(|w| forms.contains(w))
}

/// "ютуб" as Alice writes it down: "ютуб", "ютубе", "ютьюб", "YouTube".
fn youtube_word(word: &str) -> bool {
    ["ютуб", "ютюб", "ютьюб", "youtube"]
        .iter()
        .any(|w| word.starts_with(w))
}
/// What the user's liked videos are called with "ютуб" (or nothing at all: "включи ютуб").
const YOUTUBE_LIKES: &[&str] = &[
    "", "лайки", "мои лайки", "мои видео", "понравившееся", "понравившиеся", "то что мне понравилось",
    "что мне понравилось", "мне понравилось", "любимое", "избранное", "мою музыку", "моя музыка",
    "мои треки", "мои песни",
];

/// "включи на ютубе Сплин", "найди на YouTube фоновый джаз", "включи Сплин с ютуба",
/// "ютуб, Сплин": a YouTube search; "включи мои лайки на ютубе", "включи ютуб": the liked
/// videos. A command needs a verb or "ютуб" first, so "что такое ютуб" stays Alice's.
fn youtube(text: &str) -> Option<Intent> {
    let words: Vec<&str> = text.split_whitespace().collect();
    let at = words.iter().position(|w| youtube_word(w))?;
    // "на/с/из/в/по ютубе" goes with it.
    let from = if at > 0 && matches!(words[at - 1], "на" | "с" | "со" | "из" | "в" | "по") {
        at - 1
    } else {
        at
    };
    let rest: Vec<&str> = words[..from]
        .iter()
        .chain(&words[at + 1..])
        .copied()
        .collect();
    let rest = rest.join(" ");
    let mut verbs = VERBS.to_vec();
    verbs.extend(["найди", "найти", "открой", "поищи"]);
    verbs.sort_by_key(|v| std::cmp::Reverse(v.len()));
    let verb = verbs
        .iter()
        .find(|v| rest == **v || rest.strip_prefix(**v).is_some_and(|r| r.starts_with(' ')));
    if verb.is_none() && at != 0 {
        return None;
    }
    let query = verb.map_or(rest.as_str(), |v| &rest[v.len()..]).trim();
    if YOUTUBE_LIKES.contains(&query) {
        return Some(Intent::YouTubeLikes);
    }
    Some(Intent::YouTube(query.to_owned()))
}

pub fn intent(text: &str) -> Option<Intent> {
    if let Some(rest) = message(text) {
        return Some(Intent::Message(rest));
    }
    if let Some(question) = ask(text) {
        return Some(Intent::Ask(question));
    }
    let text = normalize(text);
    if text.is_empty() || LIKES.contains(&text.as_str()) {
        return None;
    }
    // "включи Сплин на Яндекс Музыке", "Яндекс музыка, включи ...": leave it to Alice.
    if text.split_whitespace().any(|w| w.starts_with("яндекс")) {
        return Some(Intent::Handover);
    }
    if let Some(intent) = youtube(&text) {
        return Some(intent);
    }
    if let Some(intent) = sleep(&text).or_else(|| seek(&text)).or_else(|| repeat(&text)) {
        return Some(intent);
    }
    // Longest verbs first, so "хочу послушать" is not read as "послушать".
    let mut verbs = VERBS.to_vec();
    verbs.sort_by_key(|v| std::cmp::Reverse(v.len()));
    let verb = verbs.iter().find(|v| text.strip_prefix(*v).is_some_and(|rest| rest.starts_with(' ')));
    let rest = match verb {
        Some(v) => text[v.len()..].trim(),
        None => text.as_str(),
    };
    // "включи предыдущую песню" is a command whether or not the set lists it with the verb.
    let exact = |set: &[&str]| set.contains(&text.as_str()) || (verb.is_some() && set.contains(&rest));
    if exact(PAUSE) {
        return Some(Intent::Pause);
    }
    if exact(NEXT) {
        return Some(Intent::Next);
    }
    if exact(PREVIOUS) {
        return Some(Intent::Previous);
    }
    if exact(RESUME) {
        return Some(Intent::Resume);
    }
    if now_playing(&text) {
        return Some(Intent::NowPlaying);
    }
    let soft =verb.is_some_and(|v| SOFT_VERBS.contains(v));
    if FAVORITES.contains(&rest) && (verb.is_some() || rest == "моя музыка" || rest == "мои лайки" || rest == "избранное") {
        return Some(Intent::Favorites);
    }
    // The remaining commands need a verb; a bare phrase is a question for Alice.
    verb?;
    if RELATED.contains(&rest) || (rest.starts_with("похож") && rest.split_whitespace().count() <= 3) {
        return Some(Intent::Related);
    }
    let genre = genre_of(rest);
    let chart_rest = rest.strip_prefix("музыку ").unwrap_or(rest);
    let chart_words: Vec<&str> = chart_rest.split_whitespace().collect();
    let first = chart_words.first().copied().unwrap_or("");
    // A lone keyword, or a keyword plus a genre ("популярный рэп"), but not "хиты Земфиры".
    let short = chart_words.len() == 1 || (genre.is_some() && chart_words.len() <= 3);
    let popular = first.starts_with("популярн") && (short || chart_words.len() == 2);
    if TOP.contains(&chart_rest) || popular || (matches!(first, "топ" | "хиты" | "чарты") && short) {
        return Some(Intent::Chart { trending: false, genre: genre.unwrap_or("all-music") });
    }
    if TRENDING.contains(&chart_rest) || (matches!(first, "новинки" | "тренды" | "тренд") && short) {
        return Some(Intent::Chart { trending: true, genre: genre.unwrap_or("all-music") });
    }
    // "музыку, похожую на X" is a search for X.
    if rest.contains("похож")
        && let Some((_, tail)) = rest.split_once(" на ")
        && !tail.trim().is_empty()
    {
        return Some(Intent::Play(tail.trim().to_owned()));
    }
    for prefix in [
        "мой плейлист ", "мою подборку ", "мой альбом ", "плейлист ", "альбом ", "подборку ", "сборник ",
        "playlist ",
    ] {
        if let Some(name) = rest.strip_prefix(prefix) {
            let name = name.trim().trim_start_matches("под названием ").trim();
            return (!name.is_empty() && name.len() <= 400).then(|| Intent::Playlist(name.to_owned()));
        }
    }
    // Moods and occasions are better served by a playlist than by one track.
    if ["музыку для ", "песни для ", "что нибудь для ", "что-нибудь для "].iter().any(|p| rest.starts_with(p)) {
        let name = rest.split_once(" для ").map_or(rest, |(_, occasion)| occasion);
        return Some(Intent::Playlist(format!("для {name}")));
    }
    let music_prefix = [
        "песню ", "песни ", "трек ", "треки ", "музыку ", "группу ", "исполнителя ", "композицию ",
        "что нибудь из ", "что-нибудь из ", "что нибудь от ", "что-нибудь от ",
    ];
    let explicit = music_prefix.iter().find_map(|p| rest.strip_prefix(p));
    if soft && explicit.is_none() {
        return None;
    }
    let query = explicit.unwrap_or(rest).trim().trim_matches('\'').trim();
    if query.is_empty() || query.len() > 400 {
        return None;
    }
    let home = [
        "свет", "освещение", "ламп", "люстр", "торшер", "ночник", "розетк", "телевизор", "тв",
        "кондиционер", "вентилятор", "обогревател", "пылесос", "робот", "чайник", "будильник", "таймер",
        "блютуз", "bluetooth", "режим", "экран", "микрофон", "громк", "звук", "отоплен", "увлажнител",
        "очистител", "зарядк", "радио", "новост", "сказк", "аудиокниг", "подкаст", "фильм", "сериал",
        "мультик", "канал", "видео", "погод", "ютуб", "youtube", "телеканал", "напомин", "ролик",
    ];
    if explicit.is_none()
        && query
            .split_whitespace()
            .any(|word| home.iter().any(|p| word.starts_with(p)))
    {
        return None;
    }
    Some(Intent::Play(query.to_owned()))
}

/// What Alice should read aloud for a track: no brackets, links or decoration.
pub fn spoken(label: &str) -> String {
    let mut out = String::new();
    let mut depth = 0u32;
    for c in label.chars() {
        match c {
            '(' | '[' | '{' => depth += 1,
            ')' | ']' | '}' => depth = depth.saturating_sub(1),
            _ if depth > 0 => {}
            c if c.is_alphanumeric() || c.is_whitespace() || matches!(c, '-' | '\'' | '.' | '&' | ',') => out.push(c),
            _ => out.push(' '),
        }
    }
    let mut text = out.split_whitespace().collect::<Vec<_>>().join(" ");
    text.truncate(text.char_indices().nth(160).map_or(text.len(), |(i, _)| i));
    text
}

fn native_volume_request(text: &str) -> bool {
    let normalized = text.trim().to_lowercase().replace('ё', "е");
    let text = normalized.strip_prefix("алиса, ").unwrap_or(&normalized);
    let mut words = text.split_whitespace();
    let Some(first) = words.next() else {
        return false;
    };
    if matches!(
        first.trim_end_matches(['.', '!', '?']),
        "громче" | "тише" | "погромче" | "потише"
    ) {
        return true;
    }
    if first == "громкость" {
        return words.next().is_some();
    }
    matches!(
        first,
        "сделай"
            | "поставь"
            | "установи"
            | "измени"
            | "увеличь"
            | "уменьши"
            | "добавь"
            | "убавь"
            | "прибавь"
            | "включи"
            | "выключи"
            | "отключи"
    ) && words.next().is_some_and(|word| {
        matches!(
            word,
            "звук" | "громкость" | "громче" | "тише" | "погромче" | "потише"
        )
    })
}

// QuasarMessage uses {252: serialized payload, 253: message type}.
// Read AliceState activity and final voice recognition without retaining other payloads.
fn varint(data: &[u8], offset: &mut usize) -> Option<u64> {
    let mut value = 0u64;
    for shift in (0..70).step_by(7) {
        let byte = *data.get(*offset)?;
        *offset += 1;
        if shift == 63 && byte > 1 {
            return None;
        }
        value |= u64::from(byte & 127) << shift;
        if byte < 128 {
            return Some(value);
        }
    }
    None
}
#[derive(Clone, Copy)]
enum Value<'a> {
    Number(u64),
    Bytes(&'a [u8]),
}
fn field(data: &[u8], wanted: u64) -> Option<Value<'_>> {
    let mut offset = 0;
    while offset < data.len() {
        let key = varint(data, &mut offset)?;
        if key >> 3 == 0 {
            return None;
        }
        let value = match key & 7 {
            0 => Value::Number(varint(data, &mut offset)?),
            2 => {
                let len = usize::try_from(varint(data, &mut offset)?).ok()?;
                let end = offset.checked_add(len)?;
                let bytes = data.get(offset..end)?;
                offset = end;
                Value::Bytes(bytes)
            }
            1 | 5 => {
                let len = if key & 7 == 1 { 8 } else { 4 };
                offset = offset.checked_add(len)?;
                if offset > data.len() {
                    return None;
                }
                continue;
            }
            _ => return None,
        };
        if key >> 3 == wanted {
            return Some(value);
        }
    }
    None
}
fn bytes(data: &[u8], number: u64) -> Option<&[u8]> {
    if let Value::Bytes(v) = field(data, number)? {
        Some(v)
    } else {
        None
    }
}
fn number(data: &[u8], field_number: u64) -> Option<u64> {
    if let Value::Number(v) = field(data, field_number)? {
        Some(v)
    } else {
        None
    }
}
/// AliceState activity number (0 idle, 1 listening, 2 speaking, 3 busy, 5 shazam, 6 none).
fn alice_state(data: &[u8]) -> Option<u64> {
    if number(data, 253) != Some(3) {
        return None;
    }
    Some(number(bytes(data, 252)?, 1).unwrap_or(0))
}
fn alice_busy(data: &[u8]) -> Option<bool> {
    if number(data, 253) != Some(3) {
        return None;
    }
    let state = bytes(data, 252)?;
    match number(state, 1).unwrap_or(0) {
        0 | 6 => Some(false),        // IDLE / NONE
        1 | 2 | 3 | 5 => Some(true), // LISTENING / SPEAKING / BUSY / SHAZAM
        _ => None,
    }
}
fn recognized(data: &[u8]) -> Option<(String, String)> {
    if number(data, 253) != Some(3) {
        return None;
    }
    let state = bytes(data, 252)?;
    // Quasar marks the phrase final while still LISTENING, about a second before it turns
    // BUSY. Acting then lets the cancel reach the server before Alice's own reply, such as
    // a Yandex Plus refusal, which would otherwise be spoken.
    if !matches!(number(state, 1), Some(1 | 3)) {
        return None;
    }
    let result = bytes(state, 15)?;
    if number(result, 2) != Some(1) || number(result, 4) != Some(1) {
        return None;
    }
    let text = std::str::from_utf8(bytes(result, 1)?).ok()?;
    if text.is_empty() || text.len() > 512 || Some(text.as_bytes()) != bytes(state, 2) {
        return None;
    }
    let request = std::str::from_utf8(bytes(state, 7)?).ok()?;
    if request.len() != 36 {
        return None;
    }
    Some((request.to_owned(), text.to_owned()))
}
/// What Alice has recognized so far while she still listens, final or not: enough to tell
/// that a question for the bot is being said before the phrase is over.
fn heard_so_far(data: &[u8]) -> Option<&str> {
    if number(data, 253) != Some(3) {
        return None;
    }
    let state = bytes(data, 252)?;
    if number(state, 1) != Some(1) {
        return None;
    }
    let text = std::str::from_utf8(bytes(bytes(state, 15)?, 1)?).ok()?;
    (!text.is_empty() && text.len() <= 512).then_some(text)
}
fn put_var(out: &mut Vec<u8>, mut v: u64) {
    while v >= 128 {
        out.push((v as u8 & 127) | 128);
        v >>= 7;
    }
    out.push(v as u8);
}
fn put_number(out: &mut Vec<u8>, field: u64, value: u64) {
    put_var(out, field << 3);
    put_var(out, value);
}
fn put_bytes(out: &mut Vec<u8>, field: u64, value: &[u8]) {
    put_var(out, (field << 3) | 2);
    put_var(out, value.len() as u64);
    out.extend_from_slice(value);
}
fn rpc(capability: &str, field: u64, method: &[u8]) -> Vec<u8> {
    let mut remoting = Vec::new();
    put_bytes(&mut remoting, 7, capability.as_bytes());
    put_bytes(&mut remoting, field, method);
    let mut message = Vec::new();
    put_bytes(&mut message, 252, &remoting);
    put_number(&mut message, 253, 210);
    let mut frame = (message.len() as u32).to_le_bytes().to_vec();
    frame.extend_from_slice(&message);
    frame
}
pub async fn cancel_alice(address: SocketAddr) -> io::Result<()> {
    // Native CLI 'c': AliceCapabilityMethod kind 3, cancel the conversation.
    send_native(address, rpc("AliceCapability", 8, &[8, 3])).await
}
/// Has Alice listen from this moment, as after her button: AliceCapabilityMethod kind 2,
/// START_CONVERSATION, the frame the stock `maind --cli` sends.
pub async fn start_conversation(address: SocketAddr) -> io::Result<()> {
    tokio::time::timeout(Duration::from_millis(1500), async {
        let mut socket = TcpStream::connect(address).await?;
        socket.write_all(&rpc("AliceCapability", 8, &[8, 2])).await?;
        // Kept open until her first state message (or a moment), so the call is surely read.
        let mut sink = [0u8; 512];
        let _ = tokio::time::timeout(Duration::from_millis(500), socket.read(&mut sink)).await;
        Ok(())
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "native command timeout"))?
}
/// Has Alice read `text` aloud in her own voice (AliceCapabilityMethod START_VOCALIZE).
pub async fn say(address: SocketAddr, text: &str) -> io::Result<()> {
    // Closing the connection right after the request seems to cancel the speech with it, so
    // the connection stays open while she talks (about 15 characters a second at most).
    let mut socket = tokio::time::timeout(Duration::from_millis(500), TcpStream::connect(address))
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "native connect timeout"))??;
    socket.write_all(&vocalize(text)).await?;
    let talking = Duration::from_secs(3) + Duration::from_millis(100 * text.chars().count() as u64);
    let mut sink = [0u8; 4096];
    let _ = tokio::time::timeout(talking, async {
        // Read and drop whatever the station sends until the sentence must be over.
        while socket.read(&mut sink).await.is_ok_and(|n| n > 0) {}
    })
    .await;
    Ok(())
}
fn vocalize(text: &str) -> Vec<u8> {
    let mut directive = Vec::new();
    put_bytes(&mut directive, 1, text.as_bytes());
    put_number(&mut directive, 2, 2); // ESynthesisMode.Interrupt
    let mut method = vec![8, 18]; // method = START_VOCALIZE
    put_bytes(&mut method, 13, &directive);
    rpc("AliceCapability", 8, &method)
}
pub async fn pause_native(address: SocketAddr) -> io::Result<()> {
    // Native CLI 'o': PlaybackControlCapabilityMethod kind 1 (pause).
    let mut source = Vec::new();
    put_number(&mut source, 1, 14);
    put_number(&mut source, 2, 3);
    put_number(&mut source, 3, 1);
    put_bytes(&mut source, 4, uuid::Uuid::new_v4().to_string().as_bytes());
    put_bytes(&mut source, 6, b"SoundcloudVoice");
    let mut method = vec![8, 1];
    put_bytes(&mut method, 5, &source);
    put_number(&mut method, 7, 0);
    send_native(address, rpc("PlaybackControlCapability", 13, &method)).await
}
// The first cancel can land while Alice is still LISTENING and be forgotten once her own
// answer (such as the Yandex Plus offer) starts, so repeat it briefly to catch that moment.
/// The repeats below land 0.6 s and 1.5 s after the first cancel; anything Alice should say
/// afterwards has to wait for this long.
pub const CANCELS_DONE: Duration = Duration::from_millis(1900);
/// How long after the last repeated cancel Alice may be given something to say.
const AFTER_CANCELS: Duration = Duration::from_millis(400);
/// Repeated cancels still on their way, and when the last of them was sent.
struct Cancels {
    pending: u32,
    last: Option<std::time::Instant>,
}
static CANCELS: std::sync::Mutex<Cancels> = std::sync::Mutex::new(Cancels {
    pending: 0,
    last: None,
});
/// Counts the times Alice started listening (state LISTENING): a repeated cancel is for her
/// answer to the command just handled, never for a new phrase she was called for meanwhile.
static LISTENS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
fn cancel_again(address: SocketAddr) {
    cancel_again_with(address, &LISTENS, &CANCELS);
}
/// The repeated cancels, unless Alice starts listening again before one is due: she was called
/// anew ("Алиса, стоп" … "Алиса, …" right after), and that request is not to be cut off.
fn cancel_again_with(
    address: SocketAddr,
    listens: &'static std::sync::atomic::AtomicU64,
    table: &'static std::sync::Mutex<Cancels>,
) {
    use std::sync::atomic::Ordering;
    let listening = listens.load(Ordering::Acquire);
    table.lock().unwrap().pending += 1;
    tokio::spawn(async move {
        for delay in [600, 900] {
            tokio::time::sleep(Duration::from_millis(delay)).await;
            if listens.load(Ordering::Acquire) != listening {
                eprintln!("voice: Alice listens to a new phrase; no more cancels for the last one");
                break;
            }
            let _ = cancel_alice(address).await;
        }
        let mut cancels = table.lock().unwrap();
        cancels.pending -= 1;
        cancels.last = Some(std::time::Instant::now());
    });
}
/// Waits until Alice may speak without a repeated cancel cutting her off: right away when no
/// cancel was sent lately, otherwise only for the rest of that window rather than all of
/// `CANCELS_DONE` (an answer that took a while to prepare then follows at once).
pub async fn after_cancels() {
    after_cancels_in(&CANCELS).await;
}
async fn after_cancels_in(cancels: &std::sync::Mutex<Cancels>) {
    let since = std::time::Instant::now();
    loop {
        let wait = {
            let cancels = cancels.lock().unwrap();
            (cancels.pending == 0).then(|| {
                cancels.last.map_or(Duration::ZERO, |last| {
                    (last + AFTER_CANCELS).saturating_duration_since(std::time::Instant::now())
                })
            })
        };
        match wait {
            Some(wait) => return tokio::time::sleep(wait).await,
            // A cancel task cannot take longer than its sleeps and two timeouts; never wait more.
            None if since.elapsed() > CANCELS_DONE * 2 => return,
            None => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    }
}
/// Silences Alice and the station's own player before this receiver starts a track.
pub async fn prepare_playback(address: Option<SocketAddr>, from_voice: bool) -> io::Result<()> {
    if let Some(address) = address {
        if from_voice {
            cancel_alice(address).await?;
            cancel_again(address);
        }
        let _ = pause_native(address).await;
    }
    Ok(())
}
/// Commands that do not start playback only need Alice silenced; pausing the native player
/// would just stop the music the user is listening to.
pub async fn prepare_command(address: Option<SocketAddr>, from_voice: bool) -> io::Result<()> {
    if let Some(address) = address
        && from_voice
    {
        cancel_alice(address).await?;
        cancel_again(address);
    }
    Ok(())
}
async fn send_native(address: SocketAddr, frame: Vec<u8>) -> io::Result<()> {
    tokio::time::timeout(Duration::from_millis(500), async {
        let mut socket = TcpStream::connect(address).await?;
        socket.write_all(&frame).await?;
        socket.shutdown().await
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "native command timeout"))?
}
async fn read_events(
    socket: &mut (impl tokio::io::AsyncRead + Unpin),
    sender: &mpsc::Sender<Event>,
    ducking: &crate::ducking::Ducking,
    guard: &crate::audio_guard::AudioGuard,
    warm: &tokio::sync::Notify,
    asks: &crate::asks::Asks,
    seen: &mut VecDeque<String>,
) -> io::Result<()> {
    let mut data = Vec::with_capacity(4096);
    let mut was_busy = false;
    let mut last_state = None;
    loop {
        let size = socket.read_u32_le().await? as usize;
        if size == 0 || size > MAX_FRAME {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "native frame length",
            ));
        }
        data.resize(size, 0);
        socket.read_exact(&mut data).await?;
        if let Some(state) = alice_state(&data)
            && last_state != Some(state)
        {
            last_state = Some(state);
            eprintln!("voice: alice state {state}");
            if state == 1 {
                LISTENS.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
                warm.notify_one(); // LISTENING: a request may follow
                // In a conversation the phrase coming is most likely for the agent.
                if asks
                    .talk()
                    .is_some_and(|(_, talk)| talk != crate::asks::Talk::Off)
                    && asks.warm(true)
                {
                    eprintln!("voice: listening in a conversation; the bot gets ready");
                }
            }
        }
        if let Some(busy) = alice_busy(&data) {
            ducking.set_busy(busy);
            // Her own player may have started with the answer; pause it once she is done.
            if was_busy && !busy {
                guard.nudge();
            }
            was_busy = busy;
        }
        // "узнай" (or the agent's name) while the phrase goes on: the bot can get ready before
        // it is over.
        if let Some(text) = heard_so_far(&data) {
            if asking(text) && asks.warm(false) {
                eprintln!("voice: «узнай» heard early; the bot gets ready");
            } else if let Some((name, crate::asks::Talk::Off)) = asks.talk()
                && calling(text, &name)
                && asks.warm(true)
            {
                eprintln!("voice: the agent's name heard early; the bot gets ready");
            }
        }
        if let Some((request, text)) = recognized(&data)
            && !seen.contains(&request)
        {
            seen.push_back(request);
            if seen.len() > 64 {
                seen.pop_front();
            }
            if native_volume_request(&text) {
                ducking.volume.native_command();
            }
            let talk = asks.talk();
            let talking = talk
                .as_ref()
                .map_or(Talking::Aside, |(name, talk)| talking(&text, name, *talk));
            let intent = match talking {
                Talking::Talk(kind, said) => Some(Intent::Talk(kind, said)),
                Talking::Over => {
                    asks.end_talk();
                    eprintln!("voice: a command; the conversation is over");
                    intent(&text)
                }
                Talking::Aside => intent(&text),
            };
            eprintln!("voice: heard '{text}' -> {intent:?}");
            if let Some(intent) = intent {
                let _ = sender.try_send(Event {
                    intent,
                    received: Instant::now(),
                    from_voice: true,
                });
            }
        }
        if data.capacity() > 64 * 1024 {
            data = Vec::with_capacity(4096);
        }
    }
}
pub async fn watch(
    sender: mpsc::Sender<Event>,
    ducking: Arc<crate::ducking::Ducking>,
    guard: Arc<crate::audio_guard::AudioGuard>,
    warm: Arc<tokio::sync::Notify>,
    asks: Arc<crate::asks::Asks>,
    address: SocketAddr,
) {
    let mut seen: VecDeque<String> = VecDeque::new();
    loop {
        let result: io::Result<()> = async {
            let mut socket = TcpStream::connect(address).await?;
            eprintln!("voice: connected to native Alice events");
            read_events(&mut socket, &sender, &ducking, &guard, &warm, &asks, &mut seen).await
        }
        .await;
        ducking.set_busy(false);
        if sender.is_closed() {
            return;
        }
        if result.is_err() {
            eprintln!("voice: native connection lost; retrying");
        }
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn native_commands_use_the_profile_endpoint() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let receiver = tokio::spawn(async move {
            let mut objects = Vec::new();
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().await.unwrap();
                let size = socket.read_u32_le().await.unwrap();
                let mut msg = vec![0; size as usize];
                socket.read_exact(&mut msg).await.unwrap();
                assert_eq!(number(&msg, 253), Some(210));
                objects.push(
                    std::str::from_utf8(bytes(bytes(&msg, 252).unwrap(), 7).unwrap())
                        .unwrap()
                        .to_owned(),
                );
            }
            objects
        });
        prepare_playback(Some(address), true).await.unwrap();
        let objects = tokio::time::timeout(Duration::from_secs(2), receiver)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(objects, ["AliceCapability", "PlaybackControlCapability"]);
        prepare_playback(None, true).await.unwrap();
    }
    /// "Алиса, стоп" and at once "Алиса, …": the repeated cancels of the first answer must not
    /// cut the new request off (they did: Alice's log showed `stopConversation` 1.5 s after
    /// "стоп", half a second into the new phrase).
    #[tokio::test]
    async fn a_new_phrase_is_not_cut_off_by_the_cancels_of_the_last_one() {
        use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
        // Tables of its own: other tests send real cancels meanwhile.
        static OWN_LISTENS: AtomicU64 = AtomicU64::new(0);
        static TABLE: std::sync::Mutex<Cancels> = std::sync::Mutex::new(Cancels {
            pending: 0,
            last: None,
        });
        static CANCELLED: AtomicUsize = AtomicUsize::new(0);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let mut sink = Vec::new();
                let _ = socket.read_to_end(&mut sink).await;
                CANCELLED.fetch_add(1, Ordering::SeqCst);
            }
        });
        // Waits for a condition, without betting on how fast a busy machine runs the tasks.
        async fn until(what: &str, done: impl Fn() -> bool) {
            let since = std::time::Instant::now();
            while !done() {
                assert!(since.elapsed() < Duration::from_secs(5), "never happened: {what}");
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        let finished = || TABLE.lock().unwrap().pending == 0;
        // Nobody calls Alice meanwhile: both repeated cancels go.
        cancel_again_with(address, &OWN_LISTENS, &TABLE);
        until("both repeats sent", || CANCELLED.load(Ordering::SeqCst) == 2 && finished()).await;
        // She is called again after the first one (the second is due 0.9 s later): it is not sent.
        CANCELLED.store(0, Ordering::SeqCst);
        cancel_again_with(address, &OWN_LISTENS, &TABLE);
        until("the first repeat sent", || CANCELLED.load(Ordering::SeqCst) == 1).await;
        OWN_LISTENS.fetch_add(1, Ordering::SeqCst);
        until("the repeats over", finished).await;
        tokio::time::sleep(Duration::from_millis(100)).await; // a late connection would show now
        assert_eq!(CANCELLED.load(Ordering::SeqCst), 1);
        // The bookkeeping ended: Alice may speak again.
        tokio::time::timeout(Duration::from_secs(1), after_cancels_in(&TABLE))
            .await
            .unwrap();
    }

    /// The frame the stock `maind --cli` sends for START_CONVERSATION, byte for byte (aliced
    /// silently ignores a frame that is off by a field).
    #[tokio::test]
    async fn alice_is_made_to_listen_with_the_stock_frame() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let receiver = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut frame = vec![0u8; 32];
            socket.read_exact(&mut frame).await.unwrap();
            frame
        });
        start_conversation(address).await.unwrap();
        let frame = tokio::time::timeout(Duration::from_secs(2), receiver)
            .await
            .unwrap()
            .unwrap();
        let stock: Vec<u8> = (0..64)
            .step_by(2)
            .map(|i| {
                u8::from_str_radix(
                    &"1c000000e20f153a0f416c6963654361706162696c69747942020802e80fd201"[i..i + 2],
                    16,
                )
                .unwrap()
            })
            .collect();
        assert_eq!(frame, stock);
        // Nobody there: an error, quickly.
        let gone = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = gone.local_addr().unwrap();
        drop(gone);
        assert!(start_conversation(address).await.is_err());
    }

    #[test]
    fn a_name_is_heard_in_all_its_forms() {
        assert_eq!(name_forms("витя"), ["витя", "вити", "вите", "витю", "витей", "витею"]);
        assert!(name_forms("маша").contains(&"машу".to_owned()));
        assert!(name_forms("олег").contains(&"олегом".to_owned()));
        assert!(name_forms("алексей").contains(&"алексея".to_owned()));
        assert!(name_forms("игорь").contains(&"игорем".to_owned()));
        assert!(name_forms("джарвис").contains(&"джарвиса".to_owned()));
        assert_eq!(name_forms("лео"), ["лео"]);
        // "витамины" is not Витя.
        assert!(!calling("какие витамины полезны", "витя"));
        assert!(calling("позови витю", "витя"));
    }

    #[test]
    fn the_agent_is_called_by_its_name() {
        use crate::asks::{Kind, Talk};
        let off = |text| talking(text, "витя", Talk::Off);
        let start = |q: &str| Talking::Talk(Kind::Start, q.to_owned());
        for text in [
            "Алиса, позови Витю",
            "позови витю",
            "Витя",
            "Алиса, Витя!",
            "Витя, давай поговорим",
            "давай поговорим с Витей",
            "хочу поговорить с Витей",
            "Витя, ты тут?",
            "привет, Витя",
            "где Витя",
            "а Витя, привет",
        ] {
            assert_eq!(off(text), start(""), "{text}");
        }
        assert_eq!(off("Алиса, Витя, почему небо синее?"), start("почему небо синее"));
        assert_eq!(off("Витя: а что едят ежики"), start("а что едят ежики"));
        // A mention is no call; nor is anything else.
        for text in [
            "включи Машу и Медведя",
            "какие витамины полезны",
            "почему небо синее",
            "включи музыку",
            "пока",
            "",
        ] {
            assert_eq!(off(text), Talking::Aside, "{text}");
        }
        assert_eq!(talking("включи Машу и Медведя", "маша", Talk::Off), Talking::Aside);
        assert_eq!(talking("позови Машу", "маша", Talk::Off), start(""));
    }

    #[test]
    fn a_conversation_goes_on_without_alices_name_until_a_goodbye_or_a_command() {
        use crate::asks::{Kind, Talk};
        let on = |text| talking(text, "витя", Talk::On);
        let say = |q: &str| Talking::Talk(Kind::Say, q.to_owned());
        assert_eq!(on("а почему небо синее?"), say("а почему небо синее"));
        assert_eq!(on("Алиса, а почему трава зелёная"), say("а почему трава зелёная"));
        assert_eq!(on("расскажи про динозавров"), say("расскажи про динозавров"));
        assert_eq!(on("Витя, а ты кто?"), say("Витя, а ты кто"));
        assert_eq!(on("спасибо"), say("спасибо"));
        assert_eq!(on("давай поиграем в загадки"), say("давай поиграем в загадки"));
        assert_eq!(on("сыграй со мной в города"), say("сыграй со мной в города"));
        assert_eq!(on("узнай, сколько живут черепахи"), say("сколько живут черепахи"));
        assert_eq!(on("пока пока пока"), say("пока пока пока"), "not a goodbye we know");
        for text in [
            "пока",
            "Пока, Витя!",
            "ладно, всё, пока",
            "всё",
            "всё, спасибо",
            "спасибо, пока",
            "хватит",
            "стоп",
            "давай закончим",
            "до свидания",
            "спокойной ночи, Витя",
        ] {
            assert!(
                matches!(on(text), Talking::Talk(Kind::Bye, _)),
                "{text}: {:?}",
                on(text)
            );
        }
        for text in [
            "включи музыку",
            "включи Сплин",
            "следующий трек",
            "пауза",
            "что играет",
            "выключи свет",
            "включи мультик",
            "найди рецепт блинов",
            "передай маме, что я поел",
        ] {
            assert_eq!(on(text), Talking::Over, "{text}");
        }
        for text in ["громче", "тише", "сделай громче", "", "Алиса"] {
            assert_eq!(on(text), Talking::Aside, "{text}");
        }
        // Called by a wake word of its own: the phrase starts the conversation.
        assert_eq!(
            talking("давай поговорим", "витя", Talk::Called),
            Talking::Talk(Kind::Start, "давай поговорим".into())
        );
        assert_eq!(
            talking("почему небо синее", "витя", Talk::Called),
            Talking::Talk(Kind::Start, "почему небо синее".into())
        );
    }

    #[test]
    fn youtube_is_asked_for_by_name() {
        let yt = |q: &str| Some(Intent::YouTube(q.to_owned()));
        assert_eq!(intent("Алиса, включи на ютубе Сплин"), yt("сплин"));
        assert_eq!(intent("включи на YouTube фоновый джаз"), yt("фоновый джаз"));
        assert_eq!(intent("найди на ютубе фоновый джаз для работы"), yt("фоновый джаз для работы"));
        assert_eq!(intent("поставь Сплин с ютуба"), yt("сплин"));
        assert_eq!(intent("включи Кино из ютуба"), yt("кино"));
        assert_eq!(intent("Ютуб, Сплин"), yt("сплин"));
        assert_eq!(intent("ютуб включи кино группа крови"), yt("кино группа крови"));
        assert_eq!(intent("включи песню про динозавров на ютубе"), yt("песню про динозавров"));
        for likes in [
            "включи мои лайки на ютубе",
            "включи ютуб",
            "включи на ютубе",
            "поставь понравившееся с ютуба",
            "ютуб лайки",
            "ютуб",
        ] {
            assert_eq!(intent(likes), Some(Intent::YouTubeLikes), "{likes}");
        }
        // A question about YouTube is Alice's; plain "включи" stays SoundCloud.
        assert_eq!(intent("что такое ютуб"), None);
        assert_eq!(intent("кто создал youtube"), None);
        assert_eq!(intent("включи Сплин"), Some(Intent::Play("сплин".into())));
    }

    #[test]
    fn native_volume_commands_are_distinct_from_music_and_questions() {
        for text in [
            "громче",
            "тише!",
            "громкость пять",
            "сделай потише",
            "выключи звук",
            "Алиса, установи громкость 3",
        ] {
            assert!(native_volume_request(text), "{text}");
        }
        for text in [
            "какая погода",
            "почему музыка тихая",
            "включи песню Тише",
            "включи Radiohead",
            "поставь таймер",
        ] {
            assert!(!native_volume_request(text), "{text}");
        }
    }
    #[test]
    fn questions_for_the_bot_keep_the_words_as_said() {
        for (phrase, question) in [
            ("Алиса, узнай, сколько лететь до Луны?", Some("сколько лететь до Луны")),
            ("узнай пожалуйста почему небо голубое", Some("почему небо голубое")),
            ("Алиса, можешь узнать: кто написал «Войну и мир»", Some("кто написал «Войну и мир»")),
            ("Узнайте — который час в Токио.", Some("который час в Токио")),
            ("а ну узнай погоду", Some("погоду")),
            ("узнай", None),
            ("Алиса, узнай пожалуйста", None),
            ("узнать бы", Some("бы")),
            ("я хочу узнать погоду", None),
            ("включи узнай", None),
            ("сколько лететь до Луны", None),
        ] {
            assert_eq!(ask(phrase).as_deref(), question, "{phrase}");
        }
        // "передай" comes first, and music commands are untouched.
        assert_eq!(
            intent("Алиса, узнай сколько до Луны"),
            Some(Intent::Ask("сколько до Луны".into()))
        );
        assert_eq!(
            intent("Алиса, передай Маше узнай погоду"),
            Some(Intent::Message("Маше узнай погоду".into()))
        );
        assert_eq!(intent("включи Radiohead"), Some(Intent::Play("radiohead".into())));
    }
    #[test]
    fn a_question_is_noticed_while_it_is_being_said() {
        assert!(asking("Алиса узнай"));
        assert!(asking("узнай сколько"));
        assert!(!asking("узна"));
        assert!(!asking("включи"));
        let id = b"12345678-1234-1234-1234-123456789012";
        let frame = |alice: u64, text: &[u8]| {
            let mut asr = Vec::new();
            put_bytes(&mut asr, 1, text);
            put_number(&mut asr, 2, 0);
            let mut state = Vec::new();
            put_number(&mut state, 1, alice);
            put_bytes(&mut state, 7, id);
            put_bytes(&mut state, 15, &asr);
            let mut msg = Vec::new();
            put_bytes(&mut msg, 252, &state);
            put_number(&mut msg, 253, 3);
            msg
        };
        assert_eq!(heard_so_far(&frame(1, "узнай сколько".as_bytes())), Some("узнай сколько"));
        // Only while she listens, and never something odd.
        assert_eq!(heard_so_far(&frame(3, "узнай сколько".as_bytes())), None);
        assert_eq!(heard_so_far(&frame(1, b"")), None);
        assert_eq!(heard_so_far(&frame(1, &[0xff, 0xfe])), None);
        assert_eq!(heard_so_far(&frame(1, &[b'a'; 513])), None);
        let msg = frame(1, "узнай".as_bytes());
        for n in 0..msg.len() {
            assert_eq!(heard_so_far(&msg[..n]), None);
        }
    }
    #[tokio::test]
    async fn alice_speaks_once_the_repeated_cancels_are_done() {
        // A table of its own: other tests send real cancels meanwhile.
        static TABLE: std::sync::Mutex<Cancels> = std::sync::Mutex::new(Cancels {
            pending: 0,
            last: None,
        });
        // Nothing was cancelled lately: no wait at all.
        let started = std::time::Instant::now();
        after_cancels_in(&TABLE).await;
        assert!(started.elapsed() < Duration::from_millis(100));
        // A repeat still on its way: wait for it, plus the margin.
        TABLE.lock().unwrap().pending += 1;
        let release = tokio::spawn(async {
            tokio::time::sleep(Duration::from_millis(200)).await;
            let mut cancels = TABLE.lock().unwrap();
            cancels.pending -= 1;
            cancels.last = Some(std::time::Instant::now());
        });
        let started = std::time::Instant::now();
        after_cancels_in(&TABLE).await;
        let waited = started.elapsed();
        release.await.unwrap();
        assert!(waited >= Duration::from_millis(200) + AFTER_CANCELS - Duration::from_millis(20), "{waited:?}");
        assert!(waited < Duration::from_millis(200) + AFTER_CANCELS + Duration::from_millis(300), "{waited:?}");
        // Long after the last repeat: no wait.
        TABLE.lock().unwrap().last = Some(std::time::Instant::now() - Duration::from_secs(5));
        let started = std::time::Instant::now();
        after_cancels_in(&TABLE).await;
        assert!(started.elapsed() < Duration::from_millis(100));
        // A stuck repeat never holds Alice back for more than twice the window.
        TABLE.lock().unwrap().pending += 1;
        let started = std::time::Instant::now();
        after_cancels_in(&TABLE).await;
        assert!(started.elapsed() < CANCELS_DONE * 2 + Duration::from_millis(200));
    }
    #[test]
    fn messages_for_the_bot_keep_the_words_as_said() {
        let cases = [
            (
                "Передай Маше, что я буду через час.",
                Some("Маше, что я буду через час"),
            ),
            (
                "Алиса, передай пожалуйста Машуле привет",
                Some("Машуле привет"),
            ),
            (
                "отправь голосовое сообщение маме: купи хлеб",
                Some("маме: купи хлеб"),
            ),
            (
                "Отправь голосовое Саше ёлка готова",
                Some("Саше ёлка готова"),
            ),
            ("а можешь отправить сообщение маме", None),
            ("отправь сообщение маме", None),
            ("передай привет", None),
            ("включи передай привет", None),
            ("включи Radiohead", None),
        ];
        for (text, want) in cases {
            assert_eq!(message(text).as_deref(), want, "{text}");
        }
        assert_eq!(
            intent("Передай Маше привет"),
            Some(Intent::Message("Маше привет".into()))
        );
        // Not taken from music: "включи передай привет" is still a search.
        assert!(matches!(
            intent("включи передай привет"),
            Some(Intent::Play(_))
        ));
    }

    #[test]
    fn recognizes_music_commands_and_leaves_household_commands_alone() {
        assert_eq!(
            intent("Включи radiohead"),
            Some(Intent::Play("radiohead".into()))
        );
        assert_eq!(
            intent("Включи песню Всё идёт по плану"),
            Some(Intent::Play("все идет по плану".into()))
        );
        assert_eq!(intent("Останови музыку"), Some(Intent::Pause));
        assert_eq!(intent("Алиса выключи"), Some(Intent::Pause));
        assert_eq!(intent("Включи музыку"), Some(Intent::Resume));
        assert_eq!(intent("Играй"), Some(Intent::Resume));
        for said in ["Трек назад", "песню назад", "Алиса, на трек назад", "назад на песню", "верни песню"] {
            assert_eq!(intent(said), Some(Intent::Previous), "{said}");
        }
        for said in ["Трек вперёд", "песню вперед", "на трек вперед"] {
            assert_eq!(intent(said), Some(Intent::Next), "{said}");
        }
        // With a duration it is still a seek.
        assert_eq!(intent("назад на 10 секунд"), Some(Intent::Seek(-10)));
        assert_eq!(intent("Алиса, выключись через 30 минут"), Some(Intent::SleepIn(1800)));
        assert_eq!(intent("выключи музыку через час"), Some(Intent::SleepIn(3600)));
        assert_eq!(intent("Выключи через полчаса"), Some(Intent::SleepIn(1800)));
        assert_eq!(intent("выключись через полтора часа"), Some(Intent::SleepIn(5400)));
        assert_eq!(intent("выключись через час двадцать"), Some(Intent::SleepIn(4800)));
        assert_eq!(intent("поставь таймер сна на сорок пять минут"), Some(Intent::SleepIn(2700)));
        assert_eq!(intent("останови музыку через 10 минут"), Some(Intent::SleepIn(600)));
        assert_eq!(intent("выключись через 20"), Some(Intent::SleepIn(1200)));
        assert_eq!(intent("отмени таймер сна"), Some(Intent::CancelSleep));
        assert_eq!(intent("выключи таймер выключения"), Some(Intent::CancelSleep));
        assert_eq!(intent("не выключайся"), Some(Intent::CancelSleep));
        assert_eq!(intent("отмени выключение"), Some(Intent::CancelSleep));
        // Alice's own timers and alarms stay hers.
        assert_eq!(intent("отмени таймер"), None);
        assert_eq!(intent("поставь таймер на 10 минут"), None);
        assert_eq!(intent("разбуди меня через час"), None);
        assert_eq!(intent("выключи свет через 10 минут"), None);
        assert_eq!(intent("выключи телевизор через час"), None);
        assert_eq!(spoken_duration(1800), "30 минут");
        assert_eq!(spoken_duration(4800), "1 час 20 минут");
        assert_eq!(spoken_duration(7260), "2 часа 1 минуту");
        assert_eq!(spoken_duration(5 * 3600), "5 часов");
        assert_eq!(intent("Алиса, играй музыку"), Some(Intent::Resume));
        assert_eq!(intent("следующий трек"), Some(Intent::Next));
        // SoundCloud's bot protection blocks likes from the speaker, so they are left to Alice.
        assert_eq!(intent("Поставь лайк"), None);
        assert_eq!(intent("лайк"), None);
        assert_eq!(intent("Алиса, включи Сплин на Яндекс Музыке"), Some(Intent::Handover));
        assert_eq!(intent("Яндекс музыка включи сплин"), Some(Intent::Handover));
        assert_eq!(intent("включи сплин в яндексе"), Some(Intent::Handover));
        assert_eq!(intent("Перемотай на 20 секунд вперёд"), Some(Intent::Seek(20)));
        assert_eq!(intent("перемотай вперед"), Some(Intent::Seek(30)));
        assert_eq!(intent("Алиса, отмотай назад на десять секунд"), Some(Intent::Seek(-10)));
        assert_eq!(intent("назад на 15 секунд"), Some(Intent::Seek(-15)));
        assert_eq!(intent("вперед на минуту"), Some(Intent::Seek(60)));
        assert_eq!(intent("промотай на полторы минуты"), Some(Intent::Seek(90)));
        assert_eq!(intent("перемотай на двадцать пять секунд"), Some(Intent::Seek(25)));
        assert_eq!(intent("перемотай на 1 минуту 30 секунд вперед"), Some(Intent::Seek(90)));
        assert_eq!(intent("перемотай на полминуты назад"), Some(Intent::Seek(-30)));
        assert_eq!(intent("перемотай на пол минуты вперед"), Some(Intent::Seek(30)));
        assert_eq!(intent("включи сначала"), Some(Intent::Restart));
        assert_eq!(intent("с начала"), Some(Intent::Restart));
        assert_eq!(intent("назад"), Some(Intent::Previous));
        assert_eq!(intent("включи назад"), Some(Intent::Previous));
        assert_eq!(intent("Вперёд"), Some(Intent::Seek(30)));
        assert_eq!(intent("Обратно назад песню"), Some(Intent::Previous));
        assert_eq!(intent("Включи мне нравится"), Some(Intent::Favorites));
        // Said alone, "мне нравится" is a like, which stays with Alice.
        assert_eq!(intent("Мне нравится"), None);
        for said in ["поставь на повтор", "Алиса, включи эту песню на повтор", "зациклить песню", "повторяй эту песню бесконечно", "включи повтор"] {
            assert_eq!(intent(said), Some(Intent::Loop(true)), "{said}");
        }
        for said in ["выключи повтор", "хватит повторять", "не повторяй песню", "поставь без повтора", "отключи бесконечный повтор"] {
            assert_eq!(intent(said), Some(Intent::Loop(false)), "{said}");
        }
        assert_eq!(intent("повтори эту песню"), Some(Intent::Restart));
        // Alice repeats her own sentences, and questions about repeats are hers too.
        assert_eq!(intent("повтори"), None);
        assert_eq!(intent("что такое повтор"), None);
        assert_eq!(intent("включи избранное"), Some(Intent::Favorites));
        for s in [
            "включи свет",
            "включи свет в спальне",
            "поставь таймер на пять минут",
            "включи телевизор",
            "какая погода",
        ] {
            assert_eq!(intent(s), None, "{s}");
        }
    }
    #[test]
    fn understands_polite_and_varied_wording() {
        let play = |q: &str| Some(Intent::Play(q.into()));
        for (said, want) in [
            ("Алиса, а можешь пожалуйста включить Radiohead?", play("radiohead")),
            ("Врубай Linkin Park", play("linkin park")),
            ("Давай послушаем Земфиру", play("земфиру")),
            ("Хочу послушать что-нибудь из Кино", play("кино")),
            ("Алиса, найди песню Группа крови", play("группа крови")),
            ("Включи, пожалуйста, песню Звезда по имени Солнце", play("звезда по имени солнце")),
            ("Пропусти трек", Some(Intent::Next)),
            ("Алиса, включи предыдущую песню", Some(Intent::Previous)),
            ("Сними с паузы", Some(Intent::Resume)),
            ("Хватит", Some(Intent::Pause)),
            ("Включи мои лайки", Some(Intent::Favorites)),
            ("Алиса, включи мою любимую музыку", Some(Intent::Favorites)),
            ("Включи что-нибудь похожее", Some(Intent::Related)),
            ("Включи музыку, похожую на Radiohead", play("radiohead")),
            ("Включи плейлист для тренировки", Some(Intent::Playlist("для тренировки".into()))),
            ("Включи альбом OK Computer", Some(Intent::Playlist("ok computer".into()))),
            ("Алиса, включи мой плейлист Для дороги", Some(Intent::Playlist("для дороги".into()))),
            ("Включи музыку для сна", Some(Intent::Playlist("для сна".into()))),
            ("Включи популярное", Some(Intent::Chart { trending: false, genre: "all-music" })),
            ("Включи популярный рэп", Some(Intent::Chart { trending: false, genre: "hiphoprap" })),
            ("Включи новинки", Some(Intent::Chart { trending: true, genre: "all-music" })),
            ("Что сейчас играет?", Some(Intent::NowPlaying)),
            ("Алиса, как называется эта песня", Some(Intent::NowPlaying)),
            ("Кто это поёт", Some(Intent::NowPlaying)),
            ("Что это за песня играет", Some(Intent::NowPlaying)),
        ] {
            assert_eq!(intent(said), want, "{said}");
        }
        // Things that belong to Alice or to the home stay with her.
        for said in [
            "Найди рецепт борща",
            "Включи радио",
            "Включи новости",
            "Включи сказку",
            "Включи сериал",
            "Включи фильм",
            "Поставь будильник на семь",
            "Что играет по телевизору в пятницу вечером после программы время",
            "Кто президент",
            "Как называется столица Франции",
            "Включи свет на кухне",
        ] {
            assert_eq!(intent(said), None, "{said}");
        }
    }
    #[test]
    fn spoken_titles_drop_decoration() {
        assert_eq!(spoken("Radiohead - Creep (Official Video) [HD]"), "Radiohead - Creep");
        assert_eq!(spoken("A - Song ★ 🔥 feat. B"), "A - Song feat. B");
        assert!(spoken(&"слово ".repeat(100)).chars().count() <= 160);
    }
    #[test]
    fn vocalize_asks_alice_to_read_the_text() {
        let frame = vocalize("Сейчас играет Creep");
        let message = &frame[4..];
        assert_eq!(number(message, 253), Some(210));
        let remoting = bytes(message, 252).unwrap();
        assert_eq!(bytes(remoting, 7), Some(&b"AliceCapability"[..]));
        let method = bytes(remoting, 8).unwrap();
        assert_eq!(number(method, 1), Some(18));
        let directive = bytes(method, 13).unwrap();
        assert_eq!(bytes(directive, 1), Some("Сейчас играет Creep".as_bytes()));
        assert_eq!(number(directive, 2), Some(2));
    }
    fn state_message(state: Option<u64>, kind: u64) -> Vec<u8> {
        let mut body = Vec::new();
        if let Some(state) = state {
            put_number(&mut body, 1, state);
        }
        let mut msg = Vec::new();
        put_bytes(&mut msg, 252, &body);
        put_number(&mut msg, 253, kind);
        msg
    }
    #[test]
    fn alice_activity_includes_listening_thinking_and_speech_only() {
        for state in [0, 6] {
            assert_eq!(alice_busy(&state_message(Some(state), 3)), Some(false));
        }
        for state in [1, 2, 3, 5] {
            assert_eq!(alice_busy(&state_message(Some(state), 3)), Some(true));
        }
        assert_eq!(alice_busy(&state_message(Some(99), 3)), None);
        assert_eq!(alice_busy(&state_message(Some(1), 210)), None);
        assert_eq!(alice_busy(&[]), None);
    }
    #[test]
    fn final_phrase_while_listening_or_busy_is_recognized() {
        let id = b"12345678-1234-1234-1234-123456789012";
        let text = "Включи radiohead".as_bytes();
        let mut asr = Vec::new();
        put_bytes(&mut asr, 1, text);
        put_number(&mut asr, 2, 1);
        put_number(&mut asr, 4, 1);
        let with_state = |alice: u8, asr: &[u8]| {
            let mut state = Vec::new();
            put_number(&mut state, 1, u64::from(alice));
            put_bytes(&mut state, 2, text);
            put_bytes(&mut state, 7, id);
            put_bytes(&mut state, 15, asr);
            let mut msg = Vec::new();
            put_bytes(&mut msg, 252, &state);
            put_number(&mut msg, 253, 3);
            msg
        };
        let msg = with_state(3, &asr);
        assert_eq!(
            recognized(&msg),
            Some((
                String::from_utf8(id.to_vec()).unwrap(),
                "Включи radiohead".into()
            ))
        );
        for n in 0..msg.len() {
            assert_eq!(recognized(&msg[..n]), None);
        }
        assert!(recognized(&with_state(1, &asr)).is_some());
        let mut partial = Vec::new();
        put_bytes(&mut partial, 1, text);
        put_number(&mut partial, 2, 0);
        put_number(&mut partial, 4, 1);
        assert_eq!(recognized(&with_state(1, &partial)), None);
        assert_eq!(recognized(&with_state(2, &asr)), None);
        assert_eq!(recognized(&with_state(0, &asr)), None);
    }
}
