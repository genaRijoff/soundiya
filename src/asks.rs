//! Questions for the Telegram bot: "Алиса, узнай, сколько лететь до Луны".
//! While the bot keeps asking (`QUESTIONS`, a long poll that renews a lease), soundiya takes
//! such phrases from Alice and hands each over the moment she has recognized it; with no bot
//! asking she answers them herself, as before. Topics she knows better than a language model
//! without the internet (weather, exchange rates, traffic, news, timers) stay hers.
//!
//! The bot may also hold conversations with an agent of its own ("Алиса, позови Витю"): while
//! one goes on, every phrase that is not a command goes to the bot without "узнай", and after
//! each spoken answer Alice is made to listen again (see `control`'s `VOICESTREAM … listen`).
use std::{
    collections::VecDeque,
    sync::Mutex,
    time::{Duration, Instant},
};
use tokio::sync::Notify;

/// The longest a `QUESTIONS` waits for a question before it answers with none.
pub const MAX_WAIT: Duration = Duration::from_secs(25);
/// How long past its wait a `QUESTIONS` keeps the questions coming here: the bot asks again at
/// once, so this only covers a slow moment, and a bot that died lets Alice answer again soon.
const LEASE_MARGIN: Duration = Duration::from_secs(10);
/// Questions not collected yet; older ones are dropped beyond this.
const MAX_QUEUE: usize = 4;
/// Longer phrases are cut (Alice's recognition rarely gets near it).
const MAX_CHARS: usize = 500;
/// A question still waiting after this long is dropped: an answer that late would only puzzle.
const STALE: Duration = Duration::from_secs(20);
/// A warm-up hint ("узнай" heard while the phrase goes on) is worth something only this long.
const WARM_FOR: Duration = Duration::from_secs(8);
/// Limits of the bot's own list of topics left to Alice.
const MAX_SKIP: usize = 40;
const MAX_SKIP_CHARS: usize = 40;
/// A conversation phrase handed over: the conversation goes on at least this long, enough for
/// the answer to start (a phrase said meanwhile, "Алиса, а ещё …", belongs to it too).
const TALK_WAIT: Duration = Duration::from_secs(30);
/// While an answer of the conversation plays: the longest one (`VOICESTREAM`'s limit) and a bit.
const TALK_SPEAKING: Duration = Duration::from_secs(190);
/// After an answer played to its end: Alice listens again on her own, and for this long a
/// phrase started with "Алиса" still goes on with the conversation; then it is over.
pub const TALK_FOLLOW: Duration = Duration::from_secs(90);
/// `TALK` (a wake word of its own was heard): the next phrase starts a conversation.
const CALLED_FOR: Duration = Duration::from_secs(12);
/// The agent's name: letters only, this many at most.
const MAX_NAME_CHARS: usize = 20;

/// Topics left to Alice unless the bot names its own: each entry is one or more word beginnings
/// that must follow one another somewhere in the question ("курс доллар" matches
/// "какой сейчас курс доллара"). The bot gives the current time to the model, so time and date
/// questions are not here.
pub const DEFAULT_SKIP: &[&str] = &[
    "погод",
    "курс доллар",
    "курс евро",
    "курс рубл",
    "курс валют",
    "курс биткоин",
    "курс крипт",
    "пробк",
    "новост",
    "таймер",
    "будильник",
    "напомин",
    "что игра",
    "что за песн",
    "какая песн",
    "кто поет",
    "как называется песн",
    "как называется трек",
];

#[derive(Debug, PartialEq, Eq)]
pub enum Take {
    /// Kept for the bot: Alice has to be silenced.
    Taken,
    /// A topic left to Alice.
    Skipped,
    /// No bot is asking: Alice answers.
    NoBot,
}

/// A phrase of a conversation with the bot's agent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// The agent was called ("позови Витю"); the text is a question said with the call, or "".
    Start,
    /// A phrase said while the conversation goes on.
    Say,
    /// The conversation ends ("пока", "хватит").
    Bye,
}
impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::Start => "start",
            Kind::Say => "say",
            Kind::Bye => "bye",
        }
    }
}

/// Where a conversation stands, for reading a phrase.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Talk {
    /// None goes on: only a call to the agent starts one.
    Off,
    /// One goes on: a phrase that is not a command is for the agent.
    On,
    /// The agent was called by a wake word of its own (`TALK`): the next phrase starts it.
    Called,
}

/// How a speech of the conversation ended (`VOICESTREAM`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Spoken {
    /// To its end; `listen`: the bot wants the conversation to go on.
    Played { listen: bool },
    /// Cut short (Alice listens to a new phrase, a pause).
    Cut,
    /// The card failed.
    Failed,
}

/// What the bot says with each `QUESTIONS`.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Wanted {
    /// The bot's topics left to Alice (normalized), or None for `DEFAULT_SKIP`.
    pub skip: Option<Vec<Vec<String>>>,
    /// The agent's name while conversations are on (`chat=витя`).
    pub name: Option<String>,
    /// "узнай" questions are wanted too (`ask=0` turns them off).
    pub ask: bool,
}

#[derive(Default)]
pub struct Asks {
    inner: Mutex<Inner>,
    wake: Notify,
}

struct Item {
    at: Instant,
    /// None for an "узнай" question.
    kind: Option<Kind>,
    text: String,
}

#[derive(Default)]
struct Inner {
    lease_until: Option<Instant>,
    wanted: Wanted,
    queue: VecDeque<Item>,
    /// A warm-up hint, and whether it is for the conversation.
    warm_at: Option<(Instant, bool)>,
    /// The conversation goes on until then.
    talk_until: Option<Instant>,
    /// It was started by `TALK`: the next phrase is its first.
    called: bool,
}

/// Lower case, `ё` as `е`, words of letters and digits only.
fn words(text: &str) -> Vec<String> {
    text.to_lowercase()
        .replace('ё', "е")
        .split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .map(str::to_owned)
        .collect()
}

fn matches(question: &[String], entry: &[String]) -> bool {
    !entry.is_empty()
        && question.len() >= entry.len()
        && question.windows(entry.len()).any(|window| {
            window
                .iter()
                .zip(entry)
                .all(|(word, start)| word.starts_with(start.as_str()))
        })
}

/// `QUESTIONS`' list argument: `*` for the default topics, `-` for none, or entries separated
/// by commas. Entries are cut to the limits; an invalid list falls back to the default.
pub fn parse_skip(argument: &str) -> Option<Vec<Vec<String>>> {
    match argument.trim() {
        "" | "*" => None,
        "-" => Some(Vec::new()),
        list => {
            let entries: Vec<Vec<String>> = list
                .split(',')
                .map(|entry| {
                    let entry: String = entry.chars().take(MAX_SKIP_CHARS).collect();
                    words(&entry)
                })
                .filter(|entry| !entry.is_empty())
                .take(MAX_SKIP)
                .collect();
            (!entries.is_empty()).then_some(entries)
        }
    }
}

/// The agent's name as the phrases are matched against it: one word of letters, lower case,
/// `ё` as `е`; None when it is not one.
pub fn parse_name(name: &str) -> Option<String> {
    let name = name.trim().to_lowercase().replace('ё', "е");
    let letters = name.chars().count();
    ((2..=MAX_NAME_CHARS).contains(&letters) && name.chars().all(char::is_alphabetic))
        .then_some(name)
}

/// `QUESTIONS <ms> [chat=<name>] [ask=0] <topics>`, without the wait: the options come first
/// (topics never hold `=`), then the topics.
pub fn parse_wanted(argument: &str) -> Wanted {
    let mut wanted = Wanted {
        ask: true,
        ..Wanted::default()
    };
    let mut rest = argument.trim_start();
    while let Some((option, value)) = rest
        .split_whitespace()
        .next()
        .and_then(|token| token.split_once('='))
    {
        match option {
            "chat" => wanted.name = parse_name(value),
            "ask" => wanted.ask = value != "0",
            _ => {}
        }
        let token = rest.split_whitespace().next().unwrap_or("");
        rest = rest[token.len()..].trim_start();
    }
    wanted.skip = parse_skip(rest);
    wanted
}

/// The `QUESTIONS` answer: `{"questions":[...],"warm":false}`, plus `"warm_talk":true` when the
/// hint is for a conversation and `"talk":[{"kind":"say","text":"..."}]` when one goes on.
fn answer(warm: Option<bool>, questions: &[String], talk: &[(Kind, String)]) -> String {
    let mut json = serde_json::json!({ "warm": warm.is_some(), "questions": questions });
    if warm == Some(true) {
        json["warm_talk"] = true.into();
    }
    if !talk.is_empty() {
        json["talk"] = talk
            .iter()
            .map(|(kind, text)| serde_json::json!({ "kind": kind.name(), "text": text }))
            .collect();
    }
    json.to_string()
}

impl Asks {
    fn active(inner: &Inner, now: Instant) -> bool {
        inner.lease_until.is_some_and(|until| now < until)
    }

    fn talking(inner: &Inner, now: Instant) -> bool {
        Self::active(inner, now)
            && inner.wanted.name.is_some()
            && inner.talk_until.is_some_and(|until| now < until)
    }

    fn skipped(inner: &Inner, question: &str) -> bool {
        let question = words(question);
        match &inner.wanted.skip {
            Some(list) => list.iter().any(|entry| matches(&question, entry)),
            None => DEFAULT_SKIP
                .iter()
                .any(|entry| matches(&question, &words(entry))),
        }
    }

    fn push(&self, mut inner: std::sync::MutexGuard<'_, Inner>, item: Item) {
        if inner.queue.len() == MAX_QUEUE {
            inner.queue.pop_front();
        }
        inner.queue.push_back(item);
        inner.warm_at = None;
        drop(inner);
        self.wake.notify_one();
    }

    /// A question Alice recognized: kept for the bot when one is asking and the topic is not hers.
    pub fn take(&self, question: &str) -> Take {
        self.take_at(question, Instant::now())
    }
    fn take_at(&self, question: &str, now: Instant) -> Take {
        let inner = self.inner.lock().unwrap();
        if !Self::active(&inner, now) || !inner.wanted.ask {
            return Take::NoBot;
        }
        if Self::skipped(&inner, question) {
            return Take::Skipped;
        }
        let text = question.chars().take(MAX_CHARS).collect();
        self.push(
            inner,
            Item {
                at: now,
                kind: None,
                text,
            },
        );
        Take::Taken
    }

    /// The agent's name and where the conversation stands, while the bot holds conversations.
    pub fn talk(&self) -> Option<(String, Talk)> {
        self.talk_at(Instant::now())
    }
    fn talk_at(&self, now: Instant) -> Option<(String, Talk)> {
        let inner = self.inner.lock().unwrap();
        let name = inner
            .wanted
            .name
            .clone()
            .filter(|_| Self::active(&inner, now))?;
        let talk = match (Self::talking(&inner, now), inner.called) {
            (false, _) => Talk::Off,
            (true, false) => Talk::On,
            (true, true) => Talk::Called,
        };
        Some((name, talk))
    }

    /// A phrase of a conversation: kept for the bot while it holds conversations, unless the
    /// topic is Alice's (she answers it and the conversation goes on).
    pub fn take_talk(&self, kind: Kind, text: &str) -> Take {
        self.take_talk_at(kind, text, Instant::now())
    }
    fn take_talk_at(&self, kind: Kind, text: &str, now: Instant) -> Take {
        let mut inner = self.inner.lock().unwrap();
        if !Self::active(&inner, now) || inner.wanted.name.is_none() {
            return Take::NoBot;
        }
        inner.called = false;
        match kind {
            Kind::Bye => inner.talk_until = None,
            _ if !text.is_empty() && Self::skipped(&inner, text) => return Take::Skipped,
            _ => inner.talk_until = Some(now + TALK_WAIT),
        }
        let text = text.chars().take(MAX_CHARS).collect();
        self.push(
            inner,
            Item {
                at: now,
                kind: Some(kind),
                text,
            },
        );
        Take::Taken
    }

    /// `TALK`: the agent was called by a wake word of its own. True when the bot holds
    /// conversations (otherwise Alice just listens and answers herself).
    pub fn call(&self) -> bool {
        self.call_at(Instant::now())
    }
    fn call_at(&self, now: Instant) -> bool {
        let mut inner = self.inner.lock().unwrap();
        if !Self::active(&inner, now) || inner.wanted.name.is_none() {
            return false;
        }
        inner.talk_until = Some(now + CALLED_FOR);
        inner.called = true;
        drop(inner);
        self.warm(true);
        true
    }

    /// A command was said: the conversation is over.
    pub fn end_talk(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.talk_until = None;
        inner.called = false;
    }

    /// A speech started playing: an answer of the conversation keeps it going while it plays.
    pub fn speaking(&self) {
        let now = Instant::now();
        let mut inner = self.inner.lock().unwrap();
        if Self::talking(&inner, now) {
            inner.talk_until = Some(now + TALK_SPEAKING);
        }
    }

    /// A speech ended. True when Alice should listen again: an answer of the conversation
    /// played to its end and the bot wants it to go on.
    pub fn spoken(&self, how: Spoken) -> bool {
        self.spoken_at(how, Instant::now())
    }
    fn spoken_at(&self, how: Spoken, now: Instant) -> bool {
        let mut inner = self.inner.lock().unwrap();
        let held = Self::active(&inner, now) && inner.wanted.name.is_some();
        let talking = Self::talking(&inner, now);
        match how {
            // The bot asks for it only for answers of a conversation, so a conversation that
            // ran out while a long answer was prepared goes on too.
            Spoken::Played { listen: true } if held => {
                inner.talk_until = Some(now + TALK_FOLLOW);
                return true;
            }
            Spoken::Played { .. } => inner.talk_until = None,
            Spoken::Cut if talking => inner.talk_until = Some(now + TALK_WAIT),
            Spoken::Failed if talking => inner.talk_until = Some(now + TALK_FOLLOW),
            _ => {}
        }
        false
    }

    /// The bot may get ready to answer: "узнай" heard while the phrase is still being said
    /// (`talk` false), or a conversation phrase is coming (`talk`). True when this is news for
    /// the bot (not a repeat of a hint of the same kind still fresh).
    pub fn warm(&self, talk: bool) -> bool {
        self.warm_at(talk, Instant::now())
    }
    fn warm_at(&self, talk: bool, now: Instant) -> bool {
        let mut inner = self.inner.lock().unwrap();
        let fresh = |(at, kind): (Instant, bool)| kind == talk && now < at + WARM_FOR;
        if !Self::active(&inner, now) || inner.warm_at.is_some_and(fresh) {
            return false;
        }
        inner.warm_at = Some((now, talk));
        drop(inner);
        self.wake.notify_one();
        true
    }

    /// `ASKOFF`: the bot stops asking; Alice answers again at once.
    pub fn release(&self) {
        let mut inner = self.inner.lock().unwrap();
        *inner = Inner::default();
    }

    /// What waits for the bot, as JSON, or None while there is nothing to hand over.
    fn hand_over(inner: &mut Inner, now: Instant) -> Option<String> {
        inner.queue.retain(|item| now < item.at + STALE);
        let warm = inner
            .warm_at
            .take()
            .filter(|(at, _)| now < *at + WARM_FOR)
            .map(|(_, talk)| talk);
        if inner.queue.is_empty() && warm.is_none() {
            return None;
        }
        let (mut questions, mut talk) = (Vec::new(), Vec::new());
        for item in inner.queue.drain(..) {
            match item.kind {
                None => questions.push(item.text),
                Some(kind) => talk.push((kind, item.text)),
            }
        }
        Some(answer(warm, &questions, &talk))
    }

    /// `QUESTIONS <ms> …`: renews the lease, takes what the bot wants and answers as soon as a
    /// question (or a warm-up hint) waits, or with none after `wait`.
    pub async fn collect(&self, wait: Duration, wanted: Wanted) -> String {
        let wait = wait.min(MAX_WAIT);
        let deadline = tokio::time::Instant::now() + wait;
        {
            let mut inner = self.inner.lock().unwrap();
            let until = Instant::now() + wait + LEASE_MARGIN;
            inner.lease_until = Some(inner.lease_until.map_or(until, |old| old.max(until)));
            if wanted.name != inner.wanted.name {
                inner.talk_until = None;
                inner.called = false;
            }
            inner.wanted = wanted;
        }
        loop {
            let woken = self.wake.notified();
            tokio::pin!(woken);
            // Registered before looking, so a question arriving in between is not missed.
            woken.as_mut().enable();
            if let Some(json) = Self::hand_over(&mut self.inner.lock().unwrap(), Instant::now()) {
                return json;
            }
            if tokio::time::timeout_at(deadline, woken).await.is_err() {
                return answer(None, &[], &[]);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn q(texts: &[&str]) -> Vec<String> {
        texts.iter().map(|t| (*t).to_owned()).collect()
    }

    fn active(asks: &Asks, now: Instant) {
        let mut inner = asks.inner.lock().unwrap();
        inner.lease_until = Some(now + Duration::from_secs(300));
        inner.wanted.ask = true;
    }

    fn with_agent(asks: &Asks, now: Instant) {
        active(asks, now);
        asks.inner.lock().unwrap().wanted.name = Some("витя".into());
    }

    fn handed(asks: &Asks, now: Instant) -> Option<String> {
        Asks::hand_over(&mut asks.inner.lock().unwrap(), now)
    }

    #[test]
    fn questions_are_kept_only_while_the_bot_asks() {
        let asks = Asks::default();
        let start = Instant::now();
        assert_eq!(asks.take_at("сколько до Луны", start), Take::NoBot);
        active(&asks, start);
        assert_eq!(asks.take_at("сколько до Луны", start), Take::Taken);
        assert_eq!(
            handed(&asks, start),
            Some(answer(None, &q(&["сколько до Луны"]), &[]))
        );
        // Handed over once.
        assert_eq!(handed(&asks, start), None);
        // Conversations only: "узнай" stays Alice's.
        asks.inner.lock().unwrap().wanted.ask = false;
        assert_eq!(asks.take_at("сколько до Луны", start), Take::NoBot);
        asks.release();
        assert_eq!(asks.take_at("сколько до Луны", start), Take::NoBot);
    }

    #[test]
    fn alices_topics_stay_with_her() {
        let asks = Asks::default();
        let now = Instant::now();
        active(&asks, now);
        for question in [
            "погоду на завтра",
            "какая будет погода в Берлине",
            "курс доллара",
            "какой сейчас курс евро к рублю",
            "есть ли пробки на работу",
            "последние новости",
            "сколько осталось на таймере",
            "что играет",
            "что за песня сейчас",
        ] {
            assert_eq!(asks.take_at(question, now), Take::Skipped, "{question}");
        }
        for question in [
            "сколько лететь до Луны",
            "почему небо голубое",
            "курсы английского в Берлине",
            "который час в Токио",
        ] {
            assert_eq!(asks.take_at(question, now), Take::Taken, "{question}");
        }
    }

    #[test]
    fn the_bot_sets_its_own_topics() {
        assert_eq!(parse_skip("*"), None);
        assert_eq!(parse_skip(""), None);
        assert_eq!(parse_skip("-"), Some(Vec::new()));
        assert_eq!(parse_skip(" , ,"), None);
        assert_eq!(
            parse_skip("Погод, курс Доллар,ёлк"),
            Some(vec![
                vec!["погод".to_owned()],
                vec!["курс".to_owned(), "доллар".to_owned()],
                vec!["елк".to_owned()],
            ])
        );
        let long = vec!["а"; 100].join(",");
        assert_eq!(parse_skip(&long).unwrap().len(), MAX_SKIP);
        let asks = Asks::default();
        let now = Instant::now();
        active(&asks, now);
        asks.inner.lock().unwrap().wanted.skip = parse_skip("-");
        assert_eq!(asks.take_at("погоду на завтра", now), Take::Taken);
        asks.inner.lock().unwrap().wanted.skip = parse_skip("луны");
        assert_eq!(asks.take_at("сколько до Луны", now), Take::Skipped);
        assert_eq!(asks.take_at("погоду на завтра", now), Take::Taken);
    }

    #[test]
    fn the_bots_options_come_before_its_topics() {
        let plain = parse_wanted("*");
        assert_eq!(
            plain,
            Wanted {
                skip: None,
                name: None,
                ask: true
            }
        );
        let wanted = parse_wanted("chat=Витя ask=0 погод, курс доллар");
        assert_eq!(wanted.name.as_deref(), Some("витя"));
        assert!(!wanted.ask);
        assert_eq!(
            wanted.skip,
            Some(vec![
                vec!["погод".to_owned()],
                vec!["курс".to_owned(), "доллар".to_owned()]
            ])
        );
        assert_eq!(parse_wanted("chat=Алёна -").name.as_deref(), Some("алена"));
        assert_eq!(parse_wanted("chat=Алёна -").skip, Some(Vec::new()));
        // A name that cannot be said is no name; unknown options are passed over.
        for bad in [
            "chat=в",
            "chat=r2d2",
            "chat=",
            "chat=оченьоченьдлинноеимяагента",
        ] {
            assert_eq!(parse_wanted(&format!("{bad} *")).name, None, "{bad}");
        }
        assert_eq!(parse_wanted("later=1 ask=1").skip, None);
        assert!(parse_wanted("later=1 ask=1").ask);
    }

    #[test]
    fn old_and_extra_questions_are_dropped() {
        let asks = Asks::default();
        let start = Instant::now();
        active(&asks, start);
        assert_eq!(asks.take_at("первый", start), Take::Taken);
        let later = start + STALE + Duration::from_millis(1);
        active(&asks, later);
        assert_eq!(asks.take_at("второй", later), Take::Taken);
        assert_eq!(
            handed(&asks, later),
            Some(answer(None, &q(&["второй"]), &[]))
        );
        for n in 0..10 {
            asks.take_at(&format!("вопрос {n}"), later);
        }
        let json = handed(&asks, later).unwrap();
        assert!(
            json.contains("вопрос 6") && json.contains("вопрос 9") && !json.contains("вопрос 5")
        );
        let long = "я".repeat(2000);
        asks.take_at(&long, later);
        let json = handed(&asks, later).unwrap();
        assert_eq!(json.matches('я').count(), MAX_CHARS);
    }

    #[test]
    fn a_warm_up_hint_is_handed_over_once_and_only_while_fresh() {
        let asks = Asks::default();
        let start = Instant::now();
        assert!(!asks.warm_at(false, start));
        assert!(
            asks.inner.lock().unwrap().warm_at.is_none(),
            "no bot, no hint"
        );
        active(&asks, start);
        assert!(asks.warm_at(false, start));
        assert!(!asks.warm_at(false, start), "a fresh hint is not repeated");
        assert_eq!(handed(&asks, start), Some(answer(Some(false), &[], &[])));
        asks.warm_at(false, start);
        assert_eq!(handed(&asks, start + WARM_FOR), None);
        // The question itself replaces a hint that is still waiting.
        asks.warm_at(false, start + WARM_FOR * 2);
        asks.take_at("сколько до Луны", start + WARM_FOR * 2);
        assert_eq!(
            handed(&asks, start + WARM_FOR * 2),
            Some(answer(None, &q(&["сколько до Луны"]), &[]))
        );
        // A hint for a conversation is news even right after one for "узнай".
        let later = start + WARM_FOR * 4;
        assert!(asks.warm_at(false, later));
        assert!(asks.warm_at(true, later));
        assert_eq!(handed(&asks, later), Some(answer(Some(true), &[], &[])));
        assert!(handed(&asks, later).is_none());
    }

    #[test]
    fn a_conversation_is_held_only_while_the_bot_names_its_agent() {
        let asks = Asks::default();
        let now = Instant::now();
        assert_eq!(asks.talk_at(now), None);
        assert_eq!(asks.take_talk_at(Kind::Start, "", now), Take::NoBot);
        assert!(!asks.call_at(now));
        active(&asks, now);
        assert_eq!(asks.talk_at(now), None, "no name, no conversations");
        assert_eq!(asks.take_talk_at(Kind::Start, "", now), Take::NoBot);
        with_agent(&asks, now);
        assert_eq!(asks.talk_at(now), Some(("витя".into(), Talk::Off)));
        assert_eq!(asks.take_talk_at(Kind::Start, "", now), Take::Taken);
        assert_eq!(asks.talk_at(now), Some(("витя".into(), Talk::On)));
        assert_eq!(
            handed(&asks, now),
            Some(answer(None, &[], &[(Kind::Start, String::new())]))
        );
        assert!(
            handed(&asks, now).is_none_or(|json| !json.contains("talk")),
            "handed over once"
        );
        // The phrase is said while the bot answers: still the conversation.
        let soon = now + TALK_WAIT - Duration::from_millis(1);
        assert_eq!(asks.talk_at(soon).unwrap().1, Talk::On);
        assert_eq!(asks.talk_at(now + TALK_WAIT).unwrap().1, Talk::Off);
        // Alice's topics stay hers, and the conversation goes on.
        assert_eq!(
            asks.take_talk_at(Kind::Say, "а погода завтра", soon),
            Take::Skipped
        );
        assert_eq!(asks.talk_at(soon).unwrap().1, Talk::On);
        // A new name (or none) ends what went on.
        let json = futures_now(asks.collect(Duration::ZERO, parse_wanted("chat=маша *")));
        assert!(!json.contains("talk"));
        assert_eq!(asks.talk_at(soon).unwrap(), ("маша".into(), Talk::Off));
    }

    fn futures_now(future: impl std::future::Future<Output = String>) -> String {
        tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap()
            .block_on(future)
    }

    #[test]
    fn answers_keep_the_conversation_going_and_listening() {
        let asks = Asks::default();
        let now = Instant::now();
        with_agent(&asks, now);
        asks.take_talk_at(Kind::Say, "почему небо синее", now);
        handed(&asks, now);
        // While the answer plays, a long one included.
        asks.speaking();
        let playing = Instant::now() + TALK_SPEAKING - Duration::from_secs(1);
        assert_eq!(asks.talk_at(playing).unwrap().1, Talk::On);
        // Played to its end with the bot asking for more: Alice listens again.
        let end = Instant::now();
        assert!(asks.spoken_at(Spoken::Played { listen: true }, end));
        assert_eq!(
            asks.talk_at(end + TALK_FOLLOW - Duration::from_millis(1))
                .unwrap()
                .1,
            Talk::On
        );
        assert_eq!(asks.talk_at(end + TALK_FOLLOW).unwrap().1, Talk::Off);
        // Cut short by a new phrase: that phrase belongs to the conversation.
        assert!(!asks.spoken_at(Spoken::Cut, end));
        assert_eq!(
            asks.talk_at(end + TALK_WAIT - Duration::from_millis(1))
                .unwrap()
                .1,
            Talk::On
        );
        // The last answer (the bot's limit, or a goodbye) ends it.
        assert!(!asks.spoken_at(Spoken::Played { listen: false }, end));
        assert_eq!(asks.talk_at(end).unwrap().1, Talk::Off);
        // Speech that is not part of a conversation changes nothing.
        assert!(!asks.spoken_at(Spoken::Failed, end));
        assert!(!asks.spoken_at(Spoken::Cut, end));
        assert_eq!(asks.talk_at(end).unwrap().1, Talk::Off);
        // Without a bot holding conversations, no listening again.
        asks.release();
        assert!(!asks.spoken_at(Spoken::Played { listen: true }, end));
    }

    #[test]
    fn goodbyes_and_commands_end_the_conversation() {
        let asks = Asks::default();
        let now = Instant::now();
        with_agent(&asks, now);
        asks.take_talk_at(Kind::Start, "почему трава зеленая", now);
        assert_eq!(asks.take_talk_at(Kind::Bye, "пока", now), Take::Taken);
        assert_eq!(asks.talk_at(now).unwrap().1, Talk::Off);
        assert_eq!(
            handed(&asks, now),
            Some(answer(
                None,
                &[],
                &[
                    (Kind::Start, "почему трава зеленая".into()),
                    (Kind::Bye, "пока".into())
                ]
            ))
        );
        asks.take_talk_at(Kind::Start, "", now);
        asks.end_talk();
        assert_eq!(asks.talk_at(now).unwrap().1, Talk::Off);
    }

    #[test]
    fn a_wake_word_of_its_own_calls_the_agent() {
        let asks = Asks::default();
        let now = Instant::now();
        with_agent(&asks, now);
        assert!(asks.call_at(now));
        assert_eq!(asks.talk_at(now).unwrap().1, Talk::Called);
        assert_eq!(asks.talk_at(now + CALLED_FOR).unwrap().1, Talk::Off);
        // The bot opens its session right away; the phrase then starts the conversation.
        assert!(
            handed(&asks, Instant::now())
                .unwrap()
                .contains("\"warm_talk\":true")
        );
        assert_eq!(
            asks.take_talk_at(Kind::Start, "давай поговорим", now),
            Take::Taken
        );
        assert_eq!(asks.talk_at(now).unwrap().1, Talk::On);
    }

    #[tokio::test]
    async fn a_waiting_bot_gets_the_question_at_once() {
        let asks = std::sync::Arc::new(Asks::default());
        let started = Instant::now();
        let waiter = {
            let asks = asks.clone();
            tokio::spawn(async move {
                asks.collect(Duration::from_secs(5), parse_wanted("*"))
                    .await
            })
        };
        // The lease starts with the wait.
        for _ in 0..100 {
            if asks.take("сколько до Луны") == Take::Taken {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let json = tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(json, answer(None, &q(&["сколько до Луны"]), &[]));
        assert!(started.elapsed() < Duration::from_secs(2));
        // Nothing waits: the poll ends empty after its wait.
        let empty = asks
            .collect(Duration::from_millis(30), parse_wanted("*"))
            .await;
        assert_eq!(empty, answer(None, &[], &[]));
        assert_eq!(empty, r#"{"questions":[],"warm":false}"#);
        // The wait is bounded.
        let capped = Instant::now();
        let _ = tokio::time::timeout(
            Duration::from_millis(50),
            asks.collect(Duration::from_secs(3600), parse_wanted("*")),
        )
        .await;
        let lease = asks.inner.lock().unwrap().lease_until.unwrap();
        assert!(lease <= capped + MAX_WAIT + LEASE_MARGIN + Duration::from_millis(50));
    }
}
