//! Questions for the Telegram bot: "Алиса, узнай, сколько лететь до Луны".
//! While the bot keeps asking (`QUESTIONS`, a long poll that renews a lease), soundiya takes
//! such phrases from Alice and hands each over the moment she has recognized it; with no bot
//! asking she answers them herself, as before. Topics she knows better than a language model
//! without the internet (weather, exchange rates, traffic, news, timers) stay hers.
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

#[derive(Default)]
pub struct Asks {
    inner: Mutex<Inner>,
    wake: Notify,
}

#[derive(Default)]
struct Inner {
    lease_until: Option<Instant>,
    /// The bot's list (normalized), or None for `DEFAULT_SKIP`.
    skip: Option<Vec<Vec<String>>>,
    queue: VecDeque<(Instant, String)>,
    warm_at: Option<Instant>,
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

/// The `QUESTIONS` answer: `{"questions":[...],"warm":false}`.
fn answer(warm: bool, questions: &[String]) -> String {
    serde_json::json!({ "warm": warm, "questions": questions }).to_string()
}

impl Asks {
    fn active(inner: &Inner, now: Instant) -> bool {
        inner.lease_until.is_some_and(|until| now < until)
    }

    fn skipped(inner: &Inner, question: &str) -> bool {
        let question = words(question);
        match &inner.skip {
            Some(list) => list.iter().any(|entry| matches(&question, entry)),
            None => DEFAULT_SKIP
                .iter()
                .any(|entry| matches(&question, &words(entry))),
        }
    }

    /// A question Alice recognized: kept for the bot when one is asking and the topic is not hers.
    pub fn take(&self, question: &str) -> Take {
        self.take_at(question, Instant::now())
    }
    fn take_at(&self, question: &str, now: Instant) -> Take {
        let mut inner = self.inner.lock().unwrap();
        if !Self::active(&inner, now) {
            return Take::NoBot;
        }
        if Self::skipped(&inner, question) {
            return Take::Skipped;
        }
        if inner.queue.len() == MAX_QUEUE {
            inner.queue.pop_front();
        }
        inner
            .queue
            .push_back((now, question.chars().take(MAX_CHARS).collect()));
        inner.warm_at = None;
        drop(inner);
        self.wake.notify_one();
        Take::Taken
    }

    /// "узнай" heard while the phrase is still being said: the bot may get ready to answer.
    /// True when this is news for the bot (not a repeat of a hint still fresh).
    pub fn warm(&self) -> bool {
        self.warm_at(Instant::now())
    }
    fn warm_at(&self, now: Instant) -> bool {
        let mut inner = self.inner.lock().unwrap();
        if !Self::active(&inner, now) || inner.warm_at.is_some_and(|at| now < at + WARM_FOR) {
            return false;
        }
        inner.warm_at = Some(now);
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
        inner.queue.retain(|(at, _)| now < *at + STALE);
        let warm = inner.warm_at.take().is_some_and(|at| now < at + WARM_FOR);
        if inner.queue.is_empty() && !warm {
            return None;
        }
        let questions: Vec<String> = inner.queue.drain(..).map(|(_, text)| text).collect();
        Some(answer(warm, &questions))
    }

    /// `QUESTIONS <ms> <list>`: renews the lease, sets the topics left to Alice and answers as
    /// soon as a question (or a warm-up hint) waits, or with none after `wait`.
    pub async fn collect(&self, wait: Duration, skip: Option<Vec<Vec<String>>>) -> String {
        let wait = wait.min(MAX_WAIT);
        let deadline = tokio::time::Instant::now() + wait;
        {
            let mut inner = self.inner.lock().unwrap();
            let until = Instant::now() + wait + LEASE_MARGIN;
            inner.lease_until = Some(inner.lease_until.map_or(until, |old| old.max(until)));
            inner.skip = skip;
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
                return answer(false, &[]);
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
        asks.inner.lock().unwrap().lease_until = Some(now + Duration::from_secs(30));
    }

    #[test]
    fn questions_are_kept_only_while_the_bot_asks() {
        let asks = Asks::default();
        let start = Instant::now();
        assert_eq!(asks.take_at("сколько до Луны", start), Take::NoBot);
        active(&asks, start);
        assert_eq!(asks.take_at("сколько до Луны", start), Take::Taken);
        assert_eq!(
            Asks::hand_over(&mut asks.inner.lock().unwrap(), start),
            Some(answer(false, &q(&["сколько до Луны"])))
        );
        // Handed over once.
        assert_eq!(
            Asks::hand_over(&mut asks.inner.lock().unwrap(), start),
            None
        );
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
        asks.inner.lock().unwrap().skip = parse_skip("-");
        assert_eq!(asks.take_at("погоду на завтра", now), Take::Taken);
        asks.inner.lock().unwrap().skip = parse_skip("луны");
        assert_eq!(asks.take_at("сколько до Луны", now), Take::Skipped);
        assert_eq!(asks.take_at("погоду на завтра", now), Take::Taken);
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
            Asks::hand_over(&mut asks.inner.lock().unwrap(), later),
            Some(answer(false, &q(&["второй"])))
        );
        for n in 0..10 {
            asks.take_at(&format!("вопрос {n}"), later);
        }
        let json = Asks::hand_over(&mut asks.inner.lock().unwrap(), later).unwrap();
        assert!(
            json.contains("вопрос 6") && json.contains("вопрос 9") && !json.contains("вопрос 5")
        );
        let long = "я".repeat(2000);
        asks.take_at(&long, later);
        let json = Asks::hand_over(&mut asks.inner.lock().unwrap(), later).unwrap();
        assert_eq!(json.matches('я').count(), MAX_CHARS);
    }

    #[test]
    fn a_warm_up_hint_is_handed_over_once_and_only_while_fresh() {
        let asks = Asks::default();
        let start = Instant::now();
        assert!(!asks.warm_at(start));
        assert!(
            asks.inner.lock().unwrap().warm_at.is_none(),
            "no bot, no hint"
        );
        active(&asks, start);
        assert!(asks.warm_at(start));
        assert!(!asks.warm_at(start), "a fresh hint is not repeated");
        assert_eq!(
            Asks::hand_over(&mut asks.inner.lock().unwrap(), start),
            Some(answer(true, &[]))
        );
        asks.warm_at(start);
        assert_eq!(
            Asks::hand_over(&mut asks.inner.lock().unwrap(), start + WARM_FOR),
            None
        );
        // The question itself replaces a hint that is still waiting.
        asks.warm_at(start + WARM_FOR * 2);
        asks.take_at("сколько до Луны", start + WARM_FOR * 2);
        assert_eq!(
            Asks::hand_over(&mut asks.inner.lock().unwrap(), start + WARM_FOR * 2),
            Some(answer(false, &q(&["сколько до Луны"])))
        );
    }

    #[tokio::test]
    async fn a_waiting_bot_gets_the_question_at_once() {
        let asks = std::sync::Arc::new(Asks::default());
        let started = Instant::now();
        let waiter = {
            let asks = asks.clone();
            tokio::spawn(async move { asks.collect(Duration::from_secs(5), None).await })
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
        assert_eq!(json, answer(false, &q(&["сколько до Луны"])));
        assert!(started.elapsed() < Duration::from_secs(2));
        // Nothing waits: the poll ends empty after its wait.
        let empty = asks.collect(Duration::from_millis(30), None).await;
        assert_eq!(empty, answer(false, &[]));
        // The wait is bounded.
        let capped = Instant::now();
        let _ = tokio::time::timeout(
            Duration::from_millis(50),
            asks.collect(Duration::from_secs(3600), None),
        )
        .await;
        let lease = asks.inner.lock().unwrap().lease_until.unwrap();
        assert!(lease <= capped + MAX_WAIT + LEASE_MARGIN + Duration::from_millis(50));
    }
}
