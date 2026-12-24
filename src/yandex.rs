//! Yandex Music with the listener's own Plus account: the sign-in by a code, search, what the
//! account likes, and the audio (MP3, one file). The requests are those of the Android app,
//! as YaJarvis makes them; they go past the DPI bypass, which these servers do not need.
use crate::{
    md5,
    player::Fresh,
    soundcloud::{Codec, Stream, Track},
    wave::{self, Settings},
};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

const API: &str = "https://api.music.yandex.net";
const OAUTH: &str = "https://oauth.yandex.ru";
const APP: &str = "YandexMusicAndroid/24023621";
/// The Yandex Music app's OAuth client: public, the same in every copy of the app and in the
/// open libraries for this API; not a secret of anyone's.
const APP_CLIENT_ID: &str = "23cabbbdc6cd418abb4b39c32c41195d"; // gitleaks:allow -- public app client
const APP_CLIENT_SECRET: &str = "53bc75238f0c4d08a118e51fe9203300"; // gitleaks:allow -- public app client
/// What the app signs the links to the audio with; as public as the client above.
const LINK_SALT: &str = "XGRlBW9FXlekgbPrRHuSiA"; // gitleaks:allow -- public, the same for everyone
/// The sign-in, kept between starts.
const AUTH_FILE: &str = "yandex-auth.json";
/// Answers past this are refused.
const MAX_REPLY: usize = 8 << 20;
/// Liked tracks taken at most, the newest first, and tracks of an album or an artist.
pub const MAX_LIKED: usize = 200;
/// Liked albums and artists listed at most.
const MAX_SHELF: usize = 100;
/// Tracks asked about at once.
const BATCH: usize = 100;
/// Tracks listed lately are remembered, so the panel can play them by id; the memory starts
/// over past this many.
const REMEMBERED: usize = 1000;
/// Whether the account has Plus is asked again this often.
const ACCOUNT_FOR: Duration = Duration::from_secs(3600);
/// Tracks of the wave taken from one answer at most.
const MAX_WAVE: usize = 25;
const WAVE_FROM: &str = "radio-mobile-user-onyourwave-default";
/// The best MP3 there is; higher rates come only in other formats.
const MAX_BITRATE: u64 = 320;

const SIGN_IN_FIRST: &str = "not signed in to Yandex Music (the panel: Подключения)";
const NEEDS_PLUS: &str = "Yandex Music gives only a preview: the account needs Plus";

#[derive(Clone, Default, serde::Serialize, serde::Deserialize)]
struct Saved {
    token: String,
    /// The account's number, a part of the addresses of its likes; 0 until it was asked for.
    #[serde(default)]
    uid: u64,
    #[serde(default)]
    plus: bool,
}

#[derive(Default)]
struct Login {
    code: String,
    url: String,
    until: Option<Instant>,
    error: String,
    task: Option<tokio::task::AbortHandle>,
}

pub struct Yandex {
    http: reqwest::Client,
    media: reqwest::Client,
    api: String,
    oauth: String,
    state_dir: PathBuf,
    saved: Mutex<Option<Saved>>,
    /// When the account was last asked about.
    asked: tokio::sync::Mutex<Option<Instant>>,
    login: Mutex<Login>,
    /// Tracks listed lately, by id.
    listed: Mutex<HashMap<String, Track>>,
    /// «Моя волна»: its session, and which session and batch each of its tracks came from.
    session: Mutex<String>,
    waved: Mutex<HashMap<String, Waved>>,
    /// A second of waiting for the code; shorter in tests.
    second: Duration,
}

/// Where a track of the wave is from: Yandex is told by these how it was received.
#[derive(Clone)]
struct Waved {
    session: String,
    batch: String,
    key: String,
}

/// A request's body.
enum Body<'a> {
    None,
    Form(&'a [(&'a str, &'a str)]),
    Json(Value),
}

/// What a list of tracks belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Album,
    Artist,
    /// Its id is the owner's number and its own: `77:3`.
    Playlist,
}

/// An album, an artist or a playlist, as the panel lists it.
#[derive(serde::Serialize, Debug, Clone, PartialEq, Eq)]
pub struct Shelved {
    pub id: String,
    pub title: String,
    /// An album's artist; empty for the others.
    pub artist: String,
    pub count: u64,
    pub art: String,
}

/// A track, album or artist id: a number, or for the listener's own uploads letters too.
pub fn valid_id(id: &str) -> bool {
    (1..=64).contains(&id.len()) && id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

/// A playlist's owner and its number among theirs.
fn playlist_of(id: &str) -> Option<(&str, &str)> {
    let number = |s: &str| (1..=20).contains(&s.len()) && s.bytes().all(|b| b.is_ascii_digit());
    id.split_once(':')
        .filter(|(owner, kind)| number(owner) && number(kind))
}

/// `album <id>`, `artist <id>` or `playlist <owner>:<number>`.
pub fn list_of(argument: &str) -> Option<(Kind, String)> {
    let (kind, id) = argument.trim().split_once(' ')?;
    let kind = match kind {
        "album" => Kind::Album,
        "artist" => Kind::Artist,
        "playlist" => return playlist_of(id).map(|_| (Kind::Playlist, id.to_owned())),
        _ => return None,
    };
    valid_id(id).then(|| (kind, id.to_owned()))
}

/// An id as the answers have it: a number, a string, or "track:album".
fn id_of(value: &Value) -> Option<String> {
    let id = match value {
        Value::Number(n) => n.as_u64()?.to_string(),
        Value::String(s) => s.split(':').next().unwrap_or_default().trim().to_owned(),
        _ => return None,
    };
    valid_id(&id).then_some(id)
}

fn text(value: &Value) -> String {
    value
        .as_str()
        .unwrap_or_default()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

/// A cover's address ("avatars.yandex.net/…/%%", the size to be put in), from Yandex only.
fn cover(values: &[&Value]) -> String {
    let Some(uri) = values
        .iter()
        .filter_map(|v| v.as_str())
        .find(|s| !s.is_empty())
    else {
        return String::new();
    };
    let uri = uri.replace("%%", "400x400");
    let url = if uri.contains("://") {
        uri
    } else {
        format!("https://{}", uri.trim_start_matches('/'))
    };
    let ours = reqwest::Url::parse(&url).is_ok_and(|u| {
        u.scheme() == "https" && u.host_str().is_some_and(|h| h.ends_with(".yandex.net"))
    });
    if ours { url } else { String::new() }
}

/// An artist of a track: `YMLIST artist <id>` gives the songs.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
pub struct Artist {
    pub id: String,
    pub name: String,
}

/// The artists of a track that have a page of their own.
fn artists_with_ids(value: &Value) -> Vec<Artist> {
    let list = value["artists"].as_array().into_iter().flatten();
    list.filter_map(|a| {
        Some(Artist {
            id: id_of(&a["id"]).filter(|id| id != "0")?,
            name: Some(text(&a["name"])).filter(|name| !name.is_empty())?,
        })
    })
    .collect()
}

fn artists(value: &Value) -> String {
    let names: Vec<String> = value["artists"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|a| text(&a["name"]))
        .filter(|name| !name.is_empty())
        .collect();
    names.join(", ")
}

/// A title with its version: "Песня (Remix)".
fn title(value: &Value) -> String {
    let (title, version) = (text(&value["title"]), text(&value["version"]));
    if title.is_empty() || version.is_empty() {
        title
    } else {
        format!("{title} ({version})")
    }
}

/// A track of an answer, by itself or as `{"track": …}`; `None` for one that cannot be played.
fn track(value: &Value) -> Option<Track> {
    let value = if value["track"].is_object() {
        &value["track"]
    } else {
        value
    };
    if value["available"] == false {
        return None;
    }
    let id = id_of(&value["id"])?;
    let title = Some(title(value)).filter(|t| !t.is_empty())?;
    let album = &value["albums"][0];
    let mut track = Track::from_yandex(
        id,
        id_of(&album["id"]),
        title,
        artists(value),
        value["durationMs"].as_u64().unwrap_or(0),
        cover(&[&value["coverUri"], &value["ogImage"], &album["coverUri"]]),
    );
    track.artists = artists_with_ids(value);
    Some(track)
}

fn tracks_of(list: &Value, limit: usize) -> Vec<Track> {
    list.as_array()
        .into_iter()
        .flatten()
        .filter_map(track)
        .take(limit)
        .collect()
}

/// The liked albums (`{"album": …}` each) or artists (`{"artist": …}`) of an answer.
fn shelf(list: &Value, kind: Kind) -> Vec<Shelved> {
    let key = if kind == Kind::Album {
        "album"
    } else {
        "artist"
    };
    list.as_array()
        .into_iter()
        .flatten()
        .filter_map(|item| {
            let item = if item[key].is_object() {
                &item[key]
            } else {
                item
            };
            let name = if kind == Kind::Album {
                title(item)
            } else {
                text(&item["name"])
            };
            Some(Shelved {
                id: id_of(&item["id"])?,
                title: Some(name).filter(|t| !t.is_empty())?,
                artist: if kind == Kind::Album {
                    artists(item)
                } else {
                    String::new()
                },
                count: item["trackCount"]
                    .as_u64()
                    .or(item["counts"]["tracks"].as_u64())
                    .unwrap_or(0),
                art: cover(&[&item["coverUri"], &item["cover"]["uri"], &item["ogImage"]]),
            })
        })
        .take(MAX_SHELF)
        .collect()
}

/// A playlist, as the account's list or the feed has it; an empty one is left out.
fn playlist(value: &Value) -> Option<Shelved> {
    let number = |v: &Value| v.as_u64().or_else(|| v.as_str()?.parse().ok());
    let owner = number(&value["owner"]["uid"]).or_else(|| number(&value["uid"]))?;
    let count = number(&value["trackCount"]);
    if count == Some(0) {
        return None;
    }
    let cover_of = &value["cover"];
    Some(Shelved {
        id: format!("{owner}:{}", number(&value["kind"])?),
        title: Some(text(&value["title"])).filter(|t| !t.is_empty())?,
        artist: String::new(),
        count: count.unwrap_or(0),
        art: cover(&[
            &cover_of["uri"],
            &value["coverUri"],
            &value["ogImage"],
            &cover_of["itemsUri"][0],
        ]),
    })
}

/// How the wave names a track: `track:album`, the album if it is known.
fn wave_key(track: &Track) -> Option<String> {
    let id = track.yandex.as_ref()?;
    let album = track
        .url
        .split_once("/album/")
        .and_then(|(_, rest)| rest.split('/').next());
    Some(album.map_or_else(|| id.clone(), |album| format!("{id}:{album}")))
}

/// A session's id goes into addresses: nothing that would change where they lead.
fn session_id(value: &Value) -> Option<String> {
    let id = value.as_str()?;
    let plain = |b: u8| b.is_ascii_alphanumeric() || b"-_.:=".contains(&b);
    ((1..=200).contains(&id.len()) && id.bytes().all(plain) && !id.starts_with('.'))
        .then(|| id.to_owned())
}

/// Of the formats of a track, the address that tells where its best MP3 is, and its bitrate.
/// Without Plus there are only previews of half a minute, and those are not played.
fn best_mp3(formats: &Value) -> Result<(String, u64), String> {
    let formats: Vec<&Value> = formats.as_array().into_iter().flatten().collect();
    let mp3 =
        |f: &&&Value| f["codec"] == "mp3" && f["downloadInfoUrl"].as_str().is_some_and(secure);
    if !formats.is_empty() && formats.iter().all(|f| f["preview"] == true) {
        return Err(NEEDS_PLUS.into());
    }
    formats
        .iter()
        .filter(mp3)
        .filter(|f| f["preview"] != true)
        .map(|f| (f["bitrateInKbps"].as_u64().unwrap_or(0), f))
        .filter(|(rate, _)| *rate <= MAX_BITRATE)
        .max_by_key(|(rate, _)| *rate)
        .map(|(rate, f)| {
            (
                f["downloadInfoUrl"].as_str().unwrap_or_default().to_owned(),
                rate,
            )
        })
        .ok_or_else(|| "Yandex Music gave no MP3 for this track".to_owned())
}

/// HTTPS to a plain host; no sign-in goes to these addresses. A test's own server will do too.
fn secure(url: &str) -> bool {
    reqwest::Url::parse(url).is_ok_and(|u| {
        let own = cfg!(test) && u.host_str() == Some("127.0.0.1");
        (u.scheme() == "https" && u.port().is_none() || own)
            && u.username().is_empty()
            && u.password().is_none()
    })
}

/// The link to the audio from the answer that tells where it is: JSON or XML with `host`,
/// `path`, `ts` and `s`, signed as the app signs it.
fn mp3_link(answer: &str) -> Result<String, String> {
    let parsed: Value = serde_json::from_str(answer).unwrap_or_default();
    let part = |name: &str| -> Option<String> {
        let part = match &parsed[name] {
            Value::String(s) => s.clone(),
            Value::Number(n) => n.to_string(),
            _ => {
                let from = answer.find(&format!("<{name}>"))? + name.len() + 2;
                let rest = &answer[from..];
                rest[..rest.find("</")?].to_owned()
            }
        };
        Some(part.trim().to_owned()).filter(|p| !p.is_empty())
    };
    let bad = || "Yandex Music: no link in the answer".to_owned();
    let (host, path) = (part("host").ok_or_else(bad)?, part("path").ok_or_else(bad)?);
    let (ts, s) = (part("ts").ok_or_else(bad)?, part("s").ok_or_else(bad)?);
    let path = path.trim_start_matches('/');
    let sign = md5::hex(format!("{LINK_SALT}{path}{s}").as_bytes());
    let link = format!("https://{host}/get-mp3/{sign}/{ts}/{path}");
    // The host stays the host whatever the other parts hold.
    let right = secure(&link)
        && reqwest::Url::parse(&link).is_ok_and(|u| u.host_str() == Some(host.as_str()));
    if right { Ok(link) } else { Err(bad()) }
}

/// Yandex's page for the code; ya.ru/device whatever else the answer says.
fn verification_url(reply: &Value) -> String {
    ["verification_url", "verification_uri"]
        .iter()
        .filter_map(|key| reply[key].as_str())
        .find(|url| {
            reqwest::Url::parse(url).is_ok_and(|u| {
                u.scheme() == "https"
                    && u.host_str().is_some_and(|h| {
                        ["ya.ru", "yandex.ru", "yandex.com"].iter().any(|own| {
                            h == *own || h.strip_suffix(own).is_some_and(|sub| sub.ends_with('.'))
                        })
                    })
            })
        })
        .unwrap_or("https://ya.ru/device")
        .to_owned()
}

impl Yandex {
    pub fn new(state_dir: PathBuf) -> Result<Self, String> {
        Self::at(state_dir, API, OAUTH, Duration::from_secs(1))
    }

    fn at(state_dir: PathBuf, api: &str, oauth: &str, second: Duration) -> Result<Self, String> {
        let build = |timeout: Option<Duration>| {
            let mut builder = reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(15))
                .no_proxy();
            if let Some(timeout) = timeout {
                builder = builder.timeout(timeout);
            }
            builder.build().map_err(|e| e.to_string())
        };
        let saved = std::fs::read(state_dir.join(AUTH_FILE))
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Saved>(&bytes).ok())
            .filter(|s| !s.token.is_empty());
        Ok(Self {
            http: build(Some(Duration::from_secs(20)))?,
            // Audio bodies are long: no whole-request timeout.
            media: build(None)?,
            api: api.to_owned(),
            oauth: oauth.to_owned(),
            state_dir,
            saved: Mutex::new(saved),
            asked: tokio::sync::Mutex::default(),
            login: Mutex::default(),
            listed: Mutex::default(),
            session: Mutex::default(),
            waved: Mutex::default(),
            second,
        })
    }

    /// The client the player downloads the audio with.
    pub fn media_http(&self) -> reqwest::Client {
        self.media.clone()
    }

    async fn read(
        mut response: reqwest::Response,
    ) -> Result<(reqwest::StatusCode, Vec<u8>), String> {
        let status = response.status();
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|e| format!("Yandex: {}", e.without_url()))?
        {
            if body.len() + chunk.len() > MAX_REPLY {
                return Err("Yandex: the answer is too large".into());
            }
            body.extend_from_slice(&chunk);
        }
        Ok((status, body))
    }

    fn account_now(&self) -> Result<Saved, String> {
        self.saved
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| SIGN_IN_FIRST.to_owned())
    }

    /// An API call with the account's token: a GET, or a POST of `form`; its `result`.
    async fn call(
        &self,
        path: &str,
        query: &[(&str, &str)],
        form: Option<&[(&str, &str)]>,
    ) -> Result<Value, String> {
        self.send(path, query, form.map_or(Body::None, Body::Form))
            .await
    }

    /// The same, with a body of either kind.
    async fn send(
        &self,
        path: &str,
        query: &[(&str, &str)],
        body: Body<'_>,
    ) -> Result<Value, String> {
        let token = self.account_now()?.token;
        let url = format!("{}{path}", self.api);
        let request = match body {
            Body::None => self.http.get(url),
            Body::Form(form) => self.http.post(url).form(form),
            Body::Json(value) => self
                .http
                .post(url)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(value.to_string()),
        };
        let response = request
            .query(query)
            .header(reqwest::header::AUTHORIZATION, format!("OAuth {token}"))
            .header("X-Yandex-Music-Client", APP)
            .header(reqwest::header::ACCEPT_LANGUAGE, "ru")
            .send()
            .await
            .map_err(|e| format!("Yandex Music: {}", e.without_url()))?;
        let (status, body) = Self::read(response).await?;
        if status == reqwest::StatusCode::UNAUTHORIZED {
            return Err("the Yandex sign-in is no longer valid; sign in again".into());
        }
        let mut value: Value = serde_json::from_slice(&body).map_err(|_| {
            format!(
                "Yandex Music answered {} with something unreadable",
                status.as_u16()
            )
        })?;
        let error = &value["error"];
        // Mostly in "error"; a track that may not be played says so in "result".
        let refusal = if status.is_success() {
            &Value::Null
        } else {
            &value["result"]["message"]
        };
        let said = [&error["message"], &error["name"], error, refusal]
            .into_iter()
            .find_map(|e| e.as_str().filter(|e| !e.is_empty()))
            .unwrap_or_default();
        if !status.is_success() || !said.is_empty() {
            return Err(format!("Yandex Music: HTTP {} {}", status.as_u16(), said)
                .trim()
                .to_owned());
        }
        Ok(if value["result"].is_null() {
            value
        } else {
            value["result"].take()
        })
    }

    /// The account, with its number and whether it has Plus, asked again once in a while.
    async fn account(&self) -> Result<Saved, String> {
        let mut asked = self.asked.lock().await;
        let known = self.account_now()?;
        if known.uid != 0 && asked.is_some_and(|at| at.elapsed() < ACCOUNT_FOR) {
            return Ok(known);
        }
        let status = match self.call("/account/status", &[], None).await {
            Ok(status) => status,
            // What was known goes on being used until Yandex answers.
            Err(_) if known.uid != 0 => return Ok(known),
            Err(e) => return Err(e),
        };
        let uid = &status["account"]["uid"];
        let uid = uid
            .as_u64()
            .or_else(|| uid.as_str()?.parse().ok())
            .filter(|&uid| uid != 0);
        let fresh = Saved {
            uid: uid.ok_or("Yandex Music did not name the account")?,
            plus: status["plus"]["hasPlus"] == true
                || status["subscription"]["autoRenewable"]
                    .as_array()
                    .is_some_and(|a| !a.is_empty()),
            token: known.token.clone(),
        };
        *asked = Some(Instant::now());
        if (fresh.uid, fresh.plus) != (known.uid, known.plus) {
            self.save(&fresh)?;
        }
        *self.saved.lock().unwrap() = Some(fresh.clone());
        Ok(fresh)
    }

    fn remember(&self, tracks: &[Track]) {
        let mut listed = self.listed.lock().unwrap();
        if listed.len() + tracks.len() > REMEMBERED {
            listed.clear();
        }
        for track in tracks {
            if let Some(id) = &track.yandex {
                listed.insert(id.clone(), track.clone());
            }
        }
    }

    pub async fn search(&self, query: &str, limit: usize) -> Result<Vec<Track>, String> {
        let query = [
            ("type", "track"),
            ("text", query),
            ("page", "0"),
            ("nocorrect", "false"),
        ];
        let found = self.call("/search", &query, None).await?;
        let tracks = tracks_of(&found["tracks"]["results"], limit);
        self.remember(&tracks);
        Ok(tracks)
    }

    /// These tracks, in this order: from what was listed lately, or else as Yandex describes
    /// them. Those that cannot be played are left out.
    pub async fn tracks(&self, ids: &[String]) -> Result<Vec<Track>, String> {
        let unknown: Vec<&str> = {
            let listed = self.listed.lock().unwrap();
            ids.iter()
                .filter(|id| valid_id(id) && !listed.contains_key(*id))
                .map(String::as_str)
                .collect()
        };
        let mut found: HashMap<String, Track> = HashMap::new();
        for batch in unknown.chunks(BATCH) {
            let answer = self
                .call("/tracks", &[], Some(&[("track-ids", &batch.join(","))]))
                .await?;
            let tracks = tracks_of(&answer, BATCH);
            found.extend(
                tracks
                    .into_iter()
                    .filter_map(|t| Some((t.yandex.clone()?, t))),
            );
        }
        let tracks: Vec<Track> = {
            let listed = self.listed.lock().unwrap();
            ids.iter()
                .filter_map(|id| found.get(id).or_else(|| listed.get(id)).cloned())
                .collect()
        };
        self.remember(&tracks);
        Ok(tracks)
    }

    /// The account's liked tracks, the newest first.
    pub async fn liked(&self, limit: usize) -> Result<Vec<Track>, String> {
        let uid = self.account().await?.uid;
        let likes = self
            .call(&format!("/users/{uid}/likes/tracks"), &[], None)
            .await?;
        let ids: Vec<String> = likes["library"]["tracks"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|t| id_of(&t["id"]))
            .take(limit.min(MAX_LIKED))
            .collect();
        self.tracks(&ids).await
    }

    /// The account's liked albums or artists, or its playlists.
    pub async fn shelf(&self, kind: Kind) -> Result<Vec<Shelved>, String> {
        let uid = self.account().await?.uid;
        let list = match kind {
            Kind::Album => {
                self.call(
                    &format!("/users/{uid}/likes/albums"),
                    &[("rich", "true")],
                    None,
                )
                .await?
            }
            Kind::Artist => {
                self.call(
                    &format!("/users/{uid}/likes/artists"),
                    &[("with-timestamps", "false")],
                    None,
                )
                .await?
            }
            Kind::Playlist => return self.playlists(uid).await,
        };
        Ok(shelf(&list, kind))
    }

    /// The playlists: those Yandex makes for the account ("Плейлист дня"), then its own.
    async fn playlists(&self, uid: u64) -> Result<Vec<Shelved>, String> {
        let own = format!("/users/{uid}/playlists/list");
        let (made, own) = tokio::join!(self.call("/feed", &[], None), self.call(&own, &[], None));
        // Either is worth showing without the other.
        let (made, own) = match (made, own) {
            (Err(_), Err(e)) => return Err(e),
            (made, own) => (made.unwrap_or_default(), own.unwrap_or_default()),
        };
        let made = made["generatedPlaylists"].as_array().into_iter().flatten();
        let own = own.as_array().into_iter().flatten();
        let mut all: Vec<Shelved> = Vec::new();
        for found in made.map(|p| &p["data"]).chain(own).filter_map(playlist) {
            if all.len() < MAX_SHELF && all.iter().all(|p| p.id != found.id) {
                all.push(found);
            }
        }
        Ok(all)
    }

    /// The tracks of a playlist, in its order.
    async fn playlist_tracks(&self, id: &str) -> Result<Vec<Track>, String> {
        let (owner, kind) = playlist_of(id).ok_or("Yandex Music: a bad id")?;
        let found = self
            .call(&format!("/users/{owner}/playlists/{kind}"), &[], None)
            .await?;
        let list = found["tracks"].as_array().map_or(&[][..], Vec::as_slice);
        if list.iter().any(|t| t["track"].is_object()) {
            let tracks = tracks_of(&found["tracks"], MAX_LIKED);
            self.remember(&tracks);
            return Ok(tracks);
        }
        // The numbers alone: what they are is asked for.
        let ids: Vec<String> = list
            .iter()
            .filter_map(|t| id_of(&t["id"]))
            .take(MAX_LIKED)
            .collect();
        self.tracks(&ids).await
    }

    /// The tracks of an album or a playlist, in its order, or an artist's, the best known first.
    pub async fn list(&self, kind: Kind, id: &str) -> Result<Vec<Track>, String> {
        if kind == Kind::Playlist {
            return self.playlist_tracks(id).await;
        }
        if !valid_id(id) {
            return Err("Yandex Music: a bad id".into());
        }
        let tracks = match kind {
            Kind::Album => {
                let album = self
                    .call(&format!("/albums/{id}/with-tracks"), &[], None)
                    .await?;
                let volumes = album["volumes"].as_array().into_iter().flatten();
                volumes
                    .flat_map(|volume| tracks_of(volume, MAX_LIKED))
                    .take(MAX_LIKED)
                    .collect()
            }
            Kind::Artist => {
                let page = [("page", "0"), ("page-size", "100")];
                let found = self
                    .call(&format!("/artists/{id}/tracks"), &page, None)
                    .await?;
                tracks_of(&found["tracks"], MAX_LIKED)
            }
            Kind::Playlist => Vec::new(),
        };
        self.remember(&tracks);
        Ok(tracks)
    }

    /// Tracks like this one.
    pub async fn similar(&self, id: &str, limit: usize) -> Result<Vec<Track>, String> {
        if !valid_id(id) {
            return Err("Yandex Music: a bad id".into());
        }
        let found = self
            .call(&format!("/tracks/{id}/similar"), &[], None)
            .await?;
        let tracks = tracks_of(&found["similarTracks"], limit);
        self.remember(&tracks);
        Ok(tracks)
    }

    /// Puts a track among the account's liked ones, or takes it out.
    pub async fn like(&self, id: &str, on: bool) -> Result<(), String> {
        if !valid_id(id) {
            return Err("Yandex Music: a bad id".into());
        }
        let uid = self.account().await?.uid;
        let action = if on { "add-multiple" } else { "remove" };
        self.call(
            &format!("/users/{uid}/likes/tracks/{action}"),
            &[],
            Some(&[("track-ids", id)]),
        )
        .await?;
        self.wave_tell(if on { "like" } else { "unlike" }, id, None)
            .await;
        Ok(())
    }

    /// Asks Yandex not to recommend a track any more.
    pub async fn dislike(&self, id: &str) -> Result<(), String> {
        if !valid_id(id) {
            return Err("Yandex Music: a bad id".into());
        }
        let uid = self.account().await?.uid;
        self.call(
            &format!("/users/{uid}/dislikes/tracks/add-multiple"),
            &[],
            Some(&[("track-ids", id)]),
        )
        .await?;
        Ok(())
    }

    // ---- «Моя волна» ----

    pub fn wave_settings(&self) -> Settings {
        Settings::load(&self.state_dir)
    }

    pub fn tune_wave(&self, settings: Settings) -> Result<(), String> {
        settings.save(&self.state_dir)
    }

    /// A new session of the wave, by the settings, without the tracks already `had`: its id, the
    /// batch and the first tracks.
    async fn wave_session(&self, had: &[Track]) -> Result<(String, String, Vec<Track>), String> {
        let queue: Vec<String> = had.iter().filter_map(wave_key).collect();
        let mut asked = json!({
            "seeds": self.wave_settings().seeds(),
            "includeTracksInResponse": true,
            "includeWaveModel": false,
            "interactive": true,
        });
        if !queue.is_empty() {
            asked["queue"] = json!(queue);
        }
        let given = self
            .send("/rotor/session/new", &[], Body::Json(asked))
            .await?;
        let session =
            session_id(&given["radioSessionId"]).ok_or("Yandex Music gave no wave session")?;
        let tracks = tracks_of(&given["sequence"], MAX_WAVE);
        if tracks.is_empty() {
            return Err("Yandex Music: the wave is empty".into());
        }
        Ok((session, text(&given["batchId"]), tracks))
    }

    fn waved(&self, session: &str, batch: &str, tracks: &[Track]) {
        let mut waved = self.waved.lock().unwrap();
        if waved.len() + tracks.len() > REMEMBERED {
            waved.clear();
        }
        for track in tracks {
            if let (Some(id), Some(key)) = (&track.yandex, wave_key(track)) {
                let from = Waved {
                    session: session.to_owned(),
                    batch: batch.to_owned(),
                    key,
                };
                waved.insert(id.clone(), from);
            }
        }
        self.remember(tracks);
    }

    /// Starts the wave: its first tracks, without those already `had`.
    pub async fn wave(&self, had: &[Track]) -> Result<Vec<Track>, String> {
        let (session, batch, tracks) = self.wave_session(had).await?;
        self.waved(&session, &batch, &tracks);
        *self.session.lock().unwrap() = session.clone();
        self.wave_event(
            &session,
            &batch,
            json!({"type": "radioStarted", "from": WAVE_FROM}),
        )
        .await;
        Ok(tracks)
    }

    /// The wave's next tracks after those it gave (`had`, the latest last). A session Yandex has
    /// forgotten is replaced by a new one.
    pub async fn wave_more(&self, had: &[Track]) -> Result<Vec<Track>, String> {
        let session = self.session.lock().unwrap().clone();
        if session.is_empty() {
            return self.wave(had).await;
        }
        let queue: Vec<String> = had.iter().filter_map(wave_key).collect();
        let path = format!("/rotor/session/{session}/tracks");
        let given = self
            .send(&path, &[], Body::Json(json!({ "queue": queue })))
            .await;
        match given {
            Ok(given) if given["unknownSession"] != true => {
                let tracks = tracks_of(&given["sequence"], MAX_WAVE);
                if !tracks.is_empty() {
                    self.waved(&session, &text(&given["batchId"]), &tracks);
                    return Ok(tracks);
                }
            }
            // No connection, or the sign-in is over: a new session would not come either.
            Err(e) if !e.starts_with("Yandex Music: HTTP") => return Err(e),
            _ => {}
        }
        self.wave(had).await
    }

    /// Tells the wave how a track of its own was received; about others it says nothing.
    pub async fn wave_tell(&self, what: &str, id: &str, seconds: Option<u64>) {
        let Some(from) = self.waved.lock().unwrap().get(id).cloned() else {
            return;
        };
        let mut event = json!({"type": what, "trackId": from.key});
        if let Some(seconds) = seconds {
            event["totalPlayedSeconds"] = json!(seconds);
        }
        self.wave_event(&from.session, &from.batch, event).await;
    }

    async fn wave_event(&self, session: &str, batch: &str, mut event: Value) {
        event["timestamp"] = json!(wave::now());
        let mut said = json!({ "event": event });
        if !batch.is_empty() {
            said["batchId"] = json!(batch);
        }
        // Where the playing began stands next to the event, or in it: clients differ.
        if !event["from"].is_null() {
            said["from"] = event["from"].clone();
        }
        let path = format!("/rotor/session/{session}/feedback");
        if let Err(e) = self.send(&path, &[], Body::Json(said)).await {
            let what = event["type"].as_str().unwrap_or_default();
            eprintln!("yandex: the wave was not told of {what}: {e}");
        }
    }

    /// The link to the track's audio and its bitrate. It is good for a short while only.
    async fn link(&self, id: &str) -> Result<(String, u64), String> {
        if !valid_id(id) {
            return Err("Yandex Music: a bad id".into());
        }
        let formats = self
            .call(&format!("/tracks/{id}/download-info"), &[], None)
            .await?;
        let (place, bitrate) = best_mp3(&formats)?;
        let mut place =
            reqwest::Url::parse(&place).map_err(|_| "Yandex Music: a bad address".to_owned())?;
        place.query_pairs_mut().append_pair("format", "json");
        let response = self
            .http
            .get(place)
            .send()
            .await
            .map_err(|e| format!("Yandex Music: {}", e.without_url()))?;
        let (status, body) = Self::read(response).await?;
        if !status.is_success() {
            return Err(format!("Yandex Music: the link: HTTP {}", status.as_u16()));
        }
        Ok((mp3_link(&String::from_utf8_lossy(&body))?, bitrate))
    }

    /// The audio of a track: MP3, one file fetched in byte ranges, its length not known ahead.
    pub async fn stream(&self, id: &str) -> Result<Stream, String> {
        let (url, _) = self.link(id).await?;
        Ok(Stream {
            url,
            hls: false,
            codec: Codec::Mp3,
            ranged: Some(0),
            agent: None,
        })
    }

    /// A new link to the same file, when its server stops taking the old one.
    pub async fn fresh_stream(&self, id: &str) -> Result<Fresh, String> {
        let (url, _) = self.link(id).await?;
        Ok(Fresh {
            url,
            length: 0,
            agent: None,
            via: "Yandex Music",
        })
    }

    // ---- the sign-in ----

    async fn form(&self, path: &str, fields: &[(&str, &str)]) -> Result<Value, String> {
        let mut fields = fields.to_vec();
        fields.push(("client_id", APP_CLIENT_ID));
        let response = self
            .http
            .post(format!("{}/{path}", self.oauth))
            .form(&fields)
            .send()
            .await
            .map_err(|e| format!("Yandex: {}", e.without_url()))?;
        // OAuth errors come as HTTP 400 with a reason in the body.
        let (status, body) = Self::read(response).await?;
        serde_json::from_slice(&body).map_err(|_| {
            format!(
                "Yandex answered {} with something unreadable",
                status.as_u16()
            )
        })
    }

    /// Starts the sign-in: Yandex gives a code to enter at ya.ru/device; it is waited for in
    /// the background until it is entered or expires. The state, as `status` gives it.
    pub async fn begin_login(self: &Arc<Self>) -> Result<Value, String> {
        let reply = self
            .form("device/code", &[("device_name", "soundiya")])
            .await?;
        let (code, device_code) = (
            reply["user_code"].as_str().unwrap_or_default(),
            reply["device_code"].as_str().unwrap_or_default().to_owned(),
        );
        if code.is_empty() || device_code.is_empty() {
            let error = reply["error"].as_str().unwrap_or("no code");
            return Err(format!("Yandex gave no sign-in code: {error}"));
        }
        let interval = reply["interval"].as_u64().unwrap_or(5).clamp(2, 60) as u32;
        let ttl = reply["expires_in"].as_u64().unwrap_or(300).clamp(30, 1800);
        let me = self.clone();
        // One sign-in at a time, the lock held until the new one is in its place.
        let mut login = self.login.lock().unwrap();
        if let Some(old) = login.task.take() {
            old.abort();
        }
        let task = tokio::spawn(async move {
            let wait = me.wait_for_code(&device_code, interval);
            let waited = tokio::time::timeout(Duration::from_secs(ttl), wait)
                .await
                .unwrap_or_else(|_| Err("the code expired".into()));
            *me.login.lock().unwrap() = Login {
                error: waited.err().unwrap_or_default(),
                ..Login::default()
            };
        });
        *login = Login {
            code: code.to_owned(),
            url: verification_url(&reply),
            until: Some(Instant::now() + Duration::from_secs(ttl)),
            error: String::new(),
            task: Some(task.abort_handle()),
        };
        drop(login);
        eprintln!("yandex: sign-in started; waiting for the code to be entered");
        Ok(self.status())
    }

    async fn wait_for_code(&self, device_code: &str, mut interval: u32) -> Result<(), String> {
        let fields = [
            ("grant_type", "device_code"),
            ("code", device_code),
            ("client_secret", APP_CLIENT_SECRET),
        ];
        loop {
            tokio::time::sleep(self.second * interval).await;
            // A lost connection is not the end: the code still holds.
            let Ok(reply) = self.form("token", &fields).await else {
                continue;
            };
            match reply["error"].as_str().unwrap_or_default() {
                "" => {}
                "authorization_pending" => continue,
                "slow_down" => {
                    interval += 5;
                    continue;
                }
                "access_denied" => return Err("the sign-in was declined".into()),
                "invalid_grant" | "expired_token" => return Err("the code expired".into()),
                error => return Err(format!("Yandex: {error}")),
            }
            let token = reply["access_token"]
                .as_str()
                .filter(|t| !t.is_empty())
                .ok_or("Yandex gave no token")?;
            let saved = Saved {
                token: token.to_owned(),
                ..Saved::default()
            };
            self.save(&saved)?;
            *self.asked.lock().await = None;
            *self.saved.lock().unwrap() = Some(saved);
            eprintln!("yandex: signed in");
            // Its number and Plus; asked for again when needed, if Yandex does not answer now.
            if let Err(e) = self.account().await {
                eprintln!("yandex: the account: {e}");
            }
            return Ok(());
        }
    }

    fn save(&self, saved: &Saved) -> Result<(), String> {
        use std::{io::Write, os::unix::fs::OpenOptionsExt};
        let failed = |e: std::io::Error| format!("yandex: {e}");
        let path = self.state_dir.join(AUTH_FILE);
        let temporary = self.state_dir.join(format!(".{AUTH_FILE}.tmp"));
        let bytes = serde_json::to_vec(saved).map_err(|e| e.to_string())?;
        let _ = std::fs::remove_file(&temporary);
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temporary)
            .map_err(failed)?;
        file.write_all(&bytes)
            .and_then(|()| file.sync_all())
            .map_err(failed)?;
        std::fs::rename(&temporary, &path).map_err(failed)
    }

    /// Forgets the sign-in here, or stops waiting for the code (the access stays listed in the
    /// Yandex account until removed there).
    pub async fn logout(&self) {
        if let Some(task) = self.login.lock().unwrap().task.take() {
            task.abort();
        }
        *self.login.lock().unwrap() = Login::default();
        // An answer about the account that is under way must not bring it back.
        let mut asked = self.asked.lock().await;
        *asked = None;
        *self.saved.lock().unwrap() = None;
        let _ = std::fs::remove_file(self.state_dir.join(AUTH_FILE));
        eprintln!("yandex: signed out");
    }

    /// `{"signed_in", "plus", "code", "url", "expires_in", "error"}` for the bot; `plus` is null
    /// until Yandex has told.
    pub fn status(&self) -> Value {
        let saved = self.saved.lock().unwrap().clone();
        let login = self.login.lock().unwrap();
        let left = login.until.map_or(0, |until| {
            until.saturating_duration_since(Instant::now()).as_secs()
        });
        json!({
            "signed_in": saved.is_some(),
            "plus": saved.filter(|s| s.uid != 0).map(|s| s.plus),
            "code": login.code,
            "url": login.url,
            "expires_in": left,
            "error": login.error,
        })
    }

    /// What works here, one step after another, for `ymcheck`: numbers only, nothing of whose
    /// account it is or what it holds.
    pub async fn check(&self) -> String {
        let mut said = Vec::new();
        let mut tell = |what: &str, result: Result<String, String>| {
            said.push(format!(
                "{what}: {}",
                result.unwrap_or_else(|e| format!("ошибка: {e}"))
            ));
        };
        let account = self.account().await;
        let known = account.is_ok();
        tell(
            "вход",
            account.map(|a| {
                if a.plus {
                    "есть, Плюс есть"
                } else {
                    "есть, Плюса нет"
                }
                .to_owned()
            }),
        );
        if !known {
            return said.join(" | ");
        }
        let found = self.search("музыка", 5).await;
        let first = found.as_ref().ok().and_then(|t| t.first()?.yandex.clone());
        let whose = found
            .as_ref()
            .ok()
            .and_then(|t| t.iter().find_map(|t| t.artists.first().cloned()));
        tell("поиск", found.map(|t| format!("{} треков", t.len())));
        tell(
            "мне нравится",
            self.liked(MAX_LIKED)
                .await
                .map(|t| format!("{} треков", t.len())),
        );
        tell(
            "альбомы",
            self.shelf(Kind::Album).await.map(|a| a.len().to_string()),
        );
        tell(
            "артисты",
            self.shelf(Kind::Artist).await.map(|a| a.len().to_string()),
        );
        let playlists = self.shelf(Kind::Playlist).await;
        let one = playlists.as_ref().ok().and_then(|p| p.first()).cloned();
        tell("плейлисты", playlists.map(|p| p.len().to_string()));
        if let Some(one) = one {
            tell(
                "первый плейлист",
                self.list(Kind::Playlist, &one.id)
                    .await
                    .map(|t| format!("{} треков", t.len())),
            );
        }
        if let Some(artist) = whose {
            tell(
                "песни исполнителя",
                self.list(Kind::Artist, &artist.id)
                    .await
                    .map(|t| format!("{} треков", t.len())),
            );
        }
        // A session that nothing is played from: the wave does not learn from it.
        tell(
            "моя волна",
            self.wave_session(&[])
                .await
                .map(|(_, _, t)| format!("{} треков", t.len())),
        );
        if let Some(id) = first {
            let link = self.link(&id).await;
            tell(
                "ссылка",
                link.as_ref()
                    .map(|(_, rate)| format!("mp3 {rate}"))
                    .map_err(Clone::clone),
            );
            if let Ok((url, _)) = link {
                tell("звук", self.first_bytes(&url).await);
            }
        }
        said.join(" | ")
    }

    /// How the audio's server answers a request for the first bytes.
    async fn first_bytes(&self, url: &str) -> Result<String, String> {
        let request = self
            .http
            .get(url)
            .header(reqwest::header::RANGE, "bytes=0-65535");
        let mut answer = request
            .send()
            .await
            .map_err(|e| e.without_url().to_string())?;
        let header = |name| {
            answer
                .headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("-")
                .chars()
                .take(60)
                .collect::<String>()
        };
        let head = (
            header(reqwest::header::CONTENT_TYPE),
            header(reqwest::header::CONTENT_RANGE),
        );
        let mut size = 0;
        while size < 64 << 10 {
            match answer
                .chunk()
                .await
                .map_err(|e| e.without_url().to_string())?
            {
                Some(chunk) => size += chunk.len(),
                None => break,
            }
        }
        Ok(format!(
            "{} · {} · {} · {size} байт",
            answer.status().as_u16(),
            head.0,
            head.1
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    type Asked = Arc<Mutex<Vec<String>>>;

    /// A made-up Yandex: answers each request ("GET /path?query" and the body of a POST) with
    /// what `answer` gives, a status and a body, and keeps what was asked.
    async fn yandex(
        answer: impl Fn(&str, &str) -> (u16, String) + Send + Sync + 'static,
    ) -> (String, Asked) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let (asked, answer) = (Asked::default(), Arc::new(answer));
        let seen = asked.clone();
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                let (seen, answer) = (seen.clone(), answer.clone());
                tokio::spawn(async move {
                    let mut request = Vec::new();
                    let (head, length) = loop {
                        let mut part = [0u8; 4096];
                        let n = socket.read(&mut part).await.unwrap_or(0);
                        if n == 0 {
                            return;
                        }
                        request.extend_from_slice(&part[..n]);
                        let text = String::from_utf8_lossy(&request).into_owned();
                        let Some((head, body)) = text.split_once("\r\n\r\n") else {
                            continue;
                        };
                        let length = head
                            .lines()
                            .find_map(|l| {
                                l.to_lowercase()
                                    .strip_prefix("content-length: ")?
                                    .parse()
                                    .ok()
                            })
                            .unwrap_or(0usize);
                        if body.len() >= length {
                            break (head.to_owned(), length);
                        }
                    };
                    let body =
                        String::from_utf8_lossy(&request[request.len() - length..]).into_owned();
                    let line = head
                        .lines()
                        .next()
                        .unwrap()
                        .trim_end_matches(" HTTP/1.1")
                        .to_owned();
                    let token = head.lines().find_map(|l| {
                        l.to_lowercase()
                            .strip_prefix("authorization: ")
                            .map(str::to_owned)
                    });
                    seen.lock()
                        .unwrap()
                        .push(format!("{line} {body} [{}]", token.unwrap_or_default()));
                    let (status, body) = answer(&line, &body);
                    let answer = format!(
                        "HTTP/1.1 {status} X\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(answer.as_bytes()).await;
                });
            }
        });
        (address, asked)
    }

    fn folder() -> PathBuf {
        let dir = std::env::temp_dir().join(format!("ym-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Signed in already, as after a restart.
    fn signed_in(dir: &std::path::Path, address: &str) -> Yandex {
        std::fs::write(
            dir.join(AUTH_FILE),
            r#"{"token":"made-up","uid":77,"plus":true}"#,
        )
        .unwrap();
        Yandex::at(dir.to_owned(), address, address, Duration::from_millis(1)).unwrap()
    }

    fn song(id: u64, title: &str) -> Value {
        json!({"id": id.to_string(), "title": title, "available": true, "durationMs": 200_000,
            "artists": [{"name": "Маша"}, {"name": "Олег"}], "albums": [{"id": 9, "title": "Альбом"}],
            "coverUri": "avatars.yandex.net/get-music-content/1/abc/%%"})
    }

    const ACCOUNT: &str =
        r#"{"result":{"account":{"uid":77,"displayName":"x"},"plus":{"hasPlus":true}}}"#;

    #[test]
    fn a_track_is_read_with_its_version_cover_and_page() {
        let mut value = song(101, "Песня");
        value["version"] = json!("Remix");
        let read = track(&json!({"track": value})).unwrap();
        assert_eq!(
            (read.title.as_str(), read.artist.as_str()),
            ("Песня (Remix)", "Маша, Олег")
        );
        assert_eq!(read.url, "https://music.yandex.ru/album/9/track/101");
        assert_eq!(
            read.art,
            "https://avatars.yandex.net/get-music-content/1/abc/400x400"
        );
        assert_eq!(
            (read.duration_ms, read.yandex.as_deref()),
            (200_000, Some("101"))
        );
        // Between SoundCloud's own numbers and those made of YouTube's ids.
        assert!((1 << 51..1 << 52).contains(&read.id));
        // The artists that have a page: a number or a text, not «various artists» (0).
        assert!(read.artists.is_empty());
        value["artists"] = json!([{"id": 7, "name": "Маша"}, {"id": "8", "name": "Олег"},
            {"id": 0, "name": "сборник"}, {"id": "9/..", "name": "x"}, {"id": 10}]);
        let read = track(&value).unwrap();
        let known: Vec<_> = read.artists.iter().map(|a| (&*a.id, &*a.name)).collect();
        assert_eq!(known, [("7", "Маша"), ("8", "Олег")]);
        assert_eq!(read.artist, "Маша, Олег, сборник, x");
        // By a number too, or together with its album; without an album the page is shorter.
        let plain = track(&json!({"id": 5, "title": "А"})).unwrap();
        assert_eq!(plain.url, "https://music.yandex.ru/track/5");
        assert_eq!(id_of(&json!("5:9")).as_deref(), Some("5"));
        // Not for playing here, or not a track at all.
        for bad in [
            json!({"id": 5, "title": "А", "available": false}),
            json!({"id": "../5", "title": "А"}),
            json!({"id": 5}),
            json!({"title": "А"}),
            json!(null),
        ] {
            assert!(track(&bad).is_none(), "{bad}");
        }
    }

    #[test]
    fn covers_come_from_yandex_only() {
        assert_eq!(cover(&[&json!("https://evil.example/%%")]), "");
        assert_eq!(cover(&[&json!("evil.example/avatars.yandex.net/%%")]), "");
        assert_eq!(cover(&[&json!("http://avatars.yandex.net/a/%%")]), "");
        assert_eq!(
            cover(&[&Value::Null, &json!("avatars.yandex.net/a/%%")]),
            "https://avatars.yandex.net/a/400x400"
        );
    }

    #[test]
    fn the_best_mp3_is_taken_and_a_preview_is_not() {
        let format = |codec: &str, rate: u64, preview: bool| {
            json!({"codec": codec, "bitrateInKbps": rate, "preview": preview,
                "downloadInfoUrl": format!("https://storage.example/{codec}-{rate}")})
        };
        let all = json!([
            format("mp3", 192, false),
            format("aac", 256, false),
            format("mp3", 320, false)
        ]);
        assert_eq!(
            best_mp3(&all).unwrap(),
            ("https://storage.example/mp3-320".to_owned(), 320)
        );
        assert_eq!(
            best_mp3(&json!([format("mp3", 192, true)])).unwrap_err(),
            NEEDS_PLUS
        );
        assert!(
            best_mp3(&json!([format("aac", 256, false)]))
                .unwrap_err()
                .contains("no MP3")
        );
        assert!(best_mp3(&json!([])).unwrap_err().contains("no MP3"));
        let plain = json!([{"codec": "mp3", "bitrateInKbps": 320, "downloadInfoUrl": "http://storage.example/x"}]);
        assert!(best_mp3(&plain).is_err());
    }

    #[test]
    fn the_link_is_signed_from_json_or_xml() {
        // The digest is md5sum's of the salt, "abc/def.mp3" and "5a5a".
        let link =
            "https://s1.example.net/get-mp3/b2c99d955700824c037957e59d9ae9ed/0006/abc/def.mp3";
        let json = r#"{"host":"s1.example.net","path":"/abc/def.mp3","ts":"0006","s":"5a5a"}"#;
        assert_eq!(mp3_link(json).unwrap(), link);
        let xml = "<?xml version=\"1.0\"?><download-info><host>s1.example.net</host><path>/abc/def.mp3</path>\
            <ts>0006</ts><region>-1</region><s>5a5a</s></download-info>";
        assert_eq!(mp3_link(xml).unwrap(), link);
        for bad in [
            "",
            "{}",
            "<host>s1.example.net</host>",
            r#"{"host":"a@b","path":"/x","ts":"1","s":"2"}"#,
            r#"{"host":"a/b?","path":"/x","ts":"1","s":"2"}"#,
        ] {
            assert!(mp3_link(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn ids_and_pages_are_checked() {
        assert_eq!(list_of("album 12"), Some((Kind::Album, "12".to_owned())));
        assert_eq!(list_of("artist 7"), Some((Kind::Artist, "7".to_owned())));
        for bad in [
            "",
            "album",
            "album ",
            "album ../1",
            "playlist 1",
            "album 1 2",
            "album 1?x",
        ] {
            assert_eq!(list_of(bad), None, "{bad}");
        }
        let page = |url: &str| verification_url(&json!({"verification_url": url}));
        assert_eq!(page("https://ya.ru/device"), "https://ya.ru/device");
        assert_eq!(
            page("https://oauth.yandex.ru/device"),
            "https://oauth.yandex.ru/device"
        );
        for bad in [
            "http://ya.ru/x",
            "https://evilya.ru/x",
            "https://ya.ru.evil.example/",
            "",
        ] {
            assert_eq!(page(bad), "https://ya.ru/device", "{bad}");
        }
    }

    #[tokio::test]
    async fn the_code_is_waited_for_and_the_sign_in_is_kept_private() {
        let tries = std::sync::atomic::AtomicUsize::new(0);
        let (address, asked) = yandex(move |line, _| match line {
            "POST /device/code" => (
                200,
                json!({"device_code": "dev", "user_code": "abcd1234",
                "verification_url": "https://ya.ru/device", "interval": 5, "expires_in": 300})
                .to_string(),
            ),
            "POST /token" => match tries.fetch_add(1, std::sync::atomic::Ordering::SeqCst) {
                0 => (400, r#"{"error":"authorization_pending"}"#.into()),
                1 => (502, "<html>".into()),
                2 => (400, r#"{"error":"slow_down"}"#.into()),
                _ => (
                    200,
                    r#"{"access_token":"made-up","expires_in":31536000,"token_type":"bearer"}"#
                        .into(),
                ),
            },
            "GET /account/status" => (200, ACCOUNT.into()),
            _ => (404, "{}".into()),
        })
        .await;
        let dir = folder();
        let ym = Arc::new(
            Yandex::at(dir.clone(), &address, &address, Duration::from_millis(1)).unwrap(),
        );
        assert_eq!(ym.liked(5).await.unwrap_err(), SIGN_IN_FIRST);
        let begun = ym.begin_login().await.unwrap();
        assert_eq!(
            (&begun["code"], &begun["url"]),
            (&json!("abcd1234"), &json!("https://ya.ru/device"))
        );
        assert_eq!(begun["signed_in"], false);
        let mut status = ym.status();
        for _ in 0..200 {
            if status["plus"] == true && status["code"] == "" {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
            status = ym.status();
        }
        assert_eq!(
            status,
            json!({"signed_in": true, "plus": true, "code": "", "url": "", "expires_in": 0, "error": ""})
        );
        let asked = asked.lock().unwrap().clone();
        assert!(
            asked[0].starts_with("POST /device/code device_name=soundiya&client_id="),
            "{}",
            asked[0]
        );
        assert!(
            asked[1].contains("grant_type=device_code&code=dev&client_secret="),
            "{}",
            asked[1]
        );
        assert_eq!(
            asked.last().unwrap(),
            "GET /account/status  [oauth made-up]"
        );
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(dir.join(AUTH_FILE))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
        // Kept between starts, and forgotten when asked to.
        let again = Yandex::at(dir.clone(), &address, &address, Duration::from_millis(1)).unwrap();
        assert_eq!(
            (&again.status()["signed_in"], &again.status()["plus"]),
            (&json!(true), &json!(true))
        );
        again.logout().await;
        assert_eq!(again.status()["signed_in"], false);
        assert!(!dir.join(AUTH_FILE).exists());
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_code_that_ran_out_is_told_and_a_new_one_can_be_asked_for() {
        let (address, _) = yandex(|line, _| match line {
            "POST /device/code" => (200, r#"{"device_code":"d","user_code":"c1"}"#.into()),
            _ => (
                400,
                r#"{"error":"invalid_grant","error_description":"x"}"#.into(),
            ),
        })
        .await;
        let dir = folder();
        let ym = Arc::new(
            Yandex::at(dir.clone(), &address, &address, Duration::from_millis(1)).unwrap(),
        );
        for _ in 0..2 {
            assert_eq!(ym.begin_login().await.unwrap()["error"], "");
            for _ in 0..200 {
                if ym.status()["code"] == "" {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert_eq!(ym.status()["error"], "the code expired");
        }
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn search_likes_and_lists_are_read_and_remembered() {
        let (address, asked) = yandex(|line, body| {
            let result = match line.split('?').next().unwrap() {
                "GET /account/status" => return (200, ACCOUNT.into()),
                "GET /search" => json!({"tracks": {"results": [song(1, "Один"), {"id": 2, "title": "Нет", "available": false}]}}),
                "GET /users/77/likes/tracks" => json!({"library": {"tracks": [{"id": "3"}, {"id": "1"}, {"id": "4"}]}}),
                // In an order of its own.
                "POST /tracks" if body == "track-ids=3%2C4" => json!([song(4, "Четыре"), song(3, "Три")]),
                "GET /users/77/likes/albums" => json!([{"album": {"id": 9, "title": "Альбом", "version": "Deluxe",
                    "artists": [{"name": "Нина"}], "trackCount": 12, "coverUri": "avatars.yandex.net/a/%%"}}, {"id": 10}]),
                "GET /users/77/likes/artists" => json!([{"id": 8, "name": "Нина", "counts": {"tracks": 40},
                    "cover": {"uri": "avatars.yandex.net/b/%%"}}]),
                "GET /albums/9/with-tracks" => json!({"volumes": [[song(5, "Пять")], [song(6, "Шесть")]]}),
                "GET /artists/8/tracks" => json!({"tracks": [song(7, "Семь")]}),
                "GET /tracks/1/similar" => json!({"similarTracks": [song(8, "Восемь")]}),
                "POST /users/77/likes/tracks/add-multiple" | "POST /users/77/likes/tracks/remove" => json!({"revision": 1}),
                _ => return (404, r#"{"error":{"name":"not-found","message":"no such page"}}"#.into()),
            };
            (200, json!({"result": result}).to_string())
        })
        .await;
        let dir = folder();
        let ym = signed_in(&dir, &address);
        let titles = |tracks: &[Track]| tracks.iter().map(|t| t.title.clone()).collect::<Vec<_>>();
        assert_eq!(
            titles(&ym.search("мой & твой", 30).await.unwrap()),
            ["Один"]
        );
        // The track found by the search is not asked about again.
        assert_eq!(
            titles(&ym.liked(200).await.unwrap()),
            ["Три", "Один", "Четыре"]
        );
        assert_eq!(
            titles(
                &ym.tracks(&["4".into(), "x/1".into(), "3".into()])
                    .await
                    .unwrap()
            ),
            ["Четыре", "Три"]
        );
        assert_eq!(
            titles(&ym.list(Kind::Album, "9").await.unwrap()),
            ["Пять", "Шесть"]
        );
        assert_eq!(titles(&ym.list(Kind::Artist, "8").await.unwrap()), ["Семь"]);
        assert_eq!(titles(&ym.similar("1", 30).await.unwrap()), ["Восемь"]);
        let albums = ym.shelf(Kind::Album).await.unwrap();
        assert_eq!(albums.len(), 1, "one without a title is left out");
        assert_eq!(
            serde_json::to_value(&albums[0]).unwrap(),
            json!({"id": "9", "title": "Альбом (Deluxe)", "artist": "Нина", "count": 12, "art": "https://avatars.yandex.net/a/400x400"})
        );
        let artists = ym.shelf(Kind::Artist).await.unwrap();
        assert_eq!((artists[0].title.as_str(), artists[0].count), ("Нина", 40));
        ym.like("5", true).await.unwrap();
        ym.like("5", false).await.unwrap();
        assert_eq!(
            ym.list(Kind::Album, "10").await.unwrap_err(),
            "Yandex Music: HTTP 404 no such page"
        );
        assert!(ym.list(Kind::Album, "../9").await.is_err());
        let asked = asked.lock().unwrap().clone();
        let once = |start: &str| asked.iter().filter(|a| a.starts_with(start)).count();
        assert!(
            asked[0].contains("text=%D0%BC%D0%BE%D0%B9+%26+"),
            "{}",
            asked[0]
        );
        assert_eq!((once("POST /tracks "), once("GET /account/status")), (1, 1));
        assert!(asked.contains(
            &"POST /users/77/likes/tracks/remove track-ids=5 [oauth made-up]".to_owned()
        ));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn the_audio_is_found_and_no_sign_in_goes_to_its_server() {
        let place = Arc::new(Mutex::new(String::new()));
        let here = place.clone();
        let (address, asked) = yandex(move |line, _| match line {
            "GET /tracks/1/download-info" => (200, json!({"result": [{"codec": "mp3", "bitrateInKbps": 320,
                "preview": false, "downloadInfoUrl": format!("{}/info?x=1", here.lock().unwrap())}]}).to_string()),
            "GET /tracks/2/download-info" => (200, json!({"result": [{"codec": "mp3", "bitrateInKbps": 192,
                "preview": true, "downloadInfoUrl": "https://storage.example/p"}]}).to_string()),
            "GET /info?x=1&format=json" => (200, r#"{"host":"s1.example.net","path":"/a.mp3","ts":"1","s":"2"}"#.into()),
            "GET /tracks/3/download-info" => (401, r#"{"error":"session-expired"}"#.into()),
            "GET /tracks/5/download-info" => {
                (403, r#"{"result":{"name":"track-download-info-error","message":"no-rights"}}"#.into())
            }
            _ => (451, r#"{"error":{"name":"Unavailable For Legal Reasons","message":""}}"#.into()),
        })
        .await;
        *place.lock().unwrap() = address.clone();
        let dir = folder();
        let ym = signed_in(&dir, &address);
        let stream = ym.stream("1").await.unwrap();
        assert!(
            stream.url.starts_with("https://s1.example.net/get-mp3/")
                && stream.url.ends_with("/1/a.mp3")
        );
        assert_eq!(
            (stream.codec, stream.ranged, stream.hls),
            (Codec::Mp3, Some(0), false)
        );
        assert_eq!(
            asked.lock().unwrap().last().unwrap(),
            "GET /info?x=1&format=json  []"
        );
        assert_eq!(ym.stream("2").await.unwrap_err(), NEEDS_PLUS);
        assert_eq!(
            ym.stream("3").await.unwrap_err(),
            "the Yandex sign-in is no longer valid; sign in again"
        );
        assert_eq!(
            ym.stream("4").await.unwrap_err(),
            "Yandex Music: HTTP 451 Unavailable For Legal Reasons"
        );
        assert_eq!(
            ym.stream("5").await.unwrap_err(),
            "Yandex Music: HTTP 403 no-rights"
        );
        let _ = std::fs::remove_dir_all(dir);
    }

    /// The wave of a made-up Yandex: the first session gives 1 and 2, more are 3 and 4.
    fn waving(line: &str, body: &str) -> (u16, String) {
        let songs = |ids: &[u64], more: Value| {
            let mut answer = json!({"batchId": format!("b{}", ids[0]), "sequence": ids
                .iter()
                .map(|&id| json!({"type": "track", "liked": false, "track": song(id, "Песня")}))
                .collect::<Vec<_>>()});
            answer
                .as_object_mut()
                .unwrap()
                .extend(more.as_object().unwrap().clone());
            (200, json!({ "result": answer }).to_string())
        };
        match line {
            "POST /rotor/session/new" if body.contains("queue") => {
                songs(&[7, 8], json!({"radioSessionId": "second"}))
            }
            "POST /rotor/session/new" => songs(&[1, 2], json!({"radioSessionId": "first_1-a"})),
            "POST /rotor/session/first_1-a/tracks" if body.contains("4:9") => {
                (200, r#"{"result":{"unknownSession":true}}"#.into())
            }
            "POST /rotor/session/first_1-a/tracks" => songs(&[3, 4], json!({})),
            "GET /account/status" => (200, ACCOUNT.into()),
            _ if line.ends_with("/feedback") => (200, r#"{"result":{}}"#.into()),
            _ if line.starts_with("POST /users/77/") => {
                (200, r#"{"result":{"revision":5}}"#.into())
            }
            _ => (404, "{}".into()),
        }
    }

    #[tokio::test]
    async fn the_wave_goes_on_and_learns() {
        let (address, asked) = yandex(waving).await;
        let dir = folder();
        let ym = signed_in(&dir, &address);
        let ids = |tracks: &[Track]| -> Vec<String> {
            tracks.iter().filter_map(|t| t.yandex.clone()).collect()
        };
        ym.tune_wave(Settings::read("favorite calm any").unwrap())
            .unwrap();
        let mut queue = ym.wave(&[]).await.unwrap();
        assert_eq!(ids(&queue), ["1", "2"]);
        queue.extend(ym.wave_more(&queue).await.unwrap());
        assert_eq!(ids(&queue), ["1", "2", "3", "4"]);
        // Each track is told of with its own session and batch; others are not.
        ym.wave_tell("skip", "2", Some(12)).await;
        ym.wave_tell("trackStarted", "3", None).await;
        ym.wave_tell("trackStarted", "555", None).await;
        ym.like("3", true).await.unwrap();
        ym.dislike("4").await.unwrap();
        // The session is forgotten there: a new one, without what was played.
        assert_eq!(ids(&ym.wave_more(&queue).await.unwrap()), ["7", "8"]);
        ym.wave_tell("trackFinished", "7", Some(200)).await;

        let asked = asked.lock().unwrap().clone();
        let bodies = |path: &str| -> Vec<Value> {
            asked
                .iter()
                .filter_map(|a| {
                    let body = a
                        .strip_prefix(&format!("POST {path} "))?
                        .rsplit_once(" [")?
                        .0;
                    serde_json::from_str(body).ok()
                })
                .collect()
        };
        assert_eq!(
            bodies("/rotor/session/new"),
            [
                json!({"seeds": ["user:onyourwave", "settingDiversity:favorite", "settingMoodEnergy:calm"],
                    "includeTracksInResponse": true, "includeWaveModel": false, "interactive": true}),
                json!({"seeds": ["user:onyourwave", "settingDiversity:favorite", "settingMoodEnergy:calm"],
                    "includeTracksInResponse": true, "includeWaveModel": false, "interactive": true,
                    "queue": ["1:9", "2:9", "3:9", "4:9"]}),
            ]
        );
        assert_eq!(
            bodies("/rotor/session/first_1-a/tracks")[0],
            json!({"queue": ["1:9", "2:9"]})
        );
        let told = |session: &str| -> Vec<Value> {
            let mut told = bodies(&format!("/rotor/session/{session}/feedback"));
            for said in &mut told {
                let at = said["event"].as_object_mut().unwrap().remove("timestamp");
                assert!(at.unwrap().as_str().unwrap().ends_with('Z'));
            }
            told
        };
        assert_eq!(
            told("first_1-a"),
            [
                json!({"batchId": "b1", "from": WAVE_FROM, "event": {"type": "radioStarted", "from": WAVE_FROM}}),
                json!({"batchId": "b1", "event": {"type": "skip", "trackId": "2:9", "totalPlayedSeconds": 12}}),
                json!({"batchId": "b3", "event": {"type": "trackStarted", "trackId": "3:9"}}),
                json!({"batchId": "b3", "event": {"type": "like", "trackId": "3:9"}}),
            ]
        );
        assert_eq!(told("second").len(), 2);
        assert!(asked.iter().any(
            |a| a == "POST /users/77/dislikes/tracks/add-multiple track-ids=4 [oauth made-up]"
        ));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn a_wave_that_does_not_come_says_why() {
        let (address, _) = yandex(|line, _| match line {
            "POST /rotor/session/new" => (
                200,
                r#"{"result":{"radioSessionId":"../../users","sequence":[]}}"#.into(),
            ),
            _ => (404, "{}".into()),
        })
        .await;
        let dir = folder();
        let ym = signed_in(&dir, &address);
        assert_eq!(
            ym.wave(&[]).await.unwrap_err(),
            "Yandex Music gave no wave session"
        );
        assert_eq!(session_id(&json!("a/b")), None);
        assert_eq!(session_id(&json!("Ab-1_2.c")).as_deref(), Some("Ab-1_2.c"));
        let _ = std::fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn playlists_are_listed_and_played() {
        let (address, _) = yandex(|line, _| {
            let list = |owner: u64, kind: u64, title: &str, count: u64| {
                json!({"owner": {"uid": owner, "login": "x"}, "kind": kind, "title": title,
                    "trackCount": count, "cover": {"uri": "avatars.yandex.net/get-music-user-playlist/1/%%"}})
            };
            match line {
                "GET /account/status" => (200, ACCOUNT.into()),
                "GET /feed" => (200, json!({"result": {"generatedPlaylists": [
                    {"type": "playlistOfTheDay", "data": list(5, 1000, "Плейлист дня", 60)},
                    {"type": "empty"},
                ]}}).to_string()),
                "GET /users/77/playlists/list" => (200, json!({"result": [
                    list(77, 3, "В дорогу", 2), list(77, 4, "Пустой", 0), list(5, 1000, "Он же", 60),
                ]}).to_string()),
                "GET /users/5/playlists/1000" => (200, json!({"result": {"tracks": [
                    {"id": 1, "track": song(1, "Раз")}, {"id": 2, "track": song(2, "Два")},
                ]}}).to_string()),
                "GET /users/77/playlists/3" => (200, json!({"result": {"tracks": [
                    {"id": 4, "albumId": 9}, {"id": 3, "albumId": 9},
                ]}}).to_string()),
                "POST /tracks" => (200, json!({"result": [song(3, "Три"), song(4, "Четыре")]}).to_string()),
                _ => (404, "{}".into()),
            }
        })
        .await;
        let dir = folder();
        let ym = signed_in(&dir, &address);
        let lists = ym.shelf(Kind::Playlist).await.unwrap();
        let brief: Vec<_> = lists
            .iter()
            .map(|p| (p.id.as_str(), p.title.as_str(), p.count))
            .collect();
        assert_eq!(
            brief,
            [("5:1000", "Плейлист дня", 60), ("77:3", "В дорогу", 2)]
        );
        assert_eq!(
            lists[0].art,
            "https://avatars.yandex.net/get-music-user-playlist/1/400x400"
        );
        let titles =
            |tracks: Vec<Track>| -> Vec<String> { tracks.into_iter().map(|t| t.title).collect() };
        assert_eq!(
            titles(ym.list(Kind::Playlist, "5:1000").await.unwrap()),
            ["Раз", "Два"]
        );
        // The numbers alone, in the playlist's order.
        assert_eq!(
            titles(ym.list(Kind::Playlist, "77:3").await.unwrap()),
            ["Четыре", "Три"]
        );
        assert_eq!(
            list_of("playlist 77:3"),
            Some((Kind::Playlist, "77:3".into()))
        );
        for bad in [
            "playlist 77",
            "playlist 77:",
            "playlist a:3",
            "playlist 7:3/x",
            "album 77:3",
        ] {
            assert_eq!(list_of(bad), None, "{bad}");
        }
        let _ = std::fs::remove_dir_all(dir);
    }
}
