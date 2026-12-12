//! YouTube as a second source next to SoundCloud: search, the signed-in user's liked videos and
//! their audio. The sign-in is a TV's ("enter the code at google.com/device"); its token stays in
//! the state directory (0600) and goes nowhere but to Google. Streams come from the Android VR
//! player, which gives direct links without running YouTube's JavaScript; the AAC track (itag
//! 140) is fragmented MP4, the shape the player already takes from SoundCloud's HLS segments.
//! The approach and the client identities follow YaJarvis (MIT, github.com/newfpv/YaJarvis).
use crate::soundcloud::{Codec, Stream, Track};
use serde_json::{Value, json};
use std::{
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

const API: &str = "https://www.youtube.com/youtubei/v1";
const OAUTH: &str = "https://www.youtube.com/o/oauth2";
const DATA_API: &str = "https://www.googleapis.com/youtube/v3";
const WEB_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/132.0 Safari/537.36";
const WEB_VERSION: &str = "2.20261112.01.00";
const VR_VERSION: &str = "1.65.10";
const VR_AGENT: &str = "com.google.android.apps.youtube.vr.oculus/1.65.10 (Linux; U; Android 12L; eureka-user Build/SQ3A.220605.009.A1) gzip";
const TV_AGENT: &str = "Mozilla/5.0 (SMART-TV; Linux; Tizen 2.4.0) AppleWebKit/538.1 (KHTML, like Gecko) Version/2.4.0 TV Safari/538.1";
/// The YouTube TV app's OAuth client: public, the same in every TV and in YaJarvis; not a
/// secret of anyone's.
const TV_CLIENT_ID: &str =
    "861556708454-d6dlm3lh05idd8npek18k6be8ba3oc68.apps.googleusercontent.com";
const TV_CLIENT_SECRET: &str = "SboVhoG9s0rNafixCSGGKXAT"; // gitleaks:allow -- public TV client
const SCOPE: &str = "http://gdata.youtube.com https://www.googleapis.com/auth/youtube";
/// The sign-in, kept between starts: the refresh token and the account's name.
const AUTH_FILE: &str = "youtube-auth.json";
/// AAC-LC in fragmented MP4, ~128 kbit/s.
const AAC_ITAG: u64 = 140;
/// Search pages are large (~1 MB of JSON); anything past this is refused.
const MAX_REPLY: usize = 4 << 20;
/// The visitor id YouTube hands out with a search; the player wants one from a guest.
const VISITOR_FOR: Duration = Duration::from_secs(3600);
/// Liked videos taken at most.
pub const MAX_LIKED: usize = 200;

#[derive(Default, serde::Serialize, serde::Deserialize)]
struct Saved {
    refresh: String,
    #[serde(default)]
    name: String,
}

#[derive(Default)]
struct Login {
    code: String,
    url: String,
    until: Option<Instant>,
    error: String,
    task: Option<tokio::task::AbortHandle>,
}

pub struct YouTube {
    api: reqwest::Client,
    media: reqwest::Client,
    state_dir: PathBuf,
    visitor: Mutex<Option<(Instant, String)>>,
    saved: Mutex<Option<Saved>>,
    access: tokio::sync::Mutex<Option<(Instant, String)>>,
    login: Mutex<Login>,
}

/// A YouTube video id: 11 characters of `[A-Za-z0-9_-]`.
pub fn valid_id(id: &str) -> bool {
    id.len() == 11
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// Text of a YouTube label: `{"simpleText": …}` or `{"runs": [{"text": …}, …]}`.
fn label(value: &Value) -> String {
    if let Some(text) = value["simpleText"].as_str() {
        return text.to_owned();
    }
    value["runs"]
        .as_array()
        .map(|runs| runs.iter().filter_map(|r| r["text"].as_str()).collect())
        .unwrap_or_default()
}

/// "3:33" or "1:02:03" → milliseconds.
fn clock_ms(text: &str) -> Option<u64> {
    let mut total = 0u64;
    for part in text.trim().split(':') {
        let n: u64 = part.parse().ok()?;
        total = total.checked_mul(60)?.checked_add(n)?;
    }
    Some(total * 1000)
}

/// ISO 8601 durations the Data API gives: "PT3M33S", "PT1H2M", "P1DT2H" → milliseconds.
fn iso_ms(text: &str) -> Option<u64> {
    let rest = text.strip_prefix('P')?;
    let (mut total, mut number) = (0u64, String::new());
    for c in rest.chars() {
        match c {
            'T' => {}
            '0'..='9' => number.push(c),
            unit => {
                let n: u64 = number.parse().ok()?;
                number.clear();
                total += n * match unit {
                    'D' => 86_400,
                    'H' => 3_600,
                    'M' => 60,
                    'S' => 1,
                    _ => return None,
                };
            }
        }
    }
    number.is_empty().then_some(total * 1000)
}

/// The largest thumbnail of a list.
fn thumbnail(list: &Value) -> String {
    list.as_array()
        .and_then(|all| all.last())
        .and_then(|t| t["url"].as_str())
        .unwrap_or_default()
        .to_owned()
}

/// The videos of a search answer, in order: every `videoRenderer`, Shorts and live streams
/// left out (no length to play to).
fn search_results(data: &Value, limit: usize) -> Vec<Track> {
    fn walk(value: &Value, depth: usize, out: &mut Vec<Track>, limit: usize) {
        if out.len() >= limit || depth > 16 {
            return;
        }
        match value {
            Value::Object(map) => {
                if let Some(video) = map.get("videoRenderer") {
                    if let Some(track) = video_track(video)
                        && !out.iter().any(|t| t.youtube == track.youtube)
                    {
                        out.push(track);
                    }
                    return;
                }
                for child in map.values() {
                    walk(child, depth + 1, out, limit);
                }
            }
            Value::Array(items) => {
                for item in items {
                    walk(item, depth + 1, out, limit);
                }
            }
            _ => {}
        }
    }
    let mut out = Vec::new();
    walk(&data["contents"], 0, &mut out, limit);
    out
}

fn video_track(video: &Value) -> Option<Track> {
    let id = video["videoId"].as_str().filter(|id| valid_id(id))?;
    if video["navigationEndpoint"]["reelWatchEndpoint"].is_object() {
        return None;
    }
    let duration_ms = clock_ms(&label(&video["lengthText"]))?;
    let title = label(&video["title"]).trim().to_owned();
    let mut artist = label(&video["ownerText"]).trim().to_owned();
    if artist.is_empty() {
        artist = label(&video["longBylineText"]).trim().to_owned();
    }
    Some(Track::from_youtube(
        id.to_owned(),
        if title.is_empty() {
            "YouTube".into()
        } else {
            title
        },
        if artist.is_empty() {
            "YouTube".into()
        } else {
            artist
        },
        duration_ms,
        thumbnail(&video["thumbnail"]["thumbnails"]),
    ))
}

/// The liked videos of a Data API answer (`videos?myRating=like`).
fn liked_results(data: &Value) -> Vec<Track> {
    data["items"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|item| {
            let id = item["id"].as_str().filter(|id| valid_id(id))?;
            let snippet = &item["snippet"];
            let duration_ms = item["contentDetails"]["duration"]
                .as_str()
                .and_then(iso_ms)
                .filter(|&ms| ms > 0)?;
            let thumbnails = &snippet["thumbnails"];
            let art = ["high", "medium", "default"]
                .iter()
                .find_map(|size| thumbnails[size]["url"].as_str())
                .unwrap_or_default();
            Some(Track::from_youtube(
                id.to_owned(),
                snippet["title"].as_str().unwrap_or("YouTube").to_owned(),
                snippet["channelTitle"]
                    .as_str()
                    .unwrap_or("YouTube")
                    .to_owned(),
                duration_ms,
                art.to_owned(),
            ))
        })
        .collect()
}

/// The AAC track of a player answer: a direct link to YouTube's media servers and its length.
fn aac_stream(data: &Value) -> Result<Stream, String> {
    let status = data["playabilityStatus"]["status"].as_str().unwrap_or("");
    if status != "OK" {
        let reason = data["playabilityStatus"]["reason"]
            .as_str()
            .unwrap_or_default();
        return Err(format!("YouTube: {status} {reason}").trim().to_owned());
    }
    let format = data["streamingData"]["adaptiveFormats"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|f| {
            f["itag"].as_u64() == Some(AAC_ITAG)
                && f["mimeType"]
                    .as_str()
                    .is_some_and(|m| m.starts_with("audio/mp4"))
        })
        .ok_or("YouTube gave no AAC audio for this video")?;
    let url = format["url"]
        .as_str()
        .filter(|url| media_url(url))
        .ok_or("YouTube gave no direct link to the audio")?;
    let length = format["contentLength"]
        .as_str()
        .and_then(|n| n.parse::<u64>().ok())
        .filter(|&n| n > 0);
    Ok(Stream {
        url: url.to_owned(),
        hls: false,
        codec: Codec::Aac,
        ranged: Some(length.unwrap_or(0)),
    })
}

/// Only YouTube's own media servers, over HTTPS.
fn media_url(url: &str) -> bool {
    reqwest::Url::parse(url).is_ok_and(|u| {
        u.scheme() == "https"
            && u.port().is_none()
            && u.username().is_empty()
            && u.password().is_none()
            && u.host_str()
                .is_some_and(|h| h.ends_with(".googlevideo.com"))
    })
}

/// Google's sign-in page from a device-code answer; google.com/device whatever else it says.
fn verification_url(reply: &Value) -> String {
    ["verification_url", "verification_uri"]
        .iter()
        .filter_map(|key| reply[key].as_str())
        .find(|url| {
            reqwest::Url::parse(url).is_ok_and(|u| {
                u.scheme() == "https"
                    && matches!(
                        u.host_str(),
                        Some("google.com" | "www.google.com" | "youtube.com" | "www.youtube.com")
                    )
            })
        })
        .unwrap_or("https://www.google.com/device")
        .to_owned()
}

impl YouTube {
    pub fn new(state_dir: PathBuf) -> Result<Self, String> {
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
            .filter(|s| !s.refresh.is_empty());
        Ok(Self {
            api: build(Some(Duration::from_secs(20)))?,
            // Audio bodies are long: no whole-request timeout.
            media: build(None)?,
            state_dir,
            visitor: Mutex::default(),
            saved: Mutex::new(saved),
            access: tokio::sync::Mutex::default(),
            login: Mutex::default(),
        })
    }

    /// The client the player downloads the audio with.
    pub fn media_http(&self) -> reqwest::Client {
        self.media.clone()
    }

    async fn read(response: reqwest::Response) -> Result<(reqwest::StatusCode, Value), String> {
        let status = response.status();
        let mut response = response;
        let mut body = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|e| format!("YouTube: {}", e.without_url()))?
        {
            if body.len() + chunk.len() > MAX_REPLY {
                return Err("YouTube: the answer is too large".into());
            }
            body.extend_from_slice(&chunk);
        }
        let value = serde_json::from_slice(&body)
            .map_err(|_| format!("YouTube answered {status} with something unreadable"))?;
        Ok((status, value))
    }

    /// An InnerTube call (`search`, `player`).
    async fn post(&self, path: &str, agent: &str, body: &Value) -> Result<Value, String> {
        let response = self
            .api
            .post(format!("{API}/{path}?prettyPrint=false"))
            .header(reqwest::header::USER_AGENT, agent)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(body.to_string())
            .send()
            .await
            .map_err(|e| format!("YouTube: {}", e.without_url()))?;
        let (status, value) = Self::read(response).await?;
        if !status.is_success() {
            let message = value["error"]["message"].as_str().unwrap_or_default();
            return Err(format!("YouTube: HTTP {status} {message}")
                .trim()
                .to_owned());
        }
        if let Some(visitor) = value["responseContext"]["visitorData"]
            .as_str()
            .filter(|v| !v.is_empty() && v.len() <= 1024)
        {
            *self.visitor.lock().unwrap() = Some((Instant::now(), visitor.to_owned()));
        }
        Ok(value)
    }

    /// Videos for `query`, as found by YouTube's own search.
    pub async fn search(&self, query: &str, limit: usize) -> Result<Vec<Track>, String> {
        let mut body = json!({
            "context": {"client": {"clientName": "WEB", "clientVersion": WEB_VERSION, "hl": "ru"}},
            "query": query,
        });
        // A plain search first; only videos (no channels, playlists) if it found none.
        for videos_only in [false, true] {
            if videos_only {
                body["params"] = "EgIQAQ==".into();
            }
            let data = self.post("search", WEB_AGENT, &body).await?;
            let found = search_results(&data, limit);
            if !found.is_empty() {
                return Ok(found);
            }
        }
        Ok(Vec::new())
    }

    async fn visitor(&self) -> String {
        let fresh = || {
            self.visitor
                .lock()
                .unwrap()
                .as_ref()
                .filter(|(at, _)| at.elapsed() < VISITOR_FOR)
                .map(|(_, v)| v.clone())
        };
        if let Some(visitor) = fresh() {
            return visitor;
        }
        let _ = self.search("музыка", 1).await;
        fresh().unwrap_or_default()
    }

    /// The audio of `video`: AAC in fragmented MP4, fetched in byte ranges.
    pub async fn stream(&self, video: &str) -> Result<Stream, String> {
        if !valid_id(video) {
            return Err("not a YouTube video id".into());
        }
        let visitor = self.visitor().await;
        let body = json!({
            "context": {"client": {
                "clientName": "ANDROID_VR", "clientVersion": VR_VERSION, "deviceMake": "Oculus",
                "deviceModel": "Quest 3", "androidSdkVersion": 32, "osName": "Android",
                "osVersion": "12L", "visitorData": visitor, "hl": "ru",
            }},
            "videoId": video,
            "contentCheckOk": true,
            "racyCheckOk": true,
        });
        aac_stream(&self.post("player", VR_AGENT, &body).await?)
    }

    // ---- the sign-in ----

    async fn form(&self, path: &str, fields: &[(&str, &str)]) -> Result<Value, String> {
        let mut fields = fields.to_vec();
        fields.push(("client_id", TV_CLIENT_ID));
        let response = self
            .api
            .post(format!("{OAUTH}/{path}"))
            .header(reqwest::header::USER_AGENT, TV_AGENT)
            .form(&fields)
            .send()
            .await
            .map_err(|e| format!("Google: {}", e.without_url()))?;
        // OAuth errors come as HTTP 400 with a reason in the body.
        Ok(Self::read(response).await?.1)
    }

    /// Starts the sign-in: Google gives a code to enter at google.com/device; it is waited for
    /// in the background until it is entered or expires. The state, as `status` gives it.
    pub async fn begin_login(self: &Arc<Self>) -> Result<Value, String> {
        let device = uuid::Uuid::new_v4().simple().to_string();
        let reply = self
            .form(
                "device/code",
                &[
                    ("scope", SCOPE),
                    ("device_id", &device),
                    ("device_model", "ytlr::"),
                ],
            )
            .await?;
        let (code, device_code) = (
            reply["user_code"].as_str().unwrap_or_default(),
            reply["device_code"].as_str().unwrap_or_default().to_owned(),
        );
        if code.is_empty() || device_code.is_empty() {
            let error = reply["error"].as_str().unwrap_or("no code");
            return Err(format!("Google gave no sign-in code: {error}"));
        }
        let interval = reply["interval"].as_u64().unwrap_or(5).clamp(5, 60);
        let ttl = reply["expires_in"].as_u64().unwrap_or(1800).clamp(30, 1800);
        let me = self.clone();
        let task = tokio::spawn(async move {
            let waited = tokio::time::timeout(
                Duration::from_secs(ttl),
                me.wait_for_code(&device_code, interval),
            )
            .await
            .unwrap_or_else(|_| Err("the code expired".into()));
            let mut login = me.login.lock().unwrap();
            *login = Login {
                error: waited.err().unwrap_or_default(),
                ..Login::default()
            };
        });
        {
            let mut login = self.login.lock().unwrap();
            if let Some(old) = login.task.take() {
                old.abort();
            }
            *login = Login {
                code: code.to_owned(),
                url: verification_url(&reply),
                until: Some(Instant::now() + Duration::from_secs(ttl)),
                error: String::new(),
                task: Some(task.abort_handle()),
            };
        }
        eprintln!("youtube: sign-in started; waiting for the code to be entered");
        Ok(self.status())
    }

    async fn wait_for_code(&self, device_code: &str, mut interval: u64) -> Result<(), String> {
        loop {
            tokio::time::sleep(Duration::from_secs(interval)).await;
            let Ok(reply) = self
                .form(
                    "token",
                    &[
                        ("client_secret", TV_CLIENT_SECRET),
                        ("code", device_code),
                        ("grant_type", "http://oauth.net/grant_type/device/1.0"),
                    ],
                )
                .await
            else {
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
                error => return Err(format!("Google: {error}")),
            }
            let (Some(refresh), Some(access)) = (
                reply["refresh_token"].as_str(),
                reply["access_token"].as_str(),
            ) else {
                return Err("Google gave no token".into());
            };
            let expires = reply["expires_in"].as_u64().unwrap_or(3600);
            *self.access.lock().await = Some((
                Instant::now() + Duration::from_secs(expires.saturating_sub(60)),
                access.to_owned(),
            ));
            let name = self.account_name(access).await.unwrap_or_default();
            let saved = Saved {
                refresh: refresh.to_owned(),
                name,
            };
            self.save(&saved)?;
            eprintln!("youtube: signed in");
            *self.saved.lock().unwrap() = Some(saved);
            return Ok(());
        }
    }

    fn save(&self, saved: &Saved) -> Result<(), String> {
        let path = self.state_dir.join(AUTH_FILE);
        let temporary = self.state_dir.join(format!(".{AUTH_FILE}.tmp"));
        let bytes = serde_json::to_vec(saved).map_err(|e| e.to_string())?;
        {
            use std::{io::Write, os::unix::fs::OpenOptionsExt};
            let _ = std::fs::remove_file(&temporary);
            let mut file = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&temporary)
                .map_err(|e| format!("youtube: {e}"))?;
            file.write_all(&bytes)
                .and_then(|()| file.sync_all())
                .map_err(|e| format!("youtube: {e}"))?;
        }
        std::fs::rename(&temporary, &path).map_err(|e| format!("youtube: {e}"))
    }

    async fn account_name(&self, access: &str) -> Result<String, String> {
        let data = self
            .data_api(access, "channels", &[("part", "snippet"), ("mine", "true")])
            .await?;
        Ok(data["items"][0]["snippet"]["title"]
            .as_str()
            .unwrap_or_default()
            .to_owned())
    }

    /// Forgets the sign-in here (the access stays listed in the Google account until removed
    /// there).
    pub async fn logout(&self) {
        if let Some(task) = self.login.lock().unwrap().task.take() {
            task.abort();
        }
        *self.login.lock().unwrap() = Login::default();
        *self.access.lock().await = None;
        *self.saved.lock().unwrap() = None;
        let _ = std::fs::remove_file(self.state_dir.join(AUTH_FILE));
        eprintln!("youtube: signed out");
    }

    /// `{"signed_in", "name", "code", "url", "expires_in", "error"}` for the bot.
    pub fn status(&self) -> Value {
        let (signed_in, name) = self
            .saved
            .lock()
            .unwrap()
            .as_ref()
            .map_or((false, String::new()), |s| (true, s.name.clone()));
        let login = self.login.lock().unwrap();
        let left = login.until.map_or(0, |until| {
            until.saturating_duration_since(Instant::now()).as_secs()
        });
        json!({
            "signed_in": signed_in,
            "name": name,
            "code": login.code,
            "url": login.url,
            "expires_in": left,
            "error": login.error,
        })
    }

    /// An access token, renewed with the saved refresh token when it runs out.
    async fn bearer(&self) -> Result<String, String> {
        let mut access = self.access.lock().await;
        if let Some((until, token)) = access.as_ref()
            && Instant::now() < *until
        {
            return Ok(token.clone());
        }
        let refresh = self
            .saved
            .lock()
            .unwrap()
            .as_ref()
            .map(|s| s.refresh.clone())
            .ok_or("not signed in to YouTube (the bot's /admin -> YouTube)")?;
        let reply = self
            .form(
                "token",
                &[
                    ("client_secret", TV_CLIENT_SECRET),
                    ("refresh_token", &refresh),
                    ("grant_type", "refresh_token"),
                ],
            )
            .await?;
        if let Some(token) = reply["access_token"].as_str() {
            let expires = reply["expires_in"].as_u64().unwrap_or(3600);
            *access = Some((
                Instant::now() + Duration::from_secs(expires.saturating_sub(60)),
                token.to_owned(),
            ));
            return Ok(token.to_owned());
        }
        let error = reply["error"].as_str().unwrap_or("no token");
        if error == "invalid_grant" {
            // Revoked in the Google account, or expired: the sign-in has to be done again.
            *self.saved.lock().unwrap() = None;
            let _ = std::fs::remove_file(self.state_dir.join(AUTH_FILE));
            return Err("the YouTube sign-in is no longer valid; sign in again in the bot".into());
        }
        Err(format!("Google: {error}"))
    }

    async fn data_api(
        &self,
        access: &str,
        path: &str,
        query: &[(&str, &str)],
    ) -> Result<Value, String> {
        let response = self
            .api
            .get(format!("{DATA_API}/{path}"))
            .query(query)
            .bearer_auth(access)
            .send()
            .await
            .map_err(|e| format!("YouTube: {}", e.without_url()))?;
        let (status, value) = Self::read(response).await?;
        if !status.is_success() {
            let message = value["error"]["message"].as_str().unwrap_or_default();
            return Err(format!("YouTube: HTTP {status} {message}")
                .trim()
                .to_owned());
        }
        Ok(value)
    }

    /// The signed-in user's liked videos, newest first.
    pub async fn liked(&self, limit: usize) -> Result<Vec<Track>, String> {
        let access = self.bearer().await?;
        let limit = limit.min(MAX_LIKED);
        let mut tracks = Vec::new();
        let mut page = String::new();
        while tracks.len() < limit {
            let mut query = vec![
                ("part", "snippet,contentDetails"),
                ("myRating", "like"),
                ("maxResults", "50"),
            ];
            if !page.is_empty() {
                query.push(("pageToken", &page));
            }
            let data = self.data_api(&access, "videos", &query).await?;
            tracks.extend(liked_results(&data));
            match data["nextPageToken"].as_str() {
                Some(next) if !next.is_empty() => page = next.to_owned(),
                _ => break,
            }
        }
        tracks.truncate(limit);
        Ok(tracks)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn labels_lengths_and_ids_are_read() {
        assert_eq!(label(&json!({"simpleText": "Песня"})), "Песня");
        assert_eq!(
            label(&json!({"runs": [{"text": "Сплин"}, {"text": " - Выхода нет"}]})),
            "Сплин - Выхода нет"
        );
        assert_eq!(label(&json!(null)), "");
        assert_eq!(clock_ms("3:33"), Some(213_000));
        assert_eq!(clock_ms("1:02:03"), Some(3_723_000));
        assert_eq!(clock_ms("live"), None);
        assert_eq!(iso_ms("PT3M33S"), Some(213_000));
        assert_eq!(iso_ms("PT1H2M"), Some(3_720_000));
        assert_eq!(iso_ms("P1DT2H"), Some(93_600_000));
        assert_eq!(iso_ms("PT"), Some(0));
        assert_eq!(iso_ms("3:33"), None);
        assert!(valid_id("dQw4w9WgXcQ"));
        assert!(!valid_id("dQw4w9WgXc") && !valid_id("dQw4w9WgXc/") && !valid_id(""));
    }

    #[test]
    fn search_answers_give_their_videos_without_shorts_or_live() {
        let video = |id: &str, length: Option<&str>| {
            let mut v = json!({
                "videoId": id,
                "title": {"runs": [{"text": format!("Песня {id}")}]},
                "ownerText": {"runs": [{"text": "Канал"}]},
                "thumbnail": {"thumbnails": [{"url": "https://i.ytimg.com/s.jpg"}, {"url": "https://i.ytimg.com/l.jpg"}]},
            });
            if let Some(length) = length {
                v["lengthText"] = json!({"simpleText": length});
            }
            json!({"videoRenderer": v})
        };
        let mut short = video("shortshort1", Some("0:30"));
        short["videoRenderer"]["navigationEndpoint"] = json!({"reelWatchEndpoint": {}});
        let data = json!({"contents": {"twoColumnSearchResultsRenderer": {"primaryContents": {"sectionListRenderer": {"contents": [
            {"itemSectionRenderer": {"contents": [
                video("aaaaaaaaaa1", Some("3:33")),
                {"channelRenderer": {"channelId": "x"}},
                short,
                video("livelivelv1", None),
                {"shelfRenderer": {"content": {"verticalListRenderer": {"items": [video("bbbbbbbbbb2", Some("4:01"))]}}}},
                video("aaaaaaaaaa1", Some("3:33")),
            ]}}
        ]}}}}});
        let found = search_results(&data, 10);
        let ids: Vec<_> = found.iter().map(|t| t.youtube.clone().unwrap()).collect();
        assert_eq!(ids, ["aaaaaaaaaa1", "bbbbbbbbbb2"]);
        let first = &found[0];
        assert_eq!(
            (
                first.title.as_str(),
                first.artist.as_str(),
                first.duration_ms
            ),
            ("Песня aaaaaaaaaa1", "Канал", 213_000)
        );
        assert_eq!(first.art, "https://i.ytimg.com/l.jpg");
        assert_eq!(first.url, "https://www.youtube.com/watch?v=aaaaaaaaaa1");
        assert_eq!(search_results(&data, 1).len(), 1);
    }

    #[test]
    fn the_aac_track_is_taken_from_youtubes_own_servers() {
        let answer = |url: &str| {
            json!({
                "playabilityStatus": {"status": "OK"},
                "streamingData": {"adaptiveFormats": [
                    {"itag": 251, "mimeType": "audio/webm; codecs=\"opus\"", "url": "https://r1.googlevideo.com/opus"},
                    {"itag": 140, "mimeType": "audio/mp4; codecs=\"mp4a.40.2\"", "url": url, "contentLength": "3433500"},
                ]},
            })
        };
        let stream = aac_stream(&answer(
            "https://rr3---sn-x.googlevideo.com/videoplayback?id=1",
        ))
        .unwrap();
        assert_eq!(
            stream.url,
            "https://rr3---sn-x.googlevideo.com/videoplayback?id=1"
        );
        assert_eq!(
            (stream.hls, stream.codec, stream.ranged),
            (false, Codec::Aac, Some(3_433_500))
        );
        for bad in [
            "http://r1.googlevideo.com/x",
            "https://evil.example/x",
            "https://r1.googlevideo.com:8443/x",
            "https://a@r1.googlevideo.com/x",
        ] {
            assert!(aac_stream(&answer(bad)).is_err(), "{bad}");
        }
        let refused = json!({"playabilityStatus": {"status": "LOGIN_REQUIRED", "reason": "Sign in to confirm your age"}});
        assert_eq!(
            aac_stream(&refused).unwrap_err(),
            "YouTube: LOGIN_REQUIRED Sign in to confirm your age"
        );
        let opus_only = json!({"playabilityStatus": {"status": "OK"}, "streamingData": {"adaptiveFormats": [{"itag": 251, "mimeType": "audio/webm", "url": "https://r.googlevideo.com/x"}]}});
        assert!(aac_stream(&opus_only).unwrap_err().contains("no AAC"));
        let ciphered = json!({"playabilityStatus": {"status": "OK"}, "streamingData": {"adaptiveFormats": [{"itag": 140, "mimeType": "audio/mp4", "signatureCipher": "s=1"}]}});
        assert!(
            aac_stream(&ciphered)
                .unwrap_err()
                .contains("no direct link")
        );
    }

    #[test]
    fn liked_videos_come_from_the_data_api() {
        let data = json!({"items": [
            {"id": "aaaaaaaaaa1", "snippet": {"title": "Трек", "channelTitle": "Группа", "thumbnails": {"medium": {"url": "https://i.ytimg.com/m.jpg"}}}, "contentDetails": {"duration": "PT4M2S"}},
            {"id": "liveliveli1", "snippet": {"title": "Эфир"}, "contentDetails": {"duration": "P0D"}},
            {"id": "bad", "snippet": {}, "contentDetails": {"duration": "PT1M"}},
        ]});
        let liked = liked_results(&data);
        assert_eq!(liked.len(), 1);
        assert_eq!(
            (
                liked[0].title.as_str(),
                liked[0].artist.as_str(),
                liked[0].duration_ms
            ),
            ("Трек", "Группа", 242_000)
        );
        assert_eq!(liked[0].art, "https://i.ytimg.com/m.jpg");
    }

    #[test]
    fn the_sign_in_page_is_googles() {
        assert_eq!(
            verification_url(&json!({"verification_url": "https://www.google.com/device"})),
            "https://www.google.com/device"
        );
        assert_eq!(
            verification_url(&json!({"verification_uri": "https://youtube.com/activate"})),
            "https://youtube.com/activate"
        );
        assert_eq!(
            verification_url(&json!({"verification_url": "https://evil.example/device"})),
            "https://www.google.com/device"
        );
        assert_eq!(
            verification_url(&json!({})),
            "https://www.google.com/device"
        );
    }

    #[test]
    fn the_sign_in_is_kept_private_and_forgotten_on_logout() {
        let dir = std::env::temp_dir().join(format!("yt-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let youtube = YouTube::new(dir.clone()).unwrap();
        assert_eq!(youtube.status()["signed_in"], false);
        youtube
            .save(&Saved {
                refresh: "r".into(),
                name: "Олег".into(),
            })
            .unwrap();
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(dir.join(AUTH_FILE))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
        let again = YouTube::new(dir.clone()).unwrap();
        assert_eq!(again.status()["signed_in"], true);
        assert_eq!(again.status()["name"], "Олег");
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(again.logout());
        assert_eq!(again.status()["signed_in"], false);
        assert!(!dir.join(AUTH_FILE).exists());
        let _ = std::fs::remove_dir_all(dir);
    }
}
