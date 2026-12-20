//! YouTube as a second source next to SoundCloud: search, the signed-in user's liked videos and
//! their audio. The sign-in is a TV's ("enter the code at google.com/device"); its token stays in
//! the state directory (0600) and goes nowhere but to Google. Streams come from the Apple Vision
//! player, which gives direct links without running YouTube's JavaScript and without a PO token;
//! the AAC track (itag 140) is fragmented MP4, the shape the player already takes from
//! SoundCloud's HLS segments. The approach follows YaJarvis (MIT, github.com/newfpv/YaJarvis);
//! the player's identity, yt-dlp's `visionos` client (Unlicense, github.com/yt-dlp/yt-dlp). The
//! Android VR player (1.65.10) used before has its audio refused (HTTP 403) since August 2026,
//! after the first minute or so.
use crate::soundcloud::{Codec, Stream, Track};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

const API: &str = "https://www.youtube.com/youtubei/v1";
const OAUTH: &str = "https://www.youtube.com/o/oauth2";
const WEB_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/132.0 Safari/537.36";
const WEB_VERSION: &str = "2.20261112.01.00";
/// A YouTube player the audio is asked from: what InnerTube is told, and the User-Agent, which
/// the media servers check as well. As yt-dlp's clients without JavaScript or PO token
/// (December 2026).
struct Player {
    name: &'static str,
    /// X-YouTube-Client-Name.
    number: &'static str,
    version: &'static str,
    agent: &'static str,
    /// deviceMake, deviceModel, osName, osVersion.
    device: [&'static str; 4],
}

/// Apple Vision Pro (yt-dlp's `visionos`): the one that plays.
const VISION: Player = Player {
    name: "VISIONOS",
    number: "101",
    version: "1.02",
    agent: "Mozilla/5.0 (Macintosh; Intel Mac OS X 15_7_3) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/26.0 Safari/605.1.15",
    device: ["Apple", "RealityDevice17,1", "visionOS", "26.5.23O471"],
};
/// YouTube Create for iPhone (yt-dlp's `ios_producer`): only tried by `ytcheck`, to compare.
const PRODUCER: Player = Player {
    name: "IOS_PRODUCER",
    number: "92",
    version: "0.147.945",
    agent: "com.google.ios.youtubeproducer/0.147.945 (iPhone16,2; U; CPU iOS 18_3_2 like Mac OS X;)",
    device: ["Apple", "iPhone16,2", "iPhone", "18.3.2.22D82"],
};
const VISION_AGENT: &str = VISION.agent;
/// The players a refused link is asked for again, in turn. In December 2026 the media servers
/// began to refuse Apple Vision's links past their first megabyte, a new one at the same place
/// too: YouTube Create goes first, then Apple Vision again.
const RELINK: [&Player; 2] = [&PRODUCER, &VISION];
const TV_AGENT: &str = "Mozilla/5.0 (SMART-TV; Linux; Tizen 2.4.0) AppleWebKit/538.1 (KHTML, like Gecko) Version/2.4.0 TV Safari/538.1";
/// The TV client the signed-in pages (the liked videos) are asked with.
const TV_BROWSE_VERSION: &str = "7.20260114.12.00";
/// Pages of a playlist read at most.
const MAX_PAGES: usize = 8;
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
/// Videos listed lately (searches, likes) are remembered, so the panel can play them by id;
/// the memory starts over past this many.
const REMEMBERED: usize = 500;
/// Feeds (subscriptions, recommendations, history) and mixes list at most this many videos.
pub const MAX_FEED: usize = 60;
/// `tracks` asks YouTube about at most this many videos it does not remember.
const MAX_LOOKUPS: usize = 25;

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
    /// Videos listed lately, by id.
    listed: Mutex<HashMap<String, Track>>,
}

/// A playlist of the signed-in account, as the panel lists it.
#[derive(serde::Serialize, Debug, Clone, PartialEq, Eq)]
pub struct Playlist {
    pub id: String,
    pub title: String,
    /// "24 видео", as YouTube words it; may be empty.
    pub count: String,
    pub art: String,
}

/// A playlist id: `PL…`, `LL`, `WL`, `OLAK5uy_…`, `RD…`: letters, digits, `-` and `_`.
pub fn valid_playlist(id: &str) -> bool {
    (2..=64).contains(&id.len())
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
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

/// A video as the player describes it (`videoDetails`); live streams have no length to play to.
fn video_details(data: &Value) -> Option<Track> {
    let details = &data["videoDetails"];
    let id = details["videoId"].as_str().filter(|id| valid_id(id))?;
    if details["isLive"].as_bool() == Some(true) {
        return None;
    }
    let seconds: u64 = details["lengthSeconds"].as_str()?.parse().ok()?;
    if seconds == 0 {
        return None;
    }
    let text = |field: &str| {
        details[field]
            .as_str()
            .map(str::trim)
            .filter(|t| !t.is_empty())
            .unwrap_or("YouTube")
            .to_owned()
    };
    Some(Track::from_youtube(
        id.to_owned(),
        text("title"),
        text("author"),
        seconds * 1000,
        thumbnail(&details["thumbnail"]["thumbnails"]),
    ))
}

/// Finds a property anywhere below `value`.
fn find<'a>(value: &'a Value, property: &str, depth: usize) -> Option<&'a Value> {
    if depth > 16 {
        return None;
    }
    match value {
        Value::Object(fields) => fields
            .get(property)
            .or_else(|| fields.values().find_map(|v| find(v, property, depth + 1))),
        Value::Array(items) => items.iter().find_map(|v| find(v, property, depth + 1)),
        _ => None,
    }
}

/// One video of a playlist page: the web's `playlistVideoRenderer` or the TV's `tileRenderer`
/// (ads and non-video tiles left out). The length may be missing (0).
fn playlist_track(name: &str, item: &Value) -> Option<Track> {
    let (id, title, artist, length) = match name {
        "tileRenderer" => {
            let kind = item["contentType"].as_str().unwrap_or_default();
            if !(kind.is_empty() || kind == "TILE_CONTENT_TYPE_VIDEO")
                || find(item, "adBadgeViewModel", 0).is_some()
            {
                return None;
            }
            let id = find(item, "watchEndpoint", 0).and_then(|w| w["videoId"].as_str());
            let title = find(item, "tileMetadataRenderer", 0).map(|m| label(&m["title"]));
            let artist = find(item, "lineItemRenderer", 0).map(|l| label(&l["text"]));
            let length =
                find(item, "thumbnailOverlayTimeStatusRenderer", 0).map(|t| label(&t["text"]));
            (
                id,
                title.unwrap_or_default(),
                artist.unwrap_or_default(),
                length.unwrap_or_default(),
            )
        }
        _ => {
            let artist = ["shortBylineText", "ownerText", "longBylineText"]
                .iter()
                .map(|k| label(&item[k]))
                .find(|a| !a.is_empty())
                .unwrap_or_default();
            (
                item["videoId"].as_str(),
                label(&item["title"]),
                artist,
                label(&item["lengthText"]),
            )
        }
    };
    let id = id.filter(|id| valid_id(id))?;
    let title = title.trim().to_owned();
    if title.is_empty() {
        return None;
    }
    let art = find(item, "thumbnails", 0)
        .map(thumbnail)
        .unwrap_or_default();
    Some(Track::from_youtube(
        id.to_owned(),
        title,
        if artist.trim().is_empty() {
            "YouTube".into()
        } else {
            artist.trim().to_owned()
        },
        clock_ms(&length).unwrap_or(0),
        art,
    ))
}

/// The videos of a playlist page (signed-in, as the TV gets it), in order.
fn playlist_results(page: &Value, out: &mut Vec<Track>, limit: usize) {
    fn walk(value: &Value, depth: usize, out: &mut Vec<Track>, limit: usize) {
        if out.len() >= limit || depth > 24 {
            return;
        }
        match value {
            Value::Object(map) => {
                for name in [
                    "playlistVideoRenderer",
                    "tileRenderer",
                    "videoRenderer",
                    "gridVideoRenderer",
                    // The watch page: the videos of a mix, and the related ones.
                    "playlistPanelVideoRenderer",
                    "compactVideoRenderer",
                ] {
                    if let Some(item) = map.get(name) {
                        if let Some(track) = playlist_track(name, item)
                            && !out.iter().any(|t| t.youtube == track.youtube)
                        {
                            out.push(track);
                        }
                        return;
                    }
                }
                for (key, child) in map {
                    // Menus and headers carry other videos (suggestions), not the list's own.
                    if !matches!(
                        key.as_str(),
                        "menu" | "header" | "topbar" | "frameworkUpdates"
                    ) {
                        walk(child, depth + 1, out, limit);
                    }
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
    walk(page, 0, out, limit);
}

/// The songs of a watch page's mix (then its related videos), without the video it is for
/// and without live streams.
fn mix_results(data: &Value, seed: &str, limit: usize) -> Vec<Track> {
    let mut tracks = Vec::new();
    playlist_results(data, &mut tracks, limit + 1);
    tracks.retain(|t| t.youtube.as_deref() != Some(seed) && t.duration_ms > 0);
    tracks.truncate(limit);
    tracks
}

/// The playlists of a signed-in library page (TV tiles), in order.
fn playlist_tiles(page: &Value, out: &mut Vec<Playlist>, limit: usize) {
    fn walk(value: &Value, depth: usize, out: &mut Vec<Playlist>, limit: usize) {
        if out.len() >= limit || depth > 24 {
            return;
        }
        match value {
            Value::Object(map) => {
                if let Some(tile) = map.get("tileRenderer") {
                    if let Some(playlist) = playlist_tile(tile)
                        && !out.iter().any(|p| p.id == playlist.id)
                    {
                        out.push(playlist);
                    }
                    return;
                }
                for (key, child) in map {
                    if !matches!(key.as_str(), "menu" | "header" | "topbar" | "frameworkUpdates") {
                        walk(child, depth + 1, out, limit);
                    }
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
    walk(page, 0, out, limit);
}

fn playlist_tile(tile: &Value) -> Option<Playlist> {
    if tile["contentType"].as_str() != Some("TILE_CONTENT_TYPE_PLAYLIST") {
        return None;
    }
    let id = find(tile, "browseEndpoint", 0)
        .and_then(|b| b["browseId"].as_str())
        .and_then(|b| b.strip_prefix("VL"))
        .or_else(|| find(tile, "watchEndpoint", 0).and_then(|w| w["playlistId"].as_str()))
        .filter(|id| valid_playlist(id))?;
    let title = find(tile, "tileMetadataRenderer", 0)
        .map(|m| label(&m["title"]).trim().to_owned())
        .filter(|t| !t.is_empty())?;
    // "24 видео" sits on the cover or among the lines under the title.
    let mut count = find(tile, "thumbnailOverlayTimeStatusRenderer", 0)
        .map(|t| label(&t["text"]))
        .unwrap_or_default();
    if !count.chars().any(|c| c.is_ascii_digit()) {
        count = tile_lines(tile)
            .into_iter()
            .find(|l| l.chars().any(|c| c.is_ascii_digit()))
            .unwrap_or_default();
    }
    let art = find(tile, "thumbnails", 0).map(thumbnail).unwrap_or_default();
    Some(Playlist {
        id: id.to_owned(),
        title,
        count: count.trim().to_owned(),
        art,
    })
}

/// The texts of a tile's lines (channel, views, counts).
fn tile_lines(tile: &Value) -> Vec<String> {
    fn walk(value: &Value, depth: usize, out: &mut Vec<String>) {
        if depth > 16 {
            return;
        }
        match value {
            Value::Object(map) => {
                if let Some(item) = map.get("lineItemRenderer") {
                    out.push(label(&item["text"]));
                    return;
                }
                map.values().for_each(|v| walk(v, depth + 1, out));
            }
            Value::Array(items) => items.iter().for_each(|v| walk(v, depth + 1, out)),
            _ => {}
        }
    }
    let mut out = Vec::new();
    walk(tile, 0, &mut out);
    out
}

/// The endpoint of a page's first tab (`tabRenderer` → `endpoint` → `browseEndpoint`), as
/// a body to browse it; `None` if the page has no tabs to open.
fn first_tab(page: &Value) -> Option<Value> {
    let tab = find(page, "tabRenderer", 0)?;
    let endpoint = find(tab, "browseEndpoint", 0)?;
    let id = endpoint["browseId"].as_str()?;
    let mut body = json!({"browseId": id});
    if let Some(params) = endpoint["params"].as_str() {
        body["params"] = json!(params);
    }
    Some(body)
}

/// The blocks of a page and how many of each ("tileRenderer 12, tabRenderer 4"), the kinds
/// of its tiles, and whether it goes on: how it is built, without any of its texts.
fn shape(page: &Value) -> String {
    fn walk(
        value: &Value,
        depth: usize,
        blocks: &mut std::collections::BTreeMap<String, usize>,
        kinds: &mut std::collections::BTreeMap<String, usize>,
    ) {
        if depth > 40 {
            return;
        }
        match value {
            Value::Object(map) => {
                for (key, child) in map {
                    if key.ends_with("Renderer") || key.ends_with("ViewModel") {
                        *blocks.entry(key.clone()).or_default() += 1;
                    }
                    if key == "contentType"
                        && let Some(kind) = child.as_str()
                    {
                        *kinds.entry(kind.trim_start_matches("TILE_CONTENT_TYPE_").to_owned()).or_default() += 1;
                    }
                    walk(child, depth + 1, blocks, kinds);
                }
            }
            Value::Array(items) => items.iter().for_each(|v| walk(v, depth + 1, blocks, kinds)),
            _ => {}
        }
    }
    let (mut blocks, mut kinds) = Default::default();
    walk(page, 0, &mut blocks, &mut kinds);
    let list = |map: &std::collections::BTreeMap<String, usize>| {
        let mut items: Vec<_> = map.iter().collect();
        items.sort_by(|a, b| b.1.cmp(a.1).then(a.0.cmp(b.0)));
        items.iter().take(14).map(|(k, n)| format!("{k} {n}")).collect::<Vec<_>>().join(", ")
    };
    format!(
        "{}; плитки: {}; дальше: {}",
        list(&blocks),
        if kinds.is_empty() { "нет".to_owned() } else { list(&kinds) },
        if continuation(page).is_some() { "есть" } else { "нет" }
    )
}

/// The token of a playlist page's next page.
fn continuation(page: &Value) -> Option<String> {
    fn walk(value: &Value, depth: usize) -> Option<String> {
        if depth > 24 {
            return None;
        }
        match value {
            Value::Object(map) => {
                let token = value["continuationItemRenderer"]["continuationEndpoint"]
                    ["continuationCommand"]["token"]
                    .as_str()
                    .or_else(|| value["nextContinuationData"]["continuation"].as_str())
                    .filter(|t| !t.is_empty());
                if let Some(token) = token {
                    return Some(token.to_owned());
                }
                map.iter()
                    .filter(|(key, _)| {
                        !matches!(key.as_str(), "menu" | "header" | "navigationEndpoint")
                    })
                    .find_map(|(_, child)| walk(child, depth + 1))
            }
            Value::Array(items) => items.iter().find_map(|item| walk(item, depth + 1)),
            _ => None,
        }
    }
    walk(page, 0)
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

/// What a player's answer offers, for `ytcheck` when there is no AAC: each format's itag and
/// type, and whether there is an HLS playlist.
fn formats_of(data: &Value) -> String {
    let streaming = &data["streamingData"];
    let mut kinds: Vec<String> = ["formats", "adaptiveFormats"]
        .iter()
        .flat_map(|list| streaming[list].as_array().into_iter().flatten())
        .map(|f| {
            let mime = f["mimeType"].as_str().unwrap_or("?");
            let kind = mime.split(';').next().unwrap_or(mime);
            format!("{} {kind}", f["itag"].as_u64().unwrap_or(0))
        })
        .collect();
    if streaming["hlsManifestUrl"].is_string() {
        kinds.push("HLS".into());
    }
    if kinds.is_empty() {
        "ничего".into()
    } else {
        kinds.join(", ")
    }
}

/// A video's id from a link (`watch?v=`, `youtu.be/`, `shorts/`, YouTube Music) or the id
/// itself.
pub fn video_of(text: &str) -> Option<String> {
    let text = text.trim();
    if valid_id(text) {
        return Some(text.to_owned());
    }
    let url = reqwest::Url::parse(text).ok()?;
    let host = url.host_str()?.trim_start_matches("www.").trim_start_matches("m.");
    let id = match host {
        "youtu.be" => url.path().trim_start_matches('/').to_owned(),
        "youtube.com" | "music.youtube.com" => match url.path() {
            "/watch" => url.query_pairs().find(|(k, _)| k == "v")?.1.into_owned(),
            path => path.strip_prefix("/shorts/")?.to_owned(),
        },
        _ => return None,
    };
    valid_id(&id).then_some(id)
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
        let media = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .no_proxy()
            // The media servers check that the audio is fetched by the player that asked for it.
            .user_agent(VISION_AGENT)
            .build()
            .map_err(|e| e.to_string())?;
        Ok(Self {
            api: build(Some(Duration::from_secs(20)))?,
            // Audio bodies are long: no whole-request timeout.
            media,
            state_dir,
            visitor: Mutex::default(),
            saved: Mutex::new(saved),
            access: tokio::sync::Mutex::default(),
            login: Mutex::default(),
            listed: Mutex::default(),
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
        self.post_as(path, agent, &[], body).await
    }

    /// An InnerTube call with the headers that name the client.
    async fn post_as(
        &self,
        path: &str,
        agent: &str,
        headers: &[(&str, &str)],
        body: &Value,
    ) -> Result<Value, String> {
        let mut request = self
            .api
            .post(format!("{API}/{path}?prettyPrint=false"))
            .header(reqwest::header::USER_AGENT, agent);
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let response = request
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
                self.remember(&found);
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

    fn remember(&self, tracks: &[Track]) {
        let mut listed = self.listed.lock().unwrap();
        if listed.len() + tracks.len() > REMEMBERED {
            listed.clear();
        }
        for track in tracks {
            if let Some(video) = &track.youtube {
                listed.insert(video.clone(), track.clone());
            }
        }
    }

    /// These videos, in this order: from what was listed lately, or else as YouTube's player
    /// describes them. Videos that cannot be played (gone, private) are left out.
    pub async fn tracks(&self, videos: &[String]) -> Result<Vec<Track>, String> {
        let mut tracks = Vec::new();
        let mut lookups = 0;
        let mut last_error = None;
        for video in videos.iter().filter(|v| valid_id(v)) {
            let known = self.listed.lock().unwrap().get(video).cloned();
            match known {
                Some(track) => tracks.push(track),
                None if lookups < MAX_LOOKUPS => {
                    lookups += 1;
                    match self.player(&VISION, video).await.and_then(|data| {
                        video_details(&data).ok_or_else(|| "not a video to play".to_owned())
                    }) {
                        Ok(track) => tracks.push(track),
                        Err(e) => last_error = Some(e),
                    }
                }
                None => {}
            }
        }
        if tracks.is_empty()
            && let Some(e) = last_error
        {
            return Err(e);
        }
        self.remember(&tracks);
        Ok(tracks)
    }

    /// The audio of `video`: AAC in fragmented MP4, fetched in byte ranges.
    pub async fn stream(&self, video: &str) -> Result<Stream, String> {
        aac_stream(&self.player(&VISION, video).await?)
    }

    /// A new link to `video`'s audio after one was refused: the `turn`th of `RELINK`'s players
    /// (in a circle), with its User-Agent, which its media server checks.
    pub async fn fresh_stream(&self, video: &str, turn: usize) -> Result<crate::player::Fresh, String> {
        let player = RELINK[turn % RELINK.len()];
        let stream = self
            .player(player, video)
            .await
            .and_then(|data| aac_stream(&data))
            .map_err(|e| format!("{}: {e}", player.name))?;
        Ok(crate::player::Fresh {
            url: stream.url,
            length: stream.ranged.unwrap_or(0),
            agent: Some(player.agent),
            via: player.name,
        })
    }

    /// What one of YouTube's players says about `video`.
    async fn player(&self, player: &Player, video: &str) -> Result<Value, String> {
        if !valid_id(video) {
            return Err("not a YouTube video id".into());
        }
        let visitor = self.visitor().await;
        let [make, model, os, os_version] = player.device;
        let body = json!({
            "context": {"client": {
                "clientName": player.name, "clientVersion": player.version, "deviceMake": make,
                "deviceModel": model, "userAgent": player.agent, "osName": os,
                "osVersion": os_version, "visitorData": visitor, "hl": "ru",
            }},
            "videoId": video,
            "contentCheckOk": true,
            "racyCheckOk": true,
        });
        let headers = [
            ("X-YouTube-Client-Name", player.number),
            ("X-YouTube-Client-Version", player.version),
        ];
        self.post_as("player", player.agent, &headers, &body).await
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
            // The name would need the Data API, off for the TV client: the bot says "аккаунт Google".
            let name = String::new();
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

    /// A signed-in page, asked as the YouTube TV app asks it.
    async fn browse(&self, access: &str, body: Value) -> Result<Value, String> {
        self.signed("browse", access, body).await
    }

    /// Puts `video` into the signed-in user's liked videos (`on`) or takes it out of them.
    pub async fn rate(&self, video: &str, on: bool) -> Result<(), String> {
        if !valid_id(video) {
            return Err("not a YouTube video id".into());
        }
        let access = self.bearer().await?;
        let path = if on { "like/like" } else { "like/removelike" };
        self.signed(path, &access, json!({"target": {"videoId": video}}))
            .await?;
        eprintln!("youtube: {} {video}", if on { "liked" } else { "unliked" });
        Ok(())
    }

    /// A signed-in InnerTube call (`browse`, `like/like`), as the TV app makes it.
    async fn signed(&self, path: &str, access: &str, body: Value) -> Result<Value, String> {
        let mut body = body;
        body["context"] = json!({"client": {
            "clientName": "TVHTML5", "clientVersion": TV_BROWSE_VERSION, "hl": "ru",
            "platform": "TV", "deviceMake": "Samsung", "deviceModel": "SmartTV",
        }});
        let response = self
            .api
            .post(format!("{API}/{path}?prettyPrint=false"))
            .header(reqwest::header::USER_AGENT, TV_AGENT)
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .header("X-YouTube-Client-Name", "7")
            .header("X-YouTube-Client-Version", TV_BROWSE_VERSION)
            .header(reqwest::header::ORIGIN, "https://www.youtube.com")
            .bearer_auth(access)
            .body(body.to_string())
            .send()
            .await
            .map_err(|e| format!("YouTube: {}", e.without_url()))?;
        let (status, value) = Self::read(response).await?;
        if matches!(status.as_u16(), 401 | 403)
            || value["responseContext"]["mainAppWebResponseContext"]["loggedOut"] == true
        {
            return Err("YouTube wants the sign-in again (the bot's /admin -> YouTube)".into());
        }
        if !status.is_success() {
            let message = value["error"]["message"].as_str().unwrap_or_default();
            return Err(format!("YouTube: HTTP {status} {message}")
                .trim()
                .to_owned());
        }
        Ok(value)
    }

    /// The videos of a signed-in page (a feed or a playlist), page after page up to `limit`;
    /// in feeds (`playable`), only videos with a length (no live streams, no premieres).
    async fn signed_videos(
        &self,
        browse_id: &str,
        limit: usize,
        playable: bool,
    ) -> Result<Vec<Track>, String> {
        let access = self.bearer().await?;
        let mut tracks = Vec::new();
        let mut body = json!({"browseId": browse_id});
        let mut opened_tab = false;
        for _ in 0..MAX_PAGES {
            let page = self.browse(&access, body).await?;
            playlist_results(&page, &mut tracks, limit);
            // A page of tabs ("Все", then a tab per channel) with no videos of its own: the
            // videos are in its first tab, asked for on their own.
            if tracks.is_empty()
                && !opened_tab
                && let Some(tab) = first_tab(&page)
            {
                opened_tab = true;
                body = tab;
                continue;
            }
            match continuation(&page) {
                Some(token) if tracks.len() < limit => body = json!({"continuation": token}),
                _ => break,
            }
        }
        if playable {
            tracks.retain(|t| t.duration_ms > 0);
        }
        eprintln!("youtube: {} videos ({browse_id})", tracks.len());
        self.remember(&tracks);
        Ok(tracks)
    }

    /// New videos of the channels the account follows.
    pub async fn subscriptions(&self, limit: usize) -> Result<Vec<Track>, String> {
        self.signed_videos("FEsubscriptions", limit, true).await
    }

    /// What YouTube recommends to the account (its TV home page).
    pub async fn recommended(&self, limit: usize) -> Result<Vec<Track>, String> {
        self.signed_videos("FEwhat_to_watch", limit, true).await
    }

    /// What the account watched lately.
    pub async fn history(&self, limit: usize) -> Result<Vec<Track>, String> {
        self.signed_videos("FEhistory", limit, false).await
    }

    /// The videos of a playlist (the account's own, or any public one).
    pub async fn playlist(&self, id: &str, limit: usize) -> Result<Vec<Track>, String> {
        if !valid_playlist(id) {
            return Err("not a YouTube playlist id".into());
        }
        self.signed_videos(&format!("VL{id}"), limit, false).await
    }

    /// The account's playlists, as the TV's library lists them.
    pub async fn playlists(&self, limit: usize) -> Result<Vec<Playlist>, String> {
        let access = self.bearer().await?;
        for page in ["FEplaylist_aggregation", "FElibrary"] {
            let mut out = Vec::new();
            playlist_tiles(&self.browse(&access, json!({"browseId": page})).await?, &mut out, limit);
            if !out.is_empty() {
                eprintln!("youtube: {} playlists ({page})", out.len());
                return Ok(out);
            }
        }
        Ok(Vec::new())
    }

    /// A mix like YouTube's own ("Радио"): songs like `video`, without it; no sign-in needed.
    pub async fn mix(&self, video: &str, limit: usize) -> Result<Vec<Track>, String> {
        if !valid_id(video) {
            return Err("not a YouTube video id".into());
        }
        let body = json!({
            "context": {"client": {"clientName": "WEB", "clientVersion": WEB_VERSION, "hl": "ru"}},
            "videoId": video,
            "playlistId": format!("RD{video}"),
        });
        let tracks = mix_results(&self.post("next", WEB_AGENT, &body).await?, video, limit);
        self.remember(&tracks);
        Ok(tracks)
    }

    /// How a signed-in page is built, for `ytcheck`: which blocks came and how many (never
    /// their texts), to see why a list comes out empty.
    async fn page_shape(&self, browse_id: &str) -> String {
        match self.bearer().await {
            Ok(access) => match self.browse(&access, json!({"browseId": browse_id})).await {
                Ok(page) => shape(&page),
                Err(e) => format!("ошибка — {e}"),
            },
            Err(e) => format!("ошибка — {e}"),
        }
    }

    /// `soundiya ytcheck`: what each YouTube list gives on this speaker, one line each.
    /// Whether the media servers give the audio of `video` past its first minute, for each
    /// player: read from the start in the player's ranges (as playing and a seek forward do),
    /// then a range from the middle at once (as a jump would).
    async fn check_audio(&self, video: &str) -> Vec<String> {
        let mut lines = Vec::new();
        for player in [&VISION, &PRODUCER] {
            let text = match self.player(player, video).await {
                Ok(data) => match aac_stream(&data) {
                    Ok(stream) => self.read_audio(player, &stream).await,
                    Err(e) => format!("ошибка — {e} · есть: {}", formats_of(&data)),
                },
                Err(e) => format!("ошибка — {e}"),
            };
            lines.push(format!("аудио {}: {text}", player.name));
        }
        lines
    }

    async fn read_audio(&self, player: &Player, stream: &Stream) -> String {
        const STEP: u64 = 256 << 10;
        const IN_ORDER: u64 = 2 << 20;
        let length = stream.ranged.unwrap_or(0);
        // How many bytes a range brought (fewer than asked: the end of the file).
        let range = |start: u64, end: u64| async move {
            let answer = self
                .media
                .get(&stream.url)
                .header(reqwest::header::USER_AGENT, player.agent)
                .header(reqwest::header::RANGE, format!("bytes={start}-{end}"))
                .timeout(Duration::from_secs(20))
                .send()
                .await
                .map_err(|e| e.without_url().to_string())?;
            let status = answer.status();
            if status != reqwest::StatusCode::PARTIAL_CONTENT {
                return Err(format!("HTTP {status}"));
            }
            answer
                .bytes()
                .await
                .map(|b| b.len() as u64)
                .map_err(|e| e.without_url().to_string())
        };
        let throttled =
            reqwest::Url::parse(&stream.url).is_ok_and(|u| u.query_pairs().any(|(k, _)| k == "n"));
        let size = if length > 0 {
            format!("{:.1} МБ", length as f64 / f64::from(1 << 20))
        } else {
            "длина не указана".to_owned()
        };
        let mut text = format!("AAC {size}{}", if throttled { ", в ссылке n" } else { "" });
        // Read in order as far as `IN_ORDER` (past the first megabyte), or to the end.
        let until = if length > 0 { IN_ORDER.min(length) } else { IN_ORDER };
        let mut at = 0;
        let mut refused = false;
        while at < until {
            let end = if length > 0 { (at + STEP).min(length) } else { at + STEP } - 1;
            match range(at, end).await {
                Ok(got) => {
                    at += got;
                    if got < end + 1 - (at - got) {
                        break;
                    }
                }
                Err(e) => {
                    text += &format!(" · подряд: отказ на {} КБ — {e}", at >> 10);
                    refused = true;
                    break;
                }
            }
        }
        if !refused {
            text += &format!(" · подряд {:.1} МБ: ок", at as f64 / f64::from(1 << 20));
        }
        if length > 2 * IN_ORDER {
            let start = length / 2;
            text += &match range(start, start + (64 << 10) - 1).await {
                Ok(_) => " · середина сразу: ок".to_owned(),
                Err(e) => format!(" · середина сразу: {e}"),
            };
        }
        text
    }

    /// `ytcheck` with a video given: only its audio, from each player.
    pub async fn check_video(&self, video: &str) -> String {
        self.check_audio(video).await.join(" | ")
    }

    pub async fn check(&self) -> String {
        fn line<T>(name: &str, found: &Result<Vec<T>, String>, first: impl Fn(&T) -> String) -> String {
            match found {
                Ok(items) if items.is_empty() => format!("{name}: пусто"),
                Ok(items) => format!("{name}: {} · «{}»", items.len(), first(&items[0])),
                Err(e) => format!("{name}: ошибка — {e}"),
            }
        }
        let title = |t: &Track| t.title.clone();
        let search = self.search("музыка", 10).await;
        let seed = search
            .as_ref()
            .ok()
            .and_then(|found| found.first())
            .and_then(|t| t.youtube.clone());
        let mix = match &seed {
            Some(video) => self.mix(video, 25).await,
            None => Err("нет видео для микса".into()),
        };
        let mut lines = vec![line("поиск", &search, title), line("микс", &mix, title)];
        if let Some(video) = &seed {
            lines.extend(self.check_audio(video).await);
        }
        if self.status()["signed_in"] == true {
            lines.push(line("лайки", &self.liked(MAX_LIKED).await, title));
            // A list that comes out empty or short: how its page is built, to see why.
            for (name, page, found) in [
                ("подписки", "FEsubscriptions", self.subscriptions(MAX_FEED).await),
                ("рекомендации", "FEwhat_to_watch", self.recommended(MAX_FEED).await),
                ("история", "FEhistory", self.history(MAX_FEED).await),
            ] {
                let few = found.as_ref().is_ok_and(|t| t.len() < 3);
                let mut text = line(name, &found, title);
                if few {
                    text += &format!(" · разметка: {}", self.page_shape(page).await);
                }
                lines.push(text);
            }
            let playlists = self.playlists(50).await;
            lines.push(line("плейлисты", &playlists, |p: &Playlist| {
                format!("{} [{}]", p.title, p.id.get(..2).unwrap_or(""))
            }));
            for playlist in playlists.iter().flatten().take(3) {
                let found = self.playlist(&playlist.id, 50).await;
                let mut text = line(&format!("плейлист «{}»", playlist.title), &found, title);
                if found.as_ref().is_ok_and(|t| t.is_empty()) {
                    text += &format!(" · разметка: {}", self.page_shape(&format!("VL{}", playlist.id)).await);
                }
                lines.push(text);
            }
        } else {
            lines.push("вход: нет — лайки, подписки, рекомендации, история и плейлисты после входа".into());
        }
        lines.join(" | ")
    }

    /// The signed-in user's liked videos (the "LL" playlist; YouTube Music's "LM" if that one
    /// is empty), newest first.
    pub async fn liked(&self, limit: usize) -> Result<Vec<Track>, String> {
        let access = self.bearer().await?;
        let limit = limit.min(MAX_LIKED);
        for playlist in ["LL", "LM"] {
            let mut tracks = Vec::new();
            let mut body = json!({"browseId": format!("VL{playlist}")});
            for _ in 0..MAX_PAGES {
                let page = self.browse(&access, body).await?;
                playlist_results(&page, &mut tracks, limit);
                match continuation(&page) {
                    Some(token) if tracks.len() < limit => body = json!({"continuation": token}),
                    _ => break,
                }
            }
            if !tracks.is_empty() {
                eprintln!("youtube: {} liked videos ({playlist})", tracks.len());
                self.remember(&tracks);
                return Ok(tracks);
            }
        }
        Ok(Vec::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_video_is_found_in_its_links() {
        let id = "dQw4w9WgXcQ";
        for link in [
            "dQw4w9WgXcQ",
            " https://www.youtube.com/watch?v=dQw4w9WgXcQ&t=42 ",
            "https://youtube.com/watch?list=PL1&v=dQw4w9WgXcQ",
            "https://m.youtube.com/watch?v=dQw4w9WgXcQ",
            "https://music.youtube.com/watch?v=dQw4w9WgXcQ",
            "https://youtu.be/dQw4w9WgXcQ?si=abc",
            "https://www.youtube.com/shorts/dQw4w9WgXcQ",
        ] {
            assert_eq!(video_of(link).as_deref(), Some(id), "{link}");
        }
        for bad in ["", "dQw4w9WgXc", "https://example.com/watch?v=dQw4w9WgXcQ", "https://youtu.be/../x",
                    "https://www.youtube.com/watch?v=bad", "https://www.youtube.com/channel/dQw4w9WgXcQ"] {
            assert_eq!(video_of(bad), None, "{bad}");
        }
    }

    #[test]
    fn what_a_player_offers_is_listed_when_there_is_no_aac() {
        let data = json!({"streamingData": {
            "formats": [{"itag": 18, "mimeType": "video/mp4; codecs=\"avc1.42001E, mp4a.40.2\""}],
            "adaptiveFormats": [{"itag": 251, "mimeType": "audio/webm; codecs=\"opus\""}],
            "hlsManifestUrl": "https://manifest.googlevideo.com/x"
        }});
        assert_eq!(formats_of(&data), "18 video/mp4, 251 audio/webm, HLS");
        assert_eq!(formats_of(&json!({})), "ничего");
        assert!(aac_stream(&json!({"playabilityStatus": {"status": "OK"}, "streamingData": data["streamingData"]})).is_err());
    }

    #[test]
    fn a_refused_link_is_asked_for_again_from_youtube_create_first() {
        assert_eq!(RELINK.map(|p| p.name), ["IOS_PRODUCER", "VISIONOS"]);
    }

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
    fn liked_videos_are_read_from_the_tv_and_web_playlist_pages() {
        let tile = |id: &str, kind: &str| {
            json!({"tileRenderer": {
                "contentType": kind,
                "header": {"tileHeaderRenderer": {
                    "thumbnail": {"thumbnails": [{"url": "https://i.ytimg.com/t.jpg"}]},
                    "thumbnailOverlays": [{"thumbnailOverlayTimeStatusRenderer": {"text": {"simpleText": "4:02"}}}],
                }},
                "metadata": {"tileMetadataRenderer": {
                    "title": {"simpleText": format!("Трек {id}")},
                    "lines": [{"lineRenderer": {"items": [{"lineItemRenderer": {"text": {"runs": [{"text": "Группа"}]}}}]}}],
                }},
                "onSelectCommand": {"watchEndpoint": {"videoId": id}},
            }})
        };
        let mut ad = tile("adadadadad1", "TILE_CONTENT_TYPE_VIDEO");
        ad["tileRenderer"]["badge"] = json!({"adBadgeViewModel": {}});
        let page = json!({
            "contents": {"tvBrowseRenderer": {"content": {"tvSurfaceContentRenderer": {"content": {"gridRenderer": {"items": [
                tile("aaaaaaaaaa1", "TILE_CONTENT_TYPE_VIDEO"),
                tile("pppppppppp1", "TILE_CONTENT_TYPE_PLAYLIST"),
                ad,
                tile("bbbbbbbbbb2", ""),
                {"continuationItemRenderer": {"continuationEndpoint": {"continuationCommand": {"token": "NEXT"}}}},
            ]}}}}}},
            "header": {"tileRenderer": tile("hhhhhhhhhh1", "")["tileRenderer"]},
        });
        let mut tracks = Vec::new();
        playlist_results(&page, &mut tracks, 10);
        let ids: Vec<_> = tracks.iter().map(|t| t.youtube.clone().unwrap()).collect();
        assert_eq!(ids, ["aaaaaaaaaa1", "bbbbbbbbbb2"]);
        assert_eq!(
            (
                tracks[0].title.as_str(),
                tracks[0].artist.as_str(),
                tracks[0].duration_ms
            ),
            ("Трек aaaaaaaaaa1", "Группа", 242_000)
        );
        assert_eq!(tracks[0].art, "https://i.ytimg.com/t.jpg");
        assert_eq!(continuation(&page).as_deref(), Some("NEXT"));
        // The web's page, with its continuation.
        let web = json!({"contents": {"playlistVideoListRenderer": {"contents": [
            {"playlistVideoRenderer": {"videoId": "cccccccccc3", "title": {"runs": [{"text": "Песня"}]},
                "shortBylineText": {"runs": [{"text": "Канал"}]}, "lengthText": {"simpleText": "3:10"}}},
        ], "continuations": [{"nextContinuationData": {"continuation": "MORE"}}]}}});
        playlist_results(&web, &mut tracks, 10);
        assert_eq!(tracks.len(), 3);
        assert_eq!(
            (tracks[2].artist.as_str(), tracks[2].duration_ms),
            ("Канал", 190_000)
        );
        assert_eq!(continuation(&web).as_deref(), Some("MORE"));
        // The limit holds; a page without more has no token.
        let mut few = Vec::new();
        playlist_results(&page, &mut few, 1);
        assert_eq!(few.len(), 1);
        assert_eq!(continuation(&json!({"contents": {}})), None);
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

    /// The TV's subscriptions: tabs ("Все", a tab per channel) whose videos come on their own.
    #[test]
    fn a_page_of_tabs_opens_its_first_tab_and_its_shape_has_no_texts() {
        let page = json!({"contents": {"tvBrowseRenderer": {"content": {"tvSecondaryNavRenderer": {"sections": [
            {"tvSecondaryNavSectionRenderer": {"tabs": [
                {"tabRenderer": {"title": "Все", "endpoint": {"browseEndpoint": {"browseId": "FEsubscriptions", "params": "EgIIAQ%3D%3D"}}}},
                {"tabRenderer": {"title": "Канал Олега", "endpoint": {"browseEndpoint": {"browseId": "UCxyz"}}}},
            ]}},
        ]}}}}});
        assert_eq!(first_tab(&page), Some(json!({"browseId": "FEsubscriptions", "params": "EgIIAQ%3D%3D"})));
        assert_eq!(first_tab(&json!({"contents": {}})), None);
        let built = shape(&page);
        assert!(built.starts_with("tabRenderer 2, "), "{built}");
        assert!(built.contains("tvBrowseRenderer 1") && built.ends_with("плитки: нет; дальше: нет"), "{built}");
        assert!(!built.contains("Олег") && !built.contains("UCxyz") && !built.contains("Все"), "{built}");
        let tiles = json!({"items": [{"tileRenderer": {"contentType": "TILE_CONTENT_TYPE_VIDEO"}}, {"tileRenderer": {"contentType": "TILE_CONTENT_TYPE_CHANNEL"}}]});
        assert!(shape(&tiles).contains("плитки: CHANNEL 1, VIDEO 1"));
    }

    #[test]
    fn titles_come_on_one_line() {
        let track = Track::from_youtube("aaaaaaaaaaa".into(), "Шадэ, Мот\nХИТЫ 2026  #хиты".into(), " A\tB ".into(), 1, String::new());
        assert_eq!((track.title.as_str(), track.artist.as_str()), ("Шадэ, Мот ХИТЫ 2026 #хиты", "A B"));
    }

    #[test]
    fn a_mix_lists_songs_like_the_video_without_it() {
        let panel = |id: &str, title: &str, length: &str| json!({"playlistPanelVideoRenderer": {
            "videoId": id, "title": {"simpleText": title}, "shortBylineText": {"runs": [{"text": "КИНО"}]},
            "lengthText": {"simpleText": length},
            "thumbnail": {"thumbnails": [{"url": "https://i.ytimg.com/vi/x/default.jpg"}]},
        }});
        let data = json!({"contents": {"twoColumnWatchNextResults": {
            "playlist": {"playlist": {"contents": [
                panel("seedseedsee", "Группа крови", "4:46"),
                panel("aaaaaaaaaaa", "Кукушка", "6:36"),
                panel("bbbbbbbbbbb", "Live", ""),
                panel("ccccccccccc", "Звезда", "3:45"),
            ]}},
            "secondaryResults": {"secondaryResults": {"results": [{"compactVideoRenderer": {
                "videoId": "ddddddddddd", "title": {"simpleText": "Похожее"},
                "longBylineText": {"runs": [{"text": "Сплин"}]}, "lengthText": {"simpleText": "3:10"},
            }}]}},
        }}});
        let mix = mix_results(&data, "seedseedsee", 25);
        let titles: Vec<&str> = mix.iter().map(|t| t.title.as_str()).collect();
        assert_eq!(titles, ["Кукушка", "Звезда", "Похожее"]);
        assert_eq!((mix[0].artist.as_str(), mix[0].duration_ms), ("КИНО", 396_000));
        assert_eq!(mix_results(&data, "seedseedsee", 1).len(), 1);
        assert!(mix_results(&json!({}), "seedseedsee", 25).is_empty());
    }

    #[test]
    fn the_library_lists_playlists_and_not_videos() {
        let tile = |kind: &str, browse: &str, title: &str, line: &str| json!({"tileRenderer": {
            "contentType": kind,
            "header": {"tileHeaderRenderer": {"thumbnail": {"thumbnails": [{"url": "https://i.ytimg.com/p.jpg"}]}}},
            "metadata": {"tileMetadataRenderer": {"title": {"simpleText": title}, "lines": [{"lineRenderer": {"items": [
                {"lineItemRenderer": {"text": {"simpleText": "Олег"}}},
                {"lineItemRenderer": {"text": {"simpleText": line}}},
            ]}}]}},
            "onSelectCommand": {"browseEndpoint": {"browseId": browse}},
        }});
        let page = json!({"contents": {"tvBrowseRenderer": {"content": {"items": [
            tile("TILE_CONTENT_TYPE_PLAYLIST", "VLPLabc_DEF-123", "Для машины", "24 видео"),
            tile("TILE_CONTENT_TYPE_VIDEO", "VLPLnot", "Видео", "3:10"),
            tile("TILE_CONTENT_TYPE_PLAYLIST", "VLWL", "Смотреть позже", "8 видео"),
            tile("TILE_CONTENT_TYPE_PLAYLIST", "VLPL bad id", "Плохой", "1 видео"),
            tile("TILE_CONTENT_TYPE_PLAYLIST", "VLPLabc_DEF-123", "Для машины", "24 видео"),
        ]}}}});
        let mut out = Vec::new();
        playlist_tiles(&page, &mut out, 50);
        assert_eq!(
            out,
            [
                Playlist { id: "PLabc_DEF-123".into(), title: "Для машины".into(), count: "24 видео".into(), art: "https://i.ytimg.com/p.jpg".into() },
                Playlist { id: "WL".into(), title: "Смотреть позже".into(), count: "8 видео".into(), art: "https://i.ytimg.com/p.jpg".into() },
            ]
        );
        assert!(valid_playlist("PLabc_DEF-123") && valid_playlist("LL") && valid_playlist("OLAK5uy_x"));
        for bad in ["", "P", "PL x", "PL/../x", &"P".repeat(65)] {
            assert!(!valid_playlist(bad), "{bad}");
        }
    }

    #[test]
    fn the_player_describes_a_video_to_play_by_id() {
        let data = json!({"videoDetails": {
            "videoId": "dQw4w9WgXcQ", "title": " Песня ", "author": "Кино", "lengthSeconds": "212",
            "thumbnail": {"thumbnails": [{"url": "https://i.ytimg.com/s.jpg"}, {"url": "https://i.ytimg.com/l.jpg"}]},
        }});
        let track = video_details(&data).unwrap();
        assert_eq!((track.title.as_str(), track.artist.as_str(), track.duration_ms), ("Песня", "Кино", 212_000));
        assert_eq!(track.youtube.as_deref(), Some("dQw4w9WgXcQ"));
        assert_eq!(track.art, "https://i.ytimg.com/l.jpg");
        assert_eq!(track.url, "https://www.youtube.com/watch?v=dQw4w9WgXcQ");
        let live = json!({"videoDetails": {"videoId": "dQw4w9WgXcQ", "lengthSeconds": "0", "isLive": true}});
        assert!(video_details(&live).is_none());
        assert!(video_details(&json!({"videoDetails": {"videoId": "bad", "lengthSeconds": "5"}})).is_none());
        assert!(video_details(&json!({})).is_none());
    }

    /// The panel plays videos it listed: they are remembered, with no request to YouTube.
    #[test]
    fn listed_videos_play_by_id_in_the_order_asked() {
        let dir = std::env::temp_dir().join(format!("yt-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let youtube = YouTube::new(dir.clone()).unwrap();
        let video = |id: &str, title: &str| {
            Track::from_youtube(id.into(), title.into(), "A".into(), 1000, String::new())
        };
        youtube.remember(&[video("aaaaaaaaaaa", "один"), video("bbbbbbbbbbb", "два")]);
        let played = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(youtube.tracks(&["bbbbbbbbbbb".into(), "bad id".into(), "aaaaaaaaaaa".into()]))
            .unwrap();
        let titles: Vec<&str> = played.iter().map(|t| t.title.as_str()).collect();
        assert_eq!(titles, ["два", "один"]);
        // The memory starts over rather than growing without end.
        let many: Vec<Track> = (0..REMEMBERED)
            .map(|n| video(&format!("{n:0>11}"), "x"))
            .collect();
        youtube.remember(&many);
        assert_eq!(youtube.listed.lock().unwrap().len(), REMEMBERED);
        assert!(!youtube.listed.lock().unwrap().contains_key("aaaaaaaaaaa"));
        let _ = std::fs::remove_dir_all(dir);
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
