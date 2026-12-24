//! The local command socket the `soundiya` CLI talks to.
use crate::{
    bypass::Handle,
    config,
    mixer::{DeviceMixer, from_percent, percent},
    player::{StreamEnd, VoiceHandle},
    soundcloud::{Client, Track, clean_token},
    voice::{self, Event, Intent},
};
use std::{
    fs, io,
    os::unix::fs::PermissionsExt,
    path::PathBuf,
    sync::{Arc, Mutex, atomic::Ordering},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{UnixListener, UnixStream},
    sync::mpsc,
    time::Instant,
};

pub struct Context {
    pub client: Arc<Client>,
    pub status: Mutex<String>,
    /// The `STATE` answer: the same as `status`, plus the queue, as one line of JSON.
    pub state: Mutex<String>,
    pub mixer: Arc<DeviceMixer>,
    /// The running bypass proxy, whose strategy can be switched on the fly.
    pub bypass: Handle,
    pub state_dir: PathBuf,
    /// Voice messages go straight to the audio thread (`VOICE <path>`).
    pub voice: VoiceHandle,
    /// "передай …" phrases waiting for the Telegram bot (`MESSAGES`).
    pub mailbox: Arc<crate::mailbox::Mailbox>,
    /// "узнай …" questions waiting for the Telegram bot (`QUESTIONS`).
    pub asks: Arc<crate::asks::Asks>,
    /// Where Alice reads `SAY` text aloud; None when speech is off.
    pub speaker: Option<std::net::SocketAddr>,
    /// Where Alice is made to listen (a conversation goes on, `TALK`); None without voice.
    pub alice: Option<std::net::SocketAddr>,
    pub guard: Arc<crate::audio_guard::AudioGuard>,
}

/// One track of a listing (`FIND`, `LIKES`, `SIMILAR`, `CHART`): what the bot's panel shows.
#[derive(serde::Serialize)]
struct Listed<'a> {
    id: u64,
    artist: &'a str,
    title: &'a str,
    duration: u64,
    art: &'a str,
    url: &'a str,
}

/// Tracks as one line of JSON; nothing is played.
fn listing(tracks: &[Track]) -> String {
    let listed: Vec<Listed> = tracks
        .iter()
        .map(|t| Listed {
            id: t.id,
            artist: &t.artist,
            title: &t.title,
            duration: t.duration_ms / 1000,
            art: &t.art,
            url: &t.url,
        })
        .collect();
    serde_json::to_string(&listed).unwrap_or_else(|_| "[]".to_owned())
}

/// The most `PLAYIDS` takes at once.
const MAX_IDS: usize = 100;

/// `PLAYIDS 11,22,33`: SoundCloud track ids, in the order to play them.
fn track_ids(argument: &str) -> Result<Vec<u64>, String> {
    let ids: Vec<u64> = argument
        .split(',')
        .map(|id| id.trim().parse::<u64>())
        .collect::<Result<_, _>>()
        .map_err(|_| "playids takes track ids: 11,22,33".to_owned())?;
    if ids.is_empty() || ids.len() > MAX_IDS {
        return Err(format!("playids takes 1 to {MAX_IDS} track ids"));
    }
    Ok(ids)
}

/// `YTPLAYIDS id1,id2`: YouTube video ids, in the order to play them.
fn video_ids(argument: &str) -> Result<Vec<String>, String> {
    let ids: Vec<String> = argument.split(',').map(|id| id.trim().to_owned()).collect();
    if ids.is_empty() || ids.len() > MAX_IDS || !ids.iter().all(|id| crate::youtube::valid_id(id)) {
        return Err(format!("ytplayids takes 1 to {MAX_IDS} video ids: id1,id2"));
    }
    Ok(ids)
}

/// `YMPLAYIDS id1,id2`: Yandex Music track ids, in the order to play them.
fn yandex_ids(argument: &str) -> Result<Vec<String>, String> {
    let ids: Vec<String> = argument.split(',').map(|id| id.trim().to_owned()).collect();
    if ids.len() > MAX_IDS || !ids.iter().all(|id| crate::yandex::valid_id(id)) {
        return Err(format!("ymplayids takes 1 to {MAX_IDS} track ids: id1,id2"));
    }
    Ok(ids)
}

fn signed_in(context: &Context) -> Result<(), String> {
    if context.client.logged_in() {
        Ok(())
    } else {
        Err("not signed in: run 'soundiya login'".into())
    }
}

/// `SAY <text>`: Alice reads a short answer aloud, once her own answer is surely cancelled.
fn say(context: &Context, text: &str) -> Result<String, String> {
    let address = context.speaker.ok_or("speech is off")?;
    if text.chars().count() > 300 {
        return Err("say takes up to 300 characters".into());
    }
    let (text, guard) = (text.to_owned(), context.guard.clone());
    // Keeps the music guard from pausing the station's player (and her voice) meanwhile.
    guard.hold(std::time::Duration::from_secs(20));
    tokio::spawn(async move {
        voice::after_cancels().await;
        match voice::say(address, &text).await {
            Ok(()) => eprintln!("say: '{text}'"),
            Err(e) => eprintln!("say: {e}"),
        }
        guard.release();
    });
    Ok("say".into())
}

pub async fn serve(sender: mpsc::Sender<Event>, context: Arc<Context>) -> io::Result<()> {
    let _ = fs::remove_file(voice::CONTROL);
    let listener = UnixListener::bind(voice::CONTROL)?;
    fs::set_permissions(voice::CONTROL, fs::Permissions::from_mode(0o600))?;
    loop {
        let (socket, _) = listener.accept().await?;
        let (sender, context) = (sender.clone(), context.clone());
        tokio::spawn(async move {
            let _ = session(socket, sender, context).await;
        });
    }
}

async fn session(
    socket: UnixStream,
    sender: mpsc::Sender<Event>,
    context: Arc<Context>,
) -> io::Result<()> {
    let (reader, mut writer) = socket.into_split();
    let mut reader = BufReader::new(reader);
    let mut line = String::new();
    // A pasted browser header or cURL command is long, but never more than this.
    (&mut reader).take(32 * 1024).read_line(&mut line).await?;
    let line = line.trim();
    let (command, argument) = line.split_once(' ').unwrap_or((line, ""));
    let result = if command.eq_ignore_ascii_case("VOICESTREAM") {
        voice_stream(argument.trim(), &mut reader, &context).await
    } else {
        handle(line, &sender, &context).await
    };
    let reply = match result {
        Ok(text) => format!("OK {text}\n"),
        Err(text) => format!("ERROR {text}\n"),
    };
    writer.write_all(reply.as_bytes()).await
}

/// The longest speech one `VOICESTREAM` may bring.
const STREAM_MAX: std::time::Duration = std::time::Duration::from_secs(180);
/// A stream whose sender goes quiet for this long is over.
const STREAM_READ_IDLE: std::time::Duration = std::time::Duration::from_secs(10);
/// Once all of a stream was taken, the audio thread plays what it still holds (64 chunks of a
/// tenth of a second, and the card's buffer) and says so well within this.
const STREAM_PLAYED_WITHIN: std::time::Duration = std::time::Duration::from_secs(30);

/// `VOICESTREAM <rate> [listen]`, followed on the same connection by raw speech (s16le mono at
/// `rate`) until the sender closes its side: plays while it arrives, with the music paused
/// meanwhile, and answers once it has played (or was cut short). `listen`: an answer of a
/// conversation (see `asks`); Alice listens again once it has played to its end.
async fn voice_stream(
    argument: &str,
    reader: &mut (impl tokio::io::AsyncRead + Unpin),
    context: &Context,
) -> Result<String, String> {
    let (rate, flags) = argument.split_once(' ').unwrap_or((argument, ""));
    let rate: u32 = rate
        .parse()
        .map_err(|_| "voicestream takes a sample rate: VOICESTREAM 24000 [listen]".to_owned())?;
    let listen = flags.split_whitespace().any(|f| f.eq_ignore_ascii_case("listen"));
    let (chunks, ended) = context.voice.stream(rate)?;
    context.asks.speaking();
    let pumped = pump(reader, &chunks, rate).await;
    // The speech ends after what was sent; the audio thread tells how it went once it is done.
    drop(chunks);
    let end = tokio::time::timeout(STREAM_PLAYED_WITHIN, ended)
        .await
        .ok()
        .and_then(Result::ok)
        .unwrap_or_else(|| StreamEnd::Failed("the player did not finish the speech".into()));
    let spoken = match &end {
        StreamEnd::Played { .. } => crate::asks::Spoken::Played { listen },
        StreamEnd::Cut(_) => crate::asks::Spoken::Cut,
        StreamEnd::Failed(_) => crate::asks::Spoken::Failed,
    };
    if context.asks.spoken(spoken)
        && let (Some(alice), StreamEnd::Played { left_ms, .. }) = (context.alice, &end)
    {
        listen_again(alice, *left_ms);
    }
    match (pumped, end) {
        // Read trouble or a stream too long: the reason is the stream's, not the player's.
        (Err(e), _) if e != STREAM_CUT => Err(e),
        (_, StreamEnd::Played { samples, .. }) => Ok(format!(
            "voicestream {:.1} s",
            samples as f64 / f64::from(rate)
        )),
        (_, StreamEnd::Cut(why)) => Err(format!("{STREAM_CUT}: {why}")),
        (_, StreamEnd::Failed(e)) => Err(format!("voicestream: failed: {e}")),
    }
}

/// The conversation goes on: once the answer's last words have left the card and the repeated
/// cancels of Alice's own answer are over, she listens again without being called.
fn listen_again(alice: std::net::SocketAddr, left_ms: u64) {
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(left_ms.min(1000))).await;
        voice::after_cancels().await;
        match voice::start_conversation(alice).await {
            Ok(()) => eprintln!("voice: the conversation goes on; Alice listens again"),
            Err(e) => eprintln!("voice: could not have Alice listen again: {e}"),
        }
    });
}

/// `TALK`: has Alice listen now, and when the bot holds conversations, makes what is said
/// next the start of one — for a wake word of its own ("Витя") or a button.
fn talk(context: &Context) -> Result<String, String> {
    let alice = context.alice.ok_or("voice is off")?;
    let called = context.asks.call();
    tokio::spawn(async move {
        if let Err(e) = voice::start_conversation(alice).await {
            eprintln!("voice: could not have Alice listen: {e}");
        }
    });
    Ok(if called {
        "talk: listening for the bot's agent".into()
    } else {
        "talk: listening (no bot holds conversations: Alice answers)".into()
    })
}

/// What `pump` returns when the audio thread no longer takes the stream.
const STREAM_CUT: &str = "voicestream: cut short";

/// Moves a stream's bytes to the audio thread as chunks of samples; how many samples it took.
async fn pump(
    reader: &mut (impl tokio::io::AsyncRead + Unpin),
    chunks: &std::sync::mpsc::SyncSender<Vec<i16>>,
    rate: u32,
) -> Result<u64, String> {
    // A tenth of a second per chunk keeps a stop quick and the overhead small.
    let mut buffer = vec![0u8; (rate as usize / 10).max(1) * 2];
    let mut odd: Option<u8> = None;
    let (mut samples, limit) = (0u64, u64::from(rate) * STREAM_MAX.as_secs());
    loop {
        let n = match tokio::time::timeout(STREAM_READ_IDLE, reader.read(&mut buffer)).await {
            Ok(Ok(0)) | Err(_) => return Ok(samples),
            Ok(Ok(n)) => n,
            Ok(Err(e)) => return Err(format!("voicestream: {e}")),
        };
        let mut bytes = &buffer[..n];
        let mut chunk = Vec::with_capacity(n / 2 + 1);
        if let Some(low) = odd.take() {
            chunk.push(i16::from_le_bytes([low, bytes[0]]));
            bytes = &bytes[1..];
        }
        let pairs = bytes.chunks_exact(2);
        odd = pairs.remainder().first().copied();
        chunk.extend(pairs.map(|b| i16::from_le_bytes([b[0], b[1]])));
        if chunk.is_empty() {
            continue;
        }
        samples += chunk.len() as u64;
        if samples > limit {
            return Err(format!("voicestream: longer than {} s", STREAM_MAX.as_secs()));
        }
        let mut chunk = Some(chunk);
        // The audio thread takes chunks at the pace it plays them; wait here while it is full.
        while let Some(c) = chunk.take() {
            match chunks.try_send(c) {
                Ok(()) => {}
                Err(std::sync::mpsc::TrySendError::Full(c)) => {
                    chunk = Some(c);
                    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                }
                Err(std::sync::mpsc::TrySendError::Disconnected(_)) => {
                    return Err(STREAM_CUT.into());
                }
            }
        }
    }
}

fn send(sender: &mpsc::Sender<Event>, intent: Intent) -> Result<String, String> {
    sender
        .try_send(Event {
            intent,
            received: Instant::now(),
            from_voice: false,
        })
        .map(|_| "sent".to_owned())
        .map_err(|_| "the receiver is busy".to_owned())
}

async fn handle(
    line: &str,
    sender: &mpsc::Sender<Event>,
    context: &Context,
) -> Result<String, String> {
    let (command, argument) = line.split_once(' ').unwrap_or((line, ""));
    let argument = argument.trim();
    match command.to_ascii_uppercase().as_str() {
        "STATUS" => Ok(context.status.lock().unwrap().clone()),
        "STATE" => Ok(context.state.lock().unwrap().clone()),
        "STRATEGY" if argument.is_empty() => Ok(context.bypass.strategy()),
        "STRATEGY" => {
            // Switch first (it validates the name), then remember the choice for the next start.
            context.bypass.set_strategy(argument)?;
            config::save_strategy(&context.state_dir, argument)
                .map_err(|e| format!("switched, but could not save it to config.json ({e})"))?;
            Ok(format!("strategy {argument}"))
        }
        "PLAY" if !argument.is_empty() => send(sender, Intent::Play(argument.to_owned())),
        "PLAY" => Err("missing search query".into()),
        // YouTube: a search, the liked videos, and the sign-in of a TV (see `youtube`).
        "YTPLAY" if !argument.is_empty() => send(sender, Intent::YouTube(argument.to_owned())),
        "YTPLAY" => Err("missing search query".into()),
        "YTLIKES" => send(sender, Intent::YouTubeLikes),
        // The same as listings for the bot's panel, and its videos to play by id.
        "YTFIND" if !argument.is_empty() => {
            Ok(listing(&context.client.youtube.search(argument, 30).await?))
        }
        "YTFIND" => Err("missing search query".into()),
        "YTLIKED" => Ok(listing(
            &context.client.youtube.liked(crate::youtube::MAX_LIKED).await?,
        )),
        "YTPLAYIDS" => send(sender, Intent::YouTubeVideos(video_ids(argument)?)),
        "YTSUBS" => Ok(listing(&context.client.youtube.subscriptions(crate::youtube::MAX_FEED).await?)),
        "YTRECS" => Ok(listing(&context.client.youtube.recommended(crate::youtube::MAX_FEED).await?)),
        "YTHISTORY" => Ok(listing(&context.client.youtube.history(crate::youtube::MAX_FEED).await?)),
        "YTMIX" => Ok(listing(&context.client.youtube.mix(argument, crate::youtube::MAX_FEED).await?)),
        "YTPLAYLISTS" => {
            let playlists = context.client.youtube.playlists(50).await?;
            Ok(serde_json::to_string(&playlists).unwrap_or_else(|_| "[]".to_owned()))
        }
        // `YTCHANNEL <video id>`: the videos of the channel this one is from.
        "YTCHANNEL" => Ok(listing(
            &context.client.youtube.channel(argument, crate::youtube::MAX_FEED).await?,
        )),
        "YTPLAYLIST" => Ok(listing(
            &context.client.youtube.playlist(argument, crate::youtube::MAX_LIKED).await?,
        )),
        "YTOPENPL" if crate::youtube::valid_playlist(argument) => {
            send(sender, Intent::YouTubePlaylist(argument.to_owned()))
        }
        "YTOPENPL" => Err("ytopenpl takes a playlist id".into()),
        "YTCHECK" if argument.trim().is_empty() => Ok(context.client.youtube.check().await),
        "YTCHECK" if argument.trim() == "lists" => Ok(context.client.youtube.check_lists().await),
        "YTCHECK" => match crate::youtube::video_of(argument) {
            Some(video) => Ok(context.client.youtube.check_video(&video).await),
            None => Err("ytcheck takes a YouTube link or video id".into()),
        },
        "YTLOGIN" => context
            .client
            .youtube
            .begin_login()
            .await
            .map(|status| status.to_string()),
        "YTAUTH" => Ok(context.client.youtube.status().to_string()),
        "YTWATCH" => {
            let youtube = &context.client.youtube;
            match argument.trim() {
                "on" => youtube.set_watch(true)?,
                "off" => youtube.set_watch(false)?,
                "" => {}
                _ => return Err("ytwatch takes on or off".into()),
            }
            Ok(format!("ytwatch {}", if youtube.watch_on() { "on" } else { "off" }))
        }
        "YTLOGOUT" => {
            context.client.youtube.logout().await;
            Ok("ytlogout".into())
        }
        // Yandex Music: the same with the listener's Plus account (see `yandex`).
        "YMPLAY" if !argument.is_empty() => send(sender, Intent::Yandex(argument.to_owned())),
        "YMPLAY" => Err("missing search query".into()),
        "YMLIKES" => send(sender, Intent::YandexLikes),
        "YMFIND" if !argument.is_empty() => {
            Ok(listing(&context.client.yandex.search(argument, 30).await?))
        }
        "YMFIND" => Err("missing search query".into()),
        "YMLIKED" => Ok(listing(
            &context.client.yandex.liked(crate::yandex::MAX_LIKED).await?,
        )),
        command @ ("YMALBUMS" | "YMARTISTS" | "YMPLAYLISTS") => {
            use crate::yandex::Kind;
            let kind = match command {
                "YMALBUMS" => Kind::Album,
                "YMARTISTS" => Kind::Artist,
                _ => Kind::Playlist,
            };
            let shelf = context.client.yandex.shelf(kind).await?;
            Ok(serde_json::to_string(&shelf).unwrap_or_else(|_| "[]".to_owned()))
        }
        command @ ("YMLIST" | "YMOPEN") => {
            let (kind, id) = crate::yandex::list_of(argument)
                .ok_or("ymlist and ymopen take album <id>, artist <id> or playlist <id>")?;
            if command == "YMOPEN" {
                send(sender, Intent::YandexList(kind, id))
            } else {
                Ok(listing(&context.client.yandex.list(kind, &id).await?))
            }
        }
        "YMPLAYIDS" => send(sender, Intent::YandexTracks(yandex_ids(argument)?)),
        "YMWAVE" => send(sender, Intent::YandexWave),
        // The wave's settings, or new ones: `YMTUNE favorite calm any`.
        "YMTUNE" => {
            let yandex = &context.client.yandex;
            if !argument.trim().is_empty() {
                let settings = crate::wave::Settings::read(argument).ok_or(
                    "ymtune takes default|favorite|discover|popular all|active|fun|calm|sad any|russian|not-russian",
                )?;
                if settings != yandex.wave_settings() {
                    yandex.tune_wave(settings)?;
                    send(sender, Intent::YandexTuned)?;
                }
            }
            serde_json::to_string(&yandex.wave_settings()).map_err(|e| e.to_string())
        }
        "YMLOGIN" => context
            .client
            .yandex
            .begin_login()
            .await
            .map(|status| status.to_string()),
        "YMAUTH" => Ok(context.client.yandex.status().to_string()),
        "YMLOGOUT" => {
            context.client.yandex.logout().await;
            Ok("ymlogout".into())
        }
        "YMCHECK" => Ok(context.client.yandex.check().await),
        "FAV" => send(sender, Intent::Favorites),
        "PLAYLIST" if !argument.is_empty() => send(sender, Intent::Playlist(argument.to_owned())),
        "PLAYLIST" => Err("missing playlist name".into()),
        "TOP" | "TRENDING" => {
            let genre = voice::genre_of(&argument.to_lowercase()).unwrap_or("all-music");
            send(sender, Intent::Chart { trending: command.eq_ignore_ascii_case("TRENDING"), genre })
        }
        "RELATED" => send(sender, Intent::Related),
        // Listings for the bot's panel: they only answer, nothing starts playing.
        "FIND" if !argument.is_empty() => {
            let tracks = if crate::is_link(argument) {
                context.client.link(argument, 100).await?.1
            } else {
                context.client.search(argument, 30).await?
            };
            Ok(listing(&tracks))
        }
        "FIND" => Err("missing search query".into()),
        "LIKES" => {
            signed_in(context)?;
            Ok(listing(&context.client.liked_tracks(100).await?))
        }
        // `LIKE sc <track id>`, `LIKE yt <video id>` or `LIKE ym <track id>`, and `UNLIKE`: the
        // signed-in user's likes.
        command @ ("LIKE" | "UNLIKE") => {
            let on = command == "LIKE";
            match like_target(argument)? {
                Liked::SoundCloud(id) => {
                    signed_in(context)?;
                    context.client.like(id, on).await?;
                }
                Liked::YouTube(video) => context.client.youtube.rate(&video, on).await?,
                Liked::Yandex(id) => context.client.yandex.like(&id, on).await?,
            }
            Ok(if on { "liked" } else { "unliked" }.into())
        }
        // `DISLIKE ym <track id>`: Yandex Music recommends it no more.
        "DISLIKE" => match like_target(argument) {
            Ok(Liked::Yandex(id)) => {
                context.client.yandex.dislike(&id).await?;
                send(sender, Intent::YandexDisliked(id))?;
                Ok("disliked".into())
            }
            _ => Err("dislike takes ym <track id>".into()),
        },
        "SIMILAR" => {
            let id: u64 = argument
                .parse()
                .map_err(|_| "similar takes a track id".to_owned())?;
            Ok(listing(&context.client.related(id, 30).await?))
        }
        "CHART" => {
            let (kind, genre) = argument.split_once(' ').unwrap_or((argument, ""));
            let trending = match kind.to_ascii_lowercase().as_str() {
                "" | "trending" => true,
                "top" => false,
                _ => return Err("chart takes top or trending, then a genre".into()),
            };
            let genre = voice::genre_of(&genre.to_lowercase()).unwrap_or("all-music");
            Ok(listing(&context.client.chart(trending, genre, 30).await?))
        }
        "PLAYLISTS" => {
            signed_in(context)?;
            let playlists = context.client.my_playlists(50).await?;
            Ok(serde_json::to_string(&playlists).unwrap_or_else(|_| "[]".to_owned()))
        }
        "PLAYIDS" => send(sender, Intent::Tracks(track_ids(argument)?)),
        "OPENPL" => {
            let id: u64 = argument
                .parse()
                .map_err(|_| "openpl takes a playlist id".to_owned())?;
            send(sender, Intent::PlaylistId(id))
        }
        "NOW" => send(sender, Intent::NowPlaying),
        "PAUSE" => send(sender, Intent::Pause),
        "RESUME" => send(sender, Intent::Resume),
        "NEXT" => send(sender, Intent::Next),
        "PREV" => send(sender, Intent::Previous),
        "SEEK" => {
            let seconds: i32 = argument.parse().map_err(|_| "seek takes seconds: 20 or -10".to_owned())?;
            if seconds == 0 || seconds.unsigned_abs() > 3600 {
                return Err("seek takes seconds: 20 or -10 (up to an hour)".into());
            }
            send(sender, Intent::Seek(seconds))
        }
        "RESTART" => send(sender, Intent::Restart),
        "VOICE" if !argument.is_empty() => context.voice.play_file(argument),
        "VOICE" => Err("voice takes a file path".into()),
        "MESSAGES" => Ok(context.mailbox.collect()),
        // `QUESTIONS <ms> [chat=<name>] [ask=0] <topics>`: a long poll for "узнай …" questions
        // and conversation phrases; see `asks`.
        "QUESTIONS" => {
            let (wait, wanted) = argument.split_once(' ').unwrap_or((argument, ""));
            let wait: u64 = wait.parse().map_err(|_| {
                "questions takes a wait in ms, then [chat=<name>] [ask=0] and *, - or topics"
                    .to_owned()
            })?;
            let wanted = crate::asks::parse_wanted(wanted);
            Ok(context
                .asks
                .collect(std::time::Duration::from_millis(wait), wanted)
                .await)
        }
        "ASKOFF" => {
            context.asks.release();
            Ok("askoff".into())
        }
        "TALK" => talk(context),
        "SAY" if !argument.is_empty() => say(context, argument),
        "SAY" => Err("say takes the text".into()),
        "JUMP" => match argument.parse::<usize>() {
            Ok(n) if n >= 1 => send(sender, Intent::Jump(n - 1)),
            _ => Err("jump takes a queue position: 1, 2, ...".into()),
        },
        "SLEEP" => match argument.to_ascii_lowercase().as_str() {
            "off" | "cancel" => send(sender, Intent::CancelSleep),
            minutes => match minutes.parse::<u32>() {
                Ok(m) if (1..=720).contains(&m) => send(sender, Intent::SleepIn(m * 60)),
                _ => Err("sleep takes minutes (1-720) or off".into()),
            },
        },
        "REPEAT" => match argument.to_ascii_lowercase().as_str() {
            "" | "on" => send(sender, Intent::Loop(true)),
            "off" => send(sender, Intent::Loop(false)),
            _ => Err("repeat takes on or off".into()),
        },
        "VOLUME" => {
            let current = percent(context.mixer.desired.load(Ordering::Acquire));
            let percent = volume_target(argument, current)
                .ok_or("volume is 0-100, or a step such as +10 or -10")?;
            context.mixer.set(from_percent(percent));
            Ok(format!("volume {percent}%"))
        }
        "LOGIN" => {
            let token = clean_token(argument)
                .ok_or("no SoundCloud token found in the pasted text")?;
            context.client.set_token(Some(token))?;
            match context.client.username().await {
                Ok(name) => Ok(format!("signed in as {name}")),
                Err(e) => {
                    let _ = context.client.set_token(None);
                    Err(format!("SoundCloud did not accept the token ({e})"))
                }
            }
        }
        "LOGOUT" => {
            context.client.set_token(None)?;
            Ok("signed out".into())
        }
        _ => Err("unknown command".into()),
    }
}

/// `VOLUME 40` sets 40 %; `VOLUME +10` and `VOLUME -10` step from `current`, within 0-100.
fn volume_target(argument: &str, current: u16) -> Option<u16> {
    let step = |n: &str| n.parse::<u16>().ok().filter(|&n| n <= 100);
    if let Some(n) = argument.strip_prefix('+') {
        Some((current + step(n)?).min(100))
    } else if let Some(n) = argument.strip_prefix('-') {
        Some(current.saturating_sub(step(n)?))
    } else {
        step(argument)
    }
}

/// What `LIKE` and `UNLIKE` take.
#[derive(Debug, PartialEq)]
enum Liked {
    SoundCloud(u64),
    YouTube(String),
    Yandex(String),
}

fn like_target(argument: &str) -> Result<Liked, String> {
    let wrong = || "like takes sc <track id>, yt <video id> or ym <track id>".to_owned();
    match argument.split_once(' ').ok_or_else(wrong)? {
        ("sc", id) => id.parse().map(Liked::SoundCloud).map_err(|_| wrong()),
        ("yt", id) if crate::youtube::valid_id(id) => Ok(Liked::YouTube(id.to_owned())),
        ("ym", id) if crate::yandex::valid_id(id) => Ok(Liked::Yandex(id.to_owned())),
        _ => Err(wrong()),
    }
}

#[cfg(test)]
mod tests {
    use super::{Liked, like_target, pump, track_ids, video_ids, volume_target, yandex_ids};

    #[test]
    fn like_takes_a_source_and_its_id() {
        assert_eq!(like_target("sc 123456"), Ok(Liked::SoundCloud(123456)));
        assert_eq!(
            like_target("yt dQw4w9WgXcQ"),
            Ok(Liked::YouTube("dQw4w9WgXcQ".into()))
        );
        assert_eq!(like_target("ym 123456"), Ok(Liked::Yandex("123456".into())));
        for bad in ["", "sc", "sc x", "yt", "yt ../x", "yt a b", "vk 1", "sc -1", "ym", "ym ../1", "ym 1 2"] {
            assert!(like_target(bad).is_err(), "{bad}");
        }
    }
    use tokio::io::AsyncWriteExt;

    #[tokio::test]
    async fn a_voice_stream_becomes_samples_whatever_the_reads_split() {
        let (sender, chunks) = std::sync::mpsc::sync_channel(64);
        let (mut client, mut server) = tokio::io::duplex(64);
        let writer = tokio::spawn(async move {
            // Sample 0x0201, then -1 split across two writes, then i16::MIN.
            client.write_all(&[0x01, 0x02, 0xff]).await.unwrap();
            client.write_all(&[0xff]).await.unwrap();
            client.write_all(&[0x00, 0x80, 0x07]).await.unwrap();
            client.shutdown().await.unwrap();
        });
        let taken = pump(&mut server, &sender, 8_000).await.unwrap();
        writer.await.unwrap();
        let samples: Vec<i16> = chunks.try_iter().flatten().collect();
        // The odd byte at the end is no sample.
        assert_eq!(samples, [0x0201, -1, i16::MIN]);
        assert_eq!(taken, 3);
    }

    #[tokio::test]
    async fn a_voice_stream_stops_when_cut_short_or_too_long() {
        let (sender, chunks) = std::sync::mpsc::sync_channel(64);
        drop(chunks);
        let mut reader: &[u8] = &[1, 2, 3, 4];
        assert_eq!(
            pump(&mut reader, &sender, 8_000).await,
            Err(super::STREAM_CUT.into())
        );
        let (sender, chunks) = std::sync::mpsc::sync_channel(1 << 16);
        let long = vec![0u8; 8_000 * 2 * (super::STREAM_MAX.as_secs() as usize + 1)];
        let mut reader: &[u8] = &long;
        assert!(pump(&mut reader, &sender, 8_000).await.unwrap_err().contains("longer than"));
        drop(chunks);
    }
    #[test]
    fn playids_takes_a_bounded_list_of_numbers() {
        assert_eq!(track_ids("11, 22,33"), Ok(vec![11, 22, 33]));
        assert_eq!(track_ids("7"), Ok(vec![7]));
        for bad in ["", "1,,2", "1,x", "-1", "1 2"] {
            assert!(track_ids(bad).is_err(), "{bad}");
        }
        let many: Vec<String> = (1..=101).map(|n| n.to_string()).collect();
        assert!(track_ids(&many.join(",")).is_err());
    }
    #[test]
    fn ytplayids_takes_a_bounded_list_of_video_ids() {
        assert_eq!(
            video_ids("dQw4w9WgXcQ, a_b-c123456"),
            Ok(vec!["dQw4w9WgXcQ".to_owned(), "a_b-c123456".to_owned()])
        );
        for bad in ["", "short", "dQw4w9WgXcQ,", "dQw4w9WgXc!", "dQw4w9WgXcQ dQw4w9WgXcQ", "../../etc/pas"] {
            assert!(video_ids(bad).is_err(), "{bad}");
        }
        let many: Vec<String> = (0..101).map(|_| "dQw4w9WgXcQ".to_owned()).collect();
        assert!(video_ids(&many.join(",")).is_err());
    }
    #[test]
    fn ymplayids_takes_a_bounded_list_of_track_ids() {
        assert_eq!(yandex_ids("101, 202"), Ok(vec!["101".to_owned(), "202".to_owned()]));
        for bad in ["", "1,,2", "1,../2", "1 2", "1&x=2"] {
            assert!(yandex_ids(bad).is_err(), "{bad}");
        }
        assert!(yandex_ids(&vec!["7"; 101].join(",")).is_err());
    }
    #[test]
    fn volume_takes_a_level_or_a_step() {
        assert_eq!(volume_target("40", 70), Some(40));
        assert_eq!(volume_target("+10", 70), Some(80));
        assert_eq!(volume_target("+10", 95), Some(100));
        assert_eq!(volume_target("-10", 5), Some(0));
        assert_eq!(volume_target("-10", 70), Some(60));
        for bad in ["", "101", "+", "-x", "+200", "ten"] {
            assert_eq!(volume_target(bad, 50), None, "{bad}");
        }
    }
}
