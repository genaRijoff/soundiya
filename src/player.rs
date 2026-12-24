//! Streams a track from SoundCloud, decodes it (AAC in fragmented MP4, or MP3) and plays it
//! through ALSA.
//!
//! Network fetching runs on the tokio runtime and feeds a bounded channel; a dedicated
//! thread decodes from that channel and writes to the sound card, so a slow network only
//! ever starves the buffer and never blocks the rest of the receiver.
use crate::{
    ducking::{CHANNELS, Ducking, Gain},
    fmp4,
    soundcloud::{Codec, Stream},
};
use alsa::{
    Direction, ValueOr,
    pcm::{Access, Format, HwParams, PCM},
};
use bytes::Bytes;
use std::{
    fs,
    io::{self, Read, Seek, SeekFrom},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
        mpsc as std_mpsc,
    },
    time::{Duration, Instant},
};
use symphonia::core::{
    audio::{Channels, SampleBuffer},
    codecs::{CODEC_TYPE_AAC, CODEC_TYPE_NULL, CodecParameters, Decoder, DecoderOptions},
    errors::Error as DecodeError,
    formats::{FormatOptions, FormatReader, Packet},
    io::{MediaSource, MediaSourceStream},
    meta::MetadataOptions,
    probe::Hint,
};
use tokio::sync::mpsc;

pub const IDLE: u8 = 0;
pub const PLAYING: u8 = 1;
pub const PAUSED: u8 = 2;
const STALL: Duration = Duration::from_secs(20);
/// After a track ends the sound device stays open, fed with silence, this long: the next
/// track then follows without closing and reopening it, which clicks on some stations.
const KEEP_OPEN: Duration = Duration::from_secs(3);
/// Each track (and playback after a pause) fades in over this many milliseconds, so a start
/// in the middle of a waveform does not click.
const FADE_IN_MS: u32 = 20;
/// Voice messages (`VOICE`): raw signed 16-bit little-endian mono at 16 kHz, at most a minute,
/// only from this folder; each file is deleted as soon as it is read.
pub const VOICE_DIR: &str = "/tmp/soundiya-tg-voice";
pub const VOICE_RATE: u32 = 16_000;
pub const VOICE_MAX_BYTES: u64 = 60 * VOICE_RATE as u64 * 2;
/// Rates a `VOICESTREAM` may come in.
pub const STREAM_RATES: std::ops::RangeInclusive<u32> = 8_000..=48_000;
/// Chunks of a `VOICESTREAM` that may wait for the audio thread; the control socket waits
/// while it is full, so a sender faster than real time is held back there.
const STREAM_CHUNKS: usize = 64;
/// Speech gathered before a stream starts playing, so the first words do not stutter.
const STREAM_PREBUFFER_MS: u64 = 120;
/// A stream that sends nothing for this long is over.
const STREAM_IDLE: Duration = Duration::from_secs(10);
/// While a stream waits for more speech, the card is kept fed with silence once less than this
/// is left in its buffer, so a slow sender means a short pause rather than a crackle.
const STREAM_LOW_MS: u64 = 40;
/// Rates tried for speech when the card is closed and refuses the speech's own (Alice's
/// `default` on the Mini 1 takes 16 kHz but not 24 kHz); the speech is resampled to it.
const SPEECH_FALLBACK_RATES: [u32; 3] = [48_000, 44_100, 16_000];

/// How a `VOICESTREAM` ended, sent by the audio thread once it is done with the speech; the
/// control socket answers with it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamEnd {
    /// To its end: samples played, and how much of it the card still holds (ms).
    Played { samples: u64, left_ms: u64 },
    /// Cut short, and why (a stop, a pause, Alice listening).
    Cut(&'static str),
    /// The card failed.
    Failed(String),
}

/// Rates the card refused for speech (`hw_params`), not tried again until the next start.
static REFUSED_RATES: std::sync::Mutex<Vec<u32>> = std::sync::Mutex::new(Vec::new());

#[derive(Debug)]
pub enum Event {
    Started(u64),
    Ended(u64),
    Failed(u64, String),
}

pub struct Shared {
    pub state: AtomicU8,
    pub position_ms: AtomicU64,
    /// The only track generation allowed to keep reading; a newer one aborts blocked reads.
    generation: AtomicU64,
    /// A voice message is playing (or waits for the audio thread).
    pub voice: AtomicBool,
}

enum Command {
    /// Generation, source, and how much of the start to skip (ms).
    Play(u64, ChannelSource, u64),
    /// Skip this much further into the current track (ms).
    Skip(u64),
    Pause,
    Resume,
    Stop,
    /// Speech: the music pauses for it and goes on after.
    Voice(Speech),
    /// Ends the speech playing now, if any; the music goes on.
    Hush,
}

/// What a voice command plays.
pub enum Speech {
    /// A whole message, mono samples at `VOICE_RATE` (`VOICE`).
    Clip(Vec<i16>),
    /// Speech still arriving, mono samples at `rate` in chunks (`VOICESTREAM`); it ends when the
    /// sender is dropped.
    Stream {
        rate: u32,
        chunks: std_mpsc::Receiver<Vec<i16>>,
        ended: tokio::sync::oneshot::Sender<StreamEnd>,
    },
}
impl Speech {
    fn rate(&self) -> u32 {
        match self {
            Speech::Clip(_) => VOICE_RATE,
            Speech::Stream { rate, .. } => *rate,
        }
    }
}

pub struct Player {
    commands: std_mpsc::Sender<Command>,
    pub shared: Arc<Shared>,
}
impl Player {
    pub fn spawn(device: String, ducking: Arc<Ducking>) -> (Self, mpsc::UnboundedReceiver<Event>) {
        let (commands, receiver) = std_mpsc::channel();
        let (events, event_rx) = mpsc::unbounded_channel();
        let shared = Arc::new(Shared {
            state: AtomicU8::new(IDLE),
            position_ms: AtomicU64::new(0),
            generation: AtomicU64::new(0),
            voice: AtomicBool::new(false),
        });
        let worker = Worker {
            receiver,
            events,
            shared: shared.clone(),
            device,
            ducking,
        };
        std::thread::Builder::new()
            .name("soundiya-audio".into())
            .stack_size(256 * 1024)
            .spawn(move || worker.run())
            .expect("audio thread");
        (Self { commands, shared }, event_rx)
    }
    /// Starts a new generation, which cancels everything still loading for older ones.
    pub fn begin(&self) -> u64 {
        self.shared.generation.fetch_add(1, Ordering::AcqRel) + 1
    }
    /// Starts downloading `stream` for `generation`; the result is handed to [`Player::play`].
    /// `relink` gets a fresh link to the same file when the media server refuses this one.
    pub fn open(
        &self,
        generation: u64,
        http: reqwest::Client,
        stream: Stream,
        relink: Option<Relink>,
    ) -> ChannelSource {
        spawn_fetch(http, stream, generation, self.shared.clone(), relink)
    }
    /// Plays `source`, silently skipping its first `from_ms` milliseconds.
    pub fn play_from(&self, generation: u64, source: ChannelSource, from_ms: u64) {
        let _ = self.commands.send(Command::Play(generation, source, from_ms));
    }
    /// Jumps forward in the current track by decoding and dropping `ms` of audio.
    pub fn skip(&self, ms: u64) {
        let _ = self.commands.send(Command::Skip(ms));
    }
    pub fn pause(&self) {
        let _ = self.commands.send(Command::Pause);
    }
    pub fn resume(&self) {
        let _ = self.commands.send(Command::Resume);
    }
    pub fn stop(&self) {
        self.begin();
        let _ = self.commands.send(Command::Stop);
    }
    /// Cuts the speech playing now short (Alice starts listening); the music goes on.
    pub fn hush(&self) {
        if self.shared.voice.load(Ordering::Acquire) {
            let _ = self.commands.send(Command::Hush);
        }
    }
    /// True while `generation` has not been superseded or stopped.
    pub fn is_current(&self, generation: u64) -> bool {
        self.shared.generation.load(Ordering::Acquire) == generation
    }
    pub fn state(&self) -> u8 {
        self.shared.state.load(Ordering::Acquire)
    }
    /// What the control socket needs to hand voice messages to the audio thread.
    pub fn voice_handle(&self) -> VoiceHandle {
        VoiceHandle {
            commands: self.commands.clone(),
            shared: self.shared.clone(),
        }
    }
}

pub struct VoiceHandle {
    commands: std_mpsc::Sender<Command>,
    shared: Arc<Shared>,
}
impl VoiceHandle {
    /// `VOICE <path>`: reads the file (see `VOICE_DIR`), deletes it and queues it for playing.
    pub fn play_file(&self, path: &str) -> Result<String, String> {
        play_file_in(Path::new(VOICE_DIR), path, &self.commands, &self.shared)
    }

    /// `VOICESTREAM <rate>`: speech that plays while it arrives. Chunks of mono samples go into
    /// the returned sender (it refuses them once the stream was cut short or failed); dropping
    /// it ends the speech after what was sent. The receiver tells how it ended, once it did.
    pub fn stream(
        &self,
        rate: u32,
    ) -> Result<(std_mpsc::SyncSender<Vec<i16>>, tokio::sync::oneshot::Receiver<StreamEnd>), String>
    {
        stream_in(rate, &self.commands, &self.shared)
    }
}

fn stream_in(
    rate: u32,
    commands: &std_mpsc::Sender<Command>,
    shared: &Shared,
) -> Result<(std_mpsc::SyncSender<Vec<i16>>, tokio::sync::oneshot::Receiver<StreamEnd>), String> {
    if !STREAM_RATES.contains(&rate) {
        return Err(format!(
            "voicestream takes a rate of {} to {} Hz",
            STREAM_RATES.start(),
            STREAM_RATES.end()
        ));
    }
    if shared.voice.swap(true, Ordering::AcqRel) {
        return Err("voice: another message is playing".to_owned());
    }
    let (sender, chunks) = std_mpsc::sync_channel(STREAM_CHUNKS);
    let (ended, end) = tokio::sync::oneshot::channel();
    let speech = Speech::Stream {
        rate,
        chunks,
        ended,
    };
    if commands.send(Command::Voice(speech)).is_err() {
        shared.voice.store(false, Ordering::Release);
        return Err("voice: the player is gone".into());
    }
    Ok((sender, end))
}

/// Opens the card for speech at `rate`, or else at a rate it takes. A rate the card refused
/// (Alice's `default` on the Mini 1 refuses 24 kHz) is not tried again: speech then opens at
/// once at the rate that worked.
fn open_for_speech(device: &str, rate: u32) -> Result<Output, String> {
    let refused = REFUSED_RATES.lock().unwrap().clone();
    let (out, refused_now) = first_rate(rate, &refused, |r| Output::open(device, r))?;
    if !refused_now.is_empty() {
        let rates: Vec<String> = refused_now.iter().map(u32::to_string).collect();
        eprintln!(
            "voice: the card refuses {} Hz; speech goes at {} Hz from now on",
            rates.join(", "),
            out.rate
        );
        REFUSED_RATES.lock().unwrap().extend(refused_now);
    }
    Ok(out)
}

/// Tries `rate`, then the fallback rates, passing over those in `refused` (unless that leaves
/// none); the first that opens, and the rates the card refused on the way (an error about its
/// parameters, not a busy device, before another rate opened). The error is the first one.
fn first_rate<T>(
    rate: u32,
    refused: &[u32],
    mut open: impl FnMut(u32) -> Result<T, String>,
) -> Result<(T, Vec<u32>), String> {
    let all: Vec<u32> = std::iter::once(rate)
        .chain(SPEECH_FALLBACK_RATES.into_iter().filter(|&r| r != rate))
        .collect();
    let mut rates: Vec<u32> = all.iter().copied().filter(|r| !refused.contains(r)).collect();
    if rates.is_empty() {
        rates = all;
    }
    let (mut first_error, mut refused_now) = (None, Vec::new());
    for candidate in rates {
        match open(candidate) {
            Ok(out) => return Ok((out, refused_now)),
            Err(e) => {
                if e.contains("hw_params") {
                    refused_now.push(candidate);
                }
                first_error.get_or_insert(e);
            }
        }
    }
    Err(first_error.unwrap_or_else(|| "no audio device".into()))
}

/// Why speech ended early, for the log and the `VOICESTREAM` answer.
fn cut_reason(command: &Command) -> &'static str {
    match command {
        Command::Hush => "Alice is listening",
        Command::Pause => "paused",
        Command::Play(..) => "another track",
        _ => "stopped",
    }
}

fn play_file_in(
    dir: &Path,
    path: &str,
    commands: &std_mpsc::Sender<Command>,
    shared: &Shared,
) -> Result<String, String> {
    let path = Path::new(path);
    let name = path.file_name().and_then(|n| n.to_str()).unwrap_or("");
    // Only plain names in our folder: the file is deleted afterwards, so nothing else may be named.
    let named_ok = path.parent() == Some(dir)
        && name.ends_with(".pcm")
        && !name.starts_with('.')
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
    if !named_ok {
        return Err(format!("voice files come from {}/*.pcm", dir.display()));
    }
    let meta = fs::symlink_metadata(path).map_err(|e| format!("voice: {e}"))?;
    if !meta.file_type().is_file() {
        return Err("voice: not a regular file".into());
    }
    let result = (|| {
        let size = meta.len();
        if size == 0 || size % 2 != 0 || size > VOICE_MAX_BYTES {
            return Err(format!(
                "voice: {size} bytes; expected s16le mono {VOICE_RATE} Hz, up to {VOICE_MAX_BYTES}"
            ));
        }
        if shared.voice.swap(true, Ordering::AcqRel) {
            return Err("voice: another message is playing".to_owned());
        }
        let samples: Vec<i16> = match fs::read(path) {
            Ok(bytes) => bytes
                .chunks_exact(2)
                .map(|b| i16::from_le_bytes([b[0], b[1]]))
                .collect(),
            Err(e) => {
                shared.voice.store(false, Ordering::Release);
                return Err(format!("voice: {e}"));
            }
        };
        let seconds = samples.len() as f64 / f64::from(VOICE_RATE);
        if commands.send(Command::Voice(Speech::Clip(samples))).is_err() {
            shared.voice.store(false, Ordering::Release);
            return Err("voice: the player is gone".into());
        }
        Ok(format!("voice {seconds:.1} s"))
    })();
    // Played or refused, the message does not stay on the speaker.
    let _ = fs::remove_file(path);
    result
}

/// Bytes arriving from the network, presented to the decoder as a plain stream.
pub struct ChannelSource {
    receiver: mpsc::Receiver<io::Result<Bytes>>,
    pending: Bytes,
    generation: u64,
    shared: Arc<Shared>,
    codec: Codec,
}
impl Read for ChannelSource {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        loop {
            if !self.pending.is_empty() {
                let n = out.len().min(self.pending.len());
                out[..n].copy_from_slice(&self.pending.split_to(n));
                return Ok(n);
            }
            match self.receiver.try_recv() {
                Ok(Ok(bytes)) => self.pending = bytes,
                Ok(Err(e)) => return Err(e),
                Err(mpsc::error::TryRecvError::Disconnected) => return Ok(0),
                Err(mpsc::error::TryRecvError::Empty) => {
                    if self.shared.generation.load(Ordering::Acquire) != self.generation {
                        return Err(io::ErrorKind::Interrupted.into());
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
        }
    }
}
impl Seek for ChannelSource {
    fn seek(&mut self, _: SeekFrom) -> io::Result<u64> {
        Err(io::ErrorKind::Unsupported.into())
    }
}
impl MediaSource for ChannelSource {
    fn is_seekable(&self) -> bool {
        false
    }
    fn byte_len(&self) -> Option<u64> {
        None
    }
}

/// Asks for a fresh link to a file whose link the media server stopped taking (YouTube's,
/// a minute or so into a video).
pub type Relink = Arc<dyn Fn() -> Relinked + Send + Sync>;
pub type Relinked = std::pin::Pin<Box<dyn std::future::Future<Output = Result<Fresh, String>> + Send>>;

/// A fresh link: the file's length (0: unknown), the User-Agent its server wants (that of the
/// player that gave the link; the client's own if none) and that player's name, for the log.
pub struct Fresh {
    pub url: String,
    pub length: u64,
    pub agent: Option<&'static str>,
    pub via: &'static str,
}

fn spawn_fetch(
    http: reqwest::Client,
    stream: Stream,
    generation: u64,
    shared: Arc<Shared>,
    relink: Option<Relink>,
) -> ChannelSource {
    let (sender, receiver) = mpsc::channel(24);
    let codec = stream.codec;
    tokio::spawn(async move {
        let result = match stream.ranged {
            Some(length) => {
                fetch_ranged(&http, &stream.url, stream.agent, length, &sender, relink.as_ref()).await
            }
            None if stream.hls => fetch_hls(&http, &stream.url, &sender).await,
            None => fetch(&http, &stream.url, &sender).await,
        };
        if let Err(e) = result {
            let _ = sender.send(Err(io::Error::other(e))).await;
        }
    });
    ChannelSource {
        receiver,
        pending: Bytes::new(),
        generation,
        shared,
        codec,
    }
}

async fn fetch(
    http: &reqwest::Client,
    url: &str,
    sender: &mpsc::Sender<io::Result<Bytes>>,
) -> Result<(), String> {
    const MAX_RETRIES: u32 = 4;
    let mut sent_bytes: u64 = 0;
    let mut attempt: u32 = 0;

    'outer: loop {
        if sender.is_closed() {
            return Ok(());
        }
        let mut req = http.get(url);
        if sent_bytes > 0 {
            req = req.header("Range", format!("bytes={sent_bytes}-"));
        }
        let response = match tokio::time::timeout(STALL, req.send()).await {
            Ok(Ok(r)) => r,
            Ok(Err(e)) if attempt < MAX_RETRIES => {
                attempt += 1;
                let backoff = Duration::from_millis(300 * (1u64 << (attempt - 1)));
                log::warn!("audio connect retry {attempt}/{MAX_RETRIES} (offset {sent_bytes}): {e}");
                tokio::time::sleep(backoff).await;
                continue 'outer;
            }
            Ok(Err(e)) => return Err(format!("audio download: {e}")),
            Err(_) if attempt < MAX_RETRIES => {
                attempt += 1;
                let backoff = Duration::from_millis(300 * (1u64 << (attempt - 1)));
                log::warn!("audio connect timeout retry {attempt}/{MAX_RETRIES} (offset {sent_bytes})");
                tokio::time::sleep(backoff).await;
                continue 'outer;
            }
            Err(_) => return Err("audio download: no answer from the server".to_owned()),
        };

        let status = response.status();
        // 416 Range Not Satisfiable means we already have the entire object.
        if sent_bytes > 0 && status == reqwest::StatusCode::RANGE_NOT_SATISFIABLE {
            return Ok(());
        }
        if !status.is_success() {
            if (status.is_server_error() || status == reqwest::StatusCode::TOO_MANY_REQUESTS)
                && attempt < MAX_RETRIES
            {
                attempt += 1;
                let backoff = Duration::from_millis(300 * (1u64 << (attempt - 1)));
                log::warn!("audio HTTP {status} retry {attempt}/{MAX_RETRIES}");
                tokio::time::sleep(backoff).await;
                continue 'outer;
            }
            return Err(format!("audio download: HTTP {status}"));
        }

        // If the server ignored Range and returned 200 OK, skip bytes we already delivered.
        let mut to_skip: u64 = if sent_bytes > 0 && status == reqwest::StatusCode::OK {
            sent_bytes
        } else {
            0
        };

        let mut response = response;
        loop {
            match tokio::time::timeout(STALL, response.chunk()).await {
                Ok(Ok(Some(mut bytes))) => {
                    if to_skip > 0 {
                        if (bytes.len() as u64) <= to_skip {
                            to_skip -= bytes.len() as u64;
                            continue;
                        }
                        bytes = bytes.slice(to_skip as usize..);
                        to_skip = 0;
                    }
                    let n = bytes.len() as u64;
                    if sender.send(Ok(bytes)).await.is_err() {
                        return Ok(());
                    }
                    sent_bytes += n;
                    // Successful progress resets retry budget so long streams survive multiple blips.
                    attempt = 0;
                }
                Ok(Ok(None)) => return Ok(()),
                Ok(Err(e)) if attempt < MAX_RETRIES => {
                    attempt += 1;
                    let backoff = Duration::from_millis(300 * (1u64 << (attempt - 1)));
                    log::warn!("audio chunk retry {attempt}/{MAX_RETRIES} (offset {sent_bytes}): {e}");
                    tokio::time::sleep(backoff).await;
                    continue 'outer;
                }
                Ok(Err(e)) => return Err(format!("audio download: {e}")),
                Err(_) if attempt < MAX_RETRIES => {
                    attempt += 1;
                    let backoff = Duration::from_millis(300 * (1u64 << (attempt - 1)));
                    log::warn!("audio stall retry {attempt}/{MAX_RETRIES} (offset {sent_bytes})");
                    tokio::time::sleep(backoff).await;
                    continue 'outer;
                }
                Err(_) => return Err("audio download stalled".into()),
            }
        }
    }
}

/// Ranges of one file: the first small so the music starts soon. YouTube's media servers
/// refuse (403) ranges too large for the player that asked for the link; a refused range is
/// halved down to `MIN_RANGE` (as YaJarvis does).
const FIRST_RANGE: u64 = 128 << 10;
const NEXT_RANGE: u64 = 256 << 10;
const MIN_RANGE: u64 = 64 << 10;
/// A range cut off midway is asked for again (from where it stopped) this many times.
const RANGE_RETRIES: u32 = 2;
/// Fresh links in a row that may bring nothing before the download gives up.
const MAX_IDLE_LINKS: u32 = 2;

/// One file in byte ranges (`Range: bytes=a-b`), each one continuing where the last stopped;
/// `length` 0 is unknown, and then a short range is the end. A link refused even for the
/// smallest range goes on with a fresh one from `relink`, from the same place, while each
/// new link brings some of the file.
async fn fetch_ranged(
    http: &reqwest::Client,
    url: &str,
    mut agent: Option<&'static str>,
    length: u64,
    sender: &mpsc::Sender<io::Result<Bytes>>,
    relink: Option<&Relink>,
) -> Result<(), String> {
    let (mut at, mut retries, mut size) = (0u64, 0u32, NEXT_RANGE);
    let mut url = url.to_owned();
    // New links in a row that brought nothing.
    let mut idle_links = 0u32;
    let refused = || "audio download: HTTP 403 Forbidden".to_owned();
    while length == 0 || at < length {
        if sender.is_closed() {
            return Ok(());
        }
        let wanted = if at == 0 { FIRST_RANGE.min(size) } else { size };
        let end = if length > 0 { (at + wanted).min(length) } else { at + wanted } - 1;
        let (sent, result) = fetch_range(http, &url, agent, at, end, sender).await;
        at += sent;
        if sent > 0 {
            idle_links = 0;
        }
        match result {
            Ok(Got::Whole) => return Ok(()),
            Ok(Got::Part) if sent == 0 && length == 0 => return Ok(()),
            Ok(Got::Part) if sent == 0 => return Err("audio download: an empty range".into()),
            Ok(Got::Part) if length == 0 && sent < end + 1 - (at - sent) => return Ok(()),
            Ok(Got::Part) => retries = 0,
            Err(_) if sender.is_closed() => return Ok(()),
            Err(RangeError::TooLarge) if wanted > MIN_RANGE => size = (wanted / 2).max(MIN_RANGE),
            Err(RangeError::TooLarge) => {
                let Some(relink) = relink.filter(|_| idle_links < MAX_IDLE_LINKS) else {
                    return Err(refused());
                };
                idle_links += 1;
                let fresh = relink()
                    .await
                    .map_err(|e| format!("{}; a new link: {e}", refused()))?;
                // Another file (another length) would garble what was read so far.
                if length > 0 && fresh.length != length {
                    return Err(format!("{}; the new link is another file", refused()));
                }
                eprintln!(
                    "player: stream: the link was refused at {} KB, going on with a new one ({})",
                    at >> 10,
                    fresh.via
                );
                url = fresh.url;
                agent = fresh.agent;
                size = NEXT_RANGE;
            }
            Err(RangeError::Failed { retry: true, .. }) if retries < RANGE_RETRIES => retries += 1,
            Err(RangeError::Failed { message, .. }) => return Err(message),
        }
    }
    Ok(())
}

/// What one range brought.
enum Got {
    /// The range asked for (206).
    Part,
    /// The whole file at once: the server ignored the range (200 for the first one).
    Whole,
}

enum RangeError {
    /// 403: refused, maybe as too large for this link.
    TooLarge,
    Failed {
        message: String,
        /// A connection that dropped or stalled, or the server's own trouble.
        retry: bool,
    },
}

/// One range: its bytes go on as they arrive; how many went, whatever happened after.
async fn fetch_range(
    http: &reqwest::Client,
    url: &str,
    agent: Option<&str>,
    start: u64,
    end: u64,
    sender: &mpsc::Sender<io::Result<Bytes>>,
) -> (u64, Result<Got, RangeError>) {
    let fail = |message: String, retry: bool| Err(RangeError::Failed { message, retry });
    let mut request = http
        .get(url)
        .header(reqwest::header::RANGE, format!("bytes={start}-{end}"));
    if let Some(agent) = agent {
        request = request.header(reqwest::header::USER_AGENT, agent);
    }
    let mut response = match tokio::time::timeout(STALL, request.send()).await {
        Err(_) => return (0, fail("audio download: no answer from the server".into(), true)),
        Ok(Err(e)) => return (0, fail(format!("audio download: {}", e.without_url()), true)),
        Ok(Ok(response)) => response,
    };
    let status = response.status();
    let got = match status.as_u16() {
        206 => {
            // The part asked for, from where it was asked: anything else would garble the file.
            let from = response
                .headers()
                .get(reqwest::header::CONTENT_RANGE)
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.strip_prefix("bytes "))
                .and_then(|v| v.split_once('-'))
                .and_then(|(from, _)| from.parse::<u64>().ok());
            if from != Some(start) {
                return (0, fail("audio download: the server sent another part".into(), false));
            }
            Got::Part
        }
        200 if start == 0 => Got::Whole,
        // Yandex's servers answer 410 to a link that has run out.
        403 | 410 => return (0, Err(RangeError::TooLarge)),
        // Past the end: a file whose length was not known ended just where the last range did.
        416 if start > 0 => return (0, Ok(Got::Part)),
        _ => return (0, fail(format!("audio download: HTTP {status}"), status.is_server_error())),
    };
    let mut sent = 0u64;
    loop {
        match tokio::time::timeout(STALL, response.chunk()).await {
            Ok(Ok(Some(bytes))) => {
                let n = bytes.len() as u64;
                if sender.send(Ok(bytes)).await.is_err() {
                    return (sent, Ok(got));
                }
                sent += n;
            }
            Ok(Ok(None)) => return (sent, Ok(got)),
            Ok(Err(e)) => return (sent, fail(format!("audio download: {}", e.without_url()), true)),
            Err(_) => return (sent, fail("audio download stalled".into(), true)),
        }
    }
}

async fn fetch_hls(
    http: &reqwest::Client,
    url: &str,
    sender: &mpsc::Sender<io::Result<Bytes>>,
) -> Result<(), String> {
    let mut playlist = None;
    let mut last_err = String::new();
    for attempt in 0..3u32 {
        match tokio::time::timeout(STALL, async {
            http.get(url).send().await?.error_for_status()?.text().await
        })
        .await
        {
            Ok(Ok(text)) => {
                playlist = Some(text);
                break;
            }
            Ok(Err(e)) => last_err = e.to_string(),
            Err(_) => last_err = "audio playlist: no answer from the server".to_owned(),
        }
        if attempt < 2 {
            tokio::time::sleep(Duration::from_millis(300 * (1u64 << attempt))).await;
        }
    }
    let playlist = playlist.ok_or(last_err)?;
    let base = &url[..url.rfind('/').map_or(0, |i| i + 1)];
    let (init, segments) = playlist_parts(&playlist, base);
    // The init segment comes first so the decoder sees one continuous fMP4 stream.
    for part in init.into_iter().chain(segments) {
        if sender.is_closed() {
            return Ok(());
        }
        fetch(http, &part, sender).await?;
    }
    Ok(())
}

/// The init segment (`#EXT-X-MAP`, fragmented MP4 only) and the media segments, as absolute URLs.
fn playlist_parts(playlist: &str, base: &str) -> (Option<String>, Vec<String>) {
    let absolute = |l: &str| {
        if l.starts_with("http") {
            l.to_owned()
        } else {
            format!("{base}{l}")
        }
    };
    let init = playlist.lines().find_map(|l| {
        let rest = l.trim().strip_prefix("#EXT-X-MAP:")?;
        let uri = &rest[rest.find("URI=\"")? + 5..];
        Some(absolute(&uri[..uri.find('"')?]))
    });
    let segments = playlist
        .lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .map(absolute)
        .collect();
    (init, segments)
}

/// Plays a quiet one-second 440 Hz tone through the same output path as music, which proves the
/// sound card, its sample rate and the ALSA setup work independently of the network.
pub fn tone(device: &str) -> Result<(), String> {
    let mut output = Output::open(device, 44_100)?;
    let samples: Vec<i16> = (0..output.rate)
        .flat_map(|n| {
            let phase = f64::from(n) * 440.0 * std::f64::consts::TAU / f64::from(output.rate);
            let fade = (f64::from(n) / 2000.0).min(f64::from(output.rate - n) / 2000.0).min(1.0);
            let value = (phase.sin() * 2500.0 * fade) as i16;
            [value, value]
        })
        .collect();
    output.write(&samples)?;
    output.pcm.drain().map_err(|e| format!("audio: {e}"))
}

/// Downloads and decodes the first couple of seconds without touching the sound card; used by
/// `soundiya check` to prove that the whole pipeline works. Returns (sample rate, frames).
pub async fn probe(http: reqwest::Client, stream: Stream) -> Result<(u32, usize), String> {
    let shared = Arc::new(Shared {
        state: AtomicU8::new(IDLE),
        position_ms: AtomicU64::new(0),
        generation: AtomicU64::new(1),
        voice: AtomicBool::new(false),
    });
    let source = spawn_fetch(http, stream, 1, shared, None);
    tokio::task::spawn_blocking(move || {
        let (mut demux, mut decoder) = Demux::open(source)?;
        let (mut frames, mut rate) = (0usize, 0u32);
        while frames < 88_200 {
            let Some(packet) = demux.next()? else {
                break;
            };
            match decoder.decode(&packet) {
                Ok(decoded) => {
                    rate = decoded.spec().rate;
                    frames += decoded.frames();
                }
                Err(DecodeError::DecodeError(_)) => {}
                Err(e) => return Err(format!("decode: {e}")),
            }
        }
        if frames == 0 {
            return Err("no audio decoded".into());
        }
        Ok((rate, frames))
    })
    .await
    .map_err(|e| e.to_string())?
}

/// Duration of `frames` audio frames at `rate`, in microseconds (exact enough not to drift
/// over a long skip, unlike whole milliseconds per 23 ms AAC frame).
fn frames_to_us(frames: u64, rate: u32) -> u64 {
    frames * 1_000_000 / u64::from(rate.max(1))
}

/// Folds any channel layout down to interleaved stereo.
fn to_stereo(samples: &[i16], channels: usize, out: &mut Vec<i16>) {
    out.clear();
    match channels {
        2 => out.extend_from_slice(samples),
        1 => out.extend(samples.iter().flat_map(|s| [*s, *s])),
        n => out.extend(samples.chunks_exact(n).flat_map(|f| [f[0], f[1]])),
    }
}

/// Streaming linear-interpolation resampler for the rare track whose rate the card refuses.
struct Resampler {
    step: f64,
    pos: f64,
    last: [i16; 2],
}
impl Resampler {
    fn new(from: u32, to: u32) -> Self {
        Self {
            step: f64::from(from) / f64::from(to),
            pos: 0.0,
            last: [0; 2],
        }
    }
    fn process(&mut self, input: &[i16], out: &mut Vec<i16>) {
        let frames = input.len() / CHANNELS;
        if frames == 0 {
            return;
        }
        let frame = |i: isize, last: [i16; 2]| -> [f64; 2] {
            if i < 0 {
                [f64::from(last[0]), f64::from(last[1])]
            } else {
                let i = i as usize * CHANNELS;
                [f64::from(input[i]), f64::from(input[i + 1])]
            }
        };
        while self.pos < (frames - 1) as f64 {
            let index = self.pos.floor();
            let fraction = self.pos - index;
            let a = frame(index as isize, self.last);
            let b = frame(index as isize + 1, self.last);
            for channel in 0..CHANNELS {
                out.push((a[channel] + (b[channel] - a[channel]) * fraction) as i16);
            }
            self.pos += self.step;
        }
        self.pos -= frames as f64;
        self.last = [input[(frames - 1) * CHANNELS], input[(frames - 1) * CHANNELS + 1]];
    }
}

struct Output {
    pcm: PCM,
    rate: u32,
    /// The rate the device was opened for; another track at this rate can reuse it.
    track_rate: u32,
    frames: u64,
    resampler: Option<Resampler>,
}
impl Output {
    fn open(device: &str, track_rate: u32) -> Result<Self, String> {
        let pcm = PCM::new(device, Direction::Playback, false)
            .map_err(|e| format!("audio device {device}: {e}"))?;
        let rate = {
            let err = |e: alsa::Error| format!("audio device {device}: {e}");
            let mut hw = HwParams::any(&pcm).map_err(err)?;
            hw.set_access(Access::RWInterleaved).map_err(err)?;
            hw.set_format(Format::s16()).map_err(err)?;
            hw.set_channels(CHANNELS as u32).map_err(err)?;
            hw.set_rate(track_rate, ValueOr::Nearest).map_err(err)?;
            // Half a second of buffer; if the card objects, keep its defaults.
            let working = hw.clone();
            if hw
                .set_buffer_size_near((track_rate / 2) as alsa::pcm::Frames)
                .is_err()
            {
                hw = working;
            }
            pcm.hw_params(&hw).map_err(err)?;
            hw.get_rate().map_err(err)?
        };
        Ok(Self {
            pcm,
            rate,
            track_rate,
            frames: 0,
            resampler: (rate != track_rate).then(|| Resampler::new(track_rate, rate)),
        })
    }
    fn write(&mut self, mut data: &[i16]) -> Result<(), String> {
        let io = self.pcm.io_i16().map_err(|e| format!("audio: {e}"))?;
        while !data.is_empty() {
            match io.writei(data) {
                Ok(frames) => {
                    self.frames += frames as u64;
                    data = &data[frames * CHANNELS..];
                }
                Err(e) => self
                    .pcm
                    .try_recover(e, true)
                    .map_err(|e| format!("audio write: {e}"))?,
            }
        }
        Ok(())
    }
}

/// Compressed packets from either container, plus the decoder that understands them.
enum Demux {
    Mp3 {
        format: Box<dyn FormatReader>,
        track_id: u32,
    },
    Aac {
        reader: fmp4::Reader<ChannelSource>,
        timestamp: u64,
    },
}
impl Demux {
    fn open(source: ChannelSource) -> Result<(Self, Box<dyn Decoder>), String> {
        let codecs = symphonia::default::get_codecs();
        match source.codec {
            Codec::Mp3 => {
                let stream = MediaSourceStream::new(Box::new(source), Default::default());
                let mut hint = Hint::new();
                hint.with_extension("mp3");
                let probed = symphonia::default::get_probe()
                    .format(&hint, stream, &FormatOptions::default(), &MetadataOptions::default())
                    .map_err(|e| format!("unsupported audio: {e}"))?;
                let format = probed.format;
                let track = format
                    .tracks()
                    .iter()
                    .find(|t| t.codec_params.codec != CODEC_TYPE_NULL)
                    .ok_or("no audio track")?;
                let track_id = track.id;
                let decoder = codecs
                    .make(&track.codec_params, &DecoderOptions::default())
                    .map_err(|e| format!("decoder: {e}"))?;
                Ok((Self::Mp3 { format, track_id }, decoder))
            }
            Codec::Aac => {
                let mut reader = fmp4::Reader::new(source);
                let config = reader.read_init().map_err(|e| format!("stream: {e}"))?;
                let channels = if config.channels == 1 {
                    Channels::FRONT_LEFT
                } else {
                    Channels::FRONT_LEFT | Channels::FRONT_RIGHT
                };
                let mut params = CodecParameters::new();
                params
                    .for_codec(CODEC_TYPE_AAC)
                    .with_sample_rate(config.sample_rate)
                    .with_channels(channels)
                    .with_extra_data(config.asc.into_boxed_slice());
                let decoder = codecs
                    .make(&params, &DecoderOptions::default())
                    .map_err(|e| format!("decoder: {e}"))?;
                Ok((Self::Aac { reader, timestamp: 0 }, decoder))
            }
        }
    }
    /// `None` once the stream has ended normally.
    fn next(&mut self) -> Result<Option<Packet>, String> {
        match self {
            Self::Mp3 { format, track_id } => loop {
                match format.next_packet() {
                    Ok(packet) if packet.track_id() == *track_id => return Ok(Some(packet)),
                    Ok(_) => {}
                    Err(DecodeError::IoError(e)) if e.kind() == io::ErrorKind::UnexpectedEof => {
                        return Ok(None);
                    }
                    Err(e) => return Err(format!("stream: {e}")),
                }
            },
            Self::Aac { reader, timestamp } => match reader.next_sample() {
                Ok(Some(frame)) => {
                    let packet = Packet::new_from_slice(0, *timestamp, 1024, &frame);
                    *timestamp += 1024;
                    Ok(Some(packet))
                }
                Ok(None) => Ok(None),
                Err(e) => Err(format!("stream: {e}")),
            },
        }
    }
}

/// A linear ramp from silence over the first `FADE_IN_MS` of a track.
struct FadeIn {
    done: u32,
}
impl FadeIn {
    fn new() -> Self {
        Self { done: 0 }
    }
    fn apply(&mut self, samples: &mut [i16], rate: u32) {
        let total = (rate * FADE_IN_MS / 1000).max(1);
        for frame in samples.chunks_exact_mut(CHANNELS) {
            if self.done >= total {
                return;
            }
            let factor = f64::from(self.done) / f64::from(total);
            for sample in frame {
                *sample = (f64::from(*sample) * factor) as i16;
            }
            self.done += 1;
        }
    }
}

/// Turns mono speech at its own rate into what the open card plays: stereo, at the card's
/// rate, fading in at the start.
struct Mouth {
    resampler: Option<Resampler>,
    fade: FadeIn,
    stereo: Vec<i16>,
    resampled: Vec<i16>,
}
impl Mouth {
    fn new(from: u32, to: u32) -> Self {
        Self {
            resampler: (from != to).then(|| Resampler::new(from, to)),
            fade: FadeIn::new(),
            stereo: Vec::new(),
            resampled: Vec::new(),
        }
    }
    fn say(&mut self, out: &mut Output, mono: &[i16]) -> Result<(), String> {
        to_stereo(mono, 1, &mut self.stereo);
        let data: &mut [i16] = match self.resampler.as_mut() {
            Some(r) => {
                self.resampled.clear();
                r.process(&self.stereo, &mut self.resampled);
                &mut self.resampled
            }
            None => &mut self.stereo,
        };
        self.fade.apply(data, out.rate);
        out.write(data)
    }
}

enum Outcome {
    Ended,
    Stopped,
    Replace(u64, ChannelSource, u64),
}
struct Worker {
    receiver: std_mpsc::Receiver<Command>,
    events: mpsc::UnboundedSender<Event>,
    shared: Arc<Shared>,
    device: String,
    ducking: Arc<Ducking>,
}
impl Worker {
    fn run(self) {
        // Open across tracks; closed on stop, on an error and when nothing follows a track.
        let mut output: Option<Output> = None;
        let mut next = None;
        loop {
            let (generation, source, from_ms) = match next.take() {
                Some(job) => job,
                None => match self.between_tracks(&mut output) {
                    Some(job) => job,
                    None => return,
                },
            };
            let result = self.track(generation, source, from_ms, &mut output);
            self.shared.state.store(IDLE, Ordering::Release);
            match result {
                Ok(Outcome::Ended) => {
                    let _ = self.events.send(Event::Ended(generation));
                }
                Ok(Outcome::Stopped) => output = None,
                Ok(Outcome::Replace(generation, source, from_ms)) => {
                    // The rest of the old track still in the device buffer goes at once.
                    if let Some(out) = &output {
                        let _ = out.pcm.drop();
                        let _ = out.pcm.prepare();
                    }
                    next = Some((generation, source, from_ms));
                }
                // Whatever went wrong after the track was replaced is not an error.
                Err(_) if self.shared.generation.load(Ordering::Acquire) != generation => output = None,
                Err(e) => {
                    output = None;
                    let _ = self.events.send(Event::Failed(generation, e));
                }
            }
        }
    }

    /// Waits for the next track. While the device is open it is kept fed with silence for
    /// up to `KEEP_OPEN`, then drained and closed. `None` once the player is gone.
    fn between_tracks(&self, output: &mut Option<Output>) -> Option<(u64, ChannelSource, u64)> {
        loop {
            let mut since = Instant::now();
            while output.is_some() {
                match self.receiver.try_recv() {
                    Ok(Command::Play(g, s, from)) => return Some((g, s, from)),
                    Ok(Command::Stop) => *output = None,
                    Ok(Command::Voice(speech)) => {
                        match self.voice(speech, output) {
                            Some(Command::Play(g, s, from)) => return Some((g, s, from)),
                            Some(Command::Stop) => *output = None,
                            _ => {}
                        }
                        since = Instant::now();
                    }
                    Ok(_) | Err(std_mpsc::TryRecvError::Empty) => {
                        let out = output.as_mut().unwrap();
                        if since.elapsed() >= KEEP_OPEN {
                            let _ = out.pcm.drain();
                            *output = None;
                        // Blocks while the buffer is full, which paces this loop.
                        } else if out
                            .write(&vec![0; (out.rate / 100) as usize * CHANNELS])
                            .is_err()
                        {
                            *output = None;
                        }
                    }
                    Err(std_mpsc::TryRecvError::Disconnected) => return None,
                }
            }
            loop {
                match self.receiver.recv() {
                    Ok(Command::Play(g, s, from)) => return Some((g, s, from)),
                    // Opens the device for the message; the loop above then keeps it open a
                    // moment and drains it, so the end of the message is heard.
                    Ok(Command::Voice(speech)) => match self.voice(speech, output) {
                        Some(Command::Play(g, s, from)) => return Some((g, s, from)),
                        Some(Command::Stop) => *output = None,
                        _ => break,
                    },
                    Ok(_) => {}
                    Err(_) => return None,
                }
            }
        }
    }

    /// Plays speech through the device, opening it if needed. Stops early for the command that
    /// cuts it short (stop, another track, pause) and returns that command; resume, skips and
    /// another message meanwhile are dropped. The track position is left unchanged.
    fn voice(&self, speech: Speech, output: &mut Option<Output>) -> Option<Command> {
        let rate = speech.rate();
        let (clip, stream) = match speech {
            Speech::Clip(samples) => (samples, None),
            Speech::Stream { chunks, ended, .. } => (Vec::new(), Some((chunks, ended))),
        };
        let (played, left_ms) = (std::cell::Cell::new(0u64), std::cell::Cell::new(0u64));
        let result = (|| -> Result<Option<Command>, String> {
            if output.is_none() {
                *output = Some(open_for_speech(&self.device, rate)?);
            }
            let out = output.as_mut().unwrap();
            let frames_before = out.frames;
            let mut mouth = Mouth::new(rate, out.rate);
            let cut = match &stream {
                None => {
                    let mut cut = None;
                    // A tenth of a second at a time, so a stop or a pause is not kept waiting.
                    for chunk in clip.chunks(VOICE_RATE as usize / 10) {
                        if let Some(command) = self.cut_short() {
                            cut = Some(command);
                            break;
                        }
                        mouth.say(out, chunk)?;
                    }
                    cut
                }
                Some((chunks, _)) => {
                    let (cut, samples) = self.stream(rate, chunks, out, &mut mouth)?;
                    played.set(samples);
                    // What the card still holds plays out on its own; say how long that is.
                    let left = out.pcm.delay().map_or(0, |frames| frames.max(0) as u64);
                    left_ms.set(left * 1000 / u64::from(out.rate.max(1)));
                    cut
                }
            };
            if cut.is_some() {
                let _ = out.pcm.drop();
                let _ = out.pcm.prepare();
            }
            out.frames = frames_before;
            Ok(cut)
        })();
        self.shared.voice.store(false, Ordering::Release);
        if let Some((chunks, ended)) = stream {
            drop(chunks);
            let end = match &result {
                Ok(None) => StreamEnd::Played {
                    samples: played.get(),
                    left_ms: left_ms.get(),
                },
                Ok(Some(command)) => StreamEnd::Cut(cut_reason(command)),
                Err(e) => StreamEnd::Failed(e.clone()),
            };
            let seconds = played.get() as f64 / f64::from(rate);
            let how = match &end {
                StreamEnd::Played { .. } => String::new(),
                StreamEnd::Cut(why) => format!(", cut short: {why}"),
                StreamEnd::Failed(e) => format!(", failed: {e}"),
            };
            eprintln!("voice: stream at {rate} Hz, {seconds:.1} s{how}");
            let _ = ended.send(end);
        }
        result.unwrap_or_else(|e| {
            eprintln!("voice: {e}");
            *output = None;
            None
        })
    }

    /// A command that ends speech early (stop, another track, pause, hush); anything else that
    /// came meanwhile is dropped.
    fn cut_short(&self) -> Option<Command> {
        match self.receiver.try_recv() {
            Ok(c @ (Command::Stop | Command::Play(..) | Command::Pause | Command::Hush)) => Some(c),
            Ok(_) | Err(std_mpsc::TryRecvError::Empty) => None,
            Err(std_mpsc::TryRecvError::Disconnected) => Some(Command::Stop),
        }
    }

    /// Plays a `VOICESTREAM` as it arrives: a short prebuffer first, then each chunk as soon as
    /// it is there. While the sender is slow the card gets silence only once its buffer runs
    /// low, so speech that keeps up is not delayed. Ends when the sender is gone, after
    /// `STREAM_IDLE` without speech, or with the command that cut it short.
    fn stream(
        &self,
        rate: u32,
        chunks: &std_mpsc::Receiver<Vec<i16>>,
        out: &mut Output,
        mouth: &mut Mouth,
    ) -> Result<(Option<Command>, u64), String> {
        const TICK: Duration = Duration::from_millis(10);
        let prebuffer = (u64::from(rate) * STREAM_PREBUFFER_MS / 1000) as usize;
        let low = (u64::from(out.rate) * STREAM_LOW_MS / 1000) as alsa::pcm::Frames;
        let silence = vec![0i16; (u64::from(rate) * TICK.as_millis() as u64 / 1000) as usize];
        let mut waiting: std::collections::VecDeque<Vec<i16>> = std::collections::VecDeque::new();
        let (mut buffered, mut started, mut ended) = (0usize, false, false);
        let mut last_speech = Instant::now();
        let mut played = 0u64;
        loop {
            if let Some(command) = self.cut_short() {
                return Ok((Some(command), played));
            }
            match chunks.recv_timeout(TICK) {
                Ok(chunk) if !chunk.is_empty() => {
                    buffered += chunk.len();
                    waiting.push_back(chunk);
                    last_speech = Instant::now();
                }
                Ok(_) | Err(std_mpsc::RecvTimeoutError::Timeout) => {}
                Err(std_mpsc::RecvTimeoutError::Disconnected) => ended = true,
            }
            let idle = last_speech.elapsed() >= STREAM_IDLE;
            if !started {
                if buffered >= prebuffer || (ended && buffered > 0) {
                    started = true;
                } else if ended || idle {
                    return Ok((None, played));
                } else {
                    continue;
                }
            }
            if let Some(chunk) = waiting.pop_front() {
                mouth.say(out, &chunk)?;
                played += chunk.len() as u64;
            } else if ended || idle {
                // What is still in the card's buffer plays out on its own.
                return Ok((None, played));
            } else if out.pcm.delay().map_or(true, |left| left < low) {
                mouth.say(out, &silence)?;
            }
        }
    }

    /// Waits out a pause; returns what to do next if playback does not simply continue.
    fn paused(&self, output: &mut Option<Output>, skip_us: &mut u64) -> Option<Outcome> {
        if let Some(out) = output.as_ref() {
            let _ = out.pcm.drop();
        }
        self.shared.state.store(PAUSED, Ordering::Release);
        loop {
            let mut command = self.receiver.recv();
            if let Ok(Command::Voice(speech)) = command {
                if let Some(out) = output.as_ref() {
                    let _ = out.pcm.prepare();
                }
                let cut = self.voice(speech, output);
                // The music stays paused: let the end of the message play, then stop the device.
                if let Some(out) = output.as_ref() {
                    if cut.is_none() {
                        let _ = out.pcm.drain();
                    }
                    let _ = out.pcm.drop();
                }
                match cut {
                    Some(c) => command = Ok(c),
                    None => continue,
                }
            }
            match command {
                Ok(Command::Resume) => {
                    if let Some(out) = output.as_ref() {
                        let _ = out.pcm.prepare();
                    }
                    self.shared.state.store(PLAYING, Ordering::Release);
                    return None;
                }
                Ok(Command::Play(g, s, from)) => return Some(Outcome::Replace(g, s, from)),
                Ok(Command::Skip(ms)) => *skip_us += ms * 1000,
                Ok(Command::Stop) | Err(_) => return Some(Outcome::Stopped),
                Ok(Command::Pause | Command::Voice(_) | Command::Hush) => {}
            }
        }
    }

    fn track(
        &self,
        generation: u64,
        source: ChannelSource,
        from_ms: u64,
        output: &mut Option<Output>,
    ) -> Result<Outcome, String> {
        let (mut demux, mut decoder) = Demux::open(source)?;
        // Audio still to drop before playing (a seek), and audio dropped so far, in µs.
        let mut skip_us = from_ms * 1000;
        let mut skipped_us: u64 = 0;
        self.shared.position_ms.store(from_ms, Ordering::Relaxed);
        if let Some(out) = output.as_mut() {
            out.frames = 0; // the position counts from this track's start
        }
        let mut fade = FadeIn::new();
        let mut gain = Gain::new();
        let mut stereo: Vec<i16> = Vec::new();
        let mut resampled: Vec<i16> = Vec::new();
        let mut samples: Option<SampleBuffer<i16>> = None;
        loop {
            let mut command = self.receiver.try_recv();
            if let Ok(Command::Voice(speech)) = command {
                // The music stops at once (as for a pause) and goes on after the message.
                if let Some(out) = output.as_ref() {
                    let _ = out.pcm.drop();
                    let _ = out.pcm.prepare();
                }
                command = self
                    .voice(speech, output)
                    .ok_or(std_mpsc::TryRecvError::Empty);
                fade = FadeIn::new();
            }
            match command {
                Ok(Command::Stop) => return Ok(Outcome::Stopped),
                Ok(Command::Play(g, s, from)) => return Ok(Outcome::Replace(g, s, from)),
                Ok(Command::Skip(ms)) => skip_us += ms * 1000,
                Ok(Command::Pause) => {
                    if let Some(outcome) = self.paused(output, &mut skip_us) {
                        return Ok(outcome);
                    }
                    fade = FadeIn::new();
                }
                Ok(Command::Resume | Command::Voice(_) | Command::Hush)
                | Err(std_mpsc::TryRecvError::Empty) => {}
                Err(std_mpsc::TryRecvError::Disconnected) => return Ok(Outcome::Stopped),
            }
            let Some(packet) = demux.next()? else {
                break;
            };
            let decoded = match decoder.decode(&packet) {
                Ok(d) => d,
                Err(DecodeError::DecodeError(_)) => continue,
                Err(e) => return Err(format!("decode: {e}")),
            };
            let spec = *decoded.spec();
            if skip_us > 0 {
                let us = frames_to_us(decoded.frames() as u64, spec.rate);
                skip_us = skip_us.saturating_sub(us);
                skipped_us += us;
                let played_ms = output.as_ref().map_or(0, |o| o.frames * 1000 / u64::from(o.rate));
                self.shared.position_ms.store(skipped_us / 1000 + played_ms, Ordering::Relaxed);
                continue;
            }
            let buffer =
                samples.get_or_insert_with(|| SampleBuffer::new(decoded.capacity() as u64, spec));
            buffer.copy_interleaved_ref(decoded);
            to_stereo(buffer.samples(), spec.channels.count().max(1), &mut stereo);
            // Another rate: keep the open device (closing and reopening it clicks on Mini 1)
            // and convert this track to the device's rate instead.
            if let Some(o) = output.as_mut().filter(|o| o.track_rate != spec.rate) {
                eprintln!("player: track at {} Hz, device stays at {} Hz", spec.rate, o.rate);
                o.track_rate = spec.rate;
                o.resampler = (o.rate != spec.rate).then(|| Resampler::new(spec.rate, o.rate));
            }
            if output.is_none() {
                *output = Some(Output::open(&self.device, spec.rate)?);
            }
            let out = output.as_mut().unwrap();
            let data: &mut [i16] = match out.resampler.as_mut() {
                Some(resampler) => {
                    resampled.clear();
                    resampler.process(&stereo, &mut resampled);
                    &mut resampled
                }
                None => &mut stereo,
            };
            gain.apply_i16(data, self.ducking.active());
            fade.apply(data, out.rate);
            out.write(data)?;
            if self.shared.state.swap(PLAYING, Ordering::AcqRel) == IDLE {
                let _ = self.events.send(Event::Started(generation));
            }
            self.shared.position_ms.store(
                skipped_us / 1000 + out.frames * 1000 / u64::from(out.rate),
                Ordering::Relaxed,
            );
        }
        // No drain: the device stays open for the next track (see `between_tracks`).
        Ok(Outcome::Ended)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn tracks_fade_in_from_silence() {
        let mut fade = FadeIn::new();
        // 20 ms at 1 kHz is 20 frames; feed 30 stereo frames of full scale.
        let mut data = [i16::MAX; 30 * CHANNELS];
        fade.apply(&mut data[..10 * CHANNELS], 1000);
        fade.apply(&mut data[10 * CHANNELS..], 1000);
        assert_eq!(data[0], 0);
        assert!(data[10 * CHANNELS] > data[5 * CHANNELS] && data[10 * CHANNELS] < i16::MAX);
        assert_eq!(&data[20 * CHANNELS..], &[i16::MAX; 10 * CHANNELS][..]);
    }
    #[test]
    fn hls_playlists_yield_absolute_init_and_segment_urls() {
        let playlist = "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-MAP:URI=\"init.mp4?sig=1\"\n#EXTINF:10,\ndata000.m4s?sig=1\n#EXTINF:10,\nhttps://cdn/x/data001.m4s\n#EXT-X-ENDLIST\n";
        let (init, segments) = playlist_parts(playlist, "https://cdn/base/");
        assert_eq!(init.as_deref(), Some("https://cdn/base/init.mp4?sig=1"));
        assert_eq!(
            segments,
            ["https://cdn/base/data000.m4s?sig=1", "https://cdn/x/data001.m4s"]
        );
        assert_eq!(playlist_parts("#EXTM3U\nseg.mp3\n", "b/").0, None);
    }
    #[test]
    fn skip_durations_do_not_drift() {
        assert_eq!(frames_to_us(44_100, 44_100), 1_000_000);
        // 20 s of AAC frames (1024 samples) adds up to 20 s within one frame.
        let frames = 20 * 44_100 / 1024;
        let total: u64 = (0..frames).map(|_| frames_to_us(1024, 44_100)).sum();
        assert!(20_000_000 - total < 24_000, "{total}");
        assert_eq!(frames_to_us(1, 0), 1_000_000);
    }
    #[test]
    fn voice_files_come_only_from_their_folder_and_are_deleted() {
        let dir = std::env::temp_dir().join(format!("soundiya-voice-test-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let shared = Shared {
            state: AtomicU8::new(IDLE),
            position_ms: AtomicU64::new(0),
            generation: AtomicU64::new(0),
            voice: AtomicBool::new(false),
        };
        let (commands, receiver) = std_mpsc::channel();
        let file = |name: &str, bytes: &[u8]| {
            let path = dir.join(name);
            fs::write(&path, bytes).unwrap();
            path.to_str().unwrap().to_owned()
        };
        let play = |path: &str| play_file_in(&dir, path, &commands, &shared);

        // Outside the folder, odd names and links are refused and left alone.
        let outside = std::env::temp_dir().join(format!("soundiya-outside-{}.pcm", std::process::id()));
        fs::write(&outside, [0u8; 4]).unwrap();
        assert!(play(outside.to_str().unwrap()).is_err());
        assert!(outside.exists());
        let link = dir.join("link.pcm");
        let _ = fs::remove_file(&link);
        std::os::unix::fs::symlink(&outside, &link).unwrap();
        assert!(play(link.to_str().unwrap()).is_err());
        assert!(outside.exists());
        let _ = fs::remove_file(&link);
        fs::remove_file(&outside).unwrap();
        for name in ["x.wav", ".x.pcm", "a b.pcm"] {
            let path = file(name, &[0, 0]);
            assert!(play(&path).is_err(), "{name}");
            let _ = fs::remove_file(&path);
        }
        assert!(play(&format!("{}/../x.pcm", dir.display())).is_err());

        // Wrong sizes are refused, and the file still goes.
        let odd = file("odd.pcm", &[1, 2, 3]);
        assert!(play(&odd).is_err());
        assert!(!Path::new(&odd).exists());
        assert!(!shared.voice.load(Ordering::Acquire));

        // A good one: samples to the player, file deleted, busy until the player is done.
        let good = file("v1.pcm", &[1, 0, 0xff, 0xff, 0, 0x80]);
        assert_eq!(play(&good).unwrap(), "voice 0.0 s");
        assert!(!Path::new(&good).exists());
        match receiver.try_recv() {
            Ok(Command::Voice(Speech::Clip(samples))) => assert_eq!(samples, [1, -1, i16::MIN]),
            _ => panic!("no voice command"),
        }
        let second = file("v2.pcm", &[0, 0]);
        assert!(play(&second).unwrap_err().contains("another message"));
        assert!(!Path::new(&second).exists());
        // A stream waits its turn as well.
        assert!(stream_in(24_000, &commands, &shared).err().unwrap().contains("another message"));
        shared.voice.store(false, Ordering::Release);
        let _ = fs::remove_dir_all(&dir);
    }
    /// The whole path of a stream through the audio thread, on ALSA's "null" device (skipped
    /// where the build machine has no ALSA configuration).
    #[test]
    fn a_voice_stream_plays_through_the_audio_thread_and_frees_the_speaker() {
        if PCM::new("null", Direction::Playback, false).is_err() {
            eprintln!("no ALSA null device here; skipped");
            return;
        }
        let (player, _events) = Player::spawn("null".into(), Arc::new(Ducking::new()));
        let voice = player.voice_handle();
        let wait_free = || {
            let started = Instant::now();
            while player.shared.voice.load(Ordering::Acquire) {
                assert!(started.elapsed() < Duration::from_secs(5), "the speaker stays busy");
                std::thread::sleep(Duration::from_millis(5));
            }
        };
        // Arrives in pieces, with a pause in the middle, and ends when the sender goes.
        let (chunks, mut outcome) = voice.stream(24_000).unwrap();
        for _ in 0..3 {
            chunks.send(vec![1000; 2_400]).unwrap();
        }
        std::thread::sleep(Duration::from_millis(60));
        chunks.send(vec![-1000; 2_400]).unwrap();
        drop(chunks);
        wait_free();
        let end = outcome.try_recv().expect("it says how it ended");
        assert!(
            matches!(end, StreamEnd::Played { samples: 9_600, .. }),
            "it played out: {end:?}"
        );
        // A stream that never sends anything ends too, and the next one may start.
        let (silent, _) = voice.stream(16_000).unwrap();
        drop(silent);
        wait_free();
        // Alice starts listening: the speech stops at once and the speaker is free.
        let (chunks, mut outcome) = voice.stream(16_000).unwrap();
        chunks.send(vec![0; 16_000]).unwrap();
        player.hush();
        wait_free();
        assert_eq!(outcome.try_recv(), Ok(StreamEnd::Cut("Alice is listening")));
        let started = Instant::now();
        while chunks.send(vec![0; 1_600]).is_ok() {
            assert!(started.elapsed() < Duration::from_secs(5), "never hushed");
            std::thread::sleep(Duration::from_millis(5));
        }
        // Nothing to hush: nothing happens.
        player.hush();
        // A stop cuts it short: the sender is refused from then on.
        let (chunks, _) = voice.stream(16_000).unwrap();
        chunks.send(vec![0; 1_600]).unwrap();
        player.stop();
        wait_free();
        let started = Instant::now();
        loop {
            if chunks.send(vec![0; 1_600]).is_err() {
                break;
            }
            assert!(started.elapsed() < Duration::from_secs(5), "never cut short");
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    #[test]
    fn speech_falls_back_to_a_rate_the_card_takes_and_remembers_it() {
        let card = |takes: u32, tried: &mut Vec<u32>, r: u32| {
            tried.push(r);
            if r == takes {
                Ok(r)
            } else {
                Err(format!("audio device default: snd_pcm_hw_params {r} refused"))
            }
        };
        let mut tried = Vec::new();
        let opened = first_rate(24_000, &[], |r| card(44_100, &mut tried, r));
        assert_eq!(opened, Ok((44_100, vec![24_000, 48_000])));
        assert_eq!(tried, [24_000, 48_000, 44_100]);
        // Rates refused before are passed over: the speech opens at once.
        let mut tried = Vec::new();
        let opened = first_rate(24_000, &[24_000, 48_000], |r| card(44_100, &mut tried, r));
        assert_eq!(opened, Ok((44_100, vec![])));
        assert_eq!(tried, [44_100]);
        // Its own rate first, never twice; a card that takes nothing is remembered for nothing.
        let mut tried = Vec::new();
        let opened = first_rate(16_000, &[], |r| {
            tried.push(r);
            Err::<u32, _>(format!("{r} refused"))
        });
        assert_eq!(opened, Err("16000 refused".into()));
        assert_eq!(tried, [16_000, 48_000, 44_100]);
        // Everything refused before: all are tried again rather than none.
        let mut tried = Vec::new();
        let all = [24_000, 48_000, 44_100, 16_000];
        let opened = first_rate(24_000, &all, |r| card(16_000, &mut tried, r));
        assert_eq!(opened, Ok((16_000, vec![24_000, 48_000, 44_100])));
        // A busy card (no parameter refusal) is not remembered as refusing.
        let opened = first_rate(24_000, &[], |r| {
            if r == 48_000 { Ok(r) } else { Err("audio device default: Device or resource busy".to_owned()) }
        });
        assert_eq!(opened, Ok((48_000, vec![])));
    }
    /// A card that cannot be opened at all: the stream fails, says why, and frees the speaker.
    #[test]
    fn a_voice_stream_on_a_missing_card_fails_and_says_why() {
        let (player, _events) = Player::spawn("no-such-card".into(), Arc::new(Ducking::new()));
        let (chunks, mut outcome) = player.voice_handle().stream(24_000).unwrap();
        let started = Instant::now();
        while chunks.send(vec![0; 2_400]).is_ok() {
            assert!(started.elapsed() < Duration::from_secs(5), "never refused");
            std::thread::sleep(Duration::from_millis(5));
        }
        while player.shared.voice.load(Ordering::Acquire) {
            assert!(started.elapsed() < Duration::from_secs(5), "the speaker stays busy");
            std::thread::sleep(Duration::from_millis(5));
        }
        let Ok(StreamEnd::Failed(why)) = outcome.try_recv() else {
            panic!("no failure reported");
        };
        assert!(why.starts_with("audio device no-such-card"), "{why}");
    }
    #[test]
    fn a_voice_stream_needs_a_sane_rate_and_a_free_speaker() {
        let shared = Shared {
            state: AtomicU8::new(IDLE),
            position_ms: AtomicU64::new(0),
            generation: AtomicU64::new(0),
            voice: AtomicBool::new(false),
        };
        let (commands, receiver) = std_mpsc::channel();
        for rate in [0, 7_999, 48_001, u32::MAX] {
            assert!(stream_in(rate, &commands, &shared).is_err(), "{rate}");
            assert!(!shared.voice.load(Ordering::Acquire));
        }
        let (sender, _outcome) = stream_in(24_000, &commands, &shared).unwrap();
        assert!(shared.voice.load(Ordering::Acquire));
        let Ok(Command::Voice(Speech::Stream { rate, chunks, .. })) = receiver.try_recv() else {
            panic!("no stream command");
        };
        assert_eq!(rate, 24_000);
        sender.send(vec![1, 2, 3]).unwrap();
        assert_eq!(chunks.recv().unwrap(), [1, 2, 3]);
        // The audio thread let it go: the sender learns at once.
        drop(chunks);
        assert!(sender.send(vec![4]).is_err());
        // No audio thread at all: refused, and the speaker stays free.
        shared.voice.store(false, Ordering::Release);
        drop(receiver);
        assert!(stream_in(24_000, &commands, &shared).is_err());
        assert!(!shared.voice.load(Ordering::Acquire));
    }
    #[test]
    fn channel_layouts_become_stereo() {
        let mut out = Vec::new();
        to_stereo(&[1, 2, 3], 1, &mut out);
        assert_eq!(out, [1, 1, 2, 2, 3, 3]);
        to_stereo(&[1, 2, 3, 4], 2, &mut out);
        assert_eq!(out, [1, 2, 3, 4]);
        to_stereo(&[1, 2, 9, 3, 4, 9], 3, &mut out);
        assert_eq!(out, [1, 2, 3, 4]);
    }
    #[test]
    fn resampling_scales_length_and_is_independent_of_chunking() {
        let input: Vec<i16> = (0..4800).flat_map(|i| [i as i16, -(i as i16)]).collect();
        let mut whole = Vec::new();
        Resampler::new(48_000, 44_100).process(&input, &mut whole);
        let expected = 4800.0 * 44_100.0 / 48_000.0;
        assert!((whole.len() as f64 / 2.0 - expected).abs() < 3.0);
        let mut split = Vec::new();
        let mut resampler = Resampler::new(48_000, 44_100);
        for chunk in input.chunks(2 * 576) {
            resampler.process(chunk, &mut split);
        }
        let common = whole.len().min(split.len());
        assert!(common > 4000);
        // Float rounding may differ by one step at chunk edges, never more.
        assert!(
            whole[..common - 4]
                .iter()
                .zip(&split[..common - 4])
                .all(|(a, b)| (i32::from(*a) - i32::from(*b)).abs() <= 1)
        );
    }
}

#[cfg(test)]
mod ranged_tests {
    use super::*;
    use crate::soundcloud::{Codec, Stream};
    use std::sync::Mutex;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// A media server like YouTube's: `Range: bytes=a-b` answered with 206, ranges over
    /// `largest` refused (403), the ranges asked for kept; with `cut` the second answer breaks
    /// off halfway.
    async fn server(data: Vec<u8>, cut: bool) -> (String, Arc<Mutex<Vec<(u64, u64)>>>) {
        server_limited(data, cut, u64::MAX).await
    }
    async fn server_limited(
        data: Vec<u8>,
        cut: bool,
        largest: u64,
    ) -> (String, Arc<Mutex<Vec<(u64, u64)>>>) {
        server_worn(data, cut, largest, u64::MAX).await
    }
    /// The same, its first link (`id=1`) worn out from byte `worn` on: refused (403) whatever
    /// the range, as YouTube's after a minute or so; other links (`id=2`) take it all.
    async fn server_worn(
        data: Vec<u8>,
        cut: bool,
        largest: u64,
        worn: u64,
    ) -> (String, Arc<Mutex<Vec<(u64, u64)>>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let asked = Arc::new(Mutex::new(Vec::new()));
        let (data, seen) = (Arc::new(data), asked.clone());
        tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else { return };
                let (data, seen) = (data.clone(), seen.clone());
                tokio::spawn(async move {
                    let mut head = Vec::new();
                    let mut byte = [0u8; 1];
                    while !head.ends_with(b"\r\n\r\n") {
                        if socket.read(&mut byte).await.unwrap_or(0) == 0 {
                            return;
                        }
                        head.push(byte[0]);
                    }
                    let line = String::from_utf8_lossy(&head).to_lowercase();
                    let range = line.lines().find_map(|l| l.strip_prefix("range: bytes="));
                    let (a, b) = range
                        .and_then(|r| r.split_once('-'))
                        .map(|(a, b)| (a.parse::<u64>().unwrap(), b.parse::<u64>().unwrap()))
                        .unwrap();
                    let count = {
                        let mut seen = seen.lock().unwrap();
                        seen.push((a, b));
                        seen.len()
                    };
                    // Past `worn`, the first link is refused; so is any other, unless it comes with
                    // the User-Agent of the player that gave it.
                    let first_link = line.lines().next().is_some_and(|l| l.contains("id=1 "));
                    let its_agent = line.contains("user-agent: another player");
                    if b - a + 1 > largest || (a >= worn && (first_link || !its_agent)) {
                        // A link of Yandex's that has run out is "gone".
                        let gone = line.lines().next().is_some_and(|l| l.contains("gone=1"));
                        let status = if gone { "410 Gone" } else { "403 Forbidden" };
                        let head = format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                        let _ = socket.write_all(head.as_bytes()).await;
                        return;
                    }
                    if a >= data.len() as u64 {
                        let _ = socket.write_all(b"HTTP/1.1 416 Range Not Satisfiable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").await;
                        return;
                    }
                    let end = (b as usize + 1).min(data.len());
                    let body = &data[(a as usize).min(end)..end];
                    let head = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {a}-{}/{}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        end.max(1) - 1,
                        data.len(),
                        body.len()
                    );
                    let _ = socket.write_all(head.as_bytes()).await;
                    let sent = if cut && count == 2 { &body[..body.len() / 2] } else { body };
                    let _ = socket.write_all(sent).await;
                });
            }
        });
        (format!("http://{address}/videoplayback?id=1"), asked)
    }

    async fn download(url: &str, length: u64) -> Result<Vec<u8>, String> {
        download_relinked(url, length, None).await
    }
    async fn download_relinked(
        url: &str,
        length: u64,
        relink: Option<Relink>,
    ) -> Result<Vec<u8>, String> {
        download_as(None, url, length, relink).await
    }
    async fn download_as(
        agent: Option<&'static str>,
        url: &str,
        length: u64,
        relink: Option<Relink>,
    ) -> Result<Vec<u8>, String> {
        let (sender, mut receiver) = mpsc::channel(1024);
        let http = reqwest::Client::new();
        let url = url.to_owned();
        let task = tokio::spawn(async move {
            fetch_ranged(&http, &url, agent, length, &sender, relink.as_ref()).await
        });
        let mut got = Vec::new();
        while let Some(bytes) = receiver.recv().await {
            got.extend_from_slice(&bytes.unwrap());
        }
        task.await.unwrap().map(|()| got)
    }

    #[tokio::test]
    async fn a_file_comes_in_ranges_each_going_on_where_the_last_stopped() {
        let data: Vec<u8> = (0..(5 << 20) + 12_345).map(|i: u32| (i % 251) as u8).collect();
        let (url, asked) = server(data.clone(), false).await;
        assert_eq!(download(&url, data.len() as u64).await.unwrap(), data);
        let first_end = FIRST_RANGE - 1;
        assert_eq!(asked.lock().unwrap()[0], (0, first_end));
        assert_eq!(asked.lock().unwrap()[1], (FIRST_RANGE, FIRST_RANGE + NEXT_RANGE - 1));
        assert_eq!(asked.lock().unwrap().last().unwrap().1, data.len() as u64 - 1);
        // A range cut off midway is asked for again from where it stopped.
        let (url, asked) = server(data.clone(), true).await;
        assert_eq!(download(&url, data.len() as u64).await.unwrap(), data);
        let asked = asked.lock().unwrap().clone();
        assert_eq!(asked[2].0, FIRST_RANGE + NEXT_RANGE / 2, "{asked:?}");
        // The length unknown: a short range is the end.
        let (url, _) = server(data.clone(), false).await;
        assert_eq!(download(&url, 0).await.unwrap(), data);
        // Or, when the last range was a full one, the server's word that there is no more.
        let even = data[..(FIRST_RANGE + 2 * NEXT_RANGE) as usize].to_vec();
        let (url, asked) = server(even.clone(), false).await;
        assert_eq!(download(&url, 0).await.unwrap(), even);
        assert_eq!(asked.lock().unwrap().len(), 4);
        // Ranges refused as too large are halved until they are taken.
        let (url, asked) = server_limited(data.clone(), false, 70_000).await;
        assert_eq!(download(&url, data.len() as u64).await.unwrap(), data);
        let asked = asked.lock().unwrap().clone();
        assert!(asked.iter().skip(3).all(|(a, b)| b - a + 1 == MIN_RANGE || *b == data.len() as u64 - 1), "{asked:?}");
        // Refused even at the smallest: a clear error.
        let (url, _) = server_limited(data.clone(), false, 1000).await;
        assert_eq!(download(&url, data.len() as u64).await.unwrap_err(), "audio download: HTTP 403 Forbidden");
    }

    #[tokio::test]
    async fn a_link_refused_midway_goes_on_with_a_new_one_from_there() {
        let data: Vec<u8> = (0..(3 << 20) + 777).map(|i: u32| (i % 253) as u8).collect();
        let length = data.len() as u64;
        let (url, asked) = server_worn(data.clone(), false, u64::MAX, 1 << 20).await;
        let fresh = url.replace("id=1", "id=2");
        let links = Arc::new(Mutex::new(0));
        let counted = links.clone();
        let relink: Relink = Arc::new(move || {
            let (fresh, counted) = (fresh.clone(), counted.clone());
            Box::pin(async move {
                *counted.lock().unwrap() += 1;
                Ok(Fresh { url: fresh, length, agent: Some("another player"), via: "test" })
            })
        });
        assert_eq!(
            download_relinked(&url, length, Some(relink)).await.unwrap(),
            data
        );
        assert_eq!(*links.lock().unwrap(), 1, "one new link");
        let asked = asked.lock().unwrap().clone();
        // Refused at the first range past 1 MB (halved down to the smallest), then the same
        // place again with the new link.
        let refused_at = asked
            .iter()
            .map(|&(a, _)| a)
            .find(|&a| a >= 1 << 20)
            .unwrap();
        let there = asked.iter().filter(|&&(a, _)| a == refused_at).count();
        assert_eq!(there, 4, "went on from where it was refused: {asked:?}");
        // Without a way to a new link, or with one to another file: the refusal, as before.
        assert_eq!(
            download(&url, length).await.unwrap_err(),
            "audio download: HTTP 403 Forbidden"
        );
        let other: Relink = Arc::new(move || {
            Box::pin(async move { Ok(Fresh { url: "http://x/".to_owned(), length: 5, agent: None, via: "test" }) })
        });
        let e = download_relinked(&url, length, Some(other))
            .await
            .unwrap_err();
        assert!(e.ends_with("the new link is another file"), "{e}");
        // New links that bring nothing are given up after two.
        let (worn, _) = server_worn(data.clone(), false, u64::MAX, 1 << 20).await;
        let same = worn.clone();
        let useless: Relink = Arc::new(move || {
            let same = same.clone();
            Box::pin(async move { Ok(Fresh { url: same, length, agent: None, via: "test" }) })
        });
        assert_eq!(
            download_relinked(&worn, length, Some(useless))
                .await
                .unwrap_err(),
            "audio download: HTTP 403 Forbidden"
        );
    }

    #[tokio::test]
    async fn a_link_is_read_as_the_player_that_gave_it_from_the_first_byte() {
        let data: Vec<u8> = (0..(1 << 20) + 99).map(|i: u32| (i % 249) as u8).collect();
        let length = data.len() as u64;
        // This link is refused from the start to anyone but its own player.
        let (url, _) = server_worn(data.clone(), false, u64::MAX, 0).await;
        let url = url.replace("id=1", "id=2");
        assert_eq!(download_as(Some("another player"), &url, length, None).await.unwrap(), data);
        assert!(download(&url, length).await.is_err());
    }

    /// The whole way YouTube audio goes: ranges of a DASH-style AAC file (ftyp, moov, sidx,
    /// moof/mdat…, as itag 140), through the fMP4 reader into the AAC decoder.
    /// Yandex Music: the length is not known, and a link that has run out is "gone" (410).
    #[tokio::test]
    async fn a_file_of_unknown_length_goes_on_with_a_new_link_when_the_old_is_gone() {
        let data: Vec<u8> = (0..(2 << 20) + 99).map(|i: u32| (i % 249) as u8).collect();
        let (url, _) = server_worn(data.clone(), false, u64::MAX, 1 << 20).await;
        let url = url.replace("?id=1", "?gone=1&id=1");
        let fresh = url.replace("id=1", "id=2");
        let relink: Relink = Arc::new(move || {
            let url = fresh.clone();
            Box::pin(async move { Ok(Fresh { url, length: 0, agent: Some("another player"), via: "test" }) })
        });
        assert_eq!(download_relinked(&url, 0, Some(relink)).await.unwrap(), data);
    }

    /// An MP3 with a tag before the music: a cover in it may hold what looks like a frame.
    #[tokio::test]
    async fn an_mp3_with_a_tag_in_ranges_decodes() {
        let tag: Vec<u8> = [0xff, 0xfb, 0x90, 0x00, 0x11, 0x22].repeat(5_000);
        let size = tag.len() as u32;
        let mut data = b"ID3\x03\x00\x00".to_vec();
        data.extend([21, 14, 7, 0].map(|shift| (size >> shift & 0x7f) as u8));
        // One frame, "PRIV", over the whole tag.
        data.extend(b"PRIV");
        data.extend((size - 10).to_be_bytes());
        data.extend([0, 0]);
        data.extend(&tag[10..]);
        // Silence: 128 kbit/s, 44.1 kHz, stereo; 417 bytes and 1152 samples a frame.
        let mut frame = vec![0xff, 0xfb, 0x90, 0x00];
        frame.resize(417, 0);
        data.extend(frame.repeat(120));
        let (url, _) = server(data, false).await;
        let stream = Stream { url, hls: false, codec: Codec::Mp3, ranged: Some(0), agent: None };
        let (rate, frames) = probe(reqwest::Client::new(), stream).await.unwrap();
        assert_eq!(rate, 44_100);
        assert!(frames >= 88_200, "{frames}");
    }

    #[tokio::test]
    async fn youtube_style_aac_in_fragmented_mp4_decodes() {
        let dir = std::env::temp_dir().join(format!("dash-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("a.m4a");
        let made = std::process::Command::new("ffmpeg")
            .args(["-loglevel", "error", "-y", "-f", "lavfi", "-i", "sine=frequency=440:duration=20"])
            .args(["-ac", "2", "-ar", "44100", "-c:a", "aac", "-b:a", "128k", "-f", "mp4"])
            .args(["-movflags", "frag_keyframe+empty_moov+default_base_moof+global_sidx"])
            .args(["-frag_duration", "5000000"])
            .arg(&file)
            .status();
        if !made.is_ok_and(|s| s.success()) {
            eprintln!("skipped: no ffmpeg to make the test file");
            return;
        }
        let data = std::fs::read(&file).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        let (url, asked) = server(data.clone(), false).await;
        let stream = Stream {
            url,
            hls: false,
            codec: Codec::Aac,
            ranged: Some(data.len() as u64),
            agent: None,
        };
        let (rate, frames) = probe(reqwest::Client::new(), stream).await.unwrap();
        assert_eq!(rate, 44_100);
        assert!(frames >= 88_200, "{frames}");
        assert!(!asked.lock().unwrap().is_empty());
    }
}
