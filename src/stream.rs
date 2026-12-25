//! `sk.stream`: the live feed (`GET /v1/feed`, a WebSocket) as a stream of
//! messages that reconnects by itself (ADR-0013: the SDK handles
//! reconnects). The Python, TypeScript and Go clients' `stream` do the same,
//! rule for rule.
//!
//! ```no_run
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let sk = skewtape::Client::new()?;
//! let mut st = sk.stream(skewtape::StreamOptions {
//!     topics: vec!["trades".into()],
//!     venues: vec!["limitless".into()],
//!     ..Default::default()
//! })?;
//! while let Some(msg) = st.next().await {
//!     let msg = msg?;
//!     if msg.op == "event" && msg.kind.as_deref() == Some("trade") {
//!         println!("{} {}", msg.seq.unwrap_or_default(), msg.payload);
//!     }
//! }
//! # Ok(())
//! # }
//! ```
//!
//! It hands over the server's messages of interest: every `event` (the
//! feed's own `gap` notices included), `snapshot`, `resync`, and the `error`s
//! that leave the connection running (a topic a plan change took away, a
//! subscription replaced). It handles the rest:
//!
//! - it sends the key in the upgrade's `X-API-Key` header, subscribes, and
//!   on a reconnect subscribes again with `resume_from` set to the last seq
//!   it handed over, so the feed replays what was missed with no gap and no
//!   duplicate; before it handed over any event, it resumes from the seq the
//!   first connection's `hello` gave, or the one a close reason or a
//!   `reconnect` notice gave (`resume_from=N`) on a connection whose
//!   subscription ran, so a quiet stream misses nothing either;
//!   [`Stream::resume_from`] is that point, the value to keep;
//! - a `replay_limited` refusal is handed over, then waited out (the message
//!   names the wait) and the subscription sent again; refusals in a row
//!   count toward `max_reconnects`; `not_ready` is retried with the failure
//!   backoff;
//! - it reconnects on the codes the feed says to reconnect on (4000, 4009,
//!   1001, 1011, a dropped connection), at once on a `reconnect` notice, and
//!   after a wait that doubles from 1 s to 30 s, with jitter, when a
//!   connection fails;
//! - it pings every `heartbeat_seconds` (from `hello`, 30 by default) and
//!   reconnects when nothing comes for two of them;
//! - it holds at most [`MAX_BUFFERED`] messages not yet taken: past that it
//!   reconnects from the last seq handed over, as the server's slow-reader
//!   close would;
//! - it drops a trade it already handed over, by `(venue, tx_hash,
//!   log_index)`, as the feed repeats trades across a reconnect, and in a
//!   `trades_batch` the fills already handed over; a `trade_withdrawn` is
//!   handed over, and its identity forgotten, so the same trade sent again
//!   after it arrives;
//! - a topic a plan change took away is handed over as its error and left
//!   out of the next connection's subscription, which keeps the other
//!   topics;
//! - it ends with a [`StreamError`] on what reconnecting cannot fix: a bad
//!   key (4001, 4029, `unauthorized`, `lookup_rate_limited`), a plan
//!   without the feed or the topic (4003, `plan_no_feed`,
//!   `topic_not_in_plan` and `unknown_plan` on the first subscribe), the
//!   account's connection limit (4008, `connection_limit`; on a reconnect
//!   only after two minutes, as a moved connection can still count for 90
//!   seconds), a refused subscription (`venue_blocked`,
//!   `invalid_subscription`, `unknown_topic` on the first subscribe,
//!   `unknown_op`, `bad_message`), a message the server could not read
//!   (4400, 1009) or this client cannot read, a certificate the platform
//!   does not trust, and an upgrade refused with a 4xx other than 429.
//!
//! The connection uses the TLS the REST client uses: rustls with the
//! platform's certificate verifier. The key goes in the upgrade's
//! `X-API-Key` header, in a request the SDK writes itself (the WebSocket
//! library logs each request it sends), and is never shown by `Debug`,
//! `Display`, a log or an error. The stream runs on tokio: its connection,
//! and the dial that opens it, are tasks of the runtime it is polled on.

use std::{
    collections::{hash_map::RandomState, HashMap, VecDeque},
    fmt,
    future::Future,
    hash::{BuildHasher, Hasher},
    io,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};

use futures_util::{FutureExt, SinkExt, StreamExt};
use serde_json::{Map, Value};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf},
    net::TcpStream,
    sync::{mpsc, watch},
    task::JoinHandle,
};
use tokio_tungstenite::{
    tungstenite::{
        handshake::{client::generate_key, derive_accept_key},
        http::{HeaderValue, Uri},
        protocol::{frame::coding::CloseCode, CloseFrame, Role, WebSocketConfig},
        Message,
    },
    WebSocketStream,
};

/// The feed's path on the API host.
pub const FEED_PATH: &str = "/v1/feed";
/// Messages received and not yet taken by [`Stream::next`], at most: past
/// it the stream reconnects from the last seq it handed over.
pub const MAX_BUFFERED: usize = 10_000;
/// How many trade identities are remembered to drop a repeated trade; a
/// trade older than that many trades is not checked again.
pub const DEDUPE_TRADES: usize = 100_000;

const BACKOFF_FIRST: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(30);
/// How long a reconnect refused for the connection limit is tried again: a
/// connection that moved can count for 90 seconds.
const LIMIT_RETRY: Duration = Duration::from_secs(120);
/// The heartbeat when `hello` gives none, and before `hello` comes.
const HEARTBEAT_DEFAULT: Duration = Duration::from_secs(30);
/// How long a connection dropped unused may take to send its close frame.
const CLOSE_WAIT: Duration = Duration::from_secs(5);
/// How long opening a connection may take.
const OPEN_TIMEOUT: Duration = Duration::from_secs(10);
/// Unreadable messages are quoted up to this many characters.
const QUOTE_MAX: usize = 200;

/// A market a subscription names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MarketRef {
    /// The venue key, for example `polymarket`.
    pub venue: String,
    /// The market's id on that venue.
    pub market_id: String,
}

/// What [`crate::Client::stream`] subscribes to, and where it resumes.
#[derive(Debug, Clone, Default)]
pub struct StreamOptions {
    /// The topics; at least one (`markets`, `resolutions`, `trades`,
    /// `matched_events`, `event_spread`).
    pub topics: Vec<String>,
    /// Venue filters; none when empty.
    pub venues: Vec<String>,
    /// Market filters; none when empty.
    pub markets: Vec<MarketRef>,
    /// Matched event ids, for `event_spread` and `matched_events`; none when
    /// empty.
    pub events: Vec<String>,
    /// A seq kept earlier ([`Stream::resume_from`]): the feed replays the
    /// events after it.
    pub resume_from: Option<i64>,
    /// Failed connections in a row before the stream gives up; none by
    /// default.
    pub max_reconnects: Option<u32>,
}

/// One server message, as `docs/public/feed.md` gives it: the fields the
/// stream reads, and the whole message as JSON.
#[derive(Debug, Clone, PartialEq)]
pub struct FeedMessage {
    /// `event`, `snapshot`, `resync` or `error` (the stream reads `hello`,
    /// `subscribed`, `reconnect` and `pong` itself).
    pub op: String,
    /// An event's seq.
    pub seq: Option<i64>,
    /// An event's topic.
    pub topic: Option<String>,
    /// An event's kind, for example `trade`.
    pub kind: Option<String>,
    /// The event's venue, when it has one.
    pub venue: Option<String>,
    /// The event's market, when it has one.
    pub market_id: Option<String>,
    /// The matched event the message belongs to, when it does.
    pub event_id: Option<String>,
    /// An error's code.
    pub code: Option<String>,
    /// An error's message.
    pub message: Option<String>,
    /// The event's payload, the row in the REST API's shape; null when the
    /// message has none.
    pub payload: Value,
    /// The whole message. A `trades_batch` whose fills were partly handed
    /// over before carries the rest alone, here as in `payload`.
    pub raw: Value,
}

impl FeedMessage {
    fn from_value(raw: Value) -> Option<FeedMessage> {
        let obj = raw.as_object()?;
        let text = |k: &str| obj.get(k).and_then(Value::as_str).map(str::to_string);
        Some(FeedMessage {
            op: obj.get("op")?.as_str()?.to_string(),
            seq: obj.get("seq").and_then(Value::as_i64),
            topic: text("topic"),
            kind: text("kind"),
            venue: text("venue"),
            market_id: text("market_id"),
            event_id: text("event_id"),
            code: text("code"),
            message: text("message"),
            payload: obj.get("payload").cloned().unwrap_or(Value::Null),
            raw,
        })
    }

    fn field_str(&self, key: &str) -> Option<String> {
        self.raw
            .get(key)
            .and_then(Value::as_str)
            .map(str::to_string)
    }
}

/// Why a stream ended: [`StreamError::kind`] says what to fix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum StreamErrorKind {
    /// The key: missing, unknown or revoked, or too many failed lookups.
    Authentication,
    /// The plan: no feed, a topic it lacks, or its connection limit.
    ForbiddenPlan,
    /// The data policy blocks a venue the subscription names.
    Blocked,
    /// A subscription or message the server refused.
    InvalidRequest,
    /// The base URL, the TLS trust, or an upgrade refused with a 4xx.
    Configuration,
    /// `max_reconnects` failed connections (or refused replays) in a row.
    GaveUp,
    /// A message this client could not read.
    Unreadable,
}

/// The error a stream ends with. It never carries the key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamError {
    /// What kind of problem it is.
    pub kind: StreamErrorKind,
    /// The feed's error code, or the close code as text, when there is one.
    pub code: Option<String>,
    /// What happened.
    pub message: String,
    /// The error's documentation, when the feed gave one.
    pub docs_url: Option<String>,
    /// Where to upgrade, when a plan refused.
    pub upgrade_url: Option<String>,
}

impl StreamError {
    fn new(kind: StreamErrorKind, message: impl Into<String>) -> StreamError {
        StreamError {
            kind,
            code: None,
            message: message.into(),
            docs_url: None,
            upgrade_url: None,
        }
    }

    fn with_code(mut self, code: impl Into<String>) -> StreamError {
        self.code = Some(code.into());
        self
    }

    /// What kind of problem it is.
    pub fn kind(&self) -> StreamErrorKind {
        self.kind
    }
}

impl fmt::Display for StreamError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "skewtape: live feed: {}", self.message)
    }
}

impl std::error::Error for StreamError {}

/// The feed's WebSocket URL for an API base URL: https to wss, http to ws.
pub fn feed_url(base_url: &str) -> Result<String, StreamError> {
    let base = base_url.trim_end_matches('/');
    if let Some(rest) = base.strip_prefix("https://") {
        return Ok(format!("wss://{rest}{FEED_PATH}"));
    }
    if let Some(rest) = base.strip_prefix("http://") {
        return Ok(format!("ws://{rest}{FEED_PATH}"));
    }
    Err(StreamError::new(
        StreamErrorKind::Configuration,
        format!("base_url {base_url:?} is not http or https"),
    ))
}

/// The API key, shown by `Debug` as redacted.
#[derive(Clone)]
pub(crate) struct ApiKey(pub(crate) String);

impl fmt::Debug for ApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ApiKey(redacted)")
    }
}

/// Close codes reconnecting cannot fix; every other end reconnects.
fn fatal_close(code: u16) -> Option<StreamErrorKind> {
    match code {
        4001 | 4029 => Some(StreamErrorKind::Authentication),
        4003 | 4008 => Some(StreamErrorKind::ForbiddenPlan),
        4400 | 1009 => Some(StreamErrorKind::InvalidRequest),
        _ => None,
    }
}

/// Error codes that end the stream: the subscription cannot run as it is.
fn fatal_error(code: &str) -> Option<StreamErrorKind> {
    match code {
        "unauthorized" | "lookup_rate_limited" => Some(StreamErrorKind::Authentication),
        "plan_no_feed" | "connection_limit" => Some(StreamErrorKind::ForbiddenPlan),
        "venue_blocked" => Some(StreamErrorKind::Blocked),
        "invalid_subscription" | "unknown_op" | "bad_message" => {
            Some(StreamErrorKind::InvalidRequest)
        }
        _ => None,
    }
}

/// Error codes that end the stream when they answer a connection's first
/// subscribe: nothing runs on it. `topic_not_in_plan` later is a topic a
/// plan change took away, and the others go on.
fn first_subscribe_fatal(code: &str) -> Option<StreamErrorKind> {
    match code {
        "topic_not_in_plan" | "unknown_plan" => Some(StreamErrorKind::ForbiddenPlan),
        "unknown_topic" => Some(StreamErrorKind::InvalidRequest),
        _ => None,
    }
}

/// Error codes after which the server closes the connection: reconnect.
fn reconnect_error(code: &str) -> bool {
    matches!(code, "slow_consumer" | "connection_expired" | "internal")
}

type SleepFn = Arc<dyn Fn(Duration) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// What the tests change: the waits, the jitter, the clock, the TLS trust,
/// the buffer's bound.
#[derive(Clone)]
pub(crate) struct Hooks {
    pub(crate) sleep: Option<SleepFn>,
    pub(crate) jitter: Arc<dyn Fn() -> f64 + Send + Sync>,
    pub(crate) now: Arc<dyn Fn() -> Instant + Send + Sync>,
    pub(crate) tls: Option<Arc<rustls::ClientConfig>>,
    pub(crate) max_buffered: usize,
    pub(crate) open_timeout: Duration,
    pub(crate) heartbeat: Duration,
}

impl Default for Hooks {
    fn default() -> Hooks {
        Hooks {
            sleep: None,
            jitter: Arc::new(jitter),
            now: Arc::new(Instant::now),
            tls: None,
            max_buffered: MAX_BUFFERED,
            open_timeout: OPEN_TIMEOUT,
            heartbeat: HEARTBEAT_DEFAULT,
        }
    }
}

/// A number in [0, 1), from the standard library's random hash keys.
fn jitter() -> f64 {
    static COUNT: AtomicU64 = AtomicU64::new(0);
    let mut h = RandomState::new().build_hasher();
    h.write_u64(COUNT.fetch_add(1, Ordering::Relaxed));
    (h.finish() >> 11) as f64 / (1u64 << 53) as f64
}

/// Ends a stream from another task: a wait in progress ends at once, and
/// the stream's next call returns `None`.
#[derive(Debug, Clone)]
pub struct StreamCloser {
    closed: watch::Sender<bool>,
}

impl StreamCloser {
    /// Ends the stream.
    pub fn close(&self) {
        self.closed.send_replace(true);
    }
}

/// What one connection's task hands the stream.
enum Item {
    Msg(Box<FeedMessage>),
    Unreadable(String),
    Closed {
        code: Option<u16>,
        reason: String,
    },
    /// Silent too long: why.
    Stale(&'static str),
    Overflow,
}

/// One connection: its task's messages, the messages for it to send, and
/// the session's state.
struct Conn {
    items: mpsc::UnboundedReceiver<Item>,
    out: mpsc::UnboundedSender<Message>,
    queued: Arc<AtomicUsize>,
    task: JoinHandle<()>,
    /// Whether this connection's subscription ran.
    subscribed: bool,
    /// Whether this connection's first subscribe went.
    sent: bool,
}

impl Conn {
    /// Closes the connection with a close frame; the task ends once it has
    /// sent it, or at once when it has ended already.
    fn close(self, reason: &str) {
        let frame = CloseFrame {
            code: CloseCode::Normal,
            reason: reason.to_string().into(),
        };
        if self.out.send(Message::Close(Some(frame))).is_err() {
            self.task.abort();
        }
    }
}

/// A wait the stream is in, kept across calls: a call dropped while it
/// waits (a timeout around it, a `select!` that took another branch) loses
/// nothing, and the next call waits only what is left of it.
struct Pending {
    until: Instant,
    then: Then,
}

/// What comes once a wait is over.
enum Then {
    /// A new connection.
    Connect,
    /// The subscription again, on the same connection.
    Subscribe,
}

/// What one item means for the stream.
enum Step {
    Yield(FeedMessage),
    Continue,
    Reconnect { at_once: bool, cause: String },
    Fatal(StreamError),
}

enum ConnectErr {
    Fatal(StreamError),
    Retry(String),
    Closed,
}

/// The trade identities handed over, the newest `cap` kept.
struct Seen {
    cap: usize,
    ids: HashMap<(String, String, i64), u64>,
    order: VecDeque<((String, String, i64), u64)>,
    next: u64,
}

impl Seen {
    fn new(cap: usize) -> Seen {
        Seen {
            cap,
            ids: HashMap::new(),
            order: VecDeque::new(),
            next: 0,
        }
    }

    fn contains(&self, key: &(String, String, i64)) -> bool {
        self.ids.contains_key(key)
    }

    fn remember(&mut self, key: (String, String, i64)) {
        self.next += 1;
        self.ids.insert(key.clone(), self.next);
        self.order.push_back((key, self.next));
        while self.ids.len() > self.cap {
            match self.order.pop_front() {
                Some((k, gen)) if self.ids.get(&k) == Some(&gen) => {
                    self.ids.remove(&k);
                }
                Some(_) => {}
                None => break,
            }
        }
        // A forgotten identity's entry stays in order until it reaches the
        // front; keep the queue from growing past twice the bound.
        if self.order.len() > 2 * self.cap {
            let ids = &self.ids;
            self.order.retain(|(k, gen)| ids.get(k) == Some(gen));
        }
    }

    fn forget(&mut self, key: &(String, String, i64)) {
        self.ids.remove(key);
    }
}

/// One subscription to the live feed, across as many connections as it
/// takes. Take its messages with [`Stream::next`]; [`Stream::close`] ends
/// it, and [`Stream::closer`] ends it from another task.
pub struct Stream {
    url: String,
    api_key: ApiKey,
    user_agent: String,
    topics: Vec<String>,
    venues: Vec<String>,
    markets: Vec<MarketRef>,
    events: Vec<String>,
    last_seq: Option<i64>,
    /// Where to resume when no event was handed over since: the first
    /// hello's seq, raised by a close reason's, a reconnect notice's or a
    /// resync's.
    floor: Option<i64>,
    max_reconnects: Option<u32>,
    seen: Seen,
    failures: u32,
    /// A connection of this stream was subscribed once, so a connection
    /// limit after it may be its own connection, still counted.
    worked: bool,
    limited_since: Option<Instant>,
    hello: Option<FeedMessage>,
    subscribed: Option<FeedMessage>,
    conn: Option<Conn>,
    /// The connection being opened: a task the stream keeps, bounded by
    /// the open timeout, so a call dropped while it runs leaves it, and the
    /// next call takes it up.
    dialing: Option<JoinHandle<Result<Ws, OpenError>>>,
    /// A replay_limited refusal handed over: counted, waited out and
    /// answered with the subscription again on the next call.
    refused: Option<String>,
    pending: Option<Pending>,
    done: bool,
    closed: watch::Sender<bool>,
    hooks: Hooks,
}

impl fmt::Debug for Stream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Stream")
            .field("url", &self.url)
            .field("api_key", &self.api_key)
            .field("topics", &self.topics)
            .field("last_seq", &self.last_seq)
            .field("resume_from", &self.resume_from())
            .finish_non_exhaustive()
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        self.end_dial();
        if let Some(conn) = self.conn.take() {
            conn.close("closed by the client");
        }
    }
}

impl Stream {
    pub(crate) fn new(
        url: String,
        api_key: ApiKey,
        user_agent: String,
        options: StreamOptions,
        hooks: Hooks,
    ) -> Result<Stream, StreamError> {
        if options.topics.is_empty() {
            return Err(StreamError::new(
                StreamErrorKind::Configuration,
                "sk.stream needs at least one topic",
            ));
        }
        Ok(Stream {
            url,
            api_key,
            user_agent,
            topics: options.topics,
            venues: options.venues,
            markets: options.markets,
            events: options.events,
            last_seq: options.resume_from,
            floor: None,
            max_reconnects: options.max_reconnects,
            seen: Seen::new(DEDUPE_TRADES),
            failures: 0,
            worked: false,
            limited_since: None,
            hello: None,
            subscribed: None,
            conn: None,
            dialing: None,
            refused: None,
            pending: None,
            done: false,
            closed: watch::channel(false).0,
            hooks,
        })
    }

    /// The feed's URL this stream connects to.
    pub fn url(&self) -> &str {
        &self.url
    }

    /// The seq of the last event handed over, or the `resume_from` given.
    pub fn last_seq(&self) -> Option<i64> {
        self.last_seq
    }

    /// Where the stream would resume: the last seq handed over, or its
    /// position before its first event or past a resync, the later of the
    /// two. Keep this one, not [`Stream::last_seq`], to go on later with
    /// `StreamOptions { resume_from, .. }`.
    pub fn resume_from(&self) -> Option<i64> {
        match (self.last_seq, self.floor) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (a, b) => a.or(b),
        }
    }

    /// The last connection's `hello`.
    pub fn hello(&self) -> Option<&FeedMessage> {
        self.hello.as_ref()
    }

    /// The last connection's `subscribed`.
    pub fn subscribed(&self) -> Option<&FeedMessage> {
        self.subscribed.as_ref()
    }

    /// A handle that ends the stream from another task.
    pub fn closer(&self) -> StreamCloser {
        StreamCloser {
            closed: self.closed.clone(),
        }
    }

    /// Ends the stream: the connection closes, and [`Stream::next`] returns
    /// `None` from now on.
    pub async fn close(&mut self) {
        self.closed.send_replace(true);
        self.end_dial();
        if let Some(conn) = self.conn.take() {
            conn.close("closed by the client");
        }
    }

    fn is_closed(&self) -> bool {
        *self.closed.borrow()
    }

    /// Stops a connection being opened, if one is.
    fn end_dial(&mut self) {
        let Some(dial) = self.dialing.take() else {
            return;
        };
        if !dial.is_finished() {
            dial.abort();
            return;
        }
        // A dial that finished while no call ran: its connection ends with
        // a close frame, not a reset, as a connection in use does.
        if let Some(Ok(Ok(mut ws))) = dial.now_or_never() {
            if let Ok(rt) = tokio::runtime::Handle::try_current() {
                rt.spawn(async move {
                    let frame = CloseFrame {
                        code: CloseCode::Normal,
                        reason: "closed by the client".into(),
                    };
                    let _ = tokio::time::timeout(CLOSE_WAIT, ws.close(Some(frame))).await;
                });
            }
        }
    }

    /// The next message, or `None` once the stream is closed. A `Some(Err)`
    /// ends the stream: the call after it returns `None`.
    ///
    /// Cancel safe: a call dropped before it returns (a timeout around it,
    /// a `select!` that took another branch) loses no message, and the
    /// connection goes on. A connection being opened is kept, and the next
    /// call takes up the same one; a wait it was in is kept too, and the
    /// next call waits only what is left of it. So calls shorter than the
    /// feed's answer still connect, and still give up after
    /// `max_reconnects`. A timeout around a call is the caller's own (tokio's
    /// `Elapsed`); the stream's end is a `Some(Err)`, then `None`, never a
    /// timeout, so a loop that goes on after its own timeouts still sees
    /// it.
    pub async fn next(&mut self) -> Option<Result<FeedMessage, StreamError>> {
        loop {
            if self.done || self.is_closed() {
                self.end_dial();
                if let Some(conn) = self.conn.take() {
                    conn.close("closed by the client");
                }
                return None;
            }
            if let Some(text) = self.refused.take() {
                if let Err(e) = self.refusal(&text) {
                    return self.fail(e);
                }
                continue;
            }
            if let Some(p) = &self.pending {
                let rest = p.until.saturating_duration_since((self.hooks.now)());
                if !rest.is_zero() {
                    self.pause(rest).await;
                }
                if self.is_closed() {
                    continue;
                }
                if let Some(Pending {
                    then: Then::Subscribe,
                    ..
                }) = self.pending.take()
                {
                    self.subscribe();
                }
                continue;
            }
            if self.conn.is_none() {
                match self.connect().await {
                    Ok(conn) => self.conn = Some(conn),
                    Err(ConnectErr::Fatal(e)) => return self.fail(e),
                    Err(ConnectErr::Retry(cause)) => {
                        if let Err(e) = self.backoff(&cause, Then::Connect) {
                            return self.fail(e);
                        }
                    }
                    Err(ConnectErr::Closed) => {}
                }
                continue;
            }
            let item = {
                let mut closed = self.closed.subscribe();
                let conn = self.conn.as_mut().expect("a connection");
                tokio::select! {
                    item = conn.items.recv() => item,
                    _ = closed.wait_for(|c| *c) => None,
                }
            };
            let Some(item) = item else {
                if self.is_closed() {
                    continue;
                }
                // The task ended without a word: a dropped connection.
                if let Err(e) = self.reconnect(false, "the connection ended") {
                    return self.fail(e);
                }
                continue;
            };
            if matches!(item, Item::Msg(_)) {
                if let Some(conn) = &self.conn {
                    conn.queued.fetch_sub(1, Ordering::Relaxed);
                }
            }
            if self.is_closed() {
                // A message read after close() is not handled: last_seq
                // stays the last event handed over.
                continue;
            }
            match self.handle(item) {
                Step::Yield(msg) => {
                    if msg.op != "error" {
                        // Data ends a run of failures; a refusal told to the
                        // caller (replay_limited) does not.
                        self.failures = 0;
                    }
                    return Some(Ok(msg));
                }
                Step::Continue => {}
                Step::Reconnect { at_once, cause } => {
                    if let Err(e) = self.reconnect(at_once, &cause) {
                        return self.fail(e);
                    }
                }
                Step::Fatal(e) => return self.fail(e),
            }
        }
    }

    fn fail(&mut self, e: StreamError) -> Option<Result<FeedMessage, StreamError>> {
        self.done = true;
        self.end_dial();
        if let Some(conn) = self.conn.take() {
            conn.close("the stream ended");
        }
        Some(Err(e))
    }

    /// Drops the connection, and sets the wait before the next one unless
    /// at once.
    fn reconnect(&mut self, at_once: bool, cause: &str) -> Result<(), StreamError> {
        if let Some(conn) = self.conn.take() {
            conn.close("reconnecting");
        }
        if at_once {
            return Ok(());
        }
        self.backoff(cause, Then::Connect)
    }

    /// Waits d, or less when the stream is closed.
    async fn pause(&self, d: Duration) {
        let mut closed = self.closed.subscribe();
        match &self.hooks.sleep {
            Some(sleep) => {
                let sleep = sleep(d);
                tokio::select! {
                    _ = sleep => {}
                    _ = closed.wait_for(|c| *c) => {}
                }
            }
            None => {
                tokio::select! {
                    _ = tokio::time::sleep(d) => {}
                    _ = closed.wait_for(|c| *c) => {}
                }
            }
        }
    }

    /// Counts a failure and sets the wait before what comes next, or gives
    /// up when `max_reconnects` is spent.
    fn backoff(&mut self, cause: &str, then: Then) -> Result<(), StreamError> {
        self.failures += 1;
        if let Some(max) = self.max_reconnects {
            if self.failures > max {
                return Err(StreamError::new(
                    StreamErrorKind::GaveUp,
                    format!(
                        "the live feed did not answer after {} tries: {cause}",
                        self.failures
                    ),
                ));
            }
        }
        let doublings = (self.failures - 1).min(5);
        let delay = (BACKOFF_FIRST * (1u32 << doublings)).min(BACKOFF_MAX);
        let factor = 0.5 + 0.5 * (self.hooks.jitter)().clamp(0.0, 1.0);
        self.wait_then(delay.mul_f64(factor), then);
        Ok(())
    }

    /// A refused replay, on the call after it was handed over: counted
    /// toward `max_reconnects` (refusals in a row), then the wait the
    /// message names before the subscription goes again.
    fn refusal(&mut self, text: &str) -> Result<(), StreamError> {
        self.failures += 1;
        if let Some(max) = self.max_reconnects {
            if self.failures > max {
                return Err(StreamError::new(
                    StreamErrorKind::GaveUp,
                    format!(
                        "the live feed refused {} replays in a row: {text}",
                        self.failures
                    ),
                )
                .with_code("replay_limited"));
            }
        }
        let wait = in_seconds(text)
            .map(Duration::from_secs)
            .unwrap_or(BACKOFF_FIRST);
        self.wait_then(wait, Then::Subscribe);
        Ok(())
    }

    fn wait_then(&mut self, d: Duration, then: Then) {
        self.pending = Some(Pending {
            until: (self.hooks.now)() + d,
            then,
        });
    }

    fn raise_floor(&mut self, seq: i64) {
        if self.floor.is_none_or(|f| seq > f) {
            self.floor = Some(seq);
        }
    }

    /// Whether a connection limit is tried again: on a reconnect, for
    /// LIMIT_RETRY after the first refusal, as the stream's own connection
    /// that moved can still count.
    fn limit_retry(&mut self) -> bool {
        if !self.worked {
            return false;
        }
        let now = (self.hooks.now)();
        let since = *self.limited_since.get_or_insert(now);
        now.saturating_duration_since(since) < LIMIT_RETRY
    }

    fn subscription(&self) -> Value {
        let mut msg = Map::new();
        msg.insert("op".into(), "subscribe".into());
        msg.insert("topics".into(), self.topics.clone().into());
        if !self.venues.is_empty() {
            msg.insert("venues".into(), self.venues.clone().into());
        }
        if !self.markets.is_empty() {
            let markets: Vec<Value> = self
                .markets
                .iter()
                .map(|m| serde_json::json!({"venue": m.venue, "market_id": m.market_id}))
                .collect();
            msg.insert("markets".into(), markets.into());
        }
        if !self.events.is_empty() {
            msg.insert("events".into(), self.events.clone().into());
        }
        if let Some(resume) = self.resume_from() {
            msg.insert("resume_from".into(), resume.into());
        }
        Value::Object(msg)
    }

    /// Sends the subscription. A connection that ended meanwhile says so
    /// with its close, which comes next.
    fn subscribe(&mut self) {
        let text = self.subscription().to_string();
        if let Some(conn) = &self.conn {
            let _ = conn.out.send(Message::Text(text.into()));
        }
    }

    async fn connect(&mut self) -> Result<Conn, ConnectErr> {
        // The key is checked as a header value: no line break can reach the
        // request.
        if HeaderValue::from_str(&self.api_key.0).is_err()
            || HeaderValue::from_str(&self.user_agent).is_err()
        {
            return Err(ConnectErr::Fatal(StreamError::new(
                StreamErrorKind::Configuration,
                "the API key is not a valid header value",
            )));
        }
        if self.dialing.is_none() {
            let tls = if self.url.starts_with("wss://") {
                Some(self.tls().map_err(ConnectErr::Fatal)?)
            } else {
                None
            };
            let (url, key, agent) = (
                self.url.clone(),
                self.api_key.clone(),
                self.user_agent.clone(),
            );
            let limit = self.hooks.open_timeout;
            self.dialing = Some(tokio::spawn(async move {
                match tokio::time::timeout(limit, open_socket(&url, &key, &agent, tls)).await {
                    Ok(opened) => opened,
                    Err(_) => Err(OpenError::Other(format!(
                        "the connection did not open in {limit:?}"
                    ))),
                }
            }));
        }
        // Awaited through a reference: a call dropped here leaves the dial
        // running, for the next call.
        let mut closed = self.closed.subscribe();
        let dial = self.dialing.as_mut().expect("a dial");
        let opened = tokio::select! {
            r = dial => r,
            _ = closed.wait_for(|c| *c) => return Err(ConnectErr::Closed),
        };
        self.dialing = None;
        let ws = match opened {
            Err(e) => {
                return Err(ConnectErr::Retry(format!(
                    "the connection did not open: {e}"
                )))
            }
            Ok(Err(e)) => return Err(self.classify(e)),
            Ok(Ok(ws)) => ws,
        };
        let (items_tx, items) = mpsc::unbounded_channel();
        let (out, out_rx) = mpsc::unbounded_channel();
        let queued = Arc::new(AtomicUsize::new(0));
        let task = tokio::spawn(run_connection(
            ws,
            items_tx,
            out_rx,
            queued.clone(),
            self.hooks.max_buffered,
            self.hooks.heartbeat,
        ));
        Ok(Conn {
            items,
            out,
            queued,
            task,
            subscribed: false,
            sent: false,
        })
    }

    /// The TLS the REST client uses: rustls with the platform's verifier.
    fn tls(&self) -> Result<Arc<rustls::ClientConfig>, StreamError> {
        if let Some(tls) = &self.hooks.tls {
            return Ok(tls.clone());
        }
        use rustls_platform_verifier::BuilderVerifierExt;
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .and_then(|b| b.with_platform_verifier())
            .map_err(|e| {
                StreamError::new(
                    StreamErrorKind::Configuration,
                    format!("the TLS setup: {e}"),
                )
            })?
            .with_no_client_auth();
        Ok(Arc::new(config))
    }

    /// Whether a connection that did not open is tried again.
    fn classify(&self, e: OpenError) -> ConnectErr {
        match e {
            // Retrying cannot fix a certificate the platform does not
            // trust: say so rather than reconnect without end.
            OpenError::Cert(e) => ConnectErr::Fatal(StreamError::new(
                StreamErrorKind::Configuration,
                format!("the live feed's TLS certificate could not be verified ({e}); the stream trusts what the platform trusts, as the REST client does"),
            )),
            OpenError::Url(e) => ConnectErr::Fatal(StreamError::new(StreamErrorKind::Configuration, format!("the feed URL {}: {e}", self.url))),
            OpenError::Status(status) if (400..500).contains(&status) && status != 429 => ConnectErr::Fatal(
                StreamError::new(
                    StreamErrorKind::Configuration,
                    format!("the live feed refused the connection with HTTP {status}: check base_url and the key ({})", self.url),
                )
                .with_code(status.to_string()),
            ),
            OpenError::Status(status) => ConnectErr::Retry(format!("the live feed answered the upgrade with HTTP {status}")),
            OpenError::Other(e) => ConnectErr::Retry(e),
        }
    }

    fn handle(&mut self, item: Item) -> Step {
        match item {
            Item::Stale(cause) => Step::Reconnect {
                at_once: false,
                cause: cause.into(),
            },
            Item::Overflow => Step::Reconnect {
                at_once: false,
                cause: format!(
                    "more than {} messages not yet read",
                    self.hooks.max_buffered
                ),
            },
            Item::Unreadable(text) => Step::Fatal(StreamError::new(
                StreamErrorKind::Unreadable,
                format!(
                    "the live feed sent a message this client cannot read: {}",
                    quote(&text)
                ),
            )),
            Item::Closed { code, reason } => self.closed_with(code, &reason),
            Item::Msg(msg) => self.message(*msg),
        }
    }

    fn closed_with(&mut self, code: Option<u16>, reason: &str) -> Step {
        let subscribed = self.conn.as_ref().is_some_and(|c| c.subscribed);
        // A close reason's seq is this connection's position: trusted only
        // once its subscription ran (a refused or unread subscribe leaves it
        // at the hello's head, past events never delivered).
        if let Some(n) = resume_in(reason) {
            if subscribed {
                self.raise_floor(n);
            }
        }
        let cause = match code {
            Some(c) => format!("closed with {c} {reason}"),
            None => reason.to_string(),
        };
        if code == Some(4008) && self.limit_retry() {
            return Step::Reconnect {
                at_once: false,
                cause,
            };
        }
        if let Some(kind) = code.and_then(fatal_close) {
            let c = code.unwrap_or_default();
            return Step::Fatal(
                StreamError::new(
                    kind,
                    format!("the live feed closed the connection ({c}): {reason}"),
                )
                .with_code(c.to_string()),
            );
        }
        // Any other end, the codes the feed says to reconnect on included.
        Step::Reconnect {
            at_once: false,
            cause,
        }
    }

    fn message(&mut self, msg: FeedMessage) -> Step {
        match msg.op.as_str() {
            "hello" => {
                let sent = self.conn.as_ref().is_some_and(|c| c.sent);
                let seq = msg.seq;
                self.hello = Some(msg);
                if !sent {
                    self.subscribe();
                    if let Some(conn) = self.conn.as_mut() {
                        conn.sent = true;
                    }
                }
                // The first connection subscribes from now; a later one,
                // before any event, from this seq.
                if self.last_seq.is_none() && self.floor.is_none() {
                    self.floor = seq;
                }
                Step::Continue
            }
            "subscribed" => {
                if let Some(conn) = self.conn.as_mut() {
                    conn.subscribed = true;
                }
                self.subscribed = Some(msg);
                // A connection that works ends a run of failures.
                self.failures = 0;
                self.worked = true;
                self.limited_since = None;
                Step::Continue
            }
            "event" => match self.event(msg) {
                Some(out) => Step::Yield(out),
                None => Step::Continue,
            },
            "snapshot" => Step::Yield(msg),
            "resync" => {
                // What came before head cannot be replayed: resume past it.
                if let Some(head) = msg.raw.get("head").and_then(Value::as_i64) {
                    self.raise_floor(head);
                }
                Step::Yield(msg)
            }
            "reconnect" => {
                // The notice's seq is this connection's position: trusted
                // only once its subscription ran.
                let subscribed = self.conn.as_ref().is_some_and(|c| c.subscribed);
                if let (true, Some(resume)) = (
                    subscribed,
                    msg.raw.get("resume_from").and_then(Value::as_i64),
                ) {
                    self.raise_floor(resume);
                }
                Step::Reconnect {
                    at_once: true,
                    cause: "a reconnect notice".into(),
                }
            }
            "error" => self.error(msg),
            // pong, and messages this version does not know.
            _ => Step::Continue,
        }
    }

    fn error(&mut self, msg: FeedMessage) -> Step {
        let subscribed = self.conn.as_ref().is_some_and(|c| c.subscribed);
        let code = msg.code.clone().unwrap_or_default();
        let text = msg
            .message
            .clone()
            .filter(|m| !m.is_empty())
            .unwrap_or_else(|| code.clone());
        if code == "connection_limit" && self.limit_retry() {
            return Step::Reconnect {
                at_once: false,
                cause: text,
            };
        }
        let kind = fatal_error(&code).or_else(|| {
            if subscribed {
                None
            } else {
                first_subscribe_fatal(&code)
            }
        });
        if let Some(kind) = kind {
            let mut e = StreamError::new(kind, text).with_code(code);
            e.docs_url = msg.field_str("docs_url");
            e.upgrade_url = msg.field_str("upgrade_url");
            return Step::Fatal(e);
        }
        match code.as_str() {
            "replay_limited" => {
                // Told before the wait, which can last most of an hour: the
                // message names it.
                self.refused = Some(text);
                Step::Yield(msg)
            }
            "not_ready" => {
                // No wait is named: the failure backoff, with jitter, so a
                // new instance's clients do not come back in lockstep.
                match self.backoff(&text, Then::Subscribe) {
                    Ok(()) => Step::Continue,
                    Err(e) => Step::Fatal(e),
                }
            }
            c if reconnect_error(c) => Step::Reconnect {
                at_once: false,
                cause: text,
            },
            c => {
                if c == "topic_not_in_plan" {
                    // The server dropped the topic and kept the others: the
                    // next connection subscribes without it.
                    if let Some(lost) = lost_topic(&text) {
                        if self.topics.len() > 1 && self.topics.iter().any(|t| t == lost) {
                            self.topics.retain(|t| t != lost);
                        }
                    }
                }
                // superseded, a topic a plan change took away, and codes
                // this version does not know: the connection goes on, and
                // the caller is told.
                Step::Yield(msg)
            }
        }
    }

    fn event(&mut self, mut msg: FeedMessage) -> Option<FeedMessage> {
        if let Some(seq) = msg.seq {
            if self.last_seq.is_some_and(|last| seq <= last) {
                return None;
            }
            self.last_seq = Some(seq);
        }
        let Value::Object(payload) = &msg.payload else {
            return Some(msg);
        };
        let venue = msg
            .venue
            .clone()
            .or_else(|| {
                payload
                    .get("venue")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            })
            .unwrap_or_default();
        match msg.kind.as_deref() {
            Some("trade") => {
                let Some(key) = identity(&venue, payload) else {
                    return Some(msg);
                };
                if self.seen.contains(&key) {
                    return None;
                }
                self.seen.remember(key);
                Some(msg)
            }
            Some("trades_batch") => {
                let Some(fills) = payload.get("fills").and_then(Value::as_array) else {
                    return Some(msg);
                };
                let total = fills.len();
                let mut fresh = Vec::with_capacity(total);
                for f in fills {
                    match f.as_object().and_then(|row| identity(&venue, row)) {
                        Some(key) if self.seen.contains(&key) => {}
                        Some(key) => {
                            self.seen.remember(key);
                            fresh.push(f.clone());
                        }
                        None => fresh.push(f.clone()),
                    }
                }
                if fresh.is_empty() {
                    return None;
                }
                if fresh.len() != total {
                    let mut payload = payload.clone();
                    payload.insert("count".into(), fresh.len().into());
                    payload.insert("fills".into(), Value::Array(fresh));
                    let payload = Value::Object(payload);
                    if let Some(raw) = msg.raw.as_object_mut() {
                        raw.insert("payload".into(), payload.clone());
                    }
                    msg.payload = payload;
                }
                Some(msg)
            }
            Some("trade_withdrawn") => {
                if let Some(key) = identity(&venue, payload) {
                    self.seen.forget(&key);
                }
                Some(msg)
            }
            _ => Some(msg),
        }
    }
}

/// A trade's identity: its venue, its transaction hash in lower case and
/// its log index.
fn identity(venue: &str, row: &Map<String, Value>) -> Option<(String, String, i64)> {
    let tx = row.get("tx_hash")?.as_str()?;
    let index = row.get("log_index")?.as_i64()?;
    let venue = row.get("venue").and_then(Value::as_str).unwrap_or(venue);
    Some((venue.to_string(), tx.to_lowercase(), index))
}

/// The N of "in N seconds" in a refusal's message.
fn in_seconds(text: &str) -> Option<u64> {
    text.match_indices("in ").find_map(|(i, _)| {
        let rest = &text[i + 3..];
        let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
        if digits.is_empty() || !rest[digits.len()..].starts_with(" seconds") {
            return None;
        }
        digits.parse().ok()
    })
}

/// The N of "resume_from=N" in a close reason.
fn resume_in(reason: &str) -> Option<i64> {
    let i = reason.find("resume_from=")?;
    let digits: String = reason[i + "resume_from=".len()..]
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    digits.parse().ok()
}

/// The topic of "topic T needs ..." in a topic_not_in_plan message.
fn lost_topic(text: &str) -> Option<&str> {
    let rest = text.strip_prefix("topic ")?;
    let end = rest.find(|c: char| !(c.is_ascii_alphanumeric() || c == '_'))?;
    rest[end..].starts_with(" needs").then(|| &rest[..end])
}

/// At most QUOTE_MAX characters of text.
fn quote(text: &str) -> String {
    text.chars().take(QUOTE_MAX).collect()
}

/// Why a connection did not open.
enum OpenError {
    /// The feed URL cannot be used.
    Url(String),
    /// The TLS certificate failed verification.
    Cert(String),
    /// The upgrade was answered with this HTTP status.
    Status(u16),
    /// Anything else: a refused or dropped connection, a bad answer.
    Other(String),
}

/// Whether a TLS error is a certificate the verifier refused.
fn cert_failed(e: &std::io::Error) -> bool {
    let mut cur: Option<&(dyn std::error::Error + 'static)> = e
        .get_ref()
        .map(|inner| inner as &(dyn std::error::Error + 'static));
    while let Some(err) = cur {
        if let Some(rustls::Error::InvalidCertificate(_)) = err.downcast_ref::<rustls::Error>() {
            return true;
        }
        cur = err.source();
    }
    false
}

/// The answer to an upgrade, at most this long.
const UPGRADE_ANSWER_MAX: usize = 16 * 1024;

/// The feed's socket: TCP, with TLS for `wss`.
enum Socket {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

/// A connection to the feed, upgraded.
type Ws = WebSocketStream<Socket>;

impl AsyncRead for Socket {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Socket::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Socket::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Socket {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Socket::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Socket::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Socket::Plain(s) => Pin::new(s).poll_flush(cx),
            Socket::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Socket::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Socket::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

/// Opens the feed: TCP, TLS for wss, and the WebSocket upgrade with the key
/// in its X-API-Key header. The upgrade is written here rather than by the
/// WebSocket library, which logs every request it sends whole at trace
/// level, the key included.
async fn open_socket(
    url: &str,
    api_key: &ApiKey,
    user_agent: &str,
    tls: Option<Arc<rustls::ClientConfig>>,
) -> Result<Ws, OpenError> {
    let uri: Uri = url.parse().map_err(|e| OpenError::Url(format!("{e}")))?;
    let host = uri.host().ok_or_else(|| OpenError::Url("no host".into()))?;
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    let port = uri
        .port_u16()
        .unwrap_or(if tls.is_some() { 443 } else { 80 });
    let authority = match uri.port() {
        Some(p) => format!("{host}:{p}"),
        None => host.to_string(),
    };
    let path = uri.path_and_query().map(|p| p.as_str()).unwrap_or("/");
    let tcp = TcpStream::connect((bare, port))
        .await
        .map_err(|e| OpenError::Other(format!("connect: {e}")))?;
    let _ = tcp.set_nodelay(true);
    let mut stream = match tls {
        Some(config) => {
            let name = rustls::pki_types::ServerName::try_from(bare.to_string())
                .map_err(|e| OpenError::Url(format!("{e}")))?;
            let tls = tokio_rustls::TlsConnector::from(config)
                .connect(name, tcp)
                .await
                .map_err(|e| {
                    if cert_failed(&e) {
                        OpenError::Cert(e.to_string())
                    } else {
                        OpenError::Other(format!("TLS: {e}"))
                    }
                })?;
            Socket::Tls(Box::new(tls))
        }
        None => Socket::Plain(tcp),
    };
    let ws_key = generate_key();
    let request = format!(
        "GET {path} HTTP/1.1\r\nHost: {authority}\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nSec-WebSocket-Key: {ws_key}\r\nUser-Agent: {user_agent}\r\nX-API-Key: {}\r\n\r\n",
        api_key.0
    );
    let io = |e: std::io::Error| OpenError::Other(format!("the upgrade: {e}"));
    stream.write_all(request.as_bytes()).await.map_err(io)?;
    stream.flush().await.map_err(io)?;
    let mut buf = Vec::with_capacity(1024);
    let mut chunk = [0u8; 1024];
    let end = loop {
        let n = stream.read(&mut chunk).await.map_err(io)?;
        if n == 0 {
            return Err(OpenError::Other(
                "the connection closed during the upgrade".into(),
            ));
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break i + 4;
        }
        if buf.len() > UPGRADE_ANSWER_MAX {
            return Err(OpenError::Other("the upgrade's answer is too long".into()));
        }
    };
    let head = String::from_utf8_lossy(&buf[..end]);
    let mut lines = head.split("\r\n");
    let status = lines
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| OpenError::Other("the upgrade's answer has no status".into()))?;
    if status != 101 {
        return Err(OpenError::Status(status));
    }
    let accept = lines.find_map(|l| {
        let (name, value) = l.split_once(':')?;
        name.trim()
            .eq_ignore_ascii_case("sec-websocket-accept")
            .then(|| value.trim().to_string())
    });
    if accept.as_deref() != Some(derive_accept_key(ws_key.as_bytes()).as_str()) {
        return Err(OpenError::Other(
            "the upgrade's answer has the wrong Sec-WebSocket-Accept".into(),
        ));
    }
    let mut config = WebSocketConfig::default();
    config.max_message_size = None;
    config.max_frame_size = None;
    // Bytes read past the answer's head are the feed's first frames.
    Ok(WebSocketStream::from_partially_read(
        stream,
        buf[end..].to_vec(),
        Role::Client,
        Some(config),
    )
    .await)
}

/// One connection's task: it reads the frames into items, sends what the
/// stream gives it, and pings every heartbeat once `hello` has come.
/// The stream has gone while the connection read: it ends with the
/// stream's close frame, if one is waiting, else a plain one, so the server
/// sees a close rather than a reset.
async fn goodbye<S>(write: &mut S, out: &mut mpsc::UnboundedReceiver<Message>)
where
    S: futures_util::Sink<Message> + Unpin,
{
    let mut close = Message::Close(None);
    while let Ok(msg) = out.try_recv() {
        if matches!(msg, Message::Close(_)) {
            close = msg;
            break;
        }
    }
    let _ = write.send(close).await;
}

async fn run_connection(
    ws: Ws,
    items: mpsc::UnboundedSender<Item>,
    mut out: mpsc::UnboundedReceiver<Message>,
    queued: Arc<AtomicUsize>,
    max_buffered: usize,
    heartbeat: Duration,
) {
    let (mut write, mut read) = ws.split();
    // The heartbeat runs from the upgrade: a connection that upgrades and
    // never says hello is given up like a silent one. Pings start at
    // hello, whose heartbeat_seconds then sets the beat.
    let mut every = heartbeat;
    let mut beat = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
    let mut hello = false;
    let mut last_heard = Instant::now();
    loop {
        let tick = beat.tick();
        tokio::select! {
            frame = read.next() => {
                last_heard = Instant::now();
                match frame {
                    Some(Ok(Message::Text(text))) => {
                        if queued.load(Ordering::Relaxed) >= max_buffered {
                            // The stream fell behind: stop reading, hand it
                            // what is held, then reconnect from the last seq
                            // handed over.
                            let _ = items.send(Item::Overflow);
                            return;
                        }
                        let text = text.as_str();
                        match serde_json::from_str::<Value>(text).ok().and_then(FeedMessage::from_value) {
                            Some(msg) => {
                                if msg.op == "hello" && !hello {
                                    hello = true;
                                    every = msg
                                        .raw
                                        .get("heartbeat_seconds")
                                        .and_then(Value::as_f64)
                                        .filter(|s| *s > 0.0)
                                        .map(Duration::from_secs_f64)
                                        .unwrap_or(heartbeat);
                                    beat = tokio::time::interval_at(tokio::time::Instant::now() + every, every);
                                }
                                queued.fetch_add(1, Ordering::Relaxed);
                                if items.send(Item::Msg(Box::new(msg))).is_err() {
                                    goodbye(&mut write, &mut out).await;
                                    return;
                                }
                            }
                            None => {
                                let _ = items.send(Item::Unreadable(text.to_string()));
                                return;
                            }
                        }
                    }
                    Some(Ok(Message::Binary(bytes))) => {
                        let _ = items.send(Item::Unreadable(String::from_utf8_lossy(&bytes).into_owned()));
                        return;
                    }
                    Some(Ok(Message::Close(frame))) => {
                        let (code, reason) = match frame {
                            Some(f) => (Some(u16::from(f.code)), f.reason.as_str().to_string()),
                            None => (None, "closed with no code".to_string()),
                        };
                        let _ = items.send(Item::Closed { code, reason });
                        return;
                    }
                    Some(Ok(_)) => {} // ping, pong and raw frames
                    Some(Err(e)) => {
                        let _ = items.send(Item::Closed { code: None, reason: e.to_string() });
                        return;
                    }
                    None => {
                        let _ = items.send(Item::Closed { code: None, reason: "the connection ended".to_string() });
                        return;
                    }
                }
            }
            msg = out.recv() => match msg {
                Some(msg) => {
                    let closing = matches!(msg, Message::Close(_));
                    let sent = write.send(msg).await;
                    if closing {
                        return;
                    }
                    if let Err(e) = sent {
                        let _ = items.send(Item::Closed { code: None, reason: e.to_string() });
                        return;
                    }
                }
                None => {
                    // The stream is gone.
                    let _ = write.send(Message::Close(None)).await;
                    return;
                }
            },
            _ = tick => {
                if last_heard.elapsed() > 2 * every {
                    // A socket silent for two heartbeats is dead, even with
                    // no close (a sleep, a NAT timeout); before hello, the
                    // server is stuck between the upgrade and hello.
                    let _ = items.send(Item::Stale(if hello {
                        "no message for two heartbeats"
                    } else {
                        "no hello in two heartbeats after the upgrade"
                    }));
                    return;
                }
                if hello {
                    let _ = write.send(Message::Text(r#"{"op":"ping"}"#.into())).await;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests;
