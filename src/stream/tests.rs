//! The stream against a local fake feed, one test per rule, named as the Go
//! client's tests are (`sdk/go/stream_test.go`) where they cover the same
//! rule.

use super::*;
use std::sync::Mutex;

use serde_json::json;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::oneshot,
    time::timeout,
};
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::handshake::server::{Request, Response},
};

const KEY: &str = "st_live_test_KEY_8c41";
const WAIT: Duration = Duration::from_secs(10);

/// An upgrade's X-API-Key and User-Agent headers.
type Upgrade = (Option<String>, Option<String>);

/// The fake feed: a WebSocket server on a local port that hands each
/// connection to the test, keeps each upgrade's headers and counts the TCP
/// connections it took.
struct FakeFeed {
    url: String,
    conns: mpsc::UnboundedReceiver<FakeConn>,
    headers: Arc<Mutex<Vec<Upgrade>>>,
    accepts: Arc<AtomicUsize>,
}

impl FakeFeed {
    async fn start() -> FakeFeed {
        FakeFeed::start_slow(Duration::ZERO).await
    }

    /// A feed that answers each upgrade after `delay`.
    async fn start_slow(delay: Duration) -> FakeFeed {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, conns) = mpsc::unbounded_channel();
        let headers = Arc::new(Mutex::new(Vec::new()));
        let seen = headers.clone();
        let accepts = Arc::new(AtomicUsize::new(0));
        let taken = accepts.clone();
        tokio::spawn(async move {
            while let Ok((tcp, _)) = listener.accept().await {
                taken.fetch_add(1, Ordering::Relaxed);
                let tx = tx.clone();
                let seen = seen.clone();
                tokio::spawn(async move {
                    tokio::time::sleep(delay).await;
                    // tungstenite's callback type, whose error is its own.
                    #[allow(clippy::result_large_err)]
                    let record = |req: &Request, resp: Response| {
                        let get = |h: &str| {
                            req.headers()
                                .get(h)
                                .and_then(|v| v.to_str().ok())
                                .map(str::to_string)
                        };
                        seen.lock()
                            .unwrap()
                            .push((get("x-api-key"), get("user-agent")));
                        Ok(resp)
                    };
                    if let Ok(ws) = accept_hdr_async(tcp, record).await {
                        let _ = tx.send(FakeConn { ws });
                    }
                });
            }
        });
        FakeFeed {
            url: format!("ws://{addr}{FEED_PATH}"),
            conns,
            headers,
            accepts,
        }
    }

    async fn conn(&mut self) -> FakeConn {
        timeout(WAIT, self.conns.recv())
            .await
            .expect("a connection in time")
            .expect("the feed runs")
    }
}

/// One connection, from the server's side.
struct FakeConn {
    ws: WebSocketStream<TcpStream>,
}

impl FakeConn {
    async fn send(&mut self, v: Value) {
        self.ws
            .send(Message::Text(v.to_string().into()))
            .await
            .unwrap();
    }

    async fn send_text(&mut self, text: &str) {
        self.ws
            .send(Message::Text(text.to_string().into()))
            .await
            .unwrap();
    }

    /// The next message the client sends, its pings included.
    async fn recv_any(&mut self) -> Value {
        loop {
            match timeout(WAIT, self.ws.next())
                .await
                .expect("a message in time")
            {
                Some(Ok(Message::Text(t))) => return serde_json::from_str(t.as_str()).unwrap(),
                Some(Ok(_)) => {}
                other => panic!("the client sent no message: {other:?}"),
            }
        }
    }

    /// The next message the client sends, but its pings.
    async fn recv(&mut self) -> Value {
        loop {
            let v = self.recv_any().await;
            if v["op"] != "ping" {
                return v;
            }
        }
    }

    async fn hello(&mut self, seq: i64) {
        self.send(json!({"op": "hello", "connection_id": "c", "plan": "builder", "seq": seq, "heartbeat_seconds": 30})).await;
    }

    async fn subscribe(&mut self) -> Value {
        let sub = self.recv().await;
        assert_eq!(sub["op"], "subscribe", "{sub}");
        sub
    }

    async fn subscribed(&mut self) {
        self.send(json!({"op": "subscribed", "topics": ["trades"], "replay_to": null, "masked_venues": []})).await;
    }

    /// hello, the client's subscribe, subscribed: the subscribe it sent.
    async fn open(&mut self, seq: i64) -> Value {
        self.hello(seq).await;
        let sub = self.subscribe().await;
        self.subscribed().await;
        sub
    }

    async fn event(&mut self, seq: i64, kind: &str, payload: Value) {
        self.send(event(seq, kind, payload)).await;
    }

    async fn error(&mut self, code: &str, message: &str) {
        self.send(json!({"op": "error", "code": code, "message": message, "docs_url": format!("https://docs.skewtape.com/errors#{code}")}))
            .await;
    }

    async fn close(mut self, code: u16, reason: &str) {
        let frame = CloseFrame {
            code: CloseCode::from(code),
            reason: reason.to_string().into(),
        };
        let _ = self.ws.close(Some(frame)).await;
        // Wait for the client's answer, so the close is whole.
        let _ = timeout(Duration::from_secs(2), async {
            while let Some(Ok(_)) = self.ws.next().await {}
        })
        .await;
    }
}

fn event(seq: i64, kind: &str, payload: Value) -> Value {
    json!({"op": "event", "seq": seq, "topic": "trades", "kind": kind, "venue": "polymarket", "payload": payload})
}

fn trade(tx: &str, index: i64) -> Value {
    json!({"venue": "polymarket", "tx_hash": tx, "log_index": index, "price": "0.5"})
}

fn topics(t: &[&str]) -> StreamOptions {
    StreamOptions {
        topics: t.iter().map(|s| s.to_string()).collect(),
        ..Default::default()
    }
}

type Waits = Arc<Mutex<Vec<Duration>>>;

/// Hooks that record each wait and skip it, with no jitter (the factor is
/// 1, so the waits are the backoff's own) and a clock that stands still (so
/// each wait is recorded whole).
fn quick_hooks() -> (Hooks, Waits) {
    let waits: Waits = Arc::new(Mutex::new(Vec::new()));
    let w = waits.clone();
    let t0 = Instant::now();
    let hooks = Hooks {
        sleep: Some(Arc::new(move |d| {
            w.lock().unwrap().push(d);
            Box::pin(async {})
        })),
        jitter: Arc::new(|| 1.0),
        now: Arc::new(move || t0),
        ..Hooks::default()
    };
    (hooks, waits)
}

/// Hooks whose waits are recorded and last until released, on a clock the
/// test moves.
fn held_hooks() -> (Hooks, Waits, watch::Sender<bool>, Arc<Mutex<Instant>>) {
    let waits: Waits = Arc::new(Mutex::new(Vec::new()));
    let w = waits.clone();
    let (release, released) = watch::channel(false);
    let clock = Arc::new(Mutex::new(Instant::now()));
    let c = clock.clone();
    let hooks = Hooks {
        sleep: Some(Arc::new(move |d| {
            w.lock().unwrap().push(d);
            let mut released = released.clone();
            Box::pin(async move {
                let _ = released.wait_for(|r| *r).await;
            })
        })),
        jitter: Arc::new(|| 1.0),
        now: Arc::new(move || *c.lock().unwrap()),
        ..Hooks::default()
    };
    (hooks, waits, release, clock)
}

/// Calls next until it is in its nth wait, then drops the call.
async fn drop_in_wait(st: &mut Stream, waits: &Waits, n: usize) {
    let begun = async {
        while waits.lock().unwrap().len() < n {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::select! {
        r = st.next() => panic!("the call returned: {r:?}"),
        r = timeout(WAIT, begun) => r.expect("a wait in time"),
    }
}

fn stream_with(url: &str, opts: StreamOptions, hooks: Hooks) -> Stream {
    Stream::new(
        url.to_string(),
        ApiKey(KEY.to_string()),
        "skewtape-rust/test".into(),
        opts,
        hooks,
    )
    .unwrap()
}

fn test_stream(url: &str, opts: StreamOptions) -> (Stream, Waits) {
    let (hooks, waits) = quick_hooks();
    (stream_with(url, opts, hooks), waits)
}

fn secs(waits: &Waits) -> Vec<u64> {
    waits
        .lock()
        .unwrap()
        .iter()
        .map(Duration::as_secs)
        .collect()
}

async fn next_msg(st: &mut Stream) -> FeedMessage {
    timeout(WAIT, st.next())
        .await
        .expect("a message in time")
        .expect("a message")
        .expect("no error")
}

async fn next_err(st: &mut Stream) -> StreamError {
    match timeout(WAIT, st.next()).await.expect("an end in time") {
        Some(Err(e)) => e,
        other => panic!("expected an error, got {other:?}"),
    }
}

/// A local address nothing listens on.
async fn dead_url() -> String {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    drop(l);
    format!("ws://{addr}{FEED_PATH}")
}

#[tokio::test]
async fn stream_resumes_from_the_last_event_across_a_drop() {
    let mut feed = FakeFeed::start().await;
    let headers = feed.headers.clone();
    let (mut st, waits) = test_stream(
        &feed.url,
        StreamOptions {
            venues: vec!["kalshi".into()],
            markets: vec![MarketRef {
                venue: "polymarket".into(),
                market_id: "0xabc".into(),
            }],
            events: vec!["me_1".into()],
            ..topics(&["trades"])
        },
    );
    let (go, gone) = oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let mut c = feed.conn().await;
        let sub = c.open(10).await;
        c.event(11, "trade", trade("0x11", 0)).await;
        c.event(12, "trade", trade("0x12", 0)).await;
        gone.await.unwrap();
        drop(c);
        let mut c = feed.conn().await;
        c.hello(15).await;
        let sub2 = c.subscribe().await;
        c.send(
            json!({"op": "subscribed", "topics": ["trades"], "replay_to": 15, "masked_venues": []}),
        )
        .await;
        for seq in 13..=15 {
            c.event(seq, "trade", trade(&format!("0x{seq}"), 0)).await;
        }
        (sub, sub2, c)
    });
    assert_eq!(next_msg(&mut st).await.seq, Some(11));
    assert_eq!(next_msg(&mut st).await.seq, Some(12));
    go.send(()).unwrap();
    for want in 13..=15 {
        assert_eq!(next_msg(&mut st).await.seq, Some(want));
    }
    let (sub, sub2, _c) = server.await.unwrap();
    assert_eq!(
        sub,
        json!({"op": "subscribe", "topics": ["trades"], "venues": ["kalshi"],
               "markets": [{"venue": "polymarket", "market_id": "0xabc"}], "events": ["me_1"]}),
        "the subscription as given, from now"
    );
    assert_eq!(
        sub2["resume_from"], 12,
        "the last event handed over: {sub2}"
    );
    assert_eq!(sub2["topics"], json!(["trades"]));
    assert_eq!(
        *headers.lock().unwrap(),
        vec![
            (
                Some(KEY.to_string()),
                Some("skewtape-rust/test".to_string())
            );
            2
        ],
        "the key and the user agent on each upgrade"
    );
    assert_eq!(secs(&waits), vec![1], "a drop reconnects after the backoff");
    assert_eq!((st.last_seq(), st.resume_from()), (Some(15), Some(15)));
    assert_eq!(st.hello().unwrap().seq, Some(15));
    assert_eq!(st.subscribed().unwrap().raw["replay_to"], 15);
}

#[tokio::test]
async fn stream_quiet_resumes_from_the_first_hello() {
    let mut feed = FakeFeed::start().await;
    let (mut st, _) = test_stream(&feed.url, topics(&["trades"]));
    assert_eq!((st.last_seq(), st.resume_from()), (None, None));
    let (go, gone) = oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let mut c = feed.conn().await;
        c.open(100).await;
        c.send(json!({"op": "snapshot", "topic": "event_spread", "payload": {}}))
            .await;
        gone.await.unwrap();
        drop(c);
        let mut c = feed.conn().await;
        c.hello(103).await;
        let sub = c.subscribe().await;
        c.subscribed().await;
        c.event(101, "trade", trade("0x1", 0)).await;
        (sub, c)
    });
    assert_eq!(next_msg(&mut st).await.op, "snapshot");
    assert_eq!(
        (st.last_seq(), st.resume_from()),
        (None, Some(100)),
        "before any event: the first hello's seq, the point to keep"
    );
    go.send(()).unwrap();
    assert_eq!(next_msg(&mut st).await.seq, Some(101));
    let (sub, _c) = server.await.unwrap();
    assert_eq!(sub["resume_from"], 100, "not the later hello's: {sub}");
}

#[tokio::test]
async fn stream_starts_from_resume_from_given() {
    let mut feed = FakeFeed::start().await;
    let (mut st, _) = test_stream(
        &feed.url,
        StreamOptions {
            resume_from: Some(42),
            ..topics(&["trades"])
        },
    );
    assert_eq!((st.last_seq(), st.resume_from()), (Some(42), Some(42)));
    let server = tokio::spawn(async move {
        let mut c = feed.conn().await;
        let sub = c.open(50).await;
        c.event(43, "trade", trade("0x1", 0)).await;
        (sub, c)
    });
    assert_eq!(next_msg(&mut st).await.seq, Some(43));
    let (sub, _c) = server.await.unwrap();
    assert_eq!(sub["resume_from"], 42, "{sub}");
}

#[tokio::test]
async fn stream_close_reason_counts_only_once_subscribed() {
    let mut feed = FakeFeed::start().await;
    let (mut st, waits) = test_stream(&feed.url, topics(&["trades"]));
    let server = tokio::spawn(async move {
        let mut subs = Vec::new();
        let mut c = feed.conn().await;
        c.hello(5).await;
        subs.push(c.subscribe().await);
        c.close(4000, "age limit; resume_from=50").await; // before subscribed
        let mut c = feed.conn().await;
        subs.push(c.open(6).await);
        c.close(4000, "age limit; resume_from=60").await;
        let mut c = feed.conn().await;
        subs.push(c.open(7).await);
        c.send(json!({"op": "reconnect", "resume_from": 70, "in_seconds": 0}))
            .await;
        let mut c = feed.conn().await;
        c.hello(8).await;
        subs.push(c.subscribe().await);
        c.send(json!({"op": "reconnect", "resume_from": 888, "in_seconds": 0}))
            .await; // before subscribed
        let mut c = feed.conn().await;
        subs.push(c.open(9).await);
        c.event(71, "trade", trade("0x1", 0)).await;
        (subs, c)
    });
    assert_eq!(next_msg(&mut st).await.seq, Some(71));
    let (subs, _c) = server.await.unwrap();
    let resumes: Vec<&Value> = subs.iter().map(|s| &s["resume_from"]).collect();
    assert_eq!(
        resumes,
        [&Value::Null, &json!(5), &json!(60), &json!(70), &json!(70)],
        "a close reason's and a notice's seq once subscribed only"
    );
    assert_eq!(
        secs(&waits),
        vec![1, 1],
        "a reconnect notice reconnects at once"
    );
}

#[tokio::test]
async fn stream_resync_raises_the_resume_point() {
    let mut feed = FakeFeed::start().await;
    let (mut st, _) = test_stream(
        &feed.url,
        StreamOptions {
            resume_from: Some(10),
            ..topics(&["trades"])
        },
    );
    let server = tokio::spawn(async move {
        let mut c = feed.conn().await;
        c.hello(1000).await;
        let sub = c.subscribe().await;
        c.send(json!({"op": "resync", "resume_from": 10, "floor": 900, "head": 950, "reason": "below_window"}))
            .await;
        c.subscribed().await;
        c.close(1011, "internal").await;
        let mut c = feed.conn().await;
        c.hello(1100).await;
        let sub2 = c.subscribe().await;
        c.subscribed().await;
        c.event(951, "trade", trade("0x1", 0)).await;
        (sub, sub2, c)
    });
    let resync = next_msg(&mut st).await;
    assert_eq!(
        (resync.op.as_str(), &resync.raw["head"]),
        ("resync", &json!(950))
    );
    assert_eq!(st.last_seq(), Some(10));
    assert_eq!(st.resume_from(), Some(950));
    assert_eq!(next_msg(&mut st).await.seq, Some(951));
    let (sub, sub2, _c) = server.await.unwrap();
    assert_eq!(sub["resume_from"], 10, "the seq given");
    assert_eq!(sub2["resume_from"], 950, "past the resync's head");
}

#[tokio::test]
async fn stream_final_closes() {
    for (code, kind) in [
        (4001, StreamErrorKind::Authentication),
        (4029, StreamErrorKind::Authentication),
        (4003, StreamErrorKind::ForbiddenPlan),
        (4008, StreamErrorKind::ForbiddenPlan), // on the stream's first connection
        (4400, StreamErrorKind::InvalidRequest),
        (1009, StreamErrorKind::InvalidRequest),
    ] {
        let mut feed = FakeFeed::start().await;
        let headers = feed.headers.clone();
        let (mut st, waits) = test_stream(&feed.url, topics(&["trades"]));
        let server = tokio::spawn(async move {
            let mut c = feed.conn().await;
            c.hello(1).await;
            c.subscribe().await;
            c.close(code, "the reason").await;
        });
        let e = next_err(&mut st).await;
        assert_eq!(e.kind(), kind, "{code}");
        assert_eq!(e.code, Some(code.to_string()));
        assert_eq!(
            e.message,
            format!("the live feed closed the connection ({code}): the reason")
        );
        assert!(st.next().await.is_none(), "{code}: the stream ended");
        assert!(secs(&waits).is_empty(), "{code}: at once");
        server.await.unwrap();
        assert_eq!(headers.lock().unwrap().len(), 1, "{code}: one connection");
    }
}

#[tokio::test]
async fn stream_retries_the_reconnect_closes() {
    // A connection dropped with no close frame (None) reconnects too.
    for code in [Some(1011), Some(4000), Some(4009), Some(1001), None] {
        let mut feed = FakeFeed::start().await;
        let (mut st, waits) = test_stream(&feed.url, topics(&["trades"]));
        let server = tokio::spawn(async move {
            let mut c = feed.conn().await;
            c.open(0).await;
            c.event(1, "trade", trade("0x1", 0)).await;
            match code {
                Some(code) => c.close(code, "go on").await,
                None => drop(c),
            }
            let mut c = feed.conn().await;
            let sub = c.open(1).await;
            c.event(2, "trade", trade("0x2", 0)).await;
            (sub, c)
        });
        assert_eq!(next_msg(&mut st).await.seq, Some(1), "{code:?}");
        assert_eq!(next_msg(&mut st).await.seq, Some(2), "{code:?}");
        let (sub, _c) = server.await.unwrap();
        assert_eq!(sub["resume_from"], 1, "{code:?}");
        assert_eq!(secs(&waits), vec![1], "{code:?}");
    }
}

#[tokio::test]
async fn stream_a_key_the_feed_could_not_check_backs_off() {
    // The feed sends an internal error and closes 1011 before its hello
    // when it could not reach its database to check the key: no verdict on
    // the key, so the stream reconnects after the failure backoff, which
    // grows while it lasts. A bare 1011 (the error lost, a proxy) backs off
    // the same.
    let mut feed = FakeFeed::start().await;
    let (mut st, waits) = test_stream(&feed.url, topics(&["trades"]));
    let server = tokio::spawn(async move {
        for n in 0..3 {
            let mut c = feed.conn().await;
            if n < 2 {
                c.error(
                    "internal",
                    "the feed could not check the API key; reconnect in a few seconds",
                )
                .await;
            }
            c.close(1011, "internal").await;
        }
        let mut c = feed.conn().await;
        c.open(0).await;
        c.event(1, "trade", trade("0x1", 0)).await;
        c
    });
    loop {
        let msg = next_msg(&mut st).await;
        if msg.op == "event" {
            assert_eq!(msg.seq, Some(1));
            break;
        }
        assert_eq!(msg.op, "error", "the error is told, nothing else");
    }
    assert_eq!(secs(&waits), vec![1, 2, 4], "the failure backoff");
    drop(server.await.unwrap());
}

#[tokio::test]
async fn stream_backoff_doubles_to_its_cap_and_gives_up() {
    let url = dead_url().await;
    let (mut st, waits) = test_stream(
        &url,
        StreamOptions {
            max_reconnects: Some(8),
            ..topics(&["trades"])
        },
    );
    let e = next_err(&mut st).await;
    assert_eq!(e.kind(), StreamErrorKind::GaveUp);
    assert!(
        e.message
            .starts_with("the live feed did not answer after 9 tries: "),
        "{}",
        e.message
    );
    assert_eq!(
        secs(&waits),
        vec![1, 2, 4, 8, 16, 30, 30, 30],
        "doubling from 1 s up to 30 s"
    );
    assert!(st.next().await.is_none());

    // The jitter scales each wait by 0.5 to 1.
    let (mut hooks, waits) = quick_hooks();
    hooks.jitter = Arc::new(|| 0.0);
    let mut st = stream_with(
        &url,
        StreamOptions {
            max_reconnects: Some(2),
            ..topics(&["trades"])
        },
        hooks,
    );
    assert_eq!(next_err(&mut st).await.kind(), StreamErrorKind::GaveUp);
    assert_eq!(
        *waits.lock().unwrap(),
        vec![Duration::from_millis(500), Duration::from_secs(1)]
    );
}

/// A server that answers each upgrade with the head given and closes.
async fn answering(head: &'static str) -> String {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut tcp, _)) = l.accept().await {
            let mut buf = [0u8; 4096];
            let _ = tcp.read(&mut buf).await;
            let _ = tcp.write_all(head.as_bytes()).await;
        }
    });
    format!("ws://{addr}{FEED_PATH}")
}

#[tokio::test]
async fn stream_refused_upgrade() {
    let url =
        answering("HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await;
    let (mut st, waits) = test_stream(&url, topics(&["trades"]));
    let e = next_err(&mut st).await;
    assert_eq!(e.kind(), StreamErrorKind::Configuration);
    assert_eq!(e.code.as_deref(), Some("401"));
    assert!(
        e.message
            .contains("refused the connection with HTTP 401: check base_url and the key"),
        "{}",
        e.message
    );
    assert!(!e.message.contains(KEY));
    assert!(secs(&waits).is_empty(), "at once");

    let url = answering(
        "HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
    )
    .await;
    let (mut st, waits) = test_stream(
        &url,
        StreamOptions {
            max_reconnects: Some(1),
            ..topics(&["trades"])
        },
    );
    assert_eq!(
        next_err(&mut st).await.kind(),
        StreamErrorKind::GaveUp,
        "a 429 is tried again"
    );
    assert_eq!(secs(&waits), vec![1]);
}

#[tokio::test]
async fn stream_upgrade_with_a_wrong_accept_is_retried() {
    // A 101 whose Sec-WebSocket-Accept does not answer the key sent: not a
    // WebSocket server, or not one that read the request.
    let url = answering("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n").await;
    let (mut st, waits) = test_stream(
        &url,
        StreamOptions {
            max_reconnects: Some(1),
            ..topics(&["trades"])
        },
    );
    let e = next_err(&mut st).await;
    assert_eq!(e.kind(), StreamErrorKind::GaveUp);
    assert!(
        e.message
            .ends_with("the upgrade's answer has the wrong Sec-WebSocket-Accept"),
        "{}",
        e.message
    );
    assert_eq!(secs(&waits), vec![1]);
}

#[tokio::test]
async fn stream_certificate_failure_is_final() {
    let (url, _cert, task) = tls_feed().await;
    let (mut st, waits) = test_stream(&url, topics(&["trades"]));
    let e = next_err(&mut st).await;
    assert_eq!(e.kind(), StreamErrorKind::Configuration);
    assert!(
        e.message
            .starts_with("the live feed's TLS certificate could not be verified"),
        "{}",
        e.message
    );
    assert!(secs(&waits).is_empty(), "never tried again");
    task.abort();

    // With the certificate trusted, the same feed connects.
    let (url, cert, task) = tls_feed().await;
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert).unwrap();
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let (mut hooks, _) = quick_hooks();
    hooks.tls = Some(Arc::new(config));
    let mut st = stream_with(&url, topics(&["trades"]), hooks);
    let closer = st.closer();
    let reader = tokio::spawn(async move {
        let _ = timeout(WAIT, st.next()).await;
    });
    let sub = timeout(WAIT, task)
        .await
        .unwrap()
        .unwrap()
        .expect("the subscribe over TLS");
    assert_eq!(sub["op"], "subscribe");
    closer.close();
    reader.await.unwrap();
}

#[tokio::test]
async fn stream_replay_limited() {
    let mut feed = FakeFeed::start().await;
    let headers = feed.headers.clone();
    let (mut st, waits) = test_stream(&feed.url, topics(&["trades"]));
    let (go, gone) = oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let mut c = feed.conn().await;
        c.open(5).await;
        c.event(6, "trade", trade("0x6", 0)).await;
        gone.await.unwrap();
        drop(c);
        let mut c = feed.conn().await;
        c.hello(9).await;
        let sub = c.subscribe().await;
        c.error(
            "replay_limited",
            "Replays are limited to 2 a minute and 12 an hour; try again in 7 seconds.",
        )
        .await;
        let again = c.subscribe().await;
        c.subscribed().await;
        c.event(7, "trade", trade("0x7", 0)).await;
        (sub, again, c)
    });
    assert_eq!(next_msg(&mut st).await.seq, Some(6));
    go.send(()).unwrap();
    let refusal = next_msg(&mut st).await;
    assert_eq!(
        (refusal.op.as_str(), refusal.code.as_deref()),
        ("error", Some("replay_limited")),
        "handed over before the wait"
    );
    assert_eq!(next_msg(&mut st).await.seq, Some(7));
    let (sub, again, _c) = server.await.unwrap();
    assert_eq!(sub["resume_from"], 6);
    assert_eq!(again["resume_from"], 6);
    assert_eq!(
        secs(&waits),
        vec![1, 7],
        "the drop's backoff, then the wait named"
    );
    assert_eq!(
        headers.lock().unwrap().len(),
        2,
        "the refusal is retried on its connection"
    );
}

#[tokio::test]
async fn stream_replay_limited_counts_toward_max_reconnects() {
    let mut feed = FakeFeed::start().await;
    let (mut st, waits) = test_stream(
        &feed.url,
        StreamOptions {
            max_reconnects: Some(2),
            resume_from: Some(5),
            ..topics(&["trades"])
        },
    );
    let server = tokio::spawn(async move {
        let mut c = feed.conn().await;
        c.hello(50).await;
        c.subscribe().await;
        c.error(
            "replay_limited",
            "too many replays: the next one is allowed in 37 seconds",
        )
        .await;
        assert_eq!(
            c.subscribe().await["resume_from"],
            5,
            "sent again on the same connection"
        );
        c.error("replay_limited", "too many replays").await;
        c.subscribe().await;
        c.error("replay_limited", "too many replays: in 12 seconds")
            .await;
        c
    });
    for _ in 0..3 {
        assert_eq!(
            next_msg(&mut st).await.code.as_deref(),
            Some("replay_limited"),
            "handed over before the wait"
        );
    }
    let e = next_err(&mut st).await;
    assert_eq!(e.kind(), StreamErrorKind::GaveUp);
    assert_eq!(e.code.as_deref(), Some("replay_limited"));
    assert!(
        e.message
            .starts_with("the live feed refused 3 replays in a row"),
        "{}",
        e.message
    );
    assert_eq!(
        secs(&waits),
        vec![37, 1],
        "the wait the message names, else 1 s"
    );
    drop(server.await.unwrap());
}

#[tokio::test]
async fn stream_not_ready_waits_then_subscribes_again() {
    let mut feed = FakeFeed::start().await;
    let (mut st, waits) = test_stream(&feed.url, topics(&["trades"]));
    let server = tokio::spawn(async move {
        let mut c = feed.conn().await;
        c.hello(1).await;
        c.subscribe().await;
        c.error("not_ready", "the server is starting").await;
        c.subscribe().await;
        c.error("not_ready", "the server is starting").await;
        c.subscribe().await;
        c.subscribed().await;
        c.event(2, "trade", trade("0x1", 0)).await;
        c
    });
    assert_eq!(
        next_msg(&mut st).await.seq,
        Some(2),
        "not_ready is not handed over"
    );
    assert_eq!(secs(&waits), vec![1, 2], "the failure backoff");
    drop(server.await.unwrap());

    // It counts toward max_reconnects as a failed connection does.
    let mut feed = FakeFeed::start().await;
    let (mut st, _) = test_stream(
        &feed.url,
        StreamOptions {
            max_reconnects: Some(1),
            ..topics(&["trades"])
        },
    );
    let server = tokio::spawn(async move {
        let mut c = feed.conn().await;
        c.hello(1).await;
        c.subscribe().await;
        c.error("not_ready", "the server is starting").await;
        c.subscribe().await;
        c.error("not_ready", "the server is still starting").await;
        c
    });
    let e = next_err(&mut st).await;
    assert_eq!(e.kind(), StreamErrorKind::GaveUp);
    assert_eq!(
        e.message,
        "the live feed did not answer after 2 tries: the server is still starting"
    );
    drop(server.await.unwrap());
}

#[tokio::test]
async fn stream_connection_limit() {
    // On the stream's first connection, it ends the stream.
    let mut feed = FakeFeed::start().await;
    let (mut st, _) = test_stream(&feed.url, topics(&["trades"]));
    let server = tokio::spawn(async move {
        let mut c = feed.conn().await;
        c.hello(0).await;
        c.subscribe().await;
        c.error("connection_limit", "Builder holds 3 connections.")
            .await;
        c
    });
    let e = next_err(&mut st).await;
    assert_eq!(e.kind(), StreamErrorKind::ForbiddenPlan);
    assert_eq!(e.code.as_deref(), Some("connection_limit"));
    drop(server.await.unwrap());

    // On a reconnect, it is tried again for two minutes from the first
    // refusal: the stream's own connection, moved, may still count.
    let t0 = Instant::now();
    let clock = Arc::new(Mutex::new(t0));
    let (mut hooks, waits) = quick_hooks();
    let c2 = clock.clone();
    hooks.now = Arc::new(move || *c2.lock().unwrap());
    let mut feed = FakeFeed::start().await;
    let mut st = stream_with(&feed.url, topics(&["trades"]), hooks);
    // The server moves the clock before each refusal.
    let at = move |secs: u64| *clock.lock().unwrap() = t0 + Duration::from_secs(secs);
    let server = tokio::spawn(async move {
        let mut c = feed.conn().await;
        c.open(1).await;
        c.event(2, "trade", trade("0x1", 0)).await;
        c.close(4008, "connection limit").await;
        let mut c = feed.conn().await;
        c.hello(2).await;
        c.subscribe().await;
        at(60);
        c.error(
            "connection_limit",
            "your account holds its plan's connections",
        )
        .await;
        let c = feed.conn().await;
        at(121);
        c.close(4008, "connection limit").await;
        feed
    });
    assert_eq!(next_msg(&mut st).await.seq, Some(2));
    let e = next_err(&mut st).await;
    assert_eq!(e.kind(), StreamErrorKind::ForbiddenPlan);
    assert_eq!(e.code.as_deref(), Some("4008"));
    assert_eq!(
        secs(&waits),
        vec![1, 2],
        "tried again twice, then given up after two minutes"
    );
    drop(server.await.unwrap());
}

#[tokio::test]
async fn stream_topic_not_in_plan() {
    // On a connection's first subscribe, it ends the stream, with the
    // upgrade link; so do unknown_plan and unknown_topic.
    for (code, kind) in [
        ("topic_not_in_plan", StreamErrorKind::ForbiddenPlan),
        ("unknown_plan", StreamErrorKind::ForbiddenPlan),
        ("unknown_topic", StreamErrorKind::InvalidRequest),
    ] {
        let mut feed = FakeFeed::start().await;
        let (mut st, _) = test_stream(&feed.url, topics(&["trades", "event_spread"]));
        let server = tokio::spawn(async move {
            let mut c = feed.conn().await;
            c.hello(1).await;
            c.subscribe().await;
            c.send(json!({"op": "error", "code": code, "message": "topic event_spread needs Pro", "upgrade_url": "https://www.skewtape.com/#pricing"})).await;
            c
        });
        let e = next_err(&mut st).await;
        assert_eq!(e.kind(), kind, "{code}");
        assert_eq!(
            e.upgrade_url.as_deref(),
            Some("https://www.skewtape.com/#pricing")
        );
        drop(server.await.unwrap());
    }

    // After it, each is handed over, and a topic the plan took away is left
    // out of the next subscription.
    let mut feed = FakeFeed::start().await;
    let (mut st, _) = test_stream(&feed.url, topics(&["trades", "event_spread"]));
    let server = tokio::spawn(async move {
        let mut c = feed.conn().await;
        c.open(1).await;
        c.error("topic_not_in_plan", "topic event_spread needs Pro")
            .await;
        c.error("unknown_topic", "later").await;
        c.event(2, "trade", trade("0x2", 0)).await;
        c.close(1011, "internal").await;
        let mut c = feed.conn().await;
        let sub = c.open(3).await;
        c.event(3, "trade", trade("0x3", 0)).await;
        (sub, c)
    });
    let lost = next_msg(&mut st).await;
    assert_eq!(lost.code.as_deref(), Some("topic_not_in_plan"));
    assert_eq!(
        next_msg(&mut st).await.code.as_deref(),
        Some("unknown_topic")
    );
    assert_eq!(next_msg(&mut st).await.seq, Some(2));
    assert_eq!(next_msg(&mut st).await.seq, Some(3));
    let (sub, _c) = server.await.unwrap();
    assert_eq!(sub["topics"], json!(["trades"]));
}

#[tokio::test]
async fn stream_final_error_codes() {
    for (code, kind) in [
        ("unauthorized", StreamErrorKind::Authentication),
        ("lookup_rate_limited", StreamErrorKind::Authentication),
        ("plan_no_feed", StreamErrorKind::ForbiddenPlan),
        ("venue_blocked", StreamErrorKind::Blocked),
        ("invalid_subscription", StreamErrorKind::InvalidRequest),
        ("unknown_op", StreamErrorKind::InvalidRequest),
        ("bad_message", StreamErrorKind::InvalidRequest),
    ] {
        let mut feed = FakeFeed::start().await;
        let (mut st, waits) = test_stream(&feed.url, topics(&["trades"]));
        let server = tokio::spawn(async move {
            let mut c = feed.conn().await;
            c.open(0).await;
            c.send(json!({"op": "error", "code": code, "message": format!("the {code} message"), "docs_url": format!("https://docs.skewtape.com/errors#{code}"), "upgrade_url": "https://www.skewtape.com/#pricing"})).await;
            c
        });
        let e = next_err(&mut st).await;
        assert_eq!(e.kind(), kind, "{code}");
        assert_eq!(e.code.as_deref(), Some(code));
        assert_eq!(e.message, format!("the {code} message"));
        assert_eq!(
            e.docs_url,
            Some(format!("https://docs.skewtape.com/errors#{code}"))
        );
        assert_eq!(
            e.upgrade_url.as_deref(),
            Some("https://www.skewtape.com/#pricing")
        );
        assert!(st.next().await.is_none(), "{code}: the stream ended");
        assert!(secs(&waits).is_empty(), "{code}: at once");
        drop(server.await.unwrap());
    }
}

#[tokio::test]
async fn stream_reconnect_error_codes() {
    // The server closes after them: the stream reconnects.
    for code in ["slow_consumer", "connection_expired", "internal"] {
        let mut feed = FakeFeed::start().await;
        let (mut st, waits) = test_stream(&feed.url, topics(&["trades"]));
        let server = tokio::spawn(async move {
            let mut c = feed.conn().await;
            c.open(0).await;
            c.error(code, "reconnect").await;
            let mut c = feed.conn().await;
            c.open(0).await;
            c.event(1, "trade", trade("0x1", 0)).await;
            c
        });
        assert_eq!(next_msg(&mut st).await.seq, Some(1), "{code}");
        assert_eq!(secs(&waits), vec![1], "{code}");
        drop(server.await.unwrap());
    }
}

#[tokio::test]
async fn stream_hands_over_the_codes_that_do_not_end_it() {
    // superseded, and a code this version does not know: the connection
    // goes on.
    let mut feed = FakeFeed::start().await;
    let headers = feed.headers.clone();
    let (mut st, waits) = test_stream(&feed.url, topics(&["trades"]));
    let server = tokio::spawn(async move {
        let mut c = feed.conn().await;
        c.open(1).await;
        c.error("superseded", "a later subscription replaced this one")
            .await;
        c.error("brand_new_code", "something new").await;
        c.event(2, "trade", trade("0x1", 0)).await;
        c
    });
    assert_eq!(next_msg(&mut st).await.code.as_deref(), Some("superseded"));
    assert_eq!(
        next_msg(&mut st).await.code.as_deref(),
        Some("brand_new_code")
    );
    assert_eq!(next_msg(&mut st).await.seq, Some(2));
    assert!(secs(&waits).is_empty());
    assert_eq!(headers.lock().unwrap().len(), 1);
    drop(server.await.unwrap());
}

/// A fill of a trades_batch, its venue the event's.
fn fill(tx: &str, index: i64) -> Value {
    json!({"tx_hash": tx, "log_index": index})
}

#[tokio::test]
async fn stream_dedupes_trades() {
    let mut feed = FakeFeed::start().await;
    let (mut st, _) = test_stream(&feed.url, topics(&["trades"]));
    let server = tokio::spawn(async move {
        let mut c = feed.conn().await;
        c.open(0).await;
        c.event(1, "trade", fill("0xAB", 1)).await;
        c.event(1, "trade", fill("0xcd", 9)).await; // the same seq
        c.event(2, "trade", fill("0xab", 1)).await; // the same trade, by identity
        c.event(
            3,
            "trades_batch",
            json!({"count": 3, "fills": [fill("0xab", 1), fill("0xcd", 2), fill("0xef", 3)]}),
        )
        .await;
        c.event(
            4,
            "trade_withdrawn",
            json!({"tx_hash": "0xcd", "log_index": 2, "reason": "reorg"}),
        )
        .await;
        c.event(5, "trade", fill("0xCD", 2)).await; // sent again after its withdrawal
        c.event(
            6,
            "trades_batch",
            json!({"count": 1, "fills": [fill("0xef", 3)]}),
        )
        .await; // every fill handed over before
        c.event(7, "trade", trade("0x7", 0)).await;
        c
    });
    assert_eq!(next_msg(&mut st).await.seq, Some(1));
    let batch = next_msg(&mut st).await;
    assert_eq!(batch.seq, Some(3));
    assert_eq!(
        batch.payload,
        json!({"count": 2, "fills": [fill("0xcd", 2), fill("0xef", 3)]}),
        "the fill handed over before is dropped"
    );
    assert_eq!(batch.raw["payload"], batch.payload, "in raw too");
    assert_eq!(batch.raw["seq"], 3);
    let withdrawn = next_msg(&mut st).await;
    assert_eq!(
        (withdrawn.seq, withdrawn.kind.as_deref()),
        (Some(4), Some("trade_withdrawn"))
    );
    assert_eq!(next_msg(&mut st).await.seq, Some(5));
    assert_eq!(next_msg(&mut st).await.seq, Some(7));
    assert_eq!(st.last_seq(), Some(7));
    drop(server.await.unwrap());
}

#[test]
fn trade_set_keeps_the_newest() {
    let key = |s: &str| ("polymarket".to_string(), s.to_string(), 0);
    let mut seen = Seen::new(2);
    seen.remember(key("a"));
    seen.remember(key("b"));
    seen.remember(key("c"));
    assert!(!seen.contains(&key("a")), "the oldest is the one dropped");
    assert!(seen.contains(&key("b")) && seen.contains(&key("c")));
    seen.forget(&key("b"));
    seen.remember(key("b"));
    seen.remember(key("d"));
    assert!(
        !seen.contains(&key("c")),
        "a forgotten identity added again is new"
    );
    assert!(seen.contains(&key("b")) && seen.contains(&key("d")));

    // Forgotten identities do not hold the queue past twice the bound.
    let mut seen = Seen::new(2);
    for i in 0..50 {
        let k = key(&i.to_string());
        seen.remember(k.clone());
        seen.forget(&k);
    }
    assert!(seen.order.len() <= 4, "{}", seen.order.len());
}

#[tokio::test]
async fn stream_reconnects_after_two_silent_heartbeats() {
    let mut feed = FakeFeed::start().await;
    let (mut st, waits) = test_stream(&feed.url, topics(&["trades"]));
    let server = tokio::spawn(async move {
        let mut c = feed.conn().await;
        c.send(json!({"op": "hello", "seq": 1, "heartbeat_seconds": 0.05}))
            .await;
        c.subscribe().await;
        c.subscribed().await;
        assert_eq!(
            c.recv_any().await,
            json!({"op": "ping"}),
            "a ping a heartbeat"
        );
        // Silent from now on: the client gives up on this connection.
        let mut c2 = feed.conn().await;
        c2.open(1).await;
        c2.event(2, "trade", trade("0x1", 0)).await;
        (c, c2)
    });
    assert_eq!(next_msg(&mut st).await.seq, Some(2));
    assert_eq!(
        secs(&waits),
        vec![1],
        "a stale connection reconnects after the backoff"
    );
    drop(server.await.unwrap());
}

#[tokio::test]
async fn stream_reconnects_when_the_caller_falls_behind() {
    let (mut hooks, waits) = quick_hooks();
    hooks.max_buffered = 3;
    let mut feed = FakeFeed::start().await;
    let mut st = stream_with(&feed.url, topics(&["trades"]), hooks);
    let server = tokio::spawn(async move {
        let mut c = feed.conn().await;
        c.open(0).await;
        for seq in 1..=10 {
            // The client may have dropped the connection already.
            let text = event(seq, "trade", trade(&format!("0x{seq}"), 0)).to_string();
            let _ = c.ws.send(Message::Text(text.into())).await;
        }
        let mut c2 = feed.conn().await;
        c2.hello(10).await;
        let sub = c2.subscribe().await;
        c2.subscribed().await;
        let from = sub["resume_from"].as_i64().unwrap();
        for seq in from + 1..=10 {
            let mut t = trade(&format!("0x{seq}"), 0);
            t["second"] = true.into();
            c2.event(seq, "trade", t).await;
        }
        c2.event(100, "trade", trade("0x100", 0)).await;
        (from, c, c2)
    });
    assert_eq!(next_msg(&mut st).await.seq, Some(1));
    // Hold the stream until its reader has stopped at the buffer's bound.
    timeout(WAIT, async {
        while !st.conn.as_ref().is_some_and(|c| c.task.is_finished()) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the reader stops at the buffer's bound");
    // The next connection holds as many as a stream does.
    st.hooks.max_buffered = MAX_BUFFERED;
    let mut got = Vec::new();
    let mut before_second = None;
    for _ in 0..10 {
        let msg = next_msg(&mut st).await;
        if before_second.is_none() && msg.payload["second"] == true {
            before_second = got.last().copied();
        }
        got.push(msg.seq.unwrap());
    }
    assert_eq!(
        got,
        [2, 3, 4, 5, 6, 7, 8, 9, 10, 100],
        "none missed, none twice"
    );
    let (from, _c, _c2) = server.await.unwrap();
    assert!(from < 10, "the connection ended before the last event");
    assert_eq!(
        Some(from),
        before_second,
        "resumed from the event handed over just before"
    );
    assert_eq!(secs(&waits), vec![1]);
}

#[tokio::test]
async fn stream_unreadable_message_is_final() {
    let long = format!("<html>{}</html>", "x".repeat(400));
    for (text, quoted) in [
        (long.clone(), long[..200].to_string()),
        (r#"{"seq":2}"#.to_string(), r#"{"seq":2}"#.to_string()),
    ] {
        let mut feed = FakeFeed::start().await;
        let (mut st, _) = test_stream(&feed.url, topics(&["trades"]));
        let sent = text.clone();
        let server = tokio::spawn(async move {
            let mut c = feed.conn().await;
            c.open(1).await;
            c.send_text(&sent).await;
            c
        });
        let e = next_err(&mut st).await;
        assert_eq!(e.kind(), StreamErrorKind::Unreadable, "{text}");
        assert_eq!(
            e.message,
            format!("the live feed sent a message this client cannot read: {quoted}"),
            "at most 200 characters"
        );
        assert!(st.next().await.is_none());
        drop(server.await.unwrap());
    }
}

#[tokio::test]
async fn stream_leaves_out_pongs_and_unknown_messages() {
    let mut feed = FakeFeed::start().await;
    let (mut st, _) = test_stream(&feed.url, topics(&["trades"]));
    let server = tokio::spawn(async move {
        let mut c = feed.conn().await;
        c.open(1).await;
        c.send(json!({"op": "pong", "seq": 1})).await;
        c.send(json!({"op": "a_new_op"})).await;
        c.event(2, "trade", trade("0x1", 0)).await;
        c
    });
    assert_eq!(next_msg(&mut st).await.seq, Some(2));
    drop(server.await.unwrap());
}

#[tokio::test]
async fn stream_a_working_connection_resets_the_backoff() {
    let mut feed = FakeFeed::start().await;
    let (mut st, waits) = test_stream(&feed.url, topics(&["trades"]));
    let server = tokio::spawn(async move {
        drop(feed.conn().await); // fails before hello
        drop(feed.conn().await);
        let mut c = feed.conn().await;
        c.open(1).await;
        c.event(2, "trade", trade("0x1", 0)).await;
        drop(c);
        let mut c = feed.conn().await;
        c.open(2).await;
        c.event(3, "trade", trade("0x2", 0)).await;
        c
    });
    assert_eq!(next_msg(&mut st).await.seq, Some(2));
    assert_eq!(next_msg(&mut st).await.seq, Some(3));
    assert_eq!(
        secs(&waits),
        vec![1, 2, 1],
        "the subscribed connection starts the count again"
    );
    drop(server.await.unwrap());
}

#[tokio::test]
async fn stream_close_ends_a_wait_and_a_read() {
    // A wait: real waits, the next one 30 s.
    let url = dead_url().await;
    let hooks = Hooks {
        jitter: Arc::new(|| 1.0),
        ..Hooks::default()
    };
    let mut st = stream_with(&url, topics(&["trades"]), hooks);
    st.failures = 5;
    let closer = st.closer();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        closer.close();
    });
    let start = Instant::now();
    assert!(timeout(WAIT, st.next()).await.unwrap().is_none());
    assert!(
        start.elapsed() < Duration::from_secs(5),
        "{:?}",
        start.elapsed()
    );

    // A handshake the server never answers.
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let held = tokio::spawn(async move {
        let (tcp, _) = l.accept().await.unwrap();
        tokio::time::sleep(WAIT).await;
        drop(tcp);
    });
    let (mut st, waits) = test_stream(&format!("ws://{addr}{FEED_PATH}"), topics(&["trades"]));
    let closer = st.closer();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        closer.close();
    });
    assert!(timeout(WAIT, st.next()).await.unwrap().is_none());
    assert!(secs(&waits).is_empty());
    held.abort();

    // A dial left running by a cut call: close() stops it, and so does
    // dropping the stream. The feed sees the connection end.
    for by_drop in [false, true] {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap();
        let ended = tokio::spawn(async move {
            let (mut tcp, _) = l.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            // The upgrade request, then the end, never answered.
            timeout(Duration::from_secs(2), async {
                while tcp.read(&mut buf).await.unwrap_or(0) > 0 {}
            })
            .await
            .is_ok()
        });
        let (mut st, _) = test_stream(&format!("ws://{addr}{FEED_PATH}"), topics(&["trades"]));
        assert!(timeout(Duration::from_millis(100), st.next())
            .await
            .is_err());
        if by_drop {
            drop(st);
        } else {
            st.close().await;
        }
        assert!(ended.await.unwrap(), "by_drop={by_drop}: the dial ended");
    }

    // A read: the connection closes, and every later call says the stream
    // ended.
    let mut feed = FakeFeed::start().await;
    let (mut st, _) = test_stream(&feed.url, topics(&["trades"]));
    let server = tokio::spawn(async move {
        let mut c = feed.conn().await;
        c.open(1).await;
        c.event(2, "trade", trade("0x1", 0)).await;
        c.event(3, "trade", trade("0x2", 0)).await;
        // The client's close reaches the server.
        loop {
            match timeout(WAIT, c.ws.next()).await.expect("the close in time") {
                Some(Ok(Message::Close(f))) => return f.map(|f| f.reason.to_string()),
                Some(Ok(_)) => {}
                other => panic!("{other:?}"),
            }
        }
    });
    assert_eq!(next_msg(&mut st).await.seq, Some(2));
    st.close().await;
    assert!(st.next().await.is_none());
    assert!(st.next().await.is_none());
    assert_eq!(
        st.last_seq(),
        Some(2),
        "a message read after close is not handled"
    );
    assert_eq!(
        server.await.unwrap().as_deref(),
        Some("closed by the client")
    );
}

#[tokio::test]
async fn goodbye_sends_the_streams_close() {
    // A connection whose stream went while it read: the close the stream
    // sent goes, past what it queued before.
    let frame = CloseFrame {
        code: CloseCode::Normal,
        reason: "closed by the client".into(),
    };
    let (tx, mut out) = mpsc::unbounded_channel();
    tx.send(Message::Text(r#"{"op":"subscribe"}"#.into()))
        .unwrap();
    tx.send(Message::Close(Some(frame.clone()))).unwrap();
    let mut sent: Vec<Message> = Vec::new();
    goodbye(&mut sent, &mut out).await;
    assert_eq!(sent, vec![Message::Close(Some(frame))]);

    // None waiting: a plain close.
    let (_tx, mut out) = mpsc::unbounded_channel();
    let mut sent: Vec<Message> = Vec::new();
    goodbye(&mut sent, &mut out).await;
    assert_eq!(sent, vec![Message::Close(None)]);

    // The connection's task: a message read once its stream has gone ends
    // the connection with a close, not a reset.
    let mut feed = FakeFeed::start().await;
    let ws = open_socket(&feed.url, &ApiKey(KEY.into()), "skewtape-rust/test", None)
        .await
        .ok()
        .expect("the fake feed's upgrade");
    let (items_tx, items) = mpsc::unbounded_channel();
    let (_out_tx, out) = mpsc::unbounded_channel();
    let task = tokio::spawn(run_connection(
        ws,
        items_tx,
        out,
        Arc::new(AtomicUsize::new(0)),
        MAX_BUFFERED,
        HEARTBEAT_DEFAULT,
    ));
    drop(items);
    let mut c = feed.conn().await;
    c.hello(1).await;
    let got = timeout(WAIT, c.ws.next()).await.expect("an answer in time");
    assert!(matches!(got, Some(Ok(Message::Close(None)))), "{got:?}");
    timeout(WAIT, task).await.unwrap().unwrap();
}

#[tokio::test]
async fn stream_caller_timeout_bounds_one_next() {
    // A read: the connection goes on, and the next call reads on from it.
    let mut feed = FakeFeed::start().await;
    let headers = feed.headers.clone();
    let (mut st, _) = test_stream(&feed.url, topics(&["trades"]));
    let (go, gone) = oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let mut c = feed.conn().await;
        c.open(0).await;
        c.event(1, "trade", trade("0x1", 0)).await;
        gone.await.unwrap();
        c.event(2, "trade", trade("0x2", 0)).await;
        c
    });
    assert_eq!(next_msg(&mut st).await.seq, Some(1));
    assert!(
        timeout(Duration::from_millis(100), st.next())
            .await
            .is_err(),
        "nothing to read yet"
    );
    go.send(()).unwrap();
    assert_eq!(next_msg(&mut st).await.seq, Some(2));
    assert_eq!(headers.lock().unwrap().len(), 1, "one connection");
    drop(server.await.unwrap());

    // A wait: a refused replay is counted once, and the next call waits
    // only what is left, then subscribes again.
    let (hooks, waits, release, clock) = held_hooks();
    let t0 = *clock.lock().unwrap();
    let mut feed = FakeFeed::start().await;
    let headers = feed.headers.clone();
    let mut st = stream_with(
        &feed.url,
        StreamOptions {
            max_reconnects: Some(1),
            ..topics(&["trades"])
        },
        hooks,
    );
    let server = tokio::spawn(async move {
        let mut c = feed.conn().await;
        c.hello(9).await;
        c.subscribe().await;
        c.error("replay_limited", "try again in 30 seconds").await;
        let again = c.subscribe().await;
        c.subscribed().await;
        c.event(10, "trade", trade("0x10", 0)).await;
        (again, c)
    });
    assert_eq!(
        next_msg(&mut st).await.code.as_deref(),
        Some("replay_limited")
    );
    drop_in_wait(&mut st, &waits, 1).await;
    *clock.lock().unwrap() = t0 + Duration::from_secs(20);
    release.send_replace(true);
    assert_eq!(next_msg(&mut st).await.seq, Some(10), "counted once");
    let (again, _c) = server.await.unwrap();
    assert_eq!(again["op"], "subscribe");
    assert_eq!(
        *waits.lock().unwrap(),
        vec![Duration::from_secs(30), Duration::from_secs(10)],
        "the second call waits what is left"
    );
    assert_eq!(headers.lock().unwrap().len(), 1, "on the same connection");

    // A backoff: once it has passed, the next call connects with no wait.
    let (hooks, waits, release, clock) = held_hooks();
    let t0 = *clock.lock().unwrap();
    let mut feed = FakeFeed::start().await;
    let headers = feed.headers.clone();
    let mut st = stream_with(&feed.url, topics(&["trades"]), hooks);
    let server = tokio::spawn(async move {
        drop(feed.conn().await); // fails before hello
        let mut c = feed.conn().await;
        c.open(1).await;
        c.event(2, "trade", trade("0x2", 0)).await;
        c
    });
    drop_in_wait(&mut st, &waits, 1).await;
    assert_eq!(headers.lock().unwrap().len(), 1);
    *clock.lock().unwrap() = t0 + Duration::from_secs(5);
    assert_eq!(next_msg(&mut st).await.seq, Some(2));
    assert_eq!(
        *waits.lock().unwrap(),
        vec![Duration::from_secs(1)],
        "past the backoff: no wait left"
    );
    drop(release);
    drop(server.await.unwrap());
}

/// A logger that keeps every record, to check the key never reaches one.
struct Keep(Mutex<Vec<String>>);

impl log::Log for Keep {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }
    fn log(&self, record: &log::Record<'_>) {
        // Every test's records come here: a lock poisoned by one must not
        // fail the others.
        self.0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(format!("{} {}", record.target(), record.args()));
    }
    fn flush(&self) {}
}

static LOGS: std::sync::OnceLock<&'static Keep> = std::sync::OnceLock::new();

/// A server that takes each connection and never answers its upgrade,
/// counting them.
async fn silent_feed() -> (String, Arc<AtomicUsize>, JoinHandle<()>) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = l.local_addr().unwrap();
    let accepts = Arc::new(AtomicUsize::new(0));
    let taken = accepts.clone();
    let task = tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((tcp, _)) = l.accept().await {
            taken.fetch_add(1, Ordering::Relaxed);
            held.push(tcp);
        }
    });
    (format!("ws://{addr}{FEED_PATH}"), accepts, task)
}

/// Calls next, each call cut at `each`, until one returns (within WAIT in
/// all): what it returned, and how many calls were cut.
async fn next_in_short_calls(
    st: &mut Stream,
    each: Duration,
) -> (Option<Result<FeedMessage, StreamError>>, usize) {
    let start = Instant::now();
    let mut cut = 0;
    loop {
        assert!(start.elapsed() < WAIT, "no answer in {WAIT:?}");
        match timeout(each, st.next()).await {
            Ok(r) => return (r, cut),
            Err(_) => cut += 1,
        }
    }
}

#[tokio::test]
async fn stream_a_slow_upgrade_connects_under_short_calls() {
    // Each call is cut at 300 ms; the feed answers the upgrade after
    // 500 ms. The dial is the stream's: the next call takes it up.
    let mut feed = FakeFeed::start_slow(Duration::from_millis(500)).await;
    let accepts = feed.accepts.clone();
    let (mut st, waits) = test_stream(&feed.url, topics(&["trades"]));
    let server = tokio::spawn(async move {
        let mut c = feed.conn().await;
        let sub = c.open(1).await;
        c.event(2, "trade", trade("0x2", 0)).await;
        (sub, c)
    });
    let (got, cut) = next_in_short_calls(&mut st, Duration::from_millis(300)).await;
    assert_eq!(got.expect("a message").expect("no error").seq, Some(2));
    assert!(cut >= 1, "a call was cut during the upgrade");
    assert_eq!(
        accepts.load(Ordering::Relaxed),
        1,
        "one dial for all the calls"
    );
    assert!(secs(&waits).is_empty(), "no failure, so no backoff");
    let (sub, _c) = server.await.unwrap();
    assert_eq!(sub["op"], "subscribe", "subscribed once connected");
}

#[tokio::test]
async fn stream_an_upgrade_never_answered_gives_up_under_short_calls() {
    // Each call is cut at 150 ms; the open timeout is 400 ms and the feed
    // never answers. Each dial runs to its timeout, counts as a failure
    // and waits the backoff, whatever the calls: max_reconnects ends it.
    let (url, accepts, held) = silent_feed().await;
    let (mut hooks, waits) = quick_hooks();
    hooks.open_timeout = Duration::from_millis(400);
    let mut st = stream_with(
        &url,
        StreamOptions {
            max_reconnects: Some(1),
            ..topics(&["trades"])
        },
        hooks,
    );
    let (got, cut) = next_in_short_calls(&mut st, Duration::from_millis(150)).await;
    let e = match got {
        Some(Err(e)) => e,
        other => panic!("expected an error, got {other:?}"),
    };
    assert_eq!(e.kind(), StreamErrorKind::GaveUp);
    assert_eq!(
        e.message,
        "the live feed did not answer after 2 tries: the connection did not open in 400ms"
    );
    assert!(cut >= 4, "{cut} calls cut");
    assert_eq!(
        accepts.load(Ordering::Relaxed),
        2,
        "a dial a try, not a call"
    );
    assert_eq!(secs(&waits), vec![1], "the backoff between the two");
    // The end is the stream's, not a timeout: no source a caller could take
    // for its own timeout, and the call after it returns at once.
    assert!(std::error::Error::source(&e).is_none());
    assert!(
        matches!(
            timeout(Duration::from_millis(150), st.next()).await,
            Ok(None)
        ),
        "a loop going on after its own timeouts sees the end"
    );
    held.abort();
}

#[tokio::test]
async fn stream_reconnects_when_no_hello_comes() {
    // A connection that upgrades and never says hello is given up after two
    // heartbeats from the upgrade, with nothing sent on it before hello.
    let (mut hooks, waits) = quick_hooks();
    hooks.heartbeat = Duration::from_millis(50);
    let mut feed = FakeFeed::start().await;
    let mut st = stream_with(&feed.url, topics(&["trades"]), hooks.clone());
    let server = tokio::spawn(async move {
        let mut silent = feed.conn().await;
        let mut c = feed.conn().await;
        c.open(1).await;
        c.event(2, "trade", trade("0x2", 0)).await;
        let first = timeout(WAIT, silent.ws.next())
            .await
            .expect("its end in time");
        (first, c)
    });
    assert_eq!(next_msg(&mut st).await.seq, Some(2));
    assert_eq!(
        secs(&waits),
        vec![1],
        "a failed connection: the backoff, then the next"
    );
    let (first, _c) = server.await.unwrap();
    assert!(
        !matches!(first, Some(Ok(Message::Text(_)))),
        "nothing sent before hello: {first:?}"
    );

    // It counts toward max_reconnects, and says why.
    let mut feed = FakeFeed::start().await;
    let mut st = stream_with(
        &feed.url,
        StreamOptions {
            max_reconnects: Some(0),
            ..topics(&["trades"])
        },
        hooks,
    );
    let server = tokio::spawn(async move { feed.conn().await });
    let e = next_err(&mut st).await;
    assert_eq!(e.kind(), StreamErrorKind::GaveUp);
    assert_eq!(
        e.message,
        "the live feed did not answer after 1 tries: no hello in two heartbeats after the upgrade"
    );
    drop(server.await.unwrap());
}

/// Waits until the stream's dial has finished, no call running.
async fn dial_finished(st: &Stream) {
    timeout(WAIT, async {
        while !st.dialing.as_ref().is_some_and(|d| d.is_finished()) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the dial finishes");
}

#[tokio::test]
async fn stream_close_racing_a_finished_dial() {
    // A dial that finished while no call ran, then close(), the closer and
    // a call, or drop: the stream ends with no error, and the feed gets a
    // close frame rather than a reset.
    for how in ["close", "closer", "drop"] {
        let mut feed = FakeFeed::start_slow(Duration::from_millis(150)).await;
        let (mut st, _) = test_stream(&feed.url, topics(&["trades"]));
        assert!(
            timeout(Duration::from_millis(30), st.next()).await.is_err(),
            "{how}: the call is cut in the dial"
        );
        let mut c = feed.conn().await;
        dial_finished(&st).await;
        match how {
            "close" => st.close().await,
            "closer" => {
                st.closer().close();
                assert!(st.next().await.is_none(), "{how}: ended");
                assert!(st.next().await.is_none());
            }
            _ => drop(st),
        }
        let got = timeout(WAIT, c.ws.next()).await.expect("an answer in time");
        assert!(
            matches!(&got, Some(Ok(Message::Close(Some(f)))) if f.reason.as_str() == "closed by the client"),
            "{how}: {got:?}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_closer_racing_a_dial_ends_the_stream() {
    // The closer from another task at every point of a dial: before it,
    // during it, as it finishes, once connected. The call ends with None,
    // never a panic or an error.
    let mut feed = FakeFeed::start().await;
    let url = feed.url.clone();
    let held = tokio::spawn(async move {
        let mut conns = Vec::new();
        while let Some(c) = feed.conns.recv().await {
            conns.push(c);
        }
    });
    for i in 0..200u32 {
        let (mut st, _) = test_stream(&url, topics(&["trades"]));
        let closer = st.closer();
        let call = tokio::spawn(async move { st.next().await.map(|r| r.map(|m| m.op)) });
        for _ in 0..(i % 60) {
            tokio::task::yield_now().await;
        }
        if i % 3 == 0 {
            tokio::time::sleep(Duration::from_micros(u64::from(i) * 10)).await;
        }
        closer.close();
        let got = timeout(WAIT, call)
            .await
            .expect("the call ends")
            .expect("no panic");
        assert!(got.is_none(), "run {i}: {got:?}");
    }
    held.abort();
}

#[tokio::test]
async fn stream_never_shows_the_key() {
    let keep = *LOGS.get_or_init(|| {
        let keep: &'static Keep = Box::leak(Box::new(Keep(Mutex::new(Vec::new()))));
        log::set_logger(keep).unwrap();
        log::set_max_level(log::LevelFilter::Trace);
        keep
    });
    let mut feed = FakeFeed::start().await;
    let base = feed
        .url
        .trim_end_matches(FEED_PATH)
        .replacen("ws://", "http://", 1);
    let sk = crate::Client::builder()
        .base_url(&base)
        .api_key(KEY)
        .build()
        .unwrap();
    let mut st = sk.stream(topics(&["trades"])).unwrap();
    let server = tokio::spawn(async move {
        let mut c = feed.conn().await;
        c.open(1).await;
        c.event(2, "trade", trade("0x1", 0)).await;
        c.close(4001, "unknown key").await;
    });
    assert_eq!(next_msg(&mut st).await.seq, Some(2));
    let e = next_err(&mut st).await;
    server.await.unwrap();
    for shown in [
        format!("{sk:?}"),
        format!("{st:?}"),
        format!("{e}"),
        format!("{e:?}"),
    ] {
        assert!(!shown.contains(KEY), "{shown}");
    }
    assert!(format!("{sk:?}").contains("redacted"));
    let logs = keep.0.lock().unwrap_or_else(|e| e.into_inner()).clone();
    assert!(!logs.is_empty(), "the WebSocket library logged");
    for line in logs.iter() {
        assert!(!line.contains(KEY), "{line}");
    }
}

/// A TLS fake feed for localhost with a certificate of its own: hello, then
/// the client's subscribe.
async fn tls_feed() -> (
    String,
    rustls::pki_types::CertificateDer<'static>,
    JoinHandle<Option<Value>>,
) {
    use tokio_rustls::{rustls::ServerConfig, TlsAcceptor};
    let certified = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let cert = certified.cert.der().clone();
    let key = rustls::pki_types::PrivateKeyDer::Pkcs8(certified.signing_key.serialize_der().into());
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.clone()], key)
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(config));
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    let task = tokio::spawn(async move {
        let (tcp, _) = l.accept().await.ok()?;
        let tls = acceptor.accept(tcp).await.ok()?;
        let mut ws = tokio_tungstenite::accept_async(tls).await.ok()?;
        ws.send(Message::Text(
            json!({"op": "hello", "seq": 1}).to_string().into(),
        ))
        .await
        .ok()?;
        match ws.next().await {
            Some(Ok(Message::Text(t))) => serde_json::from_str(t.as_str()).ok(),
            _ => None,
        }
    });
    (format!("wss://localhost:{port}{FEED_PATH}"), cert, task)
}

#[tokio::test]
async fn stream_options_and_feed_url() {
    assert_eq!(
        feed_url("https://api.skewtape.com/").unwrap(),
        "wss://api.skewtape.com/v1/feed"
    );
    assert_eq!(
        feed_url("http://127.0.0.1:8080").unwrap(),
        "ws://127.0.0.1:8080/v1/feed"
    );
    assert_eq!(
        feed_url("ftp://x").unwrap_err().kind(),
        StreamErrorKind::Configuration
    );

    let mut feed = FakeFeed::start().await;
    let base = feed
        .url
        .trim_end_matches(FEED_PATH)
        .replacen("ws://", "http://", 1);
    let sk = crate::Client::builder()
        .base_url(&base)
        .api_key(KEY)
        .build()
        .unwrap();
    assert_eq!(
        sk.stream(StreamOptions::default()).unwrap_err().message,
        "sk.stream needs at least one topic"
    );
    let mut st = sk
        .stream(StreamOptions {
            topics: vec!["trades".into(), "markets".into()],
            venues: vec!["kalshi".into()],
            markets: vec![MarketRef {
                venue: "polymarket".into(),
                market_id: "0x8b".into(),
            }],
            events: vec!["me_1".into()],
            resume_from: Some(4812300),
            max_reconnects: None,
        })
        .unwrap();
    assert_eq!(st.url(), feed.url);
    let headers = feed.headers.clone();
    let server = tokio::spawn(async move {
        let mut c = feed.conn().await;
        c.hello(4812337).await;
        let sub = c.subscribe().await;
        c.subscribed().await;
        c.event(4812301, "trade", trade("0x1", 0)).await;
        (sub, c)
    });
    assert_eq!(next_msg(&mut st).await.seq, Some(4812301));
    let (sub, _c) = server.await.unwrap();
    assert_eq!(
        sub,
        json!({"op": "subscribe", "topics": ["trades", "markets"], "venues": ["kalshi"],
               "markets": [{"venue": "polymarket", "market_id": "0x8b"}], "events": ["me_1"], "resume_from": 4812300})
    );
    let seen = headers.lock().unwrap().clone();
    assert_eq!(
        seen,
        vec![(
            Some(KEY.to_string()),
            Some(format!("skewtape-rust/{}", crate::VERSION))
        )]
    );
    assert_eq!(st.hello().unwrap().seq, Some(4812337));
    assert_eq!(st.subscribed().unwrap().op, "subscribed");
}
