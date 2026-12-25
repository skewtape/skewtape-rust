# skewtape Rust SDK (beta)

The Rust client for the [skewtape API](https://docs.skewtape.com): prediction market data across venues, with markets matched across them.

**Beta, and generated.** The calls and types in `src/generated.rs` are generated from the API's OpenAPI spec by [progenitor](https://github.com/oxidecomputer/progenitor) 0.15.1, in its builder style; nobody edits them, and the next release may change them. `src/lib.rs` is the thin hand-written part: the API key, a `User-Agent`, and retries.

## Install

```bash
cargo add skewtape --git https://github.com/skewtape/skewtape-rust
```

The crate is not on crates.io yet, so Cargo takes it from its repository; add `--tag` with a release's tag to pin that release. Rust 1.88 or later. The calls are async, on tokio.

## Upgrade from 0.1.11 or earlier

From a date the [changelog](https://docs.skewtape.com/changelog) gives, skewtape serves Polymarket US fills, whose `side` is `unknown`: the venue publishes no side. The crate at `v0.1.11` and earlier does not know that value: a call whose response holds it returns `Error::InvalidResponsePayload`, and the whole page is lost. A fee formula it does not name does the same once its rows are served: `cent_bucket_bps`, Myriad's order book, fails a fees list or a quote context call. Move your pin to `v0.1.12` or later before that date:

```bash
cargo add skewtape --git https://github.com/skewtape/skewtape-rust --tag v0.1.12
```

0.1.12 changes the enums once ("Values the API adds later" below): give each `match` on them a wildcard arm, and clone or borrow a value you used to copy.

## Use

```rust
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let sk = skewtape::Client::new()?; // the key from SKEWTAPE_API_KEY, or Client::builder().api_key(...)

    let venues = sk.send(|api| api.list_venues().send()).await?;
    for v in &venues.data {
        println!("{}", v.key);
    }

    let events = sk.send(|api| api.list_matched_events().limit(5).send()).await?;
    for e in &events.data {
        println!("{} {}", e.event_id.as_str(), e.question_canonical);
    }
    Ok(())
}
```

`sk.send` takes a closure that builds the call on the generated client, so it can make it again; `sk.api()` gives the generated client for a call made once. An error from the API is `skewtape::Error::ErrorResponse` with the API's error envelope: `error.code`, `error.message` and `error.docs_url` say what happened and what to do.

**Lists, two ways.** The plain call works as it always has: one generated call reads one page, and its `limit` is that page's size (100 by default, 1,000 at most), so `.limit(5)` above is five events in one call. The answer's `next_cursor` leads to the next page: pass it back with `.cursor(...)`. The other way is `skewtape::List` (from 0.1.13), which runs a call page after page and hands over the items, as the lists of the Python and TypeScript SDKs do. `.limit(n)` is the most items the list returns: reading stops once they are in hand, and each call asks for no more than what is left, so a limit of up to 1,000 is one call. Without it the list is every item, a page a call, each against your plan's monthly calls. `.page_size(n)` (1 to 1,000, 100 by default) is how many items one call asks for: it changes the number of calls, never the items. `.next()` gives one item, `.collect()` all of them, and `.first()` the first in one call.

```rust
let sk = &sk;
let mut markets = skewtape::List::new(|cursor: Option<String>, size| async move {
    let page = sk
        .send(|api| {
            let call = api.list_markets().venue("polymarket").limit(size);
            match &cursor {
                Some(c) => call.cursor(c.as_str()),
                None => call,
            }
            .send()
        })
        .await?
        .into_inner();
    Ok::<_, skewtape::Error<skewtape::types::ErrorEnvelope>>((page.data, page.next_cursor.0))
})
.limit(2)?; // two markets, one call
while let Some(market) = markets.next().await {
    println!("{}", market?.market_id);
}
```

**Retries.** A call the API answers 429 with the error code `rate_limited`, and a GET it answers 503, are retried up to 3 times in all by `sk.send`, after the response's `Retry-After` in seconds, or one second without it, as the Python and TypeScript SDKs do. The API answers 503 when it could not reach its database for a moment (a restart), so the key was neither accepted nor refused; after the retries the 503 comes back as `Error::ErrorResponse`. A wait longer than 30 seconds is not waited for. Any other error comes back at once: a `quota_exceeded` 429 (the month's quota returns at `resets_at`, so retrying cannot help), another 5xx, the download link's POST, `post_download_url` (each link given is logged against your account), and a call that gets no answer. One difference: a 429 or a 503 whose body is not the API's envelope (a proxy's), on a call whose spec lists that status, is returned as `Error::InvalidResponsePayload`, not retried, since that error carries no status. `Client::builder()` sets `max_retries`, `max_retry_wait`, `timeout` and `base_url`.

**What each request gets** is decided by skewtape's data policy, per venue: a row may come with fields withheld (`blocked` and `block_reason_code` say why) or be left out. See [Data rights and geoblocking](https://docs.skewtape.com/rights).

**The live feed.** `sk.stream` subscribes to the [live feed](https://docs.skewtape.com/feed) and keeps it going:

```rust
let mut st = sk.stream(skewtape::StreamOptions {
    topics: vec!["trades".into()],
    venues: vec!["limitless".into()],
    ..Default::default()
})?;
while let Some(msg) = st.next().await {
    let msg = msg?; // a StreamError ends the stream: msg.kind() says what to fix
    if msg.op == "event" && msg.kind.as_deref() == Some("trade") {
        println!("{} {}", msg.seq.unwrap_or_default(), msg.payload);
    }
}
```

It resumes from the last seq it handed you after every reconnect, so you get no gap and no duplicate. It waits 1 s, doubling to 30 s with jitter, after a failed connection, and pings every heartbeat. It drops a trade it gave you already, by `(venue, tx_hash, log_index)`, and in a `trades_batch` the fills it gave you already; a `trade_withdrawn` is handed over and its trade forgotten. It hands you `event`, `snapshot`, `resync` and the errors that leave the connection running; it ends with a `StreamError` on what reconnecting cannot fix, a bad key or a plan without the feed for example. Keep `st.resume_from()` to go on later with `StreamOptions { resume_from, .. }`. `st.next()` is cancel safe: under a timeout or in a `select!`, a call dropped early loses no message, and a connection being opened or a wait it was in goes on at the next call, so short calls still connect, back off and give up as one long call would. `st.closer()` ends it from another task. It runs on tokio, with the TLS the REST client uses, and the key never appears in a log, a `Debug` or an error.

## Values the API adds later

The API adds values to its enums over time: a fill's side gained `unknown`, for a venue that publishes no side (`types::FillSide::Unknown`). Each string enum of `skewtape::types` is `#[non_exhaustive]` and ends with `Unrecognized(String)`, which holds a value this version of the crate does not name, as the API sent it, and writes it back unchanged. So a response never fails on a new value: give a `match` a wildcard arm. Reading an enum from a string never fails either (`"x".parse::<types::FillSide>()` is `Unrecognized("x")`), and the API refuses a filter value it does not know. These enums are not `Copy`: clone one, or borrow it.

## Versions

The major and minor follow the API's version; the patch is the SDK's own. `skewtape::VERSION` is sent in the `User-Agent`.

## For maintainers

The generated client is staged in the tape repository (`sdk/rust`) and regenerated there from the public spec (`scripts/sdk-generate-go-rust.sh`, progenitor locked in `sdk/tools/rust-gen/Cargo.lock`); `scripts/sdk-check-go-rust.sh` fails on any hand edit in `src/generated.rs`. `cargo test` runs the client's tests, among them `tests/testdata.rs`, which decodes each response in `testdata/` (the goldens every skewtape SDK runs against); `tests/smoke.rs` runs against a deployment when `SKEWTAPE_SMOKE_BASE_URL` and `SKEWTAPE_API_KEY` are set.

## Licence

MIT, copyright 2026 Blockbrainers SAS (skewtape): see [LICENSE](LICENSE).
