# Skewtape Rust SDK (beta)

The Rust client for the [Skewtape API](https://docs.skewtape.com): prediction market data across venues, with markets matched across them.

**Beta, and generated.** The calls and types in `src/generated.rs` are generated from the API's OpenAPI spec by [progenitor](https://github.com/oxidecomputer/progenitor) 0.15.1, in its builder style; nobody edits them, and the next release may change them. `src/lib.rs` is the thin hand-written part: the API key, a `User-Agent`, and retries.

## Install

```bash
cargo add skewtape --git https://github.com/skewtape/skewtape-rust
```

The crate is not on crates.io yet, so Cargo takes it from its repository; add `--tag` with a release's tag to pin that release. Rust 1.88 or later. The calls are async, on tokio.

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

**Retries.** A call the API answers 429 with the error code `rate_limited` is retried up to 3 times by `sk.send`, after the response's `Retry-After` in seconds, or one second without it, as the Python and TypeScript SDKs do. A wait longer than 30 seconds is not waited for. Any other error comes back at once: a `quota_exceeded` 429 (the month's quota returns at `resets_at`, so retrying cannot help), a 5xx, and a call that gets no answer. One difference: a 429 whose body is not the API's envelope (a proxy's) is returned as `Error::InvalidResponsePayload`, not retried, since that error carries no status. `Client::builder()` sets `max_retries`, `max_retry_wait`, `timeout` and `base_url`.

**What each request gets** is decided by Skewtape's data policy, per venue: a row may come with fields withheld (`blocked` and `block_reason_code` say why) or be left out. See [Data rights and geoblocking](https://docs.skewtape.com/rights).

**The live feed** is a WebSocket at `wss://api.skewtape.com/v1/feed`, not one of the client's calls: open it with a WebSocket library and send your key in the `X-API-Key` header of the upgrade request. See [Live feed](https://docs.skewtape.com/feed).

## Versions

The major and minor follow the API's version; the patch is the SDK's own. `skewtape::VERSION` is sent in the `User-Agent`.

## For maintainers

The generated client is staged in the tape repository (`sdk/rust`) and regenerated there from the public spec (`scripts/sdk-generate-go-rust.sh`, progenitor locked in `sdk/tools/rust-gen/Cargo.lock`); `scripts/sdk-check-go-rust.sh` fails on any hand edit in `src/generated.rs`. `cargo test` runs the client's tests, among them `tests/testdata.rs`, which decodes each response in `testdata/` (the goldens every Skewtape SDK runs against); `tests/smoke.rs` runs against a deployment when `SKEWTAPE_SMOKE_BASE_URL` and `SKEWTAPE_API_KEY` are set.

## Licence

MIT, copyright 2026 Blockbrainers SAS (Skewtape): see [LICENSE](LICENSE).
