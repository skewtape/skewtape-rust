//! Each of the API's own responses, as tape's handler tests write them
//! (internal/server/testdata/golden), decodes with the generated client and
//! encodes back to the same JSON, but for nulls (the generated types leave a
//! None out) and how a number is written (1 and 1.0): no field is lost or
//! renamed, and an integer comes back exactly, not rounded by a float. In
//! the tape repository they are next door, and a missing one fails;
//! elsewhere (the SDK repository) the test does nothing.

mod common;
use common::without_nulls;

use std::path::Path;

use skewtape::Client;
use wiremock::{matchers, Mock, MockServer, ResponseTemplate};

const GOLDENS: &str = "../../internal/server/testdata/golden";

/// The golden served by a mock API, None outside tape (no goldens folder);
/// a file missing from the folder fails the test.
async fn serve(file: &str) -> Option<(MockServer, Client, serde_json::Value)> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join(GOLDENS);
    if !dir.is_dir() {
        return None;
    }
    let body = std::fs::read_to_string(dir.join(file))
        .unwrap_or_else(|e| panic!("{file}: a handler golden this test decodes: {e}"));
    let server = MockServer::start().await;
    Mock::given(matchers::method("GET"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(body.clone(), "application/json"))
        .mount(&server)
        .await;
    let sk = Client::builder()
        .api_key("k")
        .base_url(server.uri())
        .build()
        .unwrap();
    Some((server, sk, serde_json::from_str(&body).unwrap()))
}

#[tokio::test]
async fn a_missing_golden_fails() {
    // In tape a golden this test names must exist; elsewhere there is none.
    if !Path::new(env!("CARGO_MANIFEST_DIR")).join(GOLDENS).is_dir() {
        return;
    }
    let served = tokio::spawn(async { serve("no_such_golden.json").await.is_some() }).await;
    assert!(
        served.is_err_and(|e| e.is_panic()),
        "a missing handler golden must fail its test, not skip it"
    );
}

macro_rules! golden {
    ($name:ident, $file:literal, |$api:ident| $call:expr) => {
        #[tokio::test]
        async fn $name() {
            let Some((_server, sk, want)) = serve($file).await else {
                eprintln!("{}: tape's handler goldens are not here", $file);
                return;
            };
            let got = sk.send(|$api| $call).await.unwrap().into_inner();
            assert_eq!(
                without_nulls(serde_json::to_value(&got).unwrap()),
                without_nulls(want),
                "{}",
                $file
            );
        }
    };
}

const FROM: &str = "2026-11-01T00:00:00Z";
const TO: &str = "2026-11-02T00:00:00Z";

fn at(s: &str) -> chrono::DateTime<chrono::Utc> {
    s.parse().unwrap()
}

golden!(venues, "list_venues.json", |api| api.list_venues().send());
golden!(markets, "list_markets.json", |api| api
    .list_markets()
    .send());
golden!(market, "get_market.json", |api| api
    .get_market()
    .venue("polymarket")
    .market_id("0xabc")
    .send());
golden!(resolutions, "list_resolutions.json", |api| api
    .list_resolutions()
    .send());
golden!(fees, "list_fees.json", |api| api.list_fees().send());
golden!(matched_events, "list_matched_events.json", |api| api
    .list_matched_events()
    .send());
golden!(matched_event, "get_matched_event.json", |api| api
    .get_matched_event()
    .event_id("st_evt_00412")
    .send());
golden!(pairs, "list_pairs.json", |api| api.list_pairs().send());
golden!(pair, "get_pair.json", |api| api
    .get_pair()
    .pair_id("st_evt_00412")
    .send());
golden!(fills, "list_fills.json", |api| api
    .list_fills()
    .from(at(FROM))
    .to(at(TO))
    .send());
golden!(candles, "list_candles.json", |api| api
    .list_candles()
    .res(skewtape::types::ListCandlesRes::X1h)
    .from(at(FROM))
    .to(at(TO))
    .send());
