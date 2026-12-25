//! The shared goldens every SDK's tests read (the docs pages' sample
//! responses, kept valid against the API's types by tape's
//! TestSDKTestdataMatchesTheSpec) decode with the generated client and
//! encode back to the same JSON, but for nulls (the generated types leave a
//! None out) and how a number is written (1 and 1.0): no field is lost or
//! renamed, and an integer comes back exactly, not rounded by a float. The
//! error envelope decodes as a 403 does. They are testdata/ in the SDK
//! repository, where the release mirrors them, or sdk/testdata when this
//! crate is staged in tape.

mod common;
use common::without_nulls;

use std::path::PathBuf;

use skewtape::{Client, Error};
use wiremock::{matchers, Mock, MockServer, ResponseTemplate};

const FILES: &[&str] = &[
    "venues.json",
    "markets.json",
    "matched_events.json",
    "matched_event.json",
    "fills.json",
    "candles.json",
    "resolutions.json",
    "resolution_ledger.json",
    "resolution_ledger_event.json",
    "fees.json",
    "quote_context.json",
    "error_forbidden_plan.json",
];

fn testdata() -> PathBuf {
    let crate_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    [crate_dir.join("testdata"), crate_dir.join("../testdata")]
        .into_iter()
        .find(|d| d.join("venues.json").is_file())
        .expect("no testdata: neither testdata/ nor ../testdata holds the shared goldens")
}

async fn serve(file: &str, status: u16) -> (MockServer, Client, serde_json::Value) {
    let body = std::fs::read_to_string(testdata().join(file)).unwrap();
    let server = MockServer::start().await;
    Mock::given(matchers::method("GET"))
        .respond_with(ResponseTemplate::new(status).set_body_raw(body.clone(), "application/json"))
        .mount(&server)
        .await;
    let sk = Client::builder()
        .api_key("k")
        .base_url(server.uri())
        .max_retries(0)
        .build()
        .unwrap();
    (server, sk, serde_json::from_str(&body).unwrap())
}

macro_rules! shared {
    ($name:ident, $file:literal, |$api:ident| $call:expr) => {
        #[tokio::test]
        async fn $name() {
            let (_server, sk, want) = serve($file, 200).await;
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

fn at(s: &str) -> chrono::DateTime<chrono::Utc> {
    s.parse().unwrap()
}

const FROM: &str = "2026-11-01T00:00:00Z";
const TO: &str = "2026-11-02T00:00:00Z";

#[test]
fn every_file_has_a_case() {
    let mut names: Vec<String> = std::fs::read_dir(testdata())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    let mut want: Vec<String> = FILES.iter().map(|s| s.to_string()).collect();
    want.sort();
    assert_eq!(names, want, "a shared golden with no case here: add it");
}

shared!(venues, "venues.json", |api| api.list_venues().send());
shared!(markets, "markets.json", |api| api.list_markets().send());
shared!(matched_events, "matched_events.json", |api| api
    .list_matched_events()
    .send());
shared!(matched_event, "matched_event.json", |api| api
    .get_matched_event()
    .event_id("st_evt_00412")
    .send());
shared!(fills, "fills.json", |api| api
    .list_fills()
    .from(at(FROM))
    .to(at(TO))
    .send());
shared!(candles, "candles.json", |api| api
    .list_candles()
    .res(skewtape::types::ListCandlesRes::X1h)
    .from(at(FROM))
    .to(at(TO))
    .send());
shared!(resolutions, "resolutions.json", |api| api
    .list_resolutions()
    .send());
shared!(resolution_ledger, "resolution_ledger.json", |api| api
    .list_resolution_ledger()
    .send());
shared!(
    resolution_ledger_event,
    "resolution_ledger_event.json",
    |api| api
        .get_resolution_ledger_event()
        .event_id("st_evt_00412")
        .send()
);
shared!(fees, "fees.json", |api| api.list_fees().send());
shared!(quote_context, "quote_context.json", |api| api
    .get_quote_context()
    .event_id("st_evt_00412")
    .send());

#[tokio::test]
async fn forbidden_plan() {
    let (_server, sk, want) = serve("error_forbidden_plan.json", 403).await;
    let err = sk
        .send(|api| api.list_fills().from(at(FROM)).to(at(TO)).send())
        .await
        .unwrap_err();
    let Error::ErrorResponse(rv) = err else {
        panic!("not an error response: {err:?}");
    };
    assert_eq!(rv.status().as_u16(), 403);
    assert_eq!(
        without_nulls(serde_json::to_value(rv.into_inner()).unwrap()),
        without_nulls(want)
    );
}

#[test]
fn integers_compare_exactly() {
    use serde_json::json;
    // 2^53 + 1, and the f64 nearest it: a raw amount a float rounded.
    assert_ne!(
        without_nulls(json!(9_007_199_254_740_993u64)),
        without_nulls(json!(9_007_199_254_740_992.0f64))
    );
    // A float field whose value is integral, as Go writes it.
    assert_eq!(without_nulls(json!(1)), without_nulls(json!(1.0)));
    assert_eq!(
        without_nulls(json!(25_000_000)),
        without_nulls(json!(25_000_000.0))
    );
    assert_eq!(without_nulls(json!(-3)), without_nulls(json!(-3.0)));
    assert_eq!(without_nulls(json!(0.58)), without_nulls(json!(0.58)));
    assert_ne!(without_nulls(json!(0.5)), without_nulls(json!(1)));
    assert_eq!(
        without_nulls(json!({"a": null, "b": [1, {"c": null}]})),
        json!({"b": [1, {}]})
    );
}
