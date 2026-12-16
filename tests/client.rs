//! The thin client against a mock API: the key and the User-Agent on every
//! call, and which answers are retried: a 429 whose code is `rate_limited`,
//! and a GET's 503, nothing else.

use std::time::Duration;

use skewtape::{Client, Error};
use wiremock::{matchers, Mock, MockServer, ResponseTemplate};

const VENUES: &str = r#"{"data":[{"key":"kalshi","beta":false,"flags":[],"rights":[]}],"geoblock_policy":"embedded"}"#;
const RATE_LIMITED: &str = r#"{"error":{"code":"rate_limited","message":"Slow down.","docs_url":"https://docs.skewtape.com/errors#rate_limited","request_id":"r1"}}"#;
const QUOTA: &str = r#"{"error":{"code":"quota_exceeded","message":"This month's quota is used.","docs_url":"https://docs.skewtape.com/errors#quota_exceeded","request_id":"r2","resets_at":"2026-12-01T00:00:00Z"}}"#;
/// The API's 503 when it could not reach its database.
const UNAVAILABLE: &str = r#"{"error":{"code":"internal","message":"The API key could not be checked just now, so it was neither accepted nor refused. Send the request again after the Retry-After seconds.","docs_url":"https://docs.skewtape.com/errors#internal","request_id":"r3"}}"#;
const MARKETS: &str = r#"{"data":[],"next_cursor":null}"#;

fn client(server: &MockServer) -> Client {
    Client::builder()
        .api_key("sk_test")
        .base_url(format!("{}/", server.uri()))
        .build()
        .unwrap()
}

#[tokio::test]
async fn sends_the_key_and_the_user_agent() {
    let server = MockServer::start().await;
    Mock::given(matchers::method("GET"))
        .and(matchers::path("/v1/venues"))
        .and(matchers::header("X-API-Key", "sk_test"))
        .and(matchers::header(
            "User-Agent",
            format!("skewtape-rust/{}", skewtape::VERSION).as_str(),
        ))
        .respond_with(ResponseTemplate::new(200).set_body_raw(VENUES, "application/json"))
        .expect(1)
        .mount(&server)
        .await;
    let venues = client(&server)
        .send(|api| api.list_venues().send())
        .await
        .unwrap();
    assert_eq!(venues.data.len(), 1);
    assert_eq!(venues.data[0].key, "kalshi");
}

#[tokio::test]
async fn a_429_is_retried_after_retry_after() {
    let server = MockServer::start().await;
    Mock::given(matchers::path("/v1/venues"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("Retry-After", "0")
                .set_body_raw(RATE_LIMITED, "application/json"),
        )
        .up_to_n_times(1)
        .mount(&server)
        .await;
    Mock::given(matchers::path("/v1/venues"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(VENUES, "application/json"))
        .mount(&server)
        .await;
    let venues = client(&server)
        .send(|api| api.list_venues().send())
        .await
        .unwrap();
    assert_eq!(venues.data.len(), 1);
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn other_answers_are_not_retried() {
    for status in [400u16, 401, 404, 500, 502, 504] {
        let server = MockServer::start().await;
        Mock::given(matchers::path("/v1/venues"))
            .respond_with(
                ResponseTemplate::new(status).set_body_raw(RATE_LIMITED, "application/json"),
            )
            .mount(&server)
            .await;
        let err = client(&server)
            .send(|api| api.list_venues().send())
            .await
            .unwrap_err();
        assert_eq!(err.status().map(|s| s.as_u16()), Some(status));
        assert_eq!(
            server.received_requests().await.unwrap().len(),
            1,
            "{status}"
        );
    }
}

fn unavailable() -> ResponseTemplate {
    ResponseTemplate::new(503)
        .insert_header("Retry-After", "0")
        .set_body_raw(UNAVAILABLE, "application/json")
}

#[tokio::test]
async fn a_get_503_is_sent_again() {
    // The API answers 503 when it could not reach its database: the key was
    // neither accepted nor refused, so the read is sent again. Venues
    // declares no 503 (an unexpected answer), markets does (the envelope).
    let server = MockServer::start().await;
    for path in ["/v1/venues", "/v1/markets"] {
        Mock::given(matchers::path(path))
            .respond_with(unavailable())
            .up_to_n_times(2)
            .mount(&server)
            .await;
    }
    Mock::given(matchers::path("/v1/venues"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(VENUES, "application/json"))
        .mount(&server)
        .await;
    Mock::given(matchers::path("/v1/markets"))
        .respond_with(ResponseTemplate::new(200).set_body_raw(MARKETS, "application/json"))
        .mount(&server)
        .await;
    let sk = client(&server);
    let venues = sk.send(|api| api.list_venues().send()).await.unwrap();
    assert_eq!(venues.data.len(), 1);
    let markets = sk.send(|api| api.list_markets().send()).await.unwrap();
    assert!(markets.data.is_empty());
    assert_eq!(server.received_requests().await.unwrap().len(), 6);
}

#[tokio::test]
async fn a_503_past_the_retries_is_returned_with_its_envelope() {
    let server = MockServer::start().await;
    Mock::given(matchers::path("/v1/markets"))
        .respond_with(unavailable())
        .mount(&server)
        .await;
    let sk = Client::builder()
        .api_key("k")
        .base_url(server.uri())
        .max_retries(2)
        .build()
        .unwrap();
    match sk.send(|api| api.list_markets().send()).await.unwrap_err() {
        Error::ErrorResponse(rv) => {
            assert_eq!(rv.status().as_u16(), 503);
            assert_eq!(rv.error.code.to_string(), "internal");
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(
        server.received_requests().await.unwrap().len(),
        3,
        "the call and two retries"
    );
}

#[tokio::test]
async fn a_429_and_a_503_share_the_retries() {
    let server = MockServer::start().await;
    Mock::given(matchers::path("/v1/markets"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("Retry-After", "0")
                .set_body_raw(RATE_LIMITED, "application/json"),
        )
        .up_to_n_times(2)
        .mount(&server)
        .await;
    Mock::given(matchers::path("/v1/markets"))
        .respond_with(unavailable())
        .mount(&server)
        .await;
    let err = client(&server)
        .send(|api| api.list_markets().send())
        .await
        .unwrap_err();
    assert_eq!(err.status().map(|s| s.as_u16()), Some(503));
    assert_eq!(
        server.received_requests().await.unwrap().len(),
        4,
        "three retries in all"
    );
}

#[tokio::test]
async fn the_download_link_post_is_not_sent_again_on_a_503() {
    // Each link given is logged against the account, so the POST's 503 is
    // returned at once.
    let server = MockServer::start().await;
    Mock::given(matchers::method("POST"))
        .and(matchers::path("/v1/downloads/skewtape-delta-2026-11/url"))
        .respond_with(unavailable())
        .mount(&server)
        .await;
    let err = client(&server)
        .send(|api| {
            api.post_download_url()
                .bundle("skewtape-delta-2026-11")
                .body(skewtape::types::DownloadUrlRequest {
                    path: "changes/markets.parquet".parse().unwrap(),
                })
                .send()
        })
        .await
        .unwrap_err();
    assert_eq!(err.status().map(|s| s.as_u16()), Some(503));
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn it_gives_up_after_the_retries_and_the_error_says_why() {
    let server = MockServer::start().await;
    Mock::given(matchers::path("/v1/venues"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("Retry-After", "0")
                .set_body_raw(RATE_LIMITED, "application/json"),
        )
        .mount(&server)
        .await;
    let sk = Client::builder()
        .api_key("k")
        .base_url(server.uri())
        .max_retries(2)
        .build()
        .unwrap();
    match sk.send(|api| api.list_venues().send()).await.unwrap_err() {
        Error::ErrorResponse(rv) => {
            assert_eq!(rv.status().as_u16(), 429);
            assert_eq!(rv.error.code.to_string(), "rate_limited");
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(
        server.received_requests().await.unwrap().len(),
        3,
        "the call and two retries"
    );
}

#[tokio::test]
async fn a_retry_after_past_the_max_wait_is_not_waited() {
    let server = MockServer::start().await;
    Mock::given(matchers::path("/v1/venues"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("Retry-After", "120")
                .set_body_raw(RATE_LIMITED, "application/json"),
        )
        .mount(&server)
        .await;
    let sk = Client::builder()
        .api_key("k")
        .base_url(server.uri())
        .max_retry_wait(Duration::from_secs(60))
        .build()
        .unwrap();
    let start = std::time::Instant::now();
    let err = sk.send(|api| api.list_venues().send()).await.unwrap_err();
    assert_eq!(err.status().map(|s| s.as_u16()), Some(429));
    assert!(start.elapsed() < Duration::from_secs(5));
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn a_quota_exceeded_429_is_returned_at_once() {
    // The monthly quota does not come back before resets_at; the API sends
    // no Retry-After with it.
    let server = MockServer::start().await;
    Mock::given(matchers::path("/v1/venues"))
        .respond_with(ResponseTemplate::new(429).set_body_raw(QUOTA, "application/json"))
        .mount(&server)
        .await;
    let start = std::time::Instant::now();
    match client(&server)
        .send(|api| api.list_venues().send())
        .await
        .unwrap_err()
    {
        Error::ErrorResponse(rv) => {
            assert_eq!(rv.status().as_u16(), 429);
            assert_eq!(rv.error.code.to_string(), "quota_exceeded");
            assert!(rv.error.resets_at.is_some());
        }
        other => panic!("{other:?}"),
    }
    assert!(start.elapsed() < Duration::from_millis(900), "no wait");
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn a_429_with_no_envelope_is_returned() {
    // A proxy's 429: the generated client cannot read its body as the
    // envelope and gives no status with that error, so it is not retried
    // (the Python and TypeScript SDKs retry it; see Client::send).
    let server = MockServer::start().await;
    Mock::given(matchers::path("/v1/venues"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("Retry-After", "0")
                .set_body_raw("<html>Too Many Requests</html>", "text/html"),
        )
        .mount(&server)
        .await;
    let err = client(&server)
        .send(|api| api.list_venues().send())
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidResponsePayload(..)), "{err:?}");
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn no_retries_when_the_max_is_zero() {
    let server = MockServer::start().await;
    Mock::given(matchers::path("/v1/venues"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("Retry-After", "0")
                .set_body_raw(RATE_LIMITED, "application/json"),
        )
        .mount(&server)
        .await;
    let sk = Client::builder()
        .api_key("k")
        .base_url(server.uri())
        .max_retries(0)
        .build()
        .unwrap();
    assert!(sk.send(|api| api.list_venues().send()).await.is_err());
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}
