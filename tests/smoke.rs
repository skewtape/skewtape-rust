//! The release smoke test (ARCHITECTURE 12) against a deployment: /v1/venues,
//! one matched event, then one page of its fills. While the deployment has
//! published no matched event yet, the list must still answer, and one page
//! of markets stands in as the data read. It runs only when
//! SKEWTAPE_SMOKE_BASE_URL names the deployment (production, as the release
//! runs it), with a key of a plan that reads fills (Builder or Pro) in SKEWTAPE_API_KEY;
//! otherwise it does nothing.

use std::time::Duration;

use skewtape::Client;

#[tokio::test]
async fn smoke() {
    let Ok(base) = std::env::var("SKEWTAPE_SMOKE_BASE_URL") else {
        eprintln!("SKEWTAPE_SMOKE_BASE_URL is not set: skipped");
        return;
    };
    if base.is_empty() {
        eprintln!("SKEWTAPE_SMOKE_BASE_URL is empty: skipped");
        return;
    }
    let sk = Client::builder()
        .base_url(base)
        .timeout(Duration::from_secs(60))
        .build()
        .unwrap();

    let venues = sk.send(|api| api.list_venues().send()).await.unwrap();
    assert!(!venues.data.is_empty(), "GET /v1/venues lists no venue");

    let events = sk
        .send(|api| api.list_matched_events().limit(1).send())
        .await
        .unwrap();
    assert!(events.data.len() <= 1, "GET /v1/matched_events?limit=1");
    if events.data.is_empty() {
        let markets = sk
            .send(|api| api.list_markets().limit(1).send())
            .await
            .unwrap();
        assert_eq!(markets.data.len(), 1, "GET /v1/markets?limit=1");
        eprintln!(
            "{} venues; no matched event published yet, so one page of markets read instead",
            venues.data.len()
        );
        return;
    }
    let id = events.data[0].event_id.as_str().to_string();
    let event = sk
        .send(|api| api.get_matched_event().event_id(id.as_str()).send())
        .await
        .unwrap();
    assert_eq!(event.event_id.as_str(), id);

    let to = chrono::Utc::now();
    let from = to - chrono::Duration::days(7);
    let fills = sk
        .send(|api| {
            api.list_fills()
                .event_id(id.as_str())
                .from(from)
                .to(to)
                .limit(1)
                .send()
        })
        .await
        .unwrap();
    eprintln!(
        "{} venues; event {id}; {} fills in its last 7 days on the first page",
        venues.data.len(),
        fills.data.len()
    );
}
