//! [`skewtape::List`]: the limit is the most items a list returns, and the
//! page size how many one request asks for. The rules are tested on a
//! counted source, then over the generated `list_markets` call against a
//! mock that pages by limit and cursor as the API does.

use std::{cell::RefCell, convert::Infallible, future::ready, num::NonZeroU64, path::PathBuf};

use skewtape::{Client, List, ListError, DEFAULT_PAGE_SIZE, MAX_PAGE_SIZE};
use wiremock::{matchers, Mock, MockServer, Request, Respond, ResponseTemplate};

type Page = Result<(Vec<u64>, Option<String>), Infallible>;

/// A list of n numbers served a page at a time, as the API serves one: at
/// most size items from the cursor, and the cursor of the next page while
/// items are left. It keeps the size each request asked for. short serves
/// that many at most, whatever is asked, as a server that pages smaller
/// than asked would. As the API does, it refuses a size above 1,000; and
/// it refuses to be read past its end over and over, so a list that does
/// not stop fails its test where it would spin.
#[derive(Default)]
struct Source {
    n: u64,
    short: Option<u64>,
    sizes: RefCell<Vec<u64>>,
    cursors: RefCell<Vec<Option<String>>>,
}

impl Source {
    fn of(n: u64) -> Self {
        Source {
            n,
            ..Default::default()
        }
    }

    fn page(&self, cursor: Option<String>, size: NonZeroU64) -> Page {
        assert!(
            size.get() <= MAX_PAGE_SIZE,
            "a request for {size} items: the API serves 1 to {MAX_PAGE_SIZE}"
        );
        assert!(
            self.sizes.borrow().len() as u64 <= self.n,
            "one more request of a list of {}: it does not end",
            self.n
        );
        self.sizes.borrow_mut().push(size.get());
        let start: u64 = cursor.as_deref().map_or(0, |c| c.parse().unwrap());
        self.cursors.borrow_mut().push(cursor);
        let served = self.short.map_or(size.get(), |s| s.min(size.get()));
        let end = (start + served).min(self.n);
        Ok((
            (start..end).collect(),
            (end < self.n).then(|| end.to_string()),
        ))
    }

    fn sizes(&self) -> Vec<u64> {
        self.sizes.borrow().clone()
    }
}

fn up_to(n: u64) -> Vec<u64> {
    (0..n).collect()
}

#[tokio::test]
async fn limit_two_is_two_items_in_one_request() {
    let src = Source::of(5_000);
    let list = List::new(|c, s| ready(src.page(c, s))).limit(2).unwrap();
    assert_eq!(list.collect().await.unwrap(), vec![0, 1]);
    assert_eq!(src.sizes(), [2], "one request, asking for the two");
}

#[tokio::test]
async fn a_limit_with_a_page_size_asks_for_what_is_left_last() {
    let src = Source::of(5_000);
    let list = List::new(|c, s| ready(src.page(c, s)))
        .limit(250)
        .unwrap()
        .page_size(100)
        .unwrap();
    assert_eq!(list.collect().await.unwrap(), up_to(250));
    assert_eq!(
        src.sizes(),
        [100, 100, 50],
        "three requests, the last asking 50"
    );
    assert_eq!(
        *src.cursors.borrow(),
        [None, Some("100".to_string()), Some("200".to_string())]
    );
}

#[tokio::test]
async fn a_limit_without_a_page_size_is_one_request_up_to_the_largest_page() {
    for (limit, sizes) in [
        (250, vec![250]),
        (MAX_PAGE_SIZE, vec![1000]),
        (2_500, vec![1000, 1000, 500]),
    ] {
        let src = Source::of(5_000);
        let list = List::new(|c, s| ready(src.page(c, s)))
            .limit(limit)
            .unwrap();
        assert_eq!(list.collect().await.unwrap(), up_to(limit));
        assert_eq!(src.sizes(), sizes, "limit {limit}");
    }
}

#[tokio::test]
async fn no_limit_is_every_item_in_default_pages() {
    let src = Source::of(230);
    let list = List::new(|c, s| ready(src.page(c, s)));
    assert_eq!(list.collect().await.unwrap(), up_to(230));
    assert_eq!(DEFAULT_PAGE_SIZE, 100);
    assert_eq!(src.sizes(), [100, 100, 100]);

    let src = Source::of(2_300);
    let list = List::new(|c, s| ready(src.page(c, s)))
        .page_size(1000)
        .unwrap();
    assert_eq!(list.collect().await.unwrap(), up_to(2_300));
    assert_eq!(
        src.sizes(),
        [1000, 1000, 1000],
        "the page size changes the requests, not the items"
    );
}

#[tokio::test]
async fn first_is_one_request_for_one_item() {
    let src = Source::of(5_000);
    let list = List::new(|c, s| ready(src.page(c, s)));
    assert_eq!(list.first().await.unwrap(), Some(0));
    assert_eq!(src.sizes(), [1]);

    let src = Source::of(5_000);
    let list = List::new(|c, s| ready(src.page(c, s)))
        .limit(50)
        .unwrap()
        .page_size(25)
        .unwrap();
    assert_eq!(list.first().await.unwrap(), Some(0));
    assert_eq!(src.sizes(), [1]);

    let src = Source::of(0);
    let list = List::new(|c, s| ready(src.page(c, s)));
    assert_eq!(list.first().await.unwrap(), None);
    assert_eq!(src.sizes(), [1]);
}

#[tokio::test]
async fn a_limit_past_the_end_stops_at_the_end() {
    let src = Source::of(30);
    let list = List::new(|c, s| ready(src.page(c, s))).limit(100).unwrap();
    assert_eq!(list.collect().await.unwrap(), up_to(30));
    assert_eq!(
        src.sizes(),
        [100],
        "the last page has no cursor: no request after it"
    );

    let src = Source::of(250);
    let list = List::new(|c, s| ready(src.page(c, s)))
        .limit(400)
        .unwrap()
        .page_size(100)
        .unwrap();
    assert_eq!(list.collect().await.unwrap(), up_to(250));
    assert_eq!(src.sizes(), [100, 100, 100]);
}

#[tokio::test]
async fn a_server_that_pages_smaller_is_asked_for_what_is_left() {
    let src = Source {
        n: 5_000,
        short: Some(40),
        ..Default::default()
    };
    let list = List::new(|c, s| ready(src.page(c, s))).limit(100).unwrap();
    assert_eq!(list.collect().await.unwrap(), up_to(100));
    assert_eq!(src.sizes(), [100, 60, 20]);
}

#[tokio::test]
async fn a_page_longer_than_asked_is_cut_at_the_limit() {
    let calls = RefCell::new(0);
    let generous = |_cursor: Option<String>, _size: NonZeroU64| {
        *calls.borrow_mut() += 1;
        assert!(
            *calls.borrow() <= 3,
            "a list of 4 from pages of 10 does not end"
        );
        ready(Ok::<_, Infallible>((up_to(10), Some("10".to_string()))))
    };
    let mut list = List::new(generous).limit(4).unwrap();
    let mut got = Vec::new();
    while let Some(item) = list.next().await {
        got.push(item.unwrap());
    }
    assert_eq!(got, up_to(4));
    assert!(list.next().await.is_none(), "over stays over");
    assert_eq!(*calls.borrow(), 1);
}

/// An empty cursor is no cursor: Kalshi ends a list with "", the API with
/// null.
#[tokio::test]
async fn an_empty_cursor_ends_the_list() {
    let calls = RefCell::new(0);
    let list = List::new(|_cursor: Option<String>, _size: NonZeroU64| {
        *calls.borrow_mut() += 1;
        ready(if *calls.borrow() > 3 {
            Err("the list went on after an empty cursor")
        } else {
            Ok((up_to(3), Some(String::new())))
        })
    });
    assert_eq!(list.collect().await, Ok(up_to(3)));
    assert_eq!(*calls.borrow(), 1);
}

#[tokio::test]
async fn options_the_list_cannot_run_with_are_refused_before_any_request() {
    let src = Source::of(10);
    let limit = List::new(|c, s| ready(src.page(c, s))).limit(0);
    assert_eq!(limit.unwrap_err(), ListError::Limit);
    for size in [0, MAX_PAGE_SIZE + 1, u64::MAX] {
        let page_size = List::new(|c, s| ready(src.page(c, s))).page_size(size);
        assert_eq!(page_size.unwrap_err(), ListError::PageSize, "{size}");
    }
    assert!(src.sizes().is_empty());
    assert!(ListError::Limit.to_string().contains("1 or more"));
    assert!(ListError::PageSize.to_string().contains("1 to 1000"));

    for size in [1, MAX_PAGE_SIZE] {
        let src = Source::of(10);
        let list = List::new(|c, s| ready(src.page(c, s)))
            .page_size(size)
            .unwrap();
        assert_eq!(list.collect().await.unwrap(), up_to(10), "{size}");
    }
}

#[tokio::test]
async fn a_pages_error_ends_the_list() {
    let src = Source::of(500);
    let calls = RefCell::new(0);
    let mut list = List::new(|c, s| {
        *calls.borrow_mut() += 1;
        let page = if *calls.borrow() == 3 {
            Err("boom")
        } else {
            src.page(c, s).map_err(|_| "never")
        };
        ready(page)
    });
    let mut got = 0;
    let err = loop {
        match list.next().await {
            Some(Ok(_)) => got += 1,
            Some(Err(e)) => break e,
            None => panic!("the list ended with no error"),
        }
    };
    assert_eq!((got, err, *calls.borrow()), (200, "boom", 3));
    assert!(list.next().await.is_none(), "the error comes once");
    assert_eq!(*calls.borrow(), 3, "no request after the error");
}

// ---- over a generated call --------------------------------------------------

fn testdata() -> PathBuf {
    let crate_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    [crate_dir.join("testdata"), crate_dir.join("../testdata")]
        .into_iter()
        .find(|d| d.join("venues.json").is_file())
        .expect("no testdata: neither testdata/ nor ../testdata holds the shared goldens")
}

/// n markets in the shared golden's shape, each with its own id, served as
/// the API pages them: limit rows from the cursor (100 without one),
/// next_cursor the place of the next row, null on the last page.
struct PagedMarkets(Vec<serde_json::Value>);

impl PagedMarkets {
    fn of(n: usize) -> Self {
        let golden: serde_json::Value = serde_json::from_str(
            &std::fs::read_to_string(testdata().join("markets.json")).unwrap(),
        )
        .unwrap();
        let row = golden["data"][0].clone();
        PagedMarkets(
            (0..n)
                .map(|i| {
                    let mut m = row.clone();
                    m["market_id"] = format!("KXMANY-{i:04}").into();
                    m
                })
                .collect(),
        )
    }
}

fn query(request: &Request, name: &str) -> Option<String> {
    request
        .url
        .query_pairs()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.into_owned())
}

impl Respond for PagedMarkets {
    fn respond(&self, request: &Request) -> ResponseTemplate {
        let start: usize = query(request, "cursor").map_or(0, |c| c.parse().unwrap());
        let size: usize = query(request, "limit").map_or(100, |l| l.parse().unwrap());
        let end = (start + size).min(self.0.len());
        ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "data": self.0[start..end],
            "next_cursor": (end < self.0.len()).then(|| end.to_string()),
        }))
    }
}

/// The limit each request since the last call of this carried.
async fn asked(server: &MockServer) -> Vec<String> {
    let limits = server
        .received_requests()
        .await
        .unwrap()
        .iter()
        .map(|r| query(r, "limit").unwrap_or_default())
        .collect();
    server.reset().await;
    Mock::given(matchers::path("/v1/markets"))
        .respond_with(PagedMarkets::of(730))
        .mount(server)
        .await;
    limits
}

#[tokio::test]
async fn a_list_over_the_generated_markets_call() {
    let server = MockServer::start().await;
    Mock::given(matchers::path("/v1/markets"))
        .respond_with(PagedMarkets::of(730))
        .mount(&server)
        .await;
    let sk = Client::builder()
        .api_key("sk_test")
        .base_url(server.uri())
        .build()
        .unwrap();
    let sk = &sk;
    let markets = || {
        List::new(|cursor: Option<String>, size| async move {
            let page = sk
                .send(|api| {
                    let call = api.list_markets().limit(size);
                    match &cursor {
                        Some(c) => call.cursor(c.as_str()),
                        None => call,
                    }
                    .send()
                })
                .await?
                .into_inner();
            Ok::<_, skewtape::Error<skewtape::types::ErrorEnvelope>>((
                page.data,
                page.next_cursor.0,
            ))
        })
    };

    // The plain call, as it was: one page of at most `limit` markets, and the
    // cursor of the next.
    let page = sk
        .send(|api| api.list_markets().limit(2).send())
        .await
        .unwrap();
    assert_eq!(page.data.len(), 2);
    assert_eq!(page.next_cursor.0.as_deref(), Some("2"));
    assert_eq!(asked(&server).await, ["2"], "the plain call is one call");

    let two = markets().limit(2).unwrap().collect().await.unwrap();
    let ids: Vec<&str> = two.iter().map(|m| m.market_id.as_str()).collect();
    assert_eq!(ids, ["KXMANY-0000", "KXMANY-0001"]);
    assert_eq!(asked(&server).await, ["2"], "one call for the two");

    let list = markets().limit(250).unwrap().page_size(100).unwrap();
    let got = list.collect().await.unwrap();
    assert_eq!(got.len(), 250);
    assert_eq!(got[249].market_id.as_str(), "KXMANY-0249");
    assert_eq!(asked(&server).await, ["100", "100", "50"]);

    assert_eq!(markets().collect().await.unwrap().len(), 730);
    assert_eq!(asked(&server).await, ["100"; 8], "no limit: every page");

    let first = markets().first().await.unwrap().unwrap();
    assert_eq!(first.market_id.as_str(), "KXMANY-0000");
    assert_eq!(asked(&server).await, ["1"], "one call for one market");
}
