//! An enum value this version of the crate does not name never fails a
//! response. The API adds values to its enums (a fill's side gained
//! "unknown"); a crate released before such a value keeps it in the enum's
//! `Unrecognized` variant, as it was sent, so the page still decodes and
//! the value writes back as it came.

use std::path::PathBuf;

use skewtape::{types, Client, Error};
use wiremock::{matchers, Mock, MockServer, ResponseTemplate};

const LATER: &str = "a_value_a_later_version_added";
const FROM: &str = "2026-11-01T00:00:00Z";
const TO: &str = "2026-11-02T00:00:00Z";

fn at(s: &str) -> chrono::DateTime<chrono::Utc> {
    s.parse().unwrap()
}

fn golden(file: &str) -> serde_json::Value {
    let crate_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let dir = [crate_dir.join("testdata"), crate_dir.join("../testdata")]
        .into_iter()
        .find(|d| d.join("venues.json").is_file())
        .expect("no testdata: neither testdata/ nor ../testdata holds the shared goldens");
    serde_json::from_str(&std::fs::read_to_string(dir.join(file)).unwrap()).unwrap()
}

async fn serve(body: &serde_json::Value, status: u16) -> (MockServer, Client) {
    let server = MockServer::start().await;
    Mock::given(matchers::method("GET"))
        .respond_with(
            ResponseTemplate::new(status).set_body_raw(body.to_string(), "application/json"),
        )
        .mount(&server)
        .await;
    let sk = Client::builder()
        .api_key("k")
        .base_url(server.uri())
        .max_retries(0)
        .build()
        .unwrap();
    (server, sk)
}

#[tokio::test]
async fn a_fills_page_with_a_side_this_version_does_not_name_is_read() {
    let mut page = golden("fills.json");
    let rows = page["data"].as_array_mut().unwrap();
    let before = rows.len();
    let mut later = rows[0].clone();
    later["side"] = LATER.into();
    let mut unknown = rows[0].clone();
    unknown["side"] = "unknown".into();
    rows.insert(0, unknown);
    rows.insert(0, later);

    let (_server, sk) = serve(&page, 200).await;
    let got = sk
        .send(|api| api.list_fills().from(at(FROM)).to(at(TO)).send())
        .await
        .expect("the whole page, not an error")
        .into_inner();
    assert_eq!(got.data.len(), before + 2);
    assert_eq!(
        got.data[0].side,
        types::FillSide::Unrecognized(LATER.to_string())
    );
    assert_eq!(got.data[0].side.to_string(), LATER);
    assert_eq!(got.data[1].side, types::FillSide::Unknown);
    assert!(matches!(
        got.data[2].side,
        types::FillSide::Buy | types::FillSide::Sell
    ));
    let again = serde_json::to_value(&got).unwrap();
    assert_eq!(again["data"][0]["side"], LATER, "written back as it came");
    assert_eq!(again["data"][1]["side"], "unknown");
}

#[tokio::test]
async fn an_error_with_a_code_this_version_does_not_name_is_still_the_envelope() {
    let mut envelope = golden("error_forbidden_plan.json");
    envelope["error"]["code"] = LATER.into();
    let (_server, sk) = serve(&envelope, 403).await;
    let err = sk
        .send(|api| api.list_fills().from(at(FROM)).to(at(TO)).send())
        .await
        .unwrap_err();
    match err {
        Error::ErrorResponse(rv) => {
            assert_eq!(rv.status().as_u16(), 403);
            assert_eq!(
                rv.error.code,
                types::ErrorCode::Unrecognized(LATER.to_string())
            );
            assert_eq!(rv.error.code.to_string(), LATER);
        }
        other => panic!("the envelope was not read: {other:?}"),
    }
}

#[test]
fn a_string_reads_as_its_variant_or_is_kept() {
    assert_eq!(
        "buy".parse::<types::FillSide>().unwrap(),
        types::FillSide::Buy
    );
    assert_eq!(
        types::FillSide::try_from("unknown").unwrap(),
        types::FillSide::Unknown
    );
    let kept: types::FillSide = LATER.parse().unwrap();
    assert_eq!(kept, types::FillSide::Unrecognized(LATER.to_string()));
    assert_eq!(
        serde_json::to_string(&kept).unwrap(),
        format!("\"{LATER}\"")
    );
    assert_eq!(
        serde_json::to_string(&types::FillSide::Sell).unwrap(),
        "\"sell\""
    );
    assert_eq!(
        serde_json::from_str::<types::MarketStatus>(&format!("\"{LATER}\"")).unwrap(),
        types::MarketStatus::Unrecognized(LATER.to_string())
    );
    assert_eq!(
        serde_json::from_str::<types::FeeFormula>("\"min_price\"").unwrap(),
        types::FeeFormula::MinPrice
    );
    assert!(
        serde_json::from_str::<types::FillSide>("7").is_err(),
        "a value that is no string is still refused"
    );
}

/// Every string enum of the generated types is open: the generator opens
/// them all (sdk/tools/rust-gen in tape), and this reads the generated file
/// so that one written closed, by a generator that changed, fails here.
#[test]
fn every_string_enum_of_the_generated_types_is_open() {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src/generated.rs");
    let source = std::fs::read_to_string(path).unwrap();
    let lines: Vec<&str> = source.lines().collect();
    let mut open = 0;
    let mut unions = Vec::new();
    for (i, line) in lines.iter().enumerate() {
        let Some(name) = line
            .strip_prefix("    pub enum ")
            .and_then(|rest| rest.strip_suffix(" {"))
        else {
            continue;
        };
        let body: Vec<&str> = lines[i + 1..]
            .iter()
            .take_while(|l| **l != "    }")
            .map(|l| l.trim())
            .filter(|l| !l.starts_with("#[") && !l.starts_with("//"))
            .collect();
        let holds_data = |l: &&str| l.contains('(') || l.contains('{');
        if body
            .iter()
            .any(|l| holds_data(l) && !l.starts_with("Unrecognized("))
        {
            // A union of types, not a set of strings.
            unions.push(name);
            continue;
        }
        assert!(
            body.contains(&"Unrecognized(::std::string::String),"),
            "{name} refuses a value it does not name: {body:?}"
        );
        assert_eq!(
            lines[i - 1].trim(),
            "#[non_exhaustive]",
            "{name} is not non_exhaustive"
        );
        open += 1;
    }
    assert!(
        open >= 30,
        "{open} string enums found, with unions {unions:?}"
    );
    assert_eq!(
        unions,
        ["AvailabilityRuleCountries"],
        "a new union of types: read it here"
    );
}
