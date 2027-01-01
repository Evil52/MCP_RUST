//! Journal identities decide which collection a restarted operator resumes.
use super::{Arguments, arguments::parse_arguments, reports::collection_identity};

fn arguments(command: &str, extra: &[&str]) -> Arguments {
    let mut raw: Vec<String> = [
        command,
        "--registry",
        "/private/registry.json",
        "--actor",
        "finance",
        "--account",
        "ofk_region_wb",
        "--credentials-dir",
        "/private/credentials",
        "--state-dir",
        "/private/state",
        "--from",
        "2026-08-31",
        "--to",
        "2026-09-06",
    ]
    .map(str::to_owned)
    .to_vec();
    raw.extend(extra.iter().map(|value| (*value).to_owned()));
    parse_arguments(&raw).unwrap()
}

#[test]
fn official_report_journals_are_keyed_by_period_and_observation() {
    for (command, period) in [("list-reports-wb", "weekly"), ("sync-reports-wb", "daily")] {
        let parsed = arguments(
            command,
            &["--observation", "pilot_20260913", "--period", period],
        );
        assert_eq!(
            collection_identity(&parsed).unwrap(),
            format!("wb-official-v1:ofk_region_wb:2026-08-31:2026-09-06:{period}:pilot_20260913")
        );
    }
    let report = arguments(
        "publish-report-wb",
        &["--observation", "pilot_20260913", "--report-id", "42"],
    );
    // One observation journal covers every report selected from that list.
    assert_eq!(
        collection_identity(&report).unwrap(),
        "wb-official-v1:ofk_region_wb:2026-08-31:2026-09-06:weekly:pilot_20260913"
    );
}

#[test]
fn detailed_collection_journal_ignores_official_report_options() {
    assert_eq!(
        collection_identity(&arguments("collect-wb", &[])).unwrap(),
        "wb-detailed-v1:ofk_region_wb:2026-08-31:2026-09-06"
    );
}

use super::{LocalJournal, access, execute};
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::NaiveDate;
use mcp_ozon::reporting::{
    checkpoint::{CheckpointError, Checkpoints, JournalFuture, PageJournal},
    finance_reconciliation::WbFinanceReportPeriod,
    wb_report_source::{
        WbOfficialReportFuture, WbOfficialReportTransport, collect_report_list_checkpointed,
    },
};
use serde_json::{Value, json};
use std::{fs, os::unix::fs::PermissionsExt, sync::Arc};

// Drive the durable journal with explicit historical admission times. No
// clock changes or sleeps are needed to cross the one-minute quota boundary.
struct HistoricalPages {
    journal: LocalJournal,
    at: chrono::DateTime<chrono::Utc>,
}

impl PageJournal for HistoricalPages {
    fn load<'a>(&'a self, key: &'a str) -> JournalFuture<'a, Option<Value>> {
        self.journal.load(key)
    }
    fn admit(&self) -> JournalFuture<'_, ()> {
        Box::pin(async { self.journal.reserve(self.at) })
    }
    fn save<'a>(&'a self, key: &'a str, value: Value) -> JournalFuture<'a, ()> {
        self.journal.save(key, value)
    }
}

struct Page<'a> {
    expected_offset: u32,
    pages: &'a HistoricalPages,
}

impl WbOfficialReportTransport for Page<'_> {
    fn account_id(&self) -> &'static str {
        "ofk_region_wb"
    }
    fn list_reports(
        &self,
        _: NaiveDate,
        _: NaiveDate,
        _: WbFinanceReportPeriod,
        _: u32,
        offset: u32,
    ) -> WbOfficialReportFuture<'_> {
        Box::pin(async move {
            assert_eq!(offset, self.expected_offset);
            self.pages
                .journal
                .confirm_personal_read(self.pages.at)
                .unwrap();
            Ok((offset == 0).then(|| {
                json!([{
                    "reportId":42, "dateFrom":"2026-08-31", "dateTo":"2026-09-06",
                    "createDate":"2026-09-07", "currency":"RUB", "reportType":1,
                    "retailAmountSum":"12.01", "forPaySum":"10.01"
                }])
            }))
        })
    }
    fn report_details(&self, _: u64, _: u32, _: u64) -> WbOfficialReportFuture<'_> {
        panic!("report listing cannot read details")
    }
}

#[tokio::test]
async fn restarted_collector_resumes_after_saved_page_and_replays_terminal_without_http() {
    let dir = tempfile::tempdir().unwrap();
    let mut args = arguments("list-reports-wb", &["--observation", "resume_1"]);
    args.registry = dir.path().join("registry.json");
    args.credentials_dir = dir.path().join("credentials");
    args.state_dir = dir.path().join("state");
    fs::DirBuilder::new().create(&args.credentials_dir).unwrap();
    fs::set_permissions(&args.credentials_dir, fs::Permissions::from_mode(0o700)).unwrap();
    let sid = "123e4567-e89b-42d3-a456-426614174000";
    let registry = |role| {
        fs::write(&args.registry, json!({
        "version":1,"actors":[{"id":"finance","name":"Operator","role":role,"account_ids":[args.account]}],
        "accounts":[{"id":args.account,"organization":"Fixture","marketplace":"wildberries",
                     "seller_client_id":"fixture","manager_id":"finance",
                     "wildberries":{"api_token_env":"WB_SAMPLE","seller_sid":sid}}]
    }).to_string()).unwrap();
    };
    registry("finance");
    let claims = json!({"acc":3,"s":(1_u64<<30)|(1_u64<<13),"sid":sid,"exp":4_102_444_800_i64});
    let token = format!(
        "{}.{}.{}",
        URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#),
        URL_SAFE_NO_PAD.encode(claims.to_string()),
        URL_SAFE_NO_PAD.encode(b"fixture-signature")
    );
    let file = args.credentials_dir.join("WB_SAMPLE");
    fs::write(&file, token).unwrap();
    fs::set_permissions(file, fs::Permissions::from_mode(0o600)).unwrap();
    let scope = access::resolve(&args).unwrap().identity;
    let collection = collection_identity(&args).unwrap();
    let at = chrono::Utc::now();
    for offset in 0..=1 {
        let pages = Arc::new(HistoricalPages {
            journal: LocalJournal::open_personal(
                &args.state_dir,
                &scope.seller_scope,
                &collection,
                scope.fingerprint(),
            )
            .unwrap(),
            at: at - chrono::Duration::minutes(i64::from(1 - offset)),
        });
        let source = Page {
            expected_offset: offset,
            pages: &pages,
        };
        let checkpoints: Checkpoints = Some(Arc::<HistoricalPages>::clone(&pages));
        let result = collect_report_list_checkpointed(
            &source,
            &args.account,
            args.from,
            args.to,
            args.period,
            &checkpoints,
        )
        .await;
        if offset == 0 {
            assert!(matches!(
                result,
                Err(super::WbReportSourceError::Checkpoint(
                    CheckpointError::Deferred
                ))
            ));
        } else {
            assert_eq!(result.unwrap().reports().len(), 1);
        }
    }
    // The local quota is still closed. Completion now requires both cached pages.
    let result = execute(&args).await.unwrap();
    assert_eq!(result["status"], "report_list_complete");
    assert_eq!(result["report_count"], 1);
    assert_eq!(result["terminal_http_status"], 204);
    assert_eq!(result["reports"][0]["scope"]["report_id"], 42);
    registry("manager");
    assert_eq!(
        execute(&args).await.unwrap_err().to_string(),
        "finance or admin role is required"
    );
}

#[test]
fn fresh_state_dir_waits_for_the_shared_deadline_without_claiming_a_departure() {
    use super::{WbError, checkpoint::sha256, record_response};
    use chrono::{Duration, Utc};
    let root = tempfile::tempdir().unwrap();
    let scope = sha256(b"seller-deferred");
    let key = sha256(b"personal-deferred");
    let open =
        || LocalJournal::open_personal(&root.path().join("fresh"), &scope, "page", &key).unwrap();
    let journal = open();
    let started = Utc::now();
    journal.reserve(started).unwrap();
    let refusal = WbError::LocalRateLimited {
        retry_after: std::time::Duration::from_millis(58_100),
    };
    record_response(&journal, &Err(refusal)).unwrap();
    drop(journal);

    let resumed = open();
    let due = resumed.next_allowed_at().unwrap().unwrap();
    assert!(
        (started..=Utc::now()).contains(&(due - Duration::seconds(59))),
        "{due} vs {started}"
    );
    assert_eq!(
        resumed.reserve(due - Duration::seconds(1)),
        Err(CheckpointError::Deferred)
    );
    resumed.reserve(due).unwrap();
    assert_eq!(
        resumed.next_allowed_at().unwrap(),
        Some(due + Duration::hours(12))
    );
}

#[test]
fn supplier_limit_and_ambiguous_failures_keep_the_local_reservation() {
    use super::{WbError, WbReportSourceError, checkpoint::sha256, finish_page};
    use chrono::{Duration, Utc};
    use std::time::Duration as StdDuration;

    let root = tempfile::tempdir().unwrap();
    let scope = sha256(b"seller-retry");
    let key = sha256(b"key-retry");
    let open = |id: &str| {
        LocalJournal::open_personal(&root.path().join(id), &scope, "page", &key).unwrap()
    };
    for (id, delay) in [
        ("brief", StdDuration::from_secs(2)),
        ("long", StdDuration::from_hours(48)),
    ] {
        let journal = open(id);
        let started = Utc::now();
        journal.reserve(started).unwrap();
        let response = Err(WbError::RateLimited {
            request_id: None,
            retry_after: Some(delay),
        });
        assert_eq!(
            finish_page(&journal, response),
            Err(WbReportSourceError::Checkpoint(CheckpointError::Deferred))
        );
        drop(journal);
        let due = open(id).next_allowed_at().unwrap().unwrap();
        assert!(due >= started + Duration::from_std(delay).unwrap().max(Duration::hours(12)));
    }
    let journal = open("unknown");
    let started = Utc::now();
    journal.reserve(started).unwrap();
    assert!(matches!(
        finish_page(&journal, Err(WbError::DeadlineExceeded)),
        Err(WbReportSourceError::Upstream(_))
    ));
    assert_eq!(
        journal.next_allowed_at().unwrap(),
        Some(started + Duration::hours(12))
    );
}

#[tokio::test]
#[ignore = "requires the isolated reporting PostgreSQL fixture"]
async fn delayed_personal_page_and_fresh_journal_follow_the_same_shared_minute() {
    use super::{WbError, WbReportSourceError, checkpoint::sha256, finish_page};
    use chrono::{Duration, Utc};
    use mcp_ozon::wb::{WbClient, WbCredentials};
    use mcp_transport::{marketplace_quota::SharedQuota, test_support::mock_http_with_hook};
    use std::{collections::BTreeMap, time::Duration as StdDuration};

    let seller = "0b56d38d-c865-4dbc-a86f-67278081a240";
    let token = format!(
        "{}.{}.{}",
        URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#),
        URL_SAFE_NO_PAD.encode(
            json!({
                "acc":3, "s":(1_u64<<30)|(1_u64<<13), "sid":seller, "exp":4_102_444_800_i64,
                "t":false, "for":"self"
            })
            .to_string()
        ),
        URL_SAFE_NO_PAD.encode(b"fixture-signature")
    );
    let (url, requests) = mock_http_with_hook(vec![(200, r#"[{"rrdId":7}]"#.into())], |_| {
        std::thread::sleep(StdDuration::from_secs(2));
    });
    let args = arguments("probe-wb", &[]);
    let database = std::env::var("REPORT_SNAPSHOT_TEST_COLLECTOR_URL").unwrap();
    let client = || {
        WbClient::new_for_test(
            StdDuration::from_secs(10),
            BTreeMap::from([(
                args.account.clone(),
                WbCredentials {
                    token: token.clone(),
                },
            )]),
            &url,
            &url,
        )
        .with_shared_quota(SharedQuota::from_database_url(&database))
    };
    let root = tempfile::tempdir().unwrap();
    let open = |directory: &str| {
        LocalJournal::open_personal(
            &root.path().join(directory),
            &sha256(seller.as_bytes()),
            "page",
            &sha256(token.as_bytes()),
        )
        .unwrap()
    };
    let first = open("first");
    first.admit().await.unwrap();
    let response = client()
        .financial_report_page(&args.account, args.from, args.to, 1, 0)
        .await;
    assert!(matches!(response, Ok(Some(_))));
    assert!(requests.recv().unwrap().contains("\"rrdId\":0"));
    let confirmed = Utc::now();
    assert!(finish_page(&first, response).unwrap().is_some());
    drop(first);
    let next = open("first").next_allowed_at().unwrap().unwrap();
    assert!(next >= confirmed + Duration::seconds(60));

    let fresh = open("fresh");
    fresh.admit().await.unwrap();
    let refusal = client()
        .financial_report_page(&args.account, args.from, args.to, 1, 7)
        .await;
    assert!(matches!(refusal, Err(WbError::LocalRateLimited { .. })));
    assert_eq!(
        finish_page(&fresh, refusal),
        Err(WbReportSourceError::Checkpoint(CheckpointError::Deferred))
    );
    drop(fresh);
    let due = open("fresh").next_allowed_at().unwrap().unwrap();
    assert!((due - next).abs() < Duration::seconds(5), "{due} vs {next}");
    assert!(requests.try_recv().is_err());
}
