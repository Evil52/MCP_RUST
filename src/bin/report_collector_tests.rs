use chrono::{TimeZone, Timelike};

use super::*;

fn arguments(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| (*value).to_owned()).collect()
}

#[test]
fn dry_run_cli_defaults_to_morning_and_accepts_only_explicit_report_kinds() {
    assert_eq!(
        parse_command(&arguments(&["collection-preflight"])).unwrap(),
        Command::CollectionPreflight
    );
    assert_eq!(
        parse_command(&arguments(&["refresh-once"])).unwrap(),
        Command::RefreshOnce
    );
    assert!(matches!(
        parse_command(&arguments(&["ozon-dry-run", "ozon", "2026-08-18"])).unwrap(),
        Command::OzonDryRun {
            kind: ReportKind::Morning,
            ..
        }
    ));
    assert!(matches!(
        parse_command(&arguments(&["wb-dry-run", "wb", "2026-08-19", "evening"])).unwrap(),
        Command::WbDryRun {
            kind: ReportKind::Evening,
            ..
        }
    ));
    for invalid in [
        arguments(&["ozon-dry-run", "bad/account", "2026-08-18"]),
        arguments(&["ozon-dry-run", "ozon", "18-08-2026"]),
        arguments(&["ozon-dry-run", "ozon", "2026-08-18", "night"]),
    ] {
        assert!(parse_command(&invalid).is_err());
    }
}

#[test]
fn manager_refresh_reserves_scheduled_windows_and_api_pacing_tail() {
    // UTC 03:00 and 12:00 are 08:00 and 17:00 in Yekaterinburg.
    assert!(refresh_window_is_open(utc(2, 47, 59)));
    assert!(!refresh_window_is_open(utc(2, 48, 0)));
    assert!(!refresh_window_is_open(utc(3, 31, 5)));
    assert!(refresh_window_is_open(utc(3, 31, 6)));
    assert!(refresh_window_is_open(utc(11, 47, 59)));
    assert!(!refresh_window_is_open(utc(11, 48, 0)));
    assert!(!refresh_window_is_open(utc(12, 31, 5)));
    assert!(refresh_window_is_open(utc(12, 31, 6)));
}

fn utc(hour: u32, minute: u32, second: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 8, 18, hour, minute, second)
        .unwrap()
}

#[test]
fn dry_run_windows_match_the_exact_morning_and_evening_cutoffs() {
    let requested_date = NaiveDate::from_ymd_opt(2026, 8, 18).unwrap();
    let morning_now = Utc.with_ymd_and_hms(2026, 8, 19, 3, 10, 0).unwrap();
    let (morning_start, morning_end, morning_cutoff) =
        dry_run_report_window(requested_date, ReportKind::Morning, morning_now).unwrap();
    assert_eq!(business_date(morning_start), requested_date);
    assert_eq!(
        business_date(morning_end),
        NaiveDate::from_ymd_opt(2026, 8, 19).unwrap()
    );
    assert_eq!(morning_cutoff.hour(), 3);

    let evening_now = Utc.with_ymd_and_hms(2026, 8, 18, 12, 20, 0).unwrap();
    let (evening_start, evening_end, evening_cutoff) =
        dry_run_report_window(requested_date, ReportKind::Evening, evening_now).unwrap();
    assert_eq!(business_date(evening_start), requested_date);
    assert_eq!(evening_end, evening_cutoff);
    assert_eq!(evening_cutoff.hour(), 12);

    assert!(
        dry_run_report_window(
            requested_date,
            ReportKind::Evening,
            Utc.with_ymd_and_hms(2026, 8, 18, 11, 59, 59).unwrap(),
        )
        .is_err()
    );
    assert!(
        dry_run_report_window(
            requested_date,
            ReportKind::Evening,
            Utc.with_ymd_and_hms(2026, 8, 19, 11, 59, 59).unwrap(),
        )
        .is_ok()
    );
    assert!(
        dry_run_report_window(
            requested_date,
            ReportKind::Evening,
            Utc.with_ymd_and_hms(2026, 8, 19, 12, 0, 1).unwrap(),
        )
        .is_err()
    );
}

#[tokio::test(start_paused = true)]
async fn cancellation_of_an_active_refresh_reaches_cleanup_before_its_deadline() {
    let cancellation = CancellationToken::new();
    let started = tokio::sync::Notify::new();
    let active = async {
        started.notify_one();
        std::future::pending::<()>().await;
    };
    let released = std::cell::Cell::new(false);
    let refresh = async {
        let result = shutdown::collect(&cancellation, REPORT_TARGET_TOTAL_DEADLINE, active).await;
        assert!(result.is_none());
        released.set(true);
        Ok(())
    };
    let start = tokio::time::Instant::now();
    shutdown::supervise(started.notified(), &cancellation, refresh)
        .await
        .unwrap();
    assert!(released.get());
    assert_eq!(start.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn shutdown_bounds_an_unresponsive_refresh_within_the_container_grace_period() {
    let cancellation = CancellationToken::new();
    let started = tokio::sync::Notify::new();
    let refresh = async {
        started.notify_one();
        cancellation.cancelled().await;
        tokio::time::sleep(REPORT_TARGET_TOTAL_DEADLINE).await;
        Ok(())
    };
    timeout(
        Duration::from_secs(10),
        shutdown::supervise(started.notified(), &cancellation, refresh),
    )
    .await
    .expect("SIGKILL would interrupt the collector")
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn stopping_sources_interrupts_planning_and_reads_and_releases_the_last_owner() {
    for stop_in_plan in [true, false] {
        let cancel = CancellationToken::new();
        let started = tokio::sync::Notify::new();
        let lease = Arc::new(());
        let observer = Arc::downgrade(&lease);
        let work = async {
            let result = background::run_sources(
                &cancel,
                async |_| {
                    if stop_in_plan {
                        started.notify_one();
                        std::future::pending().await
                    } else {
                        Ok(())
                    }
                },
                async || {
                    started.notify_one();
                    std::future::pending().await
                },
            )
            .await;
            drop(lease);
            result
        };
        timeout(
            Duration::from_secs(3),
            shutdown::supervise(started.notified(), &cancel, work),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(observer.upgrade().is_none());
        assert!(cancel.is_cancelled());
    }
}

#[tokio::test(start_paused = true)]
async fn failed_planning_returns_immediately_and_releases_the_signal_listener() {
    let listener = Arc::new(());
    let observer = Arc::downgrade(&listener);
    let signal = async move {
        std::future::pending::<()>().await;
        drop(listener);
    };
    let cancel = CancellationToken::new();
    let work = background::run_sources(
        &cancel,
        async |_| anyhow::bail!("plan unavailable"),
        async || panic!("a failed plan must not reach the marketplace"),
    );
    let error = shutdown::supervise(signal, &cancel, work)
        .await
        .unwrap_err();
    assert_eq!(error.to_string(), "plan unavailable");
    assert!(observer.upgrade().is_none());
}

#[tokio::test(start_paused = true)]
async fn one_transient_read_failure_waits_for_the_next_tick() {
    let cancel = CancellationToken::new();
    let calls = std::cell::Cell::new(0);
    let started = tokio::time::Instant::now();
    let work = background::run_sources(
        &cancel,
        async |_| Ok(()),
        async || {
            calls.set(calls.get() + 1);
            if calls.get() == 1 {
                anyhow::bail!("upstream unavailable");
            }
            cancel.cancel();
            Ok(true)
        },
    );
    timeout(Duration::from_secs(3), work)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(calls.get(), 2);
    assert!(started.elapsed() >= Duration::from_secs(1));
}
