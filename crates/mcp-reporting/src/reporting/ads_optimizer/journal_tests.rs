use std::os::unix::fs::symlink;

use super::*;
use crate::test_support::private_tempdir;

const EVIDENCE: &[u8] = include_bytes!("../../../../../config/ads-optimizer.example.json");

fn report(evidence: &[u8]) -> (ShadowReport, Vec<u8>) {
    let report = recommend(parse_input(evidence).unwrap()).unwrap();
    let bytes = json_bytes(&report).unwrap();
    (report, bytes)
}

#[test]
fn artifact_hash_uses_standard_sha256_of_exact_file_bytes() {
    let identity = artifact("fixture.json", b"abc");
    assert_eq!(identity.file_name, "fixture.json");
    assert_eq!(identity.size_bytes, 3);
    assert_eq!(
        identity.sha256,
        "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    );
}

#[test]
fn archives_exact_bytes_private_permissions_and_distinct_evidence_clock() {
    let directory = private_tempdir();
    let run = directory.path().join("run");
    let (report, report_bytes) = report(EVIDENCE);
    let started = Utc::now();
    let manifest = record_run(&run, EVIDENCE, &report, &report_bytes).unwrap();
    let finished = Utc::now();
    assert!((started..=finished).contains(&manifest.recorded_at));
    assert_eq!(manifest.as_of, report.as_of);
    assert_eq!(manifest.input_sha256, report.input_sha256);
    assert_eq!(manifest.optimizer_version, env!("CARGO_PKG_VERSION"));
    let input = parse_input(EVIDENCE).unwrap();
    assert_eq!(manifest.observed_at, input.observed_at);
    assert_eq!(manifest.window_start, input.window_start);
    assert_eq!(manifest.window_end, input.window_end);
    assert_eq!(manifest.account_id, input.account_id);
    assert_eq!(manifest.objective, input.objective);
    assert_eq!(manifest.evidence, artifact("evidence.json", EVIDENCE));
    assert_eq!(manifest.report, artifact("report.json", &report_bytes));
    assert_eq!(fs::read(run.join("evidence.json")).unwrap(), EVIDENCE);
    assert_eq!(fs::read(run.join("report.json")).unwrap(), report_bytes);
    let saved: RunManifest =
        serde_json::from_slice(&fs::read(run.join("manifest.json")).unwrap()).unwrap();
    assert_eq!(saved, manifest);
    assert_eq!(fs::read_dir(&run).unwrap().count(), 3);
    assert_eq!(
        fs::metadata(&run).unwrap().permissions().mode() & 0o777,
        0o700
    );
    for name in ["evidence.json", "report.json", "manifest.json"] {
        assert_eq!(
            fs::metadata(run.join(name)).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
}

#[test]
fn raw_format_changes_are_separate_from_reproducible_report_identity() {
    let directory = private_tempdir();
    let run = directory.path().join("run");
    let (first_report, first_bytes) = report(EVIDENCE);
    let mut reformatted = EVIDENCE.to_vec();
    reformatted.extend_from_slice(b"\n   \n");
    let (second_report, second_bytes) = report(&reformatted);
    assert_eq!(first_report, second_report);
    assert_eq!(first_bytes, second_bytes);
    let first = record_run(&run, EVIDENCE, &first_report, &first_bytes).unwrap();
    let second = record_run(
        &directory.path().join("second"),
        &reformatted,
        &second_report,
        &second_bytes,
    )
    .unwrap();
    assert_eq!(first.input_sha256, second.input_sha256);
    assert_eq!(first.report, second.report);
    assert_ne!(first.evidence.sha256, second.evidence.sha256);
    assert_eq!(first.as_of, second.as_of);
}

#[test]
fn forged_report_or_different_report_bytes_fail_before_creating_archive() {
    let directory = private_tempdir();
    let run = directory.path().join("run");
    let (mut report, report_bytes) = report(EVIDENCE);
    report.allocated_daily_budget_minor += 1;
    assert_eq!(
        record_run(&run, EVIDENCE, &report, &report_bytes),
        Err(JournalError::InvalidReport)
    );
    report.allocated_daily_budget_minor -= 1;
    let mut altered = report_bytes;
    altered.push(b' ');
    assert_eq!(
        record_run(&run, EVIDENCE, &report, &altered),
        Err(JournalError::InvalidReport)
    );
    assert!(!run.exists());
}

#[test]
fn invalid_and_oversized_evidence_and_output_have_no_side_effects() {
    let directory = private_tempdir();
    let run = directory.path().join("run");
    let (report, report_bytes) = report(EVIDENCE);
    for (evidence, output, error) in [
        (
            b"{invalid".to_vec(),
            report_bytes.clone(),
            JournalError::InvalidEvidence,
        ),
        (
            vec![b' '; MAX_INPUT_BYTES + 1],
            report_bytes,
            JournalError::LimitExceeded,
        ),
        (
            EVIDENCE.to_vec(),
            vec![b' '; MAX_REPORT_BYTES + 1],
            JournalError::LimitExceeded,
        ),
    ] {
        assert_eq!(record_run(&run, &evidence, &report, &output), Err(error));
        assert!(!run.exists());
    }
}

#[test]
fn exact_four_mib_input_is_archived_without_relaxing_the_input_limit() {
    let directory = private_tempdir();
    let run = directory.path().join("run");
    let mut evidence = EVIDENCE.to_vec();
    evidence.resize(MAX_INPUT_BYTES, b' ');
    let (report, report_bytes) = report(&evidence);
    let manifest = record_run(&run, &evidence, &report, &report_bytes).unwrap();
    assert_eq!(manifest.evidence.size_bytes, MAX_INPUT_BYTES as u64);
    assert_eq!(fs::read(run.join("evidence.json")).unwrap(), evidence);
}

#[test]
fn completed_or_tampered_existing_run_is_never_reused_or_overwritten() {
    let directory = private_tempdir();
    let run = directory.path().join("run");
    let (report, report_bytes) = report(EVIDENCE);
    record_run(&run, EVIDENCE, &report, &report_bytes).unwrap();
    let manifest = fs::read(run.join("manifest.json")).unwrap();
    for tamper in [false, true] {
        if tamper {
            fs::write(run.join("evidence.json"), b"tampered").unwrap();
        }
        assert_eq!(
            record_run(&run, EVIDENCE, &report, &report_bytes),
            Err(JournalError::DestinationExists)
        );
        assert_eq!(fs::read(run.join("manifest.json")).unwrap(), manifest);
    }
    assert_eq!(fs::read(run.join("evidence.json")).unwrap(), b"tampered");
}

#[test]
fn concurrent_writers_cannot_share_the_same_run_directory() {
    let directory = private_tempdir();
    let run = directory.path().join("run");
    let (report, report_bytes) = report(EVIDENCE);
    let barrier = std::sync::Barrier::new(2);
    let results = std::thread::scope(|scope| {
        let write = || {
            barrier.wait();
            record_run(&run, EVIDENCE, &report, &report_bytes)
        };
        let first = scope.spawn(write);
        let second = scope.spawn(write);
        [first.join().unwrap(), second.join().unwrap()]
    });
    assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
    assert_eq!(
        results
            .iter()
            .filter(|result| **result == Err(JournalError::DestinationExists))
            .count(),
        1
    );
    assert_eq!(fs::read(run.join("report.json")).unwrap(), report_bytes);
}

#[test]
fn existing_file_empty_directory_and_dangling_symlink_fence_destination() {
    let directory = private_tempdir();
    let (report, report_bytes) = report(EVIDENCE);
    fs::write(directory.path().join("file"), b"preserved").unwrap();
    fs::create_dir(directory.path().join("empty")).unwrap();
    symlink(
        directory.path().join("missing"),
        directory.path().join("link"),
    )
    .unwrap();
    for name in ["file", "empty", "link"] {
        assert_eq!(
            record_run(
                &directory.path().join(name),
                EVIDENCE,
                &report,
                &report_bytes
            ),
            Err(JournalError::DestinationExists)
        );
    }
    assert_eq!(
        fs::read(directory.path().join("file")).unwrap(),
        b"preserved"
    );
    assert!(!directory.path().join("missing").exists());
}

#[test]
fn missing_symlink_or_writable_parent_and_dot_segments_are_rejected() {
    let directory = private_tempdir();
    let run = directory.path().join("run");
    let (report, report_bytes) = report(EVIDENCE);
    symlink(directory.path(), directory.path().join("linked-parent")).unwrap();
    fs::create_dir(directory.path().join("writable")).unwrap();
    fs::set_permissions(
        directory.path().join("writable"),
        fs::Permissions::from_mode(0o777),
    )
    .unwrap();
    for path in [
        directory.path().join("missing/run"),
        directory.path().join("linked-parent/run"),
        directory.path().join("writable/run"),
    ] {
        assert_eq!(
            record_run(&path, EVIDENCE, &report, &report_bytes),
            Err(JournalError::UnsafeParent)
        );
    }
    for path in [
        directory.path().join("./run"),
        directory.path().join("../run"),
        PathBuf::from("/"),
    ] {
        assert_eq!(
            record_run(&path, EVIDENCE, &report, &report_bytes),
            Err(JournalError::InvalidPath)
        );
    }
    assert!(!run.exists());
}

#[test]
fn failed_artifact_write_preserves_partial_run_without_completion_manifest() {
    fn fail_report(path: &Path, bytes: &[u8]) -> Result<(), JournalError> {
        if path.file_name().is_some_and(|name| name == "report.json") {
            // Model a partial disk write, not merely a validation failure.
            write_new_file(path, b"partial")?;
            return Err(JournalError::Unavailable);
        }
        write_new_file(path, bytes)
    }

    let directory = private_tempdir();
    let run = directory.path().join("run");
    DirBuilder::new().mode(0o700).create(&run).unwrap();
    let (report, report_bytes) = report(EVIDENCE);
    assert_eq!(
        persist_artifacts(&run, EVIDENCE, &report_bytes, b"{}", fail_report),
        Err(JournalError::Unavailable)
    );
    assert_eq!(fs::read(run.join("evidence.json")).unwrap(), EVIDENCE);
    assert_eq!(fs::read(run.join("report.json")).unwrap(), b"partial");
    assert!(!run.join("manifest.json").exists());
    assert_eq!(
        record_run(&run, EVIDENCE, &report, &report_bytes),
        Err(JournalError::DestinationExists)
    );
}

#[test]
fn storage_errors_do_not_include_evidence_or_destination_values() {
    let directory = private_tempdir();
    let (report, report_bytes) = report(EVIDENCE);
    let secret = "SECRET_MUST_NOT_APPEAR";
    let error = record_run(
        &directory.path().join(secret),
        secret.as_bytes(),
        &report,
        &report_bytes,
    )
    .unwrap_err();
    let text = error.to_string();
    assert!(!text.contains(secret));
    assert!(!text.contains(directory.path().to_str().unwrap()));
}
