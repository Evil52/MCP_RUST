//! Real process signals and a local PostgreSQL startup gate. No credentials
//! or ambient configuration from any running deployment are inherited.
#![cfg(all(unix, feature = "runtime-binaries"))]

use std::{fs, process::Stdio, time::Duration};
use tokio::{net::TcpListener, time::timeout};

#[tokio::test]
async fn sigterm_during_database_startup_closes_the_connection_and_exits_cleanly() {
    for mode in ["run-sources", "run-advertising-history", "run-scheduler"] {
        stop_at_startup(mode).await;
    }
}

async fn stop_at_startup(mode: &str) {
    let root = tempfile::tempdir().unwrap();
    let registry = root.path().join("access.json");
    let policy = root.path().join("policy.json");
    fs::write(
        &registry,
        include_bytes!("../config/access.commercial.example.json"),
    )
    .unwrap();
    fs::write(&policy, r#"{"version":1,"enabled":true,"timezone":"Asia/Yekaterinburg","account_ids":["north_wb"]}"#).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_report-collector"));
    command
        .env_clear()
        .current_dir(root.path())
        .arg(mode)
        .env(
            "REPORT_COLLECTOR_DATABASE_URL",
            format!("postgresql://report_collector:test@{addr}/test"),
        )
        .env("REPORT_COLLECTOR_MODE", "scheduled")
        .env("MCP_ACCESS_CONFIG", registry)
        .env("REPORT_COLLECTION_POLICY", policy)
        .env("REPORT_COLLECTOR_CREDENTIAL_DIR", root.path())
        .stdin(Stdio::null());
    if let Some(profile) = std::env::var_os("LLVM_PROFILE_FILE") {
        command.env("LLVM_PROFILE_FILE", profile);
    }
    let mut child = command.spawn().unwrap();
    let connection = timeout(Duration::from_secs(5), listener.accept()).await;
    if connection.is_err() {
        let _ = child.kill();
        let _ = child.wait();
        panic!("collector did not start preflight");
    }
    let (mut socket, _) = connection.unwrap().unwrap();
    assert!(
        std::process::Command::new("kill")
            .arg("-TERM")
            .arg(child.id().to_string())
            .status()
            .unwrap()
            .success()
    );
    let exit = timeout(Duration::from_secs(3), async {
        loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    if exit.is_err() {
        let _ = child.kill();
        let _ = child.wait();
    }
    let status = exit.unwrap_or_else(|_| panic!("{mode} did not cancel its startup"));
    assert!(status.success(), "unclean SIGTERM exit {status}");
    let result = timeout(
        Duration::from_secs(1),
        tokio::io::copy(&mut socket, &mut tokio::io::sink()),
    )
    .await
    .unwrap();
    assert!(result.is_ok() || result.unwrap_err().kind() == std::io::ErrorKind::ConnectionReset);
}
