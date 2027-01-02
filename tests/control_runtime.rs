//! Exercise the real Control process against isolated loopback dependencies.
#![cfg(all(unix, feature = "runtime-binaries"))]

use std::{
    fs,
    io::Read,
    net::{SocketAddr, TcpListener},
    process::{Child, Command, Stdio},
    time::Duration,
};

use reqwest::{Client, StatusCode};
use serde_json::{Value, json};
use tokio::time::{sleep, timeout};

struct Control {
    process: Child,
    addr: SocketAddr,
    client: Client,
    _profile: tempfile::TempDir,
}

impl Drop for Control {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

impl Control {
    fn spawn(quota: Option<&str>) -> Self {
        let profile = tempfile::tempdir().unwrap();
        let registry = profile.path().join("registry.json");
        fs::write(&registry, json!({
            "version":1,"actors":[{"id":"local_admin","name":"Admin","role":"admin"}],"accounts":[]
        }).to_string()).unwrap();
        let policy = profile.path().join("policy.json");
        fs::write(
            &policy,
            json!({"version":1,"revision":1,"mode":"disabled"}).to_string(),
        )
        .unwrap();
        let addr = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_mcp-ozon-control"));
        command
            .env_clear()
            .env("CONTROL_MCP_BIND", addr.to_string())
            .env("CONTROL_MCP_ACTOR_ID", "local_admin")
            .env("CONTROL_MCP_ACCESS_CONFIG", registry)
            .env("CONTROL_MCP_POLICY", policy)
            .env("MCP_LOG_FORMAT", "json")
            .env("RUST_LOG", "info")
            .stderr(Stdio::piped());
        if let Some(url) = quota {
            command
                .env("MCP_MARKETPLACE_QUOTA_DATABASE_URL", url)
                .env("MCP_MARKETPLACE_QUOTA_REQUIRED", "true");
        }
        if let Some(file) = std::env::var_os("LLVM_PROFILE_FILE") {
            command.env("LLVM_PROFILE_FILE", file);
        }
        Self {
            process: command.spawn().unwrap(),
            addr,
            _profile: profile,
            client: Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(3))
                .build()
                .unwrap(),
        }
    }

    async fn start(quota: Option<&str>) -> Self {
        let mut control = Self::spawn(quota);
        timeout(Duration::from_secs(12), async {
            loop {
                assert!(
                    control.process.try_wait().unwrap().is_none(),
                    "Control exited before HTTP startup"
                );
                if let Ok(status) = control.probe("readyz").await {
                    assert_eq!(status, StatusCode::OK);
                    break;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("Control startup timeout");
        control
    }

    async fn probe(&self, path: &str) -> reqwest::Result<StatusCode> {
        Ok(self
            .client
            .get(format!("http://{}/{path}", self.addr))
            .send()
            .await?
            .status())
    }

    async fn stop(mut self) -> String {
        assert!(
            Command::new("kill")
                .args(["-TERM", &self.process.id().to_string()])
                .status()
                .unwrap()
                .success()
        );
        timeout(Duration::from_secs(5), async {
            loop {
                if let Some(status) = self.process.try_wait().unwrap() {
                    assert!(status.success(), "Control exited with {status}");
                    break;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("Control shutdown timeout");
        let mut logs = String::new();
        self.process
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut logs)
            .unwrap();
        logs
    }
}

#[tokio::test]
async fn control_honors_sigterm_during_quota_preflight() {
    let quota = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "postgresql://control_writer@{}/test",
        quota.local_addr().unwrap()
    );
    let control = Control::spawn(Some(&url));
    // Keep the handshake open to prove the process is still in preflight.
    let (_pending, _) = timeout(Duration::from_secs(5), quota.accept())
        .await
        .unwrap()
        .unwrap();
    let records = control.stop().await;
    assert!(!records.contains("control_started"));
}

#[tokio::test]
async fn control_emits_structured_start_and_stop_events() {
    let records = Control::start(None).await.stop().await;
    assert!(!records.contains("local_admin"));
    let entries: Vec<Value> = records
        .lines()
        .map(|line| serde_json::from_str(line).expect("Control must emit JSON records"))
        .collect();
    for event in ["control_started", "control_stopped"] {
        assert_eq!(
            entries
                .iter()
                .filter(|entry| entry["level"] == "INFO"
                    && entry["fields"]["event"] == event
                    && entry["fields"]["transport"] == "http")
                .count(),
            1,
            "{event}"
        );
    }
}

#[tokio::test]
#[ignore = "requires isolated position PostgreSQL"]
async fn control_loses_readiness_but_stays_live_when_the_quota_connection_fails() {
    // Drop just the connection to the disposable quota DB. Leave the DB, grants
    // and any other sessions intact.
    let mut database =
        reqwest::Url::parse(&std::env::var("WB_CONTROL_TEST_DATABASE_URL").unwrap()).unwrap();
    assert_eq!(database.host_str(), Some("127.0.0.1"));
    let upstream = SocketAddr::from(([127, 0, 0, 1], database.port().unwrap()));
    let proxy = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    database
        .set_port(Some(proxy.local_addr().unwrap().port()))
        .unwrap();
    let relay = tokio::spawn(async move {
        let (mut client, _) = proxy.accept().await.unwrap();
        drop(proxy);
        let mut db = tokio::net::TcpStream::connect(upstream).await.unwrap();
        tokio::io::copy_bidirectional(&mut client, &mut db).await
    });
    let control = Control::start(Some(database.as_str())).await;
    relay.abort();
    assert!(relay.await.unwrap_err().is_cancelled());
    for path in ["readyz", "health"] {
        assert_eq!(
            control.probe(path).await.unwrap(),
            StatusCode::SERVICE_UNAVAILABLE,
            "{path}"
        );
    }
    assert_eq!(control.probe("livez").await.unwrap(), StatusCode::OK);
    let records = control.stop().await;
    assert!(!records.contains("postgresql://"));
}
