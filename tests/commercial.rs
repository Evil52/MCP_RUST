//! Exercise the real operator CLI with ephemeral local fixtures. Never inherit
//! production settings or a seller token, even in a developer shell.
#![cfg(all(unix, feature = "runtime-binaries"))]
use axum::http::StatusCode;
use base64::{
    Engine as _,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use serde_json::{Value, json};
use std::{
    fs,
    io::{Read as _, Write as _},
    net::{SocketAddr, TcpListener, TcpStream},
    os::unix::fs::{DirBuilderExt as _, OpenOptionsExt as _},
    path::PathBuf,
    process::{Child, Command, Output, Stdio},
    time::{Duration, Instant},
};
struct Temp {
    root: PathBuf,
    cfg: Value,
    access: Value,
}
impl Temp {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!("mcp-tenant-{:x}", getrandom::u64().unwrap()));
        fs::DirBuilder::new().mode(0o700).create(&root).unwrap();
        fs::DirBuilder::new()
            .mode(0o700)
            .create(root.join("north"))
            .unwrap();
        let mut cfg: Value =
            serde_json::from_str(include_str!("../config/commercial.example.json")).unwrap();
        let access =
            serde_json::from_str(include_str!("../config/access.commercial.example.json")).unwrap();
        cfg["state_dir"] = json!(root.join("north"));
        cfg["key_file"] = json!(root.join("key"));
        cfg["registry"] = json!(root.join("access.json"));
        let tree = Self { root, cfg, access };
        tree.write_secret("key", &STANDARD.encode([2u8; 32]));
        tree
    }
    fn write_secret(&self, name: &str, data: &str) {
        fs::OpenOptions::new()
            .write(true)
            .truncate(true)
            .create(true)
            .mode(0o600)
            .open(self.root.join(name))
            .unwrap()
            .write_all(data.as_bytes())
            .unwrap();
    }
    fn server(&self) -> Command {
        let path = self.root.join("tenant.json");
        fs::write(&path, self.cfg.to_string()).unwrap();
        fs::write(self.root.join("access.json"), self.access.to_string()).unwrap();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_mcp-ozon"));
        cmd.env_clear()
            .env("MCP_DEPLOYMENT_MODE", "saas")
            .env("MCP_TENANT_CONFIG", path)
            .current_dir(&self.root);
        if let Some(p) = std::env::var_os("LLVM_PROFILE_FILE") {
            cmd.env("LLVM_PROFILE_FILE", p);
        }
        cmd
    }
    fn run(&self, args: &[&str], ok: bool) -> Output {
        let result = self.server().arg("tenant").args(args).output().unwrap();
        assert_eq!(
            result.status.success(),
            ok,
            "{args:?} {}",
            String::from_utf8_lossy(&result.stderr)
        );
        result
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}
struct Worker(Child);
impl Drop for Worker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn profiles_fail_closed_before_network_or_secrets() {
    let mut t = Temp::new();
    t.run(&["check"], true);
    for mode in ["", "on_premise", "typo"] {
        assert!(
            !t.server()
                .env("MCP_DEPLOYMENT_MODE", mode)
                .args(["tenant", "check"])
                .status()
                .unwrap()
                .success()
        );
    }
    t.cfg["enabled"] = json!(true);
    for policy in ["EXTERNAL_RESTRICTED", "SYNTHETIC_DEMO"] {
        t.cfg["data_policy"] = json!(policy);
        let output = t.server().output().unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("LOCAL_ONLY"));
    }
    t.cfg["data_policy"] = json!("LOCAL_ONLY");
    let output = t.server().env("MCP_AUTH_MODE", "dev").output().unwrap();
    assert!(String::from_utf8_lossy(&output.stderr).contains("legacy"));
    for (field, bad) in [
        ("tenant", "../north"),
        ("bind", "0.0.0.0:9000"),
        ("audience", "https://example.org/south/mcp"),
        ("issuer", "http://example.org"),
        ("data_policy", "UNSAFE"),
    ] {
        let previous = t.cfg[field].take();
        t.cfg[field] = json!(bad);
        t.run(&["check"], false);
        t.cfg[field] = previous;
    }
    for (entry, field) in [
        (0, "organization"),
        (1, "organization"),
        (0, "seller_client_id"),
        (0, "ozon"),
        (1, "wildberries"),
    ] {
        let previous = t.access["accounts"][entry][field].take();
        t.access["accounts"][entry][field] = json!("south");
        t.run(&["check"], false);
        t.access["accounts"][entry][field] = previous;
    }
    t.access["actors"][0]["oidc"] = json!({"username":"manager"});
    t.run(&["check"], false);
}

#[test]
fn check_rejects_ambiguous_wb_report_rates_without_blocking_maintenance() {
    const LEGACY: &str = "wb:analytics:/api/v2/nm-report/downloads";
    const STATUS: &str = "wb:analytics:GET:/api/v2/nm-report/downloads";
    const CREATE: &str = "wb:analytics:POST:/api/v2/nm-report/downloads";
    let rate = || json!({"units_per_request": 1, "kopecks_per_unit": 0});
    let mut t = Temp::new();
    t.cfg["billing"]["rates"][LEGACY] = rate();
    let output = t.run(&["check"], false);
    let error = String::from_utf8_lossy(&output.stderr);
    for key in [LEGACY, STATUS, CREATE] {
        assert!(error.contains(key), "missing {key} in {error}");
    }

    t.run(&["init"], true);
    t.run(&["rewrap"], true);
    let usage: Value = serde_json::from_slice(&t.run(&["usage"], true).stdout).unwrap();
    assert_eq!(usage["monthly"]["requests"], 0);
    t.run(&["disable"], true);

    t.cfg["billing"]["rates"][STATUS] = rate();
    t.run(&["check"], false);
    for key in [STATUS, CREATE] {
        t.cfg["billing"]["rates"] = json!({ (key): rate() });
        t.run(&["check"], true);
    }
    t.cfg["billing"]["rates"] = json!({ (STATUS): rate(), (CREATE): rate() });
    t.run(&["check"], true);
}

#[test]
fn maintenance_preserves_ledger_and_rejects_wrong_token_without_disclosure() {
    let t = Temp::new();
    t.run(&["usage"], false);
    t.run(&["init"], true);
    t.run(&["init"], false);
    t.run(&["put", "reservations/v1", "key"], false);
    t.write_secret("app-secret", "synthetic-private-value");
    t.run(&["put", "ozon-client-secret", "app-secret"], true);
    t.run(&["rewrap"], true);
    t.run(&["revoke", "other"], false);
    t.run(&["revoke", "north_store"], true);
    let wb = t.run(&["put", "wb-token", "north_wb", "app-secret"], false);
    assert!(!String::from_utf8_lossy(&wb.stderr).contains("synthetic-private-value"));
    t.run(&["put", "wb-token", "south", "app-secret"], false);
    t.run(&["put", "wb-service-secret", "app-secret"], false);
    let report = t.run(&["usage"], true);
    assert!(!String::from_utf8_lossy(&report.stdout).contains("synthetic-private-value"));
    let parsed: Value = serde_json::from_slice(&report.stdout).unwrap();
    assert_eq!(parsed["monthly"]["requests"], 0);
    assert_eq!(parsed["active_policy"], Value::Null);
    assert_eq!(parsed["at_least_80_percent"], Value::Null);
    t.run(&["disable"], true);
    assert!(t.root.join("north/DISABLED").is_file());
}

fn assert_probe_status(response: &str, expected: StatusCode) {
    let actual = response
        .strip_prefix("HTTP/1.1 ")
        .and_then(|line| line.split_once(' '))
        .and_then(|(code, _)| StatusCode::from_bytes(code.as_bytes()).ok());
    // Only the test's expectation belongs in logs, even if the worker returned a token.
    assert!(actual == Some(expected), "expected HTTP/1.1 {expected}");
}

#[test]
fn mismatched_status_never_prints_the_response() {
    let response =
        "HTTP/1.1 503 synthetic-reason\r\nX-Test: synthetic-header\r\n\r\nsynthetic-body";
    let panic =
        std::panic::catch_unwind(|| assert_probe_status(response, StatusCode::UNAUTHORIZED))
            .expect_err("wrong HTTP status must fail the probe");
    let diagnostic = panic.downcast_ref::<String>().expect("formatted failure");
    assert!(!diagnostic.contains("synthetic-"));
}

fn provision_worker() -> (Temp, SocketAddr, String) {
    let mut t = Temp::new();
    t.access["accounts"].as_array_mut().unwrap().remove(0);
    t.cfg["ozon"] = Value::Null;
    t.cfg["enabled"] = json!(true);
    t.cfg["data_policy"] = json!("LOCAL_ONLY");
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = socket.local_addr().unwrap();
    t.cfg["bind"] = json!(addr);
    t.run(&["init"], true);
    let claims = json!({"acc":1,"sid":t.access["accounts"][0]["wildberries"]["seller_sid"],"s":(1_u64<<30)|0x3ffe,"t":false,"exp":4_102_444_800_i64});
    let token = format!(
        "{}.{}.{}",
        URL_SAFE_NO_PAD.encode(br#"{"alg":"ES256","typ":"JWT"}"#),
        URL_SAFE_NO_PAD.encode(claims.to_string()),
        URL_SAFE_NO_PAD.encode([0_u8; 64])
    );
    t.write_secret("wb", &token);
    t.run(&["put", "wb-token", "north_wb", "wb"], true);
    (t, addr, token)
}

fn wait_for_listener(worker: &mut Worker, addr: SocketAddr) -> TcpStream {
    let start = Instant::now();
    loop {
        assert!(worker.0.try_wait().unwrap().is_none() && start.elapsed() < Duration::from_secs(8));
        if let Ok(stream) = TcpStream::connect(addr) {
            return stream;
        }
        std::thread::sleep(Duration::from_millis(40));
    }
}

#[test]
fn worker_and_standby_reject_legacy_rates_before_binding() {
    let (mut t, addr, _) = provision_worker();
    // Keep an old worker from hanging this test if it reaches bind.
    let _occupied = TcpListener::bind(addr).unwrap();
    t.cfg["billing"]["rates"]["wb:analytics:/api/v2/nm-report/downloads"] =
        json!({"units_per_request": 1, "kopecks_per_unit": 0});
    for args in [&[][..], &["--standby"][..]] {
        let output = t.server().args(args).output().unwrap();
        assert!(!output.status.success());
        let diagnostic = String::from_utf8_lossy(&output.stderr);
        for method in ["GET", "POST"] {
            assert!(
                diagnostic.contains(&format!(
                    "wb:analytics:{method}:/api/v2/nm-report/downloads"
                )),
                "missing rate migration advice for {args:?}"
            );
        }
        t.run(&["rewrap"], true);
        t.run(&["usage"], true);
    }
}

#[test]
fn malformed_standby_never_falls_back_to_on_premise() {
    let temp = Temp::new();
    for args in [["--standby", "extra"], ["extra", "--standby"]] {
        let output = temp
            .server()
            .env_remove("MCP_DEPLOYMENT_MODE")
            .env_remove("MCP_TENANT_CONFIG")
            .env("MCP_BIND", "invalid")
            .args(args)
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("unexpected tenant worker arguments")
        );
    }
}

fn waiting_standby(t: &Temp) -> Worker {
    let event = t.root.join("standby.log");
    let mut standby = Worker(
        t.server()
            .arg("--standby")
            .stderr(fs::File::create(&event).unwrap())
            .spawn()
            .unwrap(),
    );
    let start = Instant::now();
    while !fs::read_to_string(&event)
        .unwrap()
        .contains("waiting for tenant lease")
    {
        assert!(
            standby.0.try_wait().unwrap().is_none(),
            "standby exited before handover"
        );
        assert!(start.elapsed() < Duration::from_secs(10));
        std::thread::sleep(Duration::from_millis(40));
    }
    standby
}

fn terminate(worker: &mut Worker) {
    assert!(
        Command::new("kill")
            .arg("-TERM")
            .arg(worker.0.id().to_string())
            .status()
            .unwrap()
            .success()
    );
    let start = Instant::now();
    loop {
        if let Some(status) = worker.0.try_wait().unwrap() {
            assert!(
                status.success(),
                "expected clean SIGTERM exit, got {status}"
            );
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(5), "SIGTERM timeout");
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn worker_emits_filtered_json_lifecycle_events_without_credentials() {
    let (t, addr, token) = provision_worker();
    for (filter, emits_info) in [("mcp_ozon=info", true), ("warn", false)] {
        let log = t.root.join("worker.log");
        let mut worker = Worker(
            t.server()
                .env("RUST_LOG", filter)
                .env("MCP_LOG_FORMAT", "json")
                .stderr(fs::File::create(&log).unwrap())
                .spawn()
                .unwrap(),
        );
        drop(wait_for_listener(&mut worker, addr));
        terminate(&mut worker);
        let records = fs::read_to_string(log).unwrap();
        assert!(!records.contains(&token));
        let events: Vec<Value> = records
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        for event in ["http_started", "http_stopped"] {
            assert_eq!(
                events
                    .iter()
                    .any(|entry| entry["level"] == "INFO" && entry["fields"]["event"] == event),
                emits_info,
                "{event}"
            );
        }
    }
}

#[test]
fn sigterm_stops_waiting_standby_before_handover() {
    let (t, addr, _) = provision_worker();
    let mut active = Worker(t.server().spawn().unwrap());
    drop(wait_for_listener(&mut active, addr));
    let mut standby = waiting_standby(&t);
    terminate(&mut standby);
    assert!(active.0.try_wait().unwrap().is_none());
    drop(active);
    t.run(&["rewrap"], true);
    assert!(TcpStream::connect(addr).is_err());
}

#[tokio::test]
async fn sigterm_cancels_handover_and_releases_the_lease_during_quota_preflight() {
    let (t, addr, _) = provision_worker();
    let quota = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let db = quota.local_addr().unwrap();
    let mut standby = Worker(
        t.server()
            .arg("--standby")
            .env(
                "MCP_MARKETPLACE_QUOTA_DATABASE_URL",
                format!("postgresql://report_collector@{db}/test"),
            )
            .spawn()
            .unwrap(),
    );
    // Keep the accepted PostgreSQL connection open without answering startup.
    let (_pending, _) = tokio::time::timeout(Duration::from_secs(5), quota.accept())
        .await
        .expect("standby did not reach quota preflight")
        .unwrap();
    t.run(&["rewrap"], false);
    terminate(&mut standby);
    t.run(&["rewrap"], true);
    assert!(TcpStream::connect(addr).is_err());
}

#[test]
fn standby_takes_over_only_after_the_active_process_exits() {
    let (mut t, addr, _) = provision_worker();
    t.cfg["billing"]["max_daily_requests"] = json!(100);
    let mut active = Worker(t.server().spawn().unwrap());
    drop(wait_for_listener(&mut active, addr));
    let mut standby = waiting_standby(&t);
    assert!(active.0.try_wait().unwrap().is_none());
    t.cfg["billing"]["max_daily_requests"] = json!(200);
    let before: Value = serde_json::from_slice(&t.run(&["usage"], true).stdout).unwrap();
    assert_eq!(before["active_policy"]["max_daily_requests"], 100);
    assert_eq!(before["policy_matches_profile"], false);
    drop(active);
    let mut socket = wait_for_listener(&mut standby, addr);
    socket
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    write!(
        socket,
        "GET /readyz HTTP/1.1
Host: north.example.org
Connection: close

"
    )
    .unwrap();
    let mut response = String::new();
    socket.read_to_string(&mut response).unwrap();
    assert_probe_status(&response, StatusCode::OK);
    let after: Value = serde_json::from_slice(&t.run(&["usage"], true).stdout).unwrap();
    assert_eq!(after["active_policy"]["max_daily_requests"], 200);
    assert_eq!(after["policy_matches_profile"], true);
    t.run(&["rewrap"], false);
    t.run(&["disable"], true);
    drop(standby);
    let stopped: Value = serde_json::from_slice(&t.run(&["usage"], true).stdout).unwrap();
    assert_eq!(stopped["active_policy"], Value::Null);
    assert_eq!(stopped["at_least_80_percent"], Value::Null);
    let result = t.server().arg("--standby").output().unwrap();
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("tenant disabled"));
}

#[test]
fn wb_only_worker_refuses_unauthenticated_http_and_respects_stop() {
    let (t, addr, token) = provision_worker();
    let mut worker = Worker(t.server().stdin(Stdio::null()).spawn().unwrap());
    let conn = wait_for_listener(&mut worker, addr);
    let probe = |mut stream: TcpStream, host: &str, status: StatusCode| {
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        write!(stream,"POST /mcp HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\nAccept: application/json, text/event-stream\r\nContent-Type: application/json\r\nContent-Length: 2\r\n\r\n{{}}").unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        assert_probe_status(&response, status);
        assert!(!response.contains(&token));
    };
    probe(conn, "south.example.org", StatusCode::FORBIDDEN);
    probe(
        TcpStream::connect(addr).unwrap(),
        "north.example.org",
        StatusCode::UNAUTHORIZED,
    );
    // Read a consistent reservation snapshot without releasing the writer lease.
    let report: Value = serde_json::from_slice(&t.run(&["usage"], true).stdout).unwrap();
    assert_eq!(report["monthly"]["requests"], 0);
    t.run(&["rewrap"], false);
    t.run(&["revoke-wb", "north_wb"], false);
    t.run(&["disable"], true);
    drop(worker);
    let result = t.server().output().unwrap();
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("tenant disabled"));
    t.run(&["revoke-wb", "north_wb"], true);
}

#[test]
fn offline_tenant_restore_checks_the_registry_usage_and_readiness_before_traffic() {
    let (source, addr, _) = provision_worker();
    let before: Value = serde_json::from_slice(&source.run(&["usage"], true).stdout).unwrap();
    let mut restored = Temp::new();
    let read =
        |name| serde_json::from_slice::<Value>(&fs::read(source.root.join(name)).unwrap()).unwrap();
    let mut profile = read("tenant.json");
    for key in ["key_file", "state_dir", "registry"] {
        profile[key] = restored.cfg[key].take();
    }
    restored.cfg = profile;
    restored.access = read("access.json");
    for entry in fs::read_dir(source.root.join("north")).unwrap() {
        let file = entry.unwrap();
        fs::copy(
            file.path(),
            restored.root.join("north").join(file.file_name()),
        )
        .unwrap();
    }
    let separate_key = fs::read(source.root.join("key")).unwrap();
    drop(source);
    restored.run(&["check"], true);
    restored.write_secret("key", &STANDARD.encode([3u8; 32]));
    restored.run(&["usage"], false);
    restored.write_secret("key", std::str::from_utf8(&separate_key).unwrap());
    let after: Value = serde_json::from_slice(&restored.run(&["usage"], true).stdout).unwrap();
    assert_eq!(after["reservations"], before["reservations"]);
    assert_eq!(after["monthly"], before["monthly"]);
    let mut worker = Worker(restored.server().spawn().unwrap());
    let mut stream = wait_for_listener(&mut worker, addr);
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    write!(
        stream,
        "GET /readyz HTTP/1.1\r\nHost: north.example.org\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    assert_probe_status(&response, StatusCode::OK);
    restored.run(&["rewrap"], false);
    terminate(&mut worker);
    restored.run(&["rewrap"], true);
}
