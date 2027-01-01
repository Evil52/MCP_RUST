#![cfg(feature = "runtime-binaries")]

use std::{
    io::{BufRead, BufReader, Write},
    process::{Child, Command, Stdio},
    sync::mpsc::{self, Receiver},
    thread,
    time::Duration,
};

use serde_json::{Value, json};

const TIMEOUT: Duration = Duration::from_secs(10);

fn isolate(command: &mut Command) {
    command.env_clear();
    if let Some(profile_file) = std::env::var_os("LLVM_PROFILE_FILE") {
        command.env("LLVM_PROFILE_FILE", profile_file);
    }
}

fn command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_mcp-marketplace-demo"));
    isolate(&mut command);
    command
}

struct Session {
    child: Child,
    replies: Receiver<String>,
    next_id: u64,
}

impl Drop for Session {
    fn drop(&mut self) {
        // Let rmcp shut down on EOF and flush coverage before reaping the child.
        drop(self.child.stdin.take());
        if !matches!(
            self.replies.recv_timeout(TIMEOUT),
            Err(mpsc::RecvTimeoutError::Disconnected)
        ) {
            let _ = self.child.kill();
        }
        let _ = self.child.wait();
    }
}

impl Session {
    fn open(tenant: &str) -> Self {
        let (session, start) = Self::initialize(
            command()
                .args(["--tenant", tenant])
                .env("OZON_API_KEY", "never-disclose-me")
                .env("MCP_REPORTING_DATABASE_URL", "not-a-url")
                .env("MCP_TRANSPORT", "http"),
        );
        assert_eq!(
            start["result"]["serverInfo"]["name"],
            "mcp-marketplace-demo"
        );
        assert!(
            start["result"]["instructions"]
                .as_str()
                .unwrap()
                .contains("SYNTHETIC_DEMO")
        );
        session
    }

    fn initialize(command: &mut Command) -> (Self, Value) {
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let output = child.stdout.take().unwrap();
        let (sender, replies) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(output).lines() {
                if sender.send(line.unwrap()).is_err() {
                    break;
                }
            }
        });
        let mut session = Self {
            child,
            replies,
            next_id: 1,
        };
        let start = session.send(
            "initialize",
            &json!({
                "protocolVersion":"2025-11-25","capabilities":{},
                "clientInfo":{"name":"offline-demo-test","version":"1"}
            }),
        );
        writeln!(
            session.child.stdin.as_mut().unwrap(),
            "{}",
            json!({
                "jsonrpc":"2.0", "method":"notifications/initialized"
            })
        )
        .unwrap();
        (session, start)
    }

    fn send(&mut self, method: &str, params: &Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        writeln!(
            self.child.stdin.as_mut().unwrap(),
            "{}",
            json!({
                "jsonrpc":"2.0", "id":id, "method":method, "params":params
            })
        )
        .unwrap();
        let wire = self.replies.recv_timeout(TIMEOUT).expect("MCP reply");
        assert!(!wire.contains("never-disclose-me"));
        let response: Value = serde_json::from_str(&wire).unwrap();
        assert_eq!(response["id"], id);
        response
    }

    fn call(&mut self, name: &str, arguments: &Value) -> Value {
        self.send("tools/call", &json!({"name":name, "arguments":arguments}))
    }

    fn data(&mut self, name: &str, arguments: &Value) -> Value {
        let reply = self.call(name, arguments);
        let object = &reply["result"]["structuredContent"];
        assert_eq!(object["mode"], "SYNTHETIC_DEMO", "{reply}");
        assert_eq!(object["synthetic"], true);
        let text: Value =
            serde_json::from_str(reply["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(text, *object);
        object.clone()
    }
}

#[test]
fn reporting_only_reads_process_config_and_ignores_adjacent_dotenv() {
    let mut builder = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        builder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    let dir = builder.tempdir().unwrap();
    let path = dir.path().join("synthetic-registry.json");
    let mut registry: Value =
        serde_json::from_str(include_str!("../config/access.commercial.example.json")).unwrap();
    registry["actors"].as_array_mut().unwrap().push(json!({
        "id": "admin", "name": "Environment admin", "role": "admin"
    }));
    std::fs::write(&path, serde_json::to_vec(&registry).unwrap()).unwrap();

    let mut command = Command::new(env!("CARGO_BIN_EXE_mcp-ozon"));
    isolate(&mut command);
    command
        .current_dir(dir.path())
        .env("MCP_TRANSPORT", "stdio")
        .env("MCP_ACCESS_CONFIG", &path)
        .env("MCP_ACTOR_ID", "admin");

    // Prove this .env would break startup if reporting-only mode imported it.
    std::fs::write(dir.path().join(".env"), "MCP_AUTH_MODE=invalid\n").unwrap();
    let live = command.output().unwrap();
    assert!(!live.status.success());
    assert!(String::from_utf8_lossy(&live.stderr).contains("MCP_AUTH_MODE"));

    command.env("MCP_DATA_MODE", "reporting_only");
    for actor in registry["actors"].as_array().unwrap() {
        let id = actor["id"].as_str().unwrap();
        let (mut session, _) = Session::initialize(command.env("MCP_ACTOR_ID", id));
        let reply = session.call("marketplace_accounts", &json!({}));
        let identity = &reply["result"]["structuredContent"]["actor"];
        assert_eq!(identity["id"], id, "{reply}");
        assert_eq!(identity["name"], actor["name"]);
        assert_eq!(identity["role"], actor["role"]);
    }
}

#[test]
fn stdio_exposes_only_synthetic_tools_and_reconcilable_amounts() {
    let mut north = Session::open("north");
    let list = north.send("tools/list", &json!({}));
    let tools = list["result"]["tools"].as_array().unwrap();
    assert_eq!(tools.len(), 3);
    for tool in tools {
        assert_eq!(tool["annotations"]["readOnlyHint"], true);
        assert_eq!(tool["annotations"]["openWorldHint"], false);
        assert_eq!(tool["inputSchema"]["additionalProperties"], false);
    }
    let accounts = north.data("demo_stores", &json!({}));
    assert_eq!(accounts["tenant"], "north");
    assert_eq!(accounts["data"].as_array().unwrap().len(), 2);
    assert!(!accounts.to_string().contains("south"));
    let args = json!({"account_id":"north-ozon"});
    let orders = north.data("demo_orders", &args);
    assert_eq!(orders["data"]["items"].as_array().unwrap().len(), 14);
    let report = north.data("demo_report", &args);
    let totals = &report["data"]["totals"];
    assert_eq!(totals["orders"], 14);
    assert_eq!(totals["sold"], 9);
    assert_eq!(totals["returned"], 3);
    assert_eq!(totals["cancelled"], 2);
    assert_eq!(totals["closing_stock"], 11);
    assert_eq!(totals["revenue_kopecks"], 950_000);
    assert_eq!(totals["refunded_kopecks"], 250_000);
    assert_eq!(totals["cost_of_sales_kopecks"], 480_000);
    assert_eq!(totals["commission_kopecks"], 142_500);
    assert_eq!(totals["logistics_kopecks"], 81_000);
    assert_eq!(totals["ad_spend_kopecks"], 75_000);
    assert_eq!(totals["profit_kopecks"], 171_500);
    assert_eq!(totals["margin_bps"], 1_805);
    assert_eq!(totals["ad_cost_ratio_bps"], 789);
}

#[test]
fn sessions_cannot_change_organization_or_select_foreign_stores() {
    let mut north = Session::open("north");
    let mut south = Session::open("south");
    for method in ["demo_orders", "demo_report"] {
        let denied = north.call(method, &json!({"account_id":"south-wb"}));
        assert_eq!(denied["result"]["isError"], true, "{denied}");
        assert!(!denied.to_string().contains("south"));
        let unknown = north.call(method, &json!({"account_id":"unknown"}));
        assert_eq!(unknown["result"], denied["result"]);
        let reversed = south.call(method, &json!({"account_id":"north-ozon"}));
        assert_eq!(reversed["result"], denied["result"]);
        let accepted = south.data(method, &json!({"account_id":"south-wb"}));
        assert_eq!(accepted["tenant"], "south");
        assert_eq!(accepted["data"]["account_id"], "south-wb");
        assert!(!accepted.to_string().contains("north"));
    }
    for (name, args) in [
        ("demo_stores", json!({"tenant":"north"})),
        (
            "demo_report",
            json!({"tenant":"north","account_id":"south-wb"}),
        ),
        ("demo_orders", json!({})),
        ("wb_stores_status", json!({})),
    ] {
        let reply = south.call(name, &args);
        assert!(
            reply["error"].is_object() || reply["result"]["isError"] == true,
            "{reply}"
        );
    }
}

#[test]
fn help_and_version_are_available_outside_a_session() {
    for (flag, expected) in [
        ("--help", "SYNTHETIC_DEMO"),
        ("--version", env!("CARGO_PKG_VERSION")),
    ] {
        let output = command().arg(flag).output().unwrap();
        assert!(output.status.success());
        assert!(String::from_utf8(output.stdout).unwrap().contains(expected));
    }
}

#[test]
fn tenant_is_mandatory_and_does_not_accept_live_flags() {
    for args in [
        vec![],
        vec!["--tenant", "invalid"],
        vec!["--tenant", "north", "--live"],
    ] {
        let result = command().args(args).output().unwrap();
        assert!(!result.status.success());
        assert!(result.stdout.is_empty());
    }
}
