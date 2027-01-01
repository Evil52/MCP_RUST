//! Offline MCP for product demonstrations. There is deliberately no path from
//! this executable to live clients, application configuration or Control.
#![forbid(unsafe_code)]

// Include only the CLI boundary. The demo must not link the live service.
#[path = "../runtime/cli.rs"]
mod cli;
#[path = "mcp-marketplace-demo/ledger.rs"]
mod ledger;

use anyhow::{Result, bail};
use ledger::{Ledger, Report, Store};
use rmcp::{
    ServerHandler, ServiceExt,
    handler::server::{
        router::tool::ToolRouter,
        wrapper::{Json, Parameters},
    },
    model::{Implementation, ServerCapabilities, ServerConfig},
    tool, tool_handler, tool_router,
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

const NAME: &str = "mcp-marketplace-demo";
const USAGE: &str = "mcp-marketplace-demo --tenant north|south";
const MODE: &str = "SYNTHETIC_DEMO";

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Empty {}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct Selection {
    /// Идентификатор из `demo_stores`.
    account_id: String,
}

#[derive(Serialize, JsonSchema)]
struct Snapshot<T> {
    mode: &'static str,
    synthetic: bool,
    tenant: &'static str,
    currency: &'static str,
    period: &'static str,
    data: T,
}

#[derive(Clone)]
struct Demo {
    ledger: Ledger,
    tool_router: ToolRouter<Self>,
}

impl Demo {
    const fn snapshot<T>(&self, data: T) -> Json<Snapshot<T>> {
        Json(Snapshot {
            mode: MODE,
            synthetic: true,
            tenant: self.ledger.tenant,
            currency: "RUB",
            period: "2026-01-01/2026-01-07",
            data,
        })
    }

    fn store(&self, input: &Selection) -> Result<&Store, String> {
        self.ledger
            .stores
            .iter()
            .find(|store| store.account_id == input.account_id)
            .ok_or_else(|| "SYNTHETIC_DEMO: кабинет недоступен".to_owned())
    }
}

#[tool_router]
impl Demo {
    /// Синтетические магазины текущей демоорганизации. Никаких запросов к маркетплейсам.
    #[tool(annotations(read_only_hint = true, open_world_hint = false))]
    const fn demo_stores(
        &self,
        Parameters(_): Parameters<Empty>,
    ) -> Json<Snapshot<&'static [Store]>> {
        self.snapshot(self.ledger.stores)
    }

    /// Синтетические продажи, остатки и прибыль по SKU и магазину. Суммы в копейках, 100 bps = 1%.
    #[tool(annotations(read_only_hint = true, open_world_hint = false))]
    fn demo_report(
        &self,
        Parameters(input): Parameters<Selection>,
    ) -> Result<Json<Snapshot<Report>>, String> {
        Ok(self.snapshot(self.store(&input)?.report()))
    }

    /// Синтетические заказы, включая возвраты и отмены. Один заказ содержит одну единицу товара.
    #[tool(annotations(read_only_hint = true, open_world_hint = false))]
    fn demo_orders(
        &self,
        Parameters(input): Parameters<Selection>,
    ) -> Result<Json<Snapshot<ledger::Orders>>, String> {
        Ok(self.snapshot(self.store(&input)?.orders()))
    }
}

#[allow(clippy::unused_async_trait_impl)]
#[tool_handler(router = self.tool_router)]
impl ServerHandler for Demo {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(
                Implementation::new(NAME, env!("CARGO_PKG_VERSION"))
                    .with_title("OneNexus · SYNTHETIC_DEMO"),
            )
            .with_instructions(
                "SYNTHETIC_DEMO. Все данные вымышлены. Помечай любой ответ как демонстрацию. \
                 Начни с demo_stores. Суммы в копейках, 100 базисных пунктов = 1%.",
            )
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let Some(args) = cli::runtime_arguments(NAME)? else {
        return Ok(());
    };
    let ledger = match args.as_slice() {
        [flag] if flag == "--help" => {
            println!("{MODE}\n{USAGE}");
            return Ok(());
        }
        [flag, tenant] if flag == "--tenant" => {
            Ledger::select(tenant).ok_or_else(|| anyhow::anyhow!(USAGE))?
        }
        _ => bail!(USAGE),
    };
    let server = Demo {
        ledger,
        tool_router: Demo::tool_router(),
    };
    server
        .serve(rmcp::transport::stdio())
        .await?
        .waiting()
        .await?;
    Ok(())
}
