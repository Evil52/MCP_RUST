use std::{collections::BTreeMap, sync::Arc};

use anyhow::Result;

use crate::{
    auth::JwtAuthenticator,
    control::{
        ControlAppConfig, ControlAuthConfig, ControlMcp, OzonControlServices, OzonPlanRepository,
        WbBidWriteClient, WbControlServices, WbPlanRepository,
    },
    wb::{WbClient, WbCredentials},
};

impl ControlMcp {
    /// Build the same authenticated tool set and durable policy stores used by the Control binary.
    pub async fn from_config(config: ControlAppConfig) -> Result<Self> {
        if let Some(planner) = &config.ozon_runtime {
            anyhow::ensure!(
                planner.marketplace.is_none()
                    && !planner.writer_enabled
                    && config.wb_runtime.is_none()
                    && config.wb_campaign_runtime.is_none(),
                "credentialless Ozon planner cannot share a marketplace runtime"
            );
        }
        let registry = config.registry;
        // Bind JWT authorization before connecting to either policy store or
        // constructing marketplace clients. A subjectless registry must fail
        // startup without registering policy state or causing any other external
        // side effect.
        let mut server = match config.auth {
            ControlAuthConfig::Dev { actor_id } => {
                Self::new_disabled(actor_id, registry, config.policy)
            }
            ControlAuthConfig::Jwt(jwt_config) => {
                let authenticator = JwtAuthenticator::new(jwt_config, registry.clone())?;
                Self::new_authenticated_disabled(registry, config.policy, authenticator)
            }
        };
        let policy = &server.policy;
        crate::marketplace_quota::SharedQuota::from_env()
            .preflight()
            .await?;
        let ozon_services = match config.ozon_runtime {
            Some(runtime) => {
                let plans = OzonPlanRepository::connect(&runtime.database)
                    .await
                    .map_err(|_| anyhow::anyhow!("Ozon Control plan store недоступен"))?;
                plans.verify_runtime_contract().await.map_err(|_| {
                    anyhow::anyhow!("Ozon ozon_control_planner runtime contract неверен")
                })?;
                plans
                    .register_policy(policy.version, policy.revision, policy.digest())
                    .await
                    .map_err(|_| anyhow::anyhow!("Ozon policy rollback/reuse отклонён"))?;
                Some(OzonControlServices {
                    account_id: runtime.account_id,
                    plans: Arc::new(plans),
                })
            }
            None => None,
        };
        let wb_services = match config.wb_runtime {
            Some(runtime) => {
                let accounts = BTreeMap::from([(
                    runtime.account_id.clone(),
                    WbCredentials {
                        token: runtime.reader_token,
                    },
                )]);
                let reader = WbClient::new_with_https_proxy(
                    runtime.request_timeout,
                    accounts,
                    &runtime.proxy_url,
                )?;
                let writer = runtime
                    .writer_token
                    .as_deref()
                    .map(|token| {
                        WbBidWriteClient::new(runtime.request_timeout, token, &runtime.proxy_url)
                            .map(Arc::new)
                    })
                    .transpose()?;
                let plans = WbPlanRepository::connect(&runtime.database)
                    .await
                    .map_err(|_| anyhow::anyhow!("Control plan store недоступен"))?;
                plans.verify_runtime_contract().await.map_err(|_| {
                    anyhow::anyhow!("роль control_writer не соответствует runtime contract")
                })?;
                plans
                    .register_policy(
                        policy.version,
                        policy.revision,
                        policy.digest(),
                        chrono::Utc::now(),
                    )
                    .await
                    .map_err(|_| {
                        anyhow::anyhow!(
                            "Control policy revision rollback/reuse отклонён plan store"
                        )
                    })?;
                Some(WbControlServices {
                    account_id: runtime.account_id,
                    seller_sid: runtime.seller_sid,
                    reader: Arc::new(reader),
                    writer,
                    plans: Arc::new(plans),
                })
            }
            None => None,
        };
        if wb_services.is_none()
            && ozon_services.is_none()
            && let Some(policy_database) = &config.policy_database
        {
            let plans = WbPlanRepository::connect(&policy_database.database)
                .await
                .map_err(|_| anyhow::anyhow!("Control policy store недоступен"))?;
            plans.verify_runtime_contract().await.map_err(|_| {
                anyhow::anyhow!("роль control_writer не соответствует policy store contract")
            })?;
            plans
                .register_policy(
                    policy.version,
                    policy.revision,
                    policy.digest(),
                    chrono::Utc::now(),
                )
                .await
                .map_err(|_| {
                    anyhow::anyhow!("Control disabled policy tombstone rollback/reuse отклонён")
                })?;
        }
        if let Some(services) = wb_services {
            server = server.with_wb_control_services(services);
        }
        if let Some(runtime) = config.wb_campaign_runtime {
            server = server.with_wb_campaign_runtime(runtime);
        }
        if let Some(services) = ozon_services {
            server = server.with_ozon_control_services(services);
        }

        Ok(server)
    }
}
