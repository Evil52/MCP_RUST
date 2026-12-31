//! Personal-only credential loading for legacy on-prem installations.
use super::{
    BTreeMap, Context, MarketplaceAccount, Result, WbCredentials, validate_credential,
    validate_wb_token_type,
};

pub(super) fn load_wildberries_credentials(
    account: &MarketplaceAccount,
    lookup: &mut dyn FnMut(&str) -> Option<String>,
    wildberries_accounts: &mut BTreeMap<String, WbCredentials>,
) -> Result<()> {
    let Some(wildberries) = &account.wildberries else {
        return Ok(());
    };
    let token = lookup(&wildberries.api_token_env).unwrap_or_default();
    if token.is_empty() {
        return Ok(());
    }
    validate_credential(&token, &wildberries.api_token_env)?;
    validate_wb_token_type(&token, &wildberries.api_token_env)?;
    mcp_wb_client::wb::WbAccess::validate_personal(&token, wildberries.seller_sid.as_deref())
        .context("WB Personal требует действующий read-only токен и совпадающий seller_sid")?;
    wildberries_accounts.insert(account.id.clone(), WbCredentials { token });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Marketplace, WildberriesAccount};
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};

    #[test]
    fn personal_token_must_match_configured_seller_and_have_read_only_bit() {
        let account = MarketplaceAccount {
            id: "store".into(),
            organization: "org".into(),
            marketplace: Marketplace::Wildberries,
            seller_client_id: "42".into(),
            manager_id: "manager".into(),
            ozon: None,
            wildberries: Some(WildberriesAccount {
                api_token_env: "WB_TOKEN".into(),
                seller_sid: Some("11111111-1111-4111-8111-111111111111".into()),
            }),
        };
        let mut accounts = BTreeMap::new();
        for (sid, mask, accepted) in [
            ("22222222-2222-4222-8222-222222222222", (1 << 30) | 4, false),
            ("11111111-1111-4111-8111-111111111111", 4, false),
            ("11111111-1111-4111-8111-111111111111", (1 << 30) | 4, true),
        ] {
            let claims = serde_json::json!({"acc":3,"for":"self","t":false,"sid":sid,"s":mask,"exp":4_102_444_800_i64});
            let token = format!(
                "{}.{}.{}",
                URL_SAFE_NO_PAD.encode(br#"{"alg":"ES256","typ":"JWT"}"#),
                URL_SAFE_NO_PAD.encode(claims.to_string()),
                URL_SAFE_NO_PAD.encode([0_u8; 64])
            );
            let result =
                load_wildberries_credentials(&account, &mut |_| Some(token.clone()), &mut accounts);
            assert_eq!(result.is_ok(), accepted);
            assert_eq!(accounts.contains_key("store"), accepted);
            if let Err(error) = result {
                assert!(!format!("{error:?}").contains(&token));
            }
        }
    }
}
