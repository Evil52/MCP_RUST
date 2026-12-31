//! Maintenance commands are local to the operator, never exposed as MCP tools.
use super::{
    Meter, Profile, allowed_accounts, read_profile,
    vault::{Vault, secret_bytes},
};
use crate::config::{AccessRegistry, StoreId};
use anyhow::{Context as _, Result, ensure};
use reqwest::Url;
use std::{
    fs::OpenOptions,
    io::{BufRead as _, IsTerminal as _, Read as _, Write as _},
    os::unix::fs::OpenOptionsExt as _,
    path::Path,
};
use zeroize::Zeroizing;

const COMMANDS: &str = "tenant check | init | usage | disable | rewrap | put ozon-client-secret|wb-service-secret FILE | put wb-token ACCOUNT FILE | revoke-wb ACCOUNT | authorize STORE | revoke STORE";

fn callback(redirect: &str, line: &str) -> Result<(Zeroizing<String>, Zeroizing<String>)> {
    ensure!(line.len() <= 16_384, "invalid callback");
    let mut url = Url::parse(line.trim()).context("invalid callback")?;
    let (mut state, mut code) = (None, None);
    for (key, value) in url.query_pairs() {
        match key.as_ref() {
            "state" if state.is_none() && !value.is_empty() => {
                state = Some(Zeroizing::new(value.into_owned()));
            }
            "code" if code.is_none() && !value.is_empty() => {
                code = Some(Zeroizing::new(value.into_owned()));
            }
            "error" | "code" | "state" => anyhow::bail!("ambiguous or denied authorization"),
            _ => (),
        }
    }
    url.set_query(None);
    ensure!(url == Url::parse(redirect)?, "wrong callback URL");
    Ok((state.context("no state")?, code.context("no code")?))
}

fn put(
    vault: &Vault,
    slot: &str,
    path: &str,
    validate: impl FnOnce(&str) -> Result<()>,
) -> Result<()> {
    let path = Path::new(path);
    ensure!(
        !path
            .canonicalize()?
            .starts_with(vault.dir().canonicalize()?),
        "mount secrets outside state"
    );
    let bytes = secret_bytes(path, 16_386)?;
    let value = std::str::from_utf8(&bytes)?.trim_end_matches(['\r', '\n']);
    ensure!(
        (1..=16_384).contains(&value.len()) && value.bytes().all(|b| b.is_ascii_graphic()),
        "invalid secret format"
    );
    validate(value)?;
    vault.put(slot, value.as_bytes())
}
fn wb_slot(registry: &AccessRegistry, account: &str) -> Result<String> {
    ensure!(
        registry
            .accounts
            .iter()
            .any(|a| a.id == account && a.wildberries.is_some()),
        "unknown WB account"
    );
    Ok(format!("wb-token/{account}"))
}

async fn oauth(
    profile: &Profile,
    registry: &AccessRegistry,
    vault: &std::sync::Arc<Vault>,
    store: &str,
    revoke: bool,
) -> Result<()> {
    let grants = profile.grants(registry, vault)?;
    let grant = grants
        .get(&StoreId(store.to_owned()))
        .context("unknown Ozon store")?;
    if revoke {
        grant.revoke().await?;
        eprintln!("Local grant removed. Also revoke access in Ozon Seller.");
        return Ok(());
    }
    profile.require_live()?;
    ensure!(
        !std::io::stdin().is_terminal(),
        "provide a protected pipe for the callback, not a terminal"
    );
    let redirect = &profile
        .ozon
        .as_ref()
        .context("missing OAuth profile")?
        .redirect_uri;
    writeln!(std::io::stdout().lock(), "{}", grant.begin()?)?;
    std::io::stdout().flush()?;
    let mut line = Zeroizing::new(String::new());
    std::io::stdin().lock().take(16_385).read_line(&mut line)?;
    let (state, code) = callback(redirect, &line)?;
    profile.require_live()?;
    grant.exchange(&state, &code).await?;
    Ok(())
}

/// Keep credentials and OAuth codes out of argv, command output and logs.
pub async fn operate(args: &[String]) -> Result<()> {
    let profile = read_profile()?;
    profile.validate()?;
    if matches!(args,[cmd] if cmd=="disable") {
        OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .mode(0o600)
            .open(profile.state_dir.join("DISABLED"))?
            .sync_all()?;
        return Ok(());
    }
    let (_, registry) = profile.runtime()?;
    if matches!(args,[cmd] if cmd=="check") {
        println!("Valid tenant configuration. No credentials or upstream connections checked.");
        return Ok(());
    }
    if matches!(args, [cmd] if cmd == "usage") {
        // Ledger publication is an atomic rename. Readers observe one complete
        // committed record while only the leased worker can reserve funds.
        let snapshot = Vault::snapshot(&profile.tenant, &profile.state_dir, &profile.key_file)?;
        let meter = Meter::open(
            profile.billing,
            allowed_accounts(&registry),
            std::sync::Arc::new(snapshot),
        )?;
        println!("{}", meter.usage()?);
        return Ok(());
    }
    let vault = profile.vault()?;
    match args {
        [cmd] if cmd == "init" => Meter::initialize(&vault),
        [cmd] if cmd == "rewrap" => vault.rewrap(),
        [cmd, slot, path]
            if cmd == "put" && slot == "ozon-client-secret" && profile.ozon.is_some() =>
        {
            put(&vault, slot, path, |value| {
                ensure!(value.len() <= 4096, "invalid OAuth secret");
                Ok(())
            })
        }
        [cmd, slot, path] if cmd == "put" && slot == "wb-service-secret" => {
            let id = profile
                .wb_service_id
                .as_deref()
                .context("missing WB service ID")?;
            put(&vault, slot, path, |value| {
                Ok(super::WbAccess::validate_service_secret(id, value)?)
            })
        }
        [cmd, slot, id, path] if cmd == "put" && slot == "wb-token" => {
            let sid = registry
                .accounts
                .iter()
                .find(|a| a.id == *id)
                .and_then(|a| a.wildberries.as_ref())
                .and_then(|w| w.seller_sid.as_deref())
                .context("unknown WB seller")?;
            let service = profile.wb_service_id.as_deref();
            let key = service
                .map(|_| super::wb_service_secret(&vault))
                .transpose()?;
            put(&vault, &wb_slot(&registry, id)?, path, |value| {
                super::WbAccess::cloud(
                    value.to_owned(),
                    sid,
                    service,
                    key.as_ref().map(|k| k.as_str()),
                )?;
                Ok(())
            })
        }
        [cmd, id] if cmd == "revoke-wb" => vault.remove(&wb_slot(&registry, id)?),
        [cmd, id] if cmd == "authorize" || cmd == "revoke" => {
            oauth(&profile, &registry, &vault, id, cmd == "revoke").await
        }
        _ => anyhow::bail!(COMMANDS),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_origin_path_and_unambiguous_oauth_reply_required() {
        const URI: &str = "https://north.example.org/callback";
        let (state, code) = callback(URI, &format!("{URI}?state=s1&code=c%2B1\n")).unwrap();
        assert_eq!(&*state, "s1");
        assert_eq!(&*code, "c+1");
        for bad in [
            "?code=c1",
            "?state=s1",
            "?state=s1&code=",
            "?state=s1&code=c1&error=denied",
            "?state=s1&code=c1&code=c2",
            "?state=s1&code=c1&state=s2",
            "/other?state=s1&code=c1",
            "?state=s1&code=c1#fragment",
        ] {
            assert!(callback(URI, &format!("{URI}{bad}")).is_err());
        }
        assert!(callback(URI, "https://south.example.org/callback?state=s1&code=c1").is_err());
    }
}
