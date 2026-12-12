use crate::config::ProvidersConfig;
use crate::db::Database;
use std::time::Duration;
use tokio::process::Command;

/// Resolves a human-friendly ISP/provider name from an optional ASN string.
/// Priority:
/// 1. `providers.override_label` in config.toml
/// 2. `providers.asn_aliases[asn]` in config.toml
/// 3. Built-in friendly normalization / SQLite `asn_cache`
/// 4. Live Team Cymru global ASN DNS TXT lookup (`AS<asn>.asn.cymru.com`), cached in SQLite
/// 5. Fallback `"AS<asn>"`
pub async fn resolve_provider(
    cfg: &ProvidersConfig,
    db: Option<&Database>,
    asn: Option<&str>,
) -> Option<String> {
    if let Some(ref ov) = cfg.override_label
        && !ov.trim().is_empty()
    {
        return Some(ov.trim().to_string());
    }

    let raw_asn = asn?.trim().trim_start_matches("AS").trim_start_matches("as");
    if raw_asn.is_empty() {
        return None;
    }

    if let Some(alias) = cfg.asn_aliases.get(raw_asn) {
        return Some(alias.clone());
    }

    if let Some(known) = builtin_friendly_asn(raw_asn) {
        return Some(known.to_string());
    }

    if let Some(database) = db
        && let Ok(Some(cached)) = database.get_cached_asn(raw_asn)
    {
        return Some(cached);
    }

    if let Some(org) = lookup_asn_cymru(raw_asn).await {
        let clean = normalize_org_name(&org);
        if let Some(database) = db {
            let _ = database.set_cached_asn(raw_asn, &clean);
        }
        return Some(clean);
    }

    Some(format!("AS{raw_asn}"))
}

pub fn builtin_friendly_asn(asn: &str) -> Option<&'static str> {
    match asn {
        "14593" => Some("Starlink"),
        _ => None,
    }
}

async fn lookup_asn_cymru(asn: &str) -> Option<String> {
    if !asn.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let query = format!("AS{asn}.asn.cymru.com");
    let out = tokio::time::timeout(
        Duration::from_secs(4),
        Command::new("/usr/bin/dig")
            .args(["+short", "TXT", &query])
            .output(),
    )
    .await
    .ok()?
    .ok()?;

    if !out.status.success() {
        return None;
    }
    // Format: "14593 | US | arin | 2018-09-05 | SPACEX-STARLINK - Space Exploration Technologies Corporation, US"
    let stdout = String::from_utf8_lossy(&out.stdout);
    let line = stdout.lines().next()?.trim().trim_matches('"');
    let parts: Vec<&str> = line.split('|').map(|s| s.trim()).collect();
    let desc = parts.get(4)?;
    if desc.is_empty() {
        None
    } else {
        Some(desc.to_string())
    }
}

/// Cleans raw Cymru descriptions like "SPACEX-STARLINK - Space Exploration..., US" into readable labels.
pub fn normalize_org_name(raw: &str) -> String {
    let upper = raw.to_uppercase();
    if upper.contains("STARLINK") {
        return "Starlink".to_string();
    }
    // Strip trailing ", XX" country suffix
    let without_cc = match raw.rsplit_once(',') {
        Some((left, cc)) if cc.trim().len() == 2 => left.trim(),
        _ => raw.trim(),
    };
    // If formatted as "HANDLE - Org Name", prefer the readable Org Name (unless handle is cleaner)
    if let Some((left, right)) = without_cc.split_once(" - ") {
        let r = right.trim();
        if !r.is_empty() && r.len() <= 36 {
            return r.to_string();
        }
        let l = left.trim();
        if !l.is_empty() {
            return l.to_string();
        }
    }
    without_cc.chars().take(36).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_normalize_org_name() {
        assert_eq!(
            normalize_org_name("SPACEX-STARLINK - Space Exploration Technologies Corporation, US"),
            "Starlink"
        );
        assert_eq!(normalize_org_name("AS8151 - UNINET, MX"), "UNINET");
        assert_eq!(
            normalize_org_name("COMCAST-7922 - Comcast Cable Communications, LLC, US"),
            "Comcast Cable Communications, LLC"
        );
    }
}
