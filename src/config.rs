use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::Path;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    pub server: ServerConfig,
    pub schedule: ScheduleConfig,
    pub fast_probe: FastProbeConfig,
    pub speed_test: SpeedTestConfig,
    pub providers: ProvidersConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct ProvidersConfig {
    /// Optional manual provider label override (e.g. "Fiber 1G" or "Starlink Home").
    /// Leave empty to auto-detect from ASN.
    pub override_label: Option<String>,
    /// Friendly display names keyed by ASN number (e.g. "14593" = "Starlink").
    pub asn_aliases: HashMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ServerConfig {
    pub bind: String,
    pub public_url: String,
    pub db_path: String,
    pub admin_username: String,
    pub session_days: i64,
    pub cookie_secure: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ScheduleConfig {
    pub fast_probe_interval_secs: u64,
    pub speed_test_interval_secs: u64,
    pub speed_test_jitter_secs: u64,
    pub recovery_speed_test: bool,
    pub recovery_cooldown_secs: u64,
    pub fast_probe_retention_days: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct FastProbeConfig {
    pub ping_count: u32,
    pub ping_interval_ms: u64,
    pub targets: Vec<String>,
    pub dns_host: String,
    pub http_probe_url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct SpeedTestConfig {
    pub download_url: String,
    pub upload_url: String,
    pub warmup_bytes: u64,
    pub chunk_ladder_bytes: Vec<u64>,
    pub target_duration_secs: f64,
    pub max_download_bytes: u64,
    pub max_upload_bytes: u64,
    pub loaded_probe_interval_ms: u64,
    pub slice_interval_ms: u64,
    pub contention_threshold_mbps: f64,
    pub timeout_secs: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            server: ServerConfig::default(),
            schedule: ScheduleConfig::default(),
            fast_probe: FastProbeConfig::default(),
            speed_test: SpeedTestConfig::default(),
            providers: ProvidersConfig::default(),
        }
    }
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            bind: "127.0.0.1:3000".to_string(),
            public_url: "https://net.example.com".to_string(),
            db_path: "netmon.db".to_string(),
            admin_username: "admin".to_string(),
            session_days: 30,
            cookie_secure: false,
        }
    }
}

impl Default for ScheduleConfig {
    fn default() -> Self {
        Self {
            fast_probe_interval_secs: 60,
            speed_test_interval_secs: 1800,
            speed_test_jitter_secs: 60,
            recovery_speed_test: true,
            recovery_cooldown_secs: 600,
            fast_probe_retention_days: 90,
        }
    }
}

impl Default for FastProbeConfig {
    fn default() -> Self {
        Self {
            ping_count: 10,
            ping_interval_ms: 100,
            targets: vec!["1.1.1.1".to_string(), "8.8.8.8".to_string()],
            dns_host: "cloudflare.com".to_string(),
            http_probe_url: "https://speed.cloudflare.com/__down?bytes=0".to_string(),
        }
    }
}

impl Default for SpeedTestConfig {
    fn default() -> Self {
        Self {
            download_url: "https://speed.cloudflare.com/__down".to_string(),
            upload_url: "https://speed.cloudflare.com/__up".to_string(),
            warmup_bytes: 524_288,
            chunk_ladder_bytes: vec![1_048_576, 4_194_304, 12_582_912, 26_214_400, 52_428_800],
            target_duration_secs: 5.0,
            max_download_bytes: 52_428_800,
            max_upload_bytes: 26_214_400,
            loaded_probe_interval_ms: 250,
            slice_interval_ms: 250,
            contention_threshold_mbps: 5.0,
            timeout_secs: 45,
        }
    }
}

impl Config {
    pub fn load(path: Option<&Path>) -> Result<Self> {
        let mut cfg = if let Some(p) = path {
            let content = std::fs::read_to_string(p)
                .with_context(|| format!("failed to read config file {}", p.display()))?;
            toml::from_str(&content)
                .with_context(|| format!("failed to parse TOML config {}", p.display()))?
        } else if Path::new("config.toml").exists() {
            let content = std::fs::read_to_string("config.toml")
                .context("failed to read local config.toml")?;
            toml::from_str(&content).context("failed to parse local config.toml")?
        } else {
            Config::default()
        };

        if let Ok(v) = std::env::var("NETMON_BIND") {
            cfg.server.bind = v;
        }
        if let Ok(v) = std::env::var("NETMON_DB_PATH") {
            cfg.server.db_path = v;
        }
        if let Ok(v) = std::env::var("NETMON_ADMIN_USERNAME") {
            cfg.server.admin_username = v;
        }
        if let Ok(v) = std::env::var("NETMON_COOKIE_SECURE") {
            cfg.server.cookie_secure = matches!(v.as_str(), "1" | "true" | "TRUE" | "yes");
        }
        if let Ok(v) = std::env::var("NETMON_PUBLIC_URL") {
            cfg.server.public_url = v;
        }
        if let Ok(v) = std::env::var("NETMON_PROVIDER_OVERRIDE")
            && !v.trim().is_empty()
        {
            cfg.providers.override_label = Some(v.trim().to_string());
        }

        Ok(cfg)
    }
}
