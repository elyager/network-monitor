use crate::config::FastProbeConfig;
use crate::db::FastProbeRecord;
use crate::probes::netinfo::detect_network_context;
use crate::probes::stats::{jitter, min_val, percentile, round2};
use chrono::Utc;
use reqwest::Client;
use std::time::{Duration, Instant};
use tokio::process::Command;

#[derive(Debug, Clone, Default)]
pub struct PingStats {
    pub min_ms: Option<f64>,
    pub p50_ms: Option<f64>,
    pub p95_ms: Option<f64>,
    pub p99_ms: Option<f64>,
    pub jitter_ms: Option<f64>,
    pub loss_pct: f64,
}

/// Runs unprivileged macOS `/sbin/ping` and computes exact percentile + jitter + loss stats.
pub async fn run_ping(host: &str, count: u32, interval_ms: u64) -> PingStats {
    let interval_secs = format!("{:.3}", (interval_ms as f64 / 1000.0).max(0.05));
    let timeout_ms = 2000u64;

    let cmd_res = tokio::time::timeout(
        Duration::from_secs(((count as u64 * interval_ms) / 1000) + 6),
        Command::new("/sbin/ping")
            .args([
                "-n",
                "-c",
                &count.to_string(),
                "-i",
                &interval_secs,
                "-W",
                &timeout_ms.to_string(),
                host,
            ])
            .output(),
    )
    .await;

    let Ok(Ok(out)) = cmd_res else {
        return PingStats {
            loss_pct: 100.0,
            ..Default::default()
        };
    };

    let stdout = String::from_utf8_lossy(&out.stdout);
    let mut rtts = Vec::with_capacity(count as usize);
    let mut parsed_loss: Option<f64> = None;

    for line in stdout.lines() {
        if let Some(idx) = line.find("time=") {
            let rest = &line[idx + 5..];
            if let Some(num_str) = rest.split_whitespace().next()
                && let Ok(ms) = num_str.parse::<f64>()
            {
                rtts.push(ms);
            }
        } else if line.contains("packet loss") {
            for token in line.split_whitespace() {
                if let Some(pct_str) = token.strip_suffix('%')
                    && let Ok(pct) = pct_str.parse::<f64>()
                {
                    parsed_loss = Some(pct);
                    break;
                }
            }
        }
    }

    let loss_pct = parsed_loss.unwrap_or_else(|| {
        if count == 0 {
            100.0
        } else {
            let received = rtts.len().min(count as usize);
            ((count as usize - received) as f64 / count as f64) * 100.0
        }
    });

    PingStats {
        min_ms: min_val(&rtts).map(round2),
        p50_ms: percentile(&rtts, 50.0).map(round2),
        p95_ms: percentile(&rtts, 95.0).map(round2),
        p99_ms: percentile(&rtts, 99.0).map(round2),
        jitter_ms: jitter(&rtts).map(round2),
        loss_pct: round2(loss_pct),
    }
}

pub async fn measure_dns_ms(host: &str) -> Option<f64> {
    let start = Instant::now();
    let res = tokio::time::timeout(
        Duration::from_secs(5),
        tokio::net::lookup_host((host, 443)),
    )
    .await;
    match res {
        Ok(Ok(mut addrs)) => {
            if addrs.next().is_some() {
                Some(round2(start.elapsed().as_secs_f64() * 1000.0))
            } else {
                None
            }
        }
        _ => None,
    }
}

#[derive(Debug, Clone, Default)]
pub struct HttpProbeResult {
    pub ttfb_ms: Option<f64>,
    pub adj_ms: Option<f64>,
    pub colo: Option<String>,
    pub public_ip: Option<String>,
    pub ip_version: Option<String>,
    pub asn: Option<String>,
    pub error: Option<String>,
}

/// Parses `Server-Timing: cfSpeedEdge;dur=2, cfSpeedWorker;dur=18` and returns total server ms.
pub fn parse_cf_server_processing_ms(headers: &reqwest::header::HeaderMap) -> f64 {
    let mut total = 0.0;
    for val in headers.get_all("server-timing") {
        if let Ok(s) = val.to_str() {
            for part in s.split(',') {
                let p = part.trim();
                if p.starts_with("cfSpeedEdge") || p.starts_with("cfSpeedWorker") {
                    for kv in p.split(';').skip(1) {
                        if let Some(dur_str) = kv.trim().strip_prefix("dur=")
                            && let Ok(d) = dur_str.parse::<f64>()
                        {
                            total += d;
                        }
                    }
                }
            }
        }
    }
    total
}

pub fn ip_version_from_str(ip: &str) -> String {
    if ip.contains(':') {
        "v6".to_string()
    } else {
        "v4".to_string()
    }
}

pub async fn measure_http_probe(client: &Client, url: &str) -> HttpProbeResult {
    let start = Instant::now();
    let resp = client
        .get(url)
        .header("Accept-Encoding", "identity")
        .header("Cache-Control", "no-store")
        .timeout(Duration::from_secs(8))
        .send()
        .await;

    match resp {
        Ok(r) => {
            let ttfb = start.elapsed().as_secs_f64() * 1000.0;
            let server_ms = parse_cf_server_processing_ms(r.headers());
            let adj = (ttfb - server_ms).max(0.0);
            let colo = r
                .headers()
                .get("cf-meta-colo")
                .or_else(|| r.headers().get("colo"))
                .and_then(|v| v.to_str().ok())
                .map(|s| s.to_string());
            let public_ip = r
                .headers()
                .get("cf-meta-ip")
                .and_then(|v| v.to_str().ok())
                .map(|s| s.to_string());
            let ip_version = public_ip.as_deref().map(ip_version_from_str);
            let asn = r
                .headers()
                .get("cf-meta-asn")
                .or_else(|| r.headers().get("asn"))
                .and_then(|v| v.to_str().ok())
                .map(|s| s.to_string());
            // Consume empty body so connection can be reused cleanly
            let _ = r.bytes().await;
            HttpProbeResult {
                ttfb_ms: Some(round2(ttfb)),
                adj_ms: Some(round2(adj)),
                colo,
                public_ip,
                ip_version,
                asn,
                error: None,
            }
        }
        Err(e) => HttpProbeResult {
            error: Some(e.to_string()),
            ..Default::default()
        },
    }
}

pub async fn run_fast_probe(cfg: &FastProbeConfig, http_client: &Client) -> FastProbeRecord {
    let ts = Utc::now().timestamp();
    let net_ctx = detect_network_context().await;

    let target1 = cfg
        .targets
        .first()
        .cloned()
        .unwrap_or_else(|| "1.1.1.1".to_string());
    let target2 = cfg.targets.get(1).cloned();

    let gw_fut = async {
        match net_ctx.gateway_ip.as_deref() {
            Some(gw) => Some(run_ping(gw, cfg.ping_count, cfg.ping_interval_ms).await),
            None => None,
        }
    };
    let t1_fut = run_ping(&target1, cfg.ping_count, cfg.ping_interval_ms);
    let t2_fut = async {
        match target2.as_deref() {
            Some(t2) => Some(run_ping(t2, cfg.ping_count, cfg.ping_interval_ms).await),
            None => None,
        }
    };
    let dns_fut = measure_dns_ms(&cfg.dns_host);
    let http_fut = measure_http_probe(http_client, &cfg.http_probe_url);

    let (gw_stats, t1_stats, t2_stats, dns_ms, http_res) =
        tokio::join!(gw_fut, t1_fut, t2_fut, dns_fut, http_fut);

    let t2_all_lost = t2_stats
        .as_ref()
        .map(|s| s.loss_pct >= 100.0)
        .unwrap_or(true);
    let http_failed = http_res.ttfb_ms.is_none();

    let status = if t1_stats.loss_pct >= 100.0 && t2_all_lost && http_failed {
        "offline".to_string()
    } else if t1_stats.loss_pct > 5.0
        || t2_stats.as_ref().is_some_and(|s| s.loss_pct > 5.0)
        || http_failed
        || t1_stats.p95_ms.is_some_and(|p| p > 250.0)
    {
        "degraded".to_string()
    } else {
        "online".to_string()
    };

    FastProbeRecord {
        id: 0,
        ts,
        status,
        interface_name: net_ctx.interface_name,
        interface_kind: net_ctx.interface_kind,
        gateway_ip: net_ctx.gateway_ip,
        gw_p50_ms: gw_stats.as_ref().and_then(|s| s.p50_ms),
        gw_p95_ms: gw_stats.as_ref().and_then(|s| s.p95_ms),
        gw_jitter_ms: gw_stats.as_ref().and_then(|s| s.jitter_ms),
        gw_loss_pct: gw_stats.as_ref().map(|s| s.loss_pct),
        target1_host: target1,
        t1_min_ms: t1_stats.min_ms,
        t1_p50_ms: t1_stats.p50_ms,
        t1_p95_ms: t1_stats.p95_ms,
        t1_p99_ms: t1_stats.p99_ms,
        t1_jitter_ms: t1_stats.jitter_ms,
        t1_loss_pct: Some(t1_stats.loss_pct),
        target2_host: target2,
        t2_p50_ms: t2_stats.as_ref().and_then(|s| s.p50_ms),
        t2_p95_ms: t2_stats.as_ref().and_then(|s| s.p95_ms),
        t2_loss_pct: t2_stats.as_ref().map(|s| s.loss_pct),
        dns_ms,
        http_ttfb_ms: http_res.ttfb_ms,
        http_adj_ms: http_res.adj_ms,
        cf_colo: http_res.colo,
        public_ip: http_res.public_ip,
        ip_version: http_res.ip_version,
        asn: http_res.asn,
        provider: None,
        error: http_res.error,
    }
}
