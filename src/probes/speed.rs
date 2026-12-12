use crate::config::SpeedTestConfig;
use crate::db::SpeedTestRecord;
use crate::probes::fast::{ip_version_from_str, parse_cf_server_processing_ms, run_ping};
use crate::probes::netinfo::{detect_network_context, read_nic_counters};
use crate::probes::stats::{cv_pct, jitter, max_val, min_val, percentile, round2};
use anyhow::{Context, Result};
use chrono::Utc;
use futures_util::StreamExt;
use rand::rngs::SmallRng;
use rand::{RngCore, SeedableRng};
use reqwest::{Body, Client};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use uuid::Uuid;

#[derive(Debug, Clone, Default)]
pub struct CfL4Stats {
    pub rtt_ms: Option<f64>,
    pub retrans: Option<i64>,
    pub lost: Option<i64>,
    pub cwnd: Option<i64>,
}

#[derive(Debug, Clone, Default)]
struct CfMeta {
    public_ip: Option<String>,
    ip_version: Option<String>,
    asn: Option<String>,
    colo: Option<String>,
    city: Option<String>,
    country: Option<String>,
}

#[derive(Debug, Clone)]
struct TransferOutcome {
    total_bytes: u64,
    duration_secs: f64,
    overall_mbps: f64,
    sustained_mbps: Option<f64>,
    min_slice_mbps: Option<f64>,
    max_slice_mbps: Option<f64>,
    cv_pct: Option<f64>,
    cfl4: CfL4Stats,
    meta: CfMeta,
}

/// Parses Cloudflare's `server-timing: cfL4;desc="?proto=TCP&rtt=30388&...&lost=0&retrans=0&...&cwnd=53..."`.
pub fn parse_cfl4_headers(headers: &reqwest::header::HeaderMap) -> CfL4Stats {
    let mut stats = CfL4Stats::default();
    for val in headers.get_all("server-timing") {
        let Ok(s) = val.to_str() else { continue };
        if !s.contains("cfL4") {
            continue;
        }
        if let Some(desc_start) = s.find("desc=\"") {
            let rest = &s[desc_start + 6..];
            if let Some(desc_end) = rest.find('"') {
                let query = rest[..desc_end].trim_start_matches('?');
                for pair in query.split('&') {
                    if let Some((k, v)) = pair.split_once('=') {
                        match k {
                            // Cloudflare reports TCP RTT in microseconds
                            "rtt" => {
                                if let Ok(us) = v.parse::<f64>() {
                                    stats.rtt_ms = Some(round2(us / 1000.0));
                                }
                            }
                            "retrans" => stats.retrans = v.parse::<i64>().ok(),
                            "lost" => stats.lost = v.parse::<i64>().ok(),
                            "cwnd" => stats.cwnd = v.parse::<i64>().ok(),
                            _ => {}
                        }
                    }
                }
            }
        }
    }
    stats
}

fn extract_cf_meta(headers: &reqwest::header::HeaderMap) -> CfMeta {
    let get = |k: &str| {
        headers
            .get(k)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string())
    };
    let public_ip = get("cf-meta-ip");
    let ip_version = public_ip.as_deref().map(ip_version_from_str);
    CfMeta {
        public_ip,
        ip_version,
        asn: get("cf-meta-asn").or_else(|| get("asn")),
        colo: get("cf-meta-colo").or_else(|| get("colo")),
        city: get("cf-meta-city").or_else(|| get("city")),
        country: get("cf-meta-country").or_else(|| get("country")),
    }
}

/// Builds a strict single-stream HTTP/1.1 client with zero HTTP compression (TestMy.net methodology).
fn build_single_stream_client(timeout_secs: u64) -> Result<Client> {
    Client::builder()
        .use_rustls_tls()
        .http1_only()
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd()
        .pool_max_idle_per_host(1)
        .timeout(Duration::from_secs(timeout_secs))
        .user_agent("netmon/0.1 (TestMyNet-style single-stream monitor)")
        .build()
        .context("failed to build single-stream HTTP/1.1 client")
}

/// Builds a lightweight client for concurrent latency probes (separate socket from bulk transfer).
fn build_probe_client() -> Result<Client> {
    Client::builder()
        .use_rustls_tls()
        .http1_only()
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .no_zstd()
        .timeout(Duration::from_secs(5))
        .user_agent("netmon/0.1 (latency-probe)")
        .build()
        .context("failed to build latency probe client")
}

async fn measure_idle_latency(
    probe_client: &Client,
    download_url: &str,
) -> (Option<f64>, Option<f64>, Option<f64>, CfMeta) {
    let mut samples = Vec::new();
    let mut meta = CfMeta::default();

    for i in 0..8 {
        let url = format!("{download_url}?bytes=0&measId={}", Uuid::new_v4());
        let start = Instant::now();
        if let Ok(resp) = probe_client
            .get(&url)
            .header("Accept-Encoding", "identity")
            .header("Cache-Control", "no-store")
            .send()
            .await
        {
            let raw_ms = start.elapsed().as_secs_f64() * 1000.0;
            let server_ms = parse_cf_server_processing_ms(resp.headers());
            if meta.public_ip.is_none() {
                meta = extract_cf_meta(resp.headers());
            }
            let _ = resp.bytes().await;
            // Discard first sample (TCP + TLS handshake warmup)
            if i > 0 {
                samples.push((raw_ms - server_ms).max(0.0));
            }
        }
        tokio::time::sleep(Duration::from_millis(60)).await;
    }

    (
        percentile(&samples, 50.0).map(round2),
        percentile(&samples, 95.0).map(round2),
        jitter(&samples).map(round2),
        meta,
    )
}

/// Spawns concurrent loaded-latency probes against Cloudflare + optional local gateway until `stop` is set.
fn spawn_loaded_latency_monitor(
    probe_client: Client,
    download_url: String,
    gateway_ip: Option<String>,
    interval_ms: u64,
    stop: Arc<AtomicBool>,
) -> tokio::task::JoinHandle<(Vec<f64>, Vec<f64>)> {
    tokio::spawn(async move {
        let cf_samples = Arc::new(Mutex::new(Vec::new()));
        let gw_samples = Arc::new(Mutex::new(Vec::new()));

        let cf_stop = stop.clone();
        let cf_out = cf_samples.clone();
        let cf_task = tokio::spawn(async move {
            while !cf_stop.load(Ordering::Relaxed) {
                let url = format!("{download_url}?bytes=0&measId={}", Uuid::new_v4());
                let start = Instant::now();
                if let Ok(resp) = probe_client
                    .get(&url)
                    .header("Accept-Encoding", "identity")
                    .header("Cache-Control", "no-store")
                    .send()
                    .await
                {
                    let raw_ms = start.elapsed().as_secs_f64() * 1000.0;
                    let server_ms = parse_cf_server_processing_ms(resp.headers());
                    let _ = resp.bytes().await;
                    cf_out.lock().await.push((raw_ms - server_ms).max(0.0));
                }
                tokio::time::sleep(Duration::from_millis(interval_ms)).await;
            }
        });

        let gw_stop = stop.clone();
        let gw_out = gw_samples.clone();
        let gw_task = tokio::spawn(async move {
            if let Some(gw) = gateway_ip {
                while !gw_stop.load(Ordering::Relaxed) {
                    let st = run_ping(&gw, 2, 100).await;
                    if let Some(p50) = st.p50_ms {
                        gw_out.lock().await.push(p50);
                    }
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }
        });

        let _ = tokio::join!(cf_task, gw_task);
        let cf = cf_samples.lock().await.clone();
        let gw = gw_samples.lock().await.clone();
        (cf, gw)
    })
}

async fn run_single_download(
    client: &Client,
    download_url: &str,
    bytes: u64,
    slice_interval_ms: u64,
) -> Result<TransferOutcome> {
    let url = format!("{download_url}?bytes={bytes}&measId={}", Uuid::new_v4());
    let resp = client
        .get(&url)
        .header("Accept-Encoding", "identity")
        .header("Cache-Control", "no-store")
        .send()
        .await
        .context("download request failed")?
        .error_for_status()
        .context("download returned HTTP error")?;

    let cfl4 = parse_cfl4_headers(resp.headers());
    let meta = extract_cf_meta(resp.headers());

    // Measure pure body transfer time (excluding DNS/TLS setup, matching TestMy.net stream timing)
    let transfer_start = Instant::now();
    let mut last_slice_time = transfer_start;
    let mut slice_bytes: u64 = 0;
    let mut total_bytes: u64 = 0;
    let mut slices_mbps: Vec<f64> = Vec::new();
    let slice_dur = Duration::from_millis(slice_interval_ms.max(100));

    let mut stream = resp.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let data = chunk.context("error reading download stream")?;
        let n = data.len() as u64;
        total_bytes += n;
        slice_bytes += n;

        let since_slice = last_slice_time.elapsed();
        if since_slice >= slice_dur {
            let mbps = (slice_bytes as f64 * 8.0) / since_slice.as_secs_f64() / 1_000_000.0;
            // Skip very first 250ms slice if we'll have multiple slices to reduce slow-start noise
            slices_mbps.push(mbps);
            slice_bytes = 0;
            last_slice_time = Instant::now();
        }
    }

    let duration_secs = transfer_start.elapsed().as_secs_f64().max(0.001);
    let overall_mbps = (total_bytes as f64 * 8.0) / duration_secs / 1_000_000.0;

    // Steady-state slices: skip the first 2 slices (~500ms) when we have >= 4 slices
    let steady = if slices_mbps.len() >= 4 {
        &slices_mbps[2..]
    } else {
        &slices_mbps[..]
    };

    Ok(TransferOutcome {
        total_bytes,
        duration_secs,
        overall_mbps: round2(overall_mbps),
        sustained_mbps: percentile(steady, 50.0).map(round2),
        min_slice_mbps: min_val(steady).map(round2),
        max_slice_mbps: max_val(steady).map(round2),
        cv_pct: cv_pct(steady).map(round2),
        cfl4,
        meta,
    })
}

/// Streams incompressible pseudo-random bytes directly from RAM for HTTP/1.1 POST uploads.
async fn run_single_upload(
    client: &Client,
    upload_url: &str,
    bytes: u64,
    slice_interval_ms: u64,
) -> Result<TransferOutcome> {
    let url = format!("{upload_url}?measId={}", Uuid::new_v4());
    let chunk_size: usize = 64 * 1024;
    let sent_counter = Arc::new(AtomicU64::new(0));
    let sent_for_stream = sent_counter.clone();

    let slices = Arc::new(Mutex::new(Vec::<f64>::new()));
    let slices_for_task = slices.clone();
    let stop_sampler = Arc::new(AtomicBool::new(false));
    let stop_for_task = stop_sampler.clone();
    let sent_for_sampler = sent_counter.clone();

    let sampler = tokio::spawn(async move {
        let mut prev_bytes = 0u64;
        let mut prev_time = Instant::now();
        let interval = Duration::from_millis(slice_interval_ms.max(100));
        while !stop_for_task.load(Ordering::Relaxed) {
            tokio::time::sleep(interval).await;
            let now_bytes = sent_for_sampler.load(Ordering::Relaxed);
            let dt = prev_time.elapsed().as_secs_f64();
            if dt > 0.0 && now_bytes > prev_bytes {
                let mbps = ((now_bytes - prev_bytes) as f64 * 8.0) / dt / 1_000_000.0;
                slices_for_task.lock().await.push(mbps);
            }
            prev_bytes = now_bytes;
            prev_time = Instant::now();
        }
    });

    // Fast incompressible PRNG stream (SmallRng = Xoshiro256++ on 64-bit)
    let mut rng = SmallRng::from_entropy();
    let mut remaining = bytes;
    let body_stream = futures_util::stream::poll_fn(move |_cx| {
        if remaining == 0 {
            return std::task::Poll::Ready(None);
        }
        let to_send = (remaining as usize).min(chunk_size);
        let mut buf = vec![0u8; to_send];
        rng.fill_bytes(&mut buf);
        remaining -= to_send as u64;
        sent_for_stream.fetch_add(to_send as u64, Ordering::Relaxed);
        std::task::Poll::Ready(Some(Ok::<Vec<u8>, std::io::Error>(buf)))
    });

    let start = Instant::now();
    let resp = client
        .post(&url)
        .header("Content-Type", "application/octet-stream")
        .header("Content-Length", bytes.to_string())
        .header("Accept-Encoding", "identity")
        .header("Cache-Control", "no-store")
        .body(Body::wrap_stream(body_stream))
        .send()
        .await;

    stop_sampler.store(true, Ordering::Relaxed);
    let _ = sampler.await;

    let resp = resp
        .context("upload request failed")?
        .error_for_status()
        .context("upload returned HTTP error")?;

    let duration_secs = start.elapsed().as_secs_f64().max(0.001);
    let cfl4 = parse_cfl4_headers(resp.headers());
    let meta = extract_cf_meta(resp.headers());
    let _ = resp.bytes().await;

    let overall_mbps = (bytes as f64 * 8.0) / duration_secs / 1_000_000.0;
    let all_slices = slices.lock().await.clone();
    let steady = if all_slices.len() >= 4 {
        &all_slices[2..]
    } else {
        &all_slices[..]
    };

    Ok(TransferOutcome {
        total_bytes: bytes,
        duration_secs,
        overall_mbps: round2(overall_mbps),
        sustained_mbps: percentile(steady, 50.0).map(round2),
        min_slice_mbps: min_val(steady).map(round2),
        max_slice_mbps: max_val(steady).map(round2),
        cv_pct: cv_pct(steady).map(round2),
        cfl4,
        meta,
    })
}

/// Picks the best SmarTest chunk size from `ladder` to aim for `target_duration_secs` given `est_mbps`.
fn pick_smartest_bytes(
    est_mbps: f64,
    ladder: &[u64],
    target_duration_secs: f64,
    max_bytes: u64,
) -> u64 {
    let ideal_bytes = ((est_mbps * 1_000_000.0 / 8.0) * target_duration_secs) as u64;
    let mut chosen = *ladder.first().unwrap_or(&1_048_576);
    for &step in ladder {
        if step <= max_bytes {
            chosen = step;
            if step >= ideal_bytes {
                break;
            }
        }
    }
    chosen.min(max_bytes)
}

/// Runs a full TestMy.net-methodology single-stream speed + bufferbloat test against Cloudflare.
pub async fn run_speed_test(cfg: &SpeedTestConfig, trigger: &str) -> SpeedTestRecord {
    let ts = Utc::now().timestamp();
    let net_ctx = detect_network_context().await;

    let mut rec = SpeedTestRecord {
        id: 0,
        ts,
        trigger: trigger.to_string(),
        status: "ok".to_string(),
        dl_mbps: None,
        dl_sustained_mbps: None,
        dl_min_slice_mbps: None,
        dl_max_slice_mbps: None,
        dl_cv_pct: None,
        dl_bytes: None,
        dl_duration_ms: None,
        ul_mbps: None,
        ul_sustained_mbps: None,
        ul_min_slice_mbps: None,
        ul_max_slice_mbps: None,
        ul_cv_pct: None,
        ul_bytes: None,
        ul_duration_ms: None,
        idle_p50_ms: None,
        idle_p95_ms: None,
        idle_jitter_ms: None,
        dl_loaded_p50_ms: None,
        dl_loaded_p95_ms: None,
        dl_bloat_ms: None,
        ul_loaded_p50_ms: None,
        ul_loaded_p95_ms: None,
        ul_bloat_ms: None,
        gw_loaded_p50_ms: None,
        gw_loaded_p95_ms: None,
        dl_cfl4_rtt_ms: None,
        dl_cfl4_retrans: None,
        dl_cfl4_lost: None,
        dl_cfl4_cwnd: None,
        ul_cfl4_rtt_ms: None,
        ul_cfl4_retrans: None,
        ul_cfl4_lost: None,
        ul_cfl4_cwnd: None,
        public_ip: None,
        ip_version: None,
        asn: None,
        provider: None,
        colo: None,
        city: None,
        country: None,
        interface_name: net_ctx.interface_name.clone(),
        interface_kind: net_ctx.interface_kind.clone(),
        contended: false,
        external_mbps: None,
        error: None,
    };

    let client = match build_single_stream_client(cfg.timeout_secs) {
        Ok(c) => c,
        Err(e) => {
            rec.status = "error".to_string();
            rec.error = Some(e.to_string());
            return rec;
        }
    };
    let probe_client = match build_probe_client() {
        Ok(c) => c,
        Err(e) => {
            rec.status = "error".to_string();
            rec.error = Some(e.to_string());
            return rec;
        }
    };

    // 1. Idle Latency Baseline
    let (idle_p50, idle_p95, idle_jitter, meta) =
        measure_idle_latency(&probe_client, &cfg.download_url).await;
    rec.idle_p50_ms = idle_p50;
    rec.idle_p95_ms = idle_p95;
    rec.idle_jitter_ms = idle_jitter;
    rec.public_ip = meta.public_ip;
    rec.ip_version = meta.ip_version;
    rec.asn = meta.asn;
    rec.colo = meta.colo;
    rec.city = meta.city;
    rec.country = meta.country;

    let mut all_gw_loaded: Vec<f64> = Vec::new();
    let mut max_external_mbps: f64 = 0.0;

    // 2. Download SmarTest (Single-Stream HTTP/1.1 + Loaded Latency)
    let nic_before_dl = match net_ctx.interface_name.as_deref() {
        Some(iface) => read_nic_counters(iface).await,
        None => None,
    };
    let dl_phase_start = Instant::now();
    let mut dl_test_bytes_total: u64 = 0;

    let dl_warmup = run_single_download(
        &client,
        &cfg.download_url,
        cfg.warmup_bytes,
        cfg.slice_interval_ms,
    )
    .await;

    match dl_warmup {
        Ok(warmup) => {
            dl_test_bytes_total += warmup.total_bytes;
            let chosen = pick_smartest_bytes(
                warmup.overall_mbps,
                &cfg.chunk_ladder_bytes,
                cfg.target_duration_secs,
                cfg.max_download_bytes,
            );

            let stop_dl_probe = Arc::new(AtomicBool::new(false));
            let dl_probe_handle = spawn_loaded_latency_monitor(
                probe_client.clone(),
                cfg.download_url.clone(),
                net_ctx.gateway_ip.clone(),
                cfg.loaded_probe_interval_ms,
                stop_dl_probe.clone(),
            );

            let dl_main =
                run_single_download(&client, &cfg.download_url, chosen, cfg.slice_interval_ms)
                    .await;

            // If SmarTest finished too quickly (< 55% of target) and a larger ladder step exists, step up once!
            let final_dl = match dl_main {
                Ok(mut first) => {
                    dl_test_bytes_total += first.total_bytes;
                    if first.duration_secs < cfg.target_duration_secs * 0.55
                        && chosen < cfg.max_download_bytes
                    {
                        let next_size = pick_smartest_bytes(
                            first.overall_mbps,
                            &cfg.chunk_ladder_bytes,
                            cfg.target_duration_secs,
                            cfg.max_download_bytes,
                        );
                        if next_size > chosen
                            && let Ok(second) = run_single_download(
                                &client,
                                &cfg.download_url,
                                next_size,
                                cfg.slice_interval_ms,
                            )
                            .await
                        {
                            dl_test_bytes_total += second.total_bytes;
                            first = second;
                        }
                    }
                    Ok(first)
                }
                Err(e) => Err(e),
            };

            stop_dl_probe.store(true, Ordering::Relaxed);
            if let Ok((cf_loaded, gw_loaded)) = dl_probe_handle.await {
                rec.dl_loaded_p50_ms = percentile(&cf_loaded, 50.0).map(round2);
                rec.dl_loaded_p95_ms = percentile(&cf_loaded, 95.0).map(round2);
                if let (Some(loaded), Some(idle)) = (rec.dl_loaded_p50_ms, rec.idle_p50_ms) {
                    rec.dl_bloat_ms = Some(round2((loaded - idle).max(0.0)));
                }
                all_gw_loaded.extend(gw_loaded);
            }

            match final_dl {
                Ok(dl) => {
                    rec.dl_mbps = Some(dl.overall_mbps);
                    rec.dl_sustained_mbps = dl.sustained_mbps;
                    rec.dl_min_slice_mbps = dl.min_slice_mbps;
                    rec.dl_max_slice_mbps = dl.max_slice_mbps;
                    rec.dl_cv_pct = dl.cv_pct;
                    rec.dl_bytes = Some(dl.total_bytes as i64);
                    rec.dl_duration_ms = Some((dl.duration_secs * 1000.0).round() as i64);
                    rec.dl_cfl4_rtt_ms = dl.cfl4.rtt_ms;
                    rec.dl_cfl4_retrans = dl.cfl4.retrans;
                    rec.dl_cfl4_lost = dl.cfl4.lost;
                    rec.dl_cfl4_cwnd = dl.cfl4.cwnd;
                    if rec.public_ip.is_none() {
                        rec.public_ip = dl.meta.public_ip;
                        rec.ip_version = dl.meta.ip_version;
                        rec.asn = dl.meta.asn;
                        rec.colo = dl.meta.colo;
                        rec.city = dl.meta.city;
                        rec.country = dl.meta.country;
                    }
                }
                Err(e) => {
                    rec.status = "error".to_string();
                    rec.error = Some(format!("download failed: {e}"));
                }
            }
        }
        Err(e) => {
            rec.status = "error".to_string();
            rec.error = Some(format!("download warmup failed: {e}"));
        }
    }

    if let (Some(before), Some(iface)) = (nic_before_dl, net_ctx.interface_name.as_deref())
        && let Some(after) = read_nic_counters(iface).await
    {
        let nic_delta = after.ibytes.saturating_sub(before.ibytes);
        // Allow ~8% TLS/TCP framing overhead before counting as external traffic
        let expected_with_overhead = (dl_test_bytes_total as f64 * 1.08) as u64;
        let ext_bytes = nic_delta.saturating_sub(expected_with_overhead);
        let dt = dl_phase_start.elapsed().as_secs_f64().max(0.1);
        let ext_mbps = (ext_bytes as f64 * 8.0) / dt / 1_000_000.0;
        if ext_mbps > max_external_mbps {
            max_external_mbps = ext_mbps;
        }
    }

    // Brief quiet pause between download and upload so queues drain
    tokio::time::sleep(Duration::from_millis(600)).await;

    // 3. Upload SmarTest (Single-Stream HTTP/1.1 + Incompressible Random Bytes + Loaded Latency)
    let nic_before_ul = match net_ctx.interface_name.as_deref() {
        Some(iface) => read_nic_counters(iface).await,
        None => None,
    };
    let ul_phase_start = Instant::now();
    let mut ul_test_bytes_total: u64 = 0;

    let ul_warmup_size = cfg.warmup_bytes.min(cfg.max_upload_bytes);
    let ul_warmup = run_single_upload(
        &client,
        &cfg.upload_url,
        ul_warmup_size,
        cfg.slice_interval_ms,
    )
    .await;

    match ul_warmup {
        Ok(warmup) => {
            ul_test_bytes_total += warmup.total_bytes;
            let chosen = pick_smartest_bytes(
                warmup.overall_mbps,
                &cfg.chunk_ladder_bytes,
                cfg.target_duration_secs,
                cfg.max_upload_bytes,
            );

            let stop_ul_probe = Arc::new(AtomicBool::new(false));
            let ul_probe_handle = spawn_loaded_latency_monitor(
                probe_client.clone(),
                cfg.download_url.clone(),
                net_ctx.gateway_ip.clone(),
                cfg.loaded_probe_interval_ms,
                stop_ul_probe.clone(),
            );

            let ul_main =
                run_single_upload(&client, &cfg.upload_url, chosen, cfg.slice_interval_ms).await;

            let final_ul = match ul_main {
                Ok(mut first) => {
                    ul_test_bytes_total += first.total_bytes;
                    if first.duration_secs < cfg.target_duration_secs * 0.55
                        && chosen < cfg.max_upload_bytes
                    {
                        let next_size = pick_smartest_bytes(
                            first.overall_mbps,
                            &cfg.chunk_ladder_bytes,
                            cfg.target_duration_secs,
                            cfg.max_upload_bytes,
                        );
                        if next_size > chosen
                            && let Ok(second) = run_single_upload(
                                &client,
                                &cfg.upload_url,
                                next_size,
                                cfg.slice_interval_ms,
                            )
                            .await
                        {
                            ul_test_bytes_total += second.total_bytes;
                            first = second;
                        }
                    }
                    Ok(first)
                }
                Err(e) => Err(e),
            };

            stop_ul_probe.store(true, Ordering::Relaxed);
            if let Ok((cf_loaded, gw_loaded)) = ul_probe_handle.await {
                rec.ul_loaded_p50_ms = percentile(&cf_loaded, 50.0).map(round2);
                rec.ul_loaded_p95_ms = percentile(&cf_loaded, 95.0).map(round2);
                if let (Some(loaded), Some(idle)) = (rec.ul_loaded_p50_ms, rec.idle_p50_ms) {
                    rec.ul_bloat_ms = Some(round2((loaded - idle).max(0.0)));
                }
                all_gw_loaded.extend(gw_loaded);
            }

            match final_ul {
                Ok(ul) => {
                    rec.ul_mbps = Some(ul.overall_mbps);
                    rec.ul_sustained_mbps = ul.sustained_mbps;
                    rec.ul_min_slice_mbps = ul.min_slice_mbps;
                    rec.ul_max_slice_mbps = ul.max_slice_mbps;
                    rec.ul_cv_pct = ul.cv_pct;
                    rec.ul_bytes = Some(ul.total_bytes as i64);
                    rec.ul_duration_ms = Some((ul.duration_secs * 1000.0).round() as i64);
                    rec.ul_cfl4_rtt_ms = ul.cfl4.rtt_ms;
                    rec.ul_cfl4_retrans = ul.cfl4.retrans;
                    rec.ul_cfl4_lost = ul.cfl4.lost;
                    rec.ul_cfl4_cwnd = ul.cfl4.cwnd;
                }
                Err(e) => {
                    rec.status = "error".to_string();
                    let msg = format!("upload failed: {e}");
                    rec.error = Some(match rec.error {
                        Some(prev) => format!("{prev}; {msg}"),
                        None => msg,
                    });
                }
            }
        }
        Err(e) => {
            rec.status = "error".to_string();
            let msg = format!("upload warmup failed: {e}");
            rec.error = Some(match rec.error {
                Some(prev) => format!("{prev}; {msg}"),
                None => msg,
            });
        }
    }

    if let (Some(before), Some(iface)) = (nic_before_ul, net_ctx.interface_name.as_deref())
        && let Some(after) = read_nic_counters(iface).await
    {
        let nic_delta = after.obytes.saturating_sub(before.obytes);
        let expected_with_overhead = (ul_test_bytes_total as f64 * 1.08) as u64;
        let ext_bytes = nic_delta.saturating_sub(expected_with_overhead);
        let dt = ul_phase_start.elapsed().as_secs_f64().max(0.1);
        let ext_mbps = (ext_bytes as f64 * 8.0) / dt / 1_000_000.0;
        if ext_mbps > max_external_mbps {
            max_external_mbps = ext_mbps;
        }
    }

    rec.gw_loaded_p50_ms = percentile(&all_gw_loaded, 50.0).map(round2);
    rec.gw_loaded_p95_ms = percentile(&all_gw_loaded, 95.0).map(round2);
    rec.external_mbps = Some(round2(max_external_mbps));
    rec.contended = max_external_mbps >= cfg.contention_threshold_mbps;

    rec
}
