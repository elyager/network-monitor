use crate::config::Config;
use crate::db::{Database, FastProbeRecord, SpeedTestRecord};
use crate::probes::fast::run_fast_probe;
use crate::probes::provider::resolve_provider;
use crate::probes::speed::run_speed_test;
use chrono::Utc;
use rand::Rng;
use reqwest::Client;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime};
use tokio::sync::Mutex;
use tracing::{error, info, warn};

#[derive(Clone)]
pub struct MonitorRunner {
    cfg: Arc<Config>,
    db: Database,
    fast_http: Client,
    speed_lock: Arc<Mutex<()>>,
    speed_running: Arc<AtomicBool>,
    last_recovery_test: Arc<Mutex<Option<Instant>>>,
}

impl MonitorRunner {
    pub fn new(cfg: Arc<Config>, db: Database) -> Self {
        let fast_http = Client::builder()
            .use_rustls_tls()
            .no_gzip()
            .no_brotli()
            .no_deflate()
            .no_zstd()
            .timeout(Duration::from_secs(8))
            .user_agent("netmon/0.1 (fast-probe)")
            .build()
            .expect("failed to construct fast probe http client");

        Self {
            cfg,
            db,
            fast_http,
            speed_lock: Arc::new(Mutex::new(())),
            speed_running: Arc::new(AtomicBool::new(false)),
            last_recovery_test: Arc::new(Mutex::new(None)),
        }
    }

    pub fn is_speed_test_running(&self) -> bool {
        self.speed_running.load(Ordering::Relaxed)
    }

    pub async fn execute_fast_probe(&self) -> FastProbeRecord {
        let mut rec = run_fast_probe(&self.cfg.fast_probe, &self.fast_http).await;
        rec.provider = resolve_provider(&self.cfg.providers, Some(&self.db), rec.asn.as_deref()).await;
        match self.db.insert_fast_probe(&rec) {
            Ok(id) => rec.id = id,
            Err(e) => error!("failed to save fast probe: {e}"),
        }
        rec
    }

    /// Runs a TestMy.net-style speed test if one isn't already in progress.
    /// Returns `None` if another speed test is currently running.
    pub async fn try_execute_speed_test(&self, trigger: &str) -> Option<SpeedTestRecord> {
        let Ok(_guard) = self.speed_lock.try_lock() else {
            return None;
        };
        self.speed_running.store(true, Ordering::Relaxed);
        info!("starting TestMyNet-style speed test (trigger={trigger})");
        let mut rec = run_speed_test(&self.cfg.speed_test, trigger).await;
        rec.provider = resolve_provider(&self.cfg.providers, Some(&self.db), rec.asn.as_deref()).await;
        match self.db.insert_speed_test(&rec) {
            Ok(id) => rec.id = id,
            Err(e) => error!("failed to save speed test: {e}"),
        }
        info!(
            "speed test done (provider={:?}, status={}, dl={:?} Mbps, ul={:?} Mbps, idle={:?}ms, dl_bloat={:?}ms, ul_bloat={:?}ms, contended={})",
            rec.provider,
            rec.status,
            rec.dl_mbps,
            rec.ul_mbps,
            rec.idle_p50_ms,
            rec.dl_bloat_ms,
            rec.ul_bloat_ms,
            rec.contended
        );
        self.speed_running.store(false, Ordering::Relaxed);
        Some(rec)
    }

    pub fn spawn_background_loops(self) {
        let _ = self.db.insert_event("service_start", None, Some("netmon scheduler started"));

        // One-time backfill for any historical rows that have ASN but no provider name yet
        let bf_runner = self.clone();
        tokio::spawn(async move {
            if let Ok(asns) = bf_runner.db.unlabelled_asns() {
                for asn in asns {
                    if let Some(prov) =
                        resolve_provider(&bf_runner.cfg.providers, Some(&bf_runner.db), Some(&asn))
                            .await
                        && let Ok(n) = bf_runner.db.backfill_provider_for_asn(&asn, &prov)
                        && n > 0
                    {
                        info!("backfilled provider '{prov}' for AS{asn} on {n} historical rows");
                    }
                }
            }
        });

        // Tier 1: Fast health & ping probe loop + sleep/wake & outage detector
        let fast_runner = self.clone();
        tokio::spawn(async move {
            let interval_secs = fast_runner.cfg.schedule.fast_probe_interval_secs.max(15);
            let mut outage_started_at: Option<i64> = None;
            let mut last_wall = SystemTime::now();
            let mut last_mono = Instant::now();

            loop {
                // Detect MacBook sleep/wake by comparing wall-clock jump against monotonic clock
                let now_wall = SystemTime::now();
                let now_mono = Instant::now();
                if let Ok(wall_dt) = now_wall.duration_since(last_wall) {
                    let mono_dt = now_mono.duration_since(last_mono);
                    if wall_dt > mono_dt + Duration::from_secs(25) {
                        let slept_secs = (wall_dt - mono_dt).as_secs() as i64;
                        warn!("detected host sleep/clock jump of ~{slept_secs}s");
                        let _ = fast_runner.db.insert_event(
                            "host_slept",
                            Some(slept_secs),
                            Some("MacBook slept or clock jumped; gap is not an ISP outage"),
                        );
                    }
                }
                last_wall = now_wall;
                last_mono = now_mono;

                let rec = fast_runner.execute_fast_probe().await;

                if rec.status == "offline" {
                    if outage_started_at.is_none() {
                        outage_started_at = Some(rec.ts);
                        warn!("ISP outage detected (all external targets unreachable)");
                        let _ = fast_runner.db.insert_event(
                            "outage_start",
                            None,
                            Some("External ping and HTTPS probe failed"),
                        );
                    }
                } else if let Some(started) = outage_started_at.take() {
                    let dur = (Utc::now().timestamp() - started).max(0);
                    info!("connection recovered after {dur}s outage");
                    let _ = fast_runner.db.insert_event(
                        "outage_end",
                        Some(dur),
                        Some("Connectivity restored"),
                    );

                    if fast_runner.cfg.schedule.recovery_speed_test {
                        let cooldown =
                            Duration::from_secs(fast_runner.cfg.schedule.recovery_cooldown_secs);
                        let mut last_rec = fast_runner.last_recovery_test.lock().await;
                        let allowed = last_rec
                            .map(|t| t.elapsed() >= cooldown)
                            .unwrap_or(true);
                        if allowed {
                            *last_rec = Some(Instant::now());
                            drop(last_rec);
                            let r = fast_runner.clone();
                            tokio::spawn(async move {
                                tokio::time::sleep(Duration::from_secs(5)).await;
                                let _ = r.try_execute_speed_test("recovery").await;
                            });
                        }
                    }
                }

                tokio::time::sleep(Duration::from_secs(interval_secs)).await;
            }
        });

        // Tier 2: Scheduled TestMy.net-style speed + bufferbloat test loop (with jitter)
        let speed_runner = self.clone();
        tokio::spawn(async move {
            // Brief initial delay so startup fast probe completes first
            tokio::time::sleep(Duration::from_secs(10)).await;
            loop {
                let _ = speed_runner.try_execute_speed_test("scheduled").await;

                let base = speed_runner.cfg.schedule.speed_test_interval_secs.max(300) as i64;
                let jitter = speed_runner.cfg.schedule.speed_test_jitter_secs as i64;
                let offset = if jitter > 0 {
                    rand::thread_rng().gen_range(-jitter..=jitter)
                } else {
                    0
                };
                let sleep_secs = (base + offset).max(120) as u64;
                tokio::time::sleep(Duration::from_secs(sleep_secs)).await;
            }
        });

        // Daily retention pruner for Tier 1 fast probes
        let prune_db = self.db.clone();
        let retention_days = self.cfg.schedule.fast_probe_retention_days;
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(6 * 3600)).await;
                match prune_db.prune_fast_probes(retention_days) {
                    Ok(n) if n > 0 => info!("pruned {n} fast_probe rows older than {retention_days}d"),
                    Ok(_) => {}
                    Err(e) => error!("failed to prune fast_probes: {e}"),
                }
            }
        });
    }
}
