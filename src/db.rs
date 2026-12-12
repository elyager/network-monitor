use anyhow::{Context, Result};
use chrono::Utc;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::{Arc, Mutex};

#[derive(Clone)]
pub struct Database {
    conn: Arc<Mutex<Connection>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FastProbeRecord {
    pub id: i64,
    pub ts: i64,
    pub status: String, // "online", "degraded", "offline"
    pub interface_name: Option<String>,
    pub interface_kind: Option<String>,
    pub gateway_ip: Option<String>,
    pub gw_p50_ms: Option<f64>,
    pub gw_p95_ms: Option<f64>,
    pub gw_jitter_ms: Option<f64>,
    pub gw_loss_pct: Option<f64>,
    pub target1_host: String,
    pub t1_min_ms: Option<f64>,
    pub t1_p50_ms: Option<f64>,
    pub t1_p95_ms: Option<f64>,
    pub t1_p99_ms: Option<f64>,
    pub t1_jitter_ms: Option<f64>,
    pub t1_loss_pct: Option<f64>,
    pub target2_host: Option<String>,
    pub t2_p50_ms: Option<f64>,
    pub t2_p95_ms: Option<f64>,
    pub t2_loss_pct: Option<f64>,
    pub dns_ms: Option<f64>,
    pub http_ttfb_ms: Option<f64>,
    pub http_adj_ms: Option<f64>,
    pub cf_colo: Option<String>,
    pub public_ip: Option<String>,
    pub ip_version: Option<String>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SpeedTestRecord {
    pub id: i64,
    pub ts: i64,
    pub trigger: String, // "scheduled", "manual", "recovery"
    pub status: String,  // "ok", "error"
    pub dl_mbps: Option<f64>,
    pub dl_sustained_mbps: Option<f64>,
    pub dl_min_slice_mbps: Option<f64>,
    pub dl_max_slice_mbps: Option<f64>,
    pub dl_cv_pct: Option<f64>,
    pub dl_bytes: Option<i64>,
    pub dl_duration_ms: Option<i64>,
    pub ul_mbps: Option<f64>,
    pub ul_sustained_mbps: Option<f64>,
    pub ul_min_slice_mbps: Option<f64>,
    pub ul_max_slice_mbps: Option<f64>,
    pub ul_cv_pct: Option<f64>,
    pub ul_bytes: Option<i64>,
    pub ul_duration_ms: Option<i64>,
    pub idle_p50_ms: Option<f64>,
    pub idle_p95_ms: Option<f64>,
    pub idle_jitter_ms: Option<f64>,
    pub dl_loaded_p50_ms: Option<f64>,
    pub dl_loaded_p95_ms: Option<f64>,
    pub dl_bloat_ms: Option<f64>,
    pub ul_loaded_p50_ms: Option<f64>,
    pub ul_loaded_p95_ms: Option<f64>,
    pub ul_bloat_ms: Option<f64>,
    pub gw_loaded_p50_ms: Option<f64>,
    pub gw_loaded_p95_ms: Option<f64>,
    pub dl_cfl4_rtt_ms: Option<f64>,
    pub dl_cfl4_retrans: Option<i64>,
    pub dl_cfl4_lost: Option<i64>,
    pub dl_cfl4_cwnd: Option<i64>,
    pub ul_cfl4_rtt_ms: Option<f64>,
    pub ul_cfl4_retrans: Option<i64>,
    pub ul_cfl4_lost: Option<i64>,
    pub ul_cfl4_cwnd: Option<i64>,
    pub public_ip: Option<String>,
    pub ip_version: Option<String>,
    pub asn: Option<String>,
    pub colo: Option<String>,
    pub city: Option<String>,
    pub country: Option<String>,
    pub interface_name: Option<String>,
    pub interface_kind: Option<String>,
    pub contended: bool,
    pub external_mbps: Option<f64>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SystemEventRecord {
    pub id: i64,
    pub ts: i64,
    pub kind: String, // "service_start", "outage_start", "outage_end", "host_slept"
    pub duration_secs: Option<i64>,
    pub details: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RangeSummary {
    pub uptime_pct: Option<f64>,
    pub fast_probe_count: i64,
    pub speed_test_count: i64,
    pub avg_dl_mbps: Option<f64>,
    pub avg_ul_mbps: Option<f64>,
    pub avg_idle_p50_ms: Option<f64>,
    pub avg_dl_bloat_ms: Option<f64>,
    pub avg_ul_bloat_ms: Option<f64>,
    pub avg_loss_pct: Option<f64>,
}

impl Database {
    pub fn open(path: &str) -> Result<Self> {
        if let Some(parent) = Path::new(path).parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("failed to create db parent dir {}", parent.display()))?;
        }
        let conn = Connection::open(path)
            .with_context(|| format!("failed to open SQLite database at {path}"))?;

        conn.execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            PRAGMA busy_timeout = 5000;
            PRAGMA foreign_keys = ON;

            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS fast_probes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts INTEGER NOT NULL,
                status TEXT NOT NULL,
                interface_name TEXT,
                interface_kind TEXT,
                gateway_ip TEXT,
                gw_p50_ms REAL,
                gw_p95_ms REAL,
                gw_jitter_ms REAL,
                gw_loss_pct REAL,
                target1_host TEXT NOT NULL,
                t1_min_ms REAL,
                t1_p50_ms REAL,
                t1_p95_ms REAL,
                t1_p99_ms REAL,
                t1_jitter_ms REAL,
                t1_loss_pct REAL,
                target2_host TEXT,
                t2_p50_ms REAL,
                t2_p95_ms REAL,
                t2_loss_pct REAL,
                dns_ms REAL,
                http_ttfb_ms REAL,
                http_adj_ms REAL,
                cf_colo TEXT,
                public_ip TEXT,
                ip_version TEXT,
                error TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_fast_probes_ts ON fast_probes(ts DESC);

            CREATE TABLE IF NOT EXISTS speed_tests (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts INTEGER NOT NULL,
                trigger TEXT NOT NULL,
                status TEXT NOT NULL,
                dl_mbps REAL,
                dl_sustained_mbps REAL,
                dl_min_slice_mbps REAL,
                dl_max_slice_mbps REAL,
                dl_cv_pct REAL,
                dl_bytes INTEGER,
                dl_duration_ms INTEGER,
                ul_mbps REAL,
                ul_sustained_mbps REAL,
                ul_min_slice_mbps REAL,
                ul_max_slice_mbps REAL,
                ul_cv_pct REAL,
                ul_bytes INTEGER,
                ul_duration_ms INTEGER,
                idle_p50_ms REAL,
                idle_p95_ms REAL,
                idle_jitter_ms REAL,
                dl_loaded_p50_ms REAL,
                dl_loaded_p95_ms REAL,
                dl_bloat_ms REAL,
                ul_loaded_p50_ms REAL,
                ul_loaded_p95_ms REAL,
                ul_bloat_ms REAL,
                gw_loaded_p50_ms REAL,
                gw_loaded_p95_ms REAL,
                dl_cfl4_rtt_ms REAL,
                dl_cfl4_retrans INTEGER,
                dl_cfl4_lost INTEGER,
                dl_cfl4_cwnd INTEGER,
                ul_cfl4_rtt_ms REAL,
                ul_cfl4_retrans INTEGER,
                ul_cfl4_lost INTEGER,
                ul_cfl4_cwnd INTEGER,
                public_ip TEXT,
                ip_version TEXT,
                asn TEXT,
                colo TEXT,
                city TEXT,
                country TEXT,
                interface_name TEXT,
                interface_kind TEXT,
                contended INTEGER NOT NULL DEFAULT 0,
                external_mbps REAL,
                error TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_speed_tests_ts ON speed_tests(ts DESC);

            CREATE TABLE IF NOT EXISTS system_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts INTEGER NOT NULL,
                kind TEXT NOT NULL,
                duration_secs INTEGER,
                details TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_system_events_ts ON system_events(ts DESC);
            ",
        )
        .context("failed to initialize SQLite schema")?;

        Ok(Self {
            conn: Arc::new(Mutex::new(conn)),
        })
    }

    pub fn get_setting(&self, key: &str) -> Result<Option<String>> {
        let conn = self.conn.lock().expect("db mutex poisoned");
        let val = conn
            .query_row("SELECT value FROM settings WHERE key = ?1", params![key], |row| {
                row.get::<_, String>(0)
            })
            .optional()?;
        Ok(val)
    }

    pub fn set_setting(&self, key: &str, value: &str) -> Result<()> {
        let conn = self.conn.lock().expect("db mutex poisoned");
        conn.execute(
            "INSERT INTO settings (key, value) VALUES (?1, ?2)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![key, value],
        )?;
        Ok(())
    }

    pub fn insert_fast_probe(&self, rec: &FastProbeRecord) -> Result<i64> {
        let conn = self.conn.lock().expect("db mutex poisoned");
        conn.execute(
            "INSERT INTO fast_probes (
                ts, status, interface_name, interface_kind, gateway_ip,
                gw_p50_ms, gw_p95_ms, gw_jitter_ms, gw_loss_pct,
                target1_host, t1_min_ms, t1_p50_ms, t1_p95_ms, t1_p99_ms, t1_jitter_ms, t1_loss_pct,
                target2_host, t2_p50_ms, t2_p95_ms, t2_loss_pct,
                dns_ms, http_ttfb_ms, http_adj_ms, cf_colo, public_ip, ip_version, error
            ) VALUES (
                ?1, ?2, ?3, ?4, ?5,
                ?6, ?7, ?8, ?9,
                ?10, ?11, ?12, ?13, ?14, ?15, ?16,
                ?17, ?18, ?19, ?20,
                ?21, ?22, ?23, ?24, ?25, ?26, ?27
            )",
            params![
                rec.ts,
                rec.status,
                rec.interface_name,
                rec.interface_kind,
                rec.gateway_ip,
                rec.gw_p50_ms,
                rec.gw_p95_ms,
                rec.gw_jitter_ms,
                rec.gw_loss_pct,
                rec.target1_host,
                rec.t1_min_ms,
                rec.t1_p50_ms,
                rec.t1_p95_ms,
                rec.t1_p99_ms,
                rec.t1_jitter_ms,
                rec.t1_loss_pct,
                rec.target2_host,
                rec.t2_p50_ms,
                rec.t2_p95_ms,
                rec.t2_loss_pct,
                rec.dns_ms,
                rec.http_ttfb_ms,
                rec.http_adj_ms,
                rec.cf_colo,
                rec.public_ip,
                rec.ip_version,
                rec.error,
            ],
        )?;
        Ok(conn.last_insert_rowid())
    }

    pub fn insert_speed_test(&self, rec: &SpeedTestRecord) -> Result<i64> {
        let conn = self.conn.lock().expect("db mutex poisoned");
        conn.execute(
            "INSERT INTO speed_tests (
                ts, trigger, status,
                dl_mbps, dl_sustained_mbps, dl_min_slice_mbps, dl_max_slice_mbps, dl_cv_pct, dl_bytes, dl_duration_ms,
                ul_mbps, ul_sustained_mbps, ul_min_slice_mbps, ul_max_slice_mbps, ul_cv_pct, ul_bytes, ul_duration_ms,
                idle_p50_ms, idle_p95_ms, idle_jitter_ms,
                dl_loaded_p50_ms, dl_loaded_p95_ms, dl_bloat_ms,
                ul_loaded_p50_ms, ul_loaded_p95_ms, ul_bloat_ms,
                gw_loaded_p50_ms, gw_loaded_p95_ms,
                dl_cfl4_rtt_ms, dl_cfl4_retrans, dl_cfl4_lost, dl_cfl4_cwnd,
                ul_cfl4_rtt_ms, ul_cfl4_retrans, ul_cfl4_lost, ul_cfl4_cwnd,
                public_ip, ip_version, asn, colo, city, country,
                interface_name, interface_kind, contended, external_mbps, error
            ) VALUES (
                ?1, ?2, ?3,
                ?4, ?5, ?6, ?7, ?8, ?9, ?10,
                ?11, ?12, ?13, ?14, ?15, ?16, ?17,
                ?18, ?19, ?20,
                ?21, ?22, ?23,
                ?24, ?25, ?26,
                ?27, ?28,
                ?29, ?30, ?31, ?32,
                ?33, ?34, ?35, ?36,
                ?37, ?38, ?39, ?40, ?41, ?42,
                ?43, ?44, ?45, ?46, ?47
            )",
            params![
                rec.ts,
                rec.trigger,
                rec.status,
                rec.dl_mbps,
                rec.dl_sustained_mbps,
                rec.dl_min_slice_mbps,
                rec.dl_max_slice_mbps,
                rec.dl_cv_pct,
                rec.dl_bytes,
                rec.dl_duration_ms,
                rec.ul_mbps,
                rec.ul_sustained_mbps,
                rec.ul_min_slice_mbps,
                rec.ul_max_slice_mbps,
                rec.ul_cv_pct,
                rec.ul_bytes,
                rec.ul_duration_ms,
                rec.idle_p50_ms,
                rec.idle_p95_ms,
                rec.idle_jitter_ms,
                rec.dl_loaded_p50_ms,
                rec.dl_loaded_p95_ms,
                rec.dl_bloat_ms,
                rec.ul_loaded_p50_ms,
                rec.ul_loaded_p95_ms,
                rec.ul_bloat_ms,
                rec.gw_loaded_p50_ms,
                rec.gw_loaded_p95_ms,
                rec.dl_cfl4_rtt_ms,
                rec.dl_cfl4_retrans,
                rec.dl_cfl4_lost,
                rec.dl_cfl4_cwnd,
                rec.ul_cfl4_rtt_ms,
                rec.ul_cfl4_retrans,
                rec.ul_cfl4_lost,
                rec.ul_cfl4_cwnd,
                rec.public_ip,
                rec.ip_version,
                rec.asn,
                rec.colo,
                rec.city,
                rec.country,
                rec.interface_name,
                rec.interface_kind,
                if rec.contended { 1 } else { 0 },
                rec.external_mbps,
                rec.error,
            ],
        )?;
        Ok(conn.last_insert_rowid())
    }

    pub fn insert_event(&self, kind: &str, duration_secs: Option<i64>, details: Option<&str>) -> Result<i64> {
        let conn = self.conn.lock().expect("db mutex poisoned");
        let ts = Utc::now().timestamp();
        conn.execute(
            "INSERT INTO system_events (ts, kind, duration_secs, details) VALUES (?1, ?2, ?3, ?4)",
            params![ts, kind, duration_secs, details],
        )?;
        Ok(conn.last_insert_rowid())
    }

    pub fn query_fast_probes(&self, since_ts: i64, limit: i64) -> Result<Vec<FastProbeRecord>> {
        let conn = self.conn.lock().expect("db mutex poisoned");
        let mut stmt = conn.prepare(
            "SELECT
                id, ts, status, interface_name, interface_kind, gateway_ip,
                gw_p50_ms, gw_p95_ms, gw_jitter_ms, gw_loss_pct,
                target1_host, t1_min_ms, t1_p50_ms, t1_p95_ms, t1_p99_ms, t1_jitter_ms, t1_loss_pct,
                target2_host, t2_p50_ms, t2_p95_ms, t2_loss_pct,
                dns_ms, http_ttfb_ms, http_adj_ms, cf_colo, public_ip, ip_version, error
             FROM fast_probes
             WHERE ts >= ?1
             ORDER BY ts DESC
             LIMIT ?2",
        )?;
        let rows = stmt
            .query_map(params![since_ts, limit], |row| {
                Ok(FastProbeRecord {
                    id: row.get(0)?,
                    ts: row.get(1)?,
                    status: row.get(2)?,
                    interface_name: row.get(3)?,
                    interface_kind: row.get(4)?,
                    gateway_ip: row.get(5)?,
                    gw_p50_ms: row.get(6)?,
                    gw_p95_ms: row.get(7)?,
                    gw_jitter_ms: row.get(8)?,
                    gw_loss_pct: row.get(9)?,
                    target1_host: row.get(10)?,
                    t1_min_ms: row.get(11)?,
                    t1_p50_ms: row.get(12)?,
                    t1_p95_ms: row.get(13)?,
                    t1_p99_ms: row.get(14)?,
                    t1_jitter_ms: row.get(15)?,
                    t1_loss_pct: row.get(16)?,
                    target2_host: row.get(17)?,
                    t2_p50_ms: row.get(18)?,
                    t2_p95_ms: row.get(19)?,
                    t2_loss_pct: row.get(20)?,
                    dns_ms: row.get(21)?,
                    http_ttfb_ms: row.get(22)?,
                    http_adj_ms: row.get(23)?,
                    cf_colo: row.get(24)?,
                    public_ip: row.get(25)?,
                    ip_version: row.get(26)?,
                    error: row.get(27)?,
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn query_speed_tests(&self, since_ts: i64, limit: i64) -> Result<Vec<SpeedTestRecord>> {
        let conn = self.conn.lock().expect("db mutex poisoned");
        let mut stmt = conn.prepare(
            "SELECT
                id, ts, trigger, status,
                dl_mbps, dl_sustained_mbps, dl_min_slice_mbps, dl_max_slice_mbps, dl_cv_pct, dl_bytes, dl_duration_ms,
                ul_mbps, ul_sustained_mbps, ul_min_slice_mbps, ul_max_slice_mbps, ul_cv_pct, ul_bytes, ul_duration_ms,
                idle_p50_ms, idle_p95_ms, idle_jitter_ms,
                dl_loaded_p50_ms, dl_loaded_p95_ms, dl_bloat_ms,
                ul_loaded_p50_ms, ul_loaded_p95_ms, ul_bloat_ms,
                gw_loaded_p50_ms, gw_loaded_p95_ms,
                dl_cfl4_rtt_ms, dl_cfl4_retrans, dl_cfl4_lost, dl_cfl4_cwnd,
                ul_cfl4_rtt_ms, ul_cfl4_retrans, ul_cfl4_lost, ul_cfl4_cwnd,
                public_ip, ip_version, asn, colo, city, country,
                interface_name, interface_kind, contended, external_mbps, error
             FROM speed_tests
             WHERE ts >= ?1
             ORDER BY ts DESC
             LIMIT ?2",
        )?;
        let rows = stmt
            .query_map(params![since_ts, limit], |row| {
                let contended_int: i64 = row.get(45)?;
                Ok(SpeedTestRecord {
                    id: row.get(0)?,
                    ts: row.get(1)?,
                    trigger: row.get(2)?,
                    status: row.get(3)?,
                    dl_mbps: row.get(4)?,
                    dl_sustained_mbps: row.get(5)?,
                    dl_min_slice_mbps: row.get(6)?,
                    dl_max_slice_mbps: row.get(7)?,
                    dl_cv_pct: row.get(8)?,
                    dl_bytes: row.get(9)?,
                    dl_duration_ms: row.get(10)?,
                    ul_mbps: row.get(11)?,
                    ul_sustained_mbps: row.get(12)?,
                    ul_min_slice_mbps: row.get(13)?,
                    ul_max_slice_mbps: row.get(14)?,
                    ul_cv_pct: row.get(15)?,
                    ul_bytes: row.get(16)?,
                    ul_duration_ms: row.get(17)?,
                    idle_p50_ms: row.get(18)?,
                    idle_p95_ms: row.get(19)?,
                    idle_jitter_ms: row.get(20)?,
                    dl_loaded_p50_ms: row.get(21)?,
                    dl_loaded_p95_ms: row.get(22)?,
                    dl_bloat_ms: row.get(23)?,
                    ul_loaded_p50_ms: row.get(24)?,
                    ul_loaded_p95_ms: row.get(25)?,
                    ul_bloat_ms: row.get(26)?,
                    gw_loaded_p50_ms: row.get(27)?,
                    gw_loaded_p95_ms: row.get(28)?,
                    dl_cfl4_rtt_ms: row.get(29)?,
                    dl_cfl4_retrans: row.get(30)?,
                    dl_cfl4_lost: row.get(31)?,
                    dl_cfl4_cwnd: row.get(32)?,
                    ul_cfl4_rtt_ms: row.get(33)?,
                    ul_cfl4_retrans: row.get(34)?,
                    ul_cfl4_lost: row.get(35)?,
                    ul_cfl4_cwnd: row.get(36)?,
                    public_ip: row.get(37)?,
                    ip_version: row.get(38)?,
                    asn: row.get(39)?,
                    colo: row.get(40)?,
                    city: row.get(41)?,
                    country: row.get(42)?,
                    interface_name: row.get(43)?,
                    interface_kind: row.get(44)?,
                    contended: contended_int != 0,
                    external_mbps: row.get(46)?,
                    error: row.get(47)?,
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn query_events(&self, since_ts: i64, limit: i64) -> Result<Vec<SystemEventRecord>> {
        let conn = self.conn.lock().expect("db mutex poisoned");
        let mut stmt = conn.prepare(
            "SELECT id, ts, kind, duration_secs, details
             FROM system_events
             WHERE ts >= ?1
             ORDER BY ts DESC
             LIMIT ?2",
        )?;
        let rows = stmt
            .query_map(params![since_ts, limit], |row| {
                Ok(SystemEventRecord {
                    id: row.get(0)?,
                    ts: row.get(1)?,
                    kind: row.get(2)?,
                    duration_secs: row.get(3)?,
                    details: row.get(4)?,
                })
            })?
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(rows)
    }

    pub fn query_summary(&self, since_ts: i64) -> Result<RangeSummary> {
        let conn = self.conn.lock().expect("db mutex poisoned");
        let (fast_count, online_count, avg_loss): (i64, i64, Option<f64>) = conn.query_row(
            "SELECT
                COUNT(*),
                COALESCE(SUM(CASE WHEN status != 'offline' THEN 1 ELSE 0 END), 0),
                AVG(t1_loss_pct)
             FROM fast_probes
             WHERE ts >= ?1",
            params![since_ts],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;

        let (speed_count, avg_dl, avg_ul, avg_idle, avg_dl_bloat, avg_ul_bloat): (
            i64,
            Option<f64>,
            Option<f64>,
            Option<f64>,
            Option<f64>,
            Option<f64>,
        ) = conn.query_row(
            "SELECT
                COUNT(*),
                AVG(dl_mbps),
                AVG(ul_mbps),
                AVG(idle_p50_ms),
                AVG(dl_bloat_ms),
                AVG(ul_bloat_ms)
             FROM speed_tests
             WHERE ts >= ?1 AND status = 'ok'",
            params![since_ts],
            |r| {
                Ok((
                    r.get(0)?,
                    r.get(1)?,
                    r.get(2)?,
                    r.get(3)?,
                    r.get(4)?,
                    r.get(5)?,
                ))
            },
        )?;

        let uptime_pct = if fast_count > 0 {
            Some((online_count as f64 / fast_count as f64) * 100.0)
        } else {
            None
        };

        Ok(RangeSummary {
            uptime_pct,
            fast_probe_count: fast_count,
            speed_test_count: speed_count,
            avg_dl_mbps: avg_dl,
            avg_ul_mbps: avg_ul,
            avg_idle_p50_ms: avg_idle,
            avg_dl_bloat_ms: avg_dl_bloat,
            avg_ul_bloat_ms: avg_ul_bloat,
            avg_loss_pct: avg_loss,
        })
    }

    pub fn prune_fast_probes(&self, retention_days: i64) -> Result<usize> {
        if retention_days <= 0 {
            return Ok(0);
        }
        let cutoff = Utc::now().timestamp() - retention_days * 86_400;
        let conn = self.conn.lock().expect("db mutex poisoned");
        let deleted = conn.execute("DELETE FROM fast_probes WHERE ts < ?1", params![cutoff])?;
        Ok(deleted)
    }
}
