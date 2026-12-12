mod auth;
mod config;
mod db;
mod probes;
mod scheduler;
mod web;

use anyhow::{Context, Result};
use auth::AuthManager;
use clap::{Parser, Subcommand};
use config::Config;
use db::Database;
use scheduler::MonitorRunner;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tracing::{info, warn};
use web::{AppState, build_router, format_fast_csv, format_speed_csv, range_to_since_ts};

#[derive(Parser)]
#[command(
    name = "netmon",
    version,
    about = "TestMy.net-methodology network speed, latency, and bufferbloat monitor on Cloudflare's edge"
)]
struct Cli {
    /// Path to config.toml (optional; falls back to ./config.toml or built-in defaults)
    #[arg(short, long, global = true, env = "NETMON_CONFIG")]
    config: Option<PathBuf>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Start the background monitor scheduler and web dashboard
    Serve,
    /// Set or update the admin password for the web dashboard
    SetPassword {
        /// Optional password (if omitted, prompts securely in terminal)
        #[arg(long)]
        password: Option<String>,
    },
    /// Run probes once and print results (does not start the web server)
    RunOnce {
        /// Only run the Tier 1 fast ping/DNS/HTTP probe
        #[arg(long)]
        fast_only: bool,
        /// Only run the Tier 2 TestMy.net-style speed & bufferbloat test
        #[arg(long)]
        speed_only: bool,
        /// Output raw JSON
        #[arg(long)]
        json: bool,
        /// Save results to SQLite database
        #[arg(long)]
        save: bool,
    },
    /// Export historical measurements from SQLite to stdout
    Export {
        /// Dataset: speed or fast
        #[arg(long, default_value = "speed")]
        kind: String,
        /// Format: csv or json
        #[arg(long, default_value = "csv")]
        format: String,
        /// Time range: 6h, 24h, 7d, 30d, all
        #[arg(long, default_value = "7d")]
        range: String,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "netmon=info,tower_http=warn".into()),
        )
        .init();

    let cli = Cli::parse();
    let cfg = Arc::new(Config::load(cli.config.as_deref())?);

    match cli.command {
        Commands::SetPassword { password } => {
            let db = Database::open(&cfg.server.db_path)?;
            let auth = AuthManager::new(
                db,
                cfg.server.admin_username.clone(),
                cfg.server.session_days,
            )?;
            let pw = match password {
                Some(p) => p,
                None => {
                    let p1 = rpassword::prompt_password(format!(
                        "New password for '{}': ",
                        cfg.server.admin_username
                    ))?;
                    let p2 = rpassword::prompt_password("Confirm password: ")?;
                    if p1 != p2 {
                        anyhow::bail!("passwords do not match");
                    }
                    p1
                }
            };
            if pw.len() < 8 {
                anyhow::bail!("password must be at least 8 characters");
            }
            auth.set_password(&pw)?;
            println!(
                "Admin password updated for '{}' in {}",
                cfg.server.admin_username, cfg.server.db_path
            );
        }

        Commands::RunOnce {
            fast_only,
            speed_only,
            json,
            save,
        } => {
            let db = if save {
                Some(Database::open(&cfg.server.db_path)?)
            } else {
                None
            };

            let fast_res = if !speed_only {
                let client = reqwest::Client::builder()
                    .use_rustls_tls()
                    .no_gzip()
                    .no_brotli()
                    .no_deflate()
                    .no_zstd()
                    .build()?;
                let mut r = probes::fast::run_fast_probe(&cfg.fast_probe, &client).await;
                r.provider = probes::provider::resolve_provider(
                    &cfg.providers,
                    db.as_ref(),
                    r.asn.as_deref(),
                )
                .await;
                if let Some(ref d) = db {
                    let _ = d.insert_fast_probe(&r);
                }
                Some(r)
            } else {
                None
            };

            let speed_res = if !fast_only {
                let mut r = probes::speed::run_speed_test(&cfg.speed_test, "manual").await;
                r.provider = probes::provider::resolve_provider(
                    &cfg.providers,
                    db.as_ref(),
                    r.asn.as_deref(),
                )
                .await;
                if let Some(ref d) = db {
                    let _ = d.insert_speed_test(&r);
                }
                Some(r)
            } else {
                None
            };

            if json {
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "fast_probe": fast_res,
                        "speed_test": speed_res,
                    }))?
                );
            } else {
                if let Some(f) = fast_res {
                    println!(
                        "=== Fast Probe [{}] ===\n  Interface : {} ({}) | Gateway: {}\n  Gateway   : p50={:?}ms  p95={:?}ms  loss={:?}%\n  {}   : p50={:?}ms  p95={:?}ms  jitter={:?}ms  loss={:?}%\n  DNS       : {:?}ms | CF HTTP TTFB: {:?}ms (edge-adj: {:?}ms) | Colo: {:?} ({:?})",
                        f.status.to_uppercase(),
                        f.interface_name.as_deref().unwrap_or("?"),
                        f.interface_kind.as_deref().unwrap_or("?"),
                        f.gateway_ip.as_deref().unwrap_or("?"),
                        f.gw_p50_ms,
                        f.gw_p95_ms,
                        f.gw_loss_pct,
                        f.target1_host,
                        f.t1_p50_ms,
                        f.t1_p95_ms,
                        f.t1_jitter_ms,
                        f.t1_loss_pct,
                        f.dns_ms,
                        f.http_ttfb_ms,
                        f.http_adj_ms,
                        f.cf_colo,
                        f.ip_version,
                    );
                }
                if let Some(s) = speed_res {
                    println!(
                        "=== TestMyNet-Style Speed Test [{}] ===\n  Provider  : {} (AS{})\n  Download  : {:?} Mbps (sustained p50={:?}, CV={:?}%, {:.1} MB in {:?}ms)\n  Upload    : {:?} Mbps (sustained p50={:?}, CV={:?}%, {:.1} MB in {:?}ms)\n  Latency   : idle p50={:?}ms | DL loaded={:?}ms (+{:?}ms bloat) | UL loaded={:?}ms (+{:?}ms bloat)\n  CF TCP L4 : DL rtt={:?}ms retrans={:?} cwnd={:?} | UL rtt={:?}ms retrans={:?} cwnd={:?}\n  Context   : Colo={:?} IPv={:?} | Contended={} (ext={:?} Mbps)",
                        s.status.to_uppercase(),
                        s.provider.as_deref().unwrap_or("Unknown"),
                        s.asn.as_deref().unwrap_or("?"),
                        s.dl_mbps,
                        s.dl_sustained_mbps,
                        s.dl_cv_pct,
                        s.dl_bytes.unwrap_or(0) as f64 / 1_048_576.0,
                        s.dl_duration_ms,
                        s.ul_mbps,
                        s.ul_sustained_mbps,
                        s.ul_cv_pct,
                        s.ul_bytes.unwrap_or(0) as f64 / 1_048_576.0,
                        s.ul_duration_ms,
                        s.idle_p50_ms,
                        s.dl_loaded_p50_ms,
                        s.dl_bloat_ms,
                        s.ul_loaded_p50_ms,
                        s.ul_bloat_ms,
                        s.dl_cfl4_rtt_ms,
                        s.dl_cfl4_retrans,
                        s.dl_cfl4_cwnd,
                        s.ul_cfl4_rtt_ms,
                        s.ul_cfl4_retrans,
                        s.ul_cfl4_cwnd,
                        s.colo,
                        s.ip_version,
                        s.contended,
                        s.external_mbps,
                    );
                }
            }
        }

        Commands::Export {
            kind,
            format,
            range,
        } => {
            let db = Database::open(&cfg.server.db_path)?;
            let since_ts = range_to_since_ts(Some(&range));
            match (kind.as_str(), format.as_str()) {
                ("speed", "csv") => {
                    let rows = db.query_speed_tests(since_ts, 100_000, None)?;
                    print!("{}", format_speed_csv(&rows));
                }
                ("speed", "json") => {
                    let rows = db.query_speed_tests(since_ts, 100_000, None)?;
                    println!("{}", serde_json::to_string_pretty(&rows)?);
                }
                ("fast", "csv") => {
                    let rows = db.query_fast_probes(since_ts, 200_000, None)?;
                    print!("{}", format_fast_csv(&rows));
                }
                ("fast", "json") => {
                    let rows = db.query_fast_probes(since_ts, 200_000, None)?;
                    println!("{}", serde_json::to_string_pretty(&rows)?);
                }
                _ => anyhow::bail!("invalid export combination: kind={kind}, format={format}"),
            }
        }

        Commands::Serve => {
            let db = Database::open(&cfg.server.db_path)?;
            let auth = AuthManager::new(
                db.clone(),
                cfg.server.admin_username.clone(),
                cfg.server.session_days,
            )?;

            // Optional first-boot password via env var
            if !auth.has_password()? {
                if let Ok(env_pw) = std::env::var("NETMON_ADMIN_PASSWORD")
                    && env_pw.len() >= 8
                {
                    auth.set_password(&env_pw)?;
                    info!("initialized admin password from NETMON_ADMIN_PASSWORD");
                } else {
                    warn!(
                        "No admin password set yet! Run `netmon set-password` before logging into the dashboard."
                    );
                }
            }

            let runner = MonitorRunner::new(cfg.clone(), db.clone());
            runner.clone().spawn_background_loops();

            let state = AppState {
                cfg: cfg.clone(),
                db,
                auth,
                runner,
            };

            let app = build_router(state);
            let addr: SocketAddr = cfg
                .server
                .bind
                .parse()
                .with_context(|| format!("invalid bind address '{}'", cfg.server.bind))?;
            let listener = tokio::net::TcpListener::bind(addr).await?;
            info!(
                "netmon listening on http://{addr} (public: {}, fast={}s, speed={}s)",
                cfg.server.public_url,
                cfg.schedule.fast_probe_interval_secs,
                cfg.schedule.speed_test_interval_secs
            );

            axum::serve(
                listener,
                app.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .await?;
        }
    }

    Ok(())
}
