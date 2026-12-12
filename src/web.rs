use crate::auth::{AuthManager, SESSION_COOKIE_NAME, extract_cookie};
use crate::config::Config;
use crate::db::{Database, FastProbeRecord, SpeedTestRecord};
use crate::scheduler::MonitorRunner;
use axum::extract::{ConnectInfo, Form, Query, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::sync::Arc;
use tower_http::trace::TraceLayer;

const INDEX_HTML: &str = include_str!("../web/index.html");
const LOGIN_HTML: &str = include_str!("../web/login.html");

#[derive(Clone)]
pub struct AppState {
    pub cfg: Arc<Config>,
    pub db: Database,
    pub auth: AuthManager,
    pub runner: MonitorRunner,
}

#[derive(Deserialize)]
pub struct RangeQuery {
    pub range: Option<String>,
    pub provider: Option<String>,
}

#[derive(Deserialize)]
struct LoginForm {
    username: String,
    password: String,
}

#[derive(Serialize)]
struct ConfigMeta {
    public_url: String,
    fast_probe_interval_secs: u64,
    speed_test_interval_secs: u64,
    admin_username: String,
}

pub fn build_router(state: AppState) -> Router {
    let protected_api = Router::new()
        .route("/api/overview", get(api_overview))
        .route("/api/run/speed", post(api_run_speed))
        .route("/api/run/fast", post(api_run_fast))
        .route("/api/export/speed.csv", get(api_export_speed_csv))
        .route("/api/export/speed.json", get(api_export_speed_json))
        .route("/api/export/fast.csv", get(api_export_fast_csv))
        .route("/", get(dashboard_page))
        .layer(middleware::from_fn_with_state(state.clone(), require_auth));

    Router::new()
        .route("/health", get(health))
        .route("/login", get(login_page).post(login_submit))
        .route("/logout", post(logout))
        .merge(protected_api)
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

async fn health() -> impl IntoResponse {
    Json(serde_json::json!({ "ok": true, "service": "netmon" }))
}

fn is_authenticated(auth: &AuthManager, headers: &HeaderMap) -> bool {
    let Some(cookie_hdr) = headers.get(header::COOKIE).and_then(|v| v.to_str().ok()) else {
        return false;
    };
    let Some(token) = extract_cookie(cookie_hdr, SESSION_COOKIE_NAME) else {
        return false;
    };
    auth.validate_session_token(&token)
}

async fn require_auth(State(state): State<AppState>, req: Request, next: Next) -> Response {
    if is_authenticated(&state.auth, req.headers()) {
        return next.run(req).await;
    }
    if req.uri().path().starts_with("/api/") {
        return (
            StatusCode::UNAUTHORIZED,
            Json(serde_json::json!({ "error": "unauthorized" })),
        )
            .into_response();
    }
    Redirect::to("/login").into_response()
}

async fn login_page(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if is_authenticated(&state.auth, &headers) {
        return Redirect::to("/").into_response();
    }
    let has_pw = state.auth.has_password().unwrap_or(false);
    let html = if has_pw {
        LOGIN_HTML.replace("{{BANNER}}", "")
    } else {
        LOGIN_HTML.replace(
            "{{BANNER}}",
            "<div class=\"err\">No admin password configured yet. Run <code>netmon set-password</code> on the host MacBook.</div>",
        )
    };
    Html(html).into_response()
}

fn client_ip_from_headers(headers: &HeaderMap, peer: SocketAddr) -> String {
    if let Some(cf_ip) = headers
        .get("cf-connecting-ip")
        .and_then(|v| v.to_str().ok())
    {
        return cf_ip.trim().to_string();
    }
    if let Some(xff) = headers.get("x-forwarded-for").and_then(|v| v.to_str().ok())
        && let Some(first) = xff.split(',').next()
    {
        return first.trim().to_string();
    }
    peer.ip().to_string()
}

fn should_set_secure_cookie(cfg: &Config, headers: &HeaderMap) -> bool {
    if cfg.server.cookie_secure {
        return true;
    }
    headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|p| p.eq_ignore_ascii_case("https"))
}

async fn login_submit(
    State(state): State<AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Form(form): Form<LoginForm>,
) -> Response {
    let ip = client_ip_from_headers(&headers, peer);
    if state.auth.is_rate_limited(&ip) {
        let html = LOGIN_HTML.replace(
            "{{BANNER}}",
            "<div class=\"err\">Too many failed attempts. Try again in 5 minutes.</div>",
        );
        return (StatusCode::TOO_MANY_REQUESTS, Html(html)).into_response();
    }

    let ok = state
        .auth
        .verify_credentials(form.username.trim(), &form.password)
        .unwrap_or(false);

    if !ok {
        state.auth.record_failed_attempt(&ip);
        let html = LOGIN_HTML.replace(
            "{{BANNER}}",
            "<div class=\"err\">Invalid username or password.</div>",
        );
        return (StatusCode::UNAUTHORIZED, Html(html)).into_response();
    }

    state.auth.clear_failed_attempts(&ip);
    let token = state.auth.create_session_token();
    let max_age = state.auth.session_max_age_secs();
    let secure_attr = if should_set_secure_cookie(&state.cfg, &headers) {
        "; Secure"
    } else {
        ""
    };
    let cookie = format!(
        "{SESSION_COOKIE_NAME}={token}; HttpOnly; SameSite=Lax; Path=/; Max-Age={max_age}{secure_attr}"
    );

    let mut resp = Redirect::to("/").into_response();
    if let Ok(val) = HeaderValue::from_str(&cookie) {
        resp.headers_mut().insert(header::SET_COOKIE, val);
    }
    resp
}

async fn logout(State(state): State<AppState>, headers: HeaderMap) -> Response {
    let secure_attr = if should_set_secure_cookie(&state.cfg, &headers) {
        "; Secure"
    } else {
        ""
    };
    let cookie =
        format!("{SESSION_COOKIE_NAME}=; HttpOnly; SameSite=Lax; Path=/; Max-Age=0{secure_attr}");
    let mut resp = Redirect::to("/login").into_response();
    if let Ok(val) = HeaderValue::from_str(&cookie) {
        resp.headers_mut().insert(header::SET_COOKIE, val);
    }
    resp
}

async fn dashboard_page() -> Html<&'static str> {
    Html(INDEX_HTML)
}

pub fn range_to_since_ts(range: Option<&str>) -> i64 {
    let now = Utc::now().timestamp();
    match range.unwrap_or("24h") {
        "6h" => now - 6 * 3600,
        "24h" => now - 24 * 3600,
        "7d" => now - 7 * 86_400,
        "30d" => now - 30 * 86_400,
        "all" => 0,
        _ => now - 24 * 3600,
    }
}

fn normalize_provider_filter(p: Option<&str>) -> Option<&str> {
    match p {
        Some(s) if !s.trim().is_empty() && !s.eq_ignore_ascii_case("all") => Some(s.trim()),
        _ => None,
    }
}

async fn api_overview(
    State(state): State<AppState>,
    Query(q): Query<RangeQuery>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let since_ts = range_to_since_ts(q.range.as_deref());
    let prov = normalize_provider_filter(q.provider.as_deref());

    let summary = state
        .db
        .query_summary(since_ts, prov)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let mut fast_probes = state
        .db
        .query_fast_probes(since_ts, 2000, prov)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let mut speed_tests = state
        .db
        .query_speed_tests(since_ts, 500, prov)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let events = state
        .db
        .query_events(since_ts, 100)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let providers = state
        .db
        .list_providers()
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let provider_comparisons = state
        .db
        .query_provider_comparisons(since_ts)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let latest_fast = fast_probes.first().cloned();
    let latest_speed = speed_tests.first().cloned();

    // Reverse time-series for left-to-right charting
    fast_probes.reverse();
    speed_tests.reverse();

    let meta = ConfigMeta {
        public_url: state.cfg.server.public_url.clone(),
        fast_probe_interval_secs: state.cfg.schedule.fast_probe_interval_secs,
        speed_test_interval_secs: state.cfg.schedule.speed_test_interval_secs,
        admin_username: state.auth.admin_username().to_string(),
    };

    Ok(Json(serde_json::json!({
        "summary": summary,
        "latest_fast": latest_fast,
        "latest_speed": latest_speed,
        "speed_test_running": state.runner.is_speed_test_running(),
        "fast_probes": fast_probes,
        "speed_tests": speed_tests,
        "events": events,
        "providers": providers,
        "provider_comparisons": provider_comparisons,
        "meta": meta,
    })))
}

async fn api_run_speed(State(state): State<AppState>) -> impl IntoResponse {
    if state.runner.is_speed_test_running() {
        return (
            StatusCode::CONFLICT,
            Json(serde_json::json!({ "status": "already_running" })),
        );
    }
    let runner = state.runner.clone();
    tokio::spawn(async move {
        let _ = runner.try_execute_speed_test("manual").await;
    });
    (
        StatusCode::ACCEPTED,
        Json(serde_json::json!({ "status": "started" })),
    )
}

async fn api_run_fast(State(state): State<AppState>) -> Json<FastProbeRecord> {
    let rec = state.runner.execute_fast_probe().await;
    Json(rec)
}

pub fn format_speed_csv(rows: &[SpeedTestRecord]) -> String {
    let mut out = String::from(
        "id,ts,provider,asn,trigger,status,dl_mbps,dl_sustained_mbps,dl_cv_pct,dl_bytes,dl_duration_ms,ul_mbps,ul_sustained_mbps,ul_cv_pct,ul_bytes,ul_duration_ms,idle_p50_ms,idle_p95_ms,dl_loaded_p50_ms,dl_bloat_ms,ul_loaded_p50_ms,ul_bloat_ms,gw_loaded_p50_ms,dl_cfl4_rtt_ms,dl_cfl4_retrans,ul_cfl4_rtt_ms,ul_cfl4_retrans,colo,ip_version,interface_kind,contended,external_mbps\n",
    );
    for r in rows {
        let f = |v: Option<f64>| v.map(|x| format!("{x:.2}")).unwrap_or_default();
        let i = |v: Option<i64>| v.map(|x| x.to_string()).unwrap_or_default();
        let s = |v: &Option<String>| v.clone().unwrap_or_default().replace(',', ";");
        out.push_str(&format!(
            "{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}\n",
            r.id,
            r.ts,
            s(&r.provider),
            s(&r.asn),
            r.trigger,
            r.status,
            f(r.dl_mbps),
            f(r.dl_sustained_mbps),
            f(r.dl_cv_pct),
            i(r.dl_bytes),
            i(r.dl_duration_ms),
            f(r.ul_mbps),
            f(r.ul_sustained_mbps),
            f(r.ul_cv_pct),
            i(r.ul_bytes),
            i(r.ul_duration_ms),
            f(r.idle_p50_ms),
            f(r.idle_p95_ms),
            f(r.dl_loaded_p50_ms),
            f(r.dl_bloat_ms),
            f(r.ul_loaded_p50_ms),
            f(r.ul_bloat_ms),
            f(r.gw_loaded_p50_ms),
            f(r.dl_cfl4_rtt_ms),
            i(r.dl_cfl4_retrans),
            f(r.ul_cfl4_rtt_ms),
            i(r.ul_cfl4_retrans),
            s(&r.colo),
            s(&r.ip_version),
            s(&r.interface_kind),
            r.contended,
            f(r.external_mbps),
        ));
    }
    out
}

pub fn format_fast_csv(rows: &[FastProbeRecord]) -> String {
    let mut out = String::from(
        "id,ts,provider,asn,status,interface_name,interface_kind,gateway_ip,gw_p50_ms,gw_p95_ms,gw_loss_pct,target1,t1_p50_ms,t1_p95_ms,t1_p99_ms,t1_jitter_ms,t1_loss_pct,target2,t2_p50_ms,t2_loss_pct,dns_ms,http_ttfb_ms,http_adj_ms,cf_colo,ip_version\n",
    );
    for r in rows {
        let f = |v: Option<f64>| v.map(|x| format!("{x:.2}")).unwrap_or_default();
        let s = |v: &Option<String>| v.clone().unwrap_or_default().replace(',', ";");
        out.push_str(&format!(
            "{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}\n",
            r.id,
            r.ts,
            s(&r.provider),
            s(&r.asn),
            r.status,
            s(&r.interface_name),
            s(&r.interface_kind),
            s(&r.gateway_ip),
            f(r.gw_p50_ms),
            f(r.gw_p95_ms),
            f(r.gw_loss_pct),
            r.target1_host,
            f(r.t1_p50_ms),
            f(r.t1_p95_ms),
            f(r.t1_p99_ms),
            f(r.t1_jitter_ms),
            f(r.t1_loss_pct),
            s(&r.target2_host),
            f(r.t2_p50_ms),
            f(r.t2_loss_pct),
            f(r.dns_ms),
            f(r.http_ttfb_ms),
            f(r.http_adj_ms),
            s(&r.cf_colo),
            s(&r.ip_version),
        ));
    }
    out
}

async fn api_export_speed_csv(
    State(state): State<AppState>,
    Query(q): Query<RangeQuery>,
) -> Result<Response, (StatusCode, String)> {
    let since_ts = range_to_since_ts(q.range.as_deref());
    let prov = normalize_provider_filter(q.provider.as_deref());
    let rows = state
        .db
        .query_speed_tests(since_ts, 10_000, prov)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let csv = format_speed_csv(&rows);
    Ok((
        [
            (header::CONTENT_TYPE, "text/csv; charset=utf-8"),
            (
                header::CONTENT_DISPOSITION,
                "attachment; filename=\"netmon-speed-tests.csv\"",
            ),
        ],
        csv,
    )
        .into_response())
}

async fn api_export_speed_json(
    State(state): State<AppState>,
    Query(q): Query<RangeQuery>,
) -> Result<Response, (StatusCode, String)> {
    let since_ts = range_to_since_ts(q.range.as_deref());
    let prov = normalize_provider_filter(q.provider.as_deref());
    let rows = state
        .db
        .query_speed_tests(since_ts, 10_000, prov)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let json = serde_json::to_string_pretty(&rows)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    Ok((
        [
            (header::CONTENT_TYPE, "application/json; charset=utf-8"),
            (
                header::CONTENT_DISPOSITION,
                "attachment; filename=\"netmon-speed-tests.json\"",
            ),
        ],
        json,
    )
        .into_response())
}

async fn api_export_fast_csv(
    State(state): State<AppState>,
    Query(q): Query<RangeQuery>,
) -> Result<Response, (StatusCode, String)> {
    let since_ts = range_to_since_ts(q.range.as_deref());
    let prov = normalize_provider_filter(q.provider.as_deref());
    let rows = state
        .db
        .query_fast_probes(since_ts, 50_000, prov)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let csv = format_fast_csv(&rows);
    Ok((
        [
            (header::CONTENT_TYPE, "text/csv; charset=utf-8"),
            (
                header::CONTENT_DISPOSITION,
                "attachment; filename=\"netmon-fast-probes.csv\"",
            ),
        ],
        csv,
    )
        .into_response())
}
