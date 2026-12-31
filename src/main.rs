use axum::{
    Json, Router,
    extract::{Path, Query, State},
    http::StatusCode,
    routing::get,
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use std::net::SocketAddr;
use tower_http::cors::{Any, CorsLayer};

#[derive(Serialize)]
struct Health {
    status: &'static str,
    service: &'static str,
    version: &'static str,
}

#[derive(Serialize, sqlx::FromRow)]
struct Observation {
    id: i64,
    obs_id: String,
    filter: Option<String>,
    target_name: Option<String>,
    ra_center: Option<f64>,
    dec_center: Option<f64>,
    calib_level: Option<i32>,
    status: String,
    #[sqlx(rename = "source_count")]
    source_count: Option<i64>,
}

#[derive(Serialize, sqlx::FromRow)]
struct Source {
    id: i64,
    observation_id: i64,
    x_pixel: f64,
    y_pixel: f64,
    ra: Option<f64>,
    #[sqlx(rename = "dec_")]
    dec: Option<f64>,
    flux: Option<f64>,
    mag: Option<f64>,
    fwhm: Option<f64>,
    sharpness: Option<f64>,
    roundness: Option<f64>,
}

#[derive(Serialize, sqlx::FromRow)]
struct PipelineStats {
    total_observations: Option<i64>,
    processed: Option<i64>,
    total_sources: Option<i64>,
    total_anomalies: Option<i64>,
    pending_jobs: Option<i64>,
}

#[derive(Serialize, sqlx::FromRow)]
struct SystemMetric {
    timestamp: chrono::DateTime<chrono::Utc>,
    cpu_usage: f64,
    cpu_count: i32,
    memory_total: i64,
    memory_used: i64,
    memory_available: i64,
    swap_total: i64,
    swap_used: i64,
    disk_total: i64,
    disk_used: i64,
    disk_available: i64,
    load_1m: f64,
    load_5m: f64,
    load_15m: f64,
    uptime_seconds: i64,
    network_rx_bytes: i64,
    network_tx_bytes: i64,
    container_count: i32,
    containers_running: i32,
    hostname: String,
}

#[derive(Serialize)]
struct SystemResponse {
    current: Option<SystemMetric>,
    history: Vec<SystemMetricPoint>,
}

#[derive(Serialize, sqlx::FromRow)]
struct SystemMetricPoint {
    timestamp: chrono::DateTime<chrono::Utc>,
    cpu_usage: f64,
    memory_used: i64,
    memory_total: i64,
    disk_used: i64,
    disk_total: i64,
    load_1m: f64,
    network_rx_bytes: i64,
    network_tx_bytes: i64,
    container_count: i32,
    containers_running: i32,
}

#[derive(Serialize, sqlx::FromRow)]
struct AnomalyRow {
    id: i64,
    source_id: Option<i64>,
    observation_id: i64,
    anomaly_type: String,
    confidence: f64,
    description: Option<String>,
    status: String,
    created_at: chrono::DateTime<chrono::Utc>,
}

#[derive(Deserialize)]
struct Pagination {
    limit: Option<i64>,
    offset: Option<i64>,
}

type AppState = PgPool;

async fn health() -> Json<Health> {
    Json(Health {
        status: "ok",
        service: "romanecho-api",
        version: env!("CARGO_PKG_VERSION"),
    })
}

async fn list_observations(
    State(pool): State<AppState>,
    Query(page): Query<Pagination>,
) -> Result<Json<Vec<Observation>>, StatusCode> {
    let limit = page.limit.unwrap_or(50).min(200);
    let offset = page.offset.unwrap_or(0);

    let rows = sqlx::query_as::<_, Observation>(
        "SELECT o.id, o.obs_id, o.filter, o.target_name, o.ra_center, o.dec_center,
                o.calib_level, o.status,
                (SELECT count(*) FROM sources s WHERE s.observation_id = o.id) AS source_count
         FROM observations o
         ORDER BY o.created_at DESC
         LIMIT $1 OFFSET $2",
    )
    .bind(limit)
    .bind(offset)
    .fetch_all(&pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(rows))
}

async fn get_observation(
    State(pool): State<AppState>,
    Path(obs_id): Path<String>,
) -> Result<Json<Observation>, StatusCode> {
    let row = sqlx::query_as::<_, Observation>(
        "SELECT o.id, o.obs_id, o.filter, o.target_name, o.ra_center, o.dec_center,
                o.calib_level, o.status,
                (SELECT count(*) FROM sources s WHERE s.observation_id = o.id) AS source_count
         FROM observations o
         WHERE o.obs_id = $1",
    )
    .bind(&obs_id)
    .fetch_optional(&pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    match row {
        Some(obs) => Ok(Json(obs)),
        None => Err(StatusCode::NOT_FOUND),
    }
}

async fn list_sources(
    State(pool): State<AppState>,
    Path(obs_id): Path<String>,
    Query(page): Query<Pagination>,
) -> Result<Json<Vec<Source>>, StatusCode> {
    let limit = page.limit.unwrap_or(100).min(1000);
    let offset = page.offset.unwrap_or(0);

    let rows = sqlx::query_as::<_, Source>(
        "SELECT s.id, s.observation_id, s.x_pixel, s.y_pixel, s.ra, s.dec_,
                s.flux, s.mag, s.fwhm, s.sharpness, s.roundness
         FROM sources s
         JOIN observations o ON o.id = s.observation_id
         WHERE o.obs_id = $1
         ORDER BY s.flux DESC NULLS LAST
         LIMIT $2 OFFSET $3",
    )
    .bind(&obs_id)
    .bind(limit)
    .bind(offset)
    .fetch_all(&pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(rows))
}

async fn stats(State(pool): State<AppState>) -> Result<Json<PipelineStats>, StatusCode> {
    let row = sqlx::query_as::<_, PipelineStats>(
        "SELECT
            (SELECT count(*) FROM observations) AS total_observations,
            (SELECT count(*) FROM observations WHERE status IN ('processed', 'analyzed')) AS processed,
            (SELECT count(*) FROM sources) AS total_sources,
            (SELECT count(*) FROM anomalies) AS total_anomalies,
            (SELECT count(*) FROM jobs WHERE status IN ('queued', 'downloading', 'processing')) AS pending_jobs",
    )
    .fetch_one(&pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(row))
}

async fn system_metrics(
    State(pool): State<AppState>,
) -> Result<Json<SystemResponse>, StatusCode> {
    let current = sqlx::query_as::<_, SystemMetric>(
        "SELECT timestamp, cpu_usage, cpu_count,
                memory_total, memory_used, memory_available,
                swap_total, swap_used,
                disk_total, disk_used, disk_available,
                load_1m, load_5m, load_15m,
                uptime_seconds, network_rx_bytes, network_tx_bytes,
                container_count, containers_running, hostname
         FROM system_metrics ORDER BY timestamp DESC LIMIT 1",
    )
    .fetch_optional(&pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let history = sqlx::query_as::<_, SystemMetricPoint>(
        "SELECT timestamp, cpu_usage, memory_used, memory_total,
                disk_used, disk_total, load_1m,
                network_rx_bytes, network_tx_bytes,
                container_count, containers_running
         FROM system_metrics
         WHERE timestamp > now() - interval '6 hours'
         ORDER BY timestamp ASC",
    )
    .fetch_all(&pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(SystemResponse { current, history }))
}

async fn list_anomalies(
    State(pool): State<AppState>,
    Query(page): Query<Pagination>,
) -> Result<Json<Vec<AnomalyRow>>, StatusCode> {
    let limit = page.limit.unwrap_or(50).min(200);
    let offset = page.offset.unwrap_or(0);

    let rows = sqlx::query_as::<_, AnomalyRow>(
        "SELECT id, source_id, observation_id, anomaly_type,
                confidence, description, status, created_at
         FROM anomalies
         ORDER BY confidence DESC, created_at DESC
         LIMIT $1 OFFSET $2",
    )
    .bind(limit)
    .bind(offset)
    .fetch_all(&pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(rows))
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    let db_url = std::env::var("DATABASE_URL").unwrap_or_else(|_| {
        let host = std::env::var("DB_HOST").unwrap_or_else(|_| "localhost".into());
        let port = std::env::var("DB_PORT").unwrap_or_else(|_| "5432".into());
        let name = std::env::var("DB_NAME").unwrap_or_else(|_| "romanecho".into());
        let user = std::env::var("DB_USER").unwrap_or_else(|_| "romanecho".into());
        let pass = std::env::var("DB_PASSWORD").unwrap_or_default();
        format!("postgres://{user}:{pass}@{host}:{port}/{name}")
    });

    let pool = PgPoolOptions::new()
        .max_connections(10)
        .connect(&db_url)
        .await
        .expect("Failed to connect to database");

    tracing::info!("Connected to database");

    let cors = CorsLayer::new()
        .allow_origin([
            "https://romanecho.de".parse().unwrap(),
            "https://www.romanecho.de".parse().unwrap(),
            "http://localhost:5173".parse().unwrap(),
        ])
        .allow_methods(Any)
        .allow_headers(Any);

    let app = Router::new()
        .route("/v1/health", get(health))
        .route("/v1/stats", get(stats))
        .route("/v1/observations", get(list_observations))
        .route("/v1/observations/{obs_id}", get(get_observation))
        .route("/v1/observations/{obs_id}/sources", get(list_sources))
        .route("/v1/system", get(system_metrics))
        .route("/v1/anomalies", get(list_anomalies))
        .layer(cors)
        .with_state(pool);

    let addr = SocketAddr::from(([0, 0, 0, 0], 8080));
    tracing::info!("RomanEcho API listening on {addr}");

    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}
