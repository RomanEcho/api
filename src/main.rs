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
            (SELECT count(*) FROM observations WHERE status = 'processed') AS processed,
            (SELECT count(*) FROM sources) AS total_sources,
            (SELECT count(*) FROM anomalies) AS total_anomalies,
            (SELECT count(*) FROM jobs WHERE status IN ('queued', 'downloading', 'processing')) AS pending_jobs",
    )
    .fetch_one(&pool)
    .await
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    Ok(Json(row))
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
        .layer(cors)
        .with_state(pool);

    let addr = SocketAddr::from(([0, 0, 0, 0], 8080));
    tracing::info!("RomanEcho API listening on {addr}");

    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    axum::serve(listener, app).await.unwrap();
}
