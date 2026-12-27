mod routes;
mod state;

use axum::response::Redirect;
use axum::routing::get;
use axum::Router;
use chrono::Utc;
use std::net::SocketAddr;
use tower_http::compression::CompressionLayer;
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;
use tracing_subscriber::{fmt, EnvFilter};

use aiostreams_core::constants::{AIOSTREAMS_VERSION, API_VERSION};
use aiostreams_core::{Database, GLOBAL_CONFIG};

use crate::state::AppState;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(GLOBAL_CONFIG.log_level.as_str()));
    fmt().with_env_filter(filter).init();

    let db = Database::open(&GLOBAL_CONFIG.sqlite_path())?;
    let http = reqwest::Client::builder()
        .user_agent(format!("AIOStreams-RS/{AIOSTREAMS_VERSION}"))
        .build()?;

    let state = AppState {
        db,
        http,
        started_at: Utc::now(),
    };

    let api_prefix = format!("/api/v{API_VERSION}");
    let app = Router::new()
        .route("/", get(|| async { Redirect::temporary("/stremio/configure") }))
        .route("/configure", get(|| async { Redirect::temporary("/stremio/configure") }))
        .nest(&api_prefix, routes::api::router())
        .nest("/stremio", routes::stremio::router())
        .nest("/chilllink", routes::chilllink::router())
        .nest("/builtins", routes::builtins::router())
        .layer(CompressionLayer::new())
        .layer(CorsLayer::permissive())
        .layer(TraceLayer::new_for_http())
        .with_state(state);

    let addr = SocketAddr::from(([0, 0, 0, 0], GLOBAL_CONFIG.port));
    tracing::info!(
        "AIOStreams-RS v{AIOSTREAMS_VERSION} listening on http://{addr} (baseUrl={})",
        GLOBAL_CONFIG.base_url
    );

    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    Ok(())
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    tracing::info!("Shutdown signal received, stopping server");
}
