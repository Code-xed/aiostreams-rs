mod auth_middleware;
mod clients_api;
mod jellyfin;
mod logging;
mod party;
mod routes;
mod state;
mod webdav;

use axum::extract::{OriginalUri, Path, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::get;
use axum::{Json, Router};
use chrono::Utc;
use std::net::SocketAddr;
use std::path::PathBuf;
use tower_http::compression::CompressionLayer;
use tower_http::cors::CorsLayer;
use tower_http::services::ServeDir;
use tower_http::trace::TraceLayer;
use tracing_subscriber::prelude::*;
use tracing_subscriber::{fmt, EnvFilter};

use aiostreams_core::constants::{AIOSTREAMS_VERSION, API_VERSION};
use aiostreams_core::{AioStreamResponse, Database, StremioTransformer, GLOBAL_CONFIG};

use crate::routes::stremio::serve_spa_or_fallback;
use crate::state::AppState;

fn detect_frontend_dir() -> Option<PathBuf> {
    let candidates = [
        GLOBAL_CONFIG.frontend_dir.as_deref().map(PathBuf::from),
        Some(PathBuf::from("./frontend/dist")),
        Some(PathBuf::from("/app/frontend/dist")),
    ];
    candidates
        .into_iter()
        .flatten()
        .find(|p| p.join("index.html").is_file())
}

async fn spa_page(State(state): State<AppState>) -> Response {
    serve_spa_or_fallback(state.frontend_dir.as_deref()).await
}

async fn dashboard_page(
    State(state): State<AppState>,
    uri: OriginalUri,
    headers: HeaderMap,
) -> Response {
    if let Err(resp) = auth_middleware::require_session_or_redirect(&headers, uri.path()) {
        return resp;
    }
    serve_spa_or_fallback(state.frontend_dir.as_deref()).await
}

async fn logo_handler(State(state): State<AppState>) -> Response {
    if let Some(ref dir) = state.frontend_dir {
        let filename = if GLOBAL_CONFIG.alternate_design {
            "logo_alt.png"
        } else {
            "logo.png"
        };
        let path = dir.join(filename);
        if let Ok(bytes) = tokio::fs::read(&path).await {
            return (
                StatusCode::OK,
                [
                    (header::CONTENT_TYPE, "image/png"),
                    (header::CACHE_CONTROL, "public, max-age=3600"),
                ],
                bytes,
            )
                .into_response();
        }
    }
    StatusCode::NOT_FOUND.into_response()
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cfg = match aiostreams_core::AppConfig::from_env() {
        Ok(c) => c,
        Err(e) => {
            eprintln!("Configuration error: {e}");
            std::process::exit(1);
        }
    };

    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(cfg.log_level.as_str()));
    if cfg.log_format == "json" {
        tracing_subscriber::registry()
            .with(filter)
            .with(fmt::layer().json())
            .with(logging::LogRingLayer)
            .init();
    } else {
        tracing_subscriber::registry()
            .with(filter)
            .with(fmt::layer())
            .with(logging::LogRingLayer)
            .init();
    }

    if cfg.secret_key_auto_generated {
        tracing::warn!(
            "SECRET_KEY was not provided; using auto-persisted key alongside {}. Set a 64-char hex SECRET_KEY in production.",
            cfg.sqlite_path()
        );
    }

    let db = Database::open(&cfg.sqlite_path())?;
    let http = reqwest::Client::builder()
        .user_agent(format!("AIOStreams-RS/{AIOSTREAMS_VERSION}"))
        .build()?;
    let frontend_dir = detect_frontend_dir();
    if let Some(ref dir) = frontend_dir {
        tracing::info!("Serving Web Frontend static assets from {}", dir.display());
    } else {
        tracing::info!("No FRONTEND_DIR found; serving fallback configure info HTML");
    }

    let state = AppState {
        db,
        http,
        started_at: Utc::now(),
        frontend_dir: frontend_dir.clone(),
    };

    if let Err(e) = state.db.sync_stream_bans().await {
        tracing::warn!("Failed to sync stream bans on startup: {e}");
    }
    aiostreams_core::media_info::MEDIA_INFO_PROBER
        .init_db(state.db.clone())
        .await;
    tokio::spawn(async {
        aiostreams_core::telemetry::SYSTEM_METRICS.record_sample();
        let boot_until = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
        loop {
            let delay = if tokio::time::Instant::now() < boot_until {
                std::time::Duration::from_millis(1250)
            } else {
                std::time::Duration::from_secs(5)
            };
            tokio::time::sleep(delay).await;
            aiostreams_core::telemetry::SYSTEM_METRICS.record_sample();
        }
    });

    let api_prefix = format!("/api/v{API_VERSION}");
    let mut app = Router::new()
        .route(
            "/",
            get(|state: State<AppState>| async move {
                if state.frontend_dir.is_some() {
                    serve_spa_or_fallback(state.frontend_dir.as_deref()).await
                } else {
                    Redirect::temporary("/stremio/configure").into_response()
                }
            }),
        )
        .route("/configure", get(|| async { Redirect::temporary("/stremio/configure") }))
        .route("/login", get(spa_page))
        .route("/login/", get(spa_page))
        .route("/splashscreen", get(spa_page))
        .route("/oauth/callback/gdrive", get(spa_page))
        .route("/party/join", get(spa_page))
        .route("/dashboard", get(dashboard_page))
        .route("/dashboard/", get(dashboard_page))
        .route("/dashboard/{*rest}", get(dashboard_page))
        .route("/logo.png", get(logo_handler))
        .nest(&api_prefix, routes::api::router())
        .nest("/stremio", routes::stremio::router())
        .nest("/chilllink", routes::chilllink::router())
        .nest("/builtins", routes::builtins::router())
        .nest("/blocklist", routes::extras::public_blocklist_router())
        .merge(routes::extras::webdav_router())
        .nest("/party", routes::extras::party_router())
        .nest("/jellyfin/p/{code}", jellyfin::router())
        .nest("/jellyfin/u/{alias}", jellyfin::router())
        .nest("/jellyfin/{uuid}/{encrypted_password}", jellyfin::router())
        .nest("/jellyfin", jellyfin::router())
        .nest("/seanime", routes::extras::seanime_router())
        .route(
            "/{config}/configure",
            get(|| async { Redirect::temporary("/stremio/configure") }),
        )
        .route(
            "/{config}/configure/",
            get(|| async { Redirect::temporary("/stremio/configure") }),
        )
        .route(
            "/{config}/stream/{media_type}/{id_json}",
            get(legacy_reconfigure_stream),
        );

    if let Some(ref dir) = frontend_dir {
        app = app
            .nest_service(
                "/assets",
                ServeDir::new(dir.join("assets")).precompressed_gzip(),
            )
            .fallback_service(
                ServeDir::new(dir).append_index_html_on_directories(false),
            );
    }

    let bg_state = state.clone();
    tokio::spawn(async move {
        background_scheduler(bg_state).await;
    });

    let app = app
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

async fn legacy_reconfigure_stream(
    Path((_config, _media_type, _id_json)): Path<(String, String, String)>,
) -> Json<AioStreamResponse> {
    Json(StremioTransformer::create_dynamic_error(
        "stream",
        "Legacy configuration URL detected. Please open AIOStreams Configure and reinstall your addon.",
    ))
}

async fn background_scheduler(state: AppState) {
    let mut tick: u64 = 0;
    let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        interval.tick().await;
        tick = tick.saturating_add(1);
        if tick == 1 {
            continue;
        }
        // Clean unkept un-protected library items older than 48 hours every 30 min
        if tick.is_multiple_of(30) {
            let _ = state.db.engine_library_prune_unkept(48 * 3600).await;
        }
        // Periodic *arr queue repair sweep & blocklist sync when configured
        if tick.is_multiple_of(15) {
            let _ = routes::dashboard::run_arr_repairs_once(&state).await;
            let _ = routes::dashboard::refresh_all_blocklist_sources(&state).await;
        }
    }
}

async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
    tracing::info!("Shutdown signal received, stopping server");
}
