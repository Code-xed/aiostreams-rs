# AIOStreams-RS Agent Guidelines

This repository is an independent Rust reimplementation of **AIOStreams v2.39.3** (`Viren070/AIOStreams`) paired with the upstream prebuilt React frontend and published to `ghcr.io/code-xed/aiostreams-rs:latest`.

## Workspace Layout
- `crates/aiostreams-core` — Core aggregation, filtering/dedup/sorting/formatting pipeline, crypto/auth, debrid stores, scrapers/builtins, metadata/posters, SQLite repositories (`db.rs`, `dashboard_store.rs`), and telemetry (`telemetry.rs`).
- `crates/aiostreams-server` — Axum 0.8 HTTP/SSE server (`main.rs`, `logging.rs`, `auth_middleware.rs`, `routes/{api,auth,dashboard,stremio,chilllink,builtins,extras}.rs`).
- Root `Dockerfile` — 1-stage `FROM ghcr.io/code-xed/aiostreams-rs:latest` kept minimal for PaaS small-container stage limits (do not add build stages here). Full multi-stage source build lives in `docker/Dockerfile.build`.

## Critical Invariants
1. **Remote CI Verification**: When running on an environment without a local Rust toolchain (e.g. Termux ARM64), verify all changes by pushing to GitHub and monitoring `Rust CI` (`cargo check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`, `cargo build --release`, and Docker smoke + GHCR publish).
2. **Upstream Parity First**: Always verify exact API request/response JSON shapes (`{ success, detail, data, error }`), status codes, cookie flags, and frontend expectations against `Viren070/AIOStreams` tag `v2.39.3` before modifying endpoints.
3. **Never Break Existing Env Semantics**: Empty env vars fall back to defaults cleanly; outer matching quotes are stripped; `SECRET_KEY` must stay strict 64-char hex when provided; cookie `Secure` flag derives from `x-forwarded-proto` / `x-forwarded-ssl` headers rather than `BASE_URL`.
