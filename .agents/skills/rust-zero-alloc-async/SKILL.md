---
name: rust-zero-alloc-async
description: >-
  Advanced Rust, Tokio, Axum 0.8, rusqlite, and Clippy -D warnings engineering patterns
  for this workspace. Activate whenever writing or refactoring Rust code in
  aiostreams-core or aiostreams-server to prevent lifetime, inference, streaming,
  and Clippy CI failures before pushing.
---

# Advanced Rust & Axum Patterns for AIOStreams-RS

Use this checklist before committing any Rust changes, especially when local compilation is unavailable and CI enforces `-D warnings`.

## 1. Axum 0.8 & `matchit` Routing Rules
- **Wildcard syntax**: Use `/{*rest}` (not `/*rest` or `/{*rest}`).
- **Trailing slashes**: `ServeDir` sets `.append_index_html_on_directories(false)`. `route("/dashboard/{*rest}", ...)` does **not** match `/dashboard/` — always register explicit trailing-slash routes when the SPA navigates there (e.g. `/dashboard`, `/dashboard/`, `/login`, `/login/`, `/configure/`).
- **Explicit error return types**: Handlers with early `Err(ServerError(...))` and no `Ok(...)` inference anchor MUST return `Result<Response, ServerError>` rather than `Result<impl IntoResponse, ServerError>` (avoids `E0283`).
- **Extractor struct visibility**: Any struct used inside `Json<T>` or `Query<T>` on a `pub async fn` handler MUST be `pub struct T` (avoids `private_interfaces` errors when mounted from another module).

## 2. Tokio, Streams & SSE
- Import `futures::StreamExt` at the top of the module (not inside individual handler bodies before `.chain()`).
- For `broadcast::Receiver` SSE streams, construct via `futures::stream::unfold((rx, mapper), |(mut rx, mut mapper)| ...)` and skip `RecvError::Lagged(_)`. Always wrap with `KeepAlive::new().interval(Duration::from_secs(15)).text("hb")`.
- For proxied byte streams (`Body::from_stream`):
  - Map upstream chunk errors with `std::io::Error::other(e.to_string())` (never `std::io::Error::new(ErrorKind::Other, ...)` — fails `clippy::io_other_error`).
  - Use an `Arc<DropGuard>` cloned/captured into the stream closure if cleanup/history persistence must run when the HTTP response closes or aborts. Never move a borrowed string without `.clone()` if used twice.
- Avoid blocking locks across `.await` points: wrap `std::sync::Mutex<Connection>` (`rusqlite`) inside `tokio::task::spawn_blocking` via `Database::run_db`.

## 3. `rusqlite` & Borrow Lifetimes
- Never return `stmt.query_map(...).collect()` directly as the tail expression of a block where `let mut stmt = ...` is local (`E0597`). Bind `let out: Vec<_> = stmt.query_map(...)...collect(); out` or call `stmt.query_map(...)` without storing `stmt` across block drop.

## 4. Clippy `-D warnings` Pre-Flight Scan
Before committing, scan modified `.rs` files for common CI lints:
- `a.checked_div(b)` instead of `if b > 0 { Some(a / b) } else { None }` (`clippy::manual_checked_division`)
- `total.div_ceil(limit)` instead of `(total + limit - 1) / limit` (`clippy::manual_div_ceil`)
- `.sort_by_key(|x| std::cmp::Reverse(x.field))` instead of `.sort_by(|a, b| b.field.cmp(&a.field))`
- Drop `&` on literals already typed `&str` (`&"foo"` fails `clippy::useless_borrows_in_formatting` / `clippy::needless_borrow`).
- Avoid redundant casts (`as u64` when already `u64`).
- Never leave unused router imports (`put`, `delete`, etc.) or unused `mut` bindings.

## 5. Validation
Run pre-push pattern check on changed crates:
`rg -n 'sort_by\(|ErrorKind::Other|&"|\+ .* - 1' crates/`
