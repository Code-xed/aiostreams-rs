# AIOStreams-RS

An independent Rust reimplementation of [AIOStreams](https://github.com/Viren070/AIOStreams) targeting stable release **v2.39.3**, bundled with the official React configuration frontend via a minimal GHCR container image (`ghcr.io/code-xed/aiostreams-rs:latest`).

## VPS Quick Deploy (Prebuilt GHCR Image — No Build Needed)

[compose.yaml](compose.yaml) pulls directly from `ghcr.io/code-xed/aiostreams-rs:latest` (`linux/amd64`, public package):

```bash
git clone https://github.com/Code-xed/aiostreams-rs.git && cd aiostreams-rs
cp .env.sample .env
# Edit .env and set BASE_URL=https://your-domain.com and SECRET_KEY=$(openssl rand -hex 32)
docker compose pull && docker compose up -d
```

Then open `http://localhost:3000/stremio/configure` (or your `BASE_URL`).

## Architecture

This repository is structured as a Rust Cargo workspace mirroring AIOStreams's core/server split:

- [`crates/aiostreams-core`](crates/aiostreams-core) — Core library implementing:
  - **Configuration & Crypto**: Environment bootstrap, AES-256-CBC + zlib-deflate config encryption/decryption (wire-compatible `{i, e, t: "a"}` envelope), bcrypt password hashing, PBKDF2-HMAC-SHA512 key derivation, and `IdParser` (IMDb, TMDB, TVDB, MAL, Kitsu, AniList, AniDB, Simkl, etc.).
  - **Storage & Caching**: SQLite-backed persistence (`rusqlite` bundled) with schema migrations (`users`, `aliases`, `templates`, `cache_entries`, `config_sessions`) plus bounded TTL-aware `DashMap` in-memory/SQL cache.
  - **Parsers & Stream Expression Language (SEL)**:
    - `FileParser` / `TitleParser`: extracts resolution, quality, encode, HDR/DV visual tags, audio tags/channels, languages, release group, seasons/episodes, season-pack flags, and editions.
    - `StreamParser`: parses raw Stremio addon streams (`debrid`, `p2p`, `usenet`, `stremio-usenet`, `archive`, `http`, `youtube`, `external`, `live`, `info`, `error`).
    - `StreamExpression` (SEL): lexer, recursive-descent AST parser, and evaluator supporting arithmetic, comparisons, logical/ternary operators, stream selectors (`cached`, `uncached`, `resolution`, `quality`, `encode`, `size`, `seeders`, `age`, `service`, `addon`, etc.), math functions, and health checks.
  - **Formatter Engine**: AST template parser and renderer supporting `{field}`, `{?optional group?}`, `{field::modifier::comparator["true"||"false"]}`, `{tools.newLine}`, `{tools.removeLine}`, and all 8 built-in formatters (`gdrive`, `lightgdrive`, `minimalisticgdrive`, `torrentio`, `torbox`, `prism`, `tamtaro`, `custom`).
  - **Stream Pipeline**: Concurrent `StreamFetcher` (including dynamic/grouped fetching), `StreamFilterer`, `StreamDeduplicator` (DSU/Union-Find with `filename`, `infoHash`, `smartDetect`, tiebreakers, and metadata merging), `StreamPrecomputer`, `StreamSorter` (all 25 sort keys + cached/uncached split sorting), `StreamLimiter` (independent & conjunctive modes), and `Proxifier`.
  - **Presets, Debrid, Proxy & Builtins**: Preset registry (Torrentio, Comet, MediaFusion, Jackettio, StremThru, Knaben, EZTV, Prowlarr, Torznab, Newznab, SeaDex, Easynews, etc.), debrid adapters (Real-Debrid, AllDebrid, Premiumize, Debrid-Link, TorBox, StremThru, EasyDebrid, NzbDAV/Altmount), and proxy providers (`builtin`, `stremthru`, `mediaflow`).
- [`crates/aiostreams-server`](crates/aiostreams-server) — Axum HTTP server exposing:
  - `/stremio/*` & `/stremio/{uuid}/{encryptedPassword}/*` (`manifest.json`, `configure`, `stream`, `catalog`, `meta`, `subtitles`, `addon_catalog`, `/stremio/u/{alias}/*`)
  - `/chilllink/{uuid}/{encryptedPassword}/*`
  - `/api/v1/*` (`health`, `status`, `user`, `format`, `proxy`, `templates`, `catalogs`, `debrid`, `search`)
  - `/builtins/*` (gated by `X-AIOStreams-Internal-Secret`)

## CI Verification

Built and tested via GitHub Actions (`.github/workflows/ci.yml`): `cargo fmt --check`, `cargo check`, `cargo clippy`, `cargo test`, and `cargo build --release`.
