# syntax=docker/dockerfile:1

ARG UPSTREAM_REF=v2.39.3

# Stage 1: Build official AIOStreams Web Frontend (React / Rsbuild) from pinned release tag
FROM node:24-slim AS frontend-builder
ARG UPSTREAM_REF
WORKDIR /ui
ENV PNPM_HOME="/pnpm"
ENV PATH="$PNPM_HOME:$PATH"

RUN apt-get update \
  && apt-get install -y --no-install-recommends git ca-certificates python3 make g++ \
  && rm -rf /var/lib/apt/lists/* \
  && git clone --depth 1 --branch "${UPSTREAM_REF}" https://github.com/Viren070/AIOStreams.git . \
  && corepack enable \
  && pnpm install --frozen-lockfile \
  && pnpm -F crypto run build \
  && pnpm -F core run build \
  && pnpm -F frontend run build

# Stage 2: Compile stripped Rust server binary
FROM rust:1-slim-bookworm AS rust-builder
WORKDIR /build
ENV CARGO_PROFILE_RELEASE_LTO=thin \
  CARGO_PROFILE_RELEASE_STRIP=symbols

COPY Cargo.toml ./
COPY crates ./crates

RUN cargo build --release --bin aiostreams-server \
  && strip /build/target/release/aiostreams-server

# Stage 3: Minimal production runtime (~85 MB)
FROM debian:bookworm-slim AS runtime

LABEL org.opencontainers.image.title="AIOStreams-RS" \
      org.opencontainers.image.description="Independent Rust backend reimplementation of AIOStreams v2.39.3 paired with the official React frontend"

RUN apt-get update \
  && apt-get install -y --no-install-recommends ca-certificates \
  && rm -rf /var/lib/apt/lists/* \
  && mkdir -p /app/data /app/frontend/dist

WORKDIR /app

COPY --from=rust-builder /build/target/release/aiostreams-server /usr/local/bin/aiostreams-server
COPY --from=frontend-builder /ui/packages/frontend/dist /app/frontend/dist

ENV PORT=3000 \
    DATABASE_URI=sqlite:///app/data/aiostreams.db \
    FRONTEND_DIR=/app/frontend/dist \
    LOG_LEVEL=info \
    LOG_FORMAT=text

VOLUME ["/app/data"]
EXPOSE 3000

CMD ["/usr/local/bin/aiostreams-server"]
