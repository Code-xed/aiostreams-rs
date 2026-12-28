# Uses the prebuilt GHCR image so VPS/PaaS deploy platforms do not compile Node/Rust from source.
# CI builds the full image from source via docker/Dockerfile.build.
FROM ghcr.io/code-xed/aiostreams-rs:latest
