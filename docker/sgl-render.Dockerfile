# sglang-render, the engine-free render sidecar (rust/sglang-render).
#
# Build from the repo root, natively on each platform's runner, as
# .github/workflows/_sgl-router-docker.yml builds the router:
#   docker build -f docker/sgl-render.Dockerfile -t sglang-render:dev .
#
# Run with the model mounted read-only and the socket on a volume the caller
# shares. The socket is created 0660 and owned by 65532:65532, so the caller
# needs that uid or gid (a pod's fsGroup, say):
#   docker run --rm -v /models/qwen3:/models/qwen3:ro -v render:/run/sglang-render \
#       sglang-render:dev --uds /run/sglang-render/render.sock --model-path /models/qwen3

ARG RUST_VERSION=1.92
ARG DEBIAN_VERSION=bookworm
ARG RUNTIME_BASE_IMAGE=gcr.io/distroless/cc-debian12:nonroot

FROM rust:${RUST_VERSION}-${DEBIAN_VERSION} AS chef
RUN cargo install cargo-chef --locked --version ^0.1
WORKDIR /work/rust

# The recipe depends only on the workspace manifests and lockfile, so a source
# change reuses the cooked dependencies below.
FROM chef AS planner
COPY rust/ ./
RUN cargo chef prepare --recipe-path recipe.json

FROM chef AS builder
# pcre2-sys links the system libpcre2 when pkg-config finds one, as it does in
# the rust image, and the runtime image has none.
ENV PCRE2_SYS_STATIC=1
COPY --from=planner /work/rust/recipe.json recipe.json
RUN cargo chef cook --locked --release --package sglang-render --recipe-path recipe.json
COPY rust/ ./
RUN cargo build --locked --release --package sglang-render --bin sglang-render

FROM ${RUNTIME_BASE_IMAGE}
COPY --from=builder /work/rust/target/release/sglang-render /usr/local/bin/sglang-render
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/sglang-render"]
