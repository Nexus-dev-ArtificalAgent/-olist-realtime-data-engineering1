# syntax=docker/dockerfile:1

# ============================================================
# Stage 1: Build MinIO from official source
# ============================================================
FROM golang:1.24.2-bookworm AS builder

ARG MINIO_VERSION=RELEASE.2025-04-22T22-12-26Z

ENV CGO_ENABLED=0 \
    GOTOOLCHAIN=local

WORKDIR /build

# Download the pinned MinIO source release
RUN git clone \
    --depth 1 \
    --branch "${MINIO_VERSION}" \
    https://github.com/minio/minio.git .

# Download and verify Go dependencies
RUN go mod download && go mod verify

# Compile MinIO with upstream version metadata
RUN go build \
    -tags kqueue \
    -trimpath \
    -ldflags "$(go run buildscripts/gen-ldflags.go)" \
    -o /out/minio .

# Verify the compiled binary
RUN /out/minio --version

# ============================================================
# Stage 2: Runtime image
# ============================================================
FROM debian:bookworm-slim AS runtime

ARG MINIO_VERSION=RELEASE.2025-04-22T22-12-26Z

LABEL org.opencontainers.image.title="Olist MinIO" \
      org.opencontainers.image.description="MinIO Community Edition for Olist Lambda Architecture" \
      org.opencontainers.image.version="${MINIO_VERSION}" \
      org.opencontainers.image.source="https://github.com/minio/minio" \
      org.opencontainers.image.licenses="AGPL-3.0-only"

# Install runtime dependencies
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
    && rm -rf /var/lib/apt/lists/*

# Create a non-root runtime user
RUN groupadd --gid 10001 minio \
    && useradd --uid 10001 --gid 10001 \
        --create-home --shell /usr/sbin/nologin minio \
    && mkdir -p /data \
    && chown -R minio:minio /data /home/minio

# Copy compiled binary and upstream license
COPY --from=builder /out/minio /usr/local/bin/minio
COPY --from=builder /build/LICENSE /usr/share/doc/minio/LICENSE

ENV HOME=/home/minio

WORKDIR /home/minio

USER 10001:10001

EXPOSE 9000 9001

VOLUME ["/data"]

HEALTHCHECK --interval=10s --timeout=5s --start-period=30s --retries=5 \
    CMD curl -fsS http://localhost:9000/minio/health/live || exit 1

ENTRYPOINT ["/usr/local/bin/minio"]

CMD ["server", "/data", "--console-address", ":9001"]