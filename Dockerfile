# syntax=docker/dockerfile:1

# ---- Web build (fixed Node 24 + pnpm 11) ----
FROM node:24-bookworm-slim AS web
WORKDIR /src/web
RUN corepack enable
COPY web/package.json web/pnpm-lock.yaml web/pnpm-workspace.yaml ./
RUN pnpm install --frozen-lockfile
COPY web/index.html web/tsconfig.json web/vite.config.ts ./
COPY web/src ./src
RUN pnpm build

# ---- Go build (CGO for DuckDB, fixed Go 1.25) ----
FROM golang:1.25-bookworm AS gobuild
RUN apt-get update \
 && apt-get install -y --no-install-recommends gcc g++ libc6-dev ca-certificates \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY go.mod go.sum ./
# Resolve only the target platform's dependencies during go build.
COPY cmd ./cmd
COPY internal ./internal
COPY web/*.go ./web/
COPY --from=web /src/web/dist ./web/dist
ARG ADS_VERSION=0.1.0
ARG ADS_BUILD_COMMIT=dev
RUN --mount=type=cache,id=ads-go-build,target=/root/.cache/go-build \
    --mount=type=cache,id=ads-go-mod,target=/go/pkg/mod \
    CGO_ENABLED=1 go build -mod=readonly -trimpath -tags embedweb \
    -ldflags "-s -w -X main.buildVersion=${ADS_VERSION} -X main.buildCommit=${ADS_BUILD_COMMIT}" \
    -o /out/ads ./cmd/ads

# ---- Runtime (lightweight Debian slim + CA certs + libstdc++ for DuckDB static bindings) ----
FROM debian:bookworm-slim
COPY requirements-runtime.txt /tmp/requirements-runtime.txt
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates tzdata libstdc++6 python3 python3-venv \
 && rm -rf /var/lib/apt/lists/* \
 && python3 -m venv /opt/ads-venv \
 && /opt/ads-venv/bin/pip install --no-cache-dir --default-timeout=180 --retries=5 -r /tmp/requirements-runtime.txt \
 && rm -f /tmp/requirements-runtime.txt \
 && mkdir -p /opt/ads-duckdb-ext \
 && /opt/ads-venv/bin/python3 -c "import duckdb; c=duckdb.connect(config={'extension_directory':'/opt/ads-duckdb-ext'}); c.execute('INSTALL ducklake'); c.execute('INSTALL sqlite'); c.execute('LOAD ducklake'); c.execute('LOAD sqlite'); c.close()" \
 && chmod -R a+rX /opt/ads-duckdb-ext \
 && useradd --system --uid 10001 --home-dir /data --shell /usr/sbin/nologin ads \
 && mkdir -p /data \
 && chown -R ads:ads /data /opt/ads-duckdb-ext
COPY --from=gobuild /out/ads /usr/local/bin/ads
USER ads
ENV PATH=/opt/ads-venv/bin:$PATH \
    ADS_ADDR=:8080 \
    ADS_DATA_DIR=/data \
    ADS_MAX_UPLOAD_MB=20 \
    ADS_MAX_CONCURRENT_RUNS=2 \
    ADS_RUN_HISTORY_LIMIT=500 \
    ADS_DBT_BIN=/opt/ads-venv/bin/dbt \
    ADS_PYTHON_BIN=/opt/ads-venv/bin/python3 \
    ADS_DUCKDB_EXTENSION_DIR=/opt/ads-duckdb-ext
VOLUME ["/data"]
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/ads"]
