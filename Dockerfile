# syntax=docker/dockerfile:1

# ---- Web build (fixed Node 24 + pnpm 11) ----
FROM node:24-bookworm-slim AS web
WORKDIR /src/web
RUN corepack enable
COPY web/package.json web/pnpm-lock.yaml web/pnpm-workspace.yaml ./
RUN pnpm install --frozen-lockfile
COPY web/ ./
RUN pnpm build

# ---- Go build (CGO for DuckDB, fixed Go 1.25) ----
FROM golang:1.25-bookworm AS gobuild
RUN apt-get update \
 && apt-get install -y --no-install-recommends gcc g++ libc6-dev ca-certificates \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
COPY --from=web /src/web/dist ./web/dist
ARG ADS_VERSION=0.1.0
ARG ADS_BUILD_COMMIT=dev
RUN CGO_ENABLED=1 go build -trimpath -tags embedweb \
    -ldflags "-s -w -X main.buildVersion=${ADS_VERSION} -X main.buildCommit=${ADS_BUILD_COMMIT}" \
    -o /out/ads ./cmd/ads

# ---- Runtime (lightweight Debian slim + CA certs + libstdc++ for DuckDB static bindings) ----
FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates tzdata libstdc++6 \
 && rm -rf /var/lib/apt/lists/* \
 && useradd --system --uid 10001 --home-dir /data --shell /usr/sbin/nologin ads \
 && mkdir -p /data \
 && chown -R ads:ads /data
COPY --from=gobuild /out/ads /usr/local/bin/ads
USER ads
ENV ADS_ADDR=:8080 \
    ADS_DATA_DIR=/data \
    ADS_MAX_UPLOAD_MB=20
VOLUME ["/data"]
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/ads"]
