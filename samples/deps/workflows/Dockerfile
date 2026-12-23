FROM golang:1.25-bookworm AS build
WORKDIR /src
COPY go.mod go.sum* ./
RUN go mod download
COPY main.go ./
RUN CGO_ENABLED=0 go build -o /out/workflows-sample .

FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates coreutils procps \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /work
COPY --from=build /out/workflows-sample /usr/local/bin/workflows-sample
COPY run.sh /work/run.sh
ENTRYPOINT ["bash", "/work/run.sh"]
