FROM debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates curl python3 time \
 && rm -rf /var/lib/apt/lists/*
ARG TOOLBOX_VERSION=1.21.0
RUN curl -fsSL -o /usr/local/bin/toolbox \
    "https://storage.googleapis.com/mcp-toolbox-for-databases/v${TOOLBOX_VERSION}/linux/amd64/toolbox" \
 && chmod +x /usr/local/bin/toolbox
WORKDIR /work
COPY . /work
RUN python3 /work/seed_sqlite.py
ENTRYPOINT ["bash", "/work/run.sh"]
