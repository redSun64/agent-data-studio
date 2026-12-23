FROM python:3.11-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates time \
 && rm -rf /var/lib/apt/lists/*
COPY samples/deps/dbt/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --default-timeout=180 --retries=5 -r /tmp/requirements.txt
# The cdcbench binary is injected by scripts/build-cdc-dbt-image.sh (built with
# CGO from the same repository commit).
COPY samples/deps/dbt-concurrent/cdcbench.bin /usr/local/bin/cdcbench
RUN chmod +x /usr/local/bin/cdcbench
COPY samples/deps/dbt-concurrent/project /dbt-project
ENV DBT_PROFILES_DIR=/dbt-project
WORKDIR /work
ENTRYPOINT ["/usr/local/bin/cdcbench"]
