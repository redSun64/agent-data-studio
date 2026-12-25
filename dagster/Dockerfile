FROM python:3.11-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    DAGSTER_HOME=/opt/dagster/dagster_home

WORKDIR /app
COPY requirements.txt ./

RUN apt-get update \
 && apt-get install -y --no-install-recommends curl tzdata \
 && rm -rf /var/lib/apt/lists/* \
 && pip install --no-cache-dir --default-timeout=180 --retries=5 -r /app/requirements.txt

COPY workspace.yaml dagster.yaml dagster.postgres.yaml factory.py definitions.py ./

RUN mkdir -p /opt/dagster/dagster_home /var/lib/ads-dagster-cache \
 && cp /app/dagster.yaml /opt/dagster/dagster_home/dagster.yaml \
 && useradd --system --uid 10002 --home-dir /opt/dagster --shell /usr/sbin/nologin dagster \
 && chown -R dagster:dagster /opt/dagster /app /var/lib/ads-dagster-cache

USER dagster

EXPOSE 3000 4000
CMD ["dagster", "code-server", "start", "-h", "0.0.0.0", "-p", "4000", "-f", "/app/definitions.py", "--location-name", "ads_orchestrator"]
