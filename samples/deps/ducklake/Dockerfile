FROM python:3.11-slim

RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates libstdc++6 \
 && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --default-timeout=180 --retries=5 -r /tmp/requirements.txt

# Preinstall extensions so container runtime needs no network access.
RUN python3 -c "import duckdb; con=duckdb.connect(); con.execute('INSTALL ducklake'); con.execute('INSTALL sqlite'); con.execute('LOAD ducklake'); con.execute('LOAD sqlite'); con.close()"

WORKDIR /work
COPY . /work

ENV PYTHONUNBUFFERED=1 \
    DUCKLAKE_WORKDIR=/work/work

ENTRYPOINT ["bash", "/work/run.sh"]
