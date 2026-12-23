FROM python:3.11-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends time \
 && rm -rf /var/lib/apt/lists/*
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --default-timeout=180 --retries=5 -r /tmp/requirements.txt
WORKDIR /work
COPY . /work
ENTRYPOINT ["bash", "/work/run.sh"]
