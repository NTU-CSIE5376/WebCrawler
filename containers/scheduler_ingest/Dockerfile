FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

# libgomp1: OpenMP runtime the lightgbm wheel links against (MGL P_self v2
# inline scoring); `import lightgbm` fails on slim without it.
RUN apt-get update && apt-get install -y --no-install-recommends \
    supervisor \
    libgomp1 \
  && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY containers/scheduler_ingest/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY containers/scheduler_ingest/supervisord.conf /etc/supervisor/conf.d/supervisord.conf

CMD ["/usr/bin/supervisord", "-n", "-c", "/etc/supervisor/supervisord.conf"]
