# Single-container build of the auto-scaling stack for a free host.
# Application code (app.py, autoscaler.py, frontend) is copied from
# github.com/ikraamasayed/auto-scaler unchanged. Only the manager module the
# autoscaler talks to is replaced; see README.md.
FROM python:3.12-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends nginx \
    && rm -rf /var/lib/apt/lists/*

# Flask app instances (unchanged from the original repo)
WORKDIR /app
RUN pip install --no-cache-dir flask==3.0.3 gunicorn==22.0.0
COPY app.py /app/app.py

# Autoscaler: autoscaler.py is unchanged; docker_manager.py is the process-based
# manager that stands in for the Docker one.
WORKDIR /autoscaler
RUN pip install --no-cache-dir flask==3.0.3 requests==2.32.3
COPY autoscaler.py /autoscaler/autoscaler.py
COPY process_manager.py /autoscaler/docker_manager.py
COPY entrypoint.py /autoscaler/entrypoint.py

# Dashboard and Nginx
RUN mkdir -p /usr/share/nginx/html
COPY index.html script.js style.css /usr/share/nginx/html/
COPY nginx.conf.template /etc/nginx/nginx.conf.template

ENV PYTHONUNBUFFERED=1 \
    MIN_INSTANCES=2 \
    MAX_INSTANCES=4 \
    CAPACITY_PER_MINUTE=20 \
    SCALE_OUT_THRESHOLD=80 \
    SCALE_IN_THRESHOLD=20 \
    SCALING_COOLDOWN=10 \
    POLL_INTERVAL=2 \
    APP_DIR=/app \
    UPSTREAM_PATH=/tmp/nginx/upstream.conf \
    INSTANCE_STATE_DIR=/tmp/instances \
    PORT=7860

EXPOSE 7860

CMD ["python", "-u", "/autoscaler/entrypoint.py"]
