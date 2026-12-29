import os
import socket
import time
from collections import deque

from flask import Flask, jsonify, request

app = Flask(__name__)

# These values are injected into each app container so every copy can identify
# itself and enforce the same request capacity.
CAPACITY = int(os.environ.get("CAPACITY_PER_MINUTE", "20"))
INSTANCE_NAME = os.environ.get("INSTANCE_NAME", socket.gethostname())
INSTANCE_ID = os.environ.get("INSTANCE_ID", INSTANCE_NAME)

# Keep request timestamps in memory; old entries are pruned to form a rolling
# 60-second window rather than a fixed clock-minute counter.
request_times = deque()


def prune_old():
    """Remove request timestamps older than the rolling 60-second window."""
    # Since requests are appended in time order, expired entries are at the left.
    cutoff = time.time() - 60
    while request_times and request_times[0] < cutoff:
        request_times.popleft()


def current_count():
    """Return the number of requests recorded in the current 60-second window."""
    prune_old()
    return len(request_times)


def utilization():
    """Calculate this instance's request count as a percentage of capacity."""
    if CAPACITY <= 0:
        return 0.0
    return round((current_count() / CAPACITY) * 100.0, 2)


def stats_payload():
    """Build the JSON-ready metrics shared by the root and stats endpoints."""
    count = current_count()
    util = utilization()
    # The autoscaler reads this JSON endpoint to decide whether the pool needs
    # another instance; its monitoring requests are excluded below.
    return {
        "instance_name": INSTANCE_NAME,
        "instance_id": INSTANCE_ID,
        "requests_last_60s": count,
        "capacity": CAPACITY,
        "utilization_percent": util,
    }


@app.before_request
def count_request():
    """Count normal requests and reject them when this instance is at capacity."""
    # Health checks and autoscaler polling must not create artificial load.
    if request.path in ("/health", "/stats"):
        return None
    prune_old()
    # Reject excess traffic before recording it, so the counter never grows
    # beyond the configured capacity.
    if len(request_times) >= CAPACITY:
        return (
            jsonify(
                {
                    "error": "overloaded",
                    "message": "Instance capacity exceeded",
                    "capacity": CAPACITY,
                }
            ),
            429,
        )
    request_times.append(time.time())
    return None


@app.get("/")
def root():
    """Return this instance's metrics for a normal application request."""
    # A normal request used by the dashboard's traffic generator.
    return jsonify(stats_payload())


@app.get("/health")
def health():
    """Report that this app instance is ready to receive traffic."""
    # Docker uses this lightweight endpoint to determine container readiness.
    return jsonify({"status": "healthy", "instance_name": INSTANCE_NAME})


@app.get("/stats")
def stats():
    """Return monitoring metrics without adding the poll to the load count."""
    # Monitoring-only endpoint: safe for the autoscaler to poll repeatedly.
    return jsonify(stats_payload())


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
