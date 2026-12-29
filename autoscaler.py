import json
import os
import threading
import time
from collections import deque
from datetime import datetime
from queue import Empty, Queue
from typing import Any

from flask import Flask, Response, jsonify, request

from docker_manager import DockerManager

# The instance bounds are plain values in bounds.py, not read from the
# environment and not derived from anything.
from bounds import MAX_INSTANCES, MIN_INSTANCES

# Compose passes these environment settings into the autoscaler container.
CAPACITY_PER_INSTANCE = int(os.environ.get("CAPACITY_PER_MINUTE", "20"))
SCALE_OUT_THRESHOLD = float(os.environ.get("SCALE_OUT_THRESHOLD", "80"))
SCALE_IN_THRESHOLD = float(os.environ.get("SCALE_IN_THRESHOLD", "20"))
SCALING_COOLDOWN = float(os.environ.get("SCALING_COOLDOWN", "10"))
POLL_INTERVAL = float(os.environ.get("POLL_INTERVAL", "2"))
# Hard ceiling for runtime API changes, so a caller cannot start unbounded containers.
HARD_MAX_INSTANCES = 10
dm = DockerManager()
app = Flask(__name__)

# Runtime policy and status are kept in memory and exposed by the REST API.
config = {
    "min_instances": MIN_INSTANCES,
    "max_instances": MAX_INSTANCES,
    "capacity_per_instance": CAPACITY_PER_INSTANCE,
    "scale_out_threshold": SCALE_OUT_THRESHOLD,
    "scale_in_threshold": SCALE_IN_THRESHOLD,
    "scaling_cooldown": SCALING_COOLDOWN,
}

state = {
    "scaling_status": "steady",
    "incoming_rpm": 0,
    "last_avg_utilization": 0.0,
    "total_requests_window": 0,
}

events: deque = deque(maxlen=500)
# Existing events are replayed to new SSE clients; each connected browser then
# receives future events through its own queue.
event_queues: list[Queue] = []
# A threading lock is a mutex: only one thread at a time can enter a `with`
# block using that lock; other threads wait until it is released.

events_lock = (
    threading.Lock()
)  # Protect the event history and subscriber list while they are read or changed.
config_lock = (
    threading.Lock()
)  # Prevent API requests from reading and updating the runtime config concurrently.
scale_lock = (
    threading.Lock()
)  # Ensure scale-in and scale-out container operations cannot overlap.

last_scale_at = 0.0
low_load_since: float | None = None


def timestamp() -> str:
    """Format the current time for an autoscaler event message."""
    return datetime.now().strftime("%H:%M:%S")


def log_event(message: str) -> None:
    """Save an event, notify connected SSE clients, and print it to container logs."""
    line = f"[{timestamp()}] {message}"
    with events_lock:
        events.append(line)
        dead = []
        for q in event_queues:
            try:
                q.put_nowait(line)
            except Exception:
                dead.append(q)
        for q in dead:
            if q in event_queues:
                event_queues.remove(q)
    print(line, flush=True)


def subscribe_events() -> Queue:
    """Create an SSE client queue and seed it with the recent event history."""
    q: Queue = Queue(maxsize=200)
    with events_lock:
        for line in events:
            try:
                q.put_nowait(line)
            except Exception:
                break
        event_queues.append(q)
    return q


def collect_metrics() -> tuple[list[dict[str, Any]], float, int]:
    """Fetch app metrics and return instances, average utilization, and request total."""
    # Discover apps by their Docker label, then read each instance's /stats.
    containers = dm.list_app_containers()
    stats_list = []
    utils = []
    total_requests = 0
    for c in containers:
        s = dm.fetch_stats(c)
        if s is None:
            # Keep a failed stats poll visible as an instance, but use zero load
            # until a later poll succeeds.
            s = {
                "container_name": c.name,
                "container_id": c.short_id,
                "instance_name": c.name,
                "instance_id": c.name,
                "requests_last_60s": 0,
                "capacity": config["capacity_per_instance"],
                "utilization_percent": 0.0,
                "status": c.status,
            }
        stats_list.append(s)
        total_requests += int(s.get("requests_last_60s", 0))
        utils.append(float(s.get("utilization_percent", 0)))
    avg = round(sum(utils) / len(utils), 2) if utils else 0.0
    return stats_list, avg, total_requests


def one_fewer_can_absorb_load(total_requests: int, count: int) -> bool:
    """Check whether current load fits below the scale-out limit with one fewer app."""
    # Scale in early when the remaining instances would still stay below the
    # scale-out utilization threshold, even if average load is not very low.
    if count <= config["min_instances"]:
        return False
    cap = config["capacity_per_instance"]
    headroom = config["scale_out_threshold"] / 100.0
    ceiling = (count - 1) * cap * headroom
    return total_requests <= ceiling


def perform_scale_out() -> bool:
    """Create a healthy app instance and add it to Nginx's backend pool."""
    global last_scale_at
    # Serialize lifecycle and routing changes so two triggers cannot scale at once.
    with scale_lock:
        if dm.is_scale_locked():
            return False
        dm.set_scale_lock(True)
        try:
            containers = dm.list_app_containers()
            if len(containers) >= config["max_instances"]:
                log_event("Maximum instance limit reached; cannot scale out.")
                state["scaling_status"] = "at_max"
                return False
            name = dm.next_instance_name()
            log_event("Creating new instance...")
            container = dm.create_app_container(name)
            log_event(f"Instance {name} started.")
            # Do not route traffic to a new container until it passes its health check.
            if not dm.wait_healthy(container):
                log_event(f"Instance {name} failed health check; removing.")
                dm.remove_app_container(container)
                return False
            container.reload()
            refreshed = dm.list_app_containers()
            log_event("Updating Nginx configuration.")
            # Add the healthy instance to Nginx's backend pool only after it is ready.
            if not dm.update_nginx(refreshed):
                log_event("Nginx reload failed after scale out.")
                dm.remove_app_container(container)
                dm.update_nginx(dm.list_app_containers())
                return False
            log_event("Nginx reloaded successfully.")
            log_event(f"Scaled out successfully. Active instances: {len(refreshed)}.")
            last_scale_at = time.time()
            state["scaling_status"] = "scaled_out"
            return True
        except Exception as exc:
            log_event(f"Scale out error: {exc}")
            return False
        finally:
            dm.set_scale_lock(False)


def perform_scale_in() -> bool:
    """Remove one extra app from Nginx's pool, then stop its container."""
    global last_scale_at
    # The same lock protects scale-in from overlapping with scale-out.
    with scale_lock:
        if dm.is_scale_locked():
            return False
        dm.set_scale_lock(True)
        try:
            containers = dm.list_app_containers()
            if len(containers) <= config["min_instances"]:
                return False
            target = dm.pick_scale_in_target(containers, config["min_instances"])
            if target is None:
                return False
            name = target.name
            log_event(f"Terminating scaled instance {name}.")
            remaining = [c for c in containers if c.id != target.id]
            log_event("Updating Nginx configuration.")
            # Remove it from routing first, then stop it so Nginx stops sending
            # new requests before the container disappears.
            if not dm.update_nginx(remaining):
                log_event("Nginx update failed; aborting scale in.")
                return False
            log_event("Nginx configuration updated.")
            dm.remove_app_container(target)
            log_event(f"Scaled in successfully. Active instances: {len(remaining)}.")
            last_scale_at = time.time()
            state["scaling_status"] = "scaled_in"
            return True
        except Exception as exc:
            log_event(f"Scale in error: {exc}")
            return False
        finally:
            dm.set_scale_lock(False)


def monitor_loop() -> None:
    """Poll app load continuously and perform scaling actions when policy allows."""
    global low_load_since, last_scale_at
    # Give Compose services a moment to start, then seed Nginx with discovered apps.
    time.sleep(3)
    refreshed = dm.list_app_containers()
    dm.update_nginx(refreshed)
    log_event("Autoscaler started.")
    log_event(f"Minimum instances: {config['min_instances']}.")
    log_event(f"Maximum instances: {config['max_instances']}.")
    while True:
        try:
            # Each pass polls the app pool and compares measured load with policy.
            _, avg, total_requests = collect_metrics()
            state["last_avg_utilization"] = avg
            state["total_requests_window"] = total_requests
            state["incoming_rpm"] = total_requests
            now = time.time()
            since_scale = now - last_scale_at
            containers = dm.list_app_containers()
            count = len(containers)

            # Scale out above the threshold, provided the cooldown has elapsed.
            if (
                avg > config["scale_out_threshold"]
                and since_scale >= config["scaling_cooldown"]
            ):
                if count < config["max_instances"]:
                    log_event("HIGH LOAD DETECTED.")
                    log_event(f"Average utilization: {avg}%.")
                    perform_scale_out()
                    low_load_since = None
                else:
                    state["scaling_status"] = "at_max"
            else:
                # Scale in for low utilization or when fewer instances have enough
                # headroom; low-load conditions must persist through the cooldown.
                scale_in_due_to_util = avg < config["scale_in_threshold"]
                scale_in_due_to_headroom = one_fewer_can_absorb_load(
                    total_requests, count
                )
                if count > config["min_instances"] and (
                    scale_in_due_to_util or scale_in_due_to_headroom
                ):
                    if low_load_since is None:
                        low_load_since = now
                    if (
                        now - low_load_since >= config["scaling_cooldown"]
                        and since_scale >= config["scaling_cooldown"]
                    ):
                        if scale_in_due_to_headroom and not scale_in_due_to_util:
                            log_event("EXCESS CAPACITY DETECTED.")
                            log_event(
                                f"Total requests (60s): {total_requests}; "
                                f"{count - 1} instances can stay under "
                                f"{config['scale_out_threshold']}% utilization."
                            )
                        else:
                            log_event("LOW LOAD DETECTED.")
                            log_event(f"Average utilization: {avg}%.")
                        perform_scale_in()
                        low_load_since = None
                    else:
                        state["scaling_status"] = "low_load"
                else:
                    low_load_since = None
                    if state["scaling_status"] not in ("scaled_out", "scaled_in"):
                        state["scaling_status"] = "steady"
                    else:
                        state["scaling_status"] = "steady"

        except Exception as exc:
            log_event(f"Monitor error: {exc}")
        time.sleep(POLL_INTERVAL)


@app.get("/api/status")
def api_status():
    """Return the current pool summary and active scaling configuration."""
    # The dashboard polls this summary separately from per-instance details.
    instances, avg, total = collect_metrics()
    with config_lock:
        cfg = dict(config)
    return jsonify(
        {
            "active_instances": len(instances),
            "min_instances": cfg["min_instances"],
            "max_instances": cfg["max_instances"],
            "capacity_per_instance": cfg["capacity_per_instance"],
            "total_capacity": cfg["capacity_per_instance"] * len(instances),
            "incoming_rpm": total,
            "scaling_status": state["scaling_status"],
            "average_utilization": avg,
            "scale_out_threshold": cfg["scale_out_threshold"],
            "scale_in_threshold": cfg["scale_in_threshold"],
            "scaling_cooldown": cfg["scaling_cooldown"],
        }
    )


@app.get("/api/instances")
def api_instances():
    """Return the latest metrics for each discovered app container."""
    instances, _, _ = collect_metrics()
    return jsonify({"instances": instances})


@app.post("/api/config")
def api_config():
    """Validate and update the runtime minimum and maximum instance counts."""
    # The dashboard can change the minimum and maximum without restarting Compose.
    data = request.get_json(silent=True) or {}
    new_min = data.get("min_instances")
    new_max = data.get("max_instances")
    # Reject non-integers (including booleans and floats) before touching state.
    for value in (new_min, new_max):
        if value is not None and (not isinstance(value, int) or isinstance(value, bool)):
            return jsonify({"error": "min_instances and max_instances must be integers"}), 400
    if new_max is not None and not 1 <= new_max <= HARD_MAX_INSTANCES:
        return (
            jsonify({"error": f"max_instances must be between 1 and {HARD_MAX_INSTANCES}"}),
            400,
        )
    with config_lock:
        if new_min is not None:
            config["min_instances"] = max(1, new_min)
        if new_max is not None:
            config["max_instances"] = max(config["min_instances"], new_max)
    log_event(
        f"Configuration updated. Min: {config['min_instances']}, Max: {config['max_instances']}."
    )
    return jsonify(config)


@app.get("/api/events")
def api_events():
    """Stream buffered and future autoscaler events to the dashboard using SSE."""
    # Server-Sent Events (SSE) keep the browser's event log live over one HTTP
    # connection; comments are keepalives when no event arrives for a while.
    def stream():
        """Yield SSE event messages and keepalives until the client disconnects."""
        q = subscribe_events()
        try:
            while True:
                try:
                    line = q.get(timeout=25)
                    yield f"data: {json.dumps({'message': line})}\n\n"
                except Empty:
                    yield ": keepalive\n\n"
        finally:
            with events_lock:
                if q in event_queues:
                    event_queues.remove(q)

    return Response(
        stream(),
        mimetype="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


if __name__ == "__main__":
    # Run scaling decisions in the background while Flask serves dashboard APIs.
    threading.Thread(target=monitor_loop, daemon=True).start()
    app.run(host="0.0.0.0", port=9000, threaded=True)
