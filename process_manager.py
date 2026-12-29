"""Process-based stand-in for ``docker_manager.DockerManager``.

The autoscaler (``autoscaler.py``) is not modified. It still asks the manager to
list instances, start one, stop one, write the Nginx upstream list and reload
Nginx. What changes is *what* an instance is.

Locally the project scales real Docker containers. A free hosting platform gives
you one container and no Docker socket, so here an instance is a Flask process
on its own loopback port. Traffic still really moves between instances through
Nginx, utilisation is still measured from the apps themselves, and scale out and
scale in still start and kill processes. Only the isolation boundary is
different (process instead of container).
"""

import json
import os
import re
import signal
import socket
import subprocess
import time
from typing import Any

import requests

APP_DIR = os.environ.get("APP_DIR", "/app")
APP_PORT_BASE = int(os.environ.get("APP_PORT_BASE", "5001"))
APP_NAME_PREFIX = os.environ.get("APP_NAME_PREFIX", "app-")
CAPACITY_PER_MINUTE = os.environ.get("CAPACITY_PER_MINUTE", "20")
STATE_DIR = os.environ.get("INSTANCE_STATE_DIR", "/tmp/instances")
UPSTREAM_PATH = os.environ.get("UPSTREAM_PATH", "/tmp/nginx/upstream.conf")
NGINX_BIN = os.environ.get("NGINX_BIN", "nginx")
NGINX_CONF = os.environ.get("NGINX_CONF", "/etc/nginx/nginx.conf")
GUNICORN_BIN = os.environ.get("GUNICORN_BIN", "gunicorn")
INSTANCE_LOG_DIR = os.environ.get("INSTANCE_LOG_DIR", "/tmp/instance-logs")


def _reap(pid: int) -> None:
    """Collect an exited child so it does not linger as a zombie."""
    try:
        os.waitpid(pid, os.WNOHANG)
    except (ChildProcessError, OSError):
        pass


def _pid_alive(pid: int) -> bool:
    """Return True when a process with this pid is alive and not a zombie.

    A killed child stays visible to ``os.kill(pid, 0)`` until it is reaped, so
    the process state is read from /proc instead: an exited child must count as
    gone even if nothing has collected it yet.
    """
    if pid <= 0:
        return False
    try:
        with open(f"/proc/{pid}/stat", encoding="utf-8") as handle:
            stat = handle.read()
        state = stat.rsplit(")", 1)[1].split()[0]
        if state == "Z":
            _reap(pid)
            return False
    except FileNotFoundError:
        return False
    except (OSError, IndexError):
        pass
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _port_free(port: int) -> bool:
    """Return True when nothing is listening on this loopback port."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind(("127.0.0.1", port))
        except OSError:
            return False
    return True


class AppInstance:
    """The subset of a Docker container object that the autoscaler uses."""

    def __init__(self, name: str, port: int, pid: int) -> None:
        self.name = name
        self.port = port
        self.pid = pid
        self.id = f"proc-{pid}"
        self.short_id = self.id
        self.status = "running"

    def reload(self) -> None:
        """Match Docker's ``container.reload()``; process state needs no refresh."""
        self.status = "running" if _pid_alive(self.pid) else "exited"


class DockerManager:
    """Manage app instances as processes, keeping the Docker manager's interface."""

    def __init__(self) -> None:
        """Create the state directories and the in-memory scale lock."""
        os.makedirs(STATE_DIR, exist_ok=True)
        os.makedirs(INSTANCE_LOG_DIR, exist_ok=True)
        os.makedirs(os.path.dirname(UPSTREAM_PATH), exist_ok=True)
        self._scale_lock = False
        # Drop state files left behind by a previous run whose processes are gone.
        self.list_app_containers()

    # -- discovery ---------------------------------------------------------

    def _state_path(self, name: str) -> str:
        return os.path.join(STATE_DIR, f"{name}.json")

    def list_app_containers(self) -> list[Any]:
        """List live app instances in numeric instance-name order."""
        instances: list[Any] = []
        try:
            entries = sorted(os.listdir(STATE_DIR))
        except FileNotFoundError:
            return instances
        for entry in entries:
            if not entry.endswith(".json"):
                continue
            path = os.path.join(STATE_DIR, entry)
            try:
                with open(path, encoding="utf-8") as handle:
                    data = json.load(handle)
            except (OSError, ValueError):
                continue
            pid = int(data.get("pid", 0))
            if not _pid_alive(pid):
                try:
                    os.unlink(path)
                except OSError:
                    pass
                continue
            instances.append(AppInstance(str(data["name"]), int(data["port"]), pid))
        return sorted(instances, key=lambda i: self._sort_key(i.name))

    def _sort_key(self, name: str) -> tuple[int, str]:
        """Return a sorting key that places app-N names in numeric order."""
        match = re.match(r"app-(\d+)$", name)
        if match:
            return (int(match.group(1)), name)
        return (999999, name)

    def next_instance_name(self) -> str:
        """Find the next unused app-N name."""
        numbers = [
            int(match.group(1))
            for match in (re.match(r"app-(\d+)$", i.name) for i in self.list_app_containers())
            if match
        ]
        number = max(numbers) + 1 if numbers else 1
        while os.path.exists(self._state_path(f"{APP_NAME_PREFIX}{number}")):
            number += 1
        return f"{APP_NAME_PREFIX}{number}"

    # -- lifecycle ---------------------------------------------------------

    def create_app_container(self, name: str) -> Any:
        """Start one app process on its own loopback port."""
        match = re.match(r"app-(\d+)$", name)
        if not match:
            raise ValueError(f"unexpected instance name: {name}")
        port = APP_PORT_BASE + int(match.group(1)) - 1
        # A fixed port per name keeps the Nginx upstream stable across restarts;
        # step forward only if something else already holds it.
        while not _port_free(port):
            port += 100
        env = dict(os.environ)
        env.update(
            {
                "INSTANCE_NAME": name,
                "INSTANCE_ID": name,
                "CAPACITY_PER_MINUTE": CAPACITY_PER_MINUTE,
                "PYTHONUNBUFFERED": "1",
            }
        )
        log_path = os.path.join(INSTANCE_LOG_DIR, f"{name}.log")
        log = open(log_path, "ab", buffering=0)  # noqa: SIM115 - closed by the child
        process = subprocess.Popen(
            [
                GUNICORN_BIN,
                "--bind",
                f"127.0.0.1:{port}",
                "--workers",
                "1",
                "--threads",
                "4",
                "--preload",
                "app:app",
            ],
            cwd=APP_DIR,
            env=env,
            stdout=log,
            stderr=log,
            start_new_session=True,
        )
        with open(self._state_path(name), "w", encoding="utf-8") as handle:
            json.dump({"name": name, "port": port, "pid": process.pid}, handle)
        return AppInstance(name, port, process.pid)

    def wait_healthy(self, instance: Any, timeout: float = 60.0) -> bool:
        """Poll the instance's /health endpoint until it answers or times out."""
        deadline = time.time() + timeout
        url = f"http://127.0.0.1:{instance.port}/health"
        while time.time() < deadline:
            if not _pid_alive(instance.pid):
                return False
            try:
                response = requests.get(url, timeout=2)
                if response.status_code == 200:
                    return True
            except requests.RequestException:
                pass
            time.sleep(0.5)
        return False

    def remove_app_container(self, instance: Any) -> None:
        """Stop one app process, gracefully first."""
        try:
            os.killpg(os.getpgid(instance.pid), signal.SIGTERM)
        except (ProcessLookupError, PermissionError):
            pass
        deadline = time.time() + 5
        while time.time() < deadline and _pid_alive(instance.pid):
            time.sleep(0.1)
        if _pid_alive(instance.pid):
            try:
                os.killpg(os.getpgid(instance.pid), signal.SIGKILL)
            except (ProcessLookupError, PermissionError):
                pass
            time.sleep(0.2)
        _reap(instance.pid)
        try:
            os.unlink(self._state_path(instance.name))
        except OSError:
            pass

    def fetch_stats(self, instance: Any) -> dict[str, Any] | None:
        """Read an instance's metrics, or return None when it does not answer."""
        try:
            response = requests.get(
                f"http://127.0.0.1:{instance.port}/stats",
                timeout=3,
            )
            if response.status_code != 200:
                return None
            data = response.json()
            data["container_id"] = instance.short_id
            data["container_name"] = instance.name
            data["status"] = "running" if _pid_alive(instance.pid) else "exited"
            return data
        except (requests.RequestException, ValueError):
            return None

    # -- routing -----------------------------------------------------------

    def write_upstream(self, instances: list[Any]) -> None:
        """Atomically write the instance list into Nginx's backend pool."""
        lines = ["upstream backend {"]
        for instance in instances:
            lines.append(f"    server 127.0.0.1:{instance.port};")
        lines.append("}")
        lines.append("")
        os.makedirs(os.path.dirname(UPSTREAM_PATH), exist_ok=True)
        tmp = UPSTREAM_PATH + ".tmp"
        with open(tmp, "w", encoding="utf-8") as handle:
            handle.write("\n".join(lines))
        os.replace(tmp, UPSTREAM_PATH)

    def reload_nginx(self) -> bool:
        """Validate the Nginx configuration, then reload it."""
        try:
            check = subprocess.run(
                [NGINX_BIN, "-t", "-c", NGINX_CONF],
                capture_output=True,
                text=True,
                timeout=15,
            )
        except (OSError, subprocess.SubprocessError):
            return False
        if check.returncode != 0:
            print(f"Nginx config test failed: {check.stderr.strip()}", flush=True)
            return False
        try:
            reload_result = subprocess.run(
                [NGINX_BIN, "-s", "reload", "-c", NGINX_CONF],
                capture_output=True,
                text=True,
                timeout=15,
            )
        except (OSError, subprocess.SubprocessError):
            return False
        if reload_result.returncode != 0:
            print(f"Nginx reload failed: {reload_result.stderr.strip()}", flush=True)
        return reload_result.returncode == 0

    def update_nginx(self, instances: list[Any]) -> bool:
        """Write the upstream list and reload Nginx."""
        self.write_upstream(instances)
        return self.reload_nginx()

    # -- scale helpers -----------------------------------------------------

    def set_scale_lock(self, value: bool) -> None:
        """Record whether a scale operation is in progress."""
        self._scale_lock = value

    def is_scale_locked(self) -> bool:
        """Return whether a scale operation is marked active."""
        return self._scale_lock

    def pick_scale_in_target(self, instances: list[Any], min_instances: int) -> Any | None:
        """Choose the highest-numbered removable instance without crossing the minimum."""
        if len(instances) <= min_instances:
            return None
        scaled = [
            instance
            for instance in instances
            if (match := re.match(r"app-(\d+)$", instance.name))
            and int(match.group(1)) > min_instances
        ]
        if not scaled:
            extras = instances[min_instances:]
            if not extras:
                return None
            return sorted(extras, key=lambda i: self._sort_key(i.name), reverse=True)[0]
        return sorted(scaled, key=lambda i: self._sort_key(i.name), reverse=True)[0]

    def ensure_instances(self, count: int) -> list[Any]:
        """Start app-1..app-N for any of those names that are not running yet."""
        for number in range(1, count + 1):
            name = f"{APP_NAME_PREFIX}{number}"
            if any(instance.name == name for instance in self.list_app_containers()):
                continue
            self.create_app_container(name)
        deadline = time.time() + 60
        while time.time() < deadline:
            instances = self.list_app_containers()
            if len(instances) >= count and all(
                self.wait_healthy(instance, timeout=1) for instance in instances
            ):
                return instances
            time.sleep(1)
        return self.list_app_containers()
