"""Container entrypoint for the single-container hosted build.

Order matters:
1. start the minimum number of app instances,
2. write their upstream list (Nginx will not start against an empty upstream),
3. start Nginx on the port the platform gives us,
4. hand over to the unmodified autoscaler.
"""

import os
import subprocess
import sys
import time
import urllib.error
import urllib.request

from docker_manager import DockerManager

TEMPLATE_PATH = os.environ.get("NGINX_TEMPLATE", "/etc/nginx/nginx.conf.template")
NGINX_CONF = os.environ.get("NGINX_CONF", "/etc/nginx/nginx.conf")
NGINX_BIN = os.environ.get("NGINX_BIN", "nginx")
PORT = os.environ.get("PORT", "7860")
AUTOSCALER_MAIN = os.environ.get("AUTOSCALER_MAIN", "/autoscaler/autoscaler.py")


def render_nginx_conf() -> None:
    """Write the real Nginx config with the platform's port substituted in."""
    with open(TEMPLATE_PATH, encoding="utf-8") as handle:
        template = handle.read()
    with open(NGINX_CONF, "w", encoding="utf-8") as handle:
        handle.write(template.replace("__APP_PORT__", PORT))


def start_nginx() -> None:
    """Validate and start Nginx, then wait until it answers on the public port."""
    check = subprocess.run(
        [NGINX_BIN, "-t", "-c", NGINX_CONF], capture_output=True, text=True
    )
    print(check.stdout.strip() or "", flush=True)
    print(check.stderr.strip() or "", flush=True)
    if check.returncode != 0:
        raise SystemExit("Nginx configuration is invalid; not starting")
    subprocess.run([NGINX_BIN, "-c", NGINX_CONF], check=True)
    deadline = time.time() + 30
    while time.time() < deadline:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{PORT}/", timeout=2) as response:
                if response.status == 200:
                    print(f"Nginx is serving on port {PORT}", flush=True)
                    return
        except (urllib.error.URLError, OSError):
            pass
        time.sleep(0.5)
    raise SystemExit(f"Nginx did not answer on port {PORT}")


def main() -> None:
    """Bring the stack up and become the autoscaler process."""
    min_instances = int(os.environ.get("MIN_INSTANCES", "2"))
    manager = DockerManager()
    instances = manager.ensure_instances(min_instances)
    print(f"App instances ready: {[instance.name for instance in instances]}", flush=True)
    manager.write_upstream(instances)
    render_nginx_conf()
    start_nginx()
    # exec keeps the autoscaler as the container's main process so platform
    # signals (SIGTERM on redeploy) reach it directly.
    os.execv(sys.executable, [sys.executable, "-u", AUTOSCALER_MAIN])


if __name__ == "__main__":
    main()
