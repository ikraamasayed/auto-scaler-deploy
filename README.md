# auto-scaler-deploy

A hosted deployment of [auto-scaler](https://github.com/ikraamasayed/auto-scaler), my
local auto-scaling stack: a Flask app pool behind Nginx, with a Python autoscaler that
adds and removes instances based on measured load and a live dashboard.

Live: https://auto-scaler-deploy.onrender.com

The original project runs Flask containers behind Nginx and the autoscaler creates
containers through the Docker Engine API. That needs a Docker socket, which a free
single-container host does not give you. This repository is the same project packaged
to run in one container.

## What was swapped, and why

| Original | Here | Why |
| --- | --- | --- |
| Each app instance is a Docker container | Each app instance is a Flask process on its own loopback port | No Docker socket on a free host |
| Autoscaler calls the Docker Engine API | Autoscaler calls a process manager with the same interface | Same scaling decisions, different isolation boundary |
| Nginx runs in its own container | Nginx runs in the same container | One container to deploy |

`app.py` and the dashboard files are copied from the original repository unchanged.
`autoscaler.py` differs in one place: the minimum and maximum instance counts come from
`bounds.py` instead of environment variables, so the limits are plain values in the code.
`process_manager.py` is the new file, installed as the autoscaler's manager module.

## What is still real

- Traffic goes through Nginx. `/proxy/` is load balanced across the running instances.
- Each instance counts its own requests over a rolling 60 second window and reports
  utilisation; the autoscaler reads those numbers.
- Above 80% average utilisation it starts a new instance, waits for it to answer
  `/health`, adds it to Nginx's upstream list and reloads Nginx.
- Below 20%, or when the remaining instances have enough headroom, it removes an
  instance from the upstream list first and then stops it.
- Minimum 1, maximum 6 instances, set as plain values in `bounds.py`. Nothing else
  caps them.
- The dashboard is the original one: instance cards, live utilisation, traffic controls
  and the autoscaler's event log over server-sent events.

## What is different

- Instances are processes, not containers, so there is no container isolation between
  them and no per-instance memory limit.
- Everything runs on one host, so this demonstrates the scaling logic and the routing,
  not multi-machine scheduling.
- The host spins the service down after 15 minutes without traffic. The first visit
  afterwards takes about a minute while it starts again.

## Running it locally instead

The original project's README has the Docker Compose instructions. This variant is only
for the hosted demo:

```bash
docker build -t auto-scaler-deploy .
docker run -p 7860:7860 auto-scaler-deploy
```

Then open http://localhost:7860.
