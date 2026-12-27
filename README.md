# SENTINEL: self-healing microservices

[![CI](https://github.com/Khushiatgithub/sentinel/actions/workflows/ci.yml/badge.svg)](https://github.com/Khushiatgithub/sentinel/actions/workflows/ci.yml)

SENTINEL watches a running microservice system, notices when something breaks, works out which service is the real cause, repairs it, and checks that the repair worked.

```mermaid
flowchart LR
  U[Simulated users] --> S[7 microservices]
  S -- counters every 0.5 s --> D[Detector]
  D -- anomalies --> R[Root-cause ranking]
  R --> P[Repair plan]
  P --> G{Safety checks}
  G -- allowed --> A[Restart / roll back / scale]
  G -- blocked --> H[Person]
  A --> S
  A --> V[Verify] -- not fixed --> P
```

## Run it

```
pip install -r requirements.txt
python -m sentinel
```

Open http://127.0.0.1:8800, wait for "All services healthy", choose a fault and select **Inject fault**. Startup can take 20 seconds or more on Windows.

## Run it on Kubernetes

Needs Docker, [kind](https://kind.sigs.k8s.io) and kubectl.

```
docker build -t sentinel:local .
kind create cluster --wait 120s
kind load docker-image sentinel:local
kubectl apply -f k8s/sentinel.yaml
kubectl -n sentinel rollout status deployment/sentinel
kubectl -n sentinel port-forward deployment/sentinel 8800:8800
```

SENTINEL runs as a pod and creates one Deployment per service. Restarts and rollbacks are rolling updates, and scaling adds pods. Its role allows only managing Deployments and listing pods in its own namespace. `python k8s/smoke.py` breaks four services through the dashboard API and checks each repair. Remove everything with `kind delete cluster`.

## How it works

- **Services** (`service.py`): real processes calling each other over HTTP. Each holds a worker while waiting on dependencies, so slowness spreads upstream as it does in a thread-pooled server.
- **Detection** (`diagnosis.py`): each service's normal speed and queue time are learned as a median and spread. Failures and severe delays raise an anomaly after two consecutive abnormal samples; mild slowness must last for five, because a busy computer causes brief blips. Abnormal samples never update the baseline.
- **Root cause**: crashes, internal errors and slow internal work can only originate in that service. A growing queue may be a side effect, so it is discounted when a downstream service is also abnormal.
- **Repair**: a recent release suggests rollback; an internal fault suggests restart; a queue with normal work speed suggests scaling.
- **Safety**: at most 4 repairs per service per minute, at most 4 replicas, an "ask me first" mode, and escalation to a person when repairs do not help.
- **Runtime** (`runtime.py`, `kubernetes.py`): the only files that know how services are run, as local processes or as Kubernetes Deployments. The local version keeps warm standby processes so repairs do not wait for Python to load.

## Results

One run of 21 injected faults (7 types, 3 services each) on a Windows laptop. In 7 of them, a harmless release went out to another service at the same time as a decoy.

| Measure | Result |
|---|---|
| Faults detected | 21 / 21 |
| Correct root cause | 21 / 21 |
| Correct root cause when blaming the worst symptoms (simple comparison) | 5 / 21 |
| Correct first repair | 21 / 21 |
| Users recovered | 21 / 21 |
| Median time to detect | 1.8 s |
| User impact, median / worst | 3.1 s / 12.3 s |

Recovery is measured from the simulated users' requests, not from SENTINEL's own report. Timings depend on the machine: during development, runs with several systems side by side had much slower and sometimes failed recoveries. The cause was not established, so the benchmark now uses one system and reports stalls of its own process (4 of 21 trials in this run). An earlier run, with a quicker detector and no stalls, had a median impact of 1.9 s and a worst case of 3.3 s.

**On Kubernetes.** The smoke test ran on 5 separate kind clusters in GitHub Actions. Each time, SENTINEL correctly repaired a bad release, a hang and an overload, and the shop recovered from a crash, which Kubernetes often fixes before SENTINEL needs to act. CI repeats this on every push.

**False alarms on a busy computer.** `python noise_check.py` runs CPU bursts beside healthy services. On a 40-second recording that was not used for tuning, the first detector raised 2 false alarms and the current one raised 0.

Reproduce with `python benchmark.py`; every trial is saved in `results/benchmark.json`.

## Limits

- The results above are from local processes, not Kubernetes, where starting pods takes longer.
- Kubernetes restarts crashed containers by itself, so for crashes SENTINEL's repair overlaps with it. Hangs, bad releases and overload are where it adds something.
- Release history lives in SENTINEL's memory. If its pod restarts, it resets the shop to version 1.
- Faults are injected and services are simulated, on one machine. These figures say nothing about production traffic.
- The diagnosis rules and the fault types were designed together, so accuracy on unfamiliar faults will be lower.
- False alarms were tested only with short CPU bursts on one laptop. Longer or heavier interference could still cause them.
- One fault at a time. Simultaneous independent faults are repaired one after another and are not benchmarked.
- Detection is statistical, not a neural network. There is no LLM yet.
- Extra replicas are not removed when a surge ends; use **Reset system**.

## Tests

```
python -m pytest
```
