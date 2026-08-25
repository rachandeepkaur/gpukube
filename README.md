# GPU Job Orchestrator

A small, GPU-aware job scheduler that borrows the scheduling intelligence of
HPC tools (LSF/SLURM — priority queues, backfill) and applies it to
container-native infrastructure (Kubernetes, Docker). Built as a systems
project spanning the full stack: Go, C++, CUDA, SQL, Docker, Kubernetes, and
Ansible.

## The problem

GPU clusters typically pick one of two imperfect tools:

- **HPC schedulers (LSF, SLURM)** understand backfill, priority, and
  fairshare, but aren't container-native and don't reason about GPU memory
  fragmentation on modern heterogeneous cards.
- **Kubernetes' default scheduler** is container-native but GPU-coarse: a
  pod requests "1 GPU" or none — no bin-packing by GPU memory, no backfill,
  no priority preemption.

The gap between them is where GPUs sit idle: a job needing 4GB blocks
behind a queued 24GB job that doesn't fit anywhere, even though the 4GB job
could run right now. This project is a minimal scheduler that closes that
gap — HPC-style placement logic, deployed as Kubernetes-native microservices.

## Architecture

```
Python CLI (gjob)
      |
      v
API gateway (Go, REST) ---- Postgres (job history, accounting)
      |
      v
Scheduler core (Go)  <-- pluggable Policy: FIFO / Priority / Backfill
      |
      v
Worker agent (C++, per GPU node) --- discovers GPU via nvidia-smi
      |
      v
CUDA kernel job (e.g. vector_add)
```

Deployment: each service is Dockerized; the scheduler runs as a Kubernetes
Deployment, workers run as a DaemonSet (one per GPU node); Ansible
provisions bare nodes (NVIDIA driver, CUDA toolkit, container runtime,
kubeadm join) before they join the cluster.

## Repo layout

```
cmd/scheduler/         entry point wiring scheduler + HTTP API together
internal/queue/        Job, Worker, ResourceRequest domain types
internal/scheduler/    Policy interface + FIFO/Priority/Backfill (Strategy pattern), dispatch loop
internal/api/          REST endpoints mirroring bsub/bjobs/squeue
worker/                C++ agent (agent.cpp) + sample CUDA workload (kernel.cu)
cli/gjob.py            Python CLI: gjob submit / status / list
db/schema.sql          Postgres schema for durable job history
docker/                Dockerfiles for scheduler and worker
docker-compose.yml     local end-to-end stack (postgres + scheduler + worker)
k8s/                   Deployment (scheduler) + DaemonSet (worker) manifests
ansible/               playbook to provision a bare GPU node
```

## Why backfill matters (the core idea)

`internal/scheduler/policy.go` implements three policies behind a common
`Policy` interface:

- **FIFO** — submission order, the simplest possible baseline.
- **Priority** — higher-priority jobs first, ties broken by submit time.
- **Backfill** — like Priority, but if the highest-priority job can't fit
  anywhere right now, the scheduler keeps looking down the queue for a
  smaller job that *can* fit into currently-free capacity, instead of
  leaving GPUs idle. `policy_test.go` has a test proving this: a 24GB job
  that can't fit is skipped in favor of a 4GB job that can.

This one idea — don't block the whole queue behind the head-of-line job —
is the single biggest efficiency win LSF/SLURM offer over Kubernetes'
default scheduler, and it's the crux of what this project demonstrates.

## Running it locally

Requires Docker (and optionally an NVIDIA GPU + NVIDIA Container Toolkit —
without one, the worker falls back to a mocked single-GPU profile so you
can still exercise the full flow):

```bash
docker compose up --build
```

Then, in another terminal (the compose file's dev token is `dev-local-token`;
use whatever you set `SCHED_TOKEN` to for a real deployment):

```bash
cd cli
export SCHED_TOKEN=dev-local-token
python3 gjob.py submit --name vecadd --gpus 1 --gpu-mem 2000 --priority 5 -- ./vector_add 1000000
python3 gjob.py list --watch
```

The scheduler's HTTP API requires this shared secret as `Authorization:
Bearer <token>` on every endpoint except `/healthz` — it refuses to start
without `SCHED_TOKEN` set. The worker agent enforces the same secret on its
own `/run` endpoint, since that endpoint executes arbitrary commands and is
the most sensitive one in the system. In Kubernetes, both sides read the
token from a Secret (see `k8s/scheduler-secret.yaml`).

Finished jobs and workers that stop heartbeating are pruned automatically
after a retention window (default 1h for jobs, 10m for dead workers) so a
long-running scheduler's in-memory state doesn't grow without bound. Tune
job retention with `JOB_RETENTION` (a Go duration, e.g. `30m`).

## Running the Go tests

```bash
go mod tidy
go test ./...
```

`internal/scheduler/policy_test.go` covers the backfill and priority
ordering logic without needing any real infrastructure running.

## Roadmap / what's stubbed vs real

- **Real today:** scheduler core, policy logic (with tests), REST API,
  worker agent (compiles and links, HTTP server + subprocess execution),
  CUDA kernel, Postgres schema, Docker/Compose, k8s manifests, Ansible
  playbook.
- **Simplified for scope:** the worker runs jobs as host subprocesses
  rather than launching a sandboxed container per job; the scheduler keeps
  state in memory rather than persisting to the Postgres schema provided;
  there's a single scheduler replica (no leader election yet).
- **Natural next steps:** wire the scheduler to Postgres for durable state
  and crash recovery, add per-job container sandboxing on the worker
  (`docker run` instead of a raw subprocess), add a `Preempt` capability to
  the Backfill policy so a finished small job's memory is reclaimed
  immediately rather than at the next tick, and add leader election for a
  highly-available scheduler.
