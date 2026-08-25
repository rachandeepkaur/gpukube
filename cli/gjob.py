#!/usr/bin/env python3
"""gjob — a bsub/sbatch-flavored CLI for the GPU Job Orchestrator.

Examples:
    gjob submit --name matmul --gpus 1 --gpu-mem 4000 --priority 5 -- ./vector_add 1000000
    gjob status <job_id>
    gjob list
    gjob list --watch

Configure the scheduler address with SCHED_ADDR (default http://localhost:8080).
Configure the shared auth secret with SCHED_TOKEN (must match the scheduler's).
"""
import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request

SCHED_ADDR = os.environ.get("SCHED_ADDR", "http://localhost:8080")
SCHED_TOKEN = os.environ.get("SCHED_TOKEN", "")


def _request(method: str, path: str, payload: dict | None = None) -> dict:
    url = f"{SCHED_ADDR}{path}"
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Content-Type": "application/json"}
    if SCHED_TOKEN:
        headers["Authorization"] = f"Bearer {SCHED_TOKEN}"
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            body = resp.read()
            return json.loads(body) if body else {}
    except urllib.error.HTTPError as e:
        if e.code == 401:
            print("error: unauthorized — set SCHED_TOKEN to match the scheduler's shared secret",
                  file=sys.stderr)
        else:
            print(f"error from scheduler at {SCHED_ADDR}: {e}", file=sys.stderr)
        sys.exit(1)
    except urllib.error.URLError as e:
        print(f"error contacting scheduler at {SCHED_ADDR}: {e}", file=sys.stderr)
        sys.exit(1)


def cmd_submit(args: argparse.Namespace) -> None:
    command = " ".join(args.command)
    if not command:
        print("error: no command given after --", file=sys.stderr)
        sys.exit(2)

    payload = {
        "name": args.name,
        "command": command,
        "priority": args.priority,
        "resources": {
            "gpu_count": args.gpus,
            "gpu_mem_mb": args.gpu_mem,
            "cpu_cores": args.cpus,
            "mem_mb": args.mem,
        },
    }
    job = _request("POST", "/jobs", payload)
    print(f"submitted job {job['id']}  ({job['name']}, priority={job['priority']})")


def cmd_status(args: argparse.Namespace) -> None:
    job = _request("GET", f"/jobs/{args.job_id}")
    _print_job_row(job, header=True)


def cmd_list(args: argparse.Namespace) -> None:
    def show_once():
        jobs = _request("GET", "/jobs")
        jobs.sort(key=lambda j: j.get("submitted_at", ""))
        _print_job_row(None, header=True)
        for job in jobs:
            _print_job_row(job)

    if not args.watch:
        show_once()
        return

    try:
        while True:
            os.system("clear")
            show_once()
            time.sleep(args.interval)
    except KeyboardInterrupt:
        pass


def _print_job_row(job: dict | None, header: bool = False) -> None:
    cols = ["ID", "NAME", "STATE", "PRIORITY", "GPU_MEM_MB", "WORKER"]
    if header:
        print("{:<38} {:<14} {:<10} {:<9} {:<11} {:<12}".format(*cols))
        return
    print("{:<38} {:<14} {:<10} {:<9} {:<11} {:<12}".format(
        job["id"], job["name"][:14], job["state"], job["priority"],
        job["resources"]["gpu_mem_mb"], job.get("worker_id", "-") or "-",
    ))


def main() -> None:
    parser = argparse.ArgumentParser(prog="gjob", description=__doc__,
                                      formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_submit = sub.add_parser("submit", help="submit a job (like bsub/sbatch)")
    p_submit.add_argument("--name", default="job")
    p_submit.add_argument("--gpus", type=int, default=1)
    p_submit.add_argument("--gpu-mem", type=int, default=1000, help="GPU memory in MB")
    p_submit.add_argument("--cpus", type=int, default=1)
    p_submit.add_argument("--mem", type=int, default=1024, help="host memory in MB")
    p_submit.add_argument("--priority", type=int, default=0)
    p_submit.add_argument("command", nargs=argparse.REMAINDER,
                           help="command to run, prefixed with --, e.g. -- ./vector_add 1000000")
    p_submit.set_defaults(func=cmd_submit)

    p_status = sub.add_parser("status", help="show one job's status (like bjobs -l)")
    p_status.add_argument("job_id")
    p_status.set_defaults(func=cmd_status)

    p_list = sub.add_parser("list", help="list all jobs (like bjobs/squeue)")
    p_list.add_argument("--watch", action="store_true", help="refresh continuously")
    p_list.add_argument("--interval", type=float, default=2.0)
    p_list.set_defaults(func=cmd_list)

    args = parser.parse_args()
    # argparse.REMAINDER keeps a leading "--" token; strip it if present.
    if getattr(args, "command", None) and args.command and args.command[0] == "--":
        args.command = args.command[1:]
    args.func(args)


if __name__ == "__main__":
    main()
