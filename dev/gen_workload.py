"""Add a synthetic event workload to a LOCAL ClearML server through the events batch API.

Creates (or reuses) tasks named scale-NNNN in one project and adds the given number of events spread over them:
scalars, console logs, plots and debug sample events. Meant to size-test endpoints, so it refuses non-local servers.

usage: gen_workload.py --events 250000 [--tasks 300] [--project scale-test] [--url http://localhost:8008]
Credentials come from CLEARML_API_ACCESS_KEY / CLEARML_API_SECRET_KEY or the CLEARML_CONFIG_FILE SDK config.
Only the standard library is used.
"""

import argparse
import base64
import json
import os
import random
import re
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlparse
from urllib.request import Request, urlopen

MIX = (
    ("training_stats_scalar", 0.60),
    ("log", 0.30),
    ("plot", 0.03),
    ("training_debug_image", 0.07),
)
WORDS = "batch epoch loss accuracy gradient checkpoint validation warning shard worker queue tensor step".split()
BATCH = 5000
MAX_TASKS_PER_BATCH = 500


def credentials():
    key, secret = os.environ.get("CLEARML_API_ACCESS_KEY"), os.environ.get(
        "CLEARML_API_SECRET_KEY"
    )
    if not (key and secret):
        text = open(os.environ["CLEARML_CONFIG_FILE"]).read()
        key = re.search(r'access_key"?\s*[:=]\s*"([^"]+)', text).group(1)
        secret = re.search(r'secret_key"?\s*[:=]\s*"([^"]+)', text).group(1)
    return key, secret


class Api:
    def __init__(self, url):
        self.url = url.rstrip("/")
        auth = Request(f"{self.url}/auth.login", method="POST")
        auth.add_header(
            "Authorization",
            "Basic " + base64.b64encode(":".join(credentials()).encode()).decode(),
        )
        self.token = json.load(urlopen(auth))["data"]["token"]

    def call(self, endpoint, body=None, lines=None):
        data = (
            "\n".join(json.dumps(i) for i in lines) if lines else json.dumps(body or {})
        )
        req = Request(f"{self.url}/{endpoint}", data=data.encode(), method="POST")
        req.add_header("Authorization", f"Bearer {self.token}")
        req.add_header(
            "Content-Type", "application/json-lines" if lines else "application/json"
        )
        return json.load(urlopen(req, timeout=300))["data"]


def event(rng, kind, task, i, ts):
    base = {"task": task, "type": kind, "iter": i, "timestamp": ts, "worker": "gen"}
    if kind == "training_stats_scalar":
        return {
            **base,
            "metric": f"m{i % 6}",
            "variant": f"v{i % 3}",
            "value": rng.random(),
        }
    if kind == "log":
        return {
            **base,
            "level": "info",
            "msg": " ".join(rng.choices(WORDS, k=rng.randint(3, 30))) + "\n",
        }
    if kind == "plot":
        pts = [[rng.random(), rng.random()] for _ in range(rng.randint(20, 200))]
        plot = {
            "data": [
                {"type": "scatter", "x": [p[0] for p in pts], "y": [p[1] for p in pts]}
            ],
            "layout": {},
        }
        return {
            **base,
            "metric": "plot",
            "variant": f"p{i % 4}",
            "plot_str": json.dumps(plot),
        }
    return {
        **base,
        "metric": "samples",
        "variant": f"img{i % 5}",
        "url": f"http://files.local/{task}/{i}.png",
    }


def make_batch(rng, tasks, weights, counters, size):
    """Events of random tasks (a few heavy ones), mixed types, a unique iteration and timestamp per task."""
    kinds = rng.choices([k for k, _ in MIX], weights=[w for _, w in MIX], k=size)
    batch = []
    # a batch that spans more than about a thousand tasks gets rejected as having invalid task ids
    chosen = rng.sample(range(len(tasks)), min(len(tasks), MAX_TASKS_PER_BATCH))
    for kind, task in zip(
        kinds,
        rng.choices(
            [tasks[i] for i in chosen], weights=[weights[i] for i in chosen], k=size
        ),
    ):
        counters[task] += 1
        batch.append(
            event(
                rng,
                kind,
                task,
                counters[task],
                int(time.time() * 1000) + counters[task],
            )
        )
    return batch


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--events", type=int, required=True, help="events to add")
    p.add_argument("--tasks", type=int, default=300, help="tasks to spread them over")
    p.add_argument("--project", default="scale-test")
    p.add_argument(
        "--url", default=os.environ.get("CLEARML_API_URL", "http://localhost:8008")
    )
    p.add_argument("--workers", type=int, default=4)
    p.add_argument("--seed", type=int, default=int(time.time()))
    args = p.parse_args()
    if urlparse(args.url).hostname not in ("localhost", "127.0.0.1"):
        sys.exit(
            f"refusing to generate a workload against non-local server {args.url!r}"
        )

    api = Api(args.url)
    found = api.call(
        "projects.get_all",
        {"name": f"^{re.escape(args.project)}$", "only_fields": ["id"]},
    )["projects"]
    project = (
        found[0]["id"]
        if found
        else api.call("projects.create", {"name": args.project, "description": ""})[
            "id"
        ]
    )
    existing = {}
    page_no = 0
    while True:  # the server caps the page size at 500
        page = api.call(
            "tasks.get_all",
            {
                "project": [project],
                "only_fields": ["name", "id"],
                "page": page_no,
                "page_size": 500,
            },
        )["tasks"]
        existing.update((t["name"], t["id"]) for t in page)
        page_no += 1
        if len(page) < 500:
            break
    tasks = []
    for n in range(args.tasks):
        name = f"scale-{n:04d}"
        tid = (
            existing.get(name)
            or api.call(
                "tasks.create", {"name": name, "type": "training", "project": project}
            )["id"]
        )
        tasks.append(tid)

    weights = [4 if n % 20 == 0 else 1 for n in range(len(tasks))]
    rng = random.Random(args.seed)
    # the event id is task, iter, metric and variant: a random start keeps runs from overwriting each other
    counters = {t: random.randrange(10**9) for t in tasks}
    lock = threading.Lock()
    sizes = [BATCH] * (args.events // BATCH) + [args.events % BATCH]
    started, done = time.time(), 0

    def send(size):
        with lock:
            batch = make_batch(
                random.Random(rng.random()), tasks, weights, counters, size
            )
        res = api.call("events.add_batch", lines=batch)
        assert not res["errors"], res["errors_info"]
        return res["added"]

    with ThreadPoolExecutor(args.workers) as pool:
        for n, added in enumerate(pool.map(send, [s for s in sizes if s])):
            done += added
            if n % 20 == 0:
                print(
                    f"{done}/{args.events} events, {time.time() - started:.0f}s",
                    flush=True,
                )
    print(
        f"added {done} events to {len(tasks)} tasks in project {args.project} ({project}) in {time.time() - started:.0f}s"
    )


if __name__ == "__main__":
    main()
