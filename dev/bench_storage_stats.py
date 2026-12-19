"""Time organization.get_storage_stats on a LOCAL server: cold (refresh) and cached, workspace wide and for one project.

usage: bench_storage_stats.py [--url http://localhost:8009] [--project scale-test] [--es http://localhost:9200]
With --es the composite aggregations of the endpoint are also run directly, to print the Elasticsearch took in ms.
Credentials as in gen_workload.py.
"""

import argparse
import json
import re
import sys
import time
from urllib.parse import urlparse
from urllib.request import Request, urlopen

from gen_workload import Api


def timed(api, body):
    started = time.perf_counter()
    data = api.call("organization.get_storage_stats", body)
    return time.perf_counter() - started, data


def scope_total(data, project, scope):
    if scope == "workspace":
        return data["total"]
    return next(p for p in data["projects"] if p["id"] == project)["total"]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--url", default="http://localhost:8009")
    p.add_argument("--project", default="scale-test")
    p.add_argument("--es")
    p.add_argument("--runs", type=int, default=3)
    args = p.parse_args()
    if urlparse(args.url).hostname not in ("localhost", "127.0.0.1"):
        sys.exit(f"refusing to benchmark non-local server {args.url!r}")
    api = Api(args.url)
    project = api.call(
        "projects.get_all",
        {"name": f"^{re.escape(args.project)}$", "only_fields": ["id"]},
    )["projects"][0]["id"]

    for scope, extra in (("workspace", {}), ("project", {"project": project})):
        cold = [
            timed(api, {"top_entities": 10, "refresh": True, **extra})
            for _ in range(args.runs)
        ]
        warm = [timed(api, {"top_entities": 10, **extra})[0] for _ in range(args.runs)]
        data = cold[-1][1]
        print(
            f"{scope:9} cold first {cold[0][0]:6.2f}s  repeat {min(t for t, _ in cold[1:]):6.2f}s  "
            f"cached {min(warm) * 1000:6.1f}ms  "
            f"events {sum(scope_total(data, project, scope)['events_count'].values())}"
        )
    if args.es:
        task_aggs = {
            "composite": {
                "composite": {
                    "size": 1000,
                    "sources": [{"task": {"terms": {"field": "task"}}}],
                }
            },
            "terms": {"terms": {"field": "task", "size": 10000}},
        }
        for t in ("training_stats_scalar", "log", "plot", "training_debug_image"):
            took = {}
            for kind, agg in task_aggs.items():
                body = json.dumps({"size": 0, "aggs": {"tasks": agg}}).encode()
                req = Request(
                    f"{args.es}/events-{t}-*/_search?request_cache=false",
                    data=body,
                    headers={"Content-Type": "application/json"},
                )
                took[kind] = json.load(urlopen(req))["took"]
            print(
                f"es {t:24} took composite {took['composite']} ms, terms {took['terms']} ms"
            )


if __name__ == "__main__":
    main()
