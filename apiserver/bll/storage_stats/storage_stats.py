import math
import time
from collections import defaultdict
from itertools import islice
from datetime import datetime, timezone
from dataclasses import dataclass, field
from typing import Optional, Sequence, Mapping, Iterator
from uuid import uuid4

from boltons.iterutils import chunked_iter
from elasticsearch import Elasticsearch
from redis.exceptions import LockError

from apiserver.bll.event.event_common import (
    EventType,
    get_index_name,
    search_company_events,
)
from apiserver.config_repo import config
from apiserver.database.errors import translate_errors_context
from apiserver.database.model.model import Model
from apiserver.database.model.project import Project
from apiserver.database.model.task.task import Task
from apiserver.es_factory import es_factory
from apiserver.redis_manager import redman
from apiserver.utilities.json import dumps, loads
from apiserver.utilities.dicts import nested_get

log = config.logger(__file__)

EVENT_TYPES: Mapping[str, EventType] = {
    "scalars": EventType.metrics_scalar,
    "plots": EventType.metrics_plot,
    "logs": EventType.task_log,
    "debug_samples": EventType.metrics_image,
}
PAGE_SIZE = 1000
LOCK_SECONDS = 300
TERMS_SIZE = 10000

METHOD = (
    "Event counts are exact document counts per task or model (Elasticsearch terms aggregation on the "
    "task field of the company event indices). Event bytes: the primary store size of each event index "
    "(index stats) is shared between the tasks in proportion to their documents, for plots in proportion to "
    "the stored plot length, so the per type totals equal the real index sizes, including space of deleted "
    "documents that was not merged yet. Per task and per project bytes are an apportionment, not a "
    "measurement. Artifact bytes are the content_size recorded on the output artifacts. Model files and "
    "debug sample files are not read."
)


@dataclass
class Usage:
    count: dict = field(default_factory=lambda: defaultdict(int))
    bytes: dict = field(default_factory=lambda: defaultdict(float))
    artifacts_count: int = 0
    artifacts_bytes: int = 0

    def add(self, other: "Usage"):
        for t in EVENT_TYPES:
            self.count[t] += other.count[t]
            self.bytes[t] += other.bytes[t]
        self.artifacts_count += other.artifacts_count
        self.artifacts_bytes += other.artifacts_bytes

    @property
    def metrics_bytes(self) -> int:
        return round(sum(self.bytes.values()))

    @property
    def total_bytes(self) -> int:
        return self.metrics_bytes + self.artifacts_bytes

    def to_dict(self) -> dict:
        return {
            "events_count": {t: self.count[t] for t in EVENT_TYPES},
            "events_bytes": {t: round(self.bytes[t]) for t in EVENT_TYPES},
            "metrics_bytes": self.metrics_bytes,
            "artifacts_count": self.artifacts_count,
            "artifacts_bytes": self.artifacts_bytes,
            "total_bytes": self.total_bytes,
        }


class ComputedEntities:
    """The entities of a fresh computation, sorted by size"""

    def __init__(self, entities: Sequence[dict], project_ids: Optional[set]):
        self._entities = {e["id"]: e for e in entities}
        self._project_ids = project_ids

    def top(self, count: int) -> list:
        entities = (
            e
            for e in self._entities.values()
            if self._project_ids is None or e["project"] in self._project_ids
        )
        return list(islice(entities, count))

    def get(self, ids: Sequence[str]) -> list:
        return [self._entities.get(i) for i in ids]


class CachedEntities:
    """The entities of a cached computation, read from redis only as far as a request needs them"""

    def __init__(self, redis, key: str, project: Optional[str]):
        self._redis = redis
        self._key = key
        self._project = project

    def top(self, count: int) -> list:
        if count < 1:
            return []
        ids = self._redis.zrevrange(
            f"{self._key}/top/{self._project or ''}", 0, count - 1
        )
        return [e for e in self.get([i.decode() for i in ids]) if e]

    def get(self, ids: Sequence[str]) -> list:
        found = self._redis.hmget(f"{self._key}/entities", ids) if ids else []
        return [loads(e) if e else None for e in found]


class StorageStats:
    def __init__(self, es: Elasticsearch = None, redis=None):
        self.es = es or es_factory.connect("events")
        self.redis = redis or redman.connection("apiserver")

    @property
    def _cache_expiration_seconds(self) -> int:
        return config.get(
            "services.organization.storage_stats.cache_expiration_seconds", 60
        )

    def _iter_task_docs(self, company_id: str, event_type: EventType):
        """Yield (task id, docs count, plot length sum).

        A terms aggregation without sub aggregations is answered by Elasticsearch from the term statistics, so its
        cost does not grow with the number of events, unlike a composite aggregation that reads every document.
        The tasks are split in hash partitions to stay within the bucket limit. Only plots need the plot_len sum.
        """
        with_plot_len = event_type == EventType.metrics_plot
        cardinality = search_company_events(
            self.es,
            company_id,
            event_type,
            {
                "size": 0,
                "aggs": {
                    "tasks": {
                        "cardinality": {"field": "task", "precision_threshold": 40000}
                    }
                },
            },
        )["aggregations"]["tasks"]["value"]
        # the cardinality is approximate and the partitions are not equally full: a partition that does not fit
        # in TERMS_SIZE buckets is detected from sum_other_doc_count and the work is redone with twice as many
        partitions = max(1, math.ceil(cardinality * 1.5 / TERMS_SIZE))
        while True:
            found = []
            for partition in range(partitions):
                terms = {"field": "task", "size": TERMS_SIZE}
                if partitions > 1:
                    terms["include"] = {
                        "partition": partition,
                        "num_partitions": partitions,
                    }
                aggs = {"tasks": {"terms": terms}}
                if with_plot_len:
                    aggs["tasks"]["aggs"] = {"plot_len": {"sum": {"field": "plot_len"}}}
                agg = search_company_events(
                    self.es, company_id, event_type, {"size": 0, "aggs": aggs}
                )["aggregations"]["tasks"]
                if agg["sum_other_doc_count"]:
                    break
                found.extend(
                    (
                        b["key"],
                        b["doc_count"],
                        b["plot_len"]["value"] if with_plot_len else 0,
                    )
                    for b in agg["buckets"]
                )
            else:
                yield from found
                return
            partitions *= 2

    def _index_stats(self, company_id: str, event_type: EventType) -> dict:
        index = get_index_name(company_id, event_type.value)
        if not self.es.indices.exists(index=index):
            return {"store_bytes": 0, "docs": 0, "deleted_docs": 0}
        primaries = self.es.indices.stats(index=index, metric=["store", "docs"])[
            "_all"
        ]["primaries"]
        return {
            "store_bytes": nested_get(primaries, ("store", "size_in_bytes"), 0),
            "docs": nested_get(primaries, ("docs", "count"), 0),
            "deleted_docs": nested_get(primaries, ("docs", "deleted"), 0),
        }

    def _events_usage(self, company_id: str) -> tuple:
        """Return per task-or-model-id usage (events only) and index stats by type."""
        usages: dict = defaultdict(Usage)
        indices = {}
        for name, event_type in EVENT_TYPES.items():
            indices[name] = stats = self._index_stats(company_id, event_type)
            if not stats["docs"]:
                continue
            docs = list(self._iter_task_docs(company_id, event_type))
            use_plot_len = name == "plots" and any(d[2] for d in docs)
            weights = {
                task: (plot_len if use_plot_len else count)
                for task, count, plot_len in docs
            }
            total_weight = sum(weights.values()) or 1
            for task, count, _ in docs:
                usages[task].count[name] += count
                usages[task].bytes[name] += (
                    stats["store_bytes"] * weights[task] / total_weight
                )
        return usages, indices

    @staticmethod
    def _artifacts_usage(company_id: str) -> Mapping[str, Usage]:
        pipeline = [
            {
                "$match": {
                    "company": company_id,
                    "execution.artifacts": {"$exists": True},
                }
            },
            {"$project": {"artifact": {"$objectToArray": "$execution.artifacts"}}},
            {"$unwind": "$artifact"},
            {"$match": {"artifact.v.mode": {"$ne": "input"}}},
            {
                "$group": {
                    "_id": "$_id",
                    "count": {"$sum": 1},
                    "bytes": {"$sum": {"$ifNull": ["$artifact.v.content_size", 0]}},
                }
            },
        ]
        return {
            r["_id"]: Usage(artifacts_count=r["count"], artifacts_bytes=r["bytes"])
            for r in Task.aggregate(pipeline)
        }

    @staticmethod
    def _entities(company_id: str, ids: Sequence[str]) -> Iterator[tuple]:
        """Yield (id, name, type, project) of the existing tasks and models among ids."""
        # raw documents: building a mongoengine document per entity costs more than the rest of the computation
        for cls, type_ in ((Task, "task"), (Model, "model")):
            for chunk in chunked_iter(ids, PAGE_SIZE):
                for e in (
                    cls.objects(company=company_id, id__in=chunk)
                    .only("name", "project")
                    .as_pymongo()
                ):
                    yield e["_id"], e.get("name"), type_, e.get("project")

    def _compute(self, company_id: str) -> dict:
        started = time.time()
        with translate_errors_context():
            events, indices = self._events_usage(company_id)
            artifacts = self._artifacts_usage(company_id)

        # tasks without events are only known through artifacts: both sets are resolved together
        usages: dict = defaultdict(Usage)
        for source in (events, artifacts):
            for entity_id, usage in source.items():
                usages[entity_id].add(usage)

        total = Usage()
        orphaned = Usage()
        unassigned = Usage()
        by_project: dict = defaultdict(Usage)
        entities = {}
        for entity_id, name, type_, project_id in self._entities(
            company_id, list(usages)
        ):
            entities[entity_id] = {
                "id": entity_id,
                "name": name,
                "type": type_,
                "project": project_id,
            }
            (by_project[project_id] if project_id else unassigned).add(
                usages[entity_id]
            )
        for entity_id, usage in usages.items():
            total.add(usage)
            if entity_id not in entities:
                orphaned.add(usage)

        projects = list(
            Project.objects(company=company_id).only("id", "name", "parent", "path")
        )
        rolled: dict = defaultdict(Usage)
        for p in projects:
            for pid in (*(p.path or ()), p.id):
                rolled[pid].add(by_project[p.id])

        return {
            "method": METHOD,
            "version": uuid4().hex,
            "as_of": datetime.now(timezone.utc).isoformat(),
            "compute_seconds": round(time.time() - started, 2),
            "total": total.to_dict(),
            "unassigned": unassigned.to_dict(),
            "orphaned": orphaned.to_dict(),
            "indices": indices,
            "projects": [
                {
                    "id": p.id,
                    "name": p.name,
                    "parent": p.parent,
                    "path": list(p.path or ()),
                    "own": by_project[p.id].to_dict(),
                    "total": rolled[p.id].to_dict(),
                }
                for p in projects
            ],
            "entities": [
                {**e, "usage": usages[e["id"]].to_dict()}
                for e in sorted(
                    entities.values(),
                    key=lambda e: usages[e["id"]].total_bytes,
                    reverse=True,
                )
            ],
        }

    def _store(self, key: str, data: dict, expiration_seconds: int):
        """Cache the computation as redis keys so that a request reads only what it needs: the summary,
        a hash with the details of each entity and sorted sets of the entity ids by size (for the whole
        company and for each project with its sub-projects). The keys of each computation carry its own
        version, so concurrent computations never mix their data and a reader never meets a partly written
        one. The summary is written last and expires first, it names the version whose keys are complete.
        """
        prefix = f"{key}/{data['version']}"
        paths = {p["id"]: [*p["path"], p["id"]] for p in data["projects"]}
        details = f"{prefix}/entities"
        ranks: dict = defaultdict(dict)
        for e in data["entities"]:
            for project in ("", *paths.get(e["project"], ())):
                ranks[f"{prefix}/top/{project}"][e["id"]] = e["usage"]["total_bytes"]

        previous = self.redis.get(key)
        pipe = self.redis.pipeline(transaction=False)
        for chunk in chunked_iter(data["entities"], PAGE_SIZE):
            pipe.hset(details, mapping={e["id"]: dumps(e) for e in chunk})
        for rank_key, scores in ranks.items():
            for chunk in chunked_iter(list(scores.items()), PAGE_SIZE):
                pipe.zadd(rank_key, dict(chunk))
        for k in (details, *ranks):
            pipe.expire(k, expiration_seconds + 5)
        pipe.execute()
        summary = {k: v for k, v in data.items() if k != "entities"}
        self.redis.setex(key, expiration_seconds, dumps(summary))
        self._retire(key, previous)

    def _retire(self, key: str, summary: Optional[bytes]):
        """Let the keys of the computation that was just replaced expire soon, so that repeated refreshes do not
        pile up copies of the cache. The grace time covers the requests that are still reading them.
        """
        old = loads(summary) if summary else None
        if not old or "version" not in old:
            return
        prefix = f"{key}/{old['version']}"
        pipe = self.redis.pipeline(transaction=False)
        for k in (
            f"{prefix}/entities",
            *(f"{prefix}/top/{p}" for p in ("", *(p["id"] for p in old["projects"]))),
        ):
            pipe.expire(k, 10)
        pipe.execute()

    def _read_cache(
        self, key: str, project: Optional[str], newer_than: Optional[float] = None
    ):
        """Return the cached summary and its entities, or None if there is none (or one that started before newer_than)"""
        cached = self.redis.get(key)
        data = loads(cached) if cached else None
        if not data or "version" not in data:  # no version: written by an older release
            return None
        if newer_than:
            as_of = data["as_of"]  # the json loader turns date strings into datetimes
            if not isinstance(as_of, datetime):
                as_of = datetime.fromisoformat(as_of)
            # a computation that started before the request may have missed what the client just wrote
            if as_of.timestamp() - data["compute_seconds"] < newer_than:
                return None
        entities = CachedEntities(self.redis, f"{key}/{data.pop('version')}", project)
        return data, entities

    def _compute_and_store(self, key: str, company_id: str, project: Optional[str]):
        data = self._compute(company_id)
        if self._cache_expiration_seconds > 0:
            self._store(key, data, self._cache_expiration_seconds)
        scope = None
        if project:
            scope = {
                p["id"]
                for p in data["projects"]
                if project in p["path"] or p["id"] == project
            }
        data.pop("version")
        return data, ComputedEntities(data.pop("entities"), scope)

    def _compute_once(
        self,
        key: str,
        company_id: str,
        project: Optional[str],
        newer_than: Optional[float],
    ):
        """A computation reads the whole company from Elasticsearch, so those of one company run one at a time:
        requests that arrive while it runs (the cache expired, or several refreshes) wait for it and use its
        result, instead of each repeating the work."""
        if self._cache_expiration_seconds <= 0:
            return self._compute_and_store(key, company_id, project)
        lock = self.redis.lock(
            f"{key}/lock", timeout=LOCK_SECONDS, blocking_timeout=LOCK_SECONDS
        )
        locked = lock.acquire()
        try:
            return (
                locked and self._read_cache(key, project, newer_than)
            ) or self._compute_and_store(key, company_id, project)
        finally:
            if locked:
                try:
                    lock.release()
                except LockError:  # it took longer than the lock timeout
                    pass

    def get_stats(
        self,
        company_id: str,
        project: Optional[str],
        top_entities: int,
        refresh: bool = False,
        ids: Optional[Sequence[str]] = None,
    ) -> dict:
        key = f"storage_stats/{company_id}"
        started = time.time()
        found = None if refresh else self._read_cache(key, project)
        data, entities = found or self._compute_once(
            key, company_id, project, started if refresh else None
        )

        result = {
            **data,
            "projects": [
                {k: v for k, v in p.items() if k != "path"} for p in data["projects"]
            ],
        }
        if ids:
            ids = list(dict.fromkeys(ids))
            found = entities.get(ids)
            result["entities"] = [e for e in found if e]
            result["missing_ids"] = [i for i, e in zip(ids, found) if not e]
        else:
            result["entities"] = entities.top(top_entities)
        return result
