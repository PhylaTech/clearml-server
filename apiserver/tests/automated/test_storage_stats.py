from concurrent.futures import ThreadPoolExecutor
from unittest import mock

from apiserver.apierrors import errors
from apiserver.bll.event.event_common import EventType, get_index_name
from apiserver.bll.storage_stats import StorageStats, storage_stats
from apiserver.es_factory import es_factory
from apiserver.tests.automated import TestService


class TestStorageStats(TestService):
    delete_params = dict(can_fail=True, force=True)

    def setUp(self, **kwargs):
        super().setUp(**kwargs)

    def _temp_project(self, name, **kwargs):
        return self.create_temp(
            "projects",
            name=name,
            description="",
            delete_params=self.delete_params,
            **kwargs,
        )

    def _temp_task(self, project, artifacts=None):
        return self.create_temp(
            "tasks",
            name="storage stats test",
            type="training",
            project=project,
            execution={"artifacts": artifacts or []},
            delete_params=self.delete_params,
        )

    def _events(self, task, event_type, count, **kwargs):
        return [
            {
                "worker": "test",
                "type": event_type,
                "task": task,
                "iter": i,
                "timestamp": es_factory.get_timestamp_millis(),
                "metric": "m",
                "variant": "v",
                **kwargs,
            }
            for i in range(count)
        ]

    @staticmethod
    def _by_name(res, name):
        return next(p for p in res.projects if p.name == name)

    def test_storage_stats(self):
        parent = self._temp_project("Storage stats parent")
        child = self._temp_project("Storage stats parent/child")
        empty = self._temp_project("Storage stats empty")
        artifacts = [
            dict(
                key="out1",
                type="str",
                uri="file:///a",
                content_size=1000,
                mode="output",
            ),
            dict(
                key="out2", type="str", uri="file:///b", content_size=500, mode="output"
            ),
            dict(
                key="in1", type="str", uri="file:///c", content_size=70000, mode="input"
            ),
        ]
        parent_task = self._temp_task(parent, artifacts)
        child_task = self._temp_task(child)
        events = (
            self._events(parent_task, "training_stats_scalar", 5, value=1.0)
            + self._events(child_task, "training_stats_scalar", 3, value=1.0)
            + self._events(child_task, "log", 2, msg="log line\n", level="info")
            + self._events(
                child_task, "training_debug_image", 1, url="http://files/img.png"
            )
        )
        self.api.send_batch("events.add_batch", events)

        res = self.api.organization.get_storage_stats(refresh=True)
        self.assertTrue(res.as_of)
        self.assertGreaterEqual(res.compute_seconds, 0)
        parent_stats = self._by_name(res, "Storage stats parent")
        child_stats = self._by_name(res, "Storage stats parent/child")
        empty_stats = self._by_name(res, "Storage stats empty")

        self.assertEqual(parent_stats.own.events_count.scalars, 5)
        self.assertEqual(parent_stats.own.events_count.logs, 0)
        self.assertEqual(parent_stats.own.artifacts_count, 2)
        self.assertEqual(parent_stats.own.artifacts_bytes, 1500)

        self.assertEqual(child_stats.parent, parent)
        self.assertEqual(child_stats.own.events_count.scalars, 3)
        self.assertEqual(child_stats.own.events_count.logs, 2)
        self.assertEqual(child_stats.own.events_count.debug_samples, 1)

        self.assertEqual(parent_stats.total.events_count.scalars, 8)
        self.assertEqual(parent_stats.total.events_count.logs, 2)
        self.assertEqual(parent_stats.total.artifacts_bytes, 1500)
        self.assertAlmostEqual(
            parent_stats.total.metrics_bytes,
            parent_stats.own.metrics_bytes + child_stats.total.metrics_bytes,
            delta=4,  # each part is rounded per event type
        )
        self.assertGreater(child_stats.own.events_bytes.scalars, 0)
        self.assertEqual(child_stats.own.total_bytes, child_stats.own.metrics_bytes)
        self.assertEqual(empty_stats.total.total_bytes, 0)

        # the company total includes every project, event bytes add up to the real index store size
        for event_type in ("scalars", "plots", "logs", "debug_samples"):
            index = res.indices[event_type]
            if res.total.events_count[event_type]:
                self.assertAlmostEqual(
                    res.total.events_bytes[event_type], index.store_bytes, delta=1
                )
        self.assertGreaterEqual(res.total.events_count.scalars, 8)

        # entities are ordered by size, can be limited to a project and its sub-projects
        res = self.api.organization.get_storage_stats(
            project=parent, top_entities=10, refresh=True
        )
        self.assertEqual(
            {e.id: (e.name, e.type, e.project) for e in res.entities},
            {
                parent_task: ("storage stats test", "task", parent),
                child_task: ("storage stats test", "task", child),
            },
        )
        sizes = [e.usage.total_bytes for e in res.entities]
        self.assertEqual(sizes, sorted(sizes, reverse=True))
        res = self.api.organization.get_storage_stats(project=child, top_entities=10)
        self.assertEqual([e.id for e in res.entities], [child_task])
        res = self.api.organization.get_storage_stats(top_entities=1)
        self.assertEqual(len(res.entities), 1)
        res = self.api.organization.get_storage_stats(project=empty)
        self.assertEqual(res.entities, [])

    def test_top_entities_limit(self):
        with self.api.raises(errors.bad_request.ValidationError):
            self.api.organization.get_storage_stats(top_entities=1001)

    def test_cache(self):
        project = self._temp_project("Storage stats cache")
        task = self._temp_task(project)
        self.api.send_batch(
            "events.add_batch",
            self._events(task, "training_stats_scalar", 2, value=1.0),
        )
        first = self.api.organization.get_storage_stats(refresh=True)
        self.api.send_batch(
            "events.add_batch",
            self._events(task, "training_stats_scalar", 3, value=1.0, metric="m2"),
        )

        # served from the cache: same computation, filter and limit applied on top of it
        cached = self.api.organization.get_storage_stats(
            project=project, top_entities=5
        )
        self.assertEqual(cached.as_of, first.as_of)
        self.assertEqual(
            self._by_name(cached, "Storage stats cache").own.events_count.scalars, 2
        )
        self.assertEqual([e.id for e in cached.entities], [task])

        refreshed = self.api.organization.get_storage_stats(refresh=True)
        self.assertNotEqual(refreshed.as_of, first.as_of)
        self.assertEqual(
            self._by_name(refreshed, "Storage stats cache").own.events_count.scalars, 5
        )

    def test_task_docs_partitions(self):
        project = self._temp_project("Storage stats partitions")
        tasks = [self._temp_task(project) for _ in range(5)]
        events = []
        for count, task in enumerate(tasks, start=1):
            events += self._events(task, "training_stats_scalar", count, value=1.0)
        self.api.send_batch("events.add_batch", events)
        company = self.api.users.get_current_user().user.company.id

        # partitions a fraction of the tasks of the company are filled by hash, so some of them overflow
        # and are redone. A fixed small size would take very long on a stack with many tasks.
        tasks_count = StorageStats().es.search(
            index=get_index_name(company, EventType.metrics_scalar.value),
            size=0,
            aggs={"tasks": {"cardinality": {"field": "task"}}},
        )["aggregations"]["tasks"]["value"]
        for terms_size in (max(20, tasks_count // 4), storage_stats.TERMS_SIZE):
            with mock.patch.object(storage_stats, "TERMS_SIZE", terms_size):
                docs = {
                    task: count
                    for task, count, _ in StorageStats()._iter_task_docs(
                        company, EventType.metrics_scalar
                    )
                }
            self.assertEqual(
                [docs[task] for task in tasks], [1, 2, 3, 4, 5], msg=terms_size
            )

    def test_task_docs_repartition(self):
        """A partition holding more tasks than the bucket limit is redone with twice as many partitions."""
        tasks = {f"task{i}": i + 1 for i in range(6)}
        requests = []

        def search(es, company_id, event_type, body):
            aggs = body["aggs"]["tasks"]
            if "cardinality" in aggs:
                return {"aggregations": {"tasks": {"value": 1}}}
            partitions = aggs["terms"].get("include", {}).get("num_partitions", 1)
            partition = aggs["terms"].get("include", {}).get("partition", 0)
            requests.append(partitions)
            mine = {
                t: c
                for i, (t, c) in enumerate(tasks.items())
                if i % partitions == partition
            }
            overflow = len(mine) > aggs["terms"]["size"]
            return {
                "aggregations": {
                    "tasks": {
                        "sum_other_doc_count": 1 if overflow else 0,
                        "buckets": [
                            {"key": t, "doc_count": c} for t, c in mine.items()
                        ],
                    }
                }
            }

        with mock.patch.object(
            storage_stats, "search_company_events", search
        ), mock.patch.object(storage_stats, "TERMS_SIZE", 2):
            docs = list(
                StorageStats(es=object(), redis=object())._iter_task_docs(
                    "company", EventType.metrics_scalar
                )
            )
        self.assertEqual({t: c for t, c, _ in docs}, tasks)
        self.assertEqual(sorted(set(requests)), [1, 2, 4])

    def test_ids(self):
        project = self._temp_project("Storage stats ids")
        task1 = self._temp_task(project)
        task2 = self._temp_task(project)
        empty_task = self._temp_task(project)
        model = self.create_temp(
            "models",
            name="storage stats model",
            uri="file:///a",
            labels={},
            ready=False,
            project=project,
            delete_params=self.delete_params,
        )
        unknown = "0" * 32
        events = (
            self._events(task1, "training_stats_scalar", 5, value=1.0)
            + self._events(task2, "training_stats_scalar", 2, value=1.0)
            + self._events(
                model, "training_stats_scalar", 3, value=1.0, model_event=True
            )
        )
        res = self.api.send_batch("events.add_batch", events)[1]
        self.assertEqual(res["added"], len(events))

        ids = [task2, model, empty_task, unknown, task2]
        for refresh in (True, False):
            # the second call is served from the cache
            res = self.api.organization.get_storage_stats(
                ids=ids, top_entities=0, refresh=refresh
            )
            self.assertEqual([e.id for e in res.entities], [task2, model])
            self.assertEqual(res.missing_ids, [empty_task, unknown])
            self.assertEqual(
                [(e.name, e.type, e.project) for e in res.entities],
                [
                    ("storage stats test", "task", project),
                    ("storage stats model", "model", project),
                ],
            )
            self.assertEqual(
                [e.usage.events_count.scalars for e in res.entities], [2, 3]
            )
            self.assertGreater(res.entities[1].usage.metrics_bytes, 0)

        # the ids are returned whatever the project and the limit are
        other = self._temp_project("Storage stats ids other")
        res = self.api.organization.get_storage_stats(
            ids=[task1], project=other, top_entities=0
        )
        self.assertEqual([e.id for e in res.entities], [task1])
        self.assertEqual(res.missing_ids, [])

        # models are ranked with the tasks and counted in the project totals
        res = self.api.organization.get_storage_stats(project=project, top_entities=10)
        self.assertEqual({e.id for e in res.entities}, {task1, task2, model})
        self.assertNotIn("missing_ids", res)
        self.assertEqual(
            self._by_name(res, "Storage stats ids").own.events_count.scalars, 10
        )

        # an empty list is the same as no ids
        res = self.api.organization.get_storage_stats(ids=[], top_entities=1)
        self.assertEqual(len(res.entities), 1)
        self.assertNotIn("missing_ids", res)

        with self.api.raises(errors.bad_request.ValidationError):
            self.api.organization.get_storage_stats(ids=[unknown] * 1001)

    def test_refresh_drops_deleted_entities(self):
        project = self._temp_project("Storage stats deleted")
        task = self._temp_task(project)
        self.api.send_batch(
            "events.add_batch",
            self._events(task, "training_stats_scalar", 2, value=1.0),
        )
        res = self.api.organization.get_storage_stats(project=project, refresh=True)
        self.assertEqual([e.id for e in res.entities], [task])

        self.api.tasks.delete(task=task, force=True)
        res = self.api.organization.get_storage_stats(
            project=project, ids=[task], refresh=True
        )
        self.assertEqual(res.missing_ids, [task])
        res = self.api.organization.get_storage_stats(project=project)
        self.assertEqual(res.entities, [])

    def test_concurrent_computations_do_not_mix(self):
        """A computation that finishes while others are cached must not take their entities away."""
        project = self._temp_project("Storage stats versions")
        task = self._temp_task(project)
        self.api.send_batch(
            "events.add_batch",
            self._events(task, "training_stats_scalar", 2, value=1.0),
        )
        company = self.api.users.get_current_user().user.company.id
        redis = StorageStats().redis
        key = f"storage_stats/{company}"

        first = self.api.organization.get_storage_stats(refresh=True)
        first_summary = redis.get(key)
        self.api.tasks.delete(task=task, force=True)
        second = self.api.organization.get_storage_stats(refresh=True)  # done later
        self.assertNotEqual(redis.get(key), first_summary)

        # readers that still see the summary of the first one get all of its entities
        redis.setex(key, 60, first_summary)
        res = self.api.organization.get_storage_stats(project=project)
        self.assertEqual(res.as_of, first.as_of)
        self.assertNotEqual(res.as_of, second.as_of)
        self.assertEqual([e.id for e in res.entities], [task])

    def test_concurrent_cold_calls_share_one_computation(self):
        company = self.api.users.get_current_user().user.company.id
        redis = StorageStats().redis
        redis.delete(f"storage_stats/{company}")
        with ThreadPoolExecutor(3) as pool:
            results = list(
                pool.map(
                    lambda _: self.api.organization.get_storage_stats(top_entities=0),
                    range(3),
                )
            )
        self.assertEqual(len({r.as_of for r in results}), 1)

        # a refresh waits for the computation in progress only if that started after the refresh was requested
        refreshed = self.api.organization.get_storage_stats(refresh=True)
        self.assertNotEqual(refreshed.as_of, results[0].as_of)
