"""Unit tests for the exactly-once detector enqueue path (Redis lock + BullMQ)."""

import json
import threading
from datetime import datetime
from unittest.mock import MagicMock

import pytest

import worker.detector_tasks as dt

PROJECT = "proj-1"
TRACE = "aa" * 16


class FakeRedis:
    """Dict-backed Redis stand-in with atomic SET NX and the compare-and-delete
    Lua script used for token-checked lock release."""

    def __init__(self):
        self.store: dict[str, bytes] = {}
        self._mutex = threading.Lock()

    def set(self, key, value, nx=False, ex=None):
        if isinstance(value, str):
            value = value.encode()
        with self._mutex:
            if nx and key in self.store:
                return None
            self.store[key] = value
            return True

    def get(self, key):
        with self._mutex:
            return self.store.get(key)

    def eval(self, script, numkeys, key, arg):
        if isinstance(arg, str):
            arg = arg.encode()
        with self._mutex:
            if self.store.get(key) == arg:
                del self.store[key]
                return 1
            return 0


@pytest.fixture()
def fake_redis(monkeypatch):
    r = FakeRedis()
    monkeypatch.setattr(dt, "_get_redis", lambda: r)
    return r


@pytest.fixture()
def mock_add_job(monkeypatch):
    mock = MagicMock()
    monkeypatch.setattr(dt, "_add_bullmq_job", mock)
    return mock


def _detector(detector_id, sample_rate=100, conditions=None):
    return {"id": detector_id, "sample_rate": sample_rate, "conditions": conditions or []}


def _patch_detectors(monkeypatch, detectors):
    monkeypatch.setattr(dt, "_get_active_detectors", lambda project_id: detectors)


def _patch_summaries(monkeypatch, summaries):
    monkeypatch.setattr(dt, "_get_trace_summaries", lambda project_id, trace_ids: summaries)


def _lock_state(fake_redis, project_id=PROJECT, trace_id=TRACE):
    raw = fake_redis.store.get(dt._lock_key(project_id, trace_id))
    return json.loads(raw) if raw is not None else None


# ── Primary path: root-bearing batch ────────────────────────────────────


class TestPrimaryEnqueue:
    def test_root_trace_enqueues_one_job_and_marks_pending(
        self, fake_redis, mock_add_job, monkeypatch
    ):
        """Conditions + deterministic sampling select detectors; one delayed job is added."""
        _patch_detectors(
            monkeypatch,
            [
                _detector("d-pass", sample_rate=100),
                _detector("d-sampled-out", sample_rate=0),
                _detector(
                    "d-cond-fail",
                    sample_rate=100,
                    conditions=[{"field": "environment", "op": "=", "value": "production"}],
                ),
            ],
        )
        _patch_summaries(monkeypatch, {TRACE: {"environment": "staging"}})

        dt.enqueue_detector_runs(PROJECT, {TRACE})

        mock_add_job.assert_called_once_with(
            f"{PROJECT}--{TRACE}",
            {
                "traceId": TRACE,
                "detectorIds": ["d-pass"],
                "projectId": PROJECT,
            },
        )
        state = _lock_state(fake_redis)
        assert state["state"] == "pending"
        assert state["detector_ids"] == ["d-pass"]
        assert state["token"]

    def test_non_root_batch_enqueues_nothing(self, fake_redis, mock_add_job, monkeypatch):
        """GROUND TRUTH (exactly-once): only the root-bearing batch enqueues. A
        later batch whose trace is NOT in traces_with_root claims nothing and
        adds no job, so a multi-batch trace is never enqueued more than once."""
        _patch_detectors(monkeypatch, [_detector("d1")])
        _patch_summaries(monkeypatch, {})

        # No root span arrived in this batch → nothing to enqueue.
        dt.enqueue_detector_runs(PROJECT, set())

        mock_add_job.assert_not_called()
        assert _lock_state(fake_redis) is None

    def test_duplicate_root_delivery_noops(self, fake_redis, mock_add_job, monkeypatch):
        """Second root delivery loses the NX claim — exactly one job ever added."""
        _patch_detectors(monkeypatch, [_detector("d1")])
        _patch_summaries(monkeypatch, {})

        dt.enqueue_detector_runs(PROJECT, {TRACE})
        first_value = fake_redis.store[dt._lock_key(PROJECT, TRACE)]

        dt.enqueue_detector_runs(PROJECT, {TRACE})

        assert mock_add_job.call_count == 1
        assert fake_redis.store[dt._lock_key(PROJECT, TRACE)] == first_value

    def test_sampled_out_is_sticky(self, fake_redis, mock_add_job, monkeypatch):
        """A no-sample decision is recorded and a replay must not re-roll it."""
        _patch_detectors(monkeypatch, [_detector("d1", sample_rate=0)])
        _patch_summaries(monkeypatch, {})

        dt.enqueue_detector_runs(PROJECT, {TRACE})
        assert _lock_state(fake_redis)["state"] == "sampled_out"
        first_value = fake_redis.store[dt._lock_key(PROJECT, TRACE)]

        dt.enqueue_detector_runs(PROJECT, {TRACE})

        mock_add_job.assert_not_called()
        assert fake_redis.store[dt._lock_key(PROJECT, TRACE)] == first_value

    def test_no_active_detectors_marks_sampled_out(self, fake_redis, mock_add_job, monkeypatch):
        _patch_detectors(monkeypatch, [])

        dt.enqueue_detector_runs(PROJECT, {TRACE})

        mock_add_job.assert_not_called()
        assert _lock_state(fake_redis)["state"] == "sampled_out"

    def test_bad_trace_does_not_drop_rest_of_batch(self, fake_redis, mock_add_job, monkeypatch):
        """A malformed condition only drops the offending trace."""
        other = "bb" * 16
        _patch_detectors(
            monkeypatch,
            [_detector("d1", conditions=[{"field": "cost", "op": ">", "value": "not-a-number"}])],
        )
        _patch_summaries(monkeypatch, {TRACE: {"cost": 5}, other: {}})

        dt.enqueue_detector_runs(PROJECT, {TRACE, other})

        # TRACE raises in float(); `other` has cost missing -> condition False -> sampled_out.
        assert mock_add_job.call_count == 0
        assert _lock_state(fake_redis, trace_id=other)["state"] == "sampled_out"

    def test_concurrent_claims_enqueue_exactly_once(self, fake_redis, monkeypatch):
        added = []
        monkeypatch.setattr(dt, "_add_bullmq_job", lambda job_id, data: added.append(job_id))
        _patch_detectors(monkeypatch, [_detector("d1")])
        _patch_summaries(monkeypatch, {})

        threads = [
            threading.Thread(target=dt.enqueue_detector_runs, args=(PROJECT, {TRACE}))
            for _ in range(8)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert added == [f"{PROJECT}--{TRACE}"]
        assert _lock_state(fake_redis)["state"] == "pending"


# ── Detector-scoped historical backfill ─────────────────────────────────


class TestDetectorBackfill:
    def test_normalizes_json_conditions_from_database(self):
        parsed = [{"field": "environment", "op": "=", "value": "prod"}]

        assert dt._normalize_conditions(None) == []
        assert dt._normalize_conditions(parsed) == parsed
        assert dt._normalize_conditions(json.dumps(parsed)) == parsed
        assert dt._normalize_conditions(json.dumps({"field": "environment"})) == []
        assert dt._normalize_conditions({"field": "environment"}) == []

    def test_get_backfill_trace_ids_queries_bounded_window(self, monkeypatch):
        class FakeResult:
            def __init__(self):
                self.result_rows = [("trace-2",), ("trace-1",)]

        class FakeClickHouse:
            def __init__(self):
                self.calls = []

            def query(self, sql, parameters):
                self.calls.append((sql, parameters))
                return FakeResult()

        fake_ch = FakeClickHouse()
        monkeypatch.setattr("db.clickhouse.client.get_clickhouse_client", lambda: fake_ch)
        start = datetime(2026, 7, 1)
        end = datetime(2026, 7, 8)

        trace_ids = dt._get_backfill_trace_ids(PROJECT, start, end, 250)

        assert trace_ids == ["trace-2", "trace-1"]
        sql, params = fake_ch.calls[0]
        assert "FROM traces" in sql
        assert "GROUP BY trace_id" in sql
        assert "LIMIT {limit:UInt32}" in sql
        assert params == {
            "project_id": PROJECT,
            "start_after": start,
            "end_before": end,
            "limit": 250,
        }

    def test_get_detector_for_backfill_returns_normalized_detector(self, monkeypatch):
        conditions = [{"field": "environment", "op": "=", "value": "prod"}]

        class FakeCursor:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return None

            def execute(self, sql, params):
                self.sql = sql
                self.params = params

            def fetchone(self):
                return ("det-1", 75, True, json.dumps(conditions))

        class FakeConn:
            def __init__(self):
                self.cursor_obj = FakeCursor()
                self.closed = False

            def cursor(self):
                return self.cursor_obj

            def close(self):
                self.closed = True

        conn = FakeConn()
        monkeypatch.setattr("psycopg2.connect", lambda url: conn)

        detector = dt._get_detector_for_backfill(PROJECT, "det-1")

        assert detector == {
            "id": "det-1",
            "sample_rate": 75,
            "enabled": True,
            "conditions": conditions,
        }
        assert "WHERE d.project_id = %s AND d.id = %s" in conn.cursor_obj.sql
        assert conn.cursor_obj.params == (PROJECT, "det-1")
        assert conn.closed is True

    def test_get_detector_for_backfill_returns_none_when_missing(self, monkeypatch):
        class FakeCursor:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return None

            def execute(self, sql, params):
                pass

            def fetchone(self):
                return None

        class FakeConn:
            def __init__(self):
                self.closed = False

            def cursor(self):
                return FakeCursor()

            def close(self):
                self.closed = True

        conn = FakeConn()
        monkeypatch.setattr("psycopg2.connect", lambda url: conn)

        assert dt._get_detector_for_backfill(PROJECT, "missing") is None
        assert conn.closed is True

    def test_backfill_job_id_is_detector_scoped(self):
        assert dt._backfill_job_id("proj", "trace", "det") == "proj--trace--det"

    def test_enqueue_only_matching_sampled_traces(self, monkeypatch):
        monkeypatch.setattr(
            dt,
            "_get_detector_for_backfill",
            lambda project_id, detector_id: {
                "id": detector_id,
                "enabled": True,
                "sample_rate": 100,
                "conditions": [{"field": "environment", "op": "=", "value": "prod"}],
            },
        )
        _patch_summaries(
            monkeypatch,
            {
                "trace-1": {"environment": "prod"},
                "trace-2": {"environment": "dev"},
            },
        )
        jobs = []
        monkeypatch.setattr(
            dt,
            "_add_bullmq_job",
            lambda job_id, data, delay_ms=0: jobs.append((job_id, data, delay_ms)),
        )

        result = dt.enqueue_detector_backfill(
            PROJECT,
            "det-1",
            ["trace-1", "trace-2"],
        )

        assert result == {"considered": 2, "enqueued": 1, "skipped": 1}
        assert jobs == [
            (
                "proj-1--trace-1--det-1",
                {"traceId": "trace-1", "detectorIds": ["det-1"], "projectId": PROJECT},
                0,
            )
        ]

    def test_disabled_detector_skips_all(self, monkeypatch):
        monkeypatch.setattr(
            dt,
            "_get_detector_for_backfill",
            lambda project_id, detector_id: {
                "id": detector_id,
                "enabled": False,
                "sample_rate": 100,
                "conditions": [],
            },
        )
        monkeypatch.setattr(
            dt,
            "_add_bullmq_job",
            lambda job_id, data, delay_ms=0: pytest.fail("should not enqueue"),
        )

        result = dt.enqueue_detector_backfill(PROJECT, "det-1", ["trace-1"])

        assert result == {"considered": 1, "enqueued": 0, "skipped": 1}

    def test_existing_detector_with_empty_window_returns_zero_without_querying_summaries(
        self, monkeypatch
    ):
        monkeypatch.setattr(
            dt,
            "_get_detector_for_backfill",
            lambda project_id, detector_id: {
                "id": detector_id,
                "enabled": True,
                "sample_rate": 100,
                "conditions": [],
            },
        )
        monkeypatch.setattr(
            dt,
            "_get_trace_summaries",
            MagicMock(side_effect=AssertionError("should not query summaries")),
        )

        result = dt.enqueue_detector_backfill(PROJECT, "det-1", [])

        assert result == {"considered": 0, "enqueued": 0, "skipped": 0}

    def test_missing_detector_raises(self, monkeypatch):
        monkeypatch.setattr(
            dt,
            "_get_detector_for_backfill",
            lambda project_id, detector_id: None,
        )

        with pytest.raises(LookupError):
            dt.enqueue_detector_backfill(PROJECT, "missing", ["trace-1"])

    def test_missing_detector_raises_even_without_traces(self, monkeypatch):
        monkeypatch.setattr(
            dt,
            "_get_detector_for_backfill",
            lambda project_id, detector_id: None,
        )

        with pytest.raises(LookupError):
            dt.enqueue_detector_backfill(PROJECT, "missing", [])


# ── Failure release (token-checked) ─────────────────────────────────────


class TestFailureRelease:
    def test_enqueue_failure_releases_lock_and_allows_reclaim(
        self, fake_redis, mock_add_job, monkeypatch
    ):
        _patch_detectors(monkeypatch, [_detector("d1")])
        _patch_summaries(monkeypatch, {})

        mock_add_job.side_effect = RuntimeError("redis down")
        dt.enqueue_detector_runs(PROJECT, {TRACE})
        assert dt._lock_key(PROJECT, TRACE) not in fake_redis.store

        mock_add_job.side_effect = None
        dt.enqueue_detector_runs(PROJECT, {TRACE})
        assert mock_add_job.call_count == 2
        assert _lock_state(fake_redis)["state"] == "pending"

    def test_failure_release_refuses_foreign_lock_value(self, fake_redis, monkeypatch):
        """If another actor replaced the lock mid-attempt, the failing attempt
        must not delete the successor's state."""
        _patch_detectors(monkeypatch, [_detector("d1")])
        _patch_summaries(monkeypatch, {})
        key = dt._lock_key(PROJECT, TRACE)
        foreign = json.dumps({"state": "pending", "detector_ids": ["other"], "token": "zzz"})

        def hijack_then_fail(job_id, data):
            fake_redis.store[key] = foreign.encode()
            raise RuntimeError("boom")

        monkeypatch.setattr(dt, "_add_bullmq_job", hijack_then_fail)
        dt.enqueue_detector_runs(PROJECT, {TRACE})

        assert fake_redis.store[key] == foreign.encode()

    def test_release_helper_only_deletes_matching_value(self):
        r = FakeRedis()
        r.set("k", "value-a")
        dt._release_lock_if_value(r, "k", "value-b")
        assert r.store["k"] == b"value-a"
        dt._release_lock_if_value(r, "k", "value-a")
        assert "k" not in r.store


# ── Deterministic sampling ──────────────────────────────────────────────


class TestDeterministicSampling:
    def test_same_pair_always_same_decision(self):
        first = dt._sample_passes(TRACE, "det-1", 50)
        assert all(dt._sample_passes(TRACE, "det-1", 50) == first for _ in range(20))

    def test_rate_extremes(self):
        assert dt._sample_passes(TRACE, "det-1", 100) is True
        assert dt._sample_passes(TRACE, "det-1", 0) is False

    def test_none_rate_never_samples(self):
        assert dt._sample_passes(TRACE, "det-1", None) is False

    def test_out_of_range_rate_is_clamped(self):
        # Negative clamps to 0 (never), above 100 clamps to 100 (always).
        assert dt._sample_passes(TRACE, "det-1", -5) is False
        assert dt._sample_passes(TRACE, "det-1", 150) is True

    def test_distribution_close_to_rate(self):
        n = 2000
        hits = sum(dt._sample_passes(f"trace-{i}", "det-x", 30) for i in range(n))
        assert 0.26 < hits / n < 0.34


# ── BullMQ helper ───────────────────────────────────────────────────────


class TestAddBullmqJob:
    def test_adds_delayed_job_with_dedup_id_and_closes(self, monkeypatch):
        queues = []

        class FakeQueue:
            def __init__(self, name, opts=None):
                self.name = name
                self.opts = opts
                self.added = []
                self.closed = False
                queues.append(self)

            async def add(self, name, data, opts):
                self.added.append((name, data, opts))

            async def close(self):
                self.closed = True

        monkeypatch.setattr("bullmq.Queue", FakeQueue)

        data = {"traceId": TRACE, "detectorIds": ["d1"], "projectId": PROJECT}
        dt._add_bullmq_job(f"{PROJECT}--{TRACE}", data)

        assert len(queues) == 1
        queue = queues[0]
        assert queue.name == dt.DETECTOR_RUN_QUEUE
        assert "connection" in queue.opts
        assert queue.closed is True
        assert queue.added == [
            (
                "detect",
                data,
                {
                    "jobId": f"{PROJECT}--{TRACE}",
                    "delay": 60000,
                    "attempts": 5,
                    "backoff": {"type": "exponential", "delay": 5000},
                    "removeOnComplete": 100,
                    "removeOnFail": 50,
                },
            )
        ]


# ── Top-level guard ─────────────────────────────────────────────────────


class TestTopLevelGuard:
    def test_empty_trace_ids_noop(self, monkeypatch):
        monkeypatch.setattr(
            dt, "_get_redis", MagicMock(side_effect=AssertionError("should not connect"))
        )
        dt.enqueue_detector_runs(PROJECT, set())

    def test_never_raises(self, monkeypatch):
        monkeypatch.setattr(dt, "_get_redis", MagicMock(side_effect=RuntimeError("redis down")))
        dt.enqueue_detector_runs(PROJECT, {TRACE})
