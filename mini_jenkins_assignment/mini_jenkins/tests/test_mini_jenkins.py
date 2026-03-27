"""
tests/test_mini_jenkins.py
─────────────────────────────────────────────────────────────────────
Test suite for the mini-Jenkins assignment.
Run: pytest tests/ -v

Each test is independent — you can run them one by one as you
implement each TODO. Tests are ordered to match the build order:
  1. models          (no code to write, just verify understanding)
  2. event bus       (TODOs 1-3 in bus.py)
  3. webhook listener (TODOs 1-4 in webhook_listener/app.py)
  4. job scheduler   (TODOs 1-5 in job_scheduler/app.py)
  5. pipeline engine (TODOs 1-4 in pipeline_engine/app.py)
"""

from __future__ import annotations
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import asyncio
import pytest
import pytest_asyncio
from unittest.mock import AsyncMock, patch
from fastapi.testclient import TestClient

from shared.models import (
    WebhookPayload, JobRequest, JobPriority, JobStatus,
    StageDefinition, PipelineEvent, EventType
)


# ═══════════════════════════════════════════
# 1. MODELS
# ═══════════════════════════════════════════

class TestModels:
    def test_job_request_gets_a_uuid(self):
        job = JobRequest(repo="acme/api", branch="main", commit_sha="abc123")
        assert len(job.job_id) == 36   # uuid4 format

    def test_job_priority_ordering(self):
        """Main branch must sort before PR, PR before feature (min-heap)."""
        assert JobPriority.MAIN_BRANCH < JobPriority.PR
        assert JobPriority.PR < JobPriority.FEATURE

    def test_pipeline_event_has_unique_id(self):
        e1 = PipelineEvent(event_type=EventType.JOB_QUEUED, job_id="x")
        e2 = PipelineEvent(event_type=EventType.JOB_QUEUED, job_id="x")
        assert e1.event_id != e2.event_id


# ═══════════════════════════════════════════
# 2. EVENT BUS
# ═══════════════════════════════════════════

class TestEventBus:
    @pytest.mark.asyncio
    async def test_subscribe_and_publish(self):
        from event_bus.bus import EventBus
        bus = EventBus()
        await bus.start()

        received = []

        async def handler(event: PipelineEvent):
            received.append(event)

        bus.subscribe(EventType.JOB_QUEUED, handler)

        event = PipelineEvent(event_type=EventType.JOB_QUEUED, job_id="test-1")
        await bus.publish(event)
        await asyncio.sleep(0.05)   # let dispatch loop run

        assert len(received) == 1
        assert received[0].job_id == "test-1"
        await bus.stop()

    @pytest.mark.asyncio
    async def test_wrong_event_type_not_delivered(self):
        from event_bus.bus import EventBus
        bus = EventBus()
        await bus.start()

        received = []
        bus.subscribe(EventType.JOB_DONE, lambda e: received.append(e))

        await bus.publish(PipelineEvent(event_type=EventType.JOB_QUEUED, job_id="x"))
        await asyncio.sleep(0.05)

        assert len(received) == 0
        await bus.stop()

    @pytest.mark.asyncio
    async def test_multiple_subscribers(self):
        from event_bus.bus import EventBus
        bus = EventBus()
        await bus.start()

        calls = []
        async def h1(e): calls.append("h1")
        async def h2(e): calls.append("h2")

        bus.subscribe(EventType.STAGE_DONE, h1)
        bus.subscribe(EventType.STAGE_DONE, h2)

        await bus.publish(PipelineEvent(event_type=EventType.STAGE_DONE, job_id="y"))
        await asyncio.sleep(0.05)

        assert "h1" in calls and "h2" in calls
        await bus.stop()


# ═══════════════════════════════════════════
# 3. WEBHOOK LISTENER
# ═══════════════════════════════════════════

class TestWebhookListener:
    def _make_payload(self, branch="main", sha="abc123"):
        return {
            "repo": "acme/frontend",
            "branch": branch,
            "commit_sha": sha,
            "commit_msg": "test commit",
            "pusher": "alice",
        }

    def test_priority_main_branch(self):
        from webhook_listener.app import _compute_priority
        assert _compute_priority("main") == JobPriority.MAIN_BRANCH
        assert _compute_priority("master") == JobPriority.MAIN_BRANCH

    def test_priority_pr(self):
        from webhook_listener.app import _compute_priority
        assert _compute_priority("pr/123") == JobPriority.PR

    def test_priority_feature(self):
        from webhook_listener.app import _compute_priority
        assert _compute_priority("feature/login") == JobPriority.FEATURE

    def test_duplicate_detection(self):
        from webhook_listener import app as wl_module
        wl_module.seen_shas.clear()
        from webhook_listener.app import _is_duplicate
        assert _is_duplicate("sha-001") == False   # first time: not duplicate
        assert _is_duplicate("sha-001") == True    # second time: duplicate
        assert _is_duplicate("sha-002") == False   # different sha: not duplicate
        wl_module.seen_shas.clear()

    @pytest.mark.asyncio
    async def test_webhook_returns_202(self):
        """Full integration test — mock the scheduler call."""
        from webhook_listener.app import app, seen_shas
        seen_shas.clear()

        with patch("webhook_listener.app._forward_to_scheduler", new_callable=AsyncMock):
            with patch("webhook_listener.app.bus") as mock_bus:
                mock_bus.publish = AsyncMock()
                client = TestClient(app)
                resp = client.post("/webhook", json=self._make_payload())
                assert resp.status_code == 202
                assert "job_id" in resp.json()
        seen_shas.clear()

    @pytest.mark.asyncio
    async def test_duplicate_webhook_returns_409(self):
        from webhook_listener.app import app, seen_shas
        seen_shas.clear()
        seen_shas.add("dup-sha-999")

        client = TestClient(app)
        resp = client.post("/webhook", json=self._make_payload(sha="dup-sha-999"))
        assert resp.status_code == 409
        seen_shas.clear()


# ═══════════════════════════════════════════
# 4. JOB SCHEDULER
# ═══════════════════════════════════════════

class TestJobScheduler:
    def _make_job(self, repo="acme/api", branch="main", priority=JobPriority.MAIN_BRANCH):
        return JobRequest(repo=repo, branch=branch, commit_sha="abc", priority=priority)

    def test_enqueue_dequeue_order(self):
        from job_scheduler.app import Scheduler
        s = Scheduler()
        low  = self._make_job(priority=JobPriority.FEATURE)
        high = self._make_job(priority=JobPriority.MAIN_BRANCH)
        mid  = self._make_job(priority=JobPriority.PR)

        s.enqueue(low)
        s.enqueue(high)
        s.enqueue(mid)

        assert s.dequeue().priority == JobPriority.MAIN_BRANCH
        assert s.dequeue().priority == JobPriority.PR
        assert s.dequeue().priority == JobPriority.FEATURE

    def test_dequeue_empty_returns_none(self):
        from job_scheduler.app import Scheduler
        s = Scheduler()
        assert s.dequeue() is None

    def test_concurrency_limit(self):
        from job_scheduler.app import Scheduler, MAX_CONCURRENT_PER_REPO
        s = Scheduler()
        job = self._make_job(repo="acme/api")

        # fill up the slots
        for _ in range(MAX_CONCURRENT_PER_REPO):
            assert s._concurrency_check(job) == True

        # next one should be blocked
        assert s._concurrency_check(job) == False

    def test_release_frees_slot(self):
        from job_scheduler.app import Scheduler
        s = Scheduler()
        job = self._make_job(repo="acme/api")
        s._concurrency_check(job)
        s.release("acme/api")
        # now there should be a free slot again
        assert s._concurrency_check(job) == True

    def test_queue_size_tracks_correctly(self):
        from job_scheduler.app import Scheduler
        s = Scheduler()
        assert s.queue_size == 0
        s.enqueue(self._make_job())
        assert s.queue_size == 1
        s.enqueue(self._make_job())
        assert s.queue_size == 2
        s.dequeue()
        assert s.queue_size == 1


# ═══════════════════════════════════════════
# 5. PIPELINE ENGINE
# ═══════════════════════════════════════════

class TestPipelineEngine:
    def test_load_pipeline_returns_stages(self):
        from pipeline_engine.app import _load_pipeline
        stages = _load_pipeline("acme/frontend")
        assert stages is not None
        assert len(stages) >= 1
        assert all(isinstance(s, StageDefinition) for s in stages)

    def test_load_pipeline_unknown_repo_returns_none(self):
        from pipeline_engine.app import _load_pipeline
        assert _load_pipeline("unknown/repo") is None

    def test_topological_sort_basic(self):
        from pipeline_engine.app import _topological_sort
        stages = [
            StageDefinition(name="test",  commands=["pytest"], depends=["build"]),
            StageDefinition(name="build", commands=["make"],   depends=["install"]),
            StageDefinition(name="install", commands=["pip install"]),
        ]
        sorted_stages = _topological_sort(stages)
        names = [s.name for s in sorted_stages]
        assert names.index("install") < names.index("build")
        assert names.index("build")   < names.index("test")

    def test_topological_sort_detects_cycle(self):
        from pipeline_engine.app import _topological_sort
        stages = [
            StageDefinition(name="a", commands=["x"], depends=["b"]),
            StageDefinition(name="b", commands=["y"], depends=["a"]),
        ]
        with pytest.raises(ValueError, match="[Cc]ycle"):
            _topological_sort(stages)

    @pytest.mark.asyncio
    async def test_run_stage_success(self):
        from pipeline_engine.app import _run_stage
        stage = StageDefinition(name="hello", commands=["echo hello world"])
        status, logs = await _run_stage(stage)
        assert status == JobStatus.SUCCESS
        assert any("hello world" in line for line in logs)

    @pytest.mark.asyncio
    async def test_run_stage_failure(self):
        from pipeline_engine.app import _run_stage
        stage = StageDefinition(name="fail", commands=["exit 1"])
        status, logs = await _run_stage(stage)
        assert status == JobStatus.FAILED
