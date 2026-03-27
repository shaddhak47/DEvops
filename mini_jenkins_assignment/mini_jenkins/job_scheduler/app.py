"""
job_scheduler/app.py
─────────────────────────────────────────────────────────────────────
Service 2: Job Scheduler + Priority Queue
  - Receives jobs from the webhook listener (POST /jobs)
  - Maintains a priority min-heap queue
  - Dispatches jobs to the pipeline engine (POST to engine /run)
  - Enforces per-repo concurrency limits
  - Publishes JOB_QUEUED and JOB_DISPATCHED events

Run:   uvicorn job_scheduler.app:app --port 8002 --reload

ASSIGNMENT TASKS (implement the five TODOs below)
────────────────────────────────────────────────────
TODO-1: implement enqueue()
  Push a (priority, job) tuple onto self._heap using heapq.heappush.
  The heap is a min-heap — lower priority number = dequeued first.
  Also increment self._queue_size.

TODO-2: implement dequeue()
  Pop from self._heap using heapq.heappop.
  Return the JobRequest (second element of the tuple).
  Return None if the heap is empty.
  Decrement self._queue_size.

TODO-3: implement _concurrency_check()
  Look up self._running_per_repo[job.repo].
  If it's >= MAX_CONCURRENT_PER_REPO (2), return False (blocked).
  Otherwise return True and increment the counter.

TODO-4: implement accept_job() route
  1. Parse incoming JobRequest
  2. _concurrency_check — if blocked, return 429 with a retry hint
  3. enqueue the job
  4. publish JOB_QUEUED event
  5. trigger _try_dispatch() as a background task
  6. return 201 with job_id and queue position

TODO-5: implement _try_dispatch()
  This is the core dispatch loop:
  1. dequeue() the next job
  2. If None, return (queue empty)
  3. POST job to pipeline engine at http://localhost:8003/run
  4. On success: increment running counter, publish JOB_DISPATCHED
  5. On failure: re-enqueue the job (it goes back in the queue)
"""

from __future__ import annotations
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import heapq
import asyncio
import httpx
import json
from datetime import datetime
from collections import defaultdict
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse

from shared.models import JobRequest, JobStatus, PipelineEvent, EventType
from event_bus.bus import bus


# ─────────────────────────────────────────────
# Config
# ─────────────────────────────────────────────
MAX_CONCURRENT_PER_REPO = 2
PIPELINE_ENGINE_URL = "http://localhost:8003/run"


# In-memory job state store used by scheduler and event callbacks.
job_store: dict[str, dict] = {}


# ─────────────────────────────────────────────
# Scheduler state
# ─────────────────────────────────────────────
class Scheduler:
    """
    Priority-queue-backed job scheduler.

    The heap stores (priority_int, job) tuples.
    heapq is a min-heap, so priority=1 (MAIN_BRANCH) always pops first.

    ASSIGNMENT NOTE:
    Python's heapq compares tuples lexicographically.
    If two jobs have the same priority, it will try to compare the
    JobRequest objects — which will fail. Fix this by using a
    tie-breaker counter as the second element:
        (priority_int, counter, job)
    Increment counter on every enqueue.
    """

    def __init__(self):
        self._heap: list[tuple] = []
        self._counter: int = 0          # tie-breaker
        self._queue_size: int = 0
        self._running_per_repo: dict[str, int] = defaultdict(int)
        self._lock = asyncio.Lock()

    def enqueue(self, job: JobRequest) -> None:
        """
        TODO-1: Push onto the min-heap.
        Use (job.priority.value, self._counter, job) as the tuple.
        Increment self._counter and self._queue_size.
        """
        heapq.heappush(self._heap, (job.priority.value, self._counter, job))
        self._counter += 1
        self._queue_size += 1

    def dequeue(self) -> JobRequest | None:
        """
        TODO-2: Pop the highest-priority job.
        Return None if empty. Decrement self._queue_size.
        The job is the THIRD element of the tuple (index 2).
        """
        if not self._heap:
            return None
        _priority, _counter, job = heapq.heappop(self._heap)
        self._queue_size -= 1
        return job

    def _concurrency_check(self, job: JobRequest) -> bool:
        """
        TODO-3: Check if this repo is already at its concurrency limit.
        Return True if the job CAN proceed, False if it must wait.
        If True, also increment self._running_per_repo[job.repo].
        """
        running = self._running_per_repo[job.repo]
        if running >= MAX_CONCURRENT_PER_REPO:
            return False
        self._running_per_repo[job.repo] += 1
        return True

    def release(self, repo: str) -> None:
        """
        Called by pipeline engine callback when a job finishes.
        Decrements the running counter for that repo.
        Already implemented — study how this closes the semaphore loop.
        """
        if self._running_per_repo[repo] > 0:
            self._running_per_repo[repo] -= 1
        print(f"[scheduler] released slot for {repo} "
              f"(now {self._running_per_repo[repo]} running)")

    @property
    def queue_size(self) -> int:
        return self._queue_size

    @property
    def running(self) -> dict[str, int]:
        return dict(self._running_per_repo)


scheduler = Scheduler()


# ─────────────────────────────────────────────
# App lifecycle
# ─────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    await bus.start()
    # subscribe to JOB_DONE so we can release concurrency slots
    bus.subscribe(EventType.JOB_DONE, _on_job_done)
    bus.subscribe(EventType.JOB_DISPATCHED, _on_job_dispatched)
    bus.subscribe(EventType.STAGE_STARTED, _on_stage_started)
    bus.subscribe(EventType.STAGE_DONE, _on_stage_done)
    bus.subscribe(EventType.JOB_DONE, _on_job_store_done)
    yield
    await bus.stop()

app = FastAPI(title="Job Scheduler", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=[
        "http://localhost:8080",
        "http://127.0.0.1:8080",
    ],
    allow_methods=["*"],
    allow_headers=["*"],
)


# ─────────────────────────────────────────────
# Event handlers
# ─────────────────────────────────────────────
async def _on_job_done(event: PipelineEvent) -> None:
    """
    When the pipeline engine finishes a job, release the concurrency slot.
    This is the event-driven feedback loop: engine publishes, scheduler reacts.
    """
    repo = event.payload.get("repo", "")
    if repo:
        scheduler.release(repo)
        # Try to dispatch the next waiting job for this repo
        asyncio.create_task(_try_dispatch())


async def _on_job_dispatched(event: PipelineEvent) -> None:
    record = job_store.get(event.job_id)
    if record is None:
        return
    record["status"] = "running"
    record["started_at"] = datetime.utcnow().isoformat()


async def _on_stage_started(event: PipelineEvent) -> None:
    record = job_store.get(event.job_id)
    if record is None:
        return

    stage_name = event.payload.get("stage")
    if stage_name:
        record["stages"][stage_name] = "running"


async def _on_stage_done(event: PipelineEvent) -> None:
    record = job_store.get(event.job_id)
    if record is None:
        return

    stage_name = event.payload.get("stage")
    stage_status = event.payload.get("status")
    if stage_name and stage_status:
        record["stages"][stage_name] = stage_status


async def _on_job_store_done(event: PipelineEvent) -> None:
    record = job_store.get(event.job_id)
    if record is None:
        return

    status = event.payload.get("status")
    if status:
        record["status"] = status
    record["ended_at"] = datetime.utcnow().isoformat()


# ─────────────────────────────────────────────
# Dispatch logic
# ─────────────────────────────────────────────
async def _try_dispatch() -> None:
    """
    TODO-5: Attempt to dispatch the next job in the queue.

    Algorithm:
      1. dequeue() → if None, return
      2. _concurrency_check(job) → if False, re-enqueue and return
         (the slot will be freed when a running job finishes via _on_job_done)
      3. POST to PIPELINE_ENGINE_URL using httpx
      4. On HTTP success (2xx): publish JOB_DISPATCHED event
      5. On any error: re-enqueue the job, log the error

    IMPORTANT: wrap in scheduler._lock to prevent race conditions
    when multiple dispatches run concurrently.
    """
    async with scheduler._lock:
        job = scheduler.dequeue()
        if job is None:
            return

        if not scheduler._concurrency_check(job):
            scheduler.enqueue(job)
            return

        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                response = await client.post(
                    PIPELINE_ENGINE_URL,
                    json=job.model_dump(mode="json"),
                )
                response.raise_for_status()

            await bus.publish(
                PipelineEvent(
                    event_type=EventType.JOB_DISPATCHED,
                    job_id=job.job_id,
                    payload={"repo": job.repo, "branch": job.branch},
                )
            )
        except Exception as ex:
            scheduler.release(job.repo)
            scheduler.enqueue(job)
            print(f"[scheduler] dispatch failed for {job.job_id}: {ex}")


def _dashboard_payload() -> dict[str, list[dict]]:
    jobs = list(job_store.values())
    return {
        "queued": [job for job in jobs if job.get("status") == "queued"],
        "running": [job for job in jobs if job.get("status") == "running"],
        "done": [job for job in jobs if job.get("status") in ("success", "failed")],
    }


async def _events_stream():
    while True:
        payload = _dashboard_payload()
        yield f"data: {json.dumps(payload)}\n\n"
        await asyncio.sleep(1)


# ─────────────────────────────────────────────
# Routes
# ─────────────────────────────────────────────

@app.get("/health")
async def health():
    return {
        "service": "job-scheduler",
        "status": "ok",
        "queue_size": scheduler.queue_size,
        "running": scheduler.running,
    }


@app.get("/queue")
async def queue_status():
    """Inspect the current queue. Useful for debugging."""
    return {
        "queue_size": scheduler.queue_size,
        "running_per_repo": scheduler.running,
        "max_concurrent_per_repo": MAX_CONCURRENT_PER_REPO,
    }


@app.get("/dashboard")
async def dashboard():
    return _dashboard_payload()


@app.get("/jobs/{job_id}")
async def get_job(job_id: str):
    record = job_store.get(job_id)
    if record is None:
        raise HTTPException(status_code=404, detail="Job not found")
    return record


@app.get("/events")
async def events():
    return StreamingResponse(_events_stream(), media_type="text/event-stream")


@app.post("/jobs", status_code=201)
async def accept_job(job: JobRequest, background_tasks: BackgroundTasks):
    """
    TODO-4: Accept a job from the webhook listener.

    Steps:
      1. _concurrency_check — if blocked return 429:
         {"detail": "Concurrency limit reached", "retry_after_seconds": 30}
      2. scheduler.enqueue(job)
      3. await bus.publish(PipelineEvent(event_type=EventType.JOB_QUEUED, ...))
      4. background_tasks.add_task(_try_dispatch)
      5. return {"queued": True, "job_id": job.job_id,
                  "position": scheduler.queue_size,
                  "priority": job.priority.name}
    """
    job_store[job.job_id] = {
        "job_id": job.job_id,
        "repo": job.repo,
        "branch": job.branch,
        "commit_sha": job.commit_sha,
        "status": "queued",
        "stages": {},
        "queued_at": datetime.utcnow().isoformat(),
        "started_at": None,
        "ended_at": None,
    }

    if scheduler.running.get(job.repo, 0) >= MAX_CONCURRENT_PER_REPO:
        raise HTTPException(
            status_code=429,
            detail={"detail": "Concurrency limit reached", "retry_after_seconds": 30},
        )

    scheduler.enqueue(job)

    await bus.publish(
        PipelineEvent(
            event_type=EventType.JOB_QUEUED,
            job_id=job.job_id,
            payload={"repo": job.repo, "branch": job.branch},
        )
    )

    background_tasks.add_task(_try_dispatch)

    return {
        "queued": True,
        "job_id": job.job_id,
        "position": scheduler.queue_size,
        "priority": job.priority.name,
    }
