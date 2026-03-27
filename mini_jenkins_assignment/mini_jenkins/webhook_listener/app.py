"""
webhook_listener/app.py
─────────────────────────────────────────────────────────────────────
Service 1: Webhook Listener
  - Exposes POST /webhook
  - Validates the incoming payload
  - Deduplicates by commit SHA (idempotency)
  - Converts WebhookPayload → JobRequest
  - Forwards to the Job Scheduler
  - Publishes JOB_RECEIVED to the event bus

Run:   uvicorn webhook_listener.app:app --port 8001 --reload

ASSIGNMENT TASKS (implement the four TODOs below)
────────────────────────────────────────────────────
TODO-1: implement _compute_priority()
  Map branch name → JobPriority:
    "main" or "master"       → JobPriority.MAIN_BRANCH
    branch starts with "pr/" → JobPriority.PR
    anything else            → JobPriority.FEATURE

TODO-2: implement _is_duplicate()
  Check if commit_sha is already in seen_shas set.
  If yes, return True (caller will respond 409 Conflict).
  If no, add it to seen_shas and return False.
  NOTE: in production you'd use Redis. In-memory is fine for this course.

TODO-3: complete receive_webhook()
  Wire together the helper functions:
    1. Parse body as WebhookPayload
    2. Check for duplicate → 409 if so
    3. Build a JobRequest (call _build_job_request)
    4. Forward to scheduler (call _forward_to_scheduler)
    5. Publish JOB_RECEIVED event to bus
    6. Return 202 Accepted with the job_id

TODO-4: implement _forward_to_scheduler()
  Use httpx.AsyncClient to POST the job to:
    http://localhost:8002/jobs
  The body is job.model_dump() serialised as JSON.
  Handle connection errors gracefully — log and raise HTTPException 503.

TESTING
─────────
curl -X POST http://localhost:8001/webhook \
  -H "Content-Type: application/json" \
  -d '{
    "repo": "acme/frontend",
    "branch": "main",
    "commit_sha": "abc123def456",
    "commit_msg": "fix login bug",
    "pusher": "alice"
  }'
"""

from __future__ import annotations
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import httpx
from fastapi import FastAPI, HTTPException
from contextlib import asynccontextmanager

from shared.models import (
    WebhookPayload, JobRequest, JobPriority,
    PipelineEvent, EventType
)
from event_bus.bus import bus


# ─────────────────────────────────────────────
# State (in-memory for the assignment)
# ─────────────────────────────────────────────
seen_shas: set[str] = set()


# ─────────────────────────────────────────────
# App lifecycle
# ─────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    await bus.start()
    yield
    await bus.stop()

app = FastAPI(title="Webhook Listener", lifespan=lifespan)


# ─────────────────────────────────────────────
# Helper functions (you implement these)
# ─────────────────────────────────────────────

def _compute_priority(branch: str) -> JobPriority:
    """
    TODO-1: Map branch name to a JobPriority.
    Hint: branch.lower() for case-insensitive comparison.
    """
    b = branch.lower()
    if b in {"main", "master"}:
      return JobPriority.MAIN_BRANCH
    if b.startswith("pr/"):
      return JobPriority.PR
    return JobPriority.FEATURE


def _is_duplicate(commit_sha: str) -> bool:
    """
    TODO-2: Idempotency check.
    Return True if already seen, False (and record it) if new.
    """
    if commit_sha in seen_shas:
      return True
    seen_shas.add(commit_sha)
    return False


def _build_job_request(payload: WebhookPayload) -> JobRequest:
    """
    Already implemented — study this to understand the mapping.
    This is how a raw webhook becomes a structured job envelope.
    """
    return JobRequest(
        repo=payload.repo,
        branch=payload.branch,
        commit_sha=payload.commit_sha,
        commit_msg=payload.commit_msg,
        pusher=payload.pusher,
        pipeline_file=payload.pipeline_file,
        priority=_compute_priority(payload.branch),
        agent_labels=_infer_labels(payload.repo),
    )


def _infer_labels(repo: str) -> list[str]:
    """
    Simple heuristic: guess required agent capabilities from repo name.
    In real Jenkins, labels come from the Jenkinsfile 'agent { label "..." }' block.
    """
    labels = ["linux"]
    if "frontend" in repo or "node" in repo:
        labels.append("node")
    elif "python" in repo or "api" in repo:
        labels.append("python")
    elif "java" in repo or "service" in repo:
        labels.append("java")
    return labels


async def _forward_to_scheduler(job: JobRequest) -> None:
    """
    TODO-4: POST the job to the scheduler service.
    URL: http://localhost:8002/jobs
    On connection error: raise HTTPException(503, "Scheduler unavailable")
    """
    try:
      async with httpx.AsyncClient(timeout=10.0) as client:
        response = await client.post(
          "http://localhost:8002/jobs",
          json=job.model_dump(mode="json"),
        )
    except httpx.RequestError as ex:
      print(f"[webhook] scheduler unavailable: {ex}")
      raise HTTPException(status_code=503, detail="Scheduler unavailable")

    if response.status_code >= 400:
      detail = response.text or "Scheduler rejected job"
      raise HTTPException(status_code=response.status_code, detail=detail)


# ─────────────────────────────────────────────
# Routes
# ─────────────────────────────────────────────

@app.get("/health")
async def health():
    return {"service": "webhook-listener", "status": "ok"}


@app.post("/webhook", status_code=202)
async def receive_webhook(payload: WebhookPayload):
    """
    TODO-3: Wire everything together.
    Steps:
      1. _is_duplicate check → 409 if True
      2. _build_job_request(payload)
      3. _forward_to_scheduler(job)
      4. bus.publish(PipelineEvent(event_type=EventType.JOB_RECEIVED, job_id=job.job_id, payload={...}))
      5. return {"accepted": True, "job_id": job.job_id}
    """
    if _is_duplicate(payload.commit_sha):
      raise HTTPException(status_code=409, detail="Duplicate commit_sha")

    job = _build_job_request(payload)
    await _forward_to_scheduler(job)

    await bus.publish(
      PipelineEvent(
        event_type=EventType.JOB_RECEIVED,
        job_id=job.job_id,
        payload={
          "repo": job.repo,
          "branch": job.branch,
          "commit_sha": job.commit_sha,
          "priority": job.priority.name,
        },
      )
    )

    return {"accepted": True, "job_id": job.job_id}
