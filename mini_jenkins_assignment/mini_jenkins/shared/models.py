"""
shared/models.py
─────────────────────────────────────────────────────────────────────
Canonical data shapes shared across all mini-Jenkins services.
Every service imports from here — never define models in two places.

ASSIGNMENT NOTES
─────────────────
These are the "contracts" between services. If you change a field here,
every service that uses it breaks — that's intentional. It teaches you
why interface stability matters in distributed systems.
"""

from __future__ import annotations
from enum import Enum
from typing import Optional
from pydantic import BaseModel, Field
from datetime import datetime
import uuid


# ─────────────────────────────────────────────
# Enums
# ─────────────────────────────────────────────

class JobStatus(str, Enum):
    PENDING   = "pending"    # in the queue, not yet picked up
    RUNNING   = "running"    # pipeline engine is executing it
    SUCCESS   = "success"    # all stages passed
    FAILED    = "failed"     # at least one stage failed
    CANCELLED = "cancelled"  # manually cancelled or evicted


class JobPriority(int, Enum):
    """
    Lower number = higher priority (min-heap friendly).
    ASSIGNMENT: The scheduler's priority queue should dequeue
    lower numbers first.
    """
    MAIN_BRANCH = 1   # pushes to main/master
    PR          = 2   # pull request builds
    FEATURE     = 3   # feature branch builds
    SCHEDULED   = 4   # nightly / cron builds


class EventType(str, Enum):
    JOB_RECEIVED   = "job.received"    # webhook listener created a job
    JOB_QUEUED     = "job.queued"      # scheduler put it in the queue
    JOB_DISPATCHED = "job.dispatched"  # scheduler sent it to the engine
    STAGE_STARTED  = "stage.started"   # pipeline engine started a stage
    STAGE_DONE     = "stage.done"      # pipeline engine finished a stage
    JOB_DONE       = "job.done"        # pipeline engine finished the whole job


# ─────────────────────────────────────────────
# Core domain objects
# ─────────────────────────────────────────────

class WebhookPayload(BaseModel):
    """
    Raw payload received from GitHub / any SCM.
    The webhook listener validates and normalises this into a JobRequest.

    ASSIGNMENT: Your webhook listener must:
      1. Accept POST /webhook
      2. Parse this payload
      3. Reject payloads with a duplicate commit_sha (idempotency)
      4. Convert it to a JobRequest and forward to the scheduler
    """
    repo:        str   = Field(..., description="e.g. 'acme/frontend'")
    branch:      str   = Field(..., description="e.g. 'main' or 'feature/login'")
    commit_sha:  str   = Field(..., description="40-char git SHA")
    commit_msg:  str   = Field("", description="first line of commit message")
    pusher:      str   = Field("", description="github username who pushed")
    pipeline_file: str = Field("Jenkinsfile", description="path to the Jenkinsfile in the repo")


class JobRequest(BaseModel):
    """
    Normalised job envelope. This is what the scheduler works with.
    It is NOT the Jenkinsfile — it is just a pointer + metadata.

    ASSIGNMENT: Understand the distinction:
      job_id       → unique ID you generate (uuid4)
      repo/branch  → where to find the code
      pipeline_file → path inside the repo, default "Jenkinsfile"
      priority     → computed from branch name (main=1, PR=2, feature=3)
      agent_labels → capabilities required, e.g. ["python", "linux"]
    """
    job_id:       str          = Field(default_factory=lambda: str(uuid.uuid4()))
    repo:         str
    branch:       str
    commit_sha:   str
    commit_msg:   str          = ""
    pusher:       str          = ""
    pipeline_file: str         = "Jenkinsfile"
    priority:     JobPriority  = JobPriority.FEATURE
    agent_labels: list[str]    = Field(default_factory=list)
    received_at:  datetime     = Field(default_factory=datetime.utcnow)
    status:       JobStatus    = JobStatus.PENDING


class StageDefinition(BaseModel):
    """
    One stage parsed out of a Jenkinsfile.
    The pipeline engine builds a list of these from the Jenkinsfile.

    ASSIGNMENT: Your pipeline engine's Jenkinsfile parser must
    produce a list[StageDefinition] from a dict/YAML config.
    You don't need to parse real Groovy — use YAML as your
    'Jenkinsfile' format for this course.
    """
    name:     str
    commands: list[str]             # shell commands to run in order
    depends:  list[str] = []        # stage names this stage depends on (DAG)
    env:      dict[str, str] = {}   # environment variables for this stage


class BuildResult(BaseModel):
    """
    Final result emitted by the pipeline engine when a job completes.
    """
    job_id:     str
    status:     JobStatus
    stages:     dict[str, JobStatus]   # stage_name -> status
    started_at: Optional[datetime]     = None
    ended_at:   Optional[datetime]     = None
    logs:       dict[str, list[str]]   = {}   # stage_name -> list of log lines


# ─────────────────────────────────────────────
# Event bus envelope
# ─────────────────────────────────────────────

class PipelineEvent(BaseModel):
    """
    Every state change published to the event bus uses this envelope.
    Subscribers (dashboard, notification service, build history) only
    need to parse this — they never call other services directly.

    ASSIGNMENT: Your event bus must:
      1. Allow any service to publish(event: PipelineEvent)
      2. Allow any service to subscribe(event_type, callback)
      3. Call all registered callbacks when a matching event arrives
    """
    event_id:   str       = Field(default_factory=lambda: str(uuid.uuid4()))
    event_type: EventType
    job_id:     str
    payload:    dict      = {}     # varies by event_type — see EventType docs
    timestamp:  datetime  = Field(default_factory=datetime.utcnow)
