"""
pipeline_engine/app.py
─────────────────────────────────────────────────────────────────────
Service 3: Pipeline Engine
  - Receives a JobRequest from the scheduler (POST /run)
  - Parses the (YAML) Jenkinsfile from a local fixture directory
  - Executes each stage's commands as subprocesses
  - Publishes STAGE_STARTED, STAGE_DONE, JOB_DONE events

Run:   uvicorn pipeline_engine.app:app --port 8003 --reload

ASSIGNMENT TASKS (implement the four TODOs below)
────────────────────────────────────────────────────
TODO-1: implement _load_pipeline()
  Read a YAML file from PIPELINES_DIR named {repo_slug}.yaml
  (repo slug = repo name with "/" replaced by "_", e.g. "acme_frontend.yaml")
  Parse it into a list[StageDefinition].
  Return None if the file doesn't exist (engine will then use the default pipeline).

  YAML format (see fixtures/ for examples):
    stages:
      - name: install
        commands: ["pip install -r requirements.txt"]
      - name: test
        commands: ["pytest tests/"]
        depends: [install]
      - name: build
        commands: ["docker build -t myapp ."]
        depends: [test]

TODO-2: implement _topological_sort()
  Given a list[StageDefinition], return them sorted so that every
  stage appears after all its dependencies.
  Use Kahn's algorithm (BFS on the dependency graph).
  Raise ValueError if a cycle is detected.

TODO-3: implement _run_stage()
  Run each command in stage.commands using asyncio.create_subprocess_shell.
  Capture stdout+stderr into a list of strings.
  Return (JobStatus.SUCCESS, log_lines) or (JobStatus.FAILED, log_lines).
  A stage fails if any command returns a non-zero exit code.

TODO-4: implement run_pipeline()
  This is the main route handler (POST /run):
  1. Load the pipeline (_load_pipeline or use DEFAULT_PIPELINE)
  2. Topological sort the stages
  3. Publish JOB_RECEIVED... wait, that was the listener's job.
     Here: publish STAGE_STARTED, run stage, publish STAGE_DONE
  4. If any stage fails, mark remaining stages as CANCELLED
  5. When all done: publish JOB_DONE with full BuildResult
  6. Return 200 immediately (fire-and-forget via BackgroundTasks)
     The actual execution happens in the background.
"""

from __future__ import annotations
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

import asyncio
import yaml
from datetime import datetime
from pathlib import Path
from contextlib import asynccontextmanager
from fastapi import FastAPI, BackgroundTasks

from shared.models import (
    JobRequest, StageDefinition, BuildResult,
    JobStatus, PipelineEvent, EventType
)
from event_bus.bus import bus


# ─────────────────────────────────────────────
# Config
# ─────────────────────────────────────────────
PIPELINES_DIR = Path(__file__).parent / "fixtures"
PIPELINES_DIR.mkdir(exist_ok=True)

DEFAULT_PIPELINE: list[StageDefinition] = [
    StageDefinition(name="checkout", commands=["echo 'Checking out code...'", "echo 'Done'"]),
    StageDefinition(name="build",    commands=["echo 'Building...'"],       depends=["checkout"]),
    StageDefinition(name="test",     commands=["echo 'Running tests...'"],  depends=["build"]),
]


# ─────────────────────────────────────────────
# App lifecycle
# ─────────────────────────────────────────────
@asynccontextmanager
async def lifespan(app: FastAPI):
    await bus.start()
    yield
    await bus.stop()

app = FastAPI(title="Pipeline Engine", lifespan=lifespan)


# ─────────────────────────────────────────────
# Pipeline loading
# ─────────────────────────────────────────────

def _load_pipeline(repo: str) -> list[StageDefinition] | None:
    """
    TODO-1: Load a YAML pipeline definition for a repo.
    Slug: repo.replace("/", "_") + ".yaml"
    Return None if not found — caller falls back to DEFAULT_PIPELINE.

    Parse each item in the YAML "stages" list into a StageDefinition.
    """
    # ── YOUR CODE HERE ──────────────────────────────────────
    raise NotImplementedError("TODO-1: implement _load_pipeline()")
    # ────────────────────────────────────────────────────────


def _topological_sort(stages: list[StageDefinition]) -> list[StageDefinition]:
    """
    TODO-2: Kahn's algorithm.
    Build adjacency list from stage.depends.
    Use a deque as the BFS frontier.
    Raise ValueError("Cycle detected") if output length != input length.

    Hint: index stages by name first, then build in-degree counts.
    """
    # ── YOUR CODE HERE ──────────────────────────────────────
    raise NotImplementedError("TODO-2: implement _topological_sort()")
    # ────────────────────────────────────────────────────────


# ─────────────────────────────────────────────
# Stage execution
# ─────────────────────────────────────────────

async def _run_stage(
    stage: StageDefinition,
    env_override: dict[str, str] | None = None,
) -> tuple[JobStatus, list[str]]:
    """
    TODO-3: Execute stage commands as shell subprocesses.
    Merge os.environ with stage.env (and env_override if provided).
    For each command:
      - create_subprocess_shell with stdout=PIPE, stderr=STDOUT
      - await communicate()
      - decode output and split into lines
      - if returncode != 0, return FAILED immediately with logs so far
    Return (SUCCESS, all_log_lines) if all commands pass.
    """
    env = os.environ.copy()
    env.update(stage.env or {})
    if env_override:
      env.update(env_override)

    logs: list[str] = []

    for command in stage.commands:
      proc = await asyncio.create_subprocess_shell(
        command,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
        env=env,
      )

      stdout, _ = await proc.communicate()
      output = (stdout or b"").decode(errors="replace")

      if output:
        logs.extend(output.splitlines())

      if proc.returncode != 0:
        return JobStatus.FAILED, logs

    return JobStatus.SUCCESS, logs


# ─────────────────────────────────────────────
# Main execution (background task)
# ─────────────────────────────────────────────

async def _execute_job(job: JobRequest) -> None:
    """
    TODO-4: Orchestrate the full pipeline execution.

    Algorithm:
      started_at = datetime.utcnow()
      stages = _load_pipeline(job.repo) or DEFAULT_PIPELINE
      sorted_stages = _topological_sort(stages)
      stage_statuses = {}
      all_logs = {}
      overall = JobStatus.SUCCESS

      for stage in sorted_stages:
          # skip stage if any dependency failed
          if any(stage_statuses.get(dep) == JobStatus.FAILED for dep in stage.depends):
              stage_statuses[stage.name] = JobStatus.CANCELLED
              continue

          publish STAGE_STARTED
          status, logs = await _run_stage(stage)
          stage_statuses[stage.name] = status
          all_logs[stage.name] = logs
          publish STAGE_DONE (include status in payload)

          if status == FAILED:
              overall = FAILED

      publish JOB_DONE with full BuildResult
    """
    # ── YOUR CODE HERE ──────────────────────────────────────
    raise NotImplementedError("TODO-4: implement _execute_job()")
    # ────────────────────────────────────────────────────────


# ─────────────────────────────────────────────
# Routes
# ─────────────────────────────────────────────

@app.get("/health")
async def health():
    return {"service": "pipeline-engine", "status": "ok"}


@app.post("/run", status_code=202)
async def run_pipeline(job: JobRequest, background_tasks: BackgroundTasks):
    """
    Accept a job and execute it in the background.
    Returns 202 immediately — results come via the event bus.
    Already wired up — you just need to implement _execute_job above.
    """
    background_tasks.add_task(_execute_job, job)
    return {"accepted": True, "job_id": job.job_id}
