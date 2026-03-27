# Mini-Jenkins — Assignment Scaffold

## Project structure

```
mini_jenkins/
├── shared/
│   └── models.py            ← canonical data shapes (READ THIS FIRST)
├── event_bus/
│   └── bus.py               ← pub/sub backbone        [3 TODOs]
├── webhook_listener/
│   └── app.py               ← FastAPI service on :8001 [4 TODOs]
├── job_scheduler/
│   └── app.py               ← FastAPI service on :8002 [5 TODOs]
├── pipeline_engine/
│   ├── app.py               ← FastAPI service on :8003 [4 TODOs]
│   └── fixtures/
│       └── acme_frontend.yaml  ← sample "Jenkinsfile" in YAML
├── tests/
│   └── test_mini_jenkins.py ← full test suite
└── requirements.txt
```

## Setup

```bash
cd mini_jenkins
pip install -r requirements.txt
```

## Order of implementation

Work through the TODOs in this order — each one builds on the last:

1. `event_bus/bus.py`         — TODOs 1, 2, 3
2. `webhook_listener/app.py`  — TODOs 1, 2, 3, 4
3. `job_scheduler/app.py`     — TODOs 1, 2, 3, 4, 5
4. `pipeline_engine/app.py`   — TODOs 1, 2, 3, 4

## Running the tests

```bash
# Run all tests
pytest tests/ -v

# Run one section at a time as you implement
pytest tests/ -v -k "TestEventBus"
pytest tests/ -v -k "TestWebhookListener"
pytest tests/ -v -k "TestJobScheduler"
pytest tests/ -v -k "TestPipelineEngine"
```

## Running the full system (all 3 services)

Open 3 terminals:

```bash
# Terminal 1
uvicorn webhook_listener.app:app --port 8001 --reload

# Terminal 2
uvicorn job_scheduler.app:app --port 8002 --reload

# Terminal 3
uvicorn pipeline_engine.app:app --port 8003 --reload
```

Then send a test webhook:

```bash
curl -X POST http://localhost:8001/webhook \
  -H "Content-Type: application/json" \
  -d '{
    "repo": "acme/frontend",
    "branch": "main",
    "commit_sha": "abc123def456",
    "commit_msg": "fix login bug",
    "pusher": "alice"
  }'
```

Watch the terminal logs — you should see events flowing:
```
[event_bus] >> job.received   job_id=<uuid>
[event_bus] >> job.queued     job_id=<uuid>
[event_bus] >> job.dispatched job_id=<uuid>
[event_bus] >> stage.started  job_id=<uuid>
[event_bus] >> stage.done     job_id=<uuid>
[event_bus] >> job.done       job_id=<uuid>
```

## Key concepts to understand before you code

| Concept | Where it appears |
|---|---|
| Idempotency | `_is_duplicate()` in webhook listener |
| Min-heap priority queue | `enqueue()` / `dequeue()` in scheduler |
| Semaphore / concurrency gate | `_concurrency_check()` in scheduler |
| Pub/sub event bus | `EventBus` in event_bus/bus.py |
| Topological sort (DAG) | `_topological_sort()` in pipeline engine |
| Async subprocess | `_run_stage()` in pipeline engine |
| Feedback loop | `_on_job_done()` in scheduler subscribes to JOB_DONE |
