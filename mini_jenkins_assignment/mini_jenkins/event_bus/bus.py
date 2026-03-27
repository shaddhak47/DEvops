"""
event_bus/bus.py
─────────────────────────────────────────────────────────────────────
In-process async event bus. All services import this singleton.

In production you'd replace this with Kafka or Redis Streams —
but for the assignment, one Python asyncio queue per topic is perfect.
It teaches the same pub/sub pattern without ops overhead.

ASSIGNMENT TASKS (implement the three TODOs below)
────────────────────────────────────────────────────
TODO-1: implement publish()
  - Wrap the event in a PipelineEvent envelope if it isn't already
  - Put it onto every subscriber queue for that event_type
  - Should be non-blocking (use put_nowait or asyncio.create_task)

TODO-2: implement subscribe()
  - Register a callback for a given EventType
  - When an event of that type is published, call the callback
  - Callback signature: async def handler(event: PipelineEvent) -> None

TODO-3: implement _dispatch_loop()
  - Background task that drains the internal queue
  - For each event, look up subscribers and call them concurrently
  - Use asyncio.gather so one slow subscriber doesn't block others

HOW IT CONNECTS TO OTHER SERVICES
────────────────────────────────────
webhook listener  → publishes  JOB_RECEIVED
job scheduler     → publishes  JOB_QUEUED, JOB_DISPATCHED
pipeline engine   → publishes  STAGE_STARTED, STAGE_DONE, JOB_DONE
(future) dashboard → subscribes to all of the above
"""

from __future__ import annotations
import asyncio
from collections import defaultdict
from typing import Callable, Awaitable
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))

from shared.models import PipelineEvent, EventType


# ─────────────────────────────────────────────
# Type alias for subscriber callbacks
# ─────────────────────────────────────────────
EventHandler = Callable[[PipelineEvent], Awaitable[None]]


class EventBus:
    """
    Async in-process pub/sub bus.

    Usage:
        bus = EventBus()
        await bus.start()

        # subscribe
        async def on_job_done(event: PipelineEvent):
            print(f"Job {event.job_id} finished: {event.payload}")

        bus.subscribe(EventType.JOB_DONE, on_job_done)

        # publish
        await bus.publish(PipelineEvent(
            event_type=EventType.JOB_DONE,
            job_id="abc-123",
            payload={"status": "success"}
        ))
    """

    def __init__(self):
        # event_type -> list of async callbacks
        self._subscribers: dict[EventType, list[EventHandler]] = defaultdict(list)
        # internal queue — dispatch loop drains this
        self._queue: asyncio.Queue[PipelineEvent] = asyncio.Queue()
        self._running = False
        self._task: asyncio.Task | None = None

    async def start(self):
        """Start the background dispatch loop. Call once at app startup."""
        self._running = True
        self._task = asyncio.create_task(self._dispatch_loop())
        print("[event_bus] started")

    async def stop(self):
        """Graceful shutdown — drain the queue then cancel the task."""
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        print("[event_bus] stopped")

    def subscribe(self, event_type: EventType, handler: EventHandler) -> None:
        """
        Register a callback for a specific event type.

        TODO-2: This one is simple — just append the handler to the list.
        Make sure not to register the same handler twice (check before append).
        """
        if handler not in self._subscribers[event_type]:
            self._subscribers[event_type].append(handler)

    async def publish(self, event: PipelineEvent) -> None:
        """
        Put an event onto the internal queue. Non-blocking.

        TODO-1: put the event onto self._queue using put_nowait.
        Also print a debug line so students can see events flowing:
            [event_bus] >> job.queued  job_id=abc-123
        """
        print(f"[event_bus] >> {event.event_type.value:<18} job_id={event.job_id}")
        self._queue.put_nowait(event)

    async def _dispatch_loop(self) -> None:
        """
        Background loop: drain the queue and fan out to subscribers.

        TODO-3: Loop while self._running is True.
          1. await self._queue.get()
          2. Look up self._subscribers[event.event_type]
          3. Call all handlers concurrently with asyncio.gather()
          4. Handle exceptions per-handler (don't let one crash kill others)
          5. Call self._queue.task_done()

        Hint: use asyncio.wait_for with a short timeout on the get()
        so the loop can exit cleanly when self._running becomes False.
        """
        while self._running:
            try:
                event = await asyncio.wait_for(self._queue.get(), timeout=0.5)
            except asyncio.TimeoutError:
                continue

            handlers = self._subscribers.get(event.event_type, [])

            async def safe_call(h, e):
                try:
                    await h(e)
                except Exception as ex:
                    print(f"[event_bus] handler error: {ex}")

            await asyncio.gather(*[safe_call(h, event) for h in handlers])
            self._queue.task_done()


# ─────────────────────────────────────────────
# Module-level singleton — import this everywhere
# ─────────────────────────────────────────────
bus = EventBus()