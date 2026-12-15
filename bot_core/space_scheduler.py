import asyncio
import os
import shutil
import tempfile
import time
import uuid
from dataclasses import dataclass, field
from typing import Awaitable, Callable

from .config_and_ui import ACTIVE_JOBS, fmt_bytes, send_status_msg

# Thresholds & dynamic disk budget rules
LARGE_TASK_THRESHOLD_BYTES = 350 * 1024 * 1024   # >= 350 MB (e.g., ~1 GB) runs exclusively one at a time
SMALL_TASK_ASSUMED_BYTES = 25 * 1024 * 1024     # Assumed footprint when remote size is unknown (e.g., 10-20 MB small tasks)
SAFETY_HEADROOM_BYTES = 128 * 1024 * 1024       # Keep at least 128 MB free margin on disk
MAX_SMALL_PARALLEL_TASKS = 4                    # Cap small parallel tasks when disk space allows


@dataclass(order=True)
class QueuedTask:
    seq: int
    task_id: str = field(compare=False)
    chat_id: int = field(compare=False)
    url: str = field(compare=False)
    label: str = field(compare=False)
    estimated_bytes: int = field(compare=False)
    runner: Callable[[], Awaitable[None]] = field(compare=False)
    status_msg_id: int = field(default=0, compare=False)
    enqueued_at: float = field(default_factory=time.monotonic, compare=False)


class SpaceAwareTaskScheduler:
    """
    Dynamically schedules incoming download/upload links based on free disk space
    and estimated file size:
    - Small files (e.g. 10-20 MB): multiple tasks can run concurrently as long as
      free disk space covers (current_reserved_bytes + new_task_bytes + safety_headroom),
      no exclusive large task is currently active, and concurrency cap isn't exceeded.
    - Large files (e.g. ~1 GB): acquires exclusive slot once enough free disk space is
      available; while a large task is running, any newly sent links wait in the queue
      until the large task completes.
    """

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._seq = 0
        self._queue: list[QueuedTask] = []
        self._running: dict[str, QueuedTask] = {}
        self._draining = False

    def get_free_disk_bytes(self, target_dir: str | None = None) -> int:
        check_path = target_dir or tempfile.gettempdir()
        os.makedirs(check_path, exist_ok=True)
        try:
            usage = shutil.disk_usage(check_path)
            return max(0, int(usage.free))
        except Exception:
            return 512 * 1024 * 1024

    def reserved_bytes(self) -> int:
        total = 0
        for t in self._running.values():
            total += max(t.estimated_bytes, SMALL_TASK_ASSUMED_BYTES)
        return total

    def is_large_task_active(self) -> bool:
        return any(t.estimated_bytes >= LARGE_TASK_THRESHOLD_BYTES for t in self._running.values())

    def can_admit(self, task: QueuedTask) -> tuple[bool, str]:
        free_bytes = self.get_free_disk_bytes()
        is_large = task.estimated_bytes >= LARGE_TASK_THRESHOLD_BYTES
        req_bytes = max(task.estimated_bytes, SMALL_TASK_ASSUMED_BYTES)

        # If a large task (like ~1 GB) is already active, wait until it finishes
        if self.is_large_task_active():
            return False, "Large download active; waiting for it to finish."

        # If this incoming task itself is large, wait until no other tasks are running
        # so it has full space and exclusive execution.
        if is_large and self._running:
            return False, "Waiting for active tasks to finish before starting large download."

        if not is_large and len(self._running) >= MAX_SMALL_PARALLEL_TASKS:
            return False, "Max parallel small tasks reached; waiting for a slot."

        needed_total = self.reserved_bytes() + req_bytes + SAFETY_HEADROOM_BYTES
        if free_bytes < needed_total:
            return (
                False,
                f"Free space {fmt_bytes(free_bytes)} < needed {fmt_bytes(needed_total)}; queued.",
            )

        return True, "Admitted"

    def queue_snapshot(self) -> dict[str, object]:
        return {
            "running_count": len(self._running),
            "queued_count": len(self._queue),
            "reserved_bytes": self.reserved_bytes(),
            "free_disk_bytes": self.get_free_disk_bytes(),
            "large_task_active": self.is_large_task_active(),
            "queued_items": [
                {
                    "task_id": q.task_id,
                    "chat_id": q.chat_id,
                    "url": q.url,
                    "estimated_bytes": q.estimated_bytes,
                }
                for q in self._queue
            ],
        }

    async def submit(
        self,
        chat_id: int,
        url: str,
        runner: Callable[[], Awaitable[None]],
        estimated_bytes: int = 0,
        label: str = "Link",
    ) -> str:
        task_id = uuid.uuid4().hex[:10]
        eff_est = estimated_bytes if estimated_bytes > 0 else SMALL_TASK_ASSUMED_BYTES

        async with self._lock:
            self._seq += 1
            item = QueuedTask(
                seq=self._seq,
                task_id=task_id,
                chat_id=chat_id,
                url=url,
                label=label,
                estimated_bytes=eff_est,
                runner=runner,
            )
            can_now, reason = self.can_admit(item)
            if can_now:
                self._running[task_id] = item
                asyncio.create_task(self._execute_task(item))
            else:
                self._queue.append(item)
                pos = len(self._queue)
                size_note = f" (~{fmt_bytes(estimated_bytes)})" if estimated_bytes > 0 else " (size checked before start)"
                try:
                    msg_id = await send_status_msg(
                        chat_id,
                        f"⏳ Queued #{pos} ({label}{size_note}): {reason}\nWill start automatically when space/slot is ready.",
                    )
                    item.status_msg_id = msg_id
                except Exception:
                    pass
            if not self._draining:
                self._draining = True
                asyncio.create_task(self._drain_loop())
        return task_id

    async def _execute_task(self, item: QueuedTask) -> None:
        try:
            await item.runner()
        finally:
            async with self._lock:
                self._running.pop(item.task_id, None)
                # Remove any cancelled items from queue
                self._queue = [
                    q for q in self._queue
                    if not (q.task_id in ACTIVE_JOBS and ACTIVE_JOBS[q.task_id].get("cancelled"))
                ]
                await self._dispatch_eligible_locked()

    async def _dispatch_eligible_locked(self) -> None:
        still_waiting: list[QueuedTask] = []
        for item in self._queue:
            if item.task_id in ACTIVE_JOBS and ACTIVE_JOBS[item.task_id].get("cancelled"):
                continue
            ok, _ = self.can_admit(item)
            if ok:
                self._running[item.task_id] = item
                asyncio.create_task(self._execute_task(item))
            else:
                still_waiting.append(item)
        self._queue = still_waiting

    async def _drain_loop(self) -> None:
        try:
            while True:
                await asyncio.sleep(2.0)
                async with self._lock:
                    if not self._queue and not self._running:
                        self._draining = False
                        return
                    if self._queue:
                        await self._dispatch_eligible_locked()
        except Exception:
            async with self._lock:
                self._draining = False


TASK_SCHEDULER = SpaceAwareTaskScheduler()
