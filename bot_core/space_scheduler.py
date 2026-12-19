import asyncio
import os
import shutil
import tempfile
import time
import uuid
from dataclasses import dataclass, field
from typing import Awaitable, Callable

from .config_and_ui import ACTIVE_JOBS, fmt_bytes, send_status_msg
from .media_preview import PART_BYTES

LARGE_TASK_THRESHOLD_BYTES = 200 * 1024 * 1024
SMALL_TASK_ASSUMED_BYTES = 25 * 1024 * 1024
SAFETY_HEADROOM_BYTES = int((os.environ.get("TMP_SAFETY_HEADROOM_MB") or "16").strip() or "16") * 1024 * 1024
# A big file is cut into parts and processed ONE part at a time, so it only needs ~2 parts of /tmp (cut + faststart),
# not the size of the whole file (the old check made every big direct link wait in the queue forever).
CHUNK_WORKING_SET_BYTES = 2 * PART_BYTES + 32 * 1024 * 1024
MAX_SMALL_PARALLEL_TASKS = int((os.environ.get("MAX_PARALLEL_TASKS") or "2").strip() or "2")


def _path_size(path: str) -> int:
    try:
        if os.path.islink(path) or os.path.isfile(path):
            return os.lstat(path).st_size
        total = 0
        for root, _dirs, files in os.walk(path):
            for f in files:
                try:
                    total += os.lstat(os.path.join(root, f)).st_size
                except OSError:
                    pass
        return total
    except OSError:
        return 0


def purge_tmp(min_age_s: float = 0.0, report: bool = False) -> dict:
    """Delete this bot's own leftovers in /tmp (shadow_* job dirs). Entries newer than `min_age_s` seconds are kept.
    SAFETY: never deletes anything else - Vercel keeps the installed Python packages in /tmp, and ffmpeg_bin / qjs_bin
    are tools the bot needs (re-copying ffmpeg costs ~75 MB each time). `report=True` also sizes everything (slow)."""
    base = tempfile.gettempdir()
    keep = {"shadow_live_progress.json"}
    try:
        u = shutil.disk_usage(base)
        before = {"total": u.total, "used": u.used, "free": u.free}
    except Exception:
        before = {"total": 0, "used": 0, "free": 0}
    now = time.time()
    removed, kept = [], []
    try:
        entries = list(os.scandir(base))
    except Exception:
        entries = []
    for e in entries:
        deletable = e.name.startswith("shadow_") and e.name not in keep
        try:
            young = (now - e.stat(follow_symlinks=False).st_mtime) < min_age_s
        except OSError:
            young = False
        if not deletable or young:
            if report:
                kept.append({"name": e.name, "size": fmt_bytes(_path_size(e.path)), "_b": _path_size(e.path)})
            continue
        size = _path_size(e.path)
        try:
            if e.is_dir(follow_symlinks=False):
                shutil.rmtree(e.path, ignore_errors=True)
            else:
                os.remove(e.path)
            removed.append({"name": e.name, "size": fmt_bytes(size), "_b": size})
        except Exception:
            pass
    removed.sort(key=lambda x: -x["_b"])
    kept.sort(key=lambda x: -x["_b"])
    freed = sum(r.pop("_b") for r in removed)
    for k in kept:
        k.pop("_b", None)
    try:
        after_free = shutil.disk_usage(base).free
    except Exception:
        after_free = before["free"]
    return {
        "tmp_dir": base,
        "disk_total": fmt_bytes(before["total"]),
        "disk_used_before": fmt_bytes(before["used"]),
        "free_before": fmt_bytes(before["free"]),
        "free_after": fmt_bytes(after_free),
        "removed_from_tmp": fmt_bytes(freed),
        "removed": removed[:15],
        "kept_biggest_first": kept[:15],
    }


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
    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._seq = 0
        self._queue: list[QueuedTask] = []
        self._running: dict[str, QueuedTask] = {}
        self._bg_tasks: set[asyncio.Task] = set()

    def get_free_disk_bytes(self, target_dir: str | None = None) -> int:
        check_path = target_dir or tempfile.gettempdir()
        os.makedirs(check_path, exist_ok=True)
        try:
            usage = shutil.disk_usage(check_path)
            return max(0, int(usage.free))
        except Exception:
            return 512 * 1024 * 1024

    def mark_large_by_url(self, url: str, total_bytes: int = 0) -> None:
        eff = max(int(total_bytes or 0), LARGE_TASK_THRESHOLD_BYTES)
        for t in self._running.values():
            if t.url == url and t.estimated_bytes < eff:
                t.estimated_bytes = eff

    def reserved_bytes(self) -> int:
        total = 0
        for t in self._running.values():
            total += max(t.estimated_bytes, SMALL_TASK_ASSUMED_BYTES)
        return total

    def is_large_task_active(self) -> bool:
        return any(t.estimated_bytes >= LARGE_TASK_THRESHOLD_BYTES for t in self._running.values())

    def has_any_ongoing(self) -> bool:
        return bool(self._running) or bool(ACTIVE_JOBS)

    def can_admit(self, task: QueuedTask) -> tuple[bool, str]:
        free_bytes = self.get_free_disk_bytes()
        is_large = task.estimated_bytes >= LARGE_TASK_THRESHOLD_BYTES
        req_bytes = max(task.estimated_bytes, SMALL_TASK_ASSUMED_BYTES)
        if is_large and task.label != "ZIP Archive":
            req_bytes = min(req_bytes, CHUNK_WORKING_SET_BYTES)

        if self.is_large_task_active():
            return False, "a >200 MB download/upload is currently running"

        if is_large and self.has_any_ongoing():
            return False, "waiting for active download/upload to finish before starting >200 MB task"

        active_count = max(len(self._running), len(ACTIVE_JOBS))
        if not is_large and active_count >= MAX_SMALL_PARALLEL_TASKS:
            return False, "max parallel download slots are busy"

        # Use a lightweight headroom (default 16 MB) instead of a 128 MB reserve so warm
        # Vercel /tmp partitions (~66 MB free) can still run downloads instead of getting stuck.
        needed_total = req_bytes + SAFETY_HEADROOM_BYTES
        if free_bytes < needed_total:
            # Leftovers from earlier jobs can eat /tmp on a warm instance: clean up, then re-check.
            try:
                purge_tmp(min_age_s=300.0 if self.has_any_ongoing() else 0.0)
            except Exception:
                pass
            free_bytes = self.get_free_disk_bytes()
        if free_bytes < needed_total:
            return (
                False,
                f"free /tmp space ({fmt_bytes(free_bytes)}) is below required ({fmt_bytes(needed_total)})",
            )

        return True, "enough space available"

    def queue_snapshot(self) -> dict[str, object]:
        return {
            "running_count": max(len(self._running), len(ACTIVE_JOBS)),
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

    def _spawn(self, coro: Awaitable[None]) -> asyncio.Task:
        t = asyncio.create_task(coro)
        self._bg_tasks.add(t)
        t.add_done_callback(self._bg_tasks.discard)
        return t

    async def submit(
        self,
        chat_id: int,
        url: str,
        runner: Callable[[], Awaitable[None]],
        estimated_bytes: int = 0,
        label: str = "Link",
    ) -> asyncio.Task | None:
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
            had_ongoing = self.has_any_ongoing()
            can_now, reason = self.can_admit(item)
            if can_now:
                self._running[task_id] = item
                if had_ongoing:
                    size_txt = f" (~{fmt_bytes(estimated_bytes)})" if estimated_bytes > 0 else ""
                    try:
                        await send_status_msg(
                            chat_id,
                            f"⚡ Space check passed ({fmt_bytes(self.get_free_disk_bytes())} free). "
                            f"{label}{size_txt} will be downloaded and uploaded in parallel with live progress.",
                        )
                    except Exception:
                        pass
                return self._spawn(self._execute_task(item))

            self._queue.append(item)
            pos = len(self._queue)
            size_note = f" (~{fmt_bytes(estimated_bytes)})" if estimated_bytes > 0 else ""
            try:
                msg_id = await send_status_msg(
                    chat_id,
                    f"⏳ Link is in queue (#{pos}) for {label}{size_note}: {reason}. "
                    f"It will be downloaded and uploaded next after the current task finishes.",
                )
                item.status_msg_id = msg_id
            except Exception:
                pass
            return None

    async def _execute_task(self, item: QueuedTask) -> None:
        try:
            if item.status_msg_id:
                try:
                    await send_status_msg(
                        item.chat_id,
                        f"▶️ Starting queued {item.label} now ({item.url})...",
                    )
                except Exception:
                    pass
            await item.runner()
        except Exception as exc:
            try:
                await send_status_msg(item.chat_id, f"❌ Queued task error ({item.label}): {type(exc).__name__}: {exc}")
            except Exception:
                pass
        finally:
            next_items: list[QueuedTask] = []
            async with self._lock:
                self._running.pop(item.task_id, None)
                self._queue = [
                    q for q in self._queue
                    if not (q.task_id in ACTIVE_JOBS and ACTIVE_JOBS[q.task_id].get("cancelled"))
                ]
                still_waiting: list[QueuedTask] = []
                for q_item in self._queue:
                    ok, _ = self.can_admit(q_item)
                    if ok:
                        self._running[q_item.task_id] = q_item
                        next_items.append(q_item)
                    else:
                        still_waiting.append(q_item)
                self._queue = still_waiting
            for nxt in next_items:
                await self._execute_task(nxt)

    async def _dispatch_eligible_locked(self) -> None:
        still_waiting: list[QueuedTask] = []
        for item in self._queue:
            if item.task_id in ACTIVE_JOBS and ACTIVE_JOBS[item.task_id].get("cancelled"):
                continue
            ok, _ = self.can_admit(item)
            if ok:
                self._running[item.task_id] = item
                self._spawn(self._execute_task(item))
            else:
                still_waiting.append(item)
        self._queue = still_waiting


TASK_SCHEDULER = SpaceAwareTaskScheduler()
