import asyncio
import glob
import os
import shutil
import tempfile
import time
import uuid
from urllib.parse import urlparse

import httpx
from fastapi import FastAPI, Request

app = FastAPI()

API_ID = int((os.environ.get("TELEGRAM_API") or "0").strip() or "0")
API_HASH = (os.environ.get("TELEGRAM_HASH") or "").strip()
BOT_TOKEN = (os.environ.get("BOT_TOKEN") or "").strip()
USER_SESSION_STRING = (os.environ.get("USER_SESSION_STRING") or "").strip()
OWNER_ID = int((os.environ.get("OWNER_ID") or "0").strip() or "0")
YT_COOKIES = os.environ.get("YT_COOKIES") or ""

# Tracks active jobs in warm container memory: job_id -> {"cancelled": bool}
ACTIVE_JOBS: dict[str, dict[str, bool]] = {}

# Tracks pending YouTube quality choices: sel_id -> {"chat_id": int, "url": str, "formats": dict[str, str]}
PENDING_CHOICES: dict[str, dict] = {}


class JobCancelled(Exception):
    pass


def write_cookies_file(tmp_dir: str) -> str | None:
    content = YT_COOKIES.strip()
    if not content:
        return None
    cookie_path = os.path.join(tmp_dir, "cookies.txt")
    with open(cookie_path, "w", encoding="utf-8") as f:
        f.write(content + "\n")
    return cookie_path


def is_youtube_url(url: str) -> bool:
    host = (urlparse(url).hostname or "").lower()
    return "youtube.com" in host or "youtu.be" in host


def fmt_bytes(num: float) -> str:
    units = ["B", "KB", "MB", "GB"]
    val = float(max(num, 0.0))
    for u in units:
        if val < 1024.0 or u == units[-1]:
            return f"{val:.1f} {u}"
        val /= 1024.0
    return f"{val:.1f} GB"


def make_bar(pct: float, length: int = 12) -> str:
    clamped = max(0.0, min(100.0, pct))
    filled = int(round((clamped / 100.0) * length))
    return "■" * filled + "□" * (length - filled)


def cancel_keyboard(job_id: str) -> dict:
    return {
        "inline_keyboard": [
            [{"text": "❌ Cancel", "callback_data": f"cancel:{job_id}"}]
        ]
    }


class ProgressTracker:
    def __init__(self, chat_id: int, message_id: int, job_id: str, loop: asyncio.AbstractEventLoop):
        self.chat_id = chat_id
        self.message_id = message_id
        self.job_id = job_id
        self.loop = loop
        self.last_edit = 0.0
        self.last_text = ""

    def is_cancelled(self) -> bool:
        job = ACTIVE_JOBS.get(self.job_id)
        return bool(job and job.get("cancelled"))

    def render(self, stage: str, pct: float, speed_bps: float, done_bytes: int, total_bytes: int) -> str:
        bar = make_bar(pct)
        size_part = f"{fmt_bytes(done_bytes)} / {fmt_bytes(total_bytes)}" if total_bytes > 0 else fmt_bytes(done_bytes)
        speed_part = f"{fmt_bytes(speed_bps)}/s" if speed_bps > 0 else "—"
        return (
            f"{stage}\n"
            f"[{bar}] {pct:.1f}%\n"
            f"📦 {size_part}  |  ⚡ {speed_part}"
        )

    async def edit(self, text: str, reply_markup: dict | None = None, force: bool = False) -> None:
        if not BOT_TOKEN or not self.message_id:
            return
        now = time.monotonic()
        if not force and (now - self.last_edit) < 1.2:
            return
        if text == self.last_text and reply_markup is None and not force:
            return
        self.last_edit = now
        self.last_text = text
        payload: dict = {
            "chat_id": self.chat_id,
            "message_id": self.message_id,
            "text": text,
        }
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup
        try:
            async with httpx.AsyncClient(timeout=15.0) as client:
                await client.post(
                    f"https://api.telegram.org/bot{BOT_TOKEN}/editMessageText",
                    json=payload,
                )
        except Exception:
            pass

    def update_from_thread(self, stage: str, pct: float, speed_bps: float, done_bytes: int, total_bytes: int) -> None:
        if self.is_cancelled():
            raise JobCancelled()
        now = time.monotonic()
        if (now - self.last_edit) < 1.2:
            return
        text = self.render(stage, pct, speed_bps, done_bytes, total_bytes)
        if text == self.last_text:
            return
        self.last_edit = now
        self.last_text = text
        asyncio.run_coroutine_threadsafe(
            self.edit(text, reply_markup=cancel_keyboard(self.job_id), force=True),
            self.loop,
        )


class UploadFileReader:
    def __init__(self, path: str, on_bytes, check_cancel, chunk_size: int = 256 * 1024):
        self._f = open(path, "rb")
        self._on_bytes = on_bytes

