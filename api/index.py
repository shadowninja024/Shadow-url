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

DEFAULT_MAX_1080P_FORMAT = "bestvideo[height<=1080]+bestaudio/best[height<=1080]/best"

# Tracks active jobs in warm container memory: job_id -> {"cancelled": bool}
ACTIVE_JOBS: dict[str, dict[str, bool]] = {}


class JobCancelled(Exception):
    pass


def build_ytdlp_base_opts() -> dict:
    return {
        "noplaylist": True,
        "quiet": True,
        "extractor_args": {
            "youtube": {
                "player_client": ["mweb", "default"],
            }
        },
    }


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
        self._check_cancel = check_cancel
        self._chunk_size = chunk_size
        self._sent = 0
        self._start = time.monotonic()

    def read(self, size: int = -1) -> bytes:
        if self._check_cancel():
            raise JobCancelled()
        to_read = self._chunk_size if size is None or size < 0 else min(size, self._chunk_size)
        data = self._f.read(to_read)
        if data:
            self._sent += len(data)
            elapsed = max(time.monotonic() - self._start, 0.05)
            speed = self._sent / elapsed
            self._on_bytes(self._sent, speed)
        return data

    def close(self) -> None:
        self._f.close()


async def send_status_msg(chat_id: int, text: str, reply_markup: dict | None = None) -> int:
    if not BOT_TOKEN:
        return 0
    payload: dict = {"chat_id": chat_id, "text": text}
    if reply_markup is not None:
        payload["reply_markup"] = reply_markup
    async with httpx.AsyncClient(timeout=20.0) as client:
        res = await client.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            json=payload,
        )
        data = res.json()
        return int(((data.get("result") or {}).get("message_id")) or 0)


async def answer_callback(callback_query_id: str, text: str) -> None:
    if not BOT_TOKEN:
        return
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            await client.post(
                f"https://api.telegram.org/bot{BOT_TOKEN}/answerCallbackQuery",
                json={"callback_query_id": callback_query_id, "text": text},
            )
    except Exception:
        pass


async def send_doc_via_bot(chat_id: int, file_path: str, tracker: ProgressTracker) -> None:
    if tracker.is_cancelled():
        raise JobCancelled()
    total_size = os.path.getsize(file_path)

    def on_upload_bytes(sent: int, speed: float) -> None:
        pct = (sent / total_size * 100.0) if total_size > 0 else 0.0
        tracker.update_from_thread("⬆️ Uploading...", pct, speed, sent, total_size)

    reader = UploadFileReader(file_path, on_upload_bytes, tracker.is_cancelled)
    try:
        async with httpx.AsyncClient(timeout=240.0) as client:
            res = await client.post(
                f"https://api.telegram.org/bot{BOT_TOKEN}/sendDocument",
                data={"chat_id": str(chat_id), "caption": os.path.basename(file_path)},
                files={"document": (os.path.basename(file_path), reader)},
            )
        res.raise_for_status()
        await tracker.edit("✅ Done!", reply_markup={"inline_keyboard": []}, force=True)
    finally:
        reader.close()


def get_filename(url: str) -> str:
    name = os.path.basename(urlparse(url).path)
    return name or "file.bin"


def missing_vars() -> list[str]:
    missing = []
    if not API_ID:
        missing.append("TELEGRAM_API")
    if not API_HASH:
        missing.append("TELEGRAM_HASH")
    if not BOT_TOKEN:
        missing.append("BOT_TOKEN")
    if not USER_SESSION_STRING:
        missing.append("USER_SESSION_STRING")
    if not OWNER_ID:
        missing.append("OWNER_ID")
    return missing


async def download_direct(url: str, path: str, tracker: ProgressTracker) -> None:
    start = time.monotonic()
    downloaded = 0
    async with httpx.AsyncClient(follow_redirects=True, timeout=180.0) as client:
        async with client.stream("GET", url) as res:
            res.raise_for_status()
            total = int(res.headers.get("content-length") or "0")
            with open(path, "wb") as f:
                async for chunk in res.aiter_bytes(chunk_size=512 * 1
                                                   
