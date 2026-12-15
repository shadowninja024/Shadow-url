import asyncio
import glob
import os
import shutil
import tempfile
import time
from urllib.parse import urlparse

import httpx
from fastapi import FastAPI, Request

app = FastAPI()

API_ID = int((os.environ.get("TELEGRAM_API") or "0").strip() or "0")
API_HASH = (os.environ.get("TELEGRAM_HASH") or "").strip()
BOT_TOKEN = (os.environ.get("BOT_TOKEN") or "").strip()
USER_SESSION_STRING = (os.environ.get("USER_SESSION_STRING") or "").strip()
OWNER_ID = int((os.environ.get("OWNER_ID") or "0").strip() or "0")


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


class ProgressTracker:
    def __init__(self, chat_id: int, message_id: int, loop: asyncio.AbstractEventLoop):
        self.chat_id = chat_id
        self.message_id = message_id
        self.loop = loop
        self.last_edit = 0.0
        self.last_text = ""

    def render(self, stage: str, pct: float, speed_bps: float, done_bytes: int, total_bytes: int) -> str:
        bar = make_bar(pct)
        size_part = f"{fmt_bytes(done_bytes)} / {fmt_bytes(total_bytes)}" if total_bytes > 0 else fmt_bytes(done_bytes)
        speed_part = f"{fmt_bytes(speed_bps)}/s" if speed_bps > 0 else "—"
        return (
            f"{stage}\n"
            f"[{bar}] {pct:.1f}%\n"
            f"📦 {size_part}  |  ⚡ {speed_part}"
        )

    async def _edit(self, text: str, force: bool = False) -> None:
        if not BOT_TOKEN or not self.message_id:
            return
        now = time.monotonic()
        if not force and (now - self.last_edit) < 1.2:
            return
        if text == self.last_text and not force:
            return
        self.last_edit = now
        self.last_text = text
        try:
            async with httpx.AsyncClient(timeout=15.0) as client:
                await client.post(
                    f"https://api.telegram.org/bot{BOT_TOKEN}/editMessageText",
                    json={
                        "chat_id": self.chat_id,
                        "message_id": self.message_id,
                        "text": text,
                    },
                )
        except Exception:
            pass

    def update_from_thread(self, stage: str, pct: float, speed_bps: float, done_bytes: int, total_bytes: int) -> None:
        now = time.monotonic()
        if (now - self.last_edit) < 1.2:
            return
        text = self.render(stage, pct, speed_bps, done_bytes, total_bytes)
        if text == self.last_text:
            return
        self.last_edit = now
        self.last_text = text
        asyncio.run_coroutine_threadsafe(self._edit(text, force=True), self.loop)


class UploadFileReader:
    def __init__(self, path: str, on_bytes, chunk_size: int = 256 * 1024):
        self._f = open(path, "rb")
        self._on_bytes = on_bytes
        self._chunk_size = chunk_size
        self._sent = 0
        self._start = time.monotonic()

    def read(self, size: int = -1) -> bytes:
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


async def send_status_msg(chat_id: int, text: str) -> int:
    if not BOT_TOKEN:
        return 0
    async with httpx.AsyncClient(timeout=20.0) as client:
        res = await client.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            json={"chat_id": chat_id, "text": text},
        )
        data = res.json()
        return int(((data.get("result") or {}).get("message_id")) or 0)


async def send_doc_via_bot(chat_id: int, file_path: str, tracker: ProgressTracker) -> None:
    total_size = os.path.getsize(file_path)

    def on_upload_bytes(sent: int, speed: float) -> None:
        pct = (sent / total_size * 100.0) if total_size > 0 else 0.0
        tracker.update_from_thread("⬆️ Uploading...", pct, speed, sent, total_size)

    reader = UploadFileReader(file_path, on_upload_bytes)
    try:
        async with httpx.AsyncClient(timeout=240.0) as client:
            res = await client.post(
                f"https://api.telegram.org/bot{BOT_TOKEN}/sendDocument",
                data={"chat_id": str(chat_id), "caption": os.path.basename(file_path)},
                files={"document": (os.path.basename(file_path), reader)},
            )
        res.raise_for_status()
        await tracker._edit(
            tracker.render("✅ Done!", 100.0, 0.0, total_size, total_size),
            force=True,
        )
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
                async for chunk in res.aiter_bytes(chunk_size=512 * 1024):
                    if chunk:
                        f.write(chunk)
                        downloaded += len(chunk)
                        elapsed = max(time.monotonic() - start, 0.05)
                        speed = downloaded / elapsed
                        pct = (downloaded / total * 100.0) if total > 0 else 0.0
                        await tracker._edit(
                            tracker.render("⬇️ Downloading...", pct, speed, downloaded, total)
                        )


def download_with_ytdlp(url: str, tmp_dir: str, tracker: ProgressTracker) -> str:
    import yt_dlp

    def hook(d: dict) -> None:
        if d.get("status") == "downloading":
            downloaded = int(d.get("downloaded_bytes") or 0)
            total = int(d.get("total_bytes") or d.get("total_bytes_estimate") or 0)
            speed = float(d.get("speed") or 0.0)
            pct = (downloaded / total * 100.0) if total > 0 else 0.0
            tracker.update_from_thread("⬇️ Downloading...", pct, speed, downloaded, total)

    out_template = os.path.join(tmp_dir, "%(title).80s.%(ext)s")
    ydl_opts = {
        "outtmpl": out_template,
        "format": "best[ext=mp4]/best",
        "noplaylist": True,
        "quiet": True,
        "progress_hooks": [hook],
    }
    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(url, download=True)
        prepared = ydl.prepare_filename(info)
        if os.path.exists(prepared):
            return prepared
        files = glob.glob(os.path.join(tmp_dir, "*"))
        if not files:
            raise RuntimeError("yt-dlp downloaded no file")
        return max(files, key=os.path.getsize)


async def handle_url(chat_id: int, url: str) -> None:
    missing = missing_vars()
    if missing:
        await send_status_msg(chat_id, f"Missing vars: {', '.join(missing)}")
        return

    loop = asyncio.get_running_loop()
    msg_id = await send_status_msg(chat_id, tracker_init := "⬇️ Starting download...\n[□□□□□□□□□□□□] 0.0%")
    tracker = ProgressTracker(chat_id, msg_id, loop)
    tmp_dir = tempfile.mkdtemp(prefix="shadow_")

    try:
        try:
            file_path = await asyncio.to_thread(download_with_ytdlp, url, tmp_dir, tracker)
        except Exception:
            file_path = os.path.join(tmp_dir, get_filename(url))
            await download_direct(url, file_path, tracker)

        size = os.path.getsize(file_path)
        await tracker._edit(tracker.render("⬆️ Uploading...", 0.0, 0.0, 0, size), force=True)
        await send_doc_via_bot(chat_id, file_path, tracker)
    except Exception as e:
        await tracker._edit(f"❌ Error: {e}", force=True)
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


@app.get("/")
@app.get("/api/index")
def root():
    return {"working": True, "missing_vars": missing_vars()}


@app.post("/api/index")
async def webhook(request: Request):
    data = await request.json()
    msg = data.get("message") or data.get("edited_message")
    if not msg:
        return {"ok": True}

    chat_id = msg["chat"]["id"]
    user_id = (msg.get("from") or {}).get("id")
    text = (msg.get("text") or "").strip()

    if OWNER_ID and user_id != OWNER_ID:
        await send_status_msg(chat_id, "Not allowed.")
        return {"ok": True}

    if text == "/start":
        await send_status_msg(chat_id, "Bot ready. Send a link.")
        return {"ok": True}

    if text.startswith("http://") or text.startswith("https://"):
        await handle_url(chat_id, text)
        return {"ok": True}

    await send_status_msg(chat_id, "Send /start or a link.")
    return {"ok": True}
    
