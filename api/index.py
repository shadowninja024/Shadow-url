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

# Tracks active jobs in warm container memory: job_id -> {"cancelled": bool}
ACTIVE_JOBS: dict[str, dict[str, bool]] = {}

# Tracks pending YouTube quality choices: sel_id -> {"chat_id": int, "url": str, "formats": dict[str, str]}
PENDING_CHOICES: dict[str, dict] = {}


class JobCancelled(Exception):
    pass


def build_ytdlp_base_opts() -> dict:
    return {
        "noplaylist": True,
        "quiet": True,
        "extractor_args": {
            "youtube": {
                "player_client": ["default", "mweb"],
            }
        },
    }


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


def list_youtube_qualities(url: str) -> tuple[str, list[tuple[str, str, str]]]:
    """Returns (title, [(choice_key, label, format_spec), ...])."""
    import yt_dlp

    opts = build_ytdlp_base_opts()
    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(url, download=False)

    title = (info.get("title") or "YouTube Video").strip()[:70]
    formats = info.get("formats") or []

    by_height: dict[int, dict] = {}
    for f in formats:
        vcodec = f.get("vcodec") or "none"
        acodec = f.get("acodec") or "none"
        height = f.get("height")
        fmt_id = f.get("format_id")
        if vcodec == "none" or not height or not fmt_id:
            continue
        ext = (f.get("ext") or "").lower()
        size = f.get("filesize") or f.get("filesize_approx") or 0
        has_audio = acodec != "none"
        base_spec = str(fmt_id) if has_audio else f"{fmt_id}+bestaudio"
        spec = f"{base_spec}/best[ext=mp4]/best"

        existing = by_height.get(height)
        score = (1 if ext == "mp4" else 0, 1 if has_audio else 0, 1 if size else 0)
        if existing is None or score > existing["_score"]:
            by_height[height] = {
                "height": int(height),
                "ext": ext or "mp4",
                "size": int(size),
                "spec": spec,
                "_score": score,
            }

    options: list[tuple[str, str, str]] = []
    for idx, h in enumerate(sorted(by_height.keys(), reverse=True)[:6]):
        item = by_height[h]
        sz_str = fmt_bytes(item["size"]) if item["size"] > 0 else "Size N/A"
        label = f"🎬 {item['height']}p ({item['ext']}) — {sz_str}"
        options.append((f"q{idx}", label, item["spec"]))

    audio_candidates = [
        f for f in formats
        if (f.get("vcodec") or "none") == "none" and (f.get("acodec") or "none") != "none" and f.get("format_id")
    ]
    if audio_candidates:
        best_audio = max(
            audio_candidates,
            key=lambda x: float(x.get("abr") or x.get("tbr") or 0),
        )
        asz = int(best_audio.get("filesize") or best_audio.get("filesize_approx") or 0)
        asz_str = fmt_bytes(asz) if asz > 0 else "Size N/A"
        options.append(("aud", f"🎵 Audio Only — {asz_str}", f"{best_audio['format_id']}/bestaudio/best"))

    return title, options


async def present_youtube_qualities(chat_id: int, url: str) -> None:
    msg_id = await send_status_msg(chat_id, "🔍 Fetching available qualities...")
    try:
        title, options = await asyncio.to_thread(list_youtube_qualities, url)
    except Exception as e:
        await httpx.AsyncClient(timeout=15.0).post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/editMessageText",
            json={"chat_id": chat_id, "message_id": msg_id, "text": f"❌ Error: {e}"},
        )
        return

    if not options:
        await handle_url(chat_id, url, format_spec="best[ext=mp4]/best", status_msg_id=msg_id)
        return

    sel_id = uuid.uuid4().hex[:8]
    PENDING_CHOICES[sel_id] = {
        "chat_id": chat_id,
        "url": url,
        "formats": {k: spec for k, _, spec in options},
    }

    rows = [
        [{"text": label, "callback_data": f"dl:{sel_id}:{k}"}]
        for k, label, _ in options
    ]
    await httpx.AsyncClient(timeout=15.0).post(
        f"https://api.telegram.org/bot{BOT_TOKEN}/editMessageText",
        json={
            "chat_id": chat_id,
            "message_id": msg_id,
            "text": f"<b>{title}</b>\nChoose quality to download:",
            "parse_mode": "HTML",
            "reply_markup": {"inline_keyboard": rows},
        },
    )


async def download_direct(url: str, path: str, tracker: ProgressTracker) -> None:
    start = time.monotonic()
    downloaded = 0
    async with httpx.AsyncClient(follow_redirects=True, timeout=180.0) as client:
        async with client.stream("GET", url) as res:
            res.raise_for_status()
            total = int(res.headers.get("content-length") or "0")
            with open(path, "wb") as f:
                async for chunk in res.aiter_bytes(chunk_size=512 * 1024):
                    if tracker.is_cancelled():
                        raise JobCancelled()
                    if chunk:
                        f.write(chunk)
                        downloaded += len(chunk)
                        elapsed = max(time.monotonic() - start, 0.05)
                        speed = downloaded / elapsed
                        pct = (downloaded / total * 100.0) if total > 0 else 0.0
                        await tracker.edit(
                            tracker.render("⬇️ Downloading...", pct, speed, downloaded, total),
                            reply_markup=cancel_keyboard(tracker.job_id),
                        )


def _run_ytdlp_once(url: str, tmp_dir: str, tracker: ProgressTracker, format_spec: str) -> str:
    import yt_dlp

    def hook(d: dict) -> None:
        if tracker.is_cancelled():
            raise JobCancelled()
        if d.get("status") == "downloading":
            downloaded = int(d.get("downloaded_bytes") or 0)
            total = int(d.get("total_bytes") or d.get("total_bytes_estimate") or 0)
            speed = float(d.get("speed") or 0.0)
            pct = (downloaded / total * 100.0) if total > 0 else 0.0
            tracker.update_from_thread("⬇️ Downloading...", pct, speed, downloaded, total)

    out_template = os.path.join(tmp_dir, "%(title).80s.%(ext)s")
    ydl_opts = build_ytdlp_base_opts()
    ydl_opts.update({
        "outtmpl": out_template,
        "format": format_spec,
        "progress_hooks": [hook],
    })
    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(url, download=True)
        if tracker.is_cancelled():
            raise JobCancelled()
        prepared = ydl.prepare_filename(info)
        if os.path.exists(prepared):
            return prepared
        files = glob.glob(os.path.join(tmp_dir, "*"))
        if not files:
            raise RuntimeError("yt-dlp downloaded no file")
        return max(files, key=os.path.getsize)


def download_with_ytdlp(url: str, tmp_dir: str, tracker: ProgressTracker, format_spec: str) -> str:
    try:
        return _run_ytdlp_once(url, tmp_dir, tracker, format_spec)
    except JobCancelled:
        raise
    except Exception as e:
        if format_spec != "best[ext=mp4]/best" and "Requested format is not available" in str(e):
            return _run_ytdlp_once(url, tmp_dir, tracker, "best[ext=mp4]/best")
        raise


async def handle_url(
    chat_id: int,
    url: str,
    format_spec: str = "best[ext=mp4]/best",
    status_msg_id: int = 0,
) -> None:
    missing = missing_vars()
    if missing:
        await send_status_msg(chat_id, f"Missing vars: {', '.join(missing)}")
        return

    job_id = uuid.uuid4().hex[:10]
    ACTIVE_JOBS[job_id] = {"cancelled": False}
    loop = asyncio.get_running_loop()

    if status_msg_id:
        msg_id = status_msg_id
        async with httpx.AsyncClient(timeout=15.0) as client:
            await client.post(
                f"https://api.telegram.org/bot{BOT_TOKEN}/editMessageText",
                json={
                    "chat_id": chat_id,
                    "message_id": msg_id,
                    "text": "⬇️ Starting download...\n[□□□□□□□□□□□□] 0.0%",
                    "reply_markup": cancel_keyboard(job_id),
                },
            )
    else:
        msg_id = await send_status_msg(
            chat_id,
            "⬇️ Starting download...\n[□□□□□□□□□□□□] 0.0%",
            reply_markup=cancel_keyboard(job_id),
        )

    tracker = ProgressTracker(chat_id, msg_id, job_id, loop)
    tmp_dir = tempfile.mkdtemp(prefix="shadow_")

    try:
        try:
            file_path = await asyncio.to_thread(download_with_ytdlp, url, tmp_dir, tracker, format_spec)
        except JobCancelled:
            raise
        except Exception:
            if tracker.is_cancelled():
                raise JobCancelled()
            file_path = os.path.join(tmp_dir, get_filename(url))
            await download_direct(url, file_path, tracker)

        if tracker.is_cancelled():
            raise JobCancelled()

        size = os.path.getsize(file_path)
        await tracker.edit(
            tracker.render("⬆️ Uploading...", 0.0, 0.0, 0, size),
            reply_markup=cancel_keyboard(job_id),
            force=True,
        )
        await send_doc_via_bot(chat_id, file_path, tracker)
    except JobCancelled:
        await tracker.edit("⛔ Cancelled.", reply_markup={"inline_keyboard": []}, force=True)
    except Exception as e:
        await tracker.edit(f"❌ Error: {e}", reply_markup={"inline_keyboard": []}, force=True)
    finally:
        ACTIVE_JOBS.pop(job_id, None)
        shutil.rmtree(tmp_dir, ignore_errors=True)


async def _process_webhook(request: Request):
    data = await request.json()

    cb = data.get("callback_query")
    if cb:
        cb_id = cb.get("id", "")
        user_id = (cb.get("from") or {}).get("id")
        cb_data = (cb.get("data") or "").strip()
        msg = cb.get("message") or {}
        chat_id = (msg.get("chat") or {}).get("id")
        message_id = msg.get("message_id")

        if OWNER_ID and user_id != OWNER_ID:
            await answer_callback(cb_id, "Not allowed.")
            return {"ok": True}

        if cb_data.startswith("cancel:"):
            job_id = cb_data.split(":", 1)[1]
            if job_id in ACTIVE_JOBS:
                ACTIVE_JOBS[job_id]["cancelled"] = True
                await answer_callback(cb_id, "Cancelling...")
            else:
                await answer_callback(cb_id, "Already finished or expired.")
                if chat_id and message_id:
                    async with httpx.AsyncClient(timeout=10.0) as client:
                        await client.post(
                            f"https://api.telegram.org/bot{BOT_TOKEN}/editMessageReplyMarkup",
                            json={"chat_id": chat_id, "message_id": message_id, "reply_markup": {"inline_keyboard": []}},
                        )
            return {"ok": True}

        if cb_data.startswith("dl:"):
            parts = cb_data.split(":", 2)
            if len(parts) == 3:
                _, sel_id, choice_key = parts
                entry = PENDING_CHOICES.pop(sel_id, None)
                if not entry or choice_key not in entry.get("formats", {}):
                    await answer_callback(cb_id, "Selection expired. Send link again.")
                    return {"ok": True}
                await answer_callback(cb_id, "Starting download...")
                await handle_url(
                    chat_id=int(entry["chat_id"]),
                    url=entry["url"],
                    format_spec=entry["formats"][choice_key],
                    status_msg_id=int(message_id or 0),
                )
            return {"ok": True}

        return {"ok": True}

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
        if is_youtube_url(text):
            await present_youtube_qualities(chat_id, text)
        else:
            await handle_url(chat_id, text)
        return {"ok": True}

    await send_status_msg(chat_id, "Send /start or a link.")
    return {"ok": True}


@app.get("/")
@app.get("/api/index")
def root():
    return {"working": True, "missing_vars": missing_vars()}


@app.post("/")
@app.post("/api/index")
async def webhook(request: Request):
    return await _process_webhook(request)


@app.api_route("/{full_path:path}", methods=["GET", "POST"])
async def catch_all(full_path: str, request: Request):
    if request.method == "POST":
        return await _process_webhook(request)
    return {"working": True, "path": full_path, "missing_vars": missing_vars()}
    
