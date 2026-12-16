import asyncio
import os
import time
from urllib.parse import urlparse
import httpx

API_ID = int((os.environ.get("TELEGRAM_API") or "0").strip() or "0")
API_HASH = (os.environ.get("TELEGRAM_HASH") or "").strip()
BOT_TOKEN = (os.environ.get("BOT_TOKEN") or "").strip()
USER_SESSION_STRING = (os.environ.get("USER_SESSION_STRING") or "").strip()
OWNER_ID = int((os.environ.get("OWNER_ID") or "0").strip() or "0")
UPLOAD_GROUP_ID = int(
    (
        os.environ.get("UPLOAD_GROUP_ID")
        or os.environ.get("GROUP_CHAT_ID")
        or os.environ.get("TARGET_GROUP_ID")
        or "0"
    ).strip()
    or "0"
)
YTDLP_PROXY = (os.environ.get("YTDLP_PROXY") or "").strip()
YT_COOKIES = os.environ.get("YT_COOKIES") or ""

BOT_API_LIMIT_BYTES = 50 * 1024 * 1024
PROGRESS_EDIT_INTERVAL = 2.0

ANY_AVAILABLE_FORMAT = "bv*+ba/b/best"
FALLBACK_FORMATS = [
    "b/best",
    "bv*/ba/bestvideo/bestaudio",
]

PLAYER_CLIENT_ATTEMPTS = [
    ["mweb", "web"],
    ["web_safari", "mweb"],
    ["default", "web"],
    [],
]

ACTIVE_JOBS: dict[str, dict[str, object]] = {}
LIVE_PROGRESS: dict[str, dict[str, object]] = {}
SEEN_UPDATES: dict[int, float] = {}
_SHARED_HTTP: httpx.AsyncClient | None = None


class JobCancelled(Exception):
    pass


async def get_http_client() -> httpx.AsyncClient:
    global _SHARED_HTTP
    if _SHARED_HTTP is None or _SHARED_HTTP.is_closed:
        _SHARED_HTTP = httpx.AsyncClient(
            timeout=httpx.Timeout(240.0, connect=20.0),
            limits=httpx.Limits(max_connections=20, max_keepalive_connections=10),
        )
    return _SHARED_HTTP


def mark_update_seen(update_id: int | None) -> bool:
    if update_id is None:
        return False
    now = time.monotonic()
    stale = [k for k, ts in SEEN_UPDATES.items() if (now - ts) > 300.0]
    for k in stale:
        SEEN_UPDATES.pop(k, None)
    if update_id in SEEN_UPDATES:
        return True
    SEEN_UPDATES[update_id] = now
    return False


def has_active_job_for_url(chat_id: int, url: str) -> bool:
    for job in ACTIVE_JOBS.values():
        if not job.get("cancelled") and job.get("chat_id") == chat_id and job.get("url") == url:
            return True
    return False


def normalize_cookies_text(raw: str) -> str:
    cleaned = raw.replace("\r\n", "\n").replace("\r", "\n").strip()
    if not cleaned:
        return ""
    if "# Netscape HTTP Cookie File" not in cleaned and "\\n" in cleaned:
        cleaned = cleaned.replace("\\n", "\n").replace("\\t", "\t").strip()
    return cleaned + "\n"


def write_cookies_file(tmp_dir: str) -> str | None:
    normalized = normalize_cookies_text(YT_COOKIES)
    if not normalized:
        return None
    cookie_path = os.path.join(tmp_dir, "cookies.txt")
    with open(cookie_path, "w", encoding="utf-8", newline="\n") as f:
        f.write(normalized)
    return cookie_path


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
    return {"inline_keyboard": [[{"text": "❌ Cancel", "callback_data": f"cancel:{job_id}"}]]}


LIVE_PROGRESS_FILE = "/tmp/shadow_live_progress.json"


def _load_disk_progress() -> dict[str, dict[str, object]]:
    import json
    try:
        if os.path.isfile(LIVE_PROGRESS_FILE):
            with open(LIVE_PROGRESS_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                return data
    except Exception:
        pass
    return {}


def _save_disk_progress(store: dict[str, dict[str, object]]) -> None:
    import json
    try:
        with open(LIVE_PROGRESS_FILE, "w", encoding="utf-8") as f:
            json.dump(store, f)
    except Exception:
        pass


def _kv_config() -> tuple[str, str]:
    url = (os.environ.get("KV_REST_API_URL") or os.environ.get("UPSTASH_REDIS_REST_URL") or "").strip().rstrip("/")
    token = (os.environ.get("KV_REST_API_TOKEN") or os.environ.get("UPSTASH_REDIS_REST_TOKEN") or "").strip()
    return url, token


async def _push_kv_progress(payload_map: dict[str, dict[str, object]]) -> None:
    import json
    url, token = _kv_config()
    if not url or not token:
        return
    try:
        client = await get_http_client()
        await client.post(
            f"{url}/set/shadow_live_progress",
            headers={"Authorization": f"Bearer {token}"},
            content=json.dumps(payload_map),
            timeout=5.0,
        )
    except Exception:
        pass


async def fetch_remote_live_progress() -> dict[str, dict[str, object]]:
    import json
    merged = _load_disk_progress()
    merged.update(LIVE_PROGRESS)
    url, token = _kv_config()
    if url and token:
        try:
            client = await get_http_client()
            res = await client.get(
                f"{url}/get/shadow_live_progress",
                headers={"Authorization": f"Bearer {token}"},
                timeout=5.0,
            )
            if res.status_code == 200:
                body = res.json()
                raw_val = body.get("result")
                if isinstance(raw_val, str) and raw_val:
                    parsed = json.loads(raw_val)
                    if isinstance(parsed, dict):
                        for k, v in parsed.items():
                            if isinstance(v, dict):
                                cur = merged.get(k)
                                if not cur or float(v.get("updated_at") or 0) >= float(cur.get("updated_at") or 0):
                                    merged[k] = v
                elif isinstance(raw_val, dict):
                    for k, v in raw_val.items():
                        if isinstance(v, dict):
                            merged[k] = v
        except Exception:
            pass
    return merged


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

    def _record_live(
        self,
        text: str,
        stage: str | None = None,
        pct: float | None = None,
        speed_bps: float = 0.0,
        done_bytes: int = 0,
        total_bytes: int = 0,
    ) -> None:
        import re
        live_map = globals().setdefault("LIVE_PROGRESS", {})
        job = ACTIVE_JOBS.get(self.job_id) or {}
        prev = live_map.get(self.job_id) or _load_disk_progress().get(self.job_id) or {}
        url = str(job.get("url") or prev.get("url") or "")
        lines = [ln.strip() for ln in (text or "").splitlines() if ln.strip()]
        inferred_stage = stage or (lines[0] if lines else str(prev.get("stage") or "Working"))
        m_pct = re.search(r"(\d+(?:\.\d+)?)\s*%", text or "")
        parsed_pct = float(m_pct.group(1)) if m_pct else None
        is_done = any(k in inferred_stage for k in ("✅", "Done", "Uploaded", "Cancelled", "❌")) or (
            parsed_pct is not None and parsed_pct >= 100.0
        )
        final_pct = 100.0 if is_done else (
            pct if pct is not None else (parsed_pct if parsed_pct is not None else float(prev.get("pct") or 0.0))
        )
        entry: dict[str, object] = {
            "job_id": self.job_id,
            "url": url,
            "chat_id": self.chat_id,
            "message_id": self.message_id,
            "stage": inferred_stage,
            "pct": round(max(0.0, min(100.0, final_pct)), 1),
            "speed_bps": float(speed_bps or prev.get("speed_bps") or 0.0),
            "done_bytes": int(done_bytes or prev.get("done_bytes") or 0),
            "total_bytes": int(total_bytes or prev.get("total_bytes") or 0),
            "telegram_text": text,
            "text": text,
            "done": is_done,
            "updated_at": time.time(),
        }
        live_map[self.job_id] = entry
        disk = _load_disk_progress()
        disk[self.job_id] = entry
        _save_disk_progress(disk)
        try:
            if self.loop and not self.loop.is_closed():
                asyncio.run_coroutine_threadsafe(_push_kv_progress({self.job_id: entry}), self.loop)
        except Exception:
            pass

    def render(self, stage: str, pct: float, speed_bps: float, done_bytes: int, total_bytes: int) -> str:
        bar = make_bar(pct)
        size_part = f"{fmt_bytes(done_bytes)} / {fmt_bytes(total_bytes)}" if total_bytes > 0 else fmt_bytes(done_bytes)
        speed_part = f"{fmt_bytes(speed_bps)}/s" if speed_bps > 0 else "—"
        rendered = f"{stage}\n[{bar}] {pct:.1f}%\n📦 {size_part}  |  ⚡ {speed_part}"
        self._record_live(rendered, stage=stage, pct=pct, speed_bps=speed_bps, done_bytes=done_bytes, total_bytes=total_bytes)
        return rendered

    async def edit(self, text: str, reply_markup: dict | None = None, force: bool = False) -> None:
        self._record_live(text)
        if not BOT_TOKEN or not self.message_id:
            return
        now = time.monotonic()
        if not force and (now - self.last_edit) < PROGRESS_EDIT_INTERVAL:
            return
        if text == self.last_text and reply_markup is None and not force:
            return
        self.last_edit = now
        self.last_text = text
        payload: dict = {"chat_id": self.chat_id, "message_id": self.message_id, "text": text}
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup
        try:
            client = await get_http_client()
            await client.post(f"https://api.telegram.org/bot{BOT_TOKEN}/editMessageText", json=payload, timeout=12.0)
        except Exception:
            pass

    def update_from_thread(self, stage: str, pct: float, speed_bps: float, done_bytes: int, total_bytes: int) -> None:
        if self.is_cancelled():
            raise JobCancelled()
        now = time.monotonic()
        if (now - self.last_edit) < PROGRESS_EDIT_INTERVAL:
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
    def __init__(self, path: str, on_bytes, check_cancel, chunk_size: int = 512 * 1024):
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
            self._on_bytes(self._sent, self._sent / elapsed)
        return data

    def close(self) -> None:
        self._f.close()


async def send_status_msg(chat_id: int, text: str, reply_markup: dict | None = None) -> int:
    if not BOT_TOKEN:
        return 0
    payload: dict = {"chat_id": chat_id, "text": text}
    if reply_markup is not None:
        payload["reply_markup"] = reply_markup
    client = await get_http_client()
    res = await client.post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage", json=payload, timeout=15.0)
    data = res.json()
    return int(((data.get("result") or {}).get("message_id")) or 0)


async def answer_callback(callback_query_id: str, text: str) -> None:
    if not BOT_TOKEN:
        return
    try:
        client = await get_http_client()
        await client.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/answerCallbackQuery",
            json={"callback_query_id": callback_query_id, "text": text},
            timeout=10.0,
        )
    except Exception:
        pass


def get_filename(url: str) -> str:
    return os.path.basename(urlparse(url).path) or "file.bin"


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
