import asyncio
import os
import shutil
import tempfile
import urllib.request
import uuid
from urllib.parse import urlparse

from .config_and_ui import (
    ACTIVE_JOBS,
    BOT_API_LIMIT_BYTES,
    JobCancelled,
    ProgressTracker,
    YTDLP_PROXY,
    cancel_keyboard,
    has_active_job_for_url,
    missing_vars,
    send_status_msg,
    write_cookies_file,
)
from .media_preview import AUDIO_EXTS, IMAGE_EXTS, VIDEO_EXTS, get_ffmpeg
from .telegram_uploader import send_document_smart

YT_HOSTS = {
    "youtube.com",
    "www.youtube.com",
    "m.youtube.com",
    "music.youtube.com",
    "youtu.be",
}

# Tried in order for YouTube only (None = yt-dlp's own default clients). Other sites use a single attempt.
YT_CLIENT_ATTEMPTS: list[list[str] | None] = [None, ["mweb"], ["web_safari"], ["android_vr"], ["tv"]]

# yt-dlp needs a JavaScript runtime for YouTube now. Vercel has none, so a tiny static QuickJS binary (~1-2 MB)
# is downloaded once into /tmp. Override the URL with env QJS_URL if you host your own copy.
_QJS_URL = os.environ.get("QJS_URL") or "https://github.com/quickjs-ng/quickjs/releases/latest/download/qjs-linux-x86_64"
_QJS_PATH = os.path.join(tempfile.gettempdir(), "qjs_bin")
_QJS_FAILED = False

_FATAL_MARKERS = (
    "unsupported url", "private video", "video unavailable", "this video is unavailable",
    "members-only", "members only", "has been removed", "does not exist", "no video could be found",
)


def is_youtube_url(url: str) -> bool:
    try:
        host = (urlparse(url).netloc or "").lower().split(":", 1)[0]
        return host in YT_HOSTS or host.endswith(".youtube.com")
    except Exception:
        return False


def _js_runtimes() -> dict:
    global _QJS_FAILED
    for name in ("deno", "node", "bun"):
        p = shutil.which(name)
        if p:
            return {name: {"path": p}}
    if os.path.isfile(_QJS_PATH) and os.access(_QJS_PATH, os.X_OK):
        return {"quickjs": {"path": _QJS_PATH}}
    if _QJS_FAILED:
        return {}
    try:
        tmp = _QJS_PATH + ".tmp"
        req = urllib.request.Request(_QJS_URL, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=40) as r, open(tmp, "wb") as f:
            shutil.copyfileobj(r, f)
        if os.path.getsize(tmp) < 100_000:
            raise RuntimeError("downloaded QuickJS file is too small")
        os.chmod(tmp, 0o755)
        os.replace(tmp, _QJS_PATH)
        return {"quickjs": {"path": _QJS_PATH}}
    except Exception as exc:
        _QJS_FAILED = True
        print(f"[yt] could not fetch QuickJS: {exc}", flush=True)
        try:
            os.remove(_QJS_PATH + ".tmp")
        except Exception:
            pass
        return {}


def _format_spec(cap_mb: int, can_merge: bool) -> str:
    """Telegram-friendly H.264/AAC MP4 first, capped to what fits in /tmp, then progressively looser."""
    c = f"[filesize<?{cap_mb}M]"
    if not can_merge:  # no ffmpeg -> only single-file (progressive) formats
        return f"b[ext=mp4]{c}/b{c}/b[ext=mp4]/b/worst"
    return "/".join([
        f"bv*[vcodec^=avc1]{c}+ba[ext=m4a]/b[vcodec^=avc1][acodec^=mp4a]{c}",
        f"bv*[ext=mp4]{c}+ba[ext=m4a]/b[ext=mp4]{c}",
        f"bv*{c}+ba/b{c}",
        "bv*+ba/b", "best", "worst",
    ])


def _build_opts(tmp_dir, clients, cookie_path, yt, cap_mb, ffmpeg_bin, hook) -> dict:
    opts: dict = {
        "noplaylist": True,
        "quiet": True,
        "no_warnings": True,
        "outtmpl": os.path.join(tmp_dir, "%(id)s.%(ext)s"),
        "format": _format_spec(cap_mb, bool(ffmpeg_bin)),
        "merge_output_format": "mp4",
        "concurrent_fragment_downloads": 4,
        "retries": 3,
        "fragment_retries": 3,
        "socket_timeout": 30,
        "progress_hooks": [hook],
    }
    if ffmpeg_bin:
        opts["ffmpeg_location"] = ffmpeg_bin
    if cookie_path:
        opts["cookiefile"] = cookie_path
    if YTDLP_PROXY:
        opts["proxy"] = YTDLP_PROXY
    if yt:
        runtimes = _js_runtimes()
        if runtimes:
            opts["js_runtimes"] = runtimes
        opts["remote_components"] = ["ejs:github"]  # fallback source for the challenge solver scripts
        if clients:
            opts["extractor_args"] = {"youtube": {"player_client": clients}}
    return opts


def _collect_media(tmp_dir: str) -> list[str]:
    allowed = VIDEO_EXTS | AUDIO_EXTS | IMAGE_EXTS
    found: list[str] = []
    for root, _dirs, names in os.walk(tmp_dir):
        for n in names:
            if os.path.splitext(n)[1].lower() in allowed:
                found.append(os.path.join(root, n))
    found.sort(key=lambda p: (os.path.getmtime(p), p))
    return found


def _wipe_partials(tmp_dir: str) -> None:
    for n in os.listdir(tmp_dir):
        if n == "cookies.txt":
            continue
        p = os.path.join(tmp_dir, n)
        try:
            shutil.rmtree(p, ignore_errors=True) if os.path.isdir(p) else os.remove(p)
        except Exception:
            pass


def _friendly_error(exc: Exception, url: str) -> str:
    raw = " ".join(str(exc).split())
    low = raw.lower()
    if "not a bot" in low or "sign in to confirm" in low:
        return ("YouTube blocked this server's IP (bot check). Add YT_COOKIES (cookies.txt exported from a logged-in "
                "browser) and/or YTDLP_PROXY (residential proxy) in Vercel env vars.")
    if "instagram" in url.lower() and any(k in low for k in ("login", "empty media", "rate-limit", "rate limit", "cookies", "not granting access")):
        return "Instagram needs a logged-in session: put instagram.com cookies (cookies.txt) into YT_COOKIES."
    if "unsupported url" in low:
        return "This link is not supported by yt-dlp."
    if "javascript runtime" in low or "challenge" in low:
        return "YouTube JS challenge failed (no JS runtime). Check that QuickJS could be downloaded (env QJS_URL) or use cookies."
    return raw[-260:] or "Download failed"


def _download_sync(url: str, tmp_dir: str, tracker: ProgressTracker, meta: dict) -> list[str]:
    import yt_dlp

    cookie_path = write_cookies_file(tmp_dir)
    ffmpeg_bin = get_ffmpeg()
    yt = is_youtube_url(url)
    free_mb = shutil.disk_usage(tmp_dir).free // (1024 * 1024)
    # merge needs video + audio + output on disk at once -> ~2.4x the final size
    cap_mb = max(30, int((free_mb - 24) / (2.4 if ffmpeg_bin else 1.2)))

    def hook(d: dict) -> None:
        if tracker.is_cancelled():
            raise JobCancelled()
        if d.get("status") == "downloading":
            downloaded = int(d.get("downloaded_bytes") or 0)
            total = int(d.get("total_bytes") or d.get("total_bytes_estimate") or 0)
            speed = float(d.get("speed") or 0.0)
            pct = (downloaded / total * 100.0) if total > 0 else 0.0
            tracker.update_from_thread("⬇️ Downloading...", pct, speed, downloaded, total)

    last_err: Exception | None = None
    for clients in (YT_CLIENT_ATTEMPTS if yt else [None]):
        if tracker.is_cancelled():
            raise JobCancelled()
        opts = _build_opts(tmp_dir, clients, cookie_path, yt, cap_mb, ffmpeg_bin, hook)
        try:
            try:
                ydl = yt_dlp.YoutubeDL(opts)
            except Exception:  # older yt-dlp without these options
                opts.pop("js_runtimes", None)
                opts.pop("remote_components", None)
                ydl = yt_dlp.YoutubeDL(opts)
            with ydl:
                info = ydl.extract_info(url, download=True)
            if tracker.is_cancelled():
                raise JobCancelled()
            files = _collect_media(tmp_dir)
            if files:
                main = info if isinstance(info, dict) else {}
                entries = main.get("entries")
                if entries:
                    entries = [e for e in entries if isinstance(e, dict)]
                    main = entries[0] if entries else main
                meta["title"] = str(main.get("title") or (info or {}).get("title") or "").strip()
                meta["thumbnail"] = str(main.get("thumbnail") or "").strip()
                meta["duration"] = int(float(main.get("duration") or 0))
                meta["width"] = int(main.get("width") or 0)
                meta["height"] = int(main.get("height") or 0)
                meta["webpage_url"] = str(main.get("webpage_url") or url).strip()
                return files
            last_err = RuntimeError("yt-dlp finished but produced no media file")
        except JobCancelled:
            raise
        except Exception as exc:
            if tracker.is_cancelled():
                raise JobCancelled()
            last_err = exc
            if any(k in str(exc).lower() for k in _FATAL_MARKERS):
                break
        _wipe_partials(tmp_dir)
    raise last_err or RuntimeError("Download failed")


async def handle_ytdlp_url(chat_id: int, url: str) -> None:
    missing = missing_vars()
    if missing:
        await send_status_msg(chat_id, f"Missing vars: {', '.join(missing)}")
        return

    if has_active_job_for_url(chat_id, url):
        await send_status_msg(chat_id, "⏳ Already processing this link.")
        return

    job_id = uuid.uuid4().hex[:10]
    ACTIVE_JOBS[job_id] = {"cancelled": False, "chat_id": chat_id, "url": url}
    loop = asyncio.get_running_loop()
    msg_id = await send_status_msg(
        chat_id,
        "⬇️ Starting download...\n[□□□□□□□□□□□□] 0.0%",
        reply_markup=cancel_keyboard(job_id),
    )
    tracker = ProgressTracker(chat_id, msg_id, job_id, loop)
    tmp_dir = tempfile.mkdtemp(prefix="shadow_yt_")
    meta: dict = {}

    try:
        files = await asyncio.to_thread(_download_sync, url, tmp_dir, tracker, meta)
        if tracker.is_cancelled():
            raise JobCancelled()

        total_files = len(files)
        base_title = meta.get("title") or ""
        for idx, fpath in enumerate(files, start=1):
            if tracker.is_cancelled():
                raise JobCancelled()
            size = os.path.getsize(fpath)
            stage = "⬆️ Uploading (User Session)..." if size > BOT_API_LIMIT_BYTES else "⬆️ Uploading..."
            if total_files > 1:
                stage = f"{stage} [{idx}/{total_files}]"
            await tracker.edit(
                tracker.render(stage, 0.0, 0.0, 0, size),
                reply_markup=cancel_keyboard(job_id),
                force=True,
            )
            item_meta = dict(meta)
            if total_files > 1:
                item_meta["title"] = f"{base_title or 'Media'} ({idx}/{total_files})"
                if idx > 1:
                    item_meta.pop("thumbnail", None)  # site thumbnail belongs to item 1 only
            await send_document_smart(chat_id, fpath, tracker, tmp_dir=tmp_dir, source_url=url, meta=item_meta)
            try:
                os.remove(fpath)
            except Exception:
                pass
        await tracker.edit(
            f"✅ Uploaded {total_files} file(s)" if total_files > 1 else "✅ Uploaded",
            reply_markup={"inline_keyboard": []},
            force=True,
        )
    except JobCancelled:
        await tracker.edit("⛔ Cancelled.", reply_markup={"inline_keyboard": []}, force=True)
    except Exception as e:
        await tracker.edit(f"❌ Error: {_friendly_error(e, url)}", reply_markup={"inline_keyboard": []}, force=True)
    finally:
        ACTIVE_JOBS.pop(job_id, None)
        shutil.rmtree(tmp_dir, ignore_errors=True)


# Backwards-compatible name (bot_core/__init__.py imports this one).
handle_youtube_url = handle_ytdlp_url
