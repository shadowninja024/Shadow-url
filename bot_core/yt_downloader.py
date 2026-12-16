import asyncio
import glob
import os
import tempfile
import uuid
from urllib.parse import urlparse

from .config_and_ui import (
    ACTIVE_JOBS,
    BOT_API_LIMIT_BYTES,
    JobCancelled,
    ProgressTracker,
    YTDLP_PROXY,
    cancel_keyboard,
    get_http_client,
    has_active_job_for_url,
    missing_vars,
    send_status_msg,
    write_cookies_file,
)
from .media_preview import has_ffmpeg
from .telegram_uploader import send_document_smart

YT_HOSTS = {
    "youtube.com",
    "www.youtube.com",
    "m.youtube.com",
    "music.youtube.com",
    "youtu.be",
}

YT_CLIENT_PROFILES: list[list[str] | None] = [
    ["ios", "tv_embedded", "web"],
    ["android", "web"],
    None,
]

YT_FORMAT_CANDIDATES: list[str] = [
    "best[ext=mp4]/best",
    "bv*[ext=mp4]+ba[ext=m4a]/b[ext=mp4]/bv*+ba/b",
    "bestvideo*+bestaudio*/best",
    "best",
    "worst",
]


def is_youtube_url(url: str) -> bool:
    try:
        host = (urlparse(url).netloc or "").lower().split(":", 1)[0]
        return host in YT_HOSTS or host.endswith(".youtube.com")
    except Exception:
        return False


def _build_yt_opts(clients: list[str] | None = None, cookie_path: str | None = None) -> dict:
    opts: dict = {
        "noplaylist": True,
        "quiet": True,
        "no_warnings": True,
        "concurrent_fragment_downloads": 4,
    }
    if cookie_path:
        opts["cookiefile"] = cookie_path
    if clients:
        opts["extractor_args"] = {"youtube": {"player_client": clients}}
    if YTDLP_PROXY:
        opts["proxy"] = YTDLP_PROXY
    return opts


def _pick_yt_format(info: dict | None, allow_merge: bool) -> str | None:
    if not isinstance(info, dict):
        return None
    formats = info.get("formats") or []
    usable = [f for f in formats if f.get("url") and f.get("protocol") != "mhtml"]
    if not usable:
        return None

    progressive = [
        f for f in usable
        if (f.get("vcodec") and f.get("vcodec") != "none")
        and (f.get("acodec") and f.get("acodec") != "none")
    ]
    if progressive:
        best_p = max(progressive, key=lambda f: ((f.get("height") or 0), (f.get("tbr") or 0)))
        return str(best_p["format_id"])

    if allow_merge:
        videos = [f for f in usable if f.get("vcodec") and f.get("vcodec") != "none"]
        audios = [f for f in usable if f.get("acodec") and f.get("acodec") != "none"]
        if videos and audios:
            best_v = max(videos, key=lambda f: ((f.get("height") or 0), (f.get("tbr") or 0)))
            best_a = max(audios, key=lambda f: (f.get("abr") or f.get("tbr") or 0))
            return f"{best_v['format_id']}+{best_a['format_id']}"

    return str(usable[-1]["format_id"])


def _download_yt_sync(
    url: str,
    tmp_dir: str,
    tracker: ProgressTracker,
    out_meta: dict | None = None,
) -> str:
    import yt_dlp

    cookie_path = write_cookies_file(tmp_dir)
    allow_merge = has_ffmpeg()

    def hook(d: dict) -> None:
        if tracker.is_cancelled():
            raise JobCancelled()
        if d.get("status") == "downloading":
            downloaded = int(d.get("downloaded_bytes") or 0)
            total = int(d.get("total_bytes") or d.get("total_bytes_estimate") or 0)
            speed = float(d.get("speed") or 0.0)
            pct = (downloaded / total * 100.0) if total > 0 else 0.0
            tracker.update_from_thread("⬇️ Downloading YouTube...", pct, speed, downloaded, total)

    last_err: Exception | None = None
    for clients in YT_CLIENT_PROFILES:
        if tracker.is_cancelled():
            raise JobCancelled()
        base_opts = _build_yt_opts(clients=clients, cookie_path=cookie_path)

        inspected_info: dict = {}
        picked_fmt: str | None = None
        try:
            inspect_opts = dict(base_opts)
            inspect_opts["skip_download"] = True
            with yt_dlp.YoutubeDL(inspect_opts) as ydl_i:
                info = ydl_i.extract_info(url, download=False)
                if isinstance(info, dict):
                    inspected_info = info
                    picked_fmt = _pick_yt_format(info, allow_merge=allow_merge)
        except JobCancelled:
            raise
        except Exception as e:
            last_err = e

        fmt_queue: list[str] = []
        if picked_fmt:
            fmt_queue.append(picked_fmt)
        for cand in YT_FORMAT_CANDIDATES:
            if cand not in fmt_queue:
                fmt_queue.append(cand)

        for fmt_spec in fmt_queue:
            if tracker.is_cancelled():
                raise JobCancelled()
            dl_opts = dict(base_opts)
            dl_opts.update({
                "outtmpl": os.path.join(tmp_dir, "%(title).80s.%(ext)s"),
                "format": fmt_spec,
                "progress_hooks": [hook],
            })
            try:
                with yt_dlp.YoutubeDL(dl_opts) as ydl_d:
                    dl_info = ydl_d.extract_info(url, download=True)
                    if tracker.is_cancelled():
                        raise JobCancelled()
                    src_info = dl_info if isinstance(dl_info, dict) else inspected_info
                    if out_meta is not None and isinstance(src_info, dict):
                        out_meta["title"] = str(src_info.get("title") or "").strip()
                        out_meta["thumbnail"] = str(src_info.get("thumbnail") or "").strip()
                        out_meta["duration"] = int(float(src_info.get("duration") or 0))
                        out_meta["width"] = int(src_info.get("width") or 0)
                        out_meta["height"] = int(src_info.get("height") or 0)
                        out_meta["webpage_url"] = str(src_info.get("webpage_url") or url).strip()
                    prepared = ydl_d.prepare_filename(dl_info)
                    if os.path.exists(prepared):
                        return prepared
                    files = glob.glob(os.path.join(tmp_dir, "*"))
                    if files:
                        return max(files, key=os.path.getsize)
            except JobCancelled:
                raise
            except Exception as exc:
                last_err = exc
                if "Requested format is not available" in str(exc):
                    continue
                break

    if last_err is not None:
        raise last_err
    raise RuntimeError("YouTube download failed")


async def handle_youtube_url(chat_id: int, url: str) -> None:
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
        "⬇️ Starting YouTube download...\n[□□□□□□□□□□□□] 0.0%",
        reply_markup=cancel_keyboard(job_id),
    )
    tracker = ProgressTracker(chat_id, msg_id, job_id, loop)
    tmp_dir = tempfile.mkdtemp(prefix="shadow_yt_")
    yt_meta: dict = {}

    try:
        file_path = await asyncio.to_thread(_download_yt_sync, url, tmp_dir, tracker, yt_meta)
        if tracker.is_cancelled():
            raise JobCancelled()

        size = os.path.getsize(file_path)
        stage_label = "⬆️ Uploading (User Session)..." if size > BOT_API_LIMIT_BYTES else "⬆️ Uploading..."
        await tracker.edit(
            tracker.render(stage_label, 0.0, 0.0, 0, size),
            reply_markup=cancel_keyboard(job_id),
            force=True,
        )
        await send_document_smart(chat_id, file_path, tracker, tmp_dir=tmp_dir, source_url=url, meta=yt_meta)
        await tracker.edit(
            tracker.render("✅ Uploaded", 100.0, 0.0, size, size),
            reply_markup={"inline_keyboard": []},
            force=True,
        )
    except JobCancelled:
        await tracker.edit("⛔ Cancelled.", reply_markup={"inline_keyboard": []}, force=True)
    except Exception as e:
        tb_tail = str(e).splitlines()[-1][:260]
        await tracker.edit(f"❌ YouTube Error: {tb_tail}", reply_markup={"inline_keyboard": []}, force=True)
    finally:
        ACTIVE_JOBS.pop(job_id, None)
        import shutil
        shutil.rmtree(tmp_dir, ignore_errors=True)
