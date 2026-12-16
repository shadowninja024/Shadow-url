def build_ytdlp_opts(clients: list[str] | None = None, cookie_path: str | None = None) -> dict:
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


import asyncio
import glob
import os
import shutil
import tempfile
import time
import uuid
from urllib.parse import urlparse

from .config_and_ui import (
    ACTIVE_JOBS,
    ANY_AVAILABLE_FORMAT,
    BOT_API_LIMIT_BYTES,
    FALLBACK_FORMATS,
    JobCancelled,
    PLAYER_CLIENT_ATTEMPTS,
    ProgressTracker,
    YTDLP_PROXY,
    cancel_keyboard,
    fmt_bytes,
    get_filename,
    get_http_client,
    has_active_job_for_url,
    missing_vars,
    send_status_msg,
    write_cookies_file,
)
from .media_preview import AUDIO_EXTS, VIDEO_EXTS, _build_video_thumbnail, _friendly_title, has_ffmpeg
from .space_scheduler import TASK_SCHEDULER
from .telegram_uploader import send_document_smart

LARGE_FILE_THRESHOLD_BYTES = 200 * 1024 * 1024
LARGE_CHUNK_BYTES = 200 * 1024 * 1024


def _cleanup_stale_temp_dirs(keep_prefix: str = "") -> None:
    base_tmp = tempfile.gettempdir()
    try:
        for entry in os.listdir(base_tmp):
            if not entry.startswith("shadow_"):
                continue
            if keep_prefix and entry.startswith(keep_prefix):
                continue
            full = os.path.join(base_tmp, entry)
            if os.path.isdir(full):
                shutil.rmtree(full, ignore_errors=True)
    except Exception:
        pass


def _cleanup_stale_temp_dirs(keep_prefix: str = "") -> None:
    base_tmp = tempfile.gettempdir()
    try:
        for entry in os.listdir(base_tmp):
            if not entry.startswith("shadow_"):
                continue
            if keep_prefix and entry.startswith(keep_prefix):
                continue
            full = os.path.join(base_tmp, entry)
            if os.path.isdir(full):
                shutil.rmtree(full, ignore_errors=True)
    except Exception:
        pass


async def _probe_remote_file(url: str, headers: dict[str, str]) -> tuple[int, bool]:
    total_bytes = 0
    accept_ranges = ""
    client = await get_http_client()
    try:
        head_res = await client.head(url, headers=headers, follow_redirects=True, timeout=10.0)
        if head_res.status_code < 400:
            total_bytes = int(head_res.headers.get("content-length") or "0")
            accept_ranges = (head_res.headers.get("accept-ranges") or "").lower()
    except Exception:
        pass

    if total_bytes <= 0 or not accept_ranges:
        probe_headers = {**headers, "Range": "bytes=0-0"}
        try:
            async with client.stream("GET", url, headers=probe_headers, follow_redirects=True, timeout=12.0) as res:
                if res.status_code == 206:
                    cr = res.headers.get("content-range") or ""
                    if "/" in cr:
                        tail = cr.rsplit("/", 1)[1].strip()
                        if tail.isdigit():
                            total_bytes = int(tail)
                    accept_ranges = "bytes"
                elif res.status_code < 400 and total_bytes <= 0:
                    total_bytes = int(res.headers.get("content-length") or "0")
        except Exception:
            pass

    return total_bytes, ("bytes" in accept_ranges)


async def _download_byte_range(
    url: str,
    part_path: str,
    start_byte: int,
    end_byte: int,
    total_file_bytes: int,
    overall_done_before: int,
    part_idx: int,
    total_parts: int,
    headers: dict[str, str],
    tracker: ProgressTracker,
    label_prefix: str = "⬇️",
) -> int:
    req_headers = {**headers, "Range": f"bytes={start_byte}-{end_byte}"}
    start_t = time.monotonic()
    written = 0
    client = await get_http_client()
    async with client.stream("GET", url, headers=req_headers, follow_redirects=True, timeout=180.0) as res:
        res.raise_for_status()
        if start_byte > 0 and res.status_code != 206:
            raise RuntimeError(f"Server ignored Range request (status {res.status_code}) for part {part_idx}/{total_parts}.")
        with open(part_path, "wb") as f_out:
            async for chunk in res.aiter_bytes(chunk_size=1024 * 1024):
                if tracker.is_cancelled():
                    raise JobCancelled()
                if chunk:
                    f_out.write(chunk)
                    written += len(chunk)
                    done_so_far = overall_done_before + written
                    speed = written / max(time.monotonic() - start_t, 0.05)
                    pct = (done_so_far / total_file_bytes * 100.0) if total_file_bytes > 0 else 0.0
                    await tracker.edit(
                        tracker.render(f"{label_prefix} Part {part_idx}/{total_parts}...", pct, speed, done_so_far, total_file_bytes),
                        reply_markup=cancel_keyboard(tracker.job_id),
                    )
    return written


async def _run_chunked_large_download(
    chat_id: int,
    url: str,
    total_bytes: int,
    headers: dict[str, str],
    tracker: ProgressTracker,
    tmp_dir: str,
    suggested_name: str = "",
    item_prefix: str = "",
    webpage_url: str = "",
) -> int:
    ranges: list[tuple[int, int]] = []
    cursor = 0
    while cursor < total_bytes:
        end = min(cursor + LARGE_CHUNK_BYTES - 1, total_bytes - 1)
        ranges.append((cursor, end))
        cursor = end + 1

    TASK_SCHEDULER.mark_large_by_url(webpage_url or url, total_bytes)
    total_parts = len(ranges)
    base_name = suggested_name or get_filename(url)
    _, ext = os.path.splitext(base_name)
    if not ext or ext.lower() not in VIDEO_EXTS | AUDIO_EXTS:
        ext = ".mp4"
    clean_stem = _friendly_title(base_name, url)
    prefix_tag = f"{item_prefix} " if item_prefix else ""

    overall_done = 0
    sent_parts = 0

    for idx, (r_start, r_end) in enumerate(ranges, start=1):
        if tracker.is_cancelled():
            raise JobCancelled()

        part_filename = f"{clean_stem}.part{idx:02d}of{total_parts:02d}{ext}"
        part_path = os.path.join(tmp_dir, part_filename)
        try:
            written = await _download_byte_range(
                url=url,
                part_path=part_path,
                start_byte=r_start,
                end_byte=r_end,
                total_file_bytes=total_bytes,
                overall_done_before=overall_done,
                part_idx=idx,
                total_parts=total_parts,
                headers=headers,
                tracker=tracker,
                label_prefix=f"⬇️ {prefix_tag}".strip(),
            )
            overall_done += written

            if not os.path.exists(part_path) or os.path.getsize(part_path) == 0:
                raise RuntimeError(f"Part {idx}/{total_parts} downloaded empty.")

            fsize = os.path.getsize(part_path)
            stage = "⬆️ Uploading Part (User Session)..." if fsize > BOT_API_LIMIT_BYTES else "⬆️ Uploading Part..."
            await tracker.edit(
                tracker.render(f"{stage} {prefix_tag}[{idx}/{total_parts}]".strip(), 0.0, 0.0, 0, fsize),
                reply_markup=cancel_keyboard(tracker.job_id),
                force=True,
            )
            part_thumb_dir = os.path.join(tmp_dir, f"thumb_part_{idx:02d}")
            os.makedirs(part_thumb_dir, exist_ok=True)
            part_title = f"{clean_stem} (Part {idx}/{total_parts})"
            thumb_path, vid_w, vid_h, vid_dur = await asyncio.to_thread(
                _build_video_thumbnail, part_path, part_thumb_dir, part_title, fmt_bytes(fsize)
            )
            part_meta = {
                "title": part_title,
                "webpage_url": webpage_url or url,
                "thumb": thumb_path,
                "width": vid_w,
                "height": vid_h,
                "duration": vid_dur,
                "supports_streaming": True,
            }
            await send_document_smart(
                chat_id,
                part_path,
                tracker,
                tmp_dir=part_thumb_dir,
                source_url=url,
                meta=part_meta,
            )
            sent_parts += 1
        finally:
            try:
                if os.path.exists(part_path):
                    os.remove(part_path)
            except Exception:
                pass
            try:
                if "part_thumb_dir" in locals() and os.path.isdir(part_thumb_dir):
                    shutil.rmtree(part_thumb_dir, ignore_errors=True)
            except Exception:
                pass

    return sent_parts


async def handle_large_direct_url(chat_id: int, url: str, total_bytes: int, headers: dict[str, str]) -> None:
    path_ext = os.path.splitext(urlparse(url).path or "")[1].lower()
    if path_ext and path_ext not in {".html", ".htm", ".php", ".asp", ".aspx"}:
        parsed = urlparse(url)
        origin = f"{parsed.scheme}://{parsed.netloc}/" if parsed.scheme and parsed.netloc else ""
        probe_headers = {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/131.0.0.0 Safari/537.36"
            ),
            "Accept": "*/*",
            "Accept-Language": "en-US,en;q=0.9",
        }
        if origin:
            probe_headers["Referer"] = origin
        total_bytes, supports_ranges = await _probe_remote_file(url, probe_headers)
        if total_bytes > LARGE_FILE_THRESHOLD_BYTES and supports_ranges:
            await handle_large_direct_url(chat_id, url, total_bytes, probe_headers)
            return

    job_id = uuid.uuid4().hex[:10]
    ACTIVE_JOBS[job_id] = {"cancelled": False, "chat_id": chat_id, "url": url}
    loop = asyncio.get_running_loop()
    msg_id = await send_status_msg(
        chat_id,
        f"📦 Large file ({fmt_bytes(total_bytes)}) > 300 MB. Preparing ~200 MB parts...",
        reply_markup=cancel_keyboard(job_id),
    )
    tracker = ProgressTracker(chat_id, msg_id, job_id, loop)
    _cleanup_stale_temp_dirs()
    tmp_dir = tempfile.mkdtemp(prefix="shadow_large_")
    try:
        sent_parts = await _run_chunked_large_download(
            chat_id=chat_id,
            url=url,
            total_bytes=total_bytes,
            headers=headers,
            tracker=tracker,
            tmp_dir=tmp_dir,
            webpage_url=url,
        )
        await tracker.edit(
            f"✅ Sent all {sent_parts} part(s) ({fmt_bytes(total_bytes)})!",
            reply_markup={"inline_keyboard": []},
            force=True,
        )
    except JobCancelled:
        await tracker.edit("⛔ Cancelled.", reply_markup={"inline_keyboard": []}, force=True)
    except Exception as e:
        import traceback
        tb_tail = "".join(traceback.format_exc().splitlines()[-3:])[:350]
        await tracker.edit(f"❌ Error: {e}\n{tb_tail}", reply_markup={"inline_keyboard": []}, force=True)
    finally:
        ACTIVE_JOBS.pop(job_id, None)
        shutil.rmtree(tmp_dir, ignore_errors=True)

async def download_direct(url: str, path: str, tracker: ProgressTracker) -> None:
    start = time.monotonic()
    downloaded = 0
    parsed = urlparse(url)
    origin = f"{parsed.scheme}://{parsed.netloc}/" if parsed.scheme and parsed.netloc else ""
    headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/131.0.0.0 Safari/537.36"
        ),
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
        "Accept-Language": "en-US,en;q=0.9",
    }
    if origin:
        headers["Referer"] = origin

    client = await get_http_client()
    async with client.stream("GET", url, headers=headers, follow_redirects=True, timeout=180.0) as res:
        res.raise_for_status()
        total = int(res.headers.get("content-length") or "0")
        with open(path, "wb") as f:
            async for chunk in res.aiter_bytes(chunk_size=1024 * 1024):
                if tracker.is_cancelled():
                    raise JobCancelled()
                if chunk:
                    f.write(chunk)
                    downloaded += len(chunk)
                    speed = downloaded / max(time.monotonic() - start, 0.05)
                    pct = (downloaded / total * 100.0) if total > 0 else 0.0
                    await tracker.edit(
                        tracker.render("⬇️ Downloading...", pct, speed, downloaded, total),
                        reply_markup=cancel_keyboard(tracker.job_id),
                    )


def _pick_any_format(info: dict, allow_merge: bool) -> str | None:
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


def _run_ytdlp_once(
    url: str,
    tmp_dir: str,
    tracker: ProgressTracker,
    format_spec: str,
    clients: list[str] | None = None,
    cookie_path: str | None = None,
    out_meta: dict | None = None,
) -> str:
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

    base_opts = build_ytdlp_opts(clients=clients, cookie_path=cookie_path)
    inspect_opts = dict(base_opts)
    inspect_opts["skip_download"] = True

    chosen_fmt = format_spec
    inspected_info: dict = {}
    try:
        with yt_dlp.YoutubeDL(inspect_opts) as ydl:
            info = ydl.extract_info(url, download=False)
            if isinstance(info, dict):
                inspected_info = info
            if tracker.is_cancelled():
                raise JobCancelled()
            picked = _pick_any_format(info, allow_merge=has_ffmpeg())
            if picked:
                chosen_fmt = picked
    except JobCancelled:
        raise
    except Exception:
        pass

    format_fallbacks = [chosen_fmt]
    for fb in ("bv*+ba/b", "bestvideo*+bestaudio*/best", "best", "worst"):
        if fb not in format_fallbacks:
            format_fallbacks.append(fb)

    dl_info = None
    ydl = None
    last_dl_err: Exception | None = None
    for fmt_try in format_fallbacks:
        if tracker.is_cancelled():
            raise JobCancelled()
        dl_opts = dict(base_opts)
        dl_opts.update({
            "outtmpl": os.path.join(tmp_dir, "%(title).80s.%(ext)s"),
            "format": fmt_try,
            "progress_hooks": [hook],
        })
        try:
            with yt_dlp.YoutubeDL(dl_opts) as _ydl:
                ydl = _ydl
                dl_info = _ydl.extract_info(url, download=True)
            last_dl_err = None
            break
        except JobCancelled:
            raise
        except Exception as exc:
            last_dl_err = exc
            if "Requested format is not available" in str(exc):
                continue
            raise

    if last_dl_err is not None and dl_info is None:
        raise last_dl_err

    assert ydl is not None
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
    prepared = ydl.prepare_filename(dl_info)
    if os.path.exists(prepared):
        return prepared
    files = glob.glob(os.path.join(tmp_dir, "*"))
    if not files:
        raise RuntimeError("yt-dlp downloaded no file")
    return max(files, key=os.path.getsize)


def download_with_ytdlp(
    url: str,
    tmp_dir: str,
    tracker: ProgressTracker,
    format_spec: str,
    out_meta: dict | None = None,
) -> str:
    cookie_path = write_cookies_file(tmp_dir)
    last_err: Exception | None = None
    candidates = [format_spec] + [f for f in FALLBACK_FORMATS if f != format_spec]

    for clients in PLAYER_CLIENT_ATTEMPTS:
        if tracker.is_cancelled():
            raise JobCancelled()
        for fmt in candidates:
            if tracker.is_cancelled():
                raise JobCancelled()
            try:
                return _run_ytdlp_once(
                    url,
                    tmp_dir,
                    tracker,
                    fmt,
                    clients=clients,
                    cookie_path=cookie_path,
                    out_meta=out_meta,
                )
            except JobCancelled:
                raise
            except Exception as e:
                last_err = e
                if "Requested format is not available" in str(e):
                    continue
                break

    if last_err:
        raise last_err
    raise RuntimeError("Download failed")


async def handle_url(chat_id: int, url: str, format_spec: str = ANY_AVAILABLE_FORMAT) -> None:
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
    tmp_dir = tempfile.mkdtemp(prefix="shadow_")
    yt_meta: dict = {}

    try:
        try:
            file_path = await asyncio.to_thread(download_with_ytdlp, url, tmp_dir, tracker, format_spec, yt_meta)
        except JobCancelled:
            raise
        except Exception as e:
            if tracker.is_cancelled():
                raise JobCancelled()
            path_ext = os.path.splitext(urlparse(url).path or "")[1].lower()
            if path_ext and path_ext not in {".html", ".htm", ".php", ".asp", ".aspx"}:
                file_path = os.path.join(tmp_dir, get_filename(url))
                await download_direct(url, file_path, tracker)
                if not yt_meta.get("title"):
                    yt_meta["title"] = _friendly_title(file_path, url)
            else:
                raise e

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
        import traceback
        tb_tail = "".join(traceback.format_exc().splitlines()[-3:])[:350]
        await tracker.edit(f"❌ Error: {e}\n{tb_tail}", reply_markup={"inline_keyboard": []}, force=True)
    finally:
        ACTIVE_JOBS.pop(job_id, None)
        shutil.rmtree(tmp_dir, ignore_errors=True)
