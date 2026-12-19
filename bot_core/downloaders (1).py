import asyncio
import math
import os
import re
import shutil
import subprocess
import tempfile
import time
import uuid
from urllib.parse import urlparse

from .config_and_ui import (
    ACTIVE_JOBS,
    ANY_AVAILABLE_FORMAT,
    BOT_API_LIMIT_BYTES,
    JobCancelled,
    ProgressTracker,
    cancel_keyboard,
    fmt_bytes,
    get_filename,
    get_http_client,
    has_active_job_for_url,
    missing_vars,
    send_status_msg,
)
from .media_preview import (
    AUDIO_EXTS,
    PART_BYTES,
    VIDEO_EXTS,
    _build_video_thumbnail,
    _friendly_title,
    get_ffmpeg,
)
from .space_scheduler import TASK_SCHEDULER
from .telegram_uploader import send_document_smart
from .yt_downloader import handle_ytdlp_url

LARGE_FILE_THRESHOLD_BYTES = 200 * 1024 * 1024
LARGE_CHUNK_BYTES = 200 * 1024 * 1024  # only used by the raw byte-range fallback (no ffmpeg)
SPLIT_EXTS = {".mp4", ".m4v", ".mov", ".mkv", ".webm"}
_NON_FILE_EXTS = {".html", ".htm", ".php", ".asp", ".aspx", ".jsp", ".cgi"}


class _SplitUnavailable(Exception):
    """ffmpeg time-splitting is not possible -> fall back to raw byte ranges."""


def _is_direct_file_url(url: str) -> bool:
    """URL path ends in a file extension (.mp4, .zip, ...). Everything else (Instagram, YouTube, TikTok, X, ...) goes to yt-dlp."""
    ext = os.path.splitext(urlparse(url).path or "")[1].lower()
    return bool(ext) and ext not in _NON_FILE_EXTS and len(ext) <= 6


def _ff_input_args(headers: dict[str, str]) -> list[str]:
    args = ["-user_agent", headers.get("User-Agent") or "Mozilla/5.0"]
    ref = headers.get("Referer")
    if ref:
        args += ["-headers", f"Referer: {ref}\r\n"]
    args += ["-reconnect", "1", "-reconnect_streamed", "1", "-reconnect_delay_max", "5"]
    return args

async def _ff_probe_duration(ff: str, url: str, headers: dict[str, str]) -> float:
    try:
        proc = await asyncio.create_subprocess_exec(
            ff, "-hide_banner", *_ff_input_args(headers), "-i", url,
            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
        )
        _, err = await asyncio.wait_for(proc.communicate(), timeout=40.0)
        m = re.search(r"Duration:\s*(\d+):(\d+):(\d+(?:\.\d+)?)", err.decode("utf-8", "ignore"))
        if m:
            return int(m.group(1)) * 3600 + int(m.group(2)) * 60 + float(m.group(3))
    except Exception:
        pass
    return 0.0

async def _run_time_split_download(
    chat_id: int,
    url: str,
    total_bytes: int,
    headers: dict[str, str],
    tracker: ProgressTracker,
    tmp_dir: str,
    clean_stem: str,
    ext: str,
    prefix_tag: str,
    webpage_url: str,
    ff: str,
) -> int:
    """
    Cuts the remote video with `ffmpeg -c copy` targeting ~PART_BYTES (200 MB) per file
    using measured average bitrate and remaining bytes, while keeping each part streamable.
    """
    dur = await _ff_probe_duration(ff, url, headers)
    if dur <= 0 or total_bytes <= 0:
        raise _SplitUnavailable("could not read duration or total size")

    target_part_bytes = PART_BYTES
    avg_bps = total_bytes / dur
    est_total_parts = max(2, math.ceil(total_bytes / target_part_bytes))

    start_sec = 0.0
    actual_written_bytes = 0
    sent_parts = 0
    idx = 0

    while start_sec < dur - 0.5:
        if tracker.is_cancelled():
            raise JobCancelled()

        remaining_bytes = max(0, total_bytes - actual_written_bytes)
        if remaining_bytes < 1024 * 1024 and sent_parts >= 1:
            break

        idx += 1
        display_total = max(est_total_parts, idx + (1 if remaining_bytes > target_part_bytes else 0))
        part_path = os.path.join(tmp_dir, f"{clean_stem}.part{idx:02d}of{display_total:02d}{ext}")
        part_thumb_dir = os.path.join(tmp_dir, f"thumb_part_{idx:02d}")

        # Estimate segment duration to hit ~target_part_bytes; if little remains, take the rest.
        if remaining_bytes <= int(target_part_bytes * 1.25):
            seg_dur = max(1.0, dur - start_sec)
            is_last_cut = True
        else:
            seg_dur = max(5.0, min(dur - start_sec, target_part_bytes / max(avg_bps, 1.0)))
            is_last_cut = False

        cmd = [
            ff, "-hide_banner", "-loglevel", "error", "-nostdin",
            *_ff_input_args(headers), "-ss", f"{start_sec:.3f}", "-i", url,
        ]
        if not is_last_cut:
            cmd += ["-t", f"{seg_dur:.3f}"]
        cmd += [
            "-map", "0:v:0?", "-map", "0:a:0?", "-c", "copy",
            "-avoid_negative_ts", "make_zero", "-movflags", "+faststart",
            "-progress", "pipe:1", "-nostats", "-y", part_path,
        ]

        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE
            )
            err_task = asyncio.create_task(proc.stderr.read())
            t0 = time.monotonic()
            part_elapsed_sec = 0.0
            try:
                while True:
                    try:
                        line = await asyncio.wait_for(proc.stdout.readline(), timeout=20.0)
                    except asyncio.TimeoutError:
                        line = b"\n"
                    if tracker.is_cancelled():
                        raise JobCancelled()
                    if not line:
                        break
                    txt = line.decode("utf-8", "ignore").strip()
                    if txt.startswith("out_time_us=") or txt.startswith("out_time_ms="):
                        try:
                            part_elapsed_sec = max(0.0, int(txt.split("=", 1)[1]) / 1_000_000.0)
                        except Exception:
                            continue
                        done_sec = min(dur, start_sec + part_elapsed_sec)
                        pct = (done_sec / dur) * 100.0
                        est_done = min(total_bytes, actual_written_bytes + int(part_elapsed_sec * avg_bps))
                        speed = est_done / max(time.monotonic() - t0, 0.05) if idx == 1 else 0.0
                        await tracker.edit(
                            tracker.render(
                                f"⬇️ {prefix_tag}Cutting part {idx}/~{display_total}...".replace("  ", " "),
                                pct, speed, est_done, total_bytes,
                            ),
                            reply_markup=cancel_keyboard(tracker.job_id),
                        )
                rc = await proc.wait()
            finally:
                if proc.returncode is None:
                    proc.kill()

            err_txt = (await err_task).decode("utf-8", "ignore").strip()[-300:]
            if rc != 0 or not os.path.exists(part_path) or os.path.getsize(part_path) < 1024:
                if sent_parts == 0:
                    raise _SplitUnavailable(err_txt or f"ffmpeg exit {rc}")
                raise RuntimeError(f"ffmpeg failed on part {idx}: {err_txt}")

            fsize = os.path.getsize(part_path)
            actual_written_bytes += fsize
            advanced_sec = part_elapsed_sec if part_elapsed_sec > 0.5 else seg_dur
            start_sec += advanced_sec

            # Recompute average bitrate from real output so later ~200 MB cuts stay accurate
            if start_sec > 1.0 and actual_written_bytes > 0:
                avg_bps = actual_written_bytes / start_sec

            stage = "⬆️ Uploading Part (User Session)..." if fsize > BOT_API_LIMIT_BYTES else "⬆️ Uploading Part..."
            await tracker.edit(
                tracker.render(f"{stage} {prefix_tag}[{idx}]".strip(), 0.0, 0.0, 0, fsize),
                reply_markup=cancel_keyboard(tracker.job_id),
                force=True,
            )
            os.makedirs(part_thumb_dir, exist_ok=True)
            part_title = f"{clean_stem} (Part {idx})"
            thumb_path, p_dur, p_w, p_h = await asyncio.to_thread(
                _build_video_thumbnail, part_path, part_thumb_dir, part_title, fmt_bytes(fsize)
            )
            await send_document_smart(
                chat_id, part_path, tracker, tmp_dir=part_thumb_dir, source_url=url,
                meta={
                    "title": part_title,
                    "webpage_url": webpage_url or url,
                    "thumb": thumb_path,
                    "width": p_w,
                    "height": p_h,
                    "duration": p_dur or int(advanced_sec),
                    "supports_streaming": True,
                },
            )
            sent_parts += 1
        finally:
            try:
                if os.path.exists(part_path):
                    os.remove(part_path)
            except Exception:
                pass
            shutil.rmtree(part_thumb_dir, ignore_errors=True)

    return sent_parts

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
    TASK_SCHEDULER.mark_large_by_url(webpage_url or url, total_bytes)
    base_name = suggested_name or get_filename(url)
    _, ext = os.path.splitext(base_name)
    if not ext or ext.lower() not in VIDEO_EXTS | AUDIO_EXTS:
        ext = ".mp4"
    clean_stem = _friendly_title(base_name, url)
    prefix_tag = f"{item_prefix} " if item_prefix else ""

    # Preferred: cut by TIME with ffmpeg so EVERY part is a complete, streamable MP4 with its own thumbnail.
    ff_bin = get_ffmpeg()
    if ff_bin and ext.lower() in SPLIT_EXTS:
        try:
            return await _run_time_split_download(
                chat_id, url, total_bytes, headers, tracker, tmp_dir,
                clean_stem, ".mp4", prefix_tag, webpage_url, ff_bin,
            )
        except _SplitUnavailable as exc:
            print(f"[chunk] time-split unavailable, using raw parts: {exc}", flush=True)

    # Fallback (no ffmpeg / not enough /tmp / ffmpeg failed on part 1): raw byte slices.
    # They are NOT playable videos on their own, so they are sent as plain files.
    try:
        await send_status_msg(
            chat_id,
            "⚠️ ffmpeg is not available (or /tmp is too full), so this file is sent as raw parts "
            "(join them in order: cat name.part* > name.mp4).",
        )
    except Exception:
        pass
    ranges: list[tuple[int, int]] = []
    cursor = 0
    while cursor < total_bytes:
        end = min(cursor + LARGE_CHUNK_BYTES - 1, total_bytes - 1)
        ranges.append((cursor, end))
        cursor = end + 1
    total_parts = len(ranges)
    overall_done = 0
    sent_parts = 0

    for idx, (r_start, r_end) in enumerate(ranges, start=1):
        if tracker.is_cancelled():
            raise JobCancelled()
        part_path = os.path.join(tmp_dir, f"{clean_stem}.part{idx:02d}of{total_parts:02d}{ext}")
        try:
            written = await _download_byte_range(
                url=url, part_path=part_path, start_byte=r_start, end_byte=r_end,
                total_file_bytes=total_bytes, overall_done_before=overall_done,
                part_idx=idx, total_parts=total_parts, headers=headers, tracker=tracker,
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
            await send_document_smart(
                chat_id, part_path, tracker, tmp_dir=tmp_dir, source_url=url,
                meta={"title": f"{clean_stem}.part{idx:02d}of{total_parts:02d}", "webpage_url": webpage_url or url, "force_document": True},
            )
            sent_parts += 1
        finally:
            try:
                if os.path.exists(part_path):
                    os.remove(part_path)
            except Exception:
                pass
    return sent_parts

async def handle_large_direct_url(chat_id: int, url: str, total_bytes: int, headers: dict[str, str]) -> None:
    job_id = uuid.uuid4().hex[:10]
    ACTIVE_JOBS[job_id] = {"cancelled": False, "chat_id": chat_id, "url": url}
    loop = asyncio.get_running_loop()
    msg_id = await send_status_msg(
        chat_id,
        f"📦 Large file ({fmt_bytes(total_bytes)}). Cutting into streamable ~{PART_BYTES >> 20} MB parts...",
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

async def handle_url(chat_id: int, url: str, format_spec: str = ANY_AVAILABLE_FORMAT) -> None:
    # Every page-style link (YouTube, Instagram, TikTok, X/Twitter, Facebook, Reddit, Vimeo, ...) -> yt-dlp.
    if not _is_direct_file_url(url):
        await handle_ytdlp_url(chat_id, url)
        return

    missing = missing_vars()
    if missing:
        await send_status_msg(chat_id, f"Missing vars: {', '.join(missing)}")
        return

    if has_active_job_for_url(chat_id, url):
        await send_status_msg(chat_id, "⏳ Already processing this link.")
        return

    # Direct file link: probe size first so big videos are cut into streamable parts instead of filling /tmp.
    parsed = urlparse(url)
    probe_headers = {
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/131.0.0.0 Safari/537.36"
        ),
        "Accept": "*/*",
        "Accept-Language": "en-US,en;q=0.9",
    }
    if parsed.scheme and parsed.netloc:
        probe_headers["Referer"] = f"{parsed.scheme}://{parsed.netloc}/"
    total_bytes, supports_ranges = await _probe_remote_file(url, probe_headers)
    if total_bytes > LARGE_FILE_THRESHOLD_BYTES and supports_ranges and os.path.splitext(parsed.path)[1].lower() != ".zip":
        await handle_large_direct_url(chat_id, url, total_bytes, probe_headers)
        return
    if total_bytes > 0:
        try:
            free = shutil.disk_usage(tempfile.gettempdir()).free
        except Exception:
            free = 0
        if free and total_bytes > free - 16 * 1024 * 1024:
            await send_status_msg(
                chat_id,
                f"❌ File is {fmt_bytes(total_bytes)} but only {fmt_bytes(free)} of /tmp is free"
                + ("." if supports_ranges else " and the server does not support Range requests, so it cannot be split."),
            )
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
    meta: dict = {}

    try:
        file_path = os.path.join(tmp_dir, get_filename(url))
        await download_direct(url, file_path, tracker)
        meta["title"] = _friendly_title(file_path, url)

        if tracker.is_cancelled():
            raise JobCancelled()

        size = os.path.getsize(file_path)
        stage_label = "⬆️ Uploading (User Session)..." if size > BOT_API_LIMIT_BYTES else "⬆️ Uploading..."
        await tracker.edit(
            tracker.render(stage_label, 0.0, 0.0, 0, size),
            reply_markup=cancel_keyboard(job_id),
            force=True,
        )
        await send_document_smart(chat_id, file_path, tracker, tmp_dir=tmp_dir, source_url=url, meta=meta)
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
