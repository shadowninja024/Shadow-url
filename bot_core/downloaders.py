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
    VIDEO_EXTS,
    _build_video_thumbnail,
    _extract_remote_frame,
    _friendly_title,
    _probe_remote_video_meta,
)
from .space_scheduler import TASK_SCHEDULER
from .telegram_uploader import send_document_smart
from .yt_downloader import handle_youtube_url, is_youtube_url

LARGE_FILE_THRESHOLD_BYTES = 200 * 1024 * 1024
LARGE_CHUNK_BYTES = 200 * 1024 * 1024
# Target size of each time-cut part. +faststart rewrites the file, so peak disk use is ~2x this value;
# keep it <= ~100 MB when /tmp is only ~230 MB (Vercel).
PART_BYTES = int(float(os.environ.get("PART_MB", "90")) * 1024 * 1024)
SPLIT_EXTS = {".mp4", ".m4v", ".mov", ".mkv", ".webm"}


class _SplitUnavailable(Exception):
    """ffmpeg time-splitting is not possible -> fall back to raw byte ranges."""


def _get_ffmpeg() -> str | None:
    p = shutil.which("ffmpeg")
    if p:
        return p
    try:
        import imageio_ffmpeg
        src = imageio_ffmpeg.get_ffmpeg_exe()
    except Exception:
        return None
    if os.access(src, os.X_OK):
        return src
    try:
        os.chmod(src, 0o755)
        if os.access(src, os.X_OK):
            return src
    except Exception:
        pass

    # The bundled binary is read-only/not executable (Vercel), so it would have to be COPIED into
    # /tmp, which costs its whole size for the life of the instance. On a small /tmp that leaves no
    # room for downloads, so only copy when plenty of space remains afterwards.
    tmp_base = tempfile.gettempdir()
    dst = os.path.join(tmp_base, "ffmpeg_bin")
    try:
        size = os.path.getsize(src)
        free = shutil.disk_usage(tmp_base).free
    except Exception:
        return None
    already = os.path.exists(dst)
    min_after = int(float(os.environ.get("FFMPEG_MIN_FREE_AFTER_MB", "0") or "0") * 1024 * 1024)
    need_after = max(min_after, 2 * PART_BYTES + 32 * 1024 * 1024)  # time-split peaks at ~2 parts
    free_after = free if already else free - size
    if free_after < need_after:
        if already:  # give the space back to downloads
            try:
                os.remove(dst)
            except Exception:
                pass
        print(f"[ffmpeg] not copied to /tmp (free after copy {free_after >> 20} MB < {need_after >> 20} MB): using byte-range split")
        return None
    try:
        if already and os.access(dst, os.X_OK) and os.path.getsize(dst) == size:
            return dst
        part = dst + ".tmp"
        shutil.copyfile(src, part)
        os.chmod(part, 0o755)
        os.replace(part, dst)
        return dst
    except Exception:
        for junk in (dst + ".tmp", dst):  # never leave a half-copied binary behind
            try:
                os.remove(junk)
            except Exception:
                pass
        return None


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
    Cuts the remote video BY TIME with `ffmpeg -c copy` straight from the URL (HTTP range requests),
    so every part is a complete, independently playable file with its own header (moov) and
    +faststart, instead of a raw byte slice that only the first part can play.
    """
    dur = await _ff_probe_duration(ff, url, headers)
    if dur <= 0:
        raise _SplitUnavailable("could not read duration")
    total_parts = max(2, math.ceil(total_bytes / PART_BYTES))
    seg = dur / total_parts
    sent_parts = 0

    for idx in range(1, total_parts + 1):
        if tracker.is_cancelled():
            raise JobCancelled()
        part_path = os.path.join(tmp_dir, f"{clean_stem}.part{idx:02d}of{total_parts:02d}{ext}")
        part_thumb_dir = os.path.join(tmp_dir, f"thumb_part_{idx:02d}")
        start = seg * (idx - 1)
        cmd = [
            ff, "-hide_banner", "-loglevel", "error", "-nostdin",
            *_ff_input_args(headers), "-ss", f"{start:.3f}", "-i", url,
        ]
        if idx < total_parts:
            cmd += ["-t", f"{seg:.3f}"]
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
                            part_sec = int(txt.split("=", 1)[1]) / 1_000_000.0
                        except Exception:
                            continue
                        done_sec = min(dur, start + max(part_sec, 0.0))
                        pct = done_sec / dur * 100.0
                        est_done = int(total_bytes * (done_sec / dur))
                        speed = est_done / max(time.monotonic() - t0, 0.05) if idx == 1 else 0.0
                        await tracker.edit(
                            tracker.render(f"⬇️ {prefix_tag}Cutting part {idx}/{total_parts}...".replace("  ", " "),
                                           pct, speed, est_done, total_bytes),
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
                raise RuntimeError(f"ffmpeg failed on part {idx}/{total_parts}: {err_txt}")

            fsize = os.path.getsize(part_path)
            stage = "⬆️ Uploading Part (User Session)..." if fsize > BOT_API_LIMIT_BYTES else "⬆️ Uploading Part..."
            await tracker.edit(
                tracker.render(f"{stage} {prefix_tag}[{idx}/{total_parts}]".strip(), 0.0, 0.0, 0, fsize),
                reply_markup=cancel_keyboard(tracker.job_id),
                force=True,
            )
            os.makedirs(part_thumb_dir, exist_ok=True)
            part_title = f"{clean_stem} (Part {idx}/{total_parts})"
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
                    "duration": p_dur or int(seg),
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

    # Preferred: cut by TIME with ffmpeg so every part plays on its own.
    ff_bin = _get_ffmpeg()
    if ff_bin and ext.lower() in SPLIT_EXTS:
        try:
            return await _run_time_split_download(
                chat_id, url, total_bytes, headers, tracker, tmp_dir,
                clean_stem, ext, prefix_tag, webpage_url, ff_bin,
            )
        except _SplitUnavailable:
            pass  # fall through to raw byte-range parts (only part 1 will be playable)

    overall_done = 0
    sent_parts = 0

    # Whole-source duration/size (read over HTTP) so each part gets a real preview frame + duration.
    src_dur = src_w = src_h = 0
    try:
        src_dur, src_w, src_h = await asyncio.wait_for(
            asyncio.to_thread(_probe_remote_video_meta, url, headers), timeout=45.0
        )
    except Exception:
        pass

    for idx, (r_start, r_end) in enumerate(ranges, start=1):
        if tracker.is_cancelled():
            raise JobCancelled()

        part_filename = f"{clean_stem}.part{idx:02d}of{total_parts:02d}{ext}"
        part_path = os.path.join(tmp_dir, part_filename)
        part_thumb_dir = os.path.join(tmp_dir, f"thumb_part_{idx:02d}")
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
            os.makedirs(part_thumb_dir, exist_ok=True)
            part_title = f"{clean_stem} (Part {idx}/{total_parts})"
            thumb_path = None
            vid_w, vid_h = src_w, src_h
            vid_dur = int(src_dur * (r_end - r_start + 1) / total_bytes) if src_dur > 0 else 0
            if src_dur > 0:
                try:
                    start_sec = src_dur * (r_start / total_bytes)
                    remote_thumb = os.path.join(part_thumb_dir, "thumb.jpg")
                    got = await asyncio.wait_for(
                        asyncio.to_thread(_extract_remote_frame, url, headers, start_sec, remote_thumb),
                        timeout=60.0,
                    )
                    if got and os.path.exists(remote_thumb):
                        thumb_path = remote_thumb
                except Exception:
                    thumb_path = None
            if not thumb_path:
                # Fallback: try the chunk itself, else a generated card (always produces a JPEG).
                thumb_path, b_dur, b_w, b_h = await asyncio.to_thread(
                    _build_video_thumbnail, part_path, part_thumb_dir, part_title, fmt_bytes(fsize)
                )
                vid_dur = vid_dur or b_dur
                vid_w = vid_w or b_w
                vid_h = vid_h or b_h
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
            shutil.rmtree(part_thumb_dir, ignore_errors=True)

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
        f"📦 Large file ({fmt_bytes(total_bytes)}) > 200 MB. Preparing 200 MB parts...",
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
    if is_youtube_url(url):
        await handle_youtube_url(chat_id, url)
        return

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
    meta: dict = {}

    try:
        path_ext = os.path.splitext(urlparse(url).path or "")[1].lower()
        if path_ext and path_ext not in {".html", ".htm", ".php", ".asp", ".aspx"}:
            file_path = os.path.join(tmp_dir, get_filename(url))
            await download_direct(url, file_path, tracker)
            if not meta.get("title"):
                meta["title"] = _friendly_title(file_path, url)
        else:
            raise RuntimeError("Direct stream/media URL required for non-YouTube link.")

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
