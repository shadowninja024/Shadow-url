import asyncio
import os
import shutil
import tempfile
import uuid
import zipfile
from urllib.parse import urlparse

from .config_and_ui import (
    ACTIVE_JOBS,
    BOT_API_LIMIT_BYTES,
    JobCancelled,
    ProgressTracker,
    cancel_keyboard,
    fmt_bytes,
    get_filename,
    has_active_job_for_url,
    make_bar,
    missing_vars,
    send_status_msg,
)
from .downloaders import download_direct
from .telegram_uploader import send_document_smart

def _is_zip_url(url: str) -> bool:
    ext = os.path.splitext(urlparse(url).path or "")[1].lower()
    if ext == ".zip":
        return True
    try:
        from urllib.parse import parse_qs
        qs = parse_qs(urlparse(url).query)
        for key in ("n", "name", "filename", "file"):
            vals = qs.get(key)
            if vals and os.path.splitext(str(vals[0]))[1].lower() == ".zip":
                return True
    except Exception:
        pass
    return False


def _safe_extract_zip(zip_path: str, extract_dir: str, tracker: ProgressTracker) -> list[str]:
    """Safely extracts a ZIP archive without Zip Slip path traversal and returns extracted file paths."""
    if not zipfile.is_zipfile(zip_path):
        raise RuntimeError("Downloaded file is not a valid ZIP archive.")

    os.makedirs(extract_dir, exist_ok=True)
    root_abs = os.path.abspath(extract_dir)
    extracted_files: list[str] = []

    with zipfile.ZipFile(zip_path, "r") as zf:
        members = [m for m in zf.infolist() if not m.is_dir()]
        if not members:
            raise RuntimeError("ZIP archive contains no files.")

        total_uncompressed = sum(max(0, int(m.file_size)) for m in members)
        done_uncompressed = 0

        for idx, member in enumerate(members, start=1):
            if tracker.is_cancelled():
                raise JobCancelled()

            rel_name = (member.filename or "").replace("\\", "/")
            if not rel_name or rel_name.startswith("/") or rel_name.startswith("__MACOSX/"):
                continue
            parts = [p for p in rel_name.split("/") if p not in ("", ".", "..")]
            if not parts:
                continue

            target_path = os.path.abspath(os.path.join(root_abs, *parts))
            if target_path != root_abs and not target_path.startswith(root_abs + os.sep):
                continue

            os.makedirs(os.path.dirname(target_path), exist_ok=True)
            with zf.open(member, "r") as src_f, open(target_path, "wb") as dst_f:
                while True:
                    if tracker.is_cancelled():
                        raise JobCancelled()
                    chunk = src_f.read(512 * 1024)
                    if not chunk:
                        break
                    dst_f.write(chunk)
                    done_uncompressed += len(chunk)

            if os.path.isfile(target_path) and os.path.getsize(target_path) > 0:
                extracted_files.append(target_path)

            pct = (done_uncompressed / total_uncompressed * 100.0) if total_uncompressed > 0 else (idx / len(members) * 100.0)
            asyncio.run_coroutine_threadsafe(
                tracker.edit(
                    f"📂 Unzipping ({idx}/{len(members)})...\n[{make_bar(pct)}] {pct:.1f}%",
                    reply_markup=cancel_keyboard(tracker.job_id),
                    force=True,
                ),
                tracker.loop,
            )

    if not extracted_files:
        raise RuntimeError("No valid files could be extracted from the ZIP archive.")
    return extracted_files


async def handle_unzip_url(chat_id: int, url: str) -> None:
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
        "⬇️ Downloading ZIP...\n[□□□□□□□□□□□□] 0.0%",
        reply_markup=cancel_keyboard(job_id),
    )
    tracker = ProgressTracker(chat_id, msg_id, job_id, loop)
    tmp_dir = tempfile.mkdtemp(prefix="shadow_zip_")

    try:
        zip_name = get_filename(url)
        if not zip_name.lower().endswith(".zip"):
            zip_name = f"{zip_name}.zip"
        zip_path = os.path.join(tmp_dir, zip_name)

        await download_direct(url, zip_path, tracker)
        if tracker.is_cancelled():
            raise JobCancelled()

        extract_dir = os.path.join(tmp_dir, "extracted")
        extracted_files = await asyncio.to_thread(_safe_extract_zip, zip_path, extract_dir, tracker)
        if tracker.is_cancelled():
            raise JobCancelled()

        total_files = len(extracted_files)
        await send_status_msg(chat_id, f"📦 Extracted {total_files} file(s). Uploading...")

        for idx, fpath in enumerate(extracted_files, start=1):
            if tracker.is_cancelled():
                raise JobCancelled()
            fsize = os.path.getsize(fpath)
            stage = "⬆️ Uploading (User Session)..." if fsize > BOT_API_LIMIT_BYTES else "⬆️ Uploading..."
            await tracker.edit(
                tracker.render(f"{stage} [{idx}/{total_files}]", 0.0, 0.0, 0, fsize),
                reply_markup=cancel_keyboard(job_id),
                force=True,
            )
            await send_document_smart(chat_id, fpath, tracker, tmp_dir=tmp_dir, source_url=url, meta={"title": os.path.splitext(os.path.basename(fpath))[0]})

        await tracker.edit(f"✅ Unzipped & sent {total_files} file(s)!", reply_markup={"inline_keyboard": []}, force=True)
    except JobCancelled:
        await tracker.edit("⛔ Cancelled.", reply_markup={"inline_keyboard": []}, force=True)
    except Exception as e:
        import traceback
        tb_tail = "".join(traceback.format_exc().splitlines()[-3:])[:350]
        await tracker.edit(f"❌ Error: {e}\n{tb_tail}", reply_markup={"inline_keyboard": []}, force=True)
    finally:
        ACTIVE_JOBS.pop(job_id, None)
        shutil.rmtree(tmp_dir, ignore_errors=True)
