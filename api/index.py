import re
import asyncio
import os
from urllib.parse import urlparse
from fastapi import FastAPI, Request

from bot_core import (
    ACTIVE_JOBS,
    ANY_AVAILABLE_FORMAT,
    LARGE_FILE_THRESHOLD_BYTES,
    SMALL_TASK_ASSUMED_BYTES,
    TASK_SCHEDULER,
    _is_bunkr_url,
    _is_zip_url,
    _probe_remote_file,
    answer_callback,
    get_http_client,
    handle_bunkr_url as _handle_bunkr_url_direct,
    handle_large_direct_url as _handle_large_direct_url_direct,
    handle_unzip_url as _handle_unzip_url_direct,
    handle_url as _handle_url_direct,
    mark_update_seen,
    missing_vars,
    send_status_msg,
)
from bot_core.config_and_ui import BOT_TOKEN, OWNER_ID, fmt_bytes

app = FastAPI()


URL_EXTRACT_RE = re.compile(r"https?://[^\s<>\"')\]]+", re.IGNORECASE)


def _extract_urls(text: str) -> list[str]:
    if not text:
        return []
    cleaned: list[str] = []
    seen: set[str] = set()
    for match in URL_EXTRACT_RE.findall(text):
        u = match.rstrip(".,!?;:)'\">]")
        if u and u not in seen:
            seen.add(u)
            cleaned.append(u)
    return cleaned


async def _dispatch_single_url(chat_id: int, target_url: str) -> None:
    if _is_zip_url(target_url):
        await handle_unzip_url(chat_id, target_url)
    elif _is_bunkr_url(target_url):
        await handle_bunkr_url(chat_id, target_url)
    else:
        await handle_url(chat_id, target_url, format_spec=ANY_AVAILABLE_FORMAT)


async def _estimate_link_bytes(url: str) -> int:
    """Best-effort size probe so space-aware scheduler knows if a task is small (~10-20 MB) or large (~1 GB)."""
    if TASK_SCHEDULER.is_large_task_active():
        return LARGE_TASK_THRESHOLD_BYTES if "LARGE_TASK_THRESHOLD_BYTES" in globals() else SMALL_TASK_ASSUMED_BYTES
    path_ext = os.path.splitext(urlparse(url).path or "")[1].lower()
    if _is_bunkr_url(url) or _is_zip_url(url) or path_ext in {".mp4", ".mkv", ".webm", ".mov", ".m4v", ".avi", ".ts", ".zip"}:
        parsed = urlparse(url)
        origin = f"{parsed.scheme}://{parsed.netloc}/" if parsed.scheme and parsed.netloc else ""
        headers = {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) "
                "Chrome/131.0.0.0 Safari/537.36"
            ),
            "Accept": "*/*",
        }
        if origin:
            headers["Referer"] = origin
        try:
            total_bytes, _ = await asyncio.wait_for(_probe_remote_file(url, headers), timeout=1.5)
            if total_bytes > 0:
                return total_bytes
        except Exception:
            pass
    return SMALL_TASK_ASSUMED_BYTES


async def _run_scheduled(chat_id: int, url: str, label: str, estimated_bytes: int, runner) -> None:
    task = await TASK_SCHEDULER.submit(
        chat_id=chat_id,
        url=url,
        estimated_bytes=estimated_bytes,
        label=label,
        runner=runner,
    )
    if task is not None:
        try:
            await task
        except Exception:
            pass


async def handle_url(chat_id: int, url: str, format_spec: str = ANY_AVAILABLE_FORMAT) -> None:
    est = await _estimate_link_bytes(url)
    await _run_scheduled(
        chat_id=chat_id,
        url=url,
        estimated_bytes=est,
        label="Media Link",
        runner=lambda: _handle_url_direct(chat_id, url, format_spec=format_spec),
    )


async def handle_large_direct_url(chat_id: int, url: str, total_bytes: int, headers: dict[str, str]) -> None:
    est = max(int(total_bytes or 0), LARGE_FILE_THRESHOLD_BYTES + 1)
    await _run_scheduled(
        chat_id=chat_id,
        url=url,
        estimated_bytes=est,
        label="Large File",
        runner=lambda: _handle_large_direct_url_direct(chat_id, url, total_bytes, headers),
    )


async def handle_unzip_url(chat_id: int, url: str) -> None:
    est = await _estimate_link_bytes(url)
    await _run_scheduled(
        chat_id=chat_id,
        url=url,
        estimated_bytes=est,
        label="ZIP Archive",
        runner=lambda: _handle_unzip_url_direct(chat_id, url),
    )


async def handle_bunkr_url(chat_id: int, url: str) -> None:
    est = await _estimate_link_bytes(url)
    await _run_scheduled(
        chat_id=chat_id,
        url=url,
        estimated_bytes=est,
        label="Bunkr Link",
        runner=lambda: _handle_bunkr_url_direct(chat_id, url),
    )


async def _process_webhook(request: Request):
    try:
        data = await request.json()
    except Exception:
        return {"ok": True}
    try:
        return await _process_webhook_inner(data)
    except Exception as exc:
        try:
            msg = (data or {}).get("message") or (data or {}).get("edited_message") or {}
            cid = (msg.get("chat") or {}).get("id")
            if cid:
                await send_status_msg(cid, f"❌ Webhook error: {exc}")
        except Exception:
            pass
        return {"ok": True}


async def _process_webhook_inner(data: dict):
    update_id = data.get("update_id")
    if mark_update_seen(update_id):
        return {"ok": True}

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
                    client = await get_http_client()
                    await client.post(
                        f"https://api.telegram.org/bot{BOT_TOKEN}/editMessageReplyMarkup",
                        json={"chat_id": chat_id, "message_id": message_id, "reply_markup": {"inline_keyboard": []}},
                        timeout=10.0,
                    )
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

    raw_cmd = text.split()[0].split("@", 1)[0].lower() if text.startswith("/") else ""

    if raw_cmd in {"/status", "/queue"}:
        snap = TASK_SCHEDULER.queue_snapshot()
        free_b = int(snap["free_disk_bytes"])
        res_b = int(snap["reserved_bytes"])
        running_c = int(snap["running_count"])
        queued_c = int(snap["queued_count"])
        total_slots = max(running_c + queued_c, 1)
        filled = min(10, round((running_c / total_slots) * 10))
        bar = "■" * filled + "□" * (10 - filled)
        await send_status_msg(
            chat_id,
            f"📊 Bot Status [{bar}]\n"
            f"• Running: {running_c} | Queued: {queued_c}\n"
            f"• Free /tmp Space: {fmt_bytes(free_b)} | Reserved: {fmt_bytes(res_b)}\n"
            f"• Large Chunking: >200 MB in 200 MB parts",
        )
        return {"ok": True}

    if raw_cmd == "/start":
        await send_status_msg(chat_id, "Bot ready. Send a link or /unzip <zip_url>.")
        return {"ok": True}

    if raw_cmd == "/unzip":
        parts = text.split(maxsplit=1)
        target_url = parts[1].strip() if len(parts) > 1 else ""
        if not (target_url.startswith("http://") or target_url.startswith("https://")):
            await send_status_msg(chat_id, "Usage: /unzip <https://example.com/file.zip>")
            return {"ok": True}
        await handle_unzip_url(chat_id, target_url)
        return {"ok": True}

    urls = _extract_urls(text)
    if urls:
        if len(urls) > 1:
            await send_status_msg(
                chat_id,
                f"📋 Detected {len(urls)} link(s) in batch. Submitting to space-aware scheduler...",
            )
        for u in urls:
            await _dispatch_single_url(chat_id, u)
        return {"ok": True}

    if chat_id > 0:
        await send_status_msg(chat_id, "Send /start or a link.")
    return {"ok": True}


@app.get("/")
@app.get("/api/index")
def root():
    snap = TASK_SCHEDULER.queue_snapshot()
    return {
        "working": True,
        "missing_vars": missing_vars(),
        "free_disk": fmt_bytes(int(snap["free_disk_bytes"])),
        "running_tasks": snap["running_count"],
        "queued_tasks": snap["queued_count"],
    }


@app.post("/")
@app.post("/api/index")
async def webhook(request: Request):
    return await _process_webhook(request)


@app.api_route("/{full_path:path}", methods=["GET", "POST"])
async def catch_all(full_path: str, request: Request):
    if request.method == "POST":
        return await _process_webhook(request)
    return {"working": True, "path": full_path, "missing_vars": missing_vars()}
