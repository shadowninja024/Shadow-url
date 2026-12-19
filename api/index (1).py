import asyncio
import json
import os
import re
import time
import traceback
from pathlib import Path
from urllib.parse import urlparse
from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from pydantic import BaseModel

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
    cancel_keyboard,
    fmt_bytes,
    get_http_client,
    handle_bunkr_url as _handle_bunkr_url_direct,
    handle_large_direct_url as _handle_large_direct_url_direct,
    handle_unzip_url as _handle_unzip_url_direct,
    handle_url as _handle_url_direct,
    mark_update_seen,
    missing_vars,
    send_status_msg,
)
from bot_core.config_and_ui import BOT_TOKEN, OWNER_ID, fetch_remote_live_progress, kv_enabled, request_cancel


def _dbg_log(msg: str) -> None:
    try:
        print(f"[SHADOW_DBG] {msg}", flush=True)
    except Exception:
        pass

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

URL_EXTRACT_RE = re.compile(r"https?://[^\s<>\"\')\]]+", re.IGNORECASE)
@app.exception_handler(Exception)
async def _show_error(request: Request, exc: Exception):
    """Return the real error (instead of a blank 'Internal Server Error') so it can be read and fixed."""
    tb = traceback.extract_tb(exc.__traceback__)
    where = f"{tb[-1].filename.split('/')[-1]}:{tb[-1].lineno}" if tb else "?"
    print("[SHADOW_ERR]", traceback.format_exc())
    return JSONResponse(
        {"error": f"{type(exc).__name__}: {str(exc)[:300]}", "where": where, "path": request.url.path},
        status_code=500,
    )


async def _auto_free_tmp() -> None:
    """If this instance's /tmp is nearly full, delete leftovers from old/failed jobs."""
    try:
        from bot_core.space_scheduler import purge_tmp
        if TASK_SCHEDULER is None or TASK_SCHEDULER.get_free_disk_bytes() > 150 * 1024 * 1024:
            return
        busy = TASK_SCHEDULER.has_any_ongoing()
        info = await asyncio.to_thread(purge_tmp, 300.0 if busy else 0.0)
        _dbg_log(f"auto purge tmp: removed={info.get('removed_from_tmp')} free_after={info.get('free_after')}")
    except Exception as exc:
        _dbg_log(f"auto purge failed: {exc}")


ROOT_HTML_PATH = Path(__file__).resolve().parent.parent / "index.html"


class WebSubmitPayload(BaseModel):
    url: str
    mode: str = "auto"  # "auto" | "unzip"
    chat_id: int | None = None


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


async def _dispatch_single_url(chat_id: int, target_url: str, mode: str = "auto") -> None:
    if mode == "unzip" or _is_zip_url(target_url):
        await handle_unzip_url(chat_id, target_url)
    elif _is_bunkr_url(target_url):
        await handle_bunkr_url(chat_id, target_url)
    else:
        await handle_url(chat_id, target_url, format_spec=ANY_AVAILABLE_FORMAT)


async def _estimate_link_bytes(url: str) -> int:
    if TASK_SCHEDULER is not None and TASK_SCHEDULER.is_large_task_active():
        return LARGE_FILE_THRESHOLD_BYTES
    path_ext = os.path.splitext(urlparse(url).path or "")[1].lower()
    if _is_bunkr_url(url) or _is_zip_url(url) or path_ext in {
        ".mp4", ".mkv", ".webm", ".mov", ".m4v", ".avi", ".ts", ".zip"
    }:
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
            if _probe_remote_file is not None:
                total_bytes, _ = await asyncio.wait_for(_probe_remote_file(url, headers), timeout=1.5)
                if total_bytes > 0:
                    return total_bytes
        except Exception:
            pass
    return SMALL_TASK_ASSUMED_BYTES


async def _run_scheduled(chat_id: int, url: str, label: str, estimated_bytes: int, runner) -> None:
    if TASK_SCHEDULER is None:
        await runner()
        return
    task = await TASK_SCHEDULER.submit(
        chat_id=chat_id,
        url=url,
        estimated_bytes=estimated_bytes,
        label=label,
        runner=runner,
    )
    _dbg_log(f"scheduled submit chat={chat_id} label={label} est={estimated_bytes} url={url}")
    if task is not None:
        try:
            await task
            _dbg_log(f"scheduled done chat={chat_id} label={label} url={url}")
        except Exception as exc:
            import traceback
            _dbg_log(f"scheduled error chat={chat_id} label={label} url={url}: {exc}\n{traceback.format_exc()}")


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


def _resolve_target_chat_id(explicit_chat_id: int | None) -> int | None:
    if explicit_chat_id:
        return int(explicit_chat_id)
    if OWNER_ID:
        return int(OWNER_ID)
    env_owner = os.getenv("OWNER_ID", "").strip()
    if env_owner.lstrip("-").isdigit():
        return int(env_owner)
    return None


def _default_snapshot() -> dict[str, object]:
    return {
        "running_count": len(ACTIVE_JOBS),
        "queued_count": 0,
        "reserved_bytes": 0,
        "free_disk_bytes": 0,
        "large_task_active": False,
        "queued_items": [],
    }


def _status_payload() -> dict:
    snap = TASK_SCHEDULER.queue_snapshot() if TASK_SCHEDULER is not None else _default_snapshot()
    return {
        "working": True,
        "missing_vars": missing_vars(),
        "free_disk": fmt_bytes(int(snap["free_disk_bytes"])),
        "running_tasks": snap["running_count"],
        "queued_tasks": snap["queued_count"],
    }


STALE_AFTER_S = 45          # no update for this long -> flagged "stalled" in the UI
KEEP_ACTIVE_S = 15 * 60     # unfinished jobs stay visible this long
KEEP_DONE_S = 5 * 60        # finished jobs stay visible this long


def _stage_label(lp: dict, done: bool) -> str:
    if done:
        low = str(lp.get("stage") or "").lower()
        return "Cancelled" if ("cancel" in low or "⛔" in low) else ("Failed" if "❌" in str(lp.get("stage") or "") else "Done")
    raw = str(lp.get("stage") or "").lower()
    if "upload" in raw:
        return "Uploading"
    if "queue" in raw:
        return "Queued"
    if "cancelling" in raw:
        return "Cancelling"
    return "Downloading"


def _progress_items(store: dict) -> list[dict]:
    now = time.time()
    items: list[dict] = []
    for jid, lp in store.items():
        if not isinstance(lp, dict):
            continue
        age = now - float(lp.get("updated_at") or 0)
        done = bool(lp.get("done")) or float(lp.get("pct") or 0) >= 100.0
        if age > (KEEP_DONE_S if done else KEEP_ACTIVE_S):
            continue
        local = ACTIVE_JOBS.get(jid) or {}
        tg_text = str(lp.get("telegram_text") or lp.get("text") or "").strip()
        items.append({
            "job_id": jid,
            "url": lp.get("url") or local.get("url") or "",
            "stage": _stage_label(lp, done),
            "pct": 100.0 if done else round(float(lp.get("pct") or 0.0), 1),
            "note": tg_text or str(lp.get("stage") or "Working"),
            "telegram_text": tg_text,
            "done": done,
            "cancelled": bool(local.get("cancelled")),
            "stale": (not done) and age > STALE_AFTER_S,
            "age_s": int(age),
            "updated_at": lp.get("updated_at", 0),
        })
    items.sort(key=lambda i: i["updated_at"])
    return items[-12:]


async def _safe_store() -> dict:
    try:
        store = await fetch_remote_live_progress()
        return store if isinstance(store, dict) else {}
    except Exception:
        return {}


def _safe_snapshot() -> dict:
    try:
        if TASK_SCHEDULER is not None:
            snap = TASK_SCHEDULER.queue_snapshot()
            if isinstance(snap, dict):
                return snap
    except Exception:
        pass
    return _default_snapshot()


@app.get("/api/web/progress")
async def web_progress():
    try:
        return {"ok": True, "progress": _progress_items(await _safe_store())}
    except Exception as exc:
        return {"ok": False, "progress": [], "error": f"{type(exc).__name__}: {exc}"}


@app.get("/api/web/status")
async def web_status():
    await _auto_free_tmp()
    # Never return HTTP 500 here: the website uses this endpoint as its "is the backend alive" check.
    try:
        snap = _safe_snapshot()
        items = _progress_items(await _safe_store())
        live_active = [i for i in items if not i["done"]]
        known = {i["job_id"] for i in live_active}
        active_list = list(live_active)
        for jid, info in list(ACTIVE_JOBS.items()):
            if jid not in known:
                active_list.append({
                    "job_id": jid,
                    "url": info.get("url"),
                    "stage": "Working",
                    "pct": 0,
                    "telegram_text": "",
                    "done": False,
                    "cancelled": bool(info.get("cancelled")),
                    "stale": False,
                })
        return {
            "ok": True,
            "missing_vars": missing_vars(),
            "kv_enabled": kv_enabled(),
            "free_disk": fmt_bytes(int(snap.get("free_disk_bytes") or 0)),
            "reserved_space": fmt_bytes(int(snap.get("reserved_bytes") or 0)),
            "running_count": max(int(snap.get("running_count") or 0), len(live_active)),
            "queued_count": snap.get("queued_count", 0),
            "large_task_active": snap.get("large_task_active", False),
            "active_jobs": active_list,
            "queued_items": snap.get("queued_items", []),
            "recent_progress": items,
        }
    except Exception as exc:
        _dbg_log(f"web_status error: {exc}\n{traceback.format_exc()}")
        return {
            "ok": False,
            "error": f"{type(exc).__name__}: {exc}",
            "missing_vars": [],
            "active_jobs": [],
            "recent_progress": [],
        }


class WebCancelPayload(BaseModel):
    job_id: str


@app.post("/api/web/cancel")
async def web_cancel(payload: WebCancelPayload):
    ok = await request_cancel(payload.job_id)
    if not ok:
        return {"ok": False, "error": "Job not found on this instance and shared KV is not configured."}
    return {"ok": True, "job_id": payload.job_id, "shared_kv": kv_enabled()}


@app.post("/api/web/submit")
async def web_submit(payload: WebSubmitPayload):
    _dbg_log(f"web_submit received mode={payload.mode} chat_id={payload.chat_id} url_raw={payload.url!r}")
    owner_chat = _resolve_target_chat_id(payload.chat_id)
    if not owner_chat:
        return {
            "ok": False,
            "error": "OWNER_ID is not configured on the server; pass chat_id or set OWNER_ID.",
        }

    group_raw = (os.getenv("UPLOAD_GROUP_ID") or os.getenv("GROUP_CHAT_ID") or os.getenv("TARGET_GROUP_ID") or "").strip()
    group_chat = int(group_raw) if group_raw.lstrip("-").isdigit() and int(group_raw) != 0 else 0
    target_chat = group_chat if (group_chat and not payload.chat_id) else owner_chat

    urls = _extract_urls(payload.url)
    if not urls:
        return {"ok": False, "error": "No valid http(s) URL found in input."}

    mode = (payload.mode or "auto").strip().lower()

    # Start every job as an independent task (NOT tied to the HTTP response), then keep THIS request
    # open until they finish. On Vercel a function only keeps running while a request is in flight;
    # previously the response returned after 12s and the job was frozen/killed mid-transfer.
    tasks = [asyncio.create_task(_dispatch_single_url(target_chat, u, mode=mode)) for u in urls]

    async def _stream():
        yield json.dumps({
            "ok": True,
            "event": "started",
            "chat_id": target_chat,
            "mode": mode,
            "submitted": urls,
            "count": len(urls),
        }) + "\n"
        pending = set(tasks)
        while pending:
            done, pending = await asyncio.wait(pending, timeout=5.0)
            for t in done:
                if not t.cancelled() and t.exception() is not None:
                    _dbg_log(f"web_submit job error: {t.exception()!r}")
            yield json.dumps({"event": "heartbeat", "running": len(pending), "t": int(time.time())}) + "\n"
        yield json.dumps({"event": "finished"}) + "\n"

    return StreamingResponse(
        _stream(),
        media_type="application/x-ndjson",
        headers={"Cache-Control": "no-cache, no-transform", "X-Accel-Buffering": "no"},
    )


async def _process_webhook(request: Request):
    await _auto_free_tmp()
    try:
        data = await request.json()
    except Exception as exc:
        _dbg_log(f"webhook json parse error: {exc}")
        return {"ok": True}
    _dbg_log(f"webhook update_id={data.get('update_id')} keys={list(data.keys())}")
    try:
        return await _process_webhook_inner(data)
    except Exception as exc:
        import traceback
        _dbg_log(f"webhook top-level error: {exc}\n{traceback.format_exc()}")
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
            found = await request_cancel(job_id)
            if found:
                await answer_callback(cb_id, "Cancelling...")
            else:
                # Job lives on another serverless instance and shared KV is not configured.
                await answer_callback(cb_id, "Cannot reach the running job (add Upstash/KV env vars for cross-instance cancel).")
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
        snap = TASK_SCHEDULER.queue_snapshot() if TASK_SCHEDULER is not None else _default_snapshot()
        free_b = int(snap.get("free_disk_bytes") or 0)
        res_b = int(snap.get("reserved_bytes") or 0)
        running_c = int(snap.get("running_count") or 0)
        queued_c = int(snap.get("queued_count") or 0)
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
        _dbg_log(f"webhook chat={chat_id} user={user_id} urls={urls}")
        for u in urls:
            try:
                await _dispatch_single_url(chat_id, u)
            except Exception as exc:
                import traceback
                _dbg_log(f"webhook _dispatch_single_url error for {u}: {exc}\n{traceback.format_exc()}")
        return {"ok": True}

    if chat_id > 0:
        await send_status_msg(chat_id, "Send /start or a link.")
    return {"ok": True}


@app.get("/api/web/cleanup")
async def web_cleanup():
    """Frees /tmp and shows what was using it. Open https://<your-app>/api/web/cleanup in a browser."""
    from bot_core.space_scheduler import purge_tmp
    busy = bool(TASK_SCHEDULER.has_any_ongoing()) if TASK_SCHEDULER is not None else False
    return JSONResponse(await asyncio.to_thread(purge_tmp, 300.0 if busy else 0.0, True))


@app.get("/")
def root():
    if ROOT_HTML_PATH.is_file():
        return FileResponse(ROOT_HTML_PATH, media_type="text/html")
    return JSONResponse(_status_payload())


@app.get("/api/index")
def api_index_get():
    return JSONResponse(_status_payload())


@app.post("/")
@app.post("/api/index")
async def webhook(request: Request):
    return await _process_webhook(request)


@app.api_route("/{full_path:path}", methods=["GET", "POST"])
async def catch_all(full_path: str, request: Request):
    if request.method == "POST":
        return await _process_webhook(request)
    return JSONResponse({"working": True, "path": full_path, "missing_vars": missing_vars()})
