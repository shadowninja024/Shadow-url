import asyncio
import os
import re
import tempfile
import time
import uuid
from pyrogram import Client

try:
    from pyrogram import StopTransmission
except Exception:  # pragma: no cover
    class StopTransmission(Exception):
        pass

from .config_and_ui import (
    API_HASH,
    API_ID,
    BOT_API_LIMIT_BYTES,
    BOT_TOKEN,
    JobCancelled,
    PROGRESS_EDIT_INTERVAL,
    ProgressTracker,
    USER_SESSION_STRING,
    UploadFileReader,
    cancel_keyboard,
    fmt_bytes,
    get_http_client,
)
from .media_preview import (
    _build_video_thumbnail,
    _download_remote_thumb,
    _format_video_caption,
    _friendly_title,
    _make_card_thumbnail,
    _media_kind,
    _prepare_streamable_video,
    _probe_video_meta,
    _resolve_group_chat_id,
)


def _safe_name(title: str, file_path: str) -> str:
    stem = re.sub(r'[\\/:*?"<>|\r\n\t]+', " ", title or "").strip(" .")[:100] or "video"
    return stem + (os.path.splitext(file_path)[1] or ".mp4")


async def _prepare_thumb_and_meta(file_path: str, base_dir: str, title: str, total_size: int, meta: dict | None):
    """Unique thumbnail per file (a shared thumb.jpg made every file reuse the first thumbnail).
    Priority: meta['thumb'] (made by the chunker) -> site thumbnail -> real frame via ffmpeg -> placeholder."""
    meta = meta or {}
    thumb_dir = os.path.join(base_dir, "t_" + uuid.uuid4().hex[:8])
    os.makedirs(thumb_dir, exist_ok=True)
    thumb = None
    pre = str(meta.get("thumb") or "")
    if pre and os.path.isfile(pre) and 0 < os.path.getsize(pre) <= 195 * 1024:
        thumb = pre
    if not thumb:
        thumb = await _download_remote_thumb(str(meta.get("thumbnail") or ""), os.path.join(thumb_dir, "remote_thumb.jpg"))
    dur, w, h = await asyncio.to_thread(_probe_video_meta, file_path)
    if not thumb:
        thumb, b_dur, b_w, b_h = await asyncio.to_thread(_build_video_thumbnail, file_path, thumb_dir, title, fmt_bytes(total_size))
        dur, w, h = dur or b_dur, w or b_w, h or b_h
    dur = dur or int(meta.get("duration") or 0)
    w = w or int(meta.get("width") or 0)
    h = h or int(meta.get("height") or 0)
    return thumb, dur, w, h


async def send_doc_via_bot(
    chat_id: int,
    file_path: str,
    tracker: ProgressTracker,
    tmp_dir: str = "",
    source_url: str = "",
    meta: dict | None = None,
) -> None:
    if tracker.is_cancelled():
        raise JobCancelled()
    total_size = os.path.getsize(file_path)
    raw_kind = _media_kind(file_path)
    eff_tmp_dir = tmp_dir or os.path.dirname(os.path.abspath(file_path)) or tempfile.gettempdir()
    title = ((meta or {}).get("title") or _friendly_title(file_path, source_url)).strip()[:120]
    force_doc = bool((meta or {}).get("force_document"))
    streamable_ok = not force_doc
    if raw_kind == "video" and not force_doc:
        file_path, streamable_ok = await asyncio.to_thread(_prepare_streamable_video, file_path, eff_tmp_dir)
        total_size = os.path.getsize(file_path)
    kind = "video" if (raw_kind == "video" and streamable_ok) else ("document" if raw_kind == "video" else raw_kind)
    target_chat_id = _resolve_group_chat_id(chat_id) if raw_kind == "video" else chat_id
    endpoint = "sendVideo" if kind == "video" else ("sendAudio" if kind == "audio" else "sendDocument")
    field_name = "video" if kind == "video" else ("audio" if kind == "audio" else "document")

    thumb_path, duration, width, height = (None, 0, 0, 0)
    if raw_kind == "video" and not force_doc:
        thumb_path, duration, width, height = await _prepare_thumb_and_meta(file_path, eff_tmp_dir, title, total_size, meta)

    def on_upload_bytes(sent: int, speed: float) -> None:
        pct = (sent / total_size * 100.0) if total_size > 0 else 0.0
        tracker.update_from_thread("⬆️ Uploading (Streamable)...", pct, speed, sent, total_size)

    reader = UploadFileReader(file_path, on_upload_bytes, tracker.is_cancelled)
    thumb_f = open(thumb_path, "rb") if thumb_path else None
    try:
        client = await get_http_client()
        data_payload: dict[str, str] = {"chat_id": str(target_chat_id), "caption": _format_video_caption(title, source_url, meta)}
        if kind == "video":
            data_payload["supports_streaming"] = "true"
            if duration > 0:
                data_payload["duration"] = str(duration)
            if width > 0:
                data_payload["width"] = str(width)
            if height > 0:
                data_payload["height"] = str(height)
        files_payload: dict = {field_name: (_safe_name(title, file_path), reader)}
        if thumb_f is not None:
            files_payload["thumbnail"] = ("thumb.jpg", thumb_f, "image/jpeg")

        res = await client.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/{endpoint}",
            data=data_payload,
            files=files_payload,
            timeout=240.0,
        )
        res.raise_for_status()
        await tracker.edit("✅ Done!", reply_markup={"inline_keyboard": []}, force=True)
    finally:
        reader.close()
        if thumb_f is not None:
            thumb_f.close()


async def _resolve_user_target(client: Client, chat_id: int, require_group: bool = False) -> int | str:
    if require_group:
        group_id = _resolve_group_chat_id(chat_id)
        try:
            async for _ in client.get_dialogs(limit=25):
                break
        except Exception:
            pass
        try:
            await client.get_chat(group_id)
        except Exception:
            pass
        return group_id

    if chat_id < 0:
        try:
            await client.get_chat(chat_id)
            return chat_id
        except Exception:
            pass
    try:
        async for _ in client.get_dialogs(limit=15):
            break
    except Exception:
        pass
    return "me"


async def send_doc_via_user_session(
    chat_id: int,
    file_path: str,
    tracker: ProgressTracker,
    tmp_dir: str = "",
    source_url: str = "",
    meta: dict | None = None,
) -> None:
    if tracker.is_cancelled():
        raise JobCancelled()
    if not API_ID or not API_HASH or not USER_SESSION_STRING:
        raise RuntimeError("Missing TELEGRAM_API, TELEGRAM_HASH, or USER_SESSION_STRING for user-session upload.")

    total_size = os.path.getsize(file_path)
    raw_kind = _media_kind(file_path)
    eff_tmp_dir = tmp_dir or os.path.dirname(os.path.abspath(file_path)) or tempfile.gettempdir()
    title = ((meta or {}).get("title") or _friendly_title(file_path, source_url)).strip()[:120]
    force_doc = bool((meta or {}).get("force_document"))
    streamable_ok = not force_doc
    if raw_kind == "video" and not force_doc:
        file_path, streamable_ok = await asyncio.to_thread(_prepare_streamable_video, file_path, eff_tmp_dir)
        total_size = os.path.getsize(file_path)
    kind = "video" if (raw_kind == "video" and streamable_ok) else ("document" if raw_kind == "video" else raw_kind)
    out_name = _safe_name(title, file_path)
    start_time = time.monotonic()
    last_ui_update = 0.0

    thumb_path, duration, width, height = (None, 0, 0, 0)
    if raw_kind == "video" and not force_doc:
        thumb_path, duration, width, height = await _prepare_thumb_and_meta(file_path, eff_tmp_dir, title, total_size, meta)

    async def on_progress(current: int, total: int) -> None:
        nonlocal last_ui_update
        if tracker.is_cancelled():
            # Pyrogram swallows ordinary exceptions raised inside progress callbacks;
            # only StopTransmission actually aborts the upload.
            raise StopTransmission()
        now = time.monotonic()
        if (now - last_ui_update) < PROGRESS_EDIT_INTERVAL and current < total:
            return
        last_ui_update = now
        eff_total = total if total > 0 else total_size
        speed = current / max(now - start_time, 0.05)
        pct = (current / eff_total * 100.0) if eff_total > 0 else 0.0
        await tracker.edit(
            tracker.render("⬆️ Uploading Streamable (User Session)...", pct, speed, current, eff_total),
            reply_markup=cancel_keyboard(tracker.job_id),
            force=True,
        )

    app_client = Client(
        name=f"shadow_up_{uuid.uuid4().hex[:8]}",
        api_id=API_ID,
        api_hash=API_HASH,
        session_string=USER_SESSION_STRING,
        in_memory=True,
        no_updates=True,
        sleep_threshold=30,
    )

    try:
        async with app_client:
            if not getattr(app_client, "me", None):
                app_client.me = await app_client.get_me()
            if tracker.is_cancelled():
                raise JobCancelled()
            target = await _resolve_user_target(app_client, chat_id, require_group=(raw_kind == "video"))

            async def _send_streamable():
                if kind == "video":
                    vid_kwargs: dict = {
                        "chat_id": target,
                        "video": file_path,
                        "file_name": out_name,
                        "caption": _format_video_caption(title, source_url, meta),
                        "supports_streaming": True,
                        "progress": on_progress,
                    }
                    if thumb_path and os.path.exists(thumb_path) and os.path.getsize(thumb_path) > 0:
                        vid_kwargs["thumb"] = thumb_path
                    if duration > 0:
                        vid_kwargs["duration"] = int(duration)
                    if width > 0:
                        vid_kwargs["width"] = int(width)
                    if height > 0:
                        vid_kwargs["height"] = int(height)
                    return await app_client.send_video(**vid_kwargs)
                if kind == "audio":
                    return await app_client.send_audio(
                        chat_id=target,
                        audio=file_path,
                        file_name=out_name,
                        caption=f"🎵 {title}",
                        progress=on_progress,
                    )
                doc_cap = _format_video_caption(title, source_url, meta) if raw_kind == "video" else f"📄 {title}"
                doc_kwargs: dict = {
                    "chat_id": target,
                    "document": file_path,
                    "file_name": out_name,
                    "caption": doc_cap,
                    "progress": on_progress,
                }
                if thumb_path and os.path.exists(thumb_path) and os.path.getsize(thumb_path) > 0:
                    doc_kwargs["thumb"] = thumb_path
                return await app_client.send_document(**doc_kwargs)

            sent_msg = await asyncio.shield(_send_streamable())
            if tracker.is_cancelled() or sent_msg is None:
                raise JobCancelled()

            if BOT_TOKEN and kind != "video" and str(target) != str(chat_id):
                try:
                    client = await get_http_client()
                    note = (
                        f"🎬 {title} ({fmt_bytes(total_size)})\n"
                        f"Saved to Saved Messages (Telegram does not allow a user account to post directly into a private bot chat).\n"
                        f"Tip: Add both the bot and your user account to a group chat to receive >50 MB files directly in the chat."
                    )
                    await client.post(
                        f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
                        json={"chat_id": chat_id, "text": note},
                        timeout=10.0,
                    )
                except Exception:
                    pass
    finally:
        pass

    await tracker.edit("✅ Done!", reply_markup={"inline_keyboard": []}, force=True)


async def send_document_smart(
    chat_id: int,
    file_path: str,
    tracker: ProgressTracker,
    tmp_dir: str = "",
    source_url: str = "",
    meta: dict | None = None,
) -> None:
    size = os.path.getsize(file_path)
    if size > BOT_API_LIMIT_BYTES:
        await send_doc_via_user_session(chat_id, file_path, tracker, tmp_dir=tmp_dir, source_url=source_url, meta=meta)
    else:
        await send_doc_via_bot(chat_id, file_path, tracker, tmp_dir=tmp_dir, source_url=source_url, meta=meta)
