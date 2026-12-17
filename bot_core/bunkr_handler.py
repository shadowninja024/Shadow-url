import asyncio
import os
import re
import shutil
import tempfile
import time
import uuid
from pathlib import PurePosixPath
from urllib.parse import urljoin, urlparse, urlunparse
import httpx
from bs4 import BeautifulSoup

from .config_and_ui import (
    ACTIVE_JOBS,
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
from .space_scheduler import TASK_SCHEDULER
from .downloaders import LARGE_FILE_THRESHOLD_BYTES, _cleanup_stale_temp_dirs, _probe_remote_file, _run_chunked_large_download
from .telegram_uploader import send_document_smart

BUNKR_ERRORS: list[str] = []


def _note_err(where: str, exc: Exception) -> None:
    msg = f"{where}: {type(exc).__name__}: {str(exc)[:120]}"
    BUNKR_ERRORS.append(msg)
    print(f"[SHADOW_DBG] bunkr {msg}", flush=True)


BUNKR_SIGN_API = "https://glb-apisign.cdn.cr/sign"
BUNKR_DOWNLOAD_API = "https://dl.bunkr.cr/api/_001_v2"
BUNKR_DOWNLOAD_REFERER = "https://dl.bunkrr.cr/"
BUNKR_FALLBACK_DOMAIN = "bunkr.cr"

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (X11; Ubuntu; Linux x86_64; rv:136.0) "
        "Gecko/20100101 Firefox/136.0"
    ),
}

_JS_VARS_RE = re.compile(r'var\s+(\w+)\s*=\s*(".*?"|\'.*?\'|[^;]+);', re.DOTALL)
_UNICODE_ESC_RE = re.compile(r"\\u([0-9a-fA-F]{4})")


def unescape_js_path(value: str) -> str:
    value = _UNICODE_ESC_RE.sub(
        lambda m: chr(int(m.group(1), 16)),
        value,
    )
    return value.replace("\\/", "/").replace("\\\\", "\\")


def extract_page_vars(soup: BeautifulSoup | None) -> dict[str, str]:
    if soup is None:
        return {}
    for script in soup.find_all("script"):
        text = script.string or script.get_text() or ""
        if "var jsCDN" in text:
            matches = _JS_VARS_RE.findall(text)
            return {k: unescape_js_path(v).strip("'\"") for k, v in matches}
    return {}


def extract_file_id(soup: BeautifulSoup | None) -> str | None:
    if soup is None:
        return None
    script = soup.find("script")
    if not script:
        return None
    file_id = script.get("data-file-id")
    return str(file_id).strip() if file_id else None


def decrypt_cf_email(cf_email_hex: str) -> str:
    raw = bytes.fromhex(cf_email_hex.strip())
    if len(raw) < 2:
        return ""
    key = raw[0]
    return bytes(b ^ key for b in raw[1:]).decode("utf-8", errors="replace")


def get_item_filename(soup: BeautifulSoup | None, fallback_url: str) -> str:
    if soup is not None:
        container = soup.find(
            "h1",
            {"class": "text-subs font-semibold text-base sm:text-lg truncate"},
        )
        if container is not None:
            for cf_tag in container.find_all(class_="__cf_email__"):
                cf_hex = str(cf_tag.get("data-cfemail") or "")
                if cf_hex:
                    cf_tag.replace_with(decrypt_cf_email(cf_hex))
            name = container.get_text().strip()
            if name:
                try:
                    name = name.encode("latin1").decode("utf-8")
                except (UnicodeEncodeError, UnicodeDecodeError):
                    pass
                cleaned = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "_", name).strip()
                if cleaned:
                    return cleaned

    path_name = PurePosixPath(urlparse(fallback_url).path).name
    return path_name or "bunkr_media.mp4"


async def _request_json(
    client: httpx.AsyncClient,
    method: str,
    api_url: str,
    *,
    json_body: dict | None = None,
    params: dict | None = None,
    retries: int = 3,
    base_delay: float = 1.5,
) -> dict | None:
    headers = {"Accept-Encoding": "gzip, deflate"} if method.upper() == "POST" else None
    for attempt in range(1, retries + 1):
        try:
            resp = await client.request(
                method,
                api_url,
                json=json_body,
                params=params,
                headers=headers,
                follow_redirects=True,
                timeout=15.0,
            )
            resp.raise_for_status()
            data = resp.json()
            return data if isinstance(data, dict) else None
        except Exception as exc:
            _note_err(f"api {api_url.split('/')[2]}", exc)
            if attempt < retries:
                await asyncio.sleep(base_delay * (2 ** (attempt - 1)))
    return None


async def get_download_response(client: httpx.AsyncClient, file_id: str) -> str | None:
    data = await _request_json(
        client,
        "POST",
        BUNKR_DOWNLOAD_API,
        json_body={"id": file_id},
    )
    if not data:
        return None
    base_url = str(data.get("mediafiles") or "").strip()
    path = str(data.get("path") or "").strip()
    if not base_url or not path:
        return None
    parsed = urlparse(base_url)
    return urlunparse(parsed._replace(path=path))


async def get_api_response(
    client: httpx.AsyncClient,
    item_url: str,
    soup: BeautifulSoup | None,
) -> str | None:
    """Resolve and sign a Bunkr media URL via jsCDN / DOWNLOAD_API + BUNKR_SIGN_API."""
    page_vars = extract_page_vars(soup)
    cdn_url = page_vars.get("jsCDN")

    file_id = extract_file_id(soup) if not page_vars else None
    unsigned_url = await get_download_response(client, file_id) if file_id else None

    if not cdn_url and not unsigned_url:
        return None

    media_slug = PurePosixPath(urlparse(unsigned_url or item_url).path).name
    media_path = urlparse(cdn_url).path if cdn_url else f"/storage/media/{media_slug}"

    sign_data = await _request_json(
        client,
        "GET",
        BUNKR_SIGN_API,
        params={"path": media_path},
    )
    base_url = cdn_url or unsigned_url
    if sign_data:
        token = sign_data.get("token")
        expires_at = sign_data.get("ex")
        if token and expires_at and base_url:
            return f"{base_url}?token={token}&ex={expires_at}"

    return cdn_url or unsigned_url


async def fetch_bunkr_soup(
    client: httpx.AsyncClient,
    url: str,
    referer: str | None = None,
) -> tuple[BeautifulSoup | None, str]:
    parsed = urlparse(url)
    origin = f"{parsed.scheme}://{parsed.netloc}/" if parsed.scheme and parsed.netloc else ""
    headers = {
        **DEFAULT_HEADERS,
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Referer": referer or origin,
    }
    target = url
    tried_fallback = False

    for attempt in range(3):
        try:
            resp = await client.get(target, headers=headers, follow_redirects=True, timeout=30.0)
            if resp.status_code == 403 and not tried_fallback and parsed.netloc:
                tried_fallback = True
                target = target.replace(parsed.netloc, BUNKR_FALLBACK_DOMAIN, 1)
                continue
            resp.raise_for_status()
            return BeautifulSoup(resp.content, "html.parser"), target
        except Exception as exc:
            _note_err(f"page {target.split('/')[2]}", exc)
            if attempt < 2:
                await asyncio.sleep(1.5 * (attempt + 1))
    return None, target


def extract_album_item_pages(soup: BeautifulSoup | None, album_url: str) -> list[str]:
    if soup is None:
        return []
    parsed = urlparse(album_url)
    host = f"{parsed.scheme}://{parsed.netloc}" if parsed.scheme and parsed.netloc else album_url
    pages: list[str] = []
    seen: set[str] = set()

    anchors = soup.find_all(
        "a",
        {"class": "after:absolute after:z-10 after:inset-0", "href": True},
    )
    for tag in anchors:
        full = urljoin(host, str(tag["href"])).split("#", 1)[0]
        if full and full not in seen:
            seen.add(full)
            pages.append(full)

    if not pages:
        for tag in soup.find_all("a", href=True):
            full = urljoin(album_url, str(tag["href"])).split("#", 1)[0]
            if "/f/" in full and full not in seen:
                seen.add(full)
                pages.append(full)

    return pages


async def resolve_bunkr_url(url: str) -> list[dict[str, str]]:
    """Return [{"download_link": ..., "filename": ..., "referer": ...}, ...]."""
    async with httpx.AsyncClient() as client:
        soup, resolved_url = await fetch_bunkr_soup(client, url)
        if soup is None:
            return []

        items: list[dict[str, str]] = []
        if "/a/" in (urlparse(resolved_url).path or "").lower():
            for item_page in extract_album_item_pages(soup, resolved_url):
                isoup, r_item = await fetch_bunkr_soup(client, item_page, referer=resolved_url)
                if isoup is None:
                    continue
                link = await get_api_response(client, r_item, isoup)
                if link:
                    items.append({
                        "download_link": link,
                        "filename": get_item_filename(isoup, link),
                        "referer": r_item,
                    })
        else:
            link = await get_api_response(client, resolved_url, soup)
            if link:
                items.append({
                    "download_link": link,
                    "filename": get_item_filename(soup, link),
                    "referer": resolved_url,
                })
        return items


def _is_bunkr_url(url: str) -> bool:
    try:
        host = (urlparse(url).netloc or "").lower()
        return "bunkr" in host
    except Exception:
        return False


async def handle_bunkr_url(chat_id: int, url: str) -> None:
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
        "🔎 Resolving Bunkr link...",
        reply_markup=cancel_keyboard(job_id),
    )
    tracker = ProgressTracker(chat_id, msg_id, job_id, loop)
    _cleanup_stale_temp_dirs()
    tmp_dir = tempfile.mkdtemp(prefix="shadow_bunkr_")

    try:
        BUNKR_ERRORS.clear()
        items = await asyncio.wait_for(resolve_bunkr_url(url), timeout=90)
        if not items:
            print("[SHADOW_DBG] bunkr resolve empty; errors=" + " | ".join(BUNKR_ERRORS[-4:]), flush=True)
        if tracker.is_cancelled():
            raise JobCancelled()
        if not items:
            raise RuntimeError(
                "Could not resolve a Bunkr download link. " + (" | ".join(BUNKR_ERRORS[-3:]) or "no jsCDN/file_id found on the page")
            )

        total_items = len(items)
        await tracker.edit(
            f"📦 Resolved {total_items} Bunkr item(s). Starting...",
            reply_markup=cancel_keyboard(job_id),
            force=True,
        )

        sent_count = 0
        for idx, item in enumerate(items, start=1):
            if tracker.is_cancelled():
                raise JobCancelled()
            media_url = item["download_link"]
            ref_url = item["referer"]
            raw_name = item["filename"] or get_filename(media_url) or f"bunkr_{idx}.mp4"
            if "." not in os.path.basename(raw_name):
                raw_name = f"{raw_name}.mp4"
            dl_headers = {
                **DEFAULT_HEADERS,
                "Accept": "*/*",
                "Accept-Language": "en-US,en;q=0.9",
                "Connection": "keep-alive",
                "Referer": ref_url or BUNKR_DOWNLOAD_REFERER,
            }
            out_path = os.path.join(tmp_dir, f"{idx:02d}_{raw_name}")
            item_err: Exception | None = None
            try:
                _cleanup_stale_temp_dirs(keep_prefix=os.path.basename(tmp_dir))
                remote_bytes, supports_ranges = await _probe_remote_file(media_url, dl_headers)
                if remote_bytes <= 0:
                    try:
                        c = await get_http_client()
                        async with c.stream("GET", media_url, headers={**dl_headers, "Range": "bytes=0-1023"}, follow_redirects=True, timeout=12.0) as r_probe:
                            if r_probe.status_code == 206:
                                supports_ranges = True
                                cr = r_probe.headers.get("content-range") or ""
                                if "/" in cr:
                                    tail = cr.rsplit("/", 1)[1].strip()
                                    if tail.isdigit():
                                        remote_bytes = int(tail)
                    except Exception:
                        pass

                if remote_bytes > LARGE_FILE_THRESHOLD_BYTES:
                    TASK_SCHEDULER.mark_large_by_url(url, remote_bytes)
                    await _run_chunked_large_download(
                        chat_id=chat_id,
                        url=media_url,
                        total_bytes=remote_bytes,
                        headers=dl_headers,
                        tracker=tracker,
                        tmp_dir=tmp_dir,
                        suggested_name=raw_name,
                        item_prefix=f"[{idx}/{total_items}]",
                        webpage_url=url,
                    )
                    sent_count += 1
                    continue

                # If total size wasn't disclosed on HEAD/probe, stream 200 MB byte-range parts
                # one at a time, generate preview thumbnail, upload, and delete immediately.
                if remote_bytes <= 0:
                    chunk_sz = 200 * 1024 * 1024
                    clean_stem = os.path.splitext(raw_name)[0]
                    ext = os.path.splitext(raw_name)[1] or ".mp4"
                    part_num = 0
                    offset = 0
                    total_from_range = 0
                    used_range_parts = False
                    while True:
                        if tracker.is_cancelled():
                            raise JobCancelled()
                        _cleanup_stale_temp_dirs(keep_prefix=os.path.basename(tmp_dir))
                        part_num += 1
                        part_path = os.path.join(tmp_dir, f"{clean_stem}.part{part_num:02d}{ext}")
                        r_hdrs = {**dl_headers, "Range": f"bytes={offset}-{offset + chunk_sz - 1}"}
                        written = 0
                        status_code = 0
                        start_dl = time.monotonic()
                        client = await get_http_client()
                        async with client.stream("GET", media_url, headers=r_hdrs, follow_redirects=True, timeout=180.0) as res:
                            status_code = res.status_code
                            if status_code == 416:
                                break
                            res.raise_for_status()
                            cr = res.headers.get("content-range") or ""
                            if "/" in cr and total_from_range <= 0:
                                tail = cr.rsplit("/", 1)[1].strip()
                                if tail.isdigit():
                                    total_from_range = int(tail)
                            with open(part_path, "wb") as f_out:
                                async for chunk in res.aiter_bytes(chunk_size=1024 * 1024):
                                    if tracker.is_cancelled():
                                        raise JobCancelled()
                                    if chunk is not None and len(chunk) > 0:
                                        f_out.write(chunk)
                                        written += len(chunk)
                                        speed = written / max(time.monotonic() - start_dl, 0.05)
                                        pct = ((offset + written) / total_from_range * 100.0) if total_from_range > 0 else 0.0
                                        await tracker.edit(
                                            tracker.render(f"⬇️ Part {part_num}...", pct, speed, offset + written, total_from_range),
                                            reply_markup=cancel_keyboard(job_id),
                                        )

                        if written == 0:
                            try:
                                if os.path.exists(part_path):
                                    os.remove(part_path)
                            except Exception:
                                pass
                            break

                        # If server returned 200 (not 206) on part 1, it sent the full file in one response
                        if part_num == 1 and status_code != 206:
                            out_path = part_path
                            break

                        used_range_parts = True
                        TASK_SCHEDULER.mark_large_by_url(url, total_from_range or chunk_sz)
                        part_thumb_dir = os.path.join(tmp_dir, f"thumb_part_{part_num:02d}")
                        os.makedirs(part_thumb_dir, exist_ok=True)
                        part_title = f"{clean_stem} (Part {part_num})"
                        thumb_path, vid_w, vid_h, vid_dur = None, 0, 0, 0
                        try:
                            try:
                                from .media_preview import _build_video_thumbnail
                                thumb_path, vid_dur, vid_w, vid_h = await asyncio.to_thread(
                                    _build_video_thumbnail, part_path, part_thumb_dir, part_title, fmt_bytes(written)
                                )
                            except Exception:
                                pass
                            part_meta = {
                                "title": part_title,
                                "webpage_url": url,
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
                                source_url=media_url,
                                meta=part_meta,
                            )
                        finally:
                            try:
                                if os.path.exists(part_path):
                                    os.remove(part_path)
                            except Exception:
                                pass
                            shutil.rmtree(part_thumb_dir, ignore_errors=True)

                        offset += written
                        if written < chunk_sz or (total_from_range > 0 and offset >= total_from_range):
                            break

                    if used_range_parts:
                        await tracker.edit(
                            f"✅ Uploaded {part_num} part(s) [{idx}/{total_items}]",
                            reply_markup={"inline_keyboard": []},
                            force=True,
                        )
                        sent_count += 1
                        continue

                if not os.path.exists(out_path) or os.path.getsize(out_path) == 0:
                    start_dl = time.monotonic()
                    downloaded = 0
                    client = await get_http_client()
                    async with client.stream("GET", media_url, headers=dl_headers, follow_redirects=True, timeout=180.0) as res:
                        res.raise_for_status()
                        total_bytes = int(res.headers.get("content-length") or "0")
                        with open(out_path, "wb") as f_out:
                            async for chunk in res.aiter_bytes(chunk_size=1024 * 1024):
                                if tracker.is_cancelled():
                                    raise JobCancelled()
                                if chunk is not None and len(chunk) > 0:
                                    f_out.write(chunk)
                                    downloaded += len(chunk)
                                    speed = downloaded / max(time.monotonic() - start_dl, 0.05)
                                    pct = (downloaded / total_bytes * 100.0) if total_bytes > 0 else 0.0
                                    await tracker.edit(
                                        tracker.render("⬇️ Downloading Bunkr...", pct, speed, downloaded, total_bytes),
                                        reply_markup=cancel_keyboard(job_id),
                                    )

                if not os.path.exists(out_path) or os.path.getsize(out_path) == 0:
                    raise RuntimeError(f"Downloaded file for {raw_name} is empty.")
                fsize = os.path.getsize(out_path)
                stage = "⬆️ Uploading (User Session)..." if fsize > BOT_API_LIMIT_BYTES else "⬆️ Uploading..."
                await tracker.edit(
                    tracker.render(f"{stage} [{idx}/{total_items}]", 0.0, 0.0, 0, fsize),
                    reply_markup=cancel_keyboard(job_id),
                    force=True,
                )
                await send_document_smart(
                    chat_id,
                    out_path,
                    tracker,
                    tmp_dir=tmp_dir,
                    source_url=media_url,
                    meta={"title": os.path.splitext(raw_name)[0], "webpage_url": url},
                )
                await tracker.edit(
                    tracker.render(f"✅ Uploaded [{idx}/{total_items}]", 100.0, 0.0, fsize, fsize),
                    reply_markup={"inline_keyboard": []},
                    force=True,
                )
                sent_count += 1
            except JobCancelled:
                raise
            except Exception as e:
                item_err = e
                continue

        if sent_count == 0:
            detail = f" ({item_err})" if item_err else ""
            raise RuntimeError(f"Could not download or send any files from the Bunkr URL{detail}.")

        await tracker.edit(
            f"✅ Sent {sent_count}/{total_items} file(s) from Bunkr!",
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
