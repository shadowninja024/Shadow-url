import asyncio
import base64
import os
import re
import shutil
import subprocess
import tempfile
from urllib.parse import urlparse

from .config_and_ui import UPLOAD_GROUP_ID, get_http_client

VIDEO_EXTS = {".mp4", ".mkv", ".webm", ".mov", ".m4v", ".avi", ".ts"}
AUDIO_EXTS = {".mp3", ".m4a", ".ogg", ".opus", ".flac", ".wav", ".aac"}
IMAGE_EXTS = {".jpg", ".jpeg", ".png", ".webp", ".gif"}

MAX_THUMB_BYTES = 195 * 1024
# Target size of each part (~200 MB). +faststart rewrites the file, so peak /tmp use is ~2x this value.
PART_BYTES = int(float(os.environ.get("PART_MB", "200")) * 1024 * 1024)

# 320x180 dark card with a play button (valid JPEG). Last-resort thumbnail if ffmpeg is unavailable.
_FALLBACK_JPEG_B64 = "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nCC1b3NLVPEOo6tlbibbEf8AljH8qduvryM85rNooraMVFWRyTnKb5pO7CsPxZdpDpX2cjL3DAD2AIJP8h+NbE88VtA887hI0GWY9q4DWdUfVb1pcsIV4iRj90f4nr/+qsq01GNu524Cg6lVS6IoUUUVwH0YUUUUAFFFFABRRRQAUUUUAFFFFABRRRQAUUUUAFFFFABRRRQAUUUUAFFFFABRRRQAUUUUAFFFFABRRRQAVd0vVJ9KufNiO5G4kjJ4cf4+hqlRTTad0TKMZxcZLQ77T/EFhfiNRKIp2HMT8c5xgHoa1K8tqaG9urdCkFzNEpOSqSFRn8K6Y4h9UeVUyuLd4SsemVRvtZsNPJWeceYAT5ajc3TOOOnXviuDlv72aMxy3c8iHqryEg/hVeiWJ7IVPK1f35fcaWr63Pq0i7l8qFPuxA559Se5/wA+tZtFFczbk7s9WEI048sVZBRRRSLCiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKACiiigAooooAKKKKAP/9k="


def _media_kind(file_path: str) -> str:
    ext = os.path.splitext(file_path)[1].lower()
    if ext in VIDEO_EXTS:
        return "video"
    if ext in AUDIO_EXTS:
        return "audio"
    return "document"


def _friendly_title(file_path: str, url: str = "") -> str:
    base = os.path.splitext(os.path.basename(file_path))[0]
    # If filename looks like a UUID, try query param `n=` or `filename=` from URL
    if len(base) >= 32 and base.count("-") >= 4:
        try:
            from urllib.parse import parse_qs
            qs = parse_qs(urlparse(url).query)
            for key in ("n", "name", "filename", "title"):
                vals = qs.get(key)
                if vals and vals[0]:
                    clean = os.path.splitext(os.path.basename(vals[0]))[0]
                    clean = clean.replace("+", " ").replace("_", " ").strip()
                    if clean:
                        return clean[:120]
        except Exception:
            pass
    return base.replace("_", " ").strip()[:120] or "video"


# ---------------------------------------------------------------------------
# ffmpeg location. The ONLY media tool used now (OpenCV / Pillow / numpy were removed: ~200 MB of /tmp).
# ---------------------------------------------------------------------------
_FF_PATH: str | None = None


def _locate_ffmpeg() -> str | None:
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
            return src  # installed in a writable place -> run it in place, NO copy
    except Exception:
        pass

    # Read-only install: the binary has to be copied into /tmp once.
    base = tempfile.gettempdir()
    dst = os.path.join(base, "ffmpeg_bin")
    try:
        size = os.path.getsize(src)
        if os.path.isfile(dst) and os.access(dst, os.X_OK) and os.path.getsize(dst) == size:
            return dst
        need = size + 2 * PART_BYTES + 16 * 1024 * 1024
        free = shutil.disk_usage(base).free
        if free < need:
            try:
                from .space_scheduler import purge_tmp
                purge_tmp(300.0)
                free = shutil.disk_usage(base).free
            except Exception:
                pass
        if free < need:
            print(f"[ffmpeg] not enough /tmp to copy ffmpeg ({free >> 20} MB free < {need >> 20} MB)", flush=True)
            return None
        tmp = dst + ".tmp"
        shutil.copyfile(src, tmp)
        os.chmod(tmp, 0o755)
        os.replace(tmp, dst)
        return dst
    except Exception as exc:
        print(f"[ffmpeg] copy failed: {exc}", flush=True)
        for junk in (dst + ".tmp",):
            try:
                os.remove(junk)
            except Exception:
                pass
        return None


def get_ffmpeg() -> str | None:
    global _FF_PATH
    if _FF_PATH and os.path.isfile(_FF_PATH) and os.access(_FF_PATH, os.X_OK):
        return _FF_PATH
    _FF_PATH = _locate_ffmpeg()
    return _FF_PATH


def has_ffmpeg() -> bool:
    return get_ffmpeg() is not None


def _run_ff(args: list[str], timeout: float = 30.0) -> tuple[int, str]:
    ff = get_ffmpeg()
    if not ff:
        return 127, ""
    try:
        res = subprocess.run(
            [ff, "-hide_banner", "-nostdin", *args],
            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, timeout=timeout,
        )
        return res.returncode, res.stderr.decode("utf-8", "ignore")
    except Exception as exc:
        return 1, str(exc)


# ---------------------------------------------------------------------------
# Probing / thumbnails
# ---------------------------------------------------------------------------
def _probe_video_meta(file_path: str) -> tuple[int, int, int]:
    """Returns (duration_sec, width, height) by parsing `ffmpeg -i` output. (0,0,0) on failure."""
    _rc, err = _run_ff(["-i", file_path], timeout=20.0)
    dur = 0
    m = re.search(r"Duration:\s*(\d+):(\d+):(\d+(?:\.\d+)?)", err)
    if m:
        dur = int(int(m.group(1)) * 3600 + int(m.group(2)) * 60 + float(m.group(3)))
    w = h = 0
    vm = re.search(r"Video:.*?,\s*(\d{2,5})x(\d{2,5})", err)
    if vm:
        w, h = int(vm.group(1)), int(vm.group(2))
        rot = re.search(r"rotation of (-?\d+(?:\.\d+)?) degrees", err)
        if rot and int(abs(float(rot.group(1)))) % 180 == 90:
            w, h = h, w
    return max(dur, 0), max(w, 0), max(h, 0)


def _capture_manual_frame(file_path: str, thumb_path: str, probe_dur: int = 0) -> bool:
    """Grabs one representative frame (ffmpeg `thumbnail` filter skips black/blank frames) as a <=320px JPEG."""
    for seek in ("1", "0"):
        try:
            if os.path.exists(thumb_path):
                os.remove(thumb_path)
        except Exception:
            pass
        rc, _ = _run_ff([
            "-loglevel", "error", "-ss", seek, "-i", file_path,
            "-vf", "thumbnail=48,scale=320:320:force_original_aspect_ratio=decrease",
            "-frames:v", "1", "-pix_fmt", "yuvj420p", "-q:v", "5", "-y", thumb_path,
        ], timeout=30.0)
        if rc == 0 and os.path.exists(thumb_path) and 0 < os.path.getsize(thumb_path) <= MAX_THUMB_BYTES:
            return True
    return False


def _make_card_thumbnail(thumb_path: str, title: str = "", size_label: str = "") -> str | None:
    """Placeholder 320x180 JPEG (only used when no real frame can be read)."""
    try:
        os.makedirs(os.path.dirname(thumb_path) or ".", exist_ok=True)
        with open(thumb_path, "wb") as f:
            f.write(base64.b64decode(_FALLBACK_JPEG_B64))
        if os.path.getsize(thumb_path) > 0:
            return thumb_path
    except Exception:
        pass
    return None


def _build_video_thumbnail(file_path: str, tmp_dir: str, title: str = "", size_label: str = "") -> tuple[str | None, int, int, int]:
    """Returns (thumb_path, duration, width, height). Always returns a thumbnail file."""
    os.makedirs(tmp_dir, exist_ok=True)
    duration, width, height = _probe_video_meta(file_path)
    thumb_path = os.path.join(tmp_dir, "thumb.jpg")
    if _capture_manual_frame(file_path, thumb_path, duration):
        return thumb_path, duration, width, height
    generated = _make_card_thumbnail(thumb_path, title, size_label)
    return generated, duration or 1, width or 1280, height or 720


def _convert_thumb_sync(raw_path: str, dest_path: str) -> bool:
    rc, _ = _run_ff([
        "-loglevel", "error", "-i", raw_path,
        "-vf", "scale=320:320:force_original_aspect_ratio=decrease",
        "-frames:v", "1", "-pix_fmt", "yuvj420p", "-q:v", "5", "-y", dest_path,
    ], timeout=20.0)
    return rc == 0 and os.path.exists(dest_path) and 0 < os.path.getsize(dest_path) <= MAX_THUMB_BYTES


async def _download_remote_thumb(thumb_url: str, dest_path: str) -> str | None:
    """Downloads a site thumbnail (jpg/png/webp) and converts it to a Telegram-valid JPEG (<=320px, <200KB)."""
    if not thumb_url or not (thumb_url.startswith("http://") or thumb_url.startswith("https://")):
        return None
    raw_path = dest_path + ".raw"
    try:
        os.makedirs(os.path.dirname(dest_path) or ".", exist_ok=True)
        client = await get_http_client()
        res = await client.get(thumb_url, follow_redirects=True, timeout=20.0)
        res.raise_for_status()
        content = res.content or b""
        if len(content) < 64:
            return None
        with open(raw_path, "wb") as f:
            f.write(content)
        if await asyncio.to_thread(_convert_thumb_sync, raw_path, dest_path):
            return dest_path
        if content[:2] == b"\xff\xd8" and len(content) <= MAX_THUMB_BYTES:
            with open(dest_path, "wb") as f:
                f.write(content)
            return dest_path
    except Exception:
        pass
    finally:
        try:
            if os.path.exists(raw_path):
                os.remove(raw_path)
        except Exception:
            pass
    return None


# ---------------------------------------------------------------------------
# Streamable MP4 check / fix
# ---------------------------------------------------------------------------
def _mp4_layout(path: str) -> str:
    """'faststart' (ftyp..moov..mdat = streamable), 'tail' (moov after mdat) or 'invalid' (raw slice / not MP4)."""
    try:
        size = os.path.getsize(path)
        seen_ftyp = False
        pos = 0
        with open(path, "rb") as f:
            for _ in range(64):
                f.seek(pos)
                hdr = f.read(16)
                if len(hdr) < 8:
                    break
                bsize = int.from_bytes(hdr[:4], "big")
                btype = hdr[4:8]
                if bsize == 1 and len(hdr) >= 16:
                    bsize = int.from_bytes(hdr[8:16], "big")
                elif bsize == 0:
                    bsize = size - pos
                if bsize < 8:
                    return "invalid"
                if btype == b"ftyp":
                    seen_ftyp = True
                elif btype == b"moov":
                    return "faststart" if seen_ftyp else "invalid"
                elif btype == b"mdat":
                    return "tail" if seen_ftyp else "invalid"
                pos += bsize
                if pos >= size:
                    break
    except Exception:
        pass
    return "invalid"


def _can_stream_video(file_path: str) -> bool:
    ext = os.path.splitext(file_path)[1].lower()
    return ext in {".mp4", ".m4v", ".mov"} and _mp4_layout(file_path) == "faststart"


def _prepare_streamable_video(file_path: str, tmp_dir: str) -> tuple[str, bool]:
    """
    Returns (path_to_send, is_streamable). Remuxes (stream copy, +faststart) when the header is at the end of the
    file or the container is mkv/webm/avi. If that is impossible the file is sent as a DOCUMENT instead of a
    broken "video" (this is what caused Telegram's "download and play with an external player" error).
    """
    if _can_stream_video(file_path):
        return file_path, True
    if not get_ffmpeg():
        return file_path, False
    try:
        size = os.path.getsize(file_path)
        base = tmp_dir or os.path.dirname(os.path.abspath(file_path)) or tempfile.gettempdir()
        if shutil.disk_usage(base).free < size + 24 * 1024 * 1024:
            return file_path, False
        out_dir = os.path.join(base, "remux")
        os.makedirs(out_dir, exist_ok=True)
        out = os.path.join(out_dir, os.path.splitext(os.path.basename(file_path))[0] + ".mp4")
        rc, _ = _run_ff([
            "-loglevel", "error", "-i", file_path, "-map", "0:v:0?", "-map", "0:a:0?",
            "-c", "copy", "-movflags", "+faststart", "-y", out,
        ], timeout=240.0)
        if rc == 0 and os.path.exists(out) and os.path.getsize(out) > 1024 and _mp4_layout(out) == "faststart":
            try:
                os.remove(file_path)  # give the space back immediately
            except Exception:
                pass
            return out, True
        try:
            if os.path.exists(out):
                os.remove(out)
        except Exception:
            pass
    except Exception:
        pass
    return file_path, False


# ---------------------------------------------------------------------------
# Caption / target chat
# ---------------------------------------------------------------------------
def _format_video_caption(title: str, source_url: str = "", meta: dict | None = None) -> str:
    clean_title = ((meta or {}).get("title") or title or "Video").strip()
    web_url = ((meta or {}).get("webpage_url") or source_url or "").strip()
    link_line = ""
    if web_url and len(web_url) <= 120 and "token=" not in web_url:
        link_line = f"\n{web_url}"
    return f"🎬 {clean_title}{link_line}\n\n✨ Shadow么Ninja"


def _resolve_group_chat_id(chat_id: int) -> int:
    if UPLOAD_GROUP_ID != 0:
        return UPLOAD_GROUP_ID
    if chat_id < 0:
        return chat_id
    raise RuntimeError(
        "Videos can only be uploaded to a group chat. Send the link inside a group chat or set UPLOAD_GROUP_ID (negative group chat ID)."
    )
