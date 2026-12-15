import asyncio
import zipfile
import glob
import os
import re
import shutil
import tempfile
import time
import uuid
from urllib.parse import urlparse

import httpx
from fastapi import FastAPI, Request
from pyrogram import Client

app = FastAPI()

API_ID = int((os.environ.get("TELEGRAM_API") or "0").strip() or "0")
API_HASH = (os.environ.get("TELEGRAM_HASH") or "").strip()
BOT_TOKEN = (os.environ.get("BOT_TOKEN") or "").strip()
USER_SESSION_STRING = (os.environ.get("USER_SESSION_STRING") or "").strip()
OWNER_ID = int((os.environ.get("OWNER_ID") or "0").strip() or "0")
UPLOAD_GROUP_ID = int((os.environ.get("UPLOAD_GROUP_ID") or os.environ.get("GROUP_CHAT_ID") or os.environ.get("TARGET_GROUP_ID") or "0").strip() or "0")
YTDLP_PROXY = (os.environ.get("YTDLP_PROXY") or "").strip()
YT_COOKIES = os.environ.get("YT_COOKIES") or ""

BOT_API_LIMIT_BYTES = 50 * 1024 * 1024
PROGRESS_EDIT_INTERVAL = 2.0

ANY_AVAILABLE_FORMAT = "bv*+ba/b/best"
FALLBACK_FORMATS = [
    "b/best",
    "bv*/ba/bestvideo/bestaudio",
]

PLAYER_CLIENT_ATTEMPTS = [
    ["mweb", "web"],
    ["web_safari", "mweb"],
    ["default", "web"],
    [],
]

# Warm-container state
ACTIVE_JOBS: dict[str, dict[str, object]] = {}
SEEN_UPDATES: dict[int, float] = {}
_SHARED_HTTP: httpx.AsyncClient | None = None


class JobCancelled(Exception):
    pass


async def get_http_client() -> httpx.AsyncClient:
    global _SHARED_HTTP
    if _SHARED_HTTP is None or _SHARED_HTTP.is_closed:
        _SHARED_HTTP = httpx.AsyncClient(
            timeout=httpx.Timeout(240.0, connect=20.0),
            limits=httpx.Limits(max_connections=20, max_keepalive_connections=10),
        )
    return _SHARED_HTTP


def mark_update_seen(update_id: int | None) -> bool:
    if update_id is None:
        return False
    now = time.monotonic()
    stale = [k for k, ts in SEEN_UPDATES.items() if (now - ts) > 300.0]
    for k in stale:
        SEEN_UPDATES.pop(k, None)
    if update_id in SEEN_UPDATES:
        return True
    SEEN_UPDATES[update_id] = now
    return False


def has_active_job_for_url(chat_id: int, url: str) -> bool:
    for job in ACTIVE_JOBS.values():
        if not job.get("cancelled") and job.get("chat_id") == chat_id and job.get("url") == url:
            return True
    return False


def normalize_cookies_text(raw: str) -> str:
    cleaned = raw.replace("\r\n", "\n").replace("\r", "\n").strip()
    if not cleaned:
        return ""
    if "# Netscape HTTP Cookie File" not in cleaned and "\\n" in cleaned:
        cleaned = cleaned.replace("\\n", "\n").replace("\\t", "\t").strip()
    return cleaned + "\n"


def write_cookies_file(tmp_dir: str) -> str | None:
    normalized = normalize_cookies_text(YT_COOKIES)
    if not normalized:
        return None
    cookie_path = os.path.join(tmp_dir, "cookies.txt")
    with open(cookie_path, "w", encoding="utf-8", newline="\n") as f:
        f.write(normalized)
    return cookie_path


def has_ffmpeg() -> bool:
    return shutil.which("ffmpeg") is not None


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


def fmt_bytes(num: float) -> str:
    units = ["B", "KB", "MB", "GB"]
    val = float(max(num, 0.0))
    for u in units:
        if val < 1024.0 or u == units[-1]:
            return f"{val:.1f} {u}"
        val /= 1024.0
    return f"{val:.1f} GB"


def make_bar(pct: float, length: int = 12) -> str:
    clamped = max(0.0, min(100.0, pct))
    filled = int(round((clamped / 100.0) * length))
    return "■" * filled + "□" * (length - filled)


def cancel_keyboard(job_id: str) -> dict:
    return {"inline_keyboard": [[{"text": "❌ Cancel", "callback_data": f"cancel:{job_id}"}]]}


class ProgressTracker:
    def __init__(self, chat_id: int, message_id: int, job_id: str, loop: asyncio.AbstractEventLoop):
        self.chat_id = chat_id
        self.message_id = message_id
        self.job_id = job_id
        self.loop = loop
        self.last_edit = 0.0
        self.last_text = ""

    def is_cancelled(self) -> bool:
        job = ACTIVE_JOBS.get(self.job_id)
        return bool(job and job.get("cancelled"))

    def render(self, stage: str, pct: float, speed_bps: float, done_bytes: int, total_bytes: int) -> str:
        bar = make_bar(pct)
        size_part = f"{fmt_bytes(done_bytes)} / {fmt_bytes(total_bytes)}" if total_bytes > 0 else fmt_bytes(done_bytes)
        speed_part = f"{fmt_bytes(speed_bps)}/s" if speed_bps > 0 else "—"
        return f"{stage}\n[{bar}] {pct:.1f}%\n📦 {size_part}  |  ⚡ {speed_part}"

    async def edit(self, text: str, reply_markup: dict | None = None, force: bool = False) -> None:
        if not BOT_TOKEN or not self.message_id:
            return
        now = time.monotonic()
        if not force and (now - self.last_edit) < PROGRESS_EDIT_INTERVAL:
            return
        if text == self.last_text and reply_markup is None and not force:
            return
        self.last_edit = now
        self.last_text = text
        payload: dict = {"chat_id": self.chat_id, "message_id": self.message_id, "text": text}
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup
        try:
            client = await get_http_client()
            await client.post(f"https://api.telegram.org/bot{BOT_TOKEN}/editMessageText", json=payload, timeout=12.0)
        except Exception:
            pass

    def update_from_thread(self, stage: str, pct: float, speed_bps: float, done_bytes: int, total_bytes: int) -> None:
        if self.is_cancelled():
            raise JobCancelled()
        now = time.monotonic()
        if (now - self.last_edit) < PROGRESS_EDIT_INTERVAL:
            return
        text = self.render(stage, pct, speed_bps, done_bytes, total_bytes)
        if text == self.last_text:
            return
        self.last_edit = now
        self.last_text = text
        asyncio.run_coroutine_threadsafe(
            self.edit(text, reply_markup=cancel_keyboard(self.job_id), force=True),
            self.loop,
        )


class UploadFileReader:
    def __init__(self, path: str, on_bytes, check_cancel, chunk_size: int = 512 * 1024):
        self._f = open(path, "rb")
        self._on_bytes = on_bytes
        self._check_cancel = check_cancel
        self._chunk_size = chunk_size
        self._sent = 0
        self._start = time.monotonic()

    def read(self, size: int = -1) -> bytes:
        if self._check_cancel():
            raise JobCancelled()
        to_read = self._chunk_size if size is None or size < 0 else min(size, self._chunk_size)
        data = self._f.read(to_read)
        if data:
            self._sent += len(data)
            elapsed = max(time.monotonic() - self._start, 0.05)
            self._on_bytes(self._sent, self._sent / elapsed)
        return data

    def close(self) -> None:
        self._f.close()


async def send_status_msg(chat_id: int, text: str, reply_markup: dict | None = None) -> int:
    if not BOT_TOKEN:
        return 0
    payload: dict = {"chat_id": chat_id, "text": text}
    if reply_markup is not None:
        payload["reply_markup"] = reply_markup
    client = await get_http_client()
    res = await client.post(f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage", json=payload, timeout=15.0)
    data = res.json()
    return int(((data.get("result") or {}).get("message_id")) or 0)


async def answer_callback(callback_query_id: str, text: str) -> None:
    if not BOT_TOKEN:
        return
    try:
        client = await get_http_client()
        await client.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/answerCallbackQuery",
            json={"callback_query_id": callback_query_id, "text": text},
            timeout=10.0,
        )
    except Exception:
        pass


VIDEO_EXTS = {".mp4", ".mkv", ".webm", ".mov", ".m4v", ".avi", ".ts"}
AUDIO_EXTS = {".mp3", ".m4a", ".ogg", ".opus", ".flac", ".wav", ".aac"}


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


def _probe_video_meta(file_path: str) -> tuple[int, int, int]:
    """Returns (duration_sec, width, height) using ffprobe or OpenCV (cv2) if available."""
    ffprobe_bin = shutil.which("ffprobe")
    if ffprobe_bin:
        try:
            import subprocess, json
            res = subprocess.run(
                [
                    ffprobe_bin,
                    "-v", "quiet",
                    "-print_format", "json",
                    "-show_format",
                    "-show_streams",
                    file_path,
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                text=True,
                timeout=15,
            )
            if res.returncode == 0 and res.stdout:
                data = json.loads(res.stdout)
                dur = int(float(((data.get("format") or {}).get("duration")) or 0))
                w = 0
                h = 0
                for st in (data.get("streams") or []):
                    if st.get("codec_type") == "video":
                        w = int(st.get("width") or 0)
                        h = int(st.get("height") or 0)
                        if dur <= 0 and st.get("duration"):
                            dur = int(float(st["duration"]))
                        break
                if dur > 0 or w > 0 or h > 0:
                    return max(dur, 0), max(w, 0), max(h, 0)
        except Exception:
            pass

    try:
        import cv2
        cap = cv2.VideoCapture(file_path)
        if cap.isOpened():
            w = int(cap.get(cv2.CAP_PROP_FRAME_WIDTH) or 0)
            h = int(cap.get(cv2.CAP_PROP_FRAME_HEIGHT) or 0)
            fps = float(cap.get(cv2.CAP_PROP_FPS) or 0.0)
            frames = float(cap.get(cv2.CAP_PROP_FRAME_COUNT) or 0.0)
            dur = int(frames / fps) if (fps > 0 and frames > 0) else 0
            cap.release()
            return max(dur, 0), max(w, 0), max(h, 0)
    except Exception:
        pass

    return 0, 0, 0


def _extract_frame_via_opencv(file_path: str, thumb_path: str, probe_dur: int) -> bool:
    """Extracts a non-black video frame using OpenCV (cv2) without requiring ffmpeg CLI."""
    try:
        import cv2
        cap = cv2.VideoCapture(file_path)
        if not cap.isOpened():
            return False

        fps = float(cap.get(cv2.CAP_PROP_FPS) or 24.0)
        if fps <= 1.0 or fps > 120.0:
            fps = 24.0
        total_frames = int(cap.get(cv2.CAP_PROP_FRAME_COUNT) or 0)
        est_sec = probe_dur if probe_dur > 0 else (int(total_frames / fps) if total_frames > 0 else 10)

        target_secs = [1, 3, 5]
        if est_sec > 10:
            target_secs.append(max(2, est_sec // 5))

        best_frame = None
        best_luma = -1.0

        for sec in target_secs:
            frame_idx = int(sec * fps)
            if total_frames > 0 and frame_idx >= total_frames:
                frame_idx = max(0, total_frames // 2)
            cap.set(cv2.CAP_PROP_POS_FRAMES, frame_idx)
            ok, frame = cap.read()
            if not ok or frame is None or getattr(frame, "size", 0) == 0:
                continue

            # Compute brightness / contrast so we skip near-black frames if possible
            try:
                gray = cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY)
                mean_luma = float(gray.mean())
            except Exception:
                mean_luma = 50.0

            if mean_luma > best_luma:
                best_luma = mean_luma
                best_frame = frame

            if mean_luma >= 22.0:
                break

        cap.release()

        if best_frame is None:
            return False

        # Resize within 320x320 keeping aspect ratio
        fh, fw = best_frame.shape[:2]
        if fw > 0 and fh > 0:
            scale = min(320.0 / fw, 320.0 / fh, 1.0)
            nw = max(16, int(round(fw * scale)))
            nh = max(16, int(round(fh * scale)))
            if (nw, nh) != (fw, fh):
                best_frame = cv2.resize(best_frame, (nw, nh), interpolation=cv2.INTER_AREA)

        # Save JPEG under ~195 KB
        for q in (85, 70, 55, 40):
            ok_enc, buf = cv2.imencode(".jpg", best_frame, [int(cv2.IMWRITE_JPEG_QUALITY), q])
            if ok_enc and buf is not None:
                raw_bytes = buf.tobytes()
                if 0 < len(raw_bytes) <= 195 * 1024:
                    with open(thumb_path, "wb") as f:
                        f.write(raw_bytes)
                    return True
    except Exception:
        pass
    return False


def _write_basic_jpeg(path: str, width: int = 160, height: int = 90) -> str | None:
    """Writes a valid baseline JPEG without external dependencies."""
    import struct as _struct

    try:
        def marker(code: int, payload: bytes) -> bytes:
            return b"\xff" + bytes([code]) + _struct.pack(">H", len(payload) + 2) + payload

        w = max(16, ((width + 15) // 16) * 16)
        h = max(16, ((height + 15) // 16) * 16)

        qt = bytes([16] * 64)
        soi = b"\xff\xd8"
        app0 = marker(0xE0, b"JFIF\x00\x01\x01\x00\x00\x01\x00\x01\x00\x00")
        dqt0 = marker(0xDB, b"\x00" + qt)
        dqt1 = marker(0xDB, b"\x01" + qt)
        sof0 = marker(
            0xC0,
            b"\x08"
            + _struct.pack(">HH", h, w)
            + b"\x03"
            + b"\x01\x22\x00"
            + b"\x02\x11\x01"
            + b"\x03\x11\x01",
        )

        dc_luma_bits = bytes([0, 1, 5, 1, 1, 1, 1, 1, 1, 0, 0, 0, 0, 0, 0, 0])
        dc_luma_vals = bytes(range(12))
        dc_chroma_bits = bytes([0, 3, 1, 1, 1, 1, 1, 1, 1, 1, 1, 0, 0, 0, 0, 0])
        dc_chroma_vals = bytes(range(12))
        ac_luma_bits = bytes([0, 2, 1, 3, 3, 2, 4, 3, 5, 5, 4, 4, 0, 0, 1, 0x7D])
        ac_luma_vals = bytes([
            0x01, 0x02, 0x03, 0x00, 0x04, 0x11, 0x05, 0x12, 0x21, 0x31, 0x41, 0x06, 0x13, 0x51, 0x61, 0x07,
            0x22, 0x71, 0x14, 0x32, 0x81, 0x91, 0xA1, 0x08, 0x23, 0x42, 0xB1, 0xC1, 0x15, 0x52, 0xD1, 0xF0,
            0x24, 0x33, 0x62, 0x72, 0x82, 0x09, 0x0A, 0x16, 0x17, 0x18, 0x19, 0x1A, 0x25, 0x26, 0x27, 0x28,
            0x29, 0x2A, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x3A, 0x43, 0x44, 0x45, 0x46, 0x47, 0x48, 0x49,
            0x4A, 0x53, 0x54, 0x55, 0x56, 0x57, 0x58, 0x59, 0x5A, 0x63, 0x64, 0x65, 0x66, 0x67, 0x68, 0x69,
            0x6A, 0x73, 0x74, 0x75, 0x76, 0x77, 0x78, 0x79, 0x7A, 0x83, 0x84, 0x85, 0x86, 0x87, 0x88, 0x89,
            0x8A, 0x92, 0x93, 0x94, 0x95, 0x96, 0x97, 0x98, 0x99, 0x9A, 0xA2, 0xA3, 0xA4, 0xA5, 0xA6, 0xA7,
            0xA8, 0xA9, 0xAA, 0xB2, 0xB3, 0xB4, 0xB5, 0xB6, 0xB7, 0xB8, 0xB9, 0xBA, 0xC2, 0xC3, 0xC4, 0xC5,
            0xC6, 0xC7, 0xC8, 0xC9, 0xCA, 0xD2, 0xD3, 0xD4, 0xD5, 0xD6, 0xD7, 0xD8, 0xD9, 0xDA, 0xE1, 0xE2,
            0xE3, 0xE4, 0xE5, 0xE6, 0xE7, 0xE8, 0xE9, 0xEA, 0xF1, 0xF2, 0xF3, 0xF4, 0xF5, 0xF6, 0xF7, 0xF8,
            0xF9, 0xFA,
        ])
        ac_chroma_bits = ac_luma_bits
        ac_chroma_vals = ac_luma_vals

        dht = (
            marker(0xC4, b"\x00" + dc_luma_bits + dc_luma_vals)
            + marker(0xC4, b"\x01" + dc_chroma_bits + dc_chroma_vals)
            + marker(0xC4, b"\x10" + ac_luma_bits + ac_luma_vals)
            + marker(0xC4, b"\x11" + ac_chroma_bits + ac_chroma_vals)
        )
        sos = marker(0xDA, b"\x03\x01\x00\x02\x11\x03\x11\x00\x3f\x00")

        bit_acc = 0
        bit_cnt = 0
        out_bytes = bytearray()

        def push_bits(val: int, nbits: int) -> None:
            nonlocal bit_acc, bit_cnt
            for i in range(nbits - 1, -1, -1):
                bit_acc = (bit_acc << 1) | ((val >> i) & 1)
                bit_cnt += 1
                if bit_cnt == 8:
                    out_bytes.append(bit_acc)
                    if bit_acc == 0xFF:
                        out_bytes.append(0x00)
                    bit_acc = 0
                    bit_cnt = 0

        mcu_cols = w // 16
        mcu_rows = h // 16
        for _ in range(mcu_rows * mcu_cols):
            for _ in range(4):
                push_bits(0b00, 2)
                push_bits(0b1010, 4)
            for _ in range(2):
                push_bits(0b00, 2)
                push_bits(0b1010, 4)

        if bit_cnt > 0:
            bit_acc = (bit_acc << (8 - bit_cnt)) | ((1 << (8 - bit_cnt)) - 1)
            out_bytes.append(bit_acc)
            if bit_acc == 0xFF:
                out_bytes.append(0x00)

        eoi = b"\xff\xd9"
        with open(path, "wb") as f:
            f.write(soi + app0 + dqt0 + dqt1 + sof0 + dht + sos + bytes(out_bytes) + eoi)

        if os.path.exists(path) and os.path.getsize(path) > 0:
            return path
    except Exception:
        pass
    return None


def _make_card_thumbnail(thumb_path: str, title: str, size_label: str) -> str | None:
    """Generates a 320x180 JPEG preview card so Telegram always shows a thumbnail."""
    try:
        from PIL import Image, ImageDraw

        w, h = 320, 180
        img = Image.new("RGB", (w, h), (22, 27, 46))
        draw = ImageDraw.Draw(img)

        # Teal-and-warm accent stripes
        for x in range(w):
            t = x / max(w - 1, 1)
            r = int(20 + t * 210)
            g = int(140 - t * 65)
            b = int(175 - t * 115)
            draw.line([(x, 0), (x, 6)], fill=(r, g, b))

        # Play triangle badge in center-top
        cx, cy = w // 2, 66
        draw.ellipse([cx - 24, cy - 24, cx + 24, cy + 24], fill=(35, 165, 195))
        draw.polygon([(cx - 8, cy - 11), (cx - 8, cy + 11), (cx + 12, cy)], fill=(255, 255, 255))

        clean_title = (title or "Video").strip()
        if len(clean_title) > 34:
            clean_title = clean_title[:31] + "..."

        draw.text((16, 104), clean_title, fill=(245, 248, 255))
        if size_label:
            draw.text((16, 132), f"📦 {size_label}", fill=(255, 185, 90))

        img.save(thumb_path, format="JPEG", quality=85)
        if os.path.exists(thumb_path) and os.path.getsize(thumb_path) > 0:
            return thumb_path
    except Exception:
        pass
    return _write_basic_jpeg(thumb_path)


def _capture_manual_frame(file_path: str, thumb_path: str, probe_dur: int) -> bool:
    """Manually captures a video frame via ffmpeg or OpenCV across multiple timestamps/frames."""
    ffmpeg_bin = shutil.which("ffmpeg")
    if ffmpeg_bin:
        import subprocess
        for seek in ("00:00:01", "00:00:03", "00:00:05", "00:00:10", "00:00:00"):
            for args in (
                [
                    ffmpeg_bin, "-y", "-ss", seek, "-i", file_path,
                    "-frames:v", "1", "-vf", "scale=320:-2:force_original_aspect_ratio=decrease",
                    "-q:v", "5", thumb_path,
                ],
                [
                    ffmpeg_bin, "-y", "-i", file_path, "-ss", seek,
                    "-frames:v", "1", "-vf", "scale=320:-2:force_original_aspect_ratio=decrease",
                    "-q:v", "5", thumb_path,
                ],
            ):
                try:
                    res = subprocess.run(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=20)
                    if res.returncode == 0 and os.path.exists(thumb_path) and 0 < os.path.getsize(thumb_path) <= 195 * 1024:
                        return True
                except Exception:
                    pass

    if _extract_frame_via_opencv(file_path, thumb_path, probe_dur):
        return True

    try:
        import cv2
        cap = cv2.VideoCapture(file_path)
        if cap.isOpened():
            for idx in (0, 15, 30, 60, 120, 240):
                cap.set(cv2.CAP_PROP_POS_FRAMES, idx)
                ok, frame = cap.read()
                if ok and frame is not None and getattr(frame, "size", 0) > 0:
                    fh, fw = frame.shape[:2]
                    if fw > 0 and fh > 0:
                        scale = min(320.0 / fw, 320.0 / fh, 1.0)
                        nw = max(16, int(round(fw * scale)))
                        nh = max(16, int(round(fh * scale)))
                        if (nw, nh) != (fw, fh):
                            frame = cv2.resize(frame, (nw, nh), interpolation=cv2.INTER_AREA)
                    ok_enc, buf = cv2.imencode(".jpg", frame, [int(cv2.IMWRITE_JPEG_QUALITY), 75])
                    if ok_enc and buf is not None and 0 < len(buf.tobytes()) <= 195 * 1024:
                        with open(thumb_path, "wb") as f:
                            f.write(buf.tobytes())
                        cap.release()
                        return True
            cap.release()
    except Exception:
        pass
    return False


def _build_video_thumbnail(file_path: str, tmp_dir: str, title: str = "", size_label: str = "") -> tuple[str | None, int, int, int]:
    """
    Manually captures a video frame via ffmpeg/OpenCV and always falls back to
    a generated JPEG preview card so every video or chunk has a thumbnail.
    """
    os.makedirs(tmp_dir, exist_ok=True)
    duration, width, height = _probe_video_meta(file_path)
    thumb_path = os.path.join(tmp_dir, "thumb.jpg")

    if _capture_manual_frame(file_path, thumb_path, duration):
        return thumb_path, duration, width, height

    generated = _make_card_thumbnail(thumb_path, title, size_label)
    if not generated:
        generated = _write_basic_jpeg(thumb_path, 320, 180)
    return generated, duration, width, height


async def _download_remote_thumb(thumb_url: str, dest_path: str) -> str | None:
    if not thumb_url or not (thumb_url.startswith("http://") or thumb_url.startswith("https://")):
        return None
    try:
        client = await get_http_client()
        res = await client.get(thumb_url, follow_redirects=True, timeout=20.0)
        res.raise_for_status()
        content = res.content or b""
        if len(content) < 64:
            return None
        raw_path = dest_path + ".raw"
        with open(raw_path, "wb") as f:
            f.write(content)
        # Telegram requires thumbnails to be JPEG under 200 KB and <= 320x320.
        # Only return a file if it is genuinely converted to JPEG via PIL or starts with JPEG SOI (0xFFD8).
        converted = False
        try:
            from PIL import Image
            with Image.open(raw_path) as im:
                rgb = im.convert("RGB")
                rgb.thumbnail((320, 320))
                for q in (85, 70, 55, 40):
                    rgb.save(dest_path, format="JPEG", quality=q, optimize=True)
                    if os.path.exists(dest_path) and 0 < os.path.getsize(dest_path) <= 195 * 1024:
                        converted = True
                        break
        except Exception:
            converted = False
        finally:
            try:
                if os.path.exists(raw_path):
                    os.remove(raw_path)
            except Exception:
                pass
        if converted and os.path.exists(dest_path):
            return dest_path
        if content[:2] == b"\xff\xd8" and len(content) <= 195 * 1024:
            with open(dest_path, "wb") as f:
                f.write(content)
            return dest_path
    except Exception:
        pass
    return None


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

def _can_stream_video(file_path: str) -> bool:
    """Checks whether a video file (especially a raw byte-range chunk) has a valid header/moov atom for streaming."""
    try:
        if not os.path.exists(file_path) or os.path.getsize(file_path) < 1024:
            return False
        ext = os.path.splitext(file_path)[1].lower()
        with open(file_path, "rb") as f:
            head = f.read(64)
        if ext in {".mp4", ".m4v", ".mov"}:
            # MP4/MOV typically has 'ftyp' or 'moov'/'mdat' box header; raw mid-file byte chunks often lack 'ftyp' at byte 4
            if b"ftyp" not in head[:24] and b"moov" not in head[:32]:
                return False
        dur, w, h = _probe_video_meta(file_path)
        if ext in {".mp4", ".m4v", ".mov"} and dur <= 0 and (w <= 0 or h <= 0):
            return False
        return True
    except Exception:
        return False


def _prepare_streamable_video(file_path: str, tmp_dir: str) -> tuple[str, bool]:
    """
    Returns (path_to_send, is_streamable_video).
    If a video or chunk is already streamable, returns (file_path, True).
    If ffmpeg is available, attempts faststream remux (-c copy + faststart).
    If a raw byte-range chunk cannot be stream-played in Telegram's player, returns (file_path, False)
    so it uploads cleanly as a downloadable file part instead of failing with 'App was unable to play this video'.
    """
    if _can_stream_video(file_path):
        return file_path, True

    ffmpeg_bin = shutil.which("ffmpeg")
    if ffmpeg_bin and tmp_dir:
        import subprocess
        os.makedirs(tmp_dir, exist_ok=True)
        remux_path = os.path.join(tmp_dir, "streamable_" + os.path.basename(file_path))
        try:
            res = subprocess.run(
                [
                    ffmpeg_bin, "-y", "-i", file_path,
                    "-c", "copy", "-movflags", "+faststart",
                    remux_path,
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=30,
            )
            if res.returncode == 0 and os.path.exists(remux_path) and os.path.getsize(remux_path) > 1024:
                if _can_stream_video(remux_path):
                    return remux_path, True
        except Exception:
            pass
        try:
            if os.path.exists(remux_path):
                os.remove(remux_path)
        except Exception:
            pass

    return file_path, False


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
    streamable_ok = True
    if raw_kind == "video":
        file_path, streamable_ok = await asyncio.to_thread(_prepare_streamable_video, file_path, eff_tmp_dir)
        total_size = os.path.getsize(file_path)
    kind = "video" if (raw_kind == "video" and streamable_ok) else ("document" if raw_kind == "video" else raw_kind)
    target_chat_id = _resolve_group_chat_id(chat_id) if raw_kind == "video" else chat_id
    title = ((meta or {}).get("title") or _friendly_title(file_path, source_url)).strip()[:120]
    endpoint = "sendVideo" if kind == "video" else ("sendAudio" if kind == "audio" else "sendDocument")
    field_name = "video" if kind == "video" else ("audio" if kind == "audio" else "document")

    thumb_path, duration, width, height = (None, 0, 0, 0)
    if raw_kind == "video" and eff_tmp_dir:
        os.makedirs(eff_tmp_dir, exist_ok=True)
        pre_thumb = os.path.join(eff_tmp_dir, "thumb.jpg")
        if os.path.exists(pre_thumb) and 0 < os.path.getsize(pre_thumb) <= 195 * 1024:
            thumb_path = pre_thumb
        if not thumb_path:
            remote_thumb = os.path.join(eff_tmp_dir, "remote_thumb.jpg")
            thumb_path = await _download_remote_thumb(str((meta or {}).get("thumbnail") or ""), remote_thumb)
        if not thumb_path:
            thumb_path, duration, width, height = await asyncio.to_thread(_build_video_thumbnail, file_path, eff_tmp_dir, title, fmt_bytes(total_size))
        else:
            p_dur, p_w, p_h = await asyncio.to_thread(_probe_video_meta, file_path)
            duration = p_dur or int((meta or {}).get("duration") or 0)
            width = p_w or int((meta or {}).get("width") or 0)
            height = p_h or int((meta or {}).get("height") or 0)
        if not thumb_path or not os.path.exists(thumb_path) or os.path.getsize(thumb_path) == 0:
            thumb_path = await asyncio.to_thread(_make_card_thumbnail, os.path.join(eff_tmp_dir, "fallback_thumb.jpg"), title, fmt_bytes(total_size))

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
        files_payload: dict = {field_name: (f"{title}{os.path.splitext(file_path)[1] or '.mp4'}", reader)}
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
    streamable_ok = True
    if raw_kind == "video":
        file_path, streamable_ok = await asyncio.to_thread(_prepare_streamable_video, file_path, eff_tmp_dir)
        total_size = os.path.getsize(file_path)
    kind = "video" if (raw_kind == "video" and streamable_ok) else ("document" if raw_kind == "video" else raw_kind)
    title = ((meta or {}).get("title") or _friendly_title(file_path, source_url)).strip()[:120]
    safe_file_stem = _friendly_title(file_path, source_url)
    out_name = f"{safe_file_stem}{os.path.splitext(file_path)[1] or '.mp4'}"
    start_time = time.monotonic()
    last_ui_update = 0.0

    thumb_path, duration, width, height = (None, 0, 0, 0)
    if raw_kind == "video" and eff_tmp_dir:
        os.makedirs(eff_tmp_dir, exist_ok=True)
        pre_thumb = os.path.join(eff_tmp_dir, "thumb.jpg")
        if os.path.exists(pre_thumb) and 0 < os.path.getsize(pre_thumb) <= 195 * 1024:
            thumb_path = pre_thumb
        if not thumb_path:
            remote_thumb = os.path.join(eff_tmp_dir, "remote_thumb.jpg")
            thumb_path = await _download_remote_thumb(str((meta or {}).get("thumbnail") or ""), remote_thumb)
        if not thumb_path:
            thumb_path, duration, width, height = await asyncio.to_thread(_build_video_thumbnail, file_path, eff_tmp_dir, title, fmt_bytes(total_size))
        else:
            p_dur, p_w, p_h = await asyncio.to_thread(_probe_video_meta, file_path)
            duration = p_dur or int((meta or {}).get("duration") or 0)
            width = p_w or int((meta or {}).get("width") or 0)
            height = p_h or int((meta or {}).get("height") or 0)
        if not thumb_path or not os.path.exists(thumb_path) or os.path.getsize(thumb_path) == 0:
            thumb_path = await asyncio.to_thread(_make_card_thumbnail, os.path.join(eff_tmp_dir, "fallback_thumb.jpg"), title, fmt_bytes(total_size))

    async def on_progress(current: int, total: int) -> None:
        nonlocal last_ui_update
        if tracker.is_cancelled():
            raise JobCancelled()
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

            await asyncio.shield(_send_streamable())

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


def get_filename(url: str) -> str:
    return os.path.basename(urlparse(url).path) or "file.bin"


def missing_vars() -> list[str]:
    missing = []
    if not API_ID:
        missing.append("TELEGRAM_API")
    if not API_HASH:
        missing.append("TELEGRAM_HASH")
    if not BOT_TOKEN:
        missing.append("BOT_TOKEN")
    if not USER_SESSION_STRING:
        missing.append("USER_SESSION_STRING")
    if not OWNER_ID:
        missing.append("OWNER_ID")
    return missing


LARGE_FILE_THRESHOLD_BYTES = 300 * 1024 * 1024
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
            await asyncio.to_thread(_build_video_thumbnail, part_path, part_thumb_dir, part_title, fmt_bytes(fsize))
            await send_document_smart(
                chat_id,
                part_path,
                tracker,
                tmp_dir=part_thumb_dir,
                source_url=url,
                meta={"title": part_title, "webpage_url": webpage_url or url},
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

    dl_opts = dict(base_opts)
    dl_opts.update({
        "outtmpl": os.path.join(tmp_dir, "%(title).80s.%(ext)s"),
        "format": chosen_fmt,
        "progress_hooks": [hook],
    })
    with yt_dlp.YoutubeDL(dl_opts) as ydl:
        dl_info = ydl.extract_info(url, download=True)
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


from pathlib import PurePosixPath
from urllib.parse import urljoin, urlunparse
from bs4 import BeautifulSoup

from pathlib import PurePosixPath
from urllib.parse import urlparse, urljoin, urlunparse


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
        except Exception:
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
        except Exception:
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
        items = await resolve_bunkr_url(url)
        if tracker.is_cancelled():
            raise JobCancelled()
        if not items:
            raise RuntimeError(
                "Could not resolve a Bunkr download link (no jsCDN/file_id found or signing API returned empty)."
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
                remote_bytes, supports_ranges = await _probe_remote_file(media_url, dl_headers)
                if remote_bytes > LARGE_FILE_THRESHOLD_BYTES and supports_ranges:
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
                            if chunk:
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
    except JobCancelled:
        await tracker.edit("⛔ Cancelled.", reply_markup={"inline_keyboard": []}, force=True)
    except Exception as e:
        import traceback
        tb_tail = "".join(traceback.format_exc().splitlines()[-3:])[:350]
        await tracker.edit(f"❌ Error: {e}\n{tb_tail}", reply_markup={"inline_keyboard": []}, force=True)
    finally:
        ACTIVE_JOBS.pop(job_id, None)
        shutil.rmtree(tmp_dir, ignore_errors=True)


async def _process_webhook(request: Request):
    data = await request.json()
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

    if text == "/start":
        await send_status_msg(chat_id, "Bot ready. Send a link or /unzip <zip_url>.")
        return {"ok": True}

    if text.startswith("/unzip"):
        parts = text.split(maxsplit=1)
        target_url = parts[1].strip() if len(parts) > 1 else ""
        if not (target_url.startswith("http://") or target_url.startswith("https://")):
            await send_status_msg(chat_id, "Usage: /unzip <https://example.com/file.zip>")
            return {"ok": True}
        await handle_unzip_url(chat_id, target_url)
        return {"ok": True}

    if text.startswith("http://") or text.startswith("https://"):
        if _is_zip_url(text):
            await handle_unzip_url(chat_id, text)
        elif _is_bunkr_url(text):
            await handle_bunkr_url(chat_id, text)
        else:
            await handle_url(chat_id, text, format_spec=ANY_AVAILABLE_FORMAT)
        return {"ok": True}

    if chat_id > 0:
        await send_status_msg(chat_id, "Send /start or a link.")
    return {"ok": True}


@app.get("/")
@app.get("/api/index")
def root():
    return {"working": True, "missing_vars": missing_vars()}


@app.post("/")
@app.post("/api/index")
async def webhook(request: Request):
    return await _process_webhook(request)


@app.api_route("/{full_path:path}", methods=["GET", "POST"])
async def catch_all(full_path: str, request: Request):
    if request.method == "POST":
        return await _process_webhook(request)
    return {"working": True, "path": full_path, "missing_vars": missing_vars()}
