import os
import shutil
from urllib.parse import urlparse

from .config_and_ui import UPLOAD_GROUP_ID, get_http_client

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

        clean_title = (title or "Video").strip().encode("latin-1", "replace").decode("latin-1")
        if len(clean_title) > 34:
            clean_title = clean_title[:31] + "..."

        draw.text((16, 104), clean_title, fill=(245, 248, 255))
        if size_label:
            draw.text((16, 132), f"Size: {size_label}".encode("latin-1", "replace").decode("latin-1"), fill=(255, 185, 90))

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
    if width <= 0:
        width = 1280
    if height <= 0:
        height = 720
    if duration <= 0:
        duration = 1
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


# ---------------------------------------------------------------------------
# Remote (source URL) probing / frame grabbing.
# Raw byte-range chunks of a video (parts 2..N, and often part 1 when the moov atom is at the
# end of the file) are NOT decodable on their own, so a frame can't be taken from the chunk.
# Instead we read the frame (and the duration/size) straight from the source URL with OpenCV.
# ---------------------------------------------------------------------------
def _set_remote_capture_opts(headers: dict[str, str]) -> None:
    ua = (headers.get("User-Agent") or "Mozilla/5.0 (X11) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36")
    ua = ua.replace(";", "").replace("|", "")
    ref = (headers.get("Referer") or "").replace("|", "")
    opts = [f"user_agent;{ua}", "rw_timeout;20000000"]
    if ref:
        opts.append(f"headers;Referer: {ref}\r\n")
    os.environ["OPENCV_FFMPEG_CAPTURE_OPTIONS"] = "|".join(opts)


def _probe_remote_video_meta(url: str, headers: dict[str, str]) -> tuple[int, int, int]:
    """(duration_sec, width, height) of the whole source video, read over HTTP. (0,0,0) on failure."""
    try:
        import cv2
        _set_remote_capture_opts(headers)
        cap = cv2.VideoCapture(url, cv2.CAP_FFMPEG)
        if not cap.isOpened():
            return 0, 0, 0
        w = int(cap.get(cv2.CAP_PROP_FRAME_WIDTH) or 0)
        h = int(cap.get(cv2.CAP_PROP_FRAME_HEIGHT) or 0)
        fps = float(cap.get(cv2.CAP_PROP_FPS) or 0.0)
        frames = float(cap.get(cv2.CAP_PROP_FRAME_COUNT) or 0.0)
        cap.release()
        dur = int(frames / fps) if (fps > 0 and frames > 0) else 0
        return max(dur, 0), max(w, 0), max(h, 0)
    except Exception:
        return 0, 0, 0


def _extract_remote_frame(url: str, headers: dict[str, str], at_sec: float, thumb_path: str) -> bool:
    """Grabs a real (non-black) frame near `at_sec` from the source URL and writes a <=195KB JPEG."""
    try:
        import cv2
        _set_remote_capture_opts(headers)
        cap = cv2.VideoCapture(url, cv2.CAP_FFMPEG)
        if not cap.isOpened():
            return False
        best, best_luma = None, -1.0
        for off in (3.0, 12.0, 30.0):
            cap.set(cv2.CAP_PROP_POS_MSEC, max(0.0, (at_sec + off)) * 1000.0)
            ok, frame = cap.read()
            if not ok or frame is None or getattr(frame, "size", 0) == 0:
                continue
            try:
                luma = float(cv2.cvtColor(frame, cv2.COLOR_BGR2GRAY).mean())
            except Exception:
                luma = 50.0
            if luma > best_luma:
                best, best_luma = frame, luma
            if luma >= 22.0:
                break
        cap.release()
        if best is None:
            return False
        fh, fw = best.shape[:2]
        scale = min(320.0 / fw, 320.0 / fh, 1.0)
        if scale < 1.0:
            best = cv2.resize(best, (max(16, int(fw * scale)), max(16, int(fh * scale))), interpolation=cv2.INTER_AREA)
        for q in (85, 70, 55, 40):
            ok_enc, buf = cv2.imencode(".jpg", best, [int(cv2.IMWRITE_JPEG_QUALITY), q])
            if ok_enc and buf is not None and 0 < len(buf) <= 195 * 1024:
                with open(thumb_path, "wb") as f:
                    f.write(buf.tobytes())
                return True
    except Exception:
        pass
    return False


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
    Always keeps video chunks/files in video mode with a preview thumbnail so Telegram
    renders video previews consistently across parts.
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

    return file_path, True


def has_ffmpeg() -> bool:
    return shutil.which("ffmpeg") is not None
