import asyncio
import glob
import os
import shutil
import tempfile
from urllib.parse import urlparse

import httpx
from fastapi import FastAPI, Request

app = FastAPI()

API_ID = int((os.environ.get("TELEGRAM_API") or "0").strip() or "0")
API_HASH = (os.environ.get("TELEGRAM_HASH") or "").strip()
BOT_TOKEN = (os.environ.get("BOT_TOKEN") or "").strip()
USER_SESSION_STRING = (os.environ.get("USER_SESSION_STRING") or "").strip()
OWNER_ID = int((os.environ.get("OWNER_ID") or "0").strip() or "0")


async def send_msg(chat_id: int, text: str) -> None:
    if not BOT_TOKEN:
        return
    async with httpx.AsyncClient(timeout=20.0) as client:
        await client.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            json={"chat_id": chat_id, "text": text},
        )


def get_filename(url: str) -> str:
    name = os.path.basename(urlparse(url).path)
    return name or "file.bin"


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


async def download_direct(url: str, path: str) -> None:
    async with httpx.AsyncClient(follow_redirects=True, timeout=180.0) as client:
        async with client.stream("GET", url) as res:
            res.raise_for_status()
            with open(path, "wb") as f:
                async for chunk in res.aiter_bytes(chunk_size=1024 * 1024):
                    if chunk:
                        f.write(chunk)


def download_with_ytdlp(url: str, tmp_dir: str) -> str:
    import yt_dlp

    out_template = os.path.join(tmp_dir, "%(title).80s.%(ext)s")
    ydl_opts = {
        "outtmpl": out_template,
        "format": "best[ext=mp4]/best",
        "noplaylist": True,
        "quiet": True,
    }
    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(url, download=True)
        prepared = ydl.prepare_filename(info)
        if os.path.exists(prepared):
            return prepared
        files = glob.glob(os.path.join(tmp_dir, "*"))
        if not files:
            raise RuntimeError("yt-dlp downloaded no file")
        return max(files, key=os.path.getsize)


async def handle_url(chat_id: int, url: str) -> None:
    missing = missing_vars()
    if missing:
        await send_msg(chat_id, f"Missing vars: {', '.join(missing)}")
        return

    await send_msg(chat_id, "Downloading...")
    tmp_dir = tempfile.mkdtemp(prefix="shadow_")

    try:
        try:
            file_path = await asyncio.to_thread(download_with_ytdlp, url, tmp_dir)
        except Exception:
            file_path = os.path.join(tmp_dir, get_filename(url))
            await download_direct(url, file_path)

        await send_msg(chat_id, "Uploading via user session...")

        try:
            asyncio.get_running_loop()
        except RuntimeError:
            asyncio.set_event_loop(asyncio.new_event_loop())

        from pyrofork import Client

        async with Client(
            name="shadow_user",
            api_id=API_ID,
            api_hash=API_HASH,
            session_string=USER_SESSION_STRING,
            in_memory=True,
        ) as user:
            await user.send_document(
                chat_id=chat_id,
                document=file_path,
                caption=os.path.basename(file_path),
            )

        await send_msg(chat_id, "Done!")
    except Exception as e:
        await send_msg(chat_id, f"Error: {e}")
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


@app.get("/")
@app.get("/api/index")
def root():
    return {"working": True, "missing_vars": missing_vars()}


@app.post("/api/index")
async def webhook(request: Request):
    data = await request.json()
    msg = data.get("message") or data.get("edited_message")
    if not msg:
        return {"ok": True}

    chat_id = msg["chat"]["id"]
    user_id = (msg.get("from") or {}).get("id")
    text = (msg.get("text") or "").strip()

    if OWNER_ID and user_id != OWNER_ID:
        await send_msg(chat_id, "Not allowed.")
        return {"ok": True}

    if text == "/start":
        await send_msg(chat_id, "Bot ready. Send a link.")
        return {"ok": True}

    if text.startswith("http://") or text.startswith("https://"):
        await handle_url(chat_id, text)
        return {"ok": True}

    await send_msg(chat_id, "Send /start or a link.")
    return {"ok": True}
    
