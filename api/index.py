import asyncio
import os
import shutil
import tempfile
from urllib.parse import urlparse

import httpx
from fastapi import FastAPI, Request

try:
    asyncio.get_event_loop()
except RuntimeError:
    asyncio.set_event_loop(asyncio.new_event_loop())

from pyrofork import Client

app = FastAPI()

API_ID = int((os.environ.get("TELEGRAM_API") or "0").strip())
API_HASH = (os.environ.get("TELEGRAM_HASH") or "").strip()
BOT_TOKEN = (os.environ.get("BOT_TOKEN") or "").strip()
USER_SESSION_STRING = (os.environ.get("USER_SESSION_STRING") or "").strip()
OWNER_ID = int((os.environ.get("OWNER_ID") or "0").strip())

BOT_API_URL = f"https://api.telegram.org/bot{BOT_TOKEN}"


async def notify_bot(chat_id: int, text: str) -> None:
    if not BOT_TOKEN:
        return
    async with httpx.AsyncClient(timeout=20.0) as client:
        await client.post(
            f"{BOT_API_URL}/sendMessage",
            json={"chat_id": chat_id, "text": text},
        )


def filename_from_url(url: str) -> str:
    name = os.path.basename(urlparse(url).path)
    return name if name else "download.bin"


def missing_config() -> list[str]:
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


async def download_url_to_file(url: str, dest_path: str) -> None:
    async with httpx.AsyncClient(follow_redirects=True, timeout=180.0) as client:
        async with client.stream("GET", url) as response:
            response.raise_for_status()
            with open(dest_path, "wb") as f:
                async for chunk in response.aiter_bytes(chunk_size=1024 * 1024):
                    if chunk:
                        f.write(chunk)


async def process_url_upload(chat_id: int, url: str) -> None:
    missing = missing_config()
    if missing:
        await notify_bot(chat_id, f"Missing environment variables: {', '.join(missing)}")
        return

    await notify_bot(chat_id, f"Downloading:\n{url}")
    tmp_dir = tempfile.mkdtemp(prefix="shadow_url_")
    file_path = os.path.join(tmp_dir, filename_from_url(url))

    try:
        await download_url_to_file(url, file_path)
        await notify_bot(chat_id, "Downloaded. Uploading to Telegram...")

        user_client = Client(
            name="shadow_user_session",
            api_id=API_ID,
            api_hash=API_HASH,
            session_string=USER_SESSION_STRING,
            in_memory=True,
        )
        async with user_client:
            await user_client.send_document(
                chat_id=chat_id,
                document=file_path,
                caption=filename_from_url(url),
            )

        await notify_bot(chat_id, "Upload complete.")
    except Exception as exc:
        await notify_bot(chat_id, f"Error: {exc}")
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


@app.get("/")
@app.get("/api/index")
async def health():
    return {"ok": True, "service": "shadow-url", "missing_env": missing_config()}


