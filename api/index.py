import os
import tempfile
from urllib.parse import urlparse
import httpx
from fastapi import FastAPI, Request
from pyrofork import Client

app = FastAPI()

API_ID = int(os.environ["TELEGRAM_API"])
API_HASH = os.environ["TELEGRAM_HASH"]
BOT_TOKEN = os.environ["BOT_TOKEN"]
USER_SESSION_STRING = os.environ["USER_SESSION_STRING"]
OWNER_ID = int(os.environ["OWNER_ID"])

BOT_API_URL = f"https://api.telegram.org/bot{BOT_TOKEN}"


async def notify_bot(chat_id: int, text: str) -> None:
    async with httpx.AsyncClient(timeout=15) as client:
        await client.post(
            f"{BOT_API_URL}/sendMessage",
            json={"chat_id": chat_id, "text": text},
        )


def filename_from_url(url: str) -> str:
    name = os.path.basename(urlparse(url).path)
    return name if name else "download.bin"


async def download_url_to_file(url: str, dest_path: str) -> None:
    async with httpx.AsyncClient(timeout=240, follow_redirects=True) as client:
        async with client.stream("GET", url) as resp:
            resp.raise_for_status()
            with open(dest_path, "wb") as f:
                async for chunk in resp.aiter_bytes(chunk_size=1024 * 1024):
                    if chunk:
                        f.write(chunk)


@app.post("/api/index")
async def webhook(request: Request):
    payload = await request.json()
    msg = payload.get("message") or payload.get("edited_message")
    if not msg:
        return {"ok": True}

    chat_id = msg["chat"]["id"]
    user_id = msg.get("from", {}).get("id")
    text = (msg.get("text") or "").strip()

    if user_id != OWNER_ID:
        return {"ok": True}

    if text == "/start":
        await notify_bot(chat_id, "Send a direct http(s) URL to download and upload via user session.")
        return {"ok": True}

    if not text.startswith(("http://", "https://")):
        await notify_bot(chat_id, "Send a valid direct URL starting with http:// or https://.")
        return {"ok": True}

    await notify_bot(chat_id, "Downloading URL to temporary storage...")
    tmp_dir = tempfile.mkdtemp(prefix="url_ul_")
    file_path = os.path.join(tmp_dir, filename_from_url(text))

    user_client = Client(
        name="vercel_user_session",
        api_id=API_ID,
        api_hash=API_HASH,
        session_string=USER_SESSION_STRING,
        in_memory=True,
    )

    try:
        await download_url_to_file(text, file_path)
        await notify_bot(chat_id, "Download finished. Uploading to Telegram...")

        async with user_client:
            await user_client.send_document(
                chat_id=chat_id,
                document=file_path,
                caption=filename_from_url(text),
            )

        await notify_bot(chat_id, "Upload complete.")
    except Exception as exc:
        await notify_bot(chat_id, f"Failed: {type(exc).__name__}: {exc}")
    finally:
        if os.path.exists(file_path):
            os.remove(file_path)
        if os.path.exists(tmp_dir):
            os.rmdir(tmp_dir)

    return {"ok": True}
