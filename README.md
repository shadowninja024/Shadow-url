# Shadow URL Uploader Bot

> A modular Telegram media downloader and file transfer bot built with **FastAPI** and **Python**, designed for reliable downloads, batch link queuing, smart disk-space management, and streamable media uploads.

---

## Key Features

### YouTube Downloads (`bot_core/yt_downloader.py`)
* **Multi-Client & Format Fallback:** Cycles through player client profiles and format candidates (`best[ext=mp4]/best`, merged streams, `best`, `worst`) to handle format availability errors gracefully.
* **Cookie & Proxy Support:** Works with optional cookies (`write_cookies_file`) and proxy routing (`YTDLP_PROXY`).
* **Rich Metadata:** Preserves video title, thumbnail, duration, dimensions, and source URL for clean Telegram uploads.

### Bunkr File & Album Support (`bot_core/bunkr_handler.py`)
* **Single Files & Albums:** Resolves individual Bunkr file pages (`/f/...`) as well as multi-item album pages (`/a/...`).
* **Signing & HTML Fallback:** Extracts page variables (`jsCDN`) or `file_id` with signing API support, falling back to direct HTML media/download tags when needed.
* **Large-File & Range Streaming:** Handles large files and undisclosed byte lengths smoothly with progress updates and automatic temporary file cleanup.

### Direct Links, Batching & Archives (`bot_core/downloaders.py`, `bot_core/zip_handler.py`, `index.py`)
* **Multi-Link Batch Parsing:** Extracts multiple `http://` and `https://` URLs from a single message or forwarded text and dispatches them cleanly.
* **Remote Probing & Chunking:** Checks file size and `Range` support upfront, splitting large files into manageable parts so temporary storage stays clean.
* **ZIP Archive Support:** Supports `/unzip <zip_url>` and archive links.

### Space-Aware Scheduling & Live Controls (`bot_core/space_scheduler.py`, `bot_core/config_and_ui.py`, `bot_core/telegram_uploader.py`, `bot_core/media_preview.py`)
* **Space-Aware Queue (`SpaceAwareTaskScheduler`):** Monitors available `/tmp` disk space, reserved bytes, and active vs. queued tasks so parallel and sequential jobs do not exhaust disk space.
* **Live Progress & Cancel Button:** Shows real-time download/upload percentage, speed, and byte progress with an inline **Cancel** button (`cancel:<job_id>`).
* **Thumbnails & Streamable Uploads:** Uses `ffmpeg` (`media_preview.py`) to generate video thumbnails and uploads media with streamable metadata or user-session support for larger files.
* **Status & Utility Commands:** Supports `/start`, `/status`, `/queue`, and `/unzip <url>` (including `@bot_username` mentions in group chats).

---

## Project Structure

```text
.
├── index.py
└── bot_core/
    ├── __init__.py
    ├── bunkr_handler.py
    ├── config_and_ui.py
    ├── downloaders.py
    ├── media_preview.py
    ├── space_scheduler.py
    ├── telegram_uploader.py
    ├── yt_downloader.py
    └── zip_handler.py
```

---

## VPS Deployment Guide

Deploying on a Linux VPS (such as **Ubuntu 22.04 / 24.04**) gives you persistent service management, full control over `ffmpeg` and `yt-dlp`, and steady disk handling.

### 1. Install System Packages & `ffmpeg`

```bash
sudo apt update && sudo apt upgrade -y
sudo apt install -y python3 python3-pip python3-venv ffmpeg git
```

### 2. Clone the Repository & Set Up a Virtual Environment

```bash
git clone <your-repo-url> shadow-url
cd shadow-url
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install fastapi uvicorn httpx beautifulsoup4 yt-dlp
```

> **Note:** If your `config_and_ui.py` or `telegram_uploader.py` uses a user-session client (such as `pyrogram` or `telethon`) or additional helper libraries, install those inside `.venv` as well.

### 3. Configure Environment Variables

Create a restricted environment file at `/etc/shadow-url.env`:

```bash
sudo tee /etc/shadow-url.env > /dev/null << 'EOF'
BOT_TOKEN=your_telegram_bot_token
OWNER_ID=your_telegram_user_id

# Optional configuration values (as used by config_and_ui.py)
# YTDLP_PROXY=
# COOKIES_B64=
EOF
sudo chmod 600 /etc/shadow-url.env
```

### 4. Run as a `systemd` Service

Create `/etc/systemd/system/shadow-url.service` so the bot runs continuously in the background and restarts automatically on failure:

```bash
sudo tee /etc/systemd/system/shadow-url.service > /dev/null << 'EOF'
[Unit]
Description=Shadow URL Telegram Uploader Bot
After=network.target

[Service]
Type=simple
User=root
WorkingDirectory=/root/shadow-url
EnvironmentFile=/etc/shadow-url.env
ExecStart=/root/shadow-url/.venv/bin/uvicorn index:app --host 0.0.0.0 --port 8000
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
EOF

sudo systemctl daemon-reload
sudo systemctl enable --now shadow-url
sudo systemctl status shadow-url
```

### 5. Set Up HTTPS & Register the Telegram Webhook

Telegram requires an HTTPS endpoint for webhooks. Install **Nginx** and **Certbot** to expose port `8000` securely over your domain:

```bash
sudo apt install -y nginx certbot python3-certbot-nginx
```

Reverse-proxy your domain to `http://127.0.0.1:8000` in Nginx, issue an SSL certificate with `sudo certbot --nginx -d your-domain.com`, and point Telegram's webhook to your endpoint:

```bash
source /etc/shadow-url.env
curl -X POST "https://api.telegram.org/bot${BOT_TOKEN}/setWebhook" \
  -H "Content-Type: application/json" \
  -d '{"url": "https://your-domain.com/api/index"}'
```

### 6. Logs & Maintenance

* **Follow live logs:**
  ```bash
  sudo journalctl -u shadow-url -f
  ```
* **Update code, `yt-dlp`, and restart the service:**
  ```bash
  cd /root/shadow-url
  git pull
  source .venv/bin/activate
  pip install -U yt-dlp
  sudo systemctl restart shadow-url
  ```