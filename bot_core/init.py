from .config_and_ui import (
    ACTIVE_JOBS,
    ANY_AVAILABLE_FORMAT,
    BOT_API_LIMIT_BYTES,
    FALLBACK_FORMATS,
    JobCancelled,
    PLAYER_CLIENT_ATTEMPTS,
    ProgressTracker,
    YTDLP_PROXY,
    answer_callback,
    cancel_keyboard,
    fmt_bytes,
    get_filename,
    get_http_client,
    has_active_job_for_url,
    mark_update_seen,
    missing_vars,
    send_status_msg,
    write_cookies_file,
)
from .space_scheduler import (
    LARGE_TASK_THRESHOLD_BYTES,
    SMALL_TASK_ASSUMED_BYTES,
    TASK_SCHEDULER,
)
from .downloaders import (
    LARGE_FILE_THRESHOLD_BYTES,
    _cleanup_stale_temp_dirs,
    _download_byte_range,
    _probe_remote_file,
    _run_chunked_large_download,
    download_direct,
    handle_large_direct_url,
    handle_url,
)
from .bunkr_handler import (
    _is_bunkr_url,
    handle_bunkr_url,
    resolve_bunkr_url,
)
from .yt_downloader import (
    handle_youtube_url,
    is_youtube_url,
)


def _is_zip_url(url: str) -> bool:
    try:
        from urllib.parse import urlparse
        path = (urlparse(url).path or "").lower()
        return path.endswith(".zip")
    except Exception:
        return False


async def handle_unzip_url(chat_id: int, url: str) -> None:
    await handle_url(chat_id, url, format_spec=ANY_AVAILABLE_FORMAT)
