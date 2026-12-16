import importlib

def _safe_import(mod_name: str, attr_name: str, default=None):
    try:
        mod = importlib.import_module(mod_name, package=__package__)
        return getattr(mod, attr_name, default)
    except Exception:
        return default

ACTIVE_JOBS = _safe_import(".config_and_ui", "ACTIVE_JOBS", {})
ANY_AVAILABLE_FORMAT = _safe_import(".config_and_ui", "ANY_AVAILABLE_FORMAT", "bv*+ba/b")
BOT_API_LIMIT_BYTES = _safe_import(".config_and_ui", "BOT_API_LIMIT_BYTES", 50 * 1024 * 1024)
FALLBACK_FORMATS = _safe_import(".config_and_ui", "FALLBACK_FORMATS", ["bv*+ba/b", "best", "worst"])
JobCancelled = _safe_import(".config_and_ui", "JobCancelled", Exception)
PLAYER_CLIENT_ATTEMPTS = _safe_import(".config_and_ui", "PLAYER_CLIENT_ATTEMPTS", [None])
ProgressTracker = _safe_import(".config_and_ui", "ProgressTracker")
YTDLP_PROXY = _safe_import(".config_and_ui", "YTDLP_PROXY", "")
answer_callback = _safe_import(".config_and_ui", "answer_callback")
cancel_keyboard = _safe_import(".config_and_ui", "cancel_keyboard")
fmt_bytes = _safe_import(".config_and_ui", "fmt_bytes", lambda n: f"{n} B")
get_filename = _safe_import(".config_and_ui", "get_filename", lambda u: "file.mp4")
get_http_client = _safe_import(".config_and_ui", "get_http_client")
has_active_job_for_url = _safe_import(".config_and_ui", "has_active_job_for_url", lambda c, u: False)
mark_update_seen = _safe_import(".config_and_ui", "mark_update_seen", lambda uid: False)
missing_vars = _safe_import(".config_and_ui", "missing_vars", lambda: [])
send_status_msg = _safe_import(".config_and_ui", "send_status_msg")
write_cookies_file = _safe_import(".config_and_ui", "write_cookies_file", lambda d: None)

LARGE_TASK_THRESHOLD_BYTES = _safe_import(".space_scheduler", "LARGE_TASK_THRESHOLD_BYTES", 200 * 1024 * 1024)
SMALL_TASK_ASSUMED_BYTES = _safe_import(".space_scheduler", "SMALL_TASK_ASSUMED_BYTES", 25 * 1024 * 1024)
TASK_SCHEDULER = _safe_import(".space_scheduler", "TASK_SCHEDULER")

LARGE_FILE_THRESHOLD_BYTES = _safe_import(".downloaders", "LARGE_FILE_THRESHOLD_BYTES", 200 * 1024 * 1024)
_cleanup_stale_temp_dirs = _safe_import(".downloaders", "_cleanup_stale_temp_dirs", lambda *a, **kw: None)
_download_byte_range = _safe_import(".downloaders", "_download_byte_range")
_probe_remote_file = _safe_import(".downloaders", "_probe_remote_file")
_run_chunked_large_download = _safe_import(".downloaders", "_run_chunked_large_download")
download_direct = _safe_import(".downloaders", "download_direct")
handle_large_direct_url = _safe_import(".downloaders", "handle_large_direct_url")
handle_url = _safe_import(".downloaders", "handle_url")

_is_bunkr_url = _safe_import(".bunkr_handler", "_is_bunkr_url", lambda u: False)
handle_bunkr_url = _safe_import(".bunkr_handler", "handle_bunkr_url")
resolve_bunkr_url = _safe_import(".bunkr_handler", "resolve_bunkr_url")

handle_youtube_url = _safe_import(".yt_downloader", "handle_youtube_url")
is_youtube_url = _safe_import(".yt_downloader", "is_youtube_url", lambda u: False)

_is_zip_url = _safe_import(".zip_handler", "_is_zip_url")
if _is_zip_url is None:
    def _is_zip_url(url: str) -> bool:
        try:
            from urllib.parse import urlparse
            return (urlparse(url).path or "").lower().endswith(".zip")
        except Exception:
            return False

handle_unzip_url = _safe_import(".zip_handler", "handle_unzip_url")
if handle_unzip_url is None:
    async def handle_unzip_url(chat_id: int, url: str) -> None:
        if handle_url is not None:
            await handle_url(chat_id, url, format_spec=ANY_AVAILABLE_FORMAT)
