#!/usr/bin/env python3
"""
Universal Downloader Bot v10
---------------------------
Send ONE link (post / reel / video / pin / tweet / profile). The bot finds the OWNER
and downloads ALL their videos and photos, sending them back while the download runs.

What's new in v10 (performance + resource handling)
  * Adaptive governor: live CPU/RAM monitor raises or lowers how many jobs run in parallel
  * Smart backpressure: downloads are paused (processes suspended) when too many unsent files
    pile up or disk space runs low, then resumed automatically
  * Parallel uploads (3 at a time) with a flood-aware pacer instead of one-by-one + sleep(1)
  * Oversize videos are re-encoded to fit Telegram's limit instead of being skipped,
    using the GPU encoder when one works (NVENC / QuickSync / AMF / VideoToolbox), CPU otherwise
  * Child processes run at lower priority so the bot stays responsive under load
  * aria2c multi-connection downloads when installed, scaled fragment concurrency,
    pooled HTTP connections (HTTP/2 when available), h264-preferred format sorting
  * /stats command: CPU, RAM, disk, GPU, encoder, active jobs, current parallel limit

What's new in v9
  * Auto-installs / updates yt-dlp and gallery-dl (fixes "No module named gallery_dl")
  * TikTok profiles: 3 fallback engines (yt-dlp via secUid -> gallery-dl -> tikwm API)
    (fixes "Unable to extract secondary user ID")
  * No download archive: duplicates are always downloaded again
  * Parallel engines for other platforms, parallel downloads inside the TikTok API engine
  * /clear removed (nothing to clear), BOT_TOKEN is read ONLY from the environment / .env

Setup:
    pip install -U "python-telegram-bot>=21" yt-dlp gallery-dl httpx python-dotenv
    (install ffmpeg too)
    put BOT_TOKEN=123456:ABC... in a .env file next to this script
    python UniversalDownloaderBot.py

Optional environment variables:
    ALLOWED_USERS     comma separated Telegram user IDs allowed to use the bot
    COOKIES_FILE      Netscape cookies.txt (needed for Instagram / Facebook / X, helps TikTok)
    TELEGRAM_API_URL  local Bot API server URL (raises upload limit 50MB -> 2GB)
    WORK_DIR          temp download folder (default: work)
    AUTO_UPDATE       1 (default) = update yt-dlp / gallery-dl on start, 0 = don't
    MAX_BACKLOG_MB    pause downloading while this many MB are waiting to be uploaded (default 1500)
    MIN_FREE_DISK_MB  pause downloading when free disk space drops below this (default 1000)
    USE_GPU           1 (default) = use a hardware video encoder if one works, 0 = CPU only
    COMPRESS_OVERSIZE 1 (default) = re-encode videos over the upload limit instead of skipping
    RAM_HIGH          RAM %% above which fewer parallel jobs run (default 88; raise it on low-RAM PCs)
    ENGINE_PATIENCE   seconds an engine may run with no progress before the next one starts (default 90)
"""
import asyncio
import importlib.util
import json
import logging
import math
import os
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import time
from collections import deque
from pathlib import Path
from urllib.parse import urljoin, urlparse

import httpx
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, InputMediaPhoto, Update
from telegram.error import RetryAfter, TelegramError
from telegram.ext import (Application, CallbackQueryHandler, CommandHandler,
                          ContextTypes, MessageHandler, filters)

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

psutil = None


def load_psutil():
    global psutil
    try:
        importlib.invalidate_caches()
        import psutil as _p
        psutil = _p
    except ImportError:
        psutil = None


load_psutil()

logging.basicConfig(format="%(asctime)s - %(levelname)s - %(message)s", level=logging.INFO)
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("downloader")

# ───────────────────────────── configuration ─────────────────────────────
#BOT_TOKEN = os.environ.get("BOT_TOKEN", "")
BOT_TOKEN = "8828984560:AAGU-uxxY3_bjCUehvdYm_3lKDK_zGRKL_I"

ALLOWED_USERS = {int(x) for x in os.environ.get("ALLOWED_USERS", "").replace(" ", "").split(",") if x}
COOKIES_FILE = os.environ.get("COOKIES_FILE", "")
LOCAL_API_URL = os.environ.get("TELEGRAM_API_URL", "").rstrip("/")
WORK_DIR = Path(os.environ.get("WORK_DIR", "work"))
AUTO_UPDATE = os.environ.get("AUTO_UPDATE", "1") != "0"
UPLOAD_LIMIT = (2000 if LOCAL_API_URL else 49) * 1024 * 1024
PHOTO_LIMIT = 10 * 1024 * 1024
CPU_COUNT = os.cpu_count() or 2
MB = 1024 * 1024
MAX_PARALLEL_JOBS = max(2, min(8, CPU_COUNT // 2))   # hard ceiling; the governor tunes below it
MIN_PARALLEL_JOBS = 1
UPLOAD_PARALLEL = 3                                  # simultaneous uploads per job
DL_PARALLEL = max(4, min(16, CPU_COUNT * 2))         # fragments / API downloads in parallel
MAX_BACKLOG_MB = int(os.environ.get("MAX_BACKLOG_MB", "1500"))
MIN_FREE_DISK_MB = int(os.environ.get("MIN_FREE_DISK_MB", "1000"))
CPU_HIGH, CPU_LOW = 88, 60
RAM_HIGH = int(os.environ.get("RAM_HIGH", "88"))         # lower the job limit above this RAM %
ENGINE_PATIENCE = int(os.environ.get("ENGINE_PATIENCE", "90"))  # seconds without progress before the next engine
USE_GPU = os.environ.get("USE_GPU", "1") != "0"
COMPRESS_OVERSIZE = os.environ.get("COMPRESS_OVERSIZE", "1") != "0"
HAS_FFMPEG = shutil.which("ffmpeg") is not None
HAS_ARIA2 = shutil.which("aria2c") is not None
HAS_NVSMI = shutil.which("nvidia-smi") is not None
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36")

IMG = {".jpg", ".jpeg", ".png", ".webp"}
VID = {".mp4", ".mov", ".m4v", ".webm", ".mkv"}
AUD = {".mp3", ".m4a", ".ogg", ".opus"}
SKIP_SUFFIX = {".part", ".ytdl", ".temp", ".tmp", ".json", ".txt", ".aria2", ".vtt", ".srt"}
PARTIAL_RE = re.compile(r"\.f\d+\.[A-Za-z0-9]+$|\.part$")
URL_RE = re.compile(r"https?://[^\s<>\"']+")
IMAGE_FILTER = "extension in ('jpg','jpeg','png','webp','gif','heic','bmp')"
TIKWM = "https://www.tikwm.com"

PLATFORMS = {
    "tiktok": ("tiktok.com",),
    "instagram": ("instagram.com",),
    "twitter": ("twitter.com", "x.com"),
    "youtube": ("youtube.com", "youtu.be"),
    "facebook": ("facebook.com", "fb.watch", "fb.com"),
    "pinterest": ("pinterest.com", "pin.it"),
    "reddit": ("reddit.com", "redd.it"),
}
ICONS = {"tiktok": "🎵", "instagram": "📸", "twitter": "🐦", "youtube": "▶️",
         "facebook": "📘", "pinterest": "📌", "reddit": "🤖", "other": "📁"}

# Engines per platform.
#  ytdlp = videos, gdl = photos+videos, gdl_img = photos only, tt_* = TikTok special engines
# FALLBACK platforms try engines one by one and stop at the first that produces files.
# All other platforms run their engines in parallel.
PLAN = {
    "tiktok": ["tt_ytdlp", "gdl", "tikwm"],
    "youtube": ["ytdlp"],
    "instagram": ["gdl"],
    "twitter": ["gdl"],
    "pinterest": ["gdl"],
    "reddit": ["gdl"],
    "facebook": ["ytdlp", "gdl_img"],
    "other": ["ytdlp", "gdl_img"],
}
FALLBACK = {"tiktok"}
SHORT_HOSTS = {"vm.tiktok.com", "vt.tiktok.com", "pin.it", "fb.watch", "t.co", "bit.ly", "redd.it"}
DEFAULTS = {"mode": "all", "quality": "720", "limit": 0}
CANCEL_KB = InlineKeyboardMarkup([[InlineKeyboardButton("⛔ Cancel", callback_data="cancel")]])


# ───────────────────────────── dependencies ─────────────────────────────
def ensure_modules():
    """Install yt-dlp / gallery-dl if missing, optionally update them."""
    pip = [sys.executable, "-m", "pip", "install", "-q", "-U"]
    missing = [pkg for mod, pkg in (("yt_dlp", "yt-dlp[default]"), ("gallery_dl", "gallery-dl"), ("psutil", "psutil"))
               if importlib.util.find_spec(mod) is None]
    if missing:
        print("📦 Installing missing packages:", ", ".join(missing))
        subprocess.call(pip + missing)
    elif AUTO_UPDATE:
        print("🔄 Updating yt-dlp and gallery-dl…")
        subprocess.call(pip + ["yt-dlp[default]", "gallery-dl"])
    if importlib.util.find_spec("curl_cffi") is None:
        subprocess.call(pip + ["curl_cffi"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    for mod in ("yt_dlp", "gallery_dl"):
        if importlib.util.find_spec(mod) is None:
            print(f"⚠️  {mod} could not be installed. Run: pip install -U yt-dlp gallery-dl")


def bootstrap_ffmpeg():
    """Make sure ffmpeg is reachable: PATH -> usual install folders -> bundled copy from pip."""
    global HAS_FFMPEG
    if not shutil.which("ffmpeg"):
        local = os.environ.get("LOCALAPPDATA", "")
        dirs = []
        if local:
            winget = Path(local) / "Microsoft" / "WinGet"
            dirs.append(winget / "Links")
            dirs += list((winget / "Packages").glob("*FFmpeg*/**/bin"))
        dirs += [Path(r"C:\ffmpeg\bin"), Path(r"C:\Program Files\ffmpeg\bin"),
                 Path(r"C:\ProgramData\chocolatey\bin")]
        for d in dirs:
            if (d / "ffmpeg.exe").exists() or (d / "ffmpeg").exists():
                os.environ["PATH"] = str(d) + os.pathsep + os.environ.get("PATH", "")
                print(f"✅ ffmpeg found in {d}")
                break
    if not shutil.which("ffmpeg"):
        print("📦 ffmpeg not found - fetching a bundled copy (imageio-ffmpeg)…")
        subprocess.call([sys.executable, "-m", "pip", "install", "-q", "imageio-ffmpeg"])
        try:
            importlib.invalidate_caches()
            import imageio_ffmpeg
            exe = Path(imageio_ffmpeg.get_ffmpeg_exe())
            bindir = Path("bin").resolve()
            bindir.mkdir(exist_ok=True)
            target = bindir / ("ffmpeg.exe" if os.name == "nt" else "ffmpeg")
            if not target.exists():
                shutil.copy2(exe, target)
            os.environ["PATH"] = str(bindir) + os.pathsep + os.environ.get("PATH", "")
        except Exception as e:
            print("⚠️  could not set up the bundled ffmpeg:", e)
    HAS_FFMPEG = shutil.which("ffmpeg") is not None


def have_impersonate() -> bool:
    return importlib.util.find_spec("curl_cffi") is not None


# ───────────────────────────── URL helpers ─────────────────────────────
def detect_platform(url: str) -> str:
    host = urlparse(url).netloc.lower()
    for name, domains in PLATFORMS.items():
        if any(host == d or host.endswith("." + d) for d in domains):
            return name
    return "other"


def path_parts(url: str) -> list:
    return [p for p in urlparse(url).path.split("/") if p]


def is_profile(url: str, platform: str) -> bool:
    parts = path_parts(url)
    if not parts:
        return False
    if platform == "tiktok":
        return len(parts) == 1 and parts[0].startswith("@")
    if platform == "instagram":
        return len(parts) == 1 and parts[0] not in {"p", "reel", "reels", "tv", "stories", "explore"}
    if platform == "twitter":
        return parts[0] not in {"i", "home", "search", "intent"} and (len(parts) == 1 or parts[1] == "media")
    if platform == "youtube":
        return (parts[0].startswith("@") and (len(parts) == 1 or parts[1] in {"videos", "shorts", "streams"})) \
            or parts[0] in {"channel", "c", "user"}
    if platform == "pinterest":
        return len(parts) <= 2 and parts[0] not in {"pin", "ideas", "search"}
    if platform == "reddit":
        return parts[0] in {"user", "u"}
    if platform == "facebook":
        return len(parts) == 1 and not parts[0].endswith(".php") and \
            parts[0] not in {"watch", "share", "photo", "reel", "story.php"}
    return False


def label_from_url(url: str) -> str:
    parts = path_parts(url)
    if parts:
        for p in parts:
            if p.startswith("@"):
                return p
        return "@" + (parts[1] if parts[0] in {"user", "u", "channel", "c"} and len(parts) > 1 else parts[0])
    return "owner"


async def expand(url: str) -> str:
    """Follow short links (vm.tiktok.com, pin.it, fb.watch ...)."""
    p = urlparse(url)
    host = p.netloc.lower()
    need = (host in SHORT_HOSTS or ("tiktok.com" in host and p.path.startswith("/t/"))
            or ("facebook.com" in host and "/share/" in p.path))
    if not need:
        return url
    try:
        async with httpx.AsyncClient(follow_redirects=True, timeout=20, headers={"User-Agent": UA}) as c:
            r = await c.get(url)
            return str(r.url)
    except Exception as e:
        log.warning("expand failed: %s", e)
        return url


def cookie_args(flag="--cookies") -> list:
    return [flag, COOKIES_FILE] if COOKIES_FILE and Path(COOKIES_FILE).exists() else []


def tt_username(url: str):
    m = re.search(r"/@([\w.\-]+)", urlparse(url).path)
    return m[1] if m else None


# ───────────────────────────── job + subprocess helpers ─────────────────────────────
# ───────────────────────────── resource manager ─────────────────────────────
class Resources:
    """Live CPU / RAM / GPU readings and the best working video encoder."""
    cpu = 0.0
    ram = 0.0
    gpu = None
    encoder = None
    encoder_kind = "none"


def disk_free_mb() -> int:
    try:
        return shutil.disk_usage(WORK_DIR if WORK_DIR.exists() else ".").free // MB
    except OSError:
        return 10 ** 9


def sample_resources():
    if psutil is None:
        return
    Resources.cpu = psutil.cpu_percent(interval=None)
    Resources.ram = psutil.virtual_memory().percent


def proc_kwargs() -> dict:
    """Run child tools at lower priority so the bot itself stays responsive."""
    if os.name == "nt":
        return {"creationflags": 0x00004000}  # BELOW_NORMAL_PRIORITY_CLASS
    return {"preexec_fn": lambda: os.nice(5)}


async def detect_encoder():
    """Find the fastest H.264 encoder that really works on this machine (test-encodes 0.2s)."""
    if not HAS_FFMPEG:
        return
    cands = []
    if USE_GPU:
        cands = [("h264_nvenc", "gpu-nvidia"), ("h264_qsv", "gpu-intel"),
                 ("h264_amf", "gpu-amd"), ("h264_videotoolbox", "gpu-apple")]
    cands.append(("libx264", "cpu"))
    for name, kind in cands:
        cmd = ["ffmpeg", "-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i",
               "color=c=black:s=256x256:d=0.2", "-pix_fmt", "yuv420p", "-c:v", name, "-f", "null", "-"]
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
            rc = await asyncio.wait_for(proc.wait(), 25)
        except Exception:
            continue
        if rc == 0:
            Resources.encoder, Resources.encoder_kind = name, kind
            return


async def poll_nvidia():
    out = await run_capture(["nvidia-smi", "--query-gpu=utilization.gpu",
                             "--format=csv,noheader,nounits"], 10)
    try:
        Resources.gpu = float(out.strip().splitlines()[0])
    except (ValueError, IndexError):
        pass


class AdaptiveLimiter:
    """Async context manager like a Semaphore, but its limit can change while running."""

    def __init__(self, low: int, high: int):
        self.low, self.high, self.limit, self.active = low, high, high, 0
        self._cond = asyncio.Condition()

    async def __aenter__(self):
        async with self._cond:
            await self._cond.wait_for(lambda: self.active < self.limit)
            self.active += 1

    async def __aexit__(self, *exc):
        async with self._cond:
            self.active -= 1
            self._cond.notify_all()

    async def set_limit(self, n: int):
        n = max(self.low, min(self.high, n))
        if n != self.limit:
            log.info("parallel job limit %d -> %d (cpu %.0f%% ram %.0f%%)",
                     self.limit, n, Resources.cpu, Resources.ram)
            async with self._cond:
                self.limit = n
                self._cond.notify_all()


async def resource_monitor(app):
    """Every 3s: sample the machine and raise/lower the number of parallel jobs."""
    limiter = app.bot_data["sem"]
    tick = 0
    while True:
        await asyncio.sleep(3)
        tick += 1
        try:
            sample_resources()
            if HAS_NVSMI and tick % 3 == 0:
                await poll_nvidia()
            if psutil is None:
                continue
            if Resources.cpu > CPU_HIGH or Resources.ram > RAM_HIGH:
                await limiter.set_limit(limiter.limit - 1)
            elif Resources.cpu < CPU_LOW and Resources.ram < RAM_HIGH - 12:
                await limiter.set_limit(limiter.limit + 1)
        except Exception:
            log.exception("monitor error")


def make_client(timeout: int = 60) -> httpx.AsyncClient:
    """One pooled client (keep-alive, HTTP/2 when the h2 package is installed)."""
    kw = {"http2": True} if importlib.util.find_spec("h2") else {}
    return httpx.AsyncClient(follow_redirects=True, timeout=timeout, headers={"User-Agent": UA},
                             limits=httpx.Limits(max_connections=64, max_keepalive_connections=32), **kw)


# ───────────────────────────── job + subprocess helpers ─────────────────────────────
class Pacer:
    """Spaces out Telegram API calls; slows itself down automatically after flood-control."""

    def __init__(self, interval: float):
        self.interval = interval
        self._next = 0.0
        self._lock = asyncio.Lock()

    async def wait(self):
        async with self._lock:
            now = time.monotonic()
            if now < self._next:
                await asyncio.sleep(self._next - now)
            self._next = max(now, self._next) + self.interval


class Job:
    def __init__(self, chat_id: int):
        self.chat_id = chat_id
        self.dir = Path(tempfile.mkdtemp(prefix="dl_", dir=WORK_DIR))
        self.procs: list = []
        self.cancelled = False
        self.finished = False
        self.handled: set = set()
        self.sent = 0
        self.failed = 0
        self.bytes_sent = 0
        self.skipped: list = []
        self.tail: deque = deque(maxlen=12)
        self.t0 = time.time()
        self.paused = False
        self.gate = asyncio.Event()      # cleared while downloads are paused
        self.gate.set()
        self.pacer = Pacer(0.6)
        self.up_sem = asyncio.Semaphore(UPLOAD_PARALLEL)

    def speed(self) -> float:
        return self.bytes_sent / MB / max(1.0, time.time() - self.t0)

    def cancel(self):
        self.cancelled = True
        set_paused(self, False)          # a suspended process cannot handle terminate
        for p in list(self.procs):
            try:
                p.terminate()
            except (ProcessLookupError, OSError):
                pass

    def has_output(self) -> bool:
        if self.handled:
            return True
        return any(p.is_file() and p.suffix.lower() not in SKIP_SUFFIX and not PARTIAL_RE.search(p.name)
                   for p in self.dir.rglob("*"))


def set_paused(job: Job, flag: bool):
    """Suspend / resume every downloader process of the job (and gate the in-process engine)."""
    if psutil is None:
        job.paused = False
        job.gate.set()
        return
    job.paused = flag
    (job.gate.clear if flag else job.gate.set)()
    for p in list(job.procs):
        try:
            root = psutil.Process(p.pid)
            for proc in [root, *root.children(recursive=True)]:
                try:
                    proc.suspend() if flag else proc.resume()
                except psutil.Error:
                    pass
        except psutil.Error:
            pass


def dir_size(path: Path) -> int:
    total = 0
    for p in path.rglob("*"):
        try:
            if p.is_file():
                total += p.stat().st_size
        except OSError:
            pass
    return total


async def backpressure(job: Job):
    """Pause downloading while too much is waiting to be uploaded or the disk is nearly full."""
    cap = MAX_BACKLOG_MB * MB
    try:
        while True:
            await asyncio.sleep(2)
            if psutil is None or job.cancelled:
                continue
            size = await asyncio.to_thread(dir_size, job.dir)
            low = disk_free_mb() < MIN_FREE_DISK_MB
            if not job.paused and (size > cap or (low and size > 20 * MB)):
                log.info("pausing downloads: backlog %d MB, free disk %d MB", size // MB, disk_free_mb())
                set_paused(job, True)
            elif job.paused and size < cap * 0.5 and (not low or size < 20 * MB):
                log.info("resuming downloads")
                set_paused(job, False)
    finally:
        set_paused(job, False)


async def run_capture(cmd: list, timeout: int = 120) -> str:
    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.DEVNULL, **proc_kwargs())
        out, _ = await asyncio.wait_for(proc.communicate(), timeout)
        return out.decode(errors="ignore")
    except Exception as e:
        log.warning("capture failed: %s", e)
        return ""


async def run_tool(job: Job, cmd: list) -> int:
    proc = await asyncio.create_subprocess_exec(
        *cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
        limit=2 ** 20, **proc_kwargs())
    job.procs.append(proc)
    try:
        async for line in proc.stdout:
            text = line.decode(errors="ignore").rstrip()
            if text:
                job.tail.append(text[:300])
        return await proc.wait()
    finally:
        if proc in job.procs:
            job.procs.remove(proc)


# ───────────────────────────── owner resolution ─────────────────────────────
def find_username(obj, depth=0):
    if depth > 4:
        return None
    if isinstance(obj, dict):
        v = obj.get("username")
        if isinstance(v, str) and v:
            return v
        for k in ("owner", "pinner", "user", "author"):
            v = obj.get(k)
            if isinstance(v, str) and v:
                return v
            if isinstance(v, (dict, list)):
                r = find_username(v, depth + 1)
                if r:
                    return r
    elif isinstance(obj, list):
        for i in obj:
            r = find_username(i, depth + 1)
            if r:
                return r
    return None


async def gdl_username(url: str):
    out = await run_capture([sys.executable, "-m", "gallery_dl", "-j", "--range", "1",
                             *cookie_args(), url])
    try:
        for entry in json.loads(out):
            if isinstance(entry, list) and entry and isinstance(entry[-1], dict):
                u = find_username(entry[-1])
                if u:
                    return u
    except Exception:
        pass
    return None


async def ytdlp_info(url: str):
    out = await run_capture([sys.executable, "-m", "yt_dlp", "-J", "--no-warnings",
                             "--playlist-items", "1", *cookie_args(), url])
    try:
        return json.loads(out)
    except Exception:
        return None


async def resolve_owner(url: str, platform: str):
    """Return (profile_url, label) for the owner of `url`, or (None, '')."""
    if is_profile(url, platform):
        if platform == "twitter" and "media" not in path_parts(url):
            return url.rstrip("/") + "/media", label_from_url(url)
        return url, label_from_url(url)

    path = urlparse(url).path
    if platform == "tiktok":
        m = re.search(r"/@([\w.\-]+)", path)
        if m:
            return f"https://www.tiktok.com/@{m[1]}", "@" + m[1]
        # link without username (e.g. /t/xyz or /video/123): ask the tikwm API
        try:
            async with httpx.AsyncClient(follow_redirects=True, timeout=25, headers={"User-Agent": UA}) as c:
                r = await c.get(f"{TIKWM}/api/", params={"url": url})
                a = (r.json().get("data") or {}).get("author") or {}
                if a.get("unique_id"):
                    return f"https://www.tiktok.com/@{a['unique_id']}", "@" + a["unique_id"]
        except Exception as e:
            log.warning("tiktok owner lookup failed: %s", e)
    if platform == "twitter":
        m = re.match(r"/([^/]+)/status", path)
        if m:
            return f"https://x.com/{m[1]}/media", "@" + m[1]
    if platform in ("instagram", "pinterest", "reddit"):
        user = await gdl_username(url)
        if user:
            builders = {
                "instagram": f"https://www.instagram.com/{user}/",
                "pinterest": f"https://www.pinterest.com/{user}/",
                "reddit": f"https://www.reddit.com/user/{user}/submitted/",
            }
            return builders[platform], "@" + user

    data = await ytdlp_info(url)
    if data:
        for key in ("channel_url", "uploader_url"):
            if data.get(key):
                return data[key], data.get("uploader") or data.get("channel") or "owner"
    return None, ""


# ───────────────────────────── engines ─────────────────────────────
def load_cookie_jar():
    if not (COOKIES_FILE and Path(COOKIES_FILE).exists()):
        return None
    try:
        import http.cookiejar as cj
        jar = cj.MozillaCookieJar(COOKIES_FILE)
        jar.load(ignore_discard=True, ignore_expires=True)
        return jar
    except Exception as e:
        log.warning("could not read cookies file: %s", e)
        return None


async def tiktok_secuid(username: str):
    """Find the secUid that yt-dlp needs ('tiktokuser:<secUid>'): profile page first, tikwm second."""
    headers = {"User-Agent": UA, "Accept-Language": "en-US,en;q=0.9"}
    try:
        async with httpx.AsyncClient(follow_redirects=True, timeout=25, headers=headers,
                                     cookies=load_cookie_jar()) as c:
            r = await c.get(f"https://www.tiktok.com/@{username}")
            m = re.search(r'"secUid":"([^"]+)"', r.text)
            if m:
                return m[1]
            log.warning("tiktok profile page HTTP %s had no secUid", r.status_code)
    except Exception as e:
        log.warning("secUid scrape failed: %s", e)
    for i in range(3):
        try:
            async with make_client(25) as c:
                r = await c.get(f"{TIKWM}/api/user/info", params={"unique_id": username})
                if r.status_code == 200 and r.text.lstrip().startswith("{"):
                    sec = (((r.json().get("data") or {}).get("user")) or {}).get("secUid")
                    if sec:
                        return sec
                else:
                    log.warning("tikwm user info HTTP %s", r.status_code)
        except Exception as e:
            log.warning("tikwm user info failed: %s", e)
        await asyncio.sleep(1.5 * (i + 1))
    return None


def ytdlp_cmd(job: Job, target: str, s: dict, single: bool, impersonate=False) -> list:
    q = s["quality"]
    if HAS_FFMPEG:
        fmt = "bv*+ba/b" if q == "best" else f"bv*[height<={q}]+ba/b[height<={q}]/bv*+ba/b"
    else:
        fmt = "b" if q == "best" else f"b[height<={q}]/b"
    # oversize files are downloaded too when we can re-encode them to fit
    cap_mb = UPLOAD_LIMIT // MB * (6 if (COMPRESS_OVERSIZE and Resources.encoder) else 1)
    cmd = [sys.executable, "-m", "yt_dlp", "--ignore-errors", "--no-warnings", "--newline",
           "--retries", "5", "--fragment-retries", "5", "--socket-timeout", "30",
           "--concurrent-fragments", str(DL_PARALLEL), "--http-chunk-size", "10M",
           "--buffer-size", "64K", "--no-download-archive",
           "-f", fmt, "-S", "vcodec:h264,res,acc", "--merge-output-format", "mp4",
           "-o", str(job.dir / "%(id)s.%(ext)s"),
           "--max-filesize", f"{cap_mb}M", *cookie_args()]
    if HAS_ARIA2:
        cmd += ["--downloader", "http,https:aria2c",
                "--downloader-args", "aria2c:-x 8 -s 8 -k 1M --file-allocation=none"]
    if impersonate and have_impersonate():
        cmd += ["--impersonate", "chrome"]
    if single:
        cmd.append("--no-playlist")
    else:
        cmd.append("--yes-playlist")
        if s["limit"]:
            cmd += ["--playlist-end", str(s["limit"])]
    return cmd + [target]


def gdl_cmd(job: Job, target: str, s: dict, images_only: bool, single: bool) -> list:
    cmd = [sys.executable, "-m", "gallery_dl", "-D", str(job.dir), "--sleep", "0.5-1.5", *cookie_args()]
    if images_only:
        cmd += ["--filter", IMAGE_FILTER]
    if not single and s["limit"]:
        cmd += ["--range", f"1-{s['limit']}"]
    return cmd + [target]


async def fetch_file(c: httpx.AsyncClient, url: str, dest: Path):
    tmp = dest.with_name(dest.name + ".part")
    async with c.stream("GET", url) as r:
        r.raise_for_status()
        with tmp.open("wb") as f:
            async for chunk in r.aiter_bytes(262144):
                f.write(chunk)
    tmp.replace(dest)


async def tikwm_get(job: Job, c: httpx.AsyncClient, path: str, params: dict):
    for i in range(5):
        if job.cancelled:
            return None
        try:
            r = await c.get(TIKWM + path, params=params)
            if r.status_code != 200 or not r.text.lstrip().startswith("{"):
                job.tail.append(f"tikwm HTTP {r.status_code}: {r.text[:80]!r}")
                await asyncio.sleep(1.5 * (i + 1))
                continue
            j = r.json()
            if j.get("code") == 0 and j.get("data") is not None:
                return j["data"]
            job.tail.append(f"tikwm: {str(j.get('msg'))[:200]}")
        except Exception as e:
            job.tail.append(f"tikwm error: {str(e)[:200]}")
        await asyncio.sleep(1.5 * (i + 1))
    return None


async def tikwm_save_post(job: Job, c: httpx.AsyncClient, item: dict, s: dict, sem: asyncio.Semaphore):
    pid = str(item.get("video_id") or item.get("id") or int(time.time() * 1000))
    async with sem:
        await job.gate.wait()
        if job.cancelled:
            return
        try:
            images = item.get("images")
            if images:
                for i, u in enumerate(images, 1):
                    await fetch_file(c, urljoin(TIKWM, u), job.dir / f"{pid}_{i:02d}.jpg")
                return
            hd = s["quality"] in ("best", "1080")
            url = (item.get("hdplay") if hd else None) or item.get("play") or item.get("hdplay")
            if url:
                await fetch_file(c, urljoin(TIKWM, url), job.dir / f"{pid}.mp4")
        except Exception as e:
            job.tail.append(f"download {pid} failed: {str(e)[:150]}")


async def tikwm_engine(job: Job, target: str, s: dict, single: bool):
    """Pure-HTTP TikTok engine: lists every post of a user (or one post) and downloads in parallel."""
    sem = asyncio.Semaphore(DL_PARALLEL)
    async with make_client(60) as c:
        if single:
            data = await tikwm_get(job, c, "/api/", {"url": target, "hd": 1})
            if data:
                await tikwm_save_post(job, c, data, s, sem)
            return
        user = tt_username(target)
        if not user:
            return
        cursor, total = 0, 0
        while not job.cancelled:
            await job.gate.wait()
            data = await tikwm_get(job, c, "/api/user/posts",
                                   {"unique_id": user, "count": 35, "cursor": cursor})
            if not data:
                break
            posts = data.get("videos") or []
            if s["limit"]:
                posts = posts[: max(0, s["limit"] - total)]
            await asyncio.gather(*(tikwm_save_post(job, c, p, s, sem) for p in posts))
            total += len(posts)
            if not posts or (s["limit"] and total >= s["limit"]) or not data.get("hasMore"):
                break
            cursor = data.get("cursor")
            await asyncio.sleep(1.2)  # tikwm free API allows ~1 request/second


async def run_engine(job: Job, step: str, target: str, s: dict, single: bool):
    if step == "tt_ytdlp":
        tgt = target
        if not single:
            user = tt_username(target)
            sec = await tiktok_secuid(user) if user else None
            if sec:
                tgt = f"tiktokuser:{sec}"
            else:
                job.tail.append("yt-dlp: no secUid found - skipping this engine")
                return
        await run_tool(job, ytdlp_cmd(job, tgt, s, single, impersonate=True))
    elif step == "ytdlp":
        await run_tool(job, ytdlp_cmd(job, target, s, single))
    elif step in ("gdl", "gdl_img"):
        await run_tool(job, gdl_cmd(job, target, s, images_only=(step == "gdl_img"), single=single))
    elif step == "tikwm":
        await tikwm_engine(job, target, s, single)


async def run_with_patience(job: Job, step: str, target: str, s: dict, single: bool):
    """Run one engine. If it makes no progress for ENGINE_PATIENCE seconds, stop it so the next engine can try."""
    task = asyncio.create_task(run_engine(job, step, target, s, single))
    last_size, t_last = -1, time.time()
    while not task.done():
        await asyncio.wait({task}, timeout=3)
        if task.done() or job.cancelled:
            break
        size = await asyncio.to_thread(dir_size, job.dir)
        if size != last_size or job.paused:
            last_size, t_last = size, time.time()
        elif time.time() - t_last > ENGINE_PATIENCE and not job.has_output():
            job.tail.append(f"{step}: no progress for {ENGINE_PATIENCE}s - trying the next engine")
            log.info("engine %s timed out", step)
            for p in list(job.procs):
                try:
                    p.terminate()
                except (ProcessLookupError, OSError):
                    pass
            task.cancel()
            break
    res = await asyncio.gather(task, return_exceptions=True)
    if isinstance(res[0], Exception) and not isinstance(res[0], asyncio.CancelledError):
        job.tail.append(f"{step} crashed: {str(res[0])[:150]}")


# ───────────────────────────── sending ─────────────────────────────
async def retry(fn, tries=3, pacer=None):
    for i in range(tries):
        try:
            return await fn()
        except RetryAfter as e:
            if pacer:
                pacer.interval = min(3.0, pacer.interval * 1.5)   # flood control: slow down
            await asyncio.sleep(e.retry_after + 1)
            if i == tries - 1:
                raise


_transcode_sem = None


def transcode_sem() -> asyncio.Semaphore:
    global _transcode_sem
    if _transcode_sem is None:
        n = 2 if Resources.encoder_kind.startswith("gpu") else max(1, CPU_COUNT // 4)
        _transcode_sem = asyncio.Semaphore(n)
    return _transcode_sem


async def probe_duration(p: Path) -> float:
    try:
        if shutil.which("ffprobe"):
            out = await run_capture(["ffprobe", "-v", "error", "-show_entries", "format=duration",
                                     "-of", "default=nw=1:nk=1", str(p)], 30)
            return float(out.strip())
        proc = await asyncio.create_subprocess_exec(      # no ffprobe: read it from ffmpeg's banner
            "ffmpeg", "-hide_banner", "-i", str(p),
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE)
        _, err = await asyncio.wait_for(proc.communicate(), 30)
        m = re.search(r"Duration:\s*(\d+):(\d+):(\d+(?:\.\d+)?)", err.decode(errors="ignore"))
        if m:
            return int(m[1]) * 3600 + int(m[2]) * 60 + float(m[3])
    except Exception:
        pass
    return 0.0


async def fit_to_limit(job: Job, p: Path):
    """Re-encode an oversize video to fit the upload limit (GPU encoder if available)."""
    if not (COMPRESS_OVERSIZE and HAS_FFMPEG and Resources.encoder and p.suffix.lower() in VID):
        return None
    dur = await probe_duration(p)
    if dur <= 0:
        return None
    vbps = int(UPLOAD_LIMIT * 8 * 0.90 / dur) - 96_000
    if vbps < 150_000:
        return None  # far too long to squeeze usefully
    vf = ["-vf", "scale=-2:480"] if vbps < 700_000 else ["-vf", "scale=-2:720"] if vbps < 1_800_000 else []
    enc = Resources.encoder
    extra = (["-preset", "p4"] if enc == "h264_nvenc" else
             ["-preset", "veryfast", "-threads", str(max(2, CPU_COUNT // 2))] if enc == "libx264" else [])
    tmp = p.with_name(p.stem + "_fit.mp4.part")
    final = p.with_name(p.stem + "_fit.mp4")
    cmd = ["ffmpeg", "-y", "-hide_banner", "-loglevel", "error", "-i", str(p), *vf,
           "-pix_fmt", "yuv420p", "-c:v", enc, *extra,
           "-b:v", str(vbps), "-maxrate", str(int(vbps * 1.1)), "-bufsize", str(vbps * 2),
           "-c:a", "aac", "-b:a", "96k", "-movflags", "+faststart", "-f", "mp4", str(tmp)]
    async with transcode_sem():
        job.tail.append(f"compressing {p.name} with {enc}")
        rc = await run_tool(job, cmd)
    try:
        if rc != 0 or not tmp.exists() or tmp.stat().st_size > UPLOAD_LIMIT:
            tmp.unlink(missing_ok=True)
            return None
        tmp.replace(final)
    except OSError:
        return None
    job.handled.add(final)
    p.unlink(missing_ok=True)
    return final


async def send_file(job: Job, bot, p: Path):
    try:
        size, ext = p.stat().st_size, p.suffix.lower()
    except OSError:
        return
    if size > UPLOAD_LIMIT:
        newp = await fit_to_limit(job, p)
        if newp is None:
            job.skipped.append(p.name)
            p.unlink(missing_ok=True)
            return
        p = newp
        size, ext = p.stat().st_size, p.suffix.lower()
    kind = ("photo" if ext in IMG and size <= PHOTO_LIMIT else "video" if ext in VID
            else "audio" if ext in AUD else "animation" if ext == ".gif" else "document")
    kw = dict(read_timeout=600, write_timeout=600, connect_timeout=30)

    async def attempt(k):
        await job.pacer.wait()
        with p.open("rb") as fh:
            if k == "photo":
                return await bot.send_photo(job.chat_id, fh, **kw)
            if k == "video":
                return await bot.send_video(job.chat_id, fh, supports_streaming=True, **kw)
            if k == "audio":
                return await bot.send_audio(job.chat_id, fh, **kw)
            if k == "animation":
                return await bot.send_animation(job.chat_id, fh, **kw)
            return await bot.send_document(job.chat_id, fh, **kw)

    try:
        try:
            await retry(lambda: attempt(kind), pacer=job.pacer)
        except TelegramError:
            if kind == "document":
                raise
            await retry(lambda: attempt("document"), pacer=job.pacer)
        job.sent += 1
        job.bytes_sent += size
    except TelegramError as e:
        log.warning("send failed %s: %s", p.name, e)
        job.failed += 1
    finally:
        p.unlink(missing_ok=True)


async def send_album(job: Job, bot, photos: list):
    if len(photos) == 1:
        return await send_file(job, bot, photos[0])
    try:
        total = sum(p.stat().st_size for p in photos)
        media = [InputMediaPhoto(p.read_bytes()) for p in photos]

        async def go():
            await job.pacer.wait()
            return await bot.send_media_group(job.chat_id, media, read_timeout=300, write_timeout=300)

        await retry(go, pacer=job.pacer)
        job.sent += len(photos)
        job.bytes_sent += total
        for p in photos:
            p.unlink(missing_ok=True)
    except (TelegramError, OSError) as e:
        log.info("album failed (%s), sending individually", e)
        for p in photos:
            await send_file(job, bot, p)


async def set_status(msg, text: str, job: Job = None):
    try:
        await msg.edit_text(text, reply_markup=CANCEL_KB if job and not job.finished else None)
    except TelegramError:
        pass


def scan_ready(job: Job, last_size: dict, finished: bool) -> list:
    """Runs in a worker thread: find finished files (size stable between two scans)."""
    ready = []
    for p in job.dir.rglob("*"):
        try:
            if not p.is_file() or p in job.handled:
                continue
            if p.suffix.lower() in SKIP_SUFFIX or PARTIAL_RE.search(p.name):
                continue
            st = p.stat()
        except OSError:
            continue
        if st.st_size and (finished or last_size.get(p) == st.st_size):
            ready.append((st.st_mtime, p))
        last_size[p] = st.st_size
    ready.sort(key=lambda x: x[0])
    return [p for _, p in ready]


async def sender(job: Job, bot, done: asyncio.Event, status, header: str):
    """Watches the job folder and uploads finished files (several at once) while downloads continue."""
    last_size, last_edit, last_count = {}, 0.0, -1
    tasks: set = set()

    async def upload(fn, arg):
        async with job.up_sem:
            await fn(job, bot, arg)

    def spawn(fn, arg):
        t = asyncio.create_task(upload(fn, arg))
        tasks.add(t)
        t.add_done_callback(tasks.discard)

    while True:
        finished = done.is_set()
        try:
            ready = await asyncio.to_thread(scan_ready, job, last_size, finished)
            photos = []
            for p in ready:
                if job.cancelled:
                    break
                job.handled.add(p)
                try:
                    sz = p.stat().st_size
                except OSError:
                    continue
                if p.suffix.lower() in IMG and sz <= PHOTO_LIMIT:
                    photos.append(p)
                    if len(photos) == 10:
                        spawn(send_album, photos)
                        photos = []
                else:
                    spawn(send_file, p)
            if photos and not job.cancelled:
                spawn(send_album, photos)
        except Exception:
            log.exception("sender loop error")

        if finished:
            break
        if (job.sent != last_count or job.paused) and time.time() - last_edit > 6:
            last_count, last_edit = job.sent, time.time()
            txt = f"{header}\n⬇️ Downloading & sending…  ✅ {job.sent} sent · {job.speed():.1f} MB/s"
            if job.paused:
                txt += "\n⏸ Downloads paused until uploads / disk space catch up"
            await set_status(status, txt, job)
        await asyncio.sleep(2)
    if tasks:
        await asyncio.gather(*list(tasks), return_exceptions=True)


# ───────────────────────────── job runner ─────────────────────────────
async def run_one(app: Application, chat_id: int, url: str, s: dict):
    bot = app.bot
    job = Job(chat_id)
    app.bot_data["jobs"][chat_id] = job
    status = await bot.send_message(chat_id, "🔎 Looking up the owner…", reply_markup=CANCEL_KB)
    try:
        url = await expand(url)
        platform = detect_platform(url)
        icon = ICONS[platform]
        single = s["mode"] == "single"
        target, label = url, ""

        if not single:
            target, label = await resolve_owner(url, platform)
            if not target:
                await set_status(status, "⚠️ Couldn't find the owner of that link, downloading just the link itself.", job)
                target, single = url, True
        header = (f"{icon} {platform.title()} · " +
                  (f"all content from {label}" if not single else "single link") + f"\n{target}")
        await set_status(status, header + "\n⬇️ Starting…", job)

        done = asyncio.Event()
        send_task = asyncio.create_task(sender(job, bot, done, status, header))
        bp_task = asyncio.create_task(backpressure(job))
        steps = PLAN.get(platform, PLAN["other"])
        try:
            if platform in FALLBACK:
                for step in steps:  # try engines one by one until one produces files
                    if job.cancelled or job.has_output():
                        break
                    log.info("engine: %s -> %s", step, target)
                    job.tail.append(f"--- engine {step} ---")
                    await run_with_patience(job, step, target, s, single)
                    await asyncio.sleep(2)  # let the sender notice the new files
            else:
                await asyncio.gather(*(run_engine(job, st, target, s, single) for st in steps),
                                     return_exceptions=True)
        finally:
            done.set()
            await send_task
            bp_task.cancel()
        job.finished = True

        lines = [header, "", "🛑 Cancelled." if job.cancelled else "✅ Finished.",
                 f"📤 Sent: {job.sent}  ·  {job.bytes_sent / MB:.1f} MB  ·  {job.speed():.1f} MB/s avg"]
        if job.failed:
            lines.append(f"❌ Failed to send: {job.failed}")
        if job.skipped:
            lines.append(f"⚠️ Over the {UPLOAD_LIMIT // (1024 * 1024)}MB upload limit ({len(job.skipped)}): "
                         + ", ".join(job.skipped[:5]))
        if job.sent == 0 and not job.cancelled:
            lines += ["", "Nothing was downloaded. Possible reasons:",
                      "• private account / login needed (set COOKIES_FILE)",
                      "• platform blocked the request (try again later or add cookies)",
                      "• tools are outdated: pip install -U yt-dlp gallery-dl"]
            if job.tail:
                lines += ["", "Last output:", *list(job.tail)[-4:]]
        await set_status(status, "\n".join(lines)[:4000])
    except Exception as e:
        log.exception("job failed")
        job.finished = True
        await set_status(status, f"❌ Error: {str(e)[:300]}")
    finally:
        job.cancel()
        shutil.rmtree(job.dir, ignore_errors=True)
        app.bot_data["jobs"].pop(chat_id, None)
    return job


async def run_jobs(app: Application, chat_id: int, urls: list, s: dict):
    async with app.bot_data["sem"]:
        for url in urls:
            job = await run_one(app, chat_id, url, s)
            if job.cancelled:
                break


# ───────────────────────────── telegram handlers ─────────────────────────────
def user_cfg(context) -> dict:
    return context.user_data.setdefault("cfg", dict(DEFAULTS))


async def guard(update: Update) -> bool:
    if ALLOWED_USERS and update.effective_user.id not in ALLOWED_USERS:
        await update.effective_message.reply_text("⛔ You are not allowed to use this bot.")
        return False
    return True


HELP = (
    "🌐 Universal Downloader Bot\n\n"
    "Send ONE link (post, reel, video, pin, tweet or profile). I find the owner and "
    "download ALL their videos and photos. Duplicates are downloaded again.\n\n"
    "Platforms: TikTok, Instagram, X/Twitter, YouTube, Facebook, Pinterest, Reddit and "
    "other sites supported by yt-dlp / gallery-dl.\n\n"
    "/mode all|single – all owner content (default) or just that link\n"
    "/quality 360|480|720|1080|best\n"
    "/limit N – max items per owner (0 = unlimited)\n"
    "/settings – show settings\n"
    "/cancel – stop the current download\n"
    "/stats – CPU, RAM, disk, GPU and parallel-job status\n\n"
    "Tip: Instagram, Facebook and X profiles usually need a cookies file (COOKIES_FILE)."
)


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if await guard(update):
        user_cfg(context)
        await update.message.reply_text(HELP)


async def cmd_settings(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update):
        return
    s = user_cfg(context)
    await update.message.reply_text(
        f"⚙️ Settings\nMode: {s['mode']}\nQuality: {s['quality']}\n"
        f"Limit: {s['limit'] or 'unlimited'}\nUpload limit: {UPLOAD_LIMIT // (1024 * 1024)}MB\n"
        f"Cookies: {'yes' if cookie_args() else 'no'}  ·  ffmpeg: {'yes' if HAS_FFMPEG else 'no'}"
        f"  ·  impersonation: {'yes' if have_impersonate() else 'no'}\n"
        f"Video encoder: {Resources.encoder or 'none'} ({Resources.encoder_kind})  ·  "
        f"aria2c: {'yes' if HAS_ARIA2 else 'no'}")


async def cmd_mode(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update):
        return
    arg = (context.args[0].lower() if context.args else "")
    if arg not in ("all", "single"):
        return await update.message.reply_text("Usage: /mode all  or  /mode single")
    user_cfg(context)["mode"] = arg
    await update.message.reply_text(f"✅ Mode: {arg}")


async def cmd_quality(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update):
        return
    arg = (context.args[0].lower().replace("p", "") if context.args else "")
    if arg not in ("360", "480", "720", "1080", "best"):
        return await update.message.reply_text("Usage: /quality 360|480|720|1080|best")
    user_cfg(context)["quality"] = arg
    await update.message.reply_text(f"✅ Quality: {arg}")


async def cmd_limit(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update):
        return
    if not context.args or not context.args[0].isdigit():
        return await update.message.reply_text("Usage: /limit 50   (0 = unlimited)")
    user_cfg(context)["limit"] = int(context.args[0])
    await update.message.reply_text(f"✅ Limit: {int(context.args[0]) or 'unlimited'}")


async def cmd_stats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update):
        return
    sample_resources()
    lim = context.application.bot_data["sem"]
    gpu = f"{Resources.gpu:.0f}%" if Resources.gpu is not None else "n/a"
    await update.message.reply_text(
        "📊 System\n"
        f"CPU: {Resources.cpu:.0f}% ({CPU_COUNT} cores)  ·  RAM: {Resources.ram:.0f}%\n"
        f"Disk free: {disk_free_mb()} MB  ·  GPU load: {gpu}\n"
        f"Encoder: {Resources.encoder or 'none'} ({Resources.encoder_kind})\n"
        f"Active jobs: {len(context.application.bot_data['jobs'])}  ·  "
        f"Parallel limit: {lim.limit}/{lim.high}\n"
        f"psutil: {'yes' if psutil else 'no'}  ·  aria2c: {'yes' if HAS_ARIA2 else 'no'}  ·  "
        f"{platform.system()} {platform.release()}")


async def cmd_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update):
        return
    job = context.application.bot_data["jobs"].get(update.effective_chat.id)
    if job:
        job.cancel()
        await update.message.reply_text("⛔ Cancelling…")
    else:
        await update.message.reply_text("Nothing is running.")


async def on_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    await q.answer("Cancelling…")
    job = context.application.bot_data["jobs"].get(q.message.chat_id)
    if job:
        job.cancel()


async def on_message(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await guard(update):
        return
    text = update.message.text or ""
    urls = []
    for u in URL_RE.findall(text):
        u = u.rstrip(").,;]")
        if u not in urls:
            urls.append(u)
    if not urls:
        return await update.message.reply_text("Send me a link from TikTok, Instagram, X, YouTube, "
                                               "Facebook, Pinterest, Reddit… or /help")
    chat_id = update.effective_chat.id
    if chat_id in context.application.bot_data["jobs"]:
        return await update.message.reply_text("⏳ A download is already running. Wait for it or /cancel.")
    context.application.create_task(run_jobs(context.application, chat_id, urls[:5], dict(user_cfg(context))))


async def post_shutdown(app: Application):
    task = app.bot_data.get("monitor")
    if task:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    for job in list(app.bot_data.get("jobs", {}).values()):
        job.cancel()


async def post_init(app: Application):
    app.bot_data["sem"] = AdaptiveLimiter(MIN_PARALLEL_JOBS, MAX_PARALLEL_JOBS)
    app.bot_data["jobs"] = {}
    if psutil:
        psutil.cpu_percent(interval=None)   # prime the counter
    await detect_encoder()
    app.bot_data["monitor"] = asyncio.create_task(resource_monitor(app))
    log.info("cores=%d  max jobs=%d  encoder=%s (%s)  aria2c=%s  psutil=%s",
             CPU_COUNT, MAX_PARALLEL_JOBS, Resources.encoder, Resources.encoder_kind,
             HAS_ARIA2, bool(psutil))


def main():
    if not BOT_TOKEN:
        sys.exit("Set BOT_TOKEN in the environment or in a .env file (never hardcode it in the script).")
    ensure_modules()
    load_psutil()
    bootstrap_ffmpeg()
    shutil.rmtree(WORK_DIR, ignore_errors=True)
    WORK_DIR.mkdir(parents=True, exist_ok=True)
    if not HAS_FFMPEG:
        print("⚠️  ffmpeg not found – high quality video merging won't work. https://ffmpeg.org/download.html")

    builder = Application.builder().token(BOT_TOKEN).post_init(post_init).post_shutdown(post_shutdown)
    if LOCAL_API_URL:
        builder = (builder.base_url(f"{LOCAL_API_URL}/bot").base_file_url(f"{LOCAL_API_URL}/file/bot")
                   .local_mode(True))
    app = builder.build()

    app.add_handler(CommandHandler(["start", "help"], cmd_start))
    app.add_handler(CommandHandler("settings", cmd_settings))
    app.add_handler(CommandHandler("mode", cmd_mode))
    app.add_handler(CommandHandler("quality", cmd_quality))
    app.add_handler(CommandHandler("limit", cmd_limit))
    app.add_handler(CommandHandler("cancel", cmd_cancel))
    app.add_handler(CommandHandler("stats", cmd_stats))
    app.add_handler(CallbackQueryHandler(on_cancel, pattern="^cancel$"))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_message))

    print("🌐 Universal Downloader Bot is running… (Ctrl+C to stop)")
    app.run_polling()


if __name__ == "__main__":
    main()
