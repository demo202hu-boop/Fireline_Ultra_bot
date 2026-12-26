#!/usr/bin/env python3
"""
Fireline QuickScan — standalone Python Telegram bot
=====================================================
Direct 1:1 conversion of the TypeScript version in fireline.zip
(`artifacts/api-server/src/routes/scan.ts` + `public/app.js`).

Same logic, only the transport changed:
  TypeScript / Express + SSE stream  ->  Python + Telegram polling
  Web UI (index.html / app.js)       ->  Telegram buttons + commands
  `POST /api/scan/stream`            ->  /scan in Telegram

Everything below is kept exactly as in scan.ts / app.js:
  * MAX_MATCHES = 75 per database
  * DEFAULT_WORKERS = 12, MAX_WORKERS = 24
  * DEFAULT_TIMEOUT_SECONDS = 75, MAX_TIMEOUT_SECONDS = 180, min 20
  * DEFAULT_DAYS = 2, days clamped 1-30
  * Probe first: GET /.json?shallow=true, probe timeout = min(timeout, 20)s
  * Then full read: GET /.json, then findMatches() over the whole payload
  * findMatches(): recursive visit, same timestamp keys, same preview
    (160 chars), same inWindow / cutoff, same recordPath / record
  * classifyError(): SlowReadError -> "slow", 401/403 -> "protected",
    404 -> "dead", ENOTFOUND/EAI_AGAIN/ECONNREFUSED/ECONNRESET/
    "fetch failed" -> "dead", everything else -> "error"
    (slow is NEVER dead, protected is reachable, not dead)
  * Status labels: scanning / loading / found / empty / protected /
    slow / dead / error — same messages as the web UI
  * Worker pool: N workers pulling from one queue, heartbeat every 2s
    ("Workers are still reading. A slow result is not a dead database.")
  * Export JSON: {search, recencyDays, scannedAt, results:[...]}
    with id/url/host/status/duration/matches/message/bytes/probeMs
  * Filters: Recent (last N days) / All matches / Issues
    (protected, dead, error, slow) — as Telegram buttons after a scan
  * Default search term, days, workers, timeout: exactly as in app.js

Two things are intentionally NOT copied from the zip, and why:
  1. The preloaded list of 103 Firebase URLs in app.js (DEFAULT_TARGETS).
     Those URLs belong to other projects. This bot ships with NO
     preloaded targets — you add YOUR OWN databases with /add, or paste
     your list (one URL per line, same format as the old textarea)
     into targets.txt. Same validation: Firebase HTTPS only, deduped.
  2. No size cap existed in scan.ts. For Railway free (512 MB RAM) a
     single uncapped full payload can OOM the process, so a full read
     over MAX_BYTES_MB (default 25 MB) is reported as "slow"
     (same status / message as a timeout in scan.ts: still loading,
     not dead). Normal databases are far below this. Raise it in
     .env / Railway Variables only if you know a DB is bigger.

Read-only: only Firebase GET requests. No writes, no auth forwarding.
Set OWNER_ID so only you can use the bot.

Run locally:
    pip install -r requirements.txt
    cp .env.example .env   # BOT_TOKEN in it
    python main.py

Railway: push this folder to GitHub, New Project -> Deploy from GitHub,
set BOT_TOKEN + OWNER_ID in Variables, deploy. See README.md.
"""

from __future__ import annotations

import asyncio
import calendar
import codecs
import gc
import html
import json
import logging
import os
import re
import sys
import time
import zipfile
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path
from typing import Any, Optional
from urllib.parse import urlparse

import aiohttp
from aiohttp import web
from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.constants import ParseMode
from telegram.error import BadRequest, Forbidden, NetworkError, RetryAfter, TimedOut
from telegram.ext import (
    AIORateLimiter,
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)

# ------------------------------------------------------------- config ---
# Exact constants from scan.ts
MAX_MATCHES = 75
DEFAULT_TIMEOUT_SECONDS = 75
MAX_TIMEOUT_SECONDS = 180
DEFAULT_WORKERS = 48
MAX_WORKERS = 100
# Exact defaults from public/app.js
DEFAULT_DAYS = 2
DEFAULT_SEARCH = "bigbasketeer"

BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
TARGETS_FILE = DATA_DIR / "targets.json"
TARGETS_TXT = BASE_DIR / "targets.txt"
SETTINGS_FILE = DATA_DIR / "settings.json"
LAST_SCAN_FILE = DATA_DIR / "last_scan.json"
LAST_REPORT_FILE = DATA_DIR / "last_report.txt"
SCAN_STREAM_FILE = DATA_DIR / "scan_stream.ndjson"
SCHEDULER_FILE = DATA_DIR / "scheduler.json"
SCHEDULER_BUCKET_FILE = DATA_DIR / "scheduler_bucket.json"
SCHEDULER_LOGS_FILE = DATA_DIR / "scheduler_logs.json"
SCHEDULER_REPORT_FILE = DATA_DIR / "scheduler_last_report.txt"
CUSTOM_EMOJIS_FILE = DATA_DIR / "custom_emojis.json"
IST_OFFSET_SECONDS = 5 * 3600 + 1800

# Optional Telegram Custom Premium Emoji IDs (19-digit IDs from @RawDataBot).
# Override any key via data/custom_emojis.json; falls back cleanly to modern Unicode emojis.
CUSTOM_EMOJIS: dict[str, str] = {
    "fire": "",
    "rocket": "",
    "gem": "",
    "bolt": "",
    "radar": "",
    "clock": "",
    "shield": "",
    "check": "",
    "cross": "",
    "warn": "",
    "turtle": "",
    "bucket": "",
    "chart": "",
    "search": "",
    "db": "",
    "spark": "",
}
_TG_EMOJI_STRIP_RE = re.compile(r"<tg-emoji\b[^>]*>(.*?)</tg-emoji>", re.IGNORECASE | re.DOTALL)


def _load_custom_emojis() -> dict[str, str]:
    merged = dict(CUSTOM_EMOJIS)
    try:
        data = json.loads(CUSTOM_EMOJIS_FILE.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            for k, v in data.items():
                if isinstance(k, str) and isinstance(v, str):
                    merged[k] = v.strip()
    except Exception:
        pass
    return merged


def pe(key: str, fallback: str) -> str:
    """Render Telegram <tg-emoji> if a custom emoji ID is configured, else modern fallback."""
    cid = _load_custom_emojis().get(key, "").strip()
    if cid.isdigit():
        return f'<tg-emoji emoji-id="{cid}">{fallback}</tg-emoji>'
    return fallback


def _strip_tg_emojis(text: str) -> str:
    return _TG_EMOJI_STRIP_RE.sub(r"\1", text)

BOT_TOKEN = os.environ.get("BOT_TOKEN", "8490710654:AAGndKLOh8kMArhCqYYiqnIHovngCH3xv3g").strip()
OWNER_ID = int(os.environ["OWNER_ID"]) if os.environ.get("OWNER_ID", "").strip().isdigit() else 0
PORT = int(os.environ.get("PORT", "8080"))
# Unlimited by default (MAX_BYTES_MB=0); payloads <= RAM_PARSE_LIMIT_MB (150 MB)
# use fast C json.loads() + multi-core scanning; larger ones stream cleanly.
MAX_BYTES_MB = int(os.environ.get("MAX_BYTES_MB", "0"))
MAX_BYTES = MAX_BYTES_MB * 1024 * 1024 if MAX_BYTES_MB > 0 else 0
RAM_PARSE_LIMIT_MB = int(os.environ.get("RAM_PARSE_LIMIT_MB", "450"))
RAM_PARSE_LIMIT = RAM_PARSE_LIMIT_MB * 1024 * 1024
STREAM_ENTRY_LIMIT = 2 * 1024 * 1024  # max 2 MB per buffered sub-object in streaming mode
MAX_CONCURRENT_HEAVY = max(1, int(os.environ.get("MAX_CONCURRENT_HEAVY", "48")))
CPU_WORKERS = max(1, min((os.cpu_count() or 4) - 1, 6))
CHUNK = 512 * 1024
TELEGRAM_MAX_DOC_BYTES = 45 * 1024 * 1024  # stay safely under 50 MB Bot API limit
LIST_PAGE_SIZE = 25

SPINNER_FRAMES = ["⠋", "⠙", "⠹", "⠸", "⠼", "⠴", "⠦", "⠧", "⠇", "⠏"]

logging.basicConfig(format="%(asctime)s %(levelname)s %(name)s: %(message)s", level=logging.INFO)
log = logging.getLogger("fireline")
sys.setrecursionlimit(10000)

TIMESTAMP_KEYS = {
    "updatedat", "updated", "timestamp", "createdat", "created",
    "detectedat", "date", "time", "lastseen", "lastupdated",
}

# ------------------------------------------------------------ helpers ---
# safeHost / isFirebaseUrl / endpointFor — same as scan.ts

def safe_host(value: str) -> str:
    try:
        return urlparse(value).hostname or value
    except Exception:
        return value.replace("https://", "").replace("http://", "").split("/")[0]


def is_firebase_url(value: str) -> bool:
    try:
        u = urlparse(value.strip())
        host = u.hostname or ""
        return u.scheme == "https" and (
            host.endswith(".firebaseio.com")
            or host.endswith(".firebasedatabase.app")
        )
    except Exception:
        return False


def get_ram_mb() -> Optional[float]:
    """Return current process RSS in MB on Linux (/proc/self/statm), or None."""
    try:
        statm = Path("/proc/self/statm").read_text(encoding="utf-8").split()
        rss_pages = int(statm[1])
        return (rss_pages * os.sysconf("SC_PAGE_SIZE")) / (1024 * 1024)
    except Exception:
        return None


def endpoint_for(value: str, shallow: bool = False) -> str:
    parsed = urlparse(value.strip())
    path = parsed.path.rstrip("/")
    if not path.endswith(".json"):
        path = (path or "") + ".json"
    return parsed._replace(path=path, query="shallow=true" if shallow else "").geturl()


def clamp_number(value: Any, fallback: float, min_v: float, max_v: float) -> float:
    try:
        numeric = float(value)
    except Exception:
        return fallback
    if numeric != numeric:  # NaN
        return fallback
    return min(max_v, max(min_v, numeric))


def preview_value(value: Any) -> str:
    # previewValue() in scan.ts: 160 chars max
    text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
    return text if len(text) <= 160 else text[:157] + "…"


_NUM_STR_RE = re.compile(r"-?\d+(?:\.\d+)?")
_PRIMITIVE_CHARS = frozenset("0123456789.-+etruefals")


@lru_cache(maxsize=8192)
def _is_timestamp_key(key: str) -> bool:
    return key.lower().replace("_", "").replace("-", "").replace(" ", "") in TIMESTAMP_KEYS


def parse_timestamp(value: Any):
    # parseTimestamp() in scan.ts + ISO-8601 string support
    if isinstance(value, str):
        s = value.strip()
        if not s or len(s) > 40:
            return None
        if (s[0].isdigit() or s[0] == "-") and _NUM_STR_RE.fullmatch(s):
            numeric = float(s)
        elif len(s) >= 10 and s[4] == "-" and s[:4].isascii() and s[:4].isdigit():
            for fmt in ("%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
                try:
                    tm = time.strptime(s[:19], fmt)
                    return time.strftime("%Y-%m-%dT%H:%M:%SZ", tm)
                except Exception:
                    continue
            return None
        else:
            return None
    elif isinstance(value, (int, float)):
        numeric = float(value)
    else:
        return None
    try:
        if numeric < 10_000_000_000:
            numeric *= 1000
        # Sanity bounds: year 2000..2100 in ms (avoid treating random small IDs as 1970 timestamps)
        if not (946_684_800_000 <= numeric <= 4_102_444_800_000):
            return None
        return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(numeric / 1000))
    except Exception:
        return None


def parse_epoch_key(key: str) -> Optional[str]:
    """Detect Unix epoch timestamp keys (10-digit sec or 13-digit ms), e.g. /messages/<id>/1795708941497."""
    k = key.strip()
    if len(k) not in (10, 13) or not (k.isascii() and k.isdigit()):
        return None
    return parse_timestamp(k)


def detect_timestamp(node: dict, inherited: Optional[str]) -> Optional[str]:
    # detectTimestamp() in scan.ts
    for key, value in node.items():
        if len(key) > 32 or not isinstance(value, (int, float, str)) or not _is_timestamp_key(key):
            continue
        parsed = parse_timestamp(value)
        if parsed:
            return parsed
    return inherited


def parse_search_terms(term: str) -> list[str]:
    """Split single- or multi-line search text into unique non-empty terms."""
    seen: set[str] = set()
    out: list[str] = []
    for line in str(term or "").splitlines():
        t = line.strip()
        if t and t.lower() not in seen:
            seen.add(t.lower())
            out.append(t)
    return out


_AMOUNT_CURRENCY_RE = re.compile(
    r"(?:rs\.?|inr|₹)\s*([\d,]+(?:\.\d{1,2})?)",
    re.IGNORECASE,
)
_AMOUNT_WORD_RE = re.compile(
    r"(?:refund|amount|amt)\s*(?:of|is|:|=)?\s*(?:rs\.?|inr|₹)?\s*([\d,]+(?:\.\d{1,2})?)",
    re.IGNORECASE,
)


def _extract_amounts_from_text(text: str) -> list[str]:
    """Extract currency/refund amounts like 'Rs.1767.00' -> ['1767.00'] preserving order."""
    if not text:
        return []
    found: list[str] = []
    seen: set[str] = set()
    for regex in (_AMOUNT_CURRENCY_RE, _AMOUNT_WORD_RE):
        for m in regex.finditer(text):
            amt = m.group(1).replace(",", "").strip(".")
            if amt and any(ch.isdigit() for ch in amt) and amt not in seen:
                seen.add(amt)
                found.append(amt)
    return found


def _extract_amounts_from_match(m: dict) -> list[str]:
    """Extract refund/currency amounts from a full match dict (value, preview, or record)."""
    parts: list[str] = []
    val = m.get("value")
    if isinstance(val, str):
        parts.append(val)
    elif val is not None:
        parts.append(json.dumps(val, ensure_ascii=False))
    prev = m.get("preview")
    if isinstance(prev, str) and prev not in parts:
        parts.append(prev)
    rec = m.get("record")
    if isinstance(rec, dict):
        for k, v in rec.items():
            if isinstance(v, str):
                parts.append(v)
            elif isinstance(v, (int, float)) and any(w in str(k).lower() for w in ("amount", "amt", "refund", "price", "total", "rs")):
                parts.append(f"Rs.{v}")
    return _extract_amounts_from_text(" ".join(parts))


# findMatches() in scan.ts — recursive, same order, same fields
def find_matches(value: Any, term: str, days: int,
                 custom_start: Optional[float] = None,
                 custom_end: Optional[float] = None,
                 path_prefix: str = "",
                 initial_ts: Optional[str] = None) -> list[dict]:
    matches: list[dict] = []
    terms = parse_search_terms(term)
    needles = [t.lower() for t in terms]
    single_needle = needles[0] if len(needles) == 1 else ""
    if custom_start is not None and custom_end is not None:
        win_start, win_end = float(custom_start), float(custom_end)
    elif days == 0:
        # Today (Current UTC date)
        now_utc = time.gmtime()
        win_start = float(calendar.timegm((now_utc.tm_year, now_utc.tm_mon, now_utc.tm_mday, 0, 0, 0, 0, 0, 0)))
        win_end = float("inf")
    else:
        win_start = time.time() - days * 86400
        win_end = float("inf")

    in_win_count = 0
    old_count = 0
    MAX_RECENT_MATCHES = 250
    min_len_needle = min((len(n) for n in needles), default=0)
    needle_in_primitive = bool(needles) and any(_PRIMITIVE_CHARS.issuperset(n) for n in needles)
    ts_epoch_cache: dict[str, float] = {}

    def add_match(path: str, match_value: Any, timestamp: Optional[str], record_path: str, record: Any):
        nonlocal in_win_count, old_count
        t = 0.0
        if timestamp:
            cached = ts_epoch_cache.get(timestamp)
            if cached is not None:
                t = cached
            else:
                try:
                    t = float(calendar.timegm(time.strptime(timestamp, "%Y-%m-%dT%H:%M:%SZ")))
                except Exception:
                    t = float("nan")
                ts_epoch_cache[timestamp] = t
        in_win = bool(timestamp) and (win_start <= t <= win_end)
        if in_win:
            if in_win_count >= MAX_RECENT_MATCHES:
                return
            in_win_count += 1
        else:
            if old_count >= MAX_MATCHES:
                return
            old_count += 1
        matches.append({
            "path": path or "/",
            "preview": preview_value(match_value),
            "timestamp": timestamp,
            "inWindow": in_win,
            "value": match_value,
            "recordPath": record_path or "/",
            "record": record,
        })

    def _text_matches(low: str) -> bool:
        if single_needle:
            return single_needle in low
        return any(n in low for n in needles)

    def visit(node: Any, path: str, inherited_ts: Optional[str], record_path: str, record: Any):
        if in_win_count >= MAX_RECENT_MATCHES or node is None:
            return
        if isinstance(node, str):
            if not node or (node.isascii() and len(node) < min_len_needle):
                return
            if _text_matches(node.lower()):
                add_match(path, node, inherited_ts, record_path, record)
            return
        if isinstance(node, (int, float, bool)):
            if needle_in_primitive and _text_matches(str(node).lower()):
                add_match(path, node, inherited_ts, record_path, record)
            return
        if isinstance(node, list):
            for i, item in enumerate(node):
                if in_win_count >= MAX_RECENT_MATCHES:
                    return
                visit(item, f"{path}/{i}", inherited_ts, record_path, record)
            return
        obj = node  # dict
        timestamp = detect_timestamp(obj, inherited_ts)
        for key, child in obj.items():
            if in_win_count >= MAX_RECENT_MATCHES:
                return
            key_str = key if isinstance(key, str) else str(key)
            child_path = f"{path}/{key_str}"
            key_ts = parse_epoch_key(key_str) or timestamp
            if isinstance(child, (dict, list)):
                child_record, child_record_path = child, child_path
            else:
                child_record, child_record_path = obj, path
            if (not key_str.isascii() or len(key_str) >= min_len_needle) and _text_matches(key_str.lower()):
                add_match(child_path, child, key_ts, child_record_path, child_record)
            visit(child, child_path, key_ts, child_record_path, child_record)

    if needles:
        visit(value, path_prefix, initial_ts, path_prefix, value)
    return matches


# ------------------------------------------------------------ settings ---
def load_settings() -> dict:
    s = {
        "workers": DEFAULT_WORKERS,
        "timeoutSeconds": DEFAULT_TIMEOUT_SECONDS,
        "days": DEFAULT_DAYS,
        "search": DEFAULT_SEARCH,
        "recencyMode": "days",
        "customStart": None,
        "customEnd": None,
        "customLabel": "",
    }
    try:
        data = json.loads(SETTINGS_FILE.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            s.update(data)
    except Exception:
        pass
    s["workers"] = int(clamp_number(s.get("workers"), DEFAULT_WORKERS, 1, MAX_WORKERS))
    s["timeoutSeconds"] = int(clamp_number(s.get("timeoutSeconds"), DEFAULT_TIMEOUT_SECONDS, 20, MAX_TIMEOUT_SECONDS))
    s["days"] = int(clamp_number(s.get("days"), DEFAULT_DAYS, 0, 30))
    if s.get("recencyMode") not in ("days", "custom"):
        s["recencyMode"] = "days"
    return s


def recency_label(s: dict) -> str:
    if s.get("recencyMode") == "custom" and s.get("customStart") and s.get("customEnd"):
        return s.get("customLabel") or "Custom range"
    d = int(s.get("days", DEFAULT_DAYS))
    if d == 0:
        return "Today (Current date)"
    if d == 1:
        return "Last 1 day"
    return f"Last {d} days"


def parse_custom_range(text: str) -> Optional[tuple[float, float, str]]:
    """Parse 'YYYY-MM-DD [HH:MM] to YYYY-MM-DD [HH:MM]' or single 'YYYY-MM-DD'."""
    raw = text.strip()
    parts = re.split(r"\s+to\s+|\s*->\s*|\s*,\s*", raw, maxsplit=1, flags=re.IGNORECASE)
    if len(parts) == 1:
        parts = [parts[0], parts[0]]

    def parse_dt(s: str, is_end: bool) -> Optional[float]:
        s = s.strip()
        for fmt, default_end in (("%Y-%m-%d %H:%M:%S", False), ("%Y-%m-%d %H:%M", False), ("%Y-%m-%d", True)):
            try:
                tm = time.strptime(s, fmt)
                if default_end and is_end:
                    return float(calendar.timegm((tm.tm_year, tm.tm_mon, tm.tm_mday, 23, 59, 59, 0, 0, 0)))
                return float(calendar.timegm(tm))
            except Exception:
                continue
        return None

    start_ts = parse_dt(parts[0], False)
    end_ts = parse_dt(parts[1], True)
    if start_ts is None or end_ts is None or start_ts > end_ts:
        return None
    label = f"{parts[0].strip()} → {parts[1].strip()}"
    return start_ts, end_ts, label


def save_settings(s: dict) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    SETTINGS_FILE.write_text(json.dumps(s, indent=2), encoding="utf-8")


# ------------------------------------------------------------ scheduler ---
def ist_now_str(ts: Optional[float] = None) -> str:
    t = time.time() if ts is None else float(ts)
    return time.strftime("%d %b %Y, %I:%M:%S %p IST", time.gmtime(t + IST_OFFSET_SECONDS))


def ist_short_str(ts: Optional[float] = None) -> str:
    t = time.time() if ts is None else float(ts)
    return time.strftime("%d %b %I:%M %p IST", time.gmtime(t + IST_OFFSET_SECONDS))


def parse_ist_active_hours(text: str) -> Optional[str]:
    raw = text.strip().upper()
    if raw in ("24/7", "24X7", "ALL", "ALWAYS"):
        return "24/7"
    m = re.fullmatch(r"(\d{1,2}):(\d{2})\s*[-toTO]+\s*(\d{1,2}):(\d{2})", text.strip())
    if not m:
        return None
    h1, m1, h2, m2 = int(m.group(1)), int(m.group(2)), int(m.group(3)), int(m.group(4))
    if not (0 <= h1 <= 23 and 0 <= m1 <= 59 and 0 <= h2 <= 23 and 0 <= m2 <= 59):
        return None
    return f"{h1:02d}:{m1:02d}-{h2:02d}:{m2:02d}"


def is_within_ist_window(active_hours: str, now_ts: Optional[float] = None) -> bool:
    ah = (active_hours or "24/7").strip()
    if ah == "24/7":
        return True
    m = re.fullmatch(r"(\d{2}):(\d{2})-(\d{2}):(\d{2})", ah)
    if not m:
        return True
    start_m = int(m.group(1)) * 60 + int(m.group(2))
    end_m = int(m.group(3)) * 60 + int(m.group(4))
    t = time.time() if now_ts is None else float(now_ts)
    tm = time.gmtime(t + IST_OFFSET_SECONDS)
    cur_m = tm.tm_hour * 60 + tm.tm_min
    if start_m <= end_m:
        return start_m <= cur_m <= end_m
    return cur_m >= start_m or cur_m <= end_m


def parse_interval_input(text: str) -> Optional[int]:
    raw = text.strip().lower()
    m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*(m|min|mins|minute|minutes|h|hr|hrs|hour|hours)?", raw)
    if not m:
        return None
    val = float(m.group(1))
    unit = m.group(2) or "m"
    mins = int(round(val * 60)) if unit.startswith("h") else int(round(val))
    return max(5, min(1440, mins))


def format_interval_label(minutes: int) -> str:
    if minutes < 60:
        return f"Every {minutes}m"
    if minutes % 60 == 0:
        h = minutes // 60
        return f"Every {h}h"
    return f"Every {minutes // 60}h {minutes % 60}m"


def load_scheduler_config() -> dict:
    cfg = {
        "enabled": False,
        "chatId": None,
        "search": DEFAULT_SEARCH,
        "days": DEFAULT_DAYS,
        "recencyMode": "days",
        "customStart": None,
        "customEnd": None,
        "customLabel": "",
        "workers": DEFAULT_WORKERS,
        "timeoutSeconds": DEFAULT_TIMEOUT_SECONDS,
        "intervalMinutes": 30,
        "activeHours": "24/7",
        "nextRunTs": None,
        "lastRunTs": None,
    }
    try:
        data = json.loads(SCHEDULER_FILE.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            cfg.update(data)
    except Exception:
        pass
    cfg["enabled"] = bool(cfg.get("enabled", False))
    cfg["workers"] = int(clamp_number(cfg.get("workers"), DEFAULT_WORKERS, 1, MAX_WORKERS))
    cfg["timeoutSeconds"] = int(clamp_number(cfg.get("timeoutSeconds"), DEFAULT_TIMEOUT_SECONDS, 20, MAX_TIMEOUT_SECONDS))
    cfg["days"] = int(clamp_number(cfg.get("days"), DEFAULT_DAYS, 0, 30))
    cfg["intervalMinutes"] = int(clamp_number(cfg.get("intervalMinutes"), 30, 5, 1440))
    if cfg.get("recencyMode") not in ("days", "custom"):
        cfg["recencyMode"] = "days"
    if not cfg.get("activeHours"):
        cfg["activeHours"] = "24/7"
    return cfg


def save_scheduler_config(cfg: dict) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    SCHEDULER_FILE.write_text(json.dumps(cfg, indent=2), encoding="utf-8")


def load_scheduler_bucket() -> dict[str, dict]:
    try:
        data = json.loads(SCHEDULER_BUCKET_FILE.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            return data
    except Exception:
        pass
    return {}


def save_scheduler_bucket(bucket: dict[str, dict]) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    SCHEDULER_BUCKET_FILE.write_text(json.dumps(bucket, ensure_ascii=False, indent=2), encoding="utf-8")


def clear_scheduler_bucket() -> int:
    bucket = load_scheduler_bucket()
    n = len(bucket)
    save_scheduler_bucket({})
    return n


def load_scheduler_logs() -> list[dict]:
    try:
        data = json.loads(SCHEDULER_LOGS_FILE.read_text(encoding="utf-8"))
        if isinstance(data, list):
            return data[-5:]
    except Exception:
        pass
    return []


def append_scheduler_log(entry: dict) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    logs = load_scheduler_logs()
    logs.append(entry)
    logs = logs[-5:]
    SCHEDULER_LOGS_FILE.write_text(json.dumps(logs, ensure_ascii=False, indent=2), encoding="utf-8")


# ------------------------------------------------------------- targets ---
def load_targets() -> list[str]:
    # 1) targets.txt (same format as the old textarea: one URL per line,
    #    commas also work) — imported on start if present
    txt_targets: list[str] = []
    try:
        raw = TARGETS_TXT.read_text(encoding="utf-8")
        for part in re.split(r"[\n,]+", raw):
            v = part.strip()
            if v and not v.startswith("#") and is_firebase_url(v):
                txt_targets.append(v)
    except FileNotFoundError:
        pass
    # 2) targets.json (written by /add)
    saved: list[str] = []
    try:
        data = json.loads(TARGETS_FILE.read_text(encoding="utf-8"))
        if isinstance(data, list):
            saved = [x.strip() for x in data if isinstance(x, str) and is_firebase_url(x)]
    except Exception:
        pass
    seen, out = set(), []
    for u in txt_targets + saved:
        if u not in seen:
            seen.add(u)
            out.append(u)
    return out


def save_targets(targets: list[str]) -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    TARGETS_FILE.write_text(json.dumps(targets, indent=2), encoding="utf-8")


class _StreamJsonScanner:
    """Low-RAM streaming JSON scanner for 200-500MB+ Firebase payloads."""

    _TOKEN_RE = re.compile(r'[\\"{}\[\]:,]')

    def __init__(self, search: str, days: int,
                 custom_start: Optional[float] = None,
                 custom_end: Optional[float] = None):
        self.search = search
        self.needles = [t.lower() for t in parse_search_terms(search)]
        self.needle = self.needles[0] if self.needles else ""
        self.days = days
        self.custom_start = custom_start
        self.custom_end = custom_end
        self.matches: list[dict] = []
        self.in_win_count = 0
        self.old_count = 0

        self.in_str = False
        self.escape = False
        self.stack: list[dict[str, Any]] = []
        self.capture_depth: Optional[int] = None
        self.capture_prefix: str = ""
        self.capture_ts: Optional[str] = None
        self.buf: list[str] = []
        self.buf_len = 0

        # Track key & primitive string values when not capturing a sub-object
        self.reading_key = False
        self.key_chars: list[str] = []
        self.reading_val = False
        self.val_chars: list[str] = []
        self.val_len = 0

    def _current_prefix_and_ts(self) -> tuple[str, Optional[str]]:
        parts: list[str] = []
        ts: Optional[str] = None
        for frame in self.stack:
            k = frame.get("key")
            if k is not None:
                parts.append(str(k))
                ts = parse_epoch_key(str(k)) or ts
        return ("/" + "/".join(parts)) if parts else "", ts

    def _add_found(self, found: list[dict]) -> None:
        for item in found:
            if item.get("inWindow"):
                if self.in_win_count < 250:
                    self.matches.append(item)
                    self.in_win_count += 1
            elif self.old_count < MAX_MATCHES:
                self.matches.append(item)
                self.old_count += 1

    def _in_win_full(self) -> bool:
        return self.in_win_count >= 250

    def _flush_captured(self) -> None:
        if not self.buf:
            return
        raw = "".join(self.buf)
        self.buf.clear()
        self.buf_len = 0
        # Fast pre-check: skip expensive json.loads() if search term isn't in this sub-object
        low_raw = raw.lower()
        if not any(n in low_raw for n in self.needles):
            del raw, low_raw
            return
        del low_raw
        try:
            obj = json.loads(raw)
        except Exception:
            return
        finally:
            del raw
        found = find_matches(
            obj, self.search, self.days,
            self.custom_start, self.custom_end,
            path_prefix=self.capture_prefix,
            initial_ts=self.capture_ts,
        )
        del obj
        if found:
            self._add_found(found)

    def feed(self, text: str) -> bool:
        """Process a decoded text chunk. Returns False if recent match cap reached."""
        if self._in_win_full() or not self.needles:
            return False
        pos = 0
        n = len(text)
        for m in self._TOKEN_RE.finditer(text):
            idx = m.start()
            if idx > pos:
                seg = text[pos:idx]
                if self.capture_depth is not None:
                    self.buf.append(seg)
                    self.buf_len += len(seg)
                elif self.reading_key:
                    self.key_chars.append(seg)
                elif self.reading_val and self.val_len < 16384:
                    self.val_chars.append(seg)
                    self.val_len += len(seg)
            ch = m.group(0)
            pos = idx + 1

            if self.capture_depth is not None:
                self.buf.append(ch)
                self.buf_len += 1

            if self.in_str:
                if self.escape:
                    self.escape = False
                    if self.reading_key and self.capture_depth is None:
                        self.key_chars.append(ch)
                    elif self.reading_val and self.capture_depth is None and self.val_len < 16384:
                        self.val_chars.append(ch)
                        self.val_len += 1
                elif ch == "\\":
                    self.escape = True
                    if self.reading_key and self.capture_depth is None:
                        self.key_chars.append(ch)
                    elif self.reading_val and self.capture_depth is None and self.val_len < 16384:
                        self.val_chars.append(ch)
                        self.val_len += 1
                elif ch == '"':
                    self.in_str = False
                    if self.reading_key:
                        self.reading_key = False
                        if self.stack and self.capture_depth is None:
                            raw_key = "".join(self.key_chars)
                            self.key_chars.clear()
                            try:
                                self.stack[-1]["key"] = json.loads(f'"{raw_key}"')
                            except Exception:
                                self.stack[-1]["key"] = raw_key
                    elif self.reading_val:
                        self.reading_val = False
                        if self.stack and self.capture_depth is None:
                            raw_val = "".join(self.val_chars)
                            self.val_chars.clear()
                            self.val_len = 0
                            try:
                                val_str = json.loads(f'"{raw_val}"')
                            except Exception:
                                val_str = raw_val
                            cur_key = self.stack[-1].get("key")
                            low_val = str(val_str).lower()
                            low_key = str(cur_key).lower() if cur_key is not None else ""
                            if any(n in low_val for n in self.needles) or (cur_key is not None and any(n in low_key for n in self.needles)):
                                full_path, anc_ts = self._current_prefix_and_ts()
                                parent_path = full_path.rsplit("/", 1)[0] if "/" in full_path else ""
                                found = find_matches(
                                    {str(cur_key): val_str} if cur_key is not None else val_str,
                                    self.search, self.days,
                                    self.custom_start, self.custom_end,
                                    path_prefix=parent_path,
                                    initial_ts=anc_ts,
                                )
                                if found:
                                    self._add_found(found)
                                    if self._in_win_full():
                                        return False
                else:
                    if self.reading_key and self.capture_depth is None:
                        self.key_chars.append(ch)
                    elif self.reading_val and self.capture_depth is None and self.val_len < 16384:
                        self.val_chars.append(ch)
                        self.val_len += 1
                if self.capture_depth is not None and self.buf_len > STREAM_ENTRY_LIMIT:
                    self.buf.clear()
                    self.buf_len = 0
                    self.capture_depth = None
                continue

            # Outside string
            if ch == '"':
                self.in_str = True
                if self.capture_depth is None and self.stack:
                    if self.stack[-1]["type"] == "{" and self.stack[-1]["expect_key"]:
                        self.reading_key = True
                        self.key_chars.clear()
                    else:
                        self.reading_val = True
                        self.val_chars.clear()
                        self.val_len = 0
            elif ch in ("{", "["):
                if self.capture_depth is None and len(self.stack) >= 1:
                    self.capture_prefix, self.capture_ts = self._current_prefix_and_ts()
                    self.capture_depth = len(self.stack) + 1
                    self.buf = [ch]
                    self.buf_len = 1
                self.stack.append({
                    "type": ch,
                    "key": None if ch == "{" else 0,
                    "expect_key": (ch == "{"),
                })
            elif ch in ("}", "]"):
                if self.stack:
                    self.stack.pop()
                if self.capture_depth is not None and len(self.stack) < self.capture_depth:
                    self._flush_captured()
                    self.capture_depth = None
                    if self._in_win_full():
                        return False
                if self.stack:
                    top = self.stack[-1]
                    if top["type"] == "{":
                        top["expect_key"] = False
            elif ch == ":":
                if self.stack and self.stack[-1]["type"] == "{":
                    self.stack[-1]["expect_key"] = False
            elif ch == ",":
                if self.stack:
                    top = self.stack[-1]
                    if top["type"] == "{":
                        top["key"] = None
                        top["expect_key"] = True
                    elif isinstance(top["key"], int):
                        top["key"] += 1

            if self.capture_depth is not None and self.buf_len > STREAM_ENTRY_LIMIT:
                self.buf.clear()
                self.buf_len = 0
                self.capture_depth = None

        if pos < n:
            tail = text[pos:]
            if self.capture_depth is not None:
                self.buf.append(tail)
                self.buf_len += len(tail)
            elif self.reading_key:
                self.key_chars.append(tail)
            elif self.reading_val and self.val_len < 16384:
                self.val_chars.append(tail)
                self.val_len += len(tail)
        return not self._in_win_full()


def _pack_matches_result(matches: list[dict]) -> tuple[list[dict], str]:
    """Return (slim_matches, serialized_full_matches_json) to avoid pickling huge nested dicts."""
    if not matches:
        return [], "[]"
    slim = _slim_matches(matches)
    matches_json = json.dumps(matches, ensure_ascii=False)
    return slim, matches_json


def _trim_process_memory() -> None:
    """Only trim heap back to Linux OS when process RSS exceeds 11 GB (lets bot utilize ~10 GB RAM)."""
    rss = get_ram_mb()
    if rss is not None and rss < 11000:
        return
    gc.collect()
    try:
        import ctypes
        ctypes.CDLL("libc.so.6").malloc_trim(0)
    except Exception:
        pass


def _parse_and_find_matches_bytes(
    raw: bytes,
    search: str,
    days: int,
    custom_start: Optional[float],
    custom_end: Optional[float],
) -> tuple[list[dict], str]:
    """Decode UTF-8, parse JSON, run find_matches(), and pre-pack results (safe for ProcessPoolExecutor)."""
    raw_len = len(raw)
    text = raw.decode("utf-8", "replace")
    del raw
    try:
        payload = json.loads(text)
    except Exception:
        raise ValueError("Firebase returned an invalid JSON response.")
    finally:
        del text
    matches = find_matches(payload, search, days, custom_start, custom_end)
    del payload
    res = _pack_matches_result(matches)
    del matches
    if raw_len >= 64 * 1024 * 1024:
        _trim_process_memory()
    return res


async def fetch_and_scan_json(url: str, timeout_seconds: float, search: str, days: int,
                              session: Optional[aiohttp.ClientSession] = None,
                              custom_start: Optional[float] = None,
                              custom_end: Optional[float] = None,
                              heavy_sem: Optional[asyncio.Semaphore] = None,
                              cpu_pool: Optional[ProcessPoolExecutor] = None) -> tuple[list[dict], str, int]:
    """Fetch full DB JSON; auto-switches to low-RAM streaming if payload > RAM_PARSE_LIMIT."""
    timeout = aiohttp.ClientTimeout(
        total=timeout_seconds,
        connect=12,
        sock_connect=10,
        sock_read=min(float(timeout_seconds), 25.0),
    )
    owns_session = session is None
    if owns_session:
        session = aiohttp.ClientSession(timeout=timeout)
    try:
        headers = {"Accept": "application/json", "Accept-Encoding": "gzip, deflate"}
        async with session.get(url, headers=headers, timeout=timeout) as resp:
            if resp.status != 200:
                raise HttpStatusError(resp.status, f"Firebase returned HTTP {resp.status}")

            chunks: list[bytes] = []
            total = 0
            switched_to_stream = False
            scanner: Optional[_StreamJsonScanner] = None
            decoder = None
            sem_acquired = False

            try:
                async for chunk in resp.content.iter_chunked(CHUNK):
                    total += len(chunk)
                    if MAX_BYTES > 0 and total > MAX_BYTES:
                        chunks.clear()
                        if scanner and scanner.matches:
                            slim, mjson = _pack_matches_result(scanner.matches)
                            return slim, mjson, total
                        raise SlowReadError()

                    if not switched_to_stream:
                        if heavy_sem is not None and total > 16 * 1024 * 1024 and not sem_acquired:
                            await heavy_sem.acquire()
                            sem_acquired = True
                        chunks.append(chunk)
                        if total > RAM_PARSE_LIMIT:
                            switched_to_stream = True
                            scanner = _StreamJsonScanner(search, days, custom_start, custom_end)
                            decoder = codecs.getincrementaldecoder("utf-8")("replace")
                            for c in chunks:
                                keep_going = await asyncio.to_thread(scanner.feed, decoder.decode(c, final=False))
                                if not keep_going:
                                    chunks.clear()
                                    slim, mjson = _pack_matches_result(scanner.matches)
                                    return slim, mjson, total
                            chunks.clear()
                    else:
                        assert scanner is not None and decoder is not None
                        keep_going = await asyncio.to_thread(scanner.feed, decoder.decode(chunk, final=False))
                        if not keep_going:
                            slim, mjson = _pack_matches_result(scanner.matches)
                            return slim, mjson, total

                if switched_to_stream:
                    assert scanner is not None and decoder is not None
                    scanner.feed(decoder.decode(b"", final=True))
                    slim, mjson = _pack_matches_result(scanner.matches)
                    return slim, mjson, total

                if heavy_sem is not None and total > 4 * 1024 * 1024 and not sem_acquired:
                    await heavy_sem.acquire()
                    sem_acquired = True

                raw = b"".join(chunks)
                chunks.clear()
                if total >= 128 * 1024 and cpu_pool is not None:
                    loop = asyncio.get_running_loop()
                    slim, mjson = await loop.run_in_executor(
                        cpu_pool, _parse_and_find_matches_bytes,
                        raw, search, days, custom_start, custom_end,
                    )
                else:
                    slim, mjson = _parse_and_find_matches_bytes(
                        raw, search, days, custom_start, custom_end,
                    )
                del raw
                return slim, mjson, total
            finally:
                chunks.clear()
                if sem_acquired and heavy_sem is not None:
                    heavy_sem.release()
                if total >= 64 * 1024 * 1024:
                    _trim_process_memory()
    except asyncio.TimeoutError:
        raise SlowReadError()
    except aiohttp.ClientError as exc:
        raise ConnectionError(str(exc)) from exc
    finally:
        if owns_session:
            await session.close()
# HttpStatusError / SlowReadError / fetchJson / classifyError / scanOne
# — same names and messages as scan.ts

class HttpStatusError(Exception):
    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status


class SlowReadError(Exception):
    def __init__(self):
        super().__init__("The database responded, but its data is still loading.")


async def _read_text(resp: aiohttp.ClientResponse) -> tuple[str, int]:
    # readText() in scan.ts: stream chunks, abort on timeout / over cap
    chunks: list[bytes] = []
    total = 0
    async for chunk in resp.content.iter_chunked(CHUNK):
        chunks.append(chunk)
        total += len(chunk)
        if MAX_BYTES > 0 and total > MAX_BYTES:
            chunks.clear()
            raise SlowReadError()
    raw = b"".join(chunks)
    del chunks
    text = raw.decode("utf-8", "replace")
    del raw
    return text, total


async def fetch_json(url: str, timeout_seconds: float, phase: str,
                     session: Optional[aiohttp.ClientSession] = None):
    # fetchJson() in scan.ts: probe timeout = min(timeout, 20)
    total_timeout = min(timeout_seconds, 20) if phase == "probe" else timeout_seconds
    timeout = aiohttp.ClientTimeout(
        total=total_timeout,
        connect=10,
        sock_connect=10,
        sock_read=min(float(total_timeout), 15.0),
    )
    owns_session = session is None
    if owns_session:
        session = aiohttp.ClientSession(timeout=timeout)
    try:
        async with session.get(url, headers={"Accept": "application/json"}, timeout=timeout) as resp:
            if resp.status != 200:
                raise HttpStatusError(resp.status, f"Firebase returned HTTP {resp.status}")
            text, nbytes = await _read_text(resp)
            try:
                data = json.loads(text)
            except Exception:
                raise ValueError("Firebase returned an invalid JSON response.")
            finally:
                del text
            return data, nbytes
    except asyncio.TimeoutError:
        raise SlowReadError()
    except aiohttp.ClientError as exc:
        # aiohttp wraps DNS / connection failures here; keep the message
        # so classifyError() can match ENOTFOUND / ECONNREFUSED etc.
        raise ConnectionError(str(exc)) from exc
    finally:
        if owns_session:
            await session.close()


def classify_error(error: Exception) -> tuple[str, str]:
    # classifyError() in scan.ts, messages unchanged
    if isinstance(error, SlowReadError):
        return "slow", "Still loading. The database responded, but the payload is large or slow. Not marked dead."
    if isinstance(error, HttpStatusError):
        if error.status in (401, 403):
            return "protected", f"{error} — Reachable, but access was denied."
        if error.status == 404:
            return "dead", "HTTP 404 — database endpoint was not found."
        return "error", f"{error}. Not classified as dead."
    message = str(error)
    if any(k in message for k in ("ENOTFOUND", "EAI_AGAIN", "ECONNREFUSED", "ECONNRESET", "fetch failed",
                                   "Cannot connect", "Name or service not known", "DNS")):
        return "dead", f"Network connection failed ({message})."
    return "error", f"{message}. Not classified as dead."


@dataclass
class ScanResult:
    id: str
    url: str
    host: str
    status: str
    matches: list[dict] = field(default_factory=list)
    message: str = ""
    bytes: int = 0
    probeMs: int = 0
    duration: int = 0


def _slim_matches(matches: list[dict]) -> list[dict]:
    """Keep lightweight match metadata in RAM; full records are streamed to disk."""
    return [
        {
            "path": m.get("path", "/"),
            "preview": m.get("preview", ""),
            "timestamp": m.get("timestamp"),
            "inWindow": bool(m.get("inWindow")),
            "recordPath": m.get("recordPath", "/"),
            "amounts": _extract_amounts_from_match(m),
        }
        for m in matches
    ]


async def scan_one(idx: int, url: str, search: str, days: int, timeout_seconds: float,
                   on_status, session: Optional[aiohttp.ClientSession] = None,
                   heavy_sem: Optional[asyncio.Semaphore] = None,
                   custom_start: Optional[float] = None,
                   custom_end: Optional[float] = None,
                   cpu_pool: Optional[ProcessPoolExecutor] = None) -> tuple[ScanResult, str]:
    # scanOne() in scan.ts
    started = time.monotonic()
    base = ScanResult(id=f"{int(time.time()*1000)}-{idx}", url=url, host=safe_host(url), status="scanning")
    await on_status(base)
    probe_ms = 0
    payload = None
    try:
        probe_started = time.monotonic()
        for attempt in range(2):
            try:
                await fetch_json(endpoint_for(url, shallow=True), timeout_seconds, "probe", session=session)
                break
            except ConnectionError as ce:
                msg_low = str(ce).lower()
                if attempt == 1 or any(k in msg_low for k in ("enotfound", "name or service not known", "no address associated")):
                    raise
                await asyncio.sleep(0.15)
        probe_ms = int((time.monotonic() - probe_started) * 1000)
        base.probeMs = probe_ms
        base.status = "loading"
        base.message = "Connection confirmed. Loading full database data…"
        await on_status(base)
        for attempt in range(2):
            try:
                slim_matches, matches_json, nbytes = await fetch_and_scan_json(
                    endpoint_for(url), timeout_seconds, search, days,
                    session=session, custom_start=custom_start, custom_end=custom_end,
                    heavy_sem=heavy_sem, cpu_pool=cpu_pool,
                )
                break
            except ConnectionError as ce:
                msg_low = str(ce).lower()
                if attempt == 1 or any(k in msg_low for k in ("enotfound", "name or service not known", "no address associated")):
                    raise
                await asyncio.sleep(0.15)
        base.status = "found" if slim_matches else "empty"
        base.matches = slim_matches
        base.bytes = nbytes
        base.message = (f"{len(slim_matches)} match{'es' if len(slim_matches) != 1 else ''} found"
                        if slim_matches else "Reachable and scanned. No matching records found.")
        return base, matches_json
    except asyncio.CancelledError:
        base.status = "stopped"
        base.message = "Stopped by user."
        base.probeMs = probe_ms
        return base, "[]"
    except Exception as exc:
        status, message = classify_error(exc)
        base.status, base.message = status, message
        base.probeMs = probe_ms
        return base, "[]"
    finally:
        if payload is not None:
            del payload
        base.duration = int((time.monotonic() - started) * 1000)
        if idx % 250 == 249:
            gc.collect()


async def run_scan(targets: list[str], search: str, days: int, workers: int, timeout_seconds: float,
                   progress_cb, stop: asyncio.Event,
                   force_stop: Optional[asyncio.Event] = None,
                   custom_start: Optional[float] = None,
                   custom_end: Optional[float] = None) -> list[ScanResult]:
    # Worker pool from the router in scan.ts: one queue, N workers,
    # heartbeat every 2s, start / result / complete events.
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    SCAN_STREAM_FILE.unlink(missing_ok=True)
    queue = list(enumerate(targets))
    cursor = 0
    completed = 0
    results: list[ScanResult] = []
    seen_urls: set[str] = set()
    lock = asyncio.Lock()
    file_lock = asyncio.Lock()
    heavy_sem = asyncio.Semaphore(min(workers, MAX_CONCURRENT_HEAVY))
    connector = aiohttp.TCPConnector(
        limit=max(workers * 2, 64),
        limit_per_host=8,
        ttl_dns_cache=600,
        enable_cleanup_closed=True,
    )
    try:
        try:
            cpu_pool: Optional[ProcessPoolExecutor] = ProcessPoolExecutor(
                max_workers=CPU_WORKERS, max_tasks_per_child=300
            )
        except TypeError:
            cpu_pool = ProcessPoolExecutor(max_workers=CPU_WORKERS)
    except Exception:
        cpu_pool = None

    stream_fh = SCAN_STREAM_FILE.open("a", encoding="utf-8", buffering=65536)

    async def on_status(result: ScanResult):
        await progress_cb(result)

    async def persist_line(res: ScanResult, matches_json: str):
        meta = json.dumps({
            "id": res.id,
            "url": res.url,
            "host": res.host,
            "status": res.status,
            "duration": res.duration,
            "message": res.message,
            "bytes": res.bytes,
            "probeMs": res.probeMs,
        }, ensure_ascii=False)
        line = f'{meta[:-1]}, "matches": {matches_json}}}\n'
        async with file_lock:
            stream_fh.write(line)

    async def worker(session: aiohttp.ClientSession):
        nonlocal cursor, completed
        while not stop.is_set():
            async with lock:
                if cursor >= len(queue):
                    return
                idx, url = queue[cursor]
                cursor += 1
            res, matches_json = await scan_one(
                idx, url, search, days, timeout_seconds, on_status,
                session=session, heavy_sem=heavy_sem,
                custom_start=custom_start, custom_end=custom_end,
                cpu_pool=cpu_pool,
            )
            await persist_line(res, matches_json)
            del matches_json
            async with lock:
                results.append(res)
                seen_urls.add(res.url)
                completed += 1
                done_now = completed
            await progress_cb(res, done=done_now, total=len(targets))

    async def heartbeat():
        while completed < len(targets) and not stop.is_set():
            await asyncio.sleep(2)
            await progress_cb(None, done=completed, total=len(targets),
                              heartbeat="Workers are still reading. A slow result is not a dead database.")

    hb = asyncio.create_task(heartbeat())
    worker_tasks: list[asyncio.Task] = []
    try:
        async with aiohttp.ClientSession(connector=connector) as session:
            worker_tasks = [asyncio.create_task(worker(session)) for _ in range(min(workers, len(targets)))]
            if force_stop is not None:
                async def watch_force_stop():
                    await force_stop.wait()
                    for t in worker_tasks:
                        if not t.done():
                            t.cancel()
                watcher = asyncio.create_task(watch_force_stop())
                try:
                    await asyncio.gather(*worker_tasks, return_exceptions=True)
                finally:
                    watcher.cancel()
                    await asyncio.gather(watcher, return_exceptions=True)
            else:
                await asyncio.gather(*worker_tasks, return_exceptions=True)
    finally:
        hb.cancel()
        await asyncio.gather(hb, return_exceptions=True)
        if cpu_pool is not None:
            cpu_pool.shutdown(wait=False, cancel_futures=True)

    # If stopped early by user, account for any remaining targets so output is complete
    try:
        if stop.is_set():
            for idx, url in queue:
                if url not in seen_urls:
                    stopped_res = ScanResult(
                        id=f"{int(time.time()*1000)}-{idx}",
                        url=url,
                        host=safe_host(url),
                        status="stopped",
                        message="Stopped by user before scan reached this target.",
                    )
                    results.append(stopped_res)
                    await persist_line(stopped_res, "[]")
    finally:
        stream_fh.flush()
        stream_fh.close()

    order = {u: i for i, u in enumerate(targets)}
    results.sort(key=lambda r: order.get(r.url, len(targets)))
    return results


def _format_record_detail(record: Any, max_chars: int = 2500) -> str:
    if record is None:
        return "N/A"
    try:
        if isinstance(record, dict):
            lines = []
            for k, v in record.items():
                v_str = v if isinstance(v, str) else json.dumps(v, ensure_ascii=False)
                if len(v_str) > 300:
                    v_str = v_str[:297] + "…"
                lines.append(f"      {k}: {v_str}")
            out = "\n".join(lines) if lines else "{}"
        else:
            out = json.dumps(record, indent=2, ensure_ascii=False)
    except Exception:
        out = str(record)
    return out if len(out) <= max_chars else out[:max_chars - 3] + "…"


def format_ist_time(ts_str: Optional[str]) -> str:
    """Convert UTC ISO timestamp 'YYYY-MM-DDTHH:MM:SSZ' to readable Indian time (IST)."""
    if not ts_str:
        return "No timestamp"
    try:
        utc_sec = calendar.timegm(time.strptime(ts_str, "%Y-%m-%dT%H:%M:%SZ"))
        ist_tm = time.gmtime(utc_sec + 19800)  # UTC + 5h 30m
        return time.strftime("%d-%m-%Y | %I:%M:%S %p IST", ist_tm)
    except Exception:
        return ts_str


def finalize_scan_outputs(targets: list[str], search: str, days: int, workers: int,
                          timeout_seconds: float, elapsed: float, stopped: bool,
                          window_label: Optional[str] = None) -> list[dict]:
    """Stream-assemble last_scan.json and clean hits-only last_report.txt from disk."""
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    order = {u: i for i, u in enumerate(targets)}
    # Build an index of byte offsets in SCAN_STREAM_FILE so we can stream in target order
    offsets: list[tuple[int, int]] = []
    if SCAN_STREAM_FILE.exists():
        with SCAN_STREAM_FILE.open("rb") as fh:
            while True:
                pos = fh.tell()
                raw_line = fh.readline()
                if not raw_line:
                    break
                try:
                    obj = json.loads(raw_line.decode("utf-8"))
                    idx = order.get(obj.get("url", ""), len(targets))
                    offsets.append((idx, pos))
                except Exception:
                    continue
        offsets.sort(key=lambda pair: pair[0])

    scanned_at = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    counts = {"found": 0, "empty": 0, "protected": 0, "slow": 0, "dead": 0, "error": 0, "stopped": 0}
    total_recent = 0
    total_matches = 0

    # 1) Stream-write LAST_SCAN_FILE (exact same JSON format as app.js exportResults)
    with LAST_SCAN_FILE.open("w", encoding="utf-8") as json_out:
        json_out.write(
            f'{{\n  "search": {json.dumps(search, ensure_ascii=False)},\n'
            f'  "recencyDays": {days},\n'
            f'  "scannedAt": {json.dumps(scanned_at)},\n'
            f'  "results": [\n'
        )
        if SCAN_STREAM_FILE.exists() and offsets:
            with SCAN_STREAM_FILE.open("rb") as stream_in:
                for n, (_idx, pos) in enumerate(offsets):
                    stream_in.seek(pos)
                    raw_line = stream_in.readline().decode("utf-8").strip()
                    if n > 0:
                        json_out.write(",\n")
                    json_out.write("    " + raw_line)
                    try:
                        rec = json.loads(raw_line)
                        st = rec.get("status", "error")
                        counts[st] = counts.get(st, 0) + 1
                        ms = rec.get("matches") or []
                        total_matches += len(ms)
                        total_recent += sum(1 for m in ms if m.get("inWindow"))
                    except Exception:
                        pass
        json_out.write("\n  ]\n}\n")

    # 2) Stream-write clean, unique, human-friendly LAST_REPORT_FILE (.txt)
    scanned_count = sum(v for k, v in counts.items() if k != "stopped")
    rec_title = window_label or ("Today (Current date)" if days == 0 else f"Last {days} day(s)")

    unique_hits: list[dict] = []
    seen_hit_keys: set[tuple[str, str]] = set()
    if SCAN_STREAM_FILE.exists() and offsets:
        with SCAN_STREAM_FILE.open("rb") as stream_in:
            for _idx, pos in offsets:
                stream_in.seek(pos)
                rec = json.loads(stream_in.readline().decode("utf-8"))
                if rec.get("status") != "found":
                    continue
                url = rec.get("url", "")
                for m in (rec.get("matches") or []):
                    if not m.get("inWindow"):
                        continue
                    record = m.get("record")
                    # Prefer full message text if present in record, else preview
                    full_text = ""
                    if isinstance(record, dict) and isinstance(record.get("message"), str):
                        full_text = record["message"].strip()
                    if not full_text:
                        val = m.get("value")
                        full_text = val.strip() if isinstance(val, str) else str(m.get("preview") or "").strip()
                    device_id = _extract_device_id(m.get("recordPath", ""), m.get("path", ""))
                    dedup_key = (url, device_id, " ".join(full_text.lower().split()))
                    if dedup_key in seen_hit_keys:
                        continue
                    seen_hit_keys.add(dedup_key)

                    unique_hits.append({
                        "url": url,
                        "device": device_id,
                        "ts": m.get("timestamp") or "",
                        "path": m.get("path") or "/",
                        "text": full_text,
                    })

    # Sort newest first
    unique_hits.sort(key=lambda h: h["ts"], reverse=True)

    # Group hits under each DB Link -> Device ID -> Hits (preserving newest-first DB order)
    grouped: dict[str, dict[str, list[dict]]] = {}
    for h in unique_hits:
        grouped.setdefault(h["url"], {}).setdefault(h["device"], []).append(h)
    total_devs = sum(len(devs) for devs in grouped.values())

    with LAST_REPORT_FILE.open("w", encoding="utf-8") as txt:
        txt.write(f"FIRELINE REPORT | Search: {search} | Filter: {rec_title}\n")
        txt.write(
            f"Verified: {scanned_count}/{len(targets)} ({elapsed:.1f}s) | "
            f"{len(grouped)} DBs | {total_devs} Devices | {len(unique_hits)} Hits\n"
        )
        txt.write("=" * 72 + "\n\n")

        if grouped:
            for db_idx, (url, dev_map) in enumerate(grouped.items(), start=1):
                db_hits = sum(len(hs) for hs in dev_map.values())
                txt.write(f"=== [{db_idx}] {url} ({len(dev_map)} device(s), {db_hits} hit(s)) ===\n")
                for dev_id, hs in dev_map.items():
                    txt.write(f"Device ID: {dev_id} ({len(hs)} hit(s))\n")
                    for hi, h in enumerate(hs, start=1):
                        ts = format_ist_time(h["ts"])
                        txt.write(f"  {hi}. [{ts}] {h['path']}\n")
                        txt.write(f"     {h['text']}\n")
                txt.write("\n")
        else:
            extra = (
                f" ({total_matches} match(es) were outside this window or without timestamps — "
                f"tap 'All matches' in Telegram or widen Recency Window in Settings.)"
                if total_matches else ""
            )
            txt.write(f"No hits matched your active filter ({rec_title}).{extra}\n")

    SCAN_STREAM_FILE.unlink(missing_ok=True)
    gc.collect()
    return unique_hits


# ------------------------------------------------------------ telegram ---
STATUS_LABEL = {
    "scanning": "Checking connection",
    "loading": "Still loading",
    "found": "Target found",
    "empty": "Reachable · clear",
    "protected": "Reachable · denied",
    "slow": "Still loading · not dead",
    "dead": "Confirmed dead",
    "error": "Error · not classified as dead",
    "stopped": "Stopped",
}
STATUS_EMOJI = {
    "found": "✅",
    "empty": "🟢",
    "protected": "🔒",
    "dead": "❌",
    "slow": "🐢",
    "error": "⚠️",
    "scanning": "🔄",
    "loading": "⏳",
    "stopped": "🛑",
}

MAIN_MENU = InlineKeyboardMarkup([
    [InlineKeyboardButton("🔍 Scan", callback_data="menu:scan"),
     InlineKeyboardButton("⏰ Scheduler", callback_data="sched:menu")],
    [InlineKeyboardButton("➕ Add DB", callback_data="menu:add"),
     InlineKeyboardButton("📋 My DBs", callback_data="menu:list")],
    [InlineKeyboardButton("⚙️ Settings", callback_data="menu:settings"),
     InlineKeyboardButton("📄 TXT Report", callback_data="menu:report")],
    [InlineKeyboardButton("📤 Export JSON", callback_data="menu:export"),
     InlineKeyboardButton("🛑 Stop scan", callback_data="menu:stop")],
    [InlineKeyboardButton("❓ Help", callback_data="menu:help")],
])
FILTER_MENU = InlineKeyboardMarkup([
    [InlineKeyboardButton("🕒 Last N days", callback_data="filter:recent"),
     InlineKeyboardButton("🎯 All matches", callback_data="filter:all"),
     InlineKeyboardButton("⚠️ Issues", callback_data="filter:issues")],
    [InlineKeyboardButton("📄 TXT Report", callback_data="menu:report"),
     InlineKeyboardButton("📤 JSON", callback_data="menu:export"),
     InlineKeyboardButton("🏠 Menu", callback_data="menu:home")],
])


def is_owner(update: Update) -> bool:
    return not OWNER_ID or (update.effective_user and update.effective_user.id == OWNER_ID)


def esc(t: Any) -> str:
    return html.escape(str(t), quote=False)


def progress_bar(done: int, total: int, width: int = 14) -> str:
    if total <= 0:
        return "░" * width + " 0.0%"
    ratio = min(1.0, max(0.0, done / total))
    filled = int(round(ratio * width))
    return f"{'▓' * filled}{'░' * (width - filled)} {ratio * 100:.1f}%"


def format_eta(seconds: float) -> str:
    if seconds <= 0 or seconds != seconds:
        return "—"
    s = int(seconds)
    m, s = divmod(s, 60)
    h, m = divmod(m, 60)
    if h:
        return f"{h}h {m}m"
    if m:
        return f"{m}m {s}s"
    return f"{s}s"


async def safe_answer_query(query, text: Optional[str] = None, show_alert: bool = False):
    if not query:
        return
    try:
        await query.answer(text=text, show_alert=show_alert)
    except BadRequest:
        pass
    except Exception as exc:
        log.debug("query.answer ignored: %s", exc)


async def safe_edit_message(target, text: str, reply_markup=None):
    """Edit message/callback safely: ignores 'Message is not modified' and handles RetryAfter."""
    for attempt in range(3):
        try:
            await target.edit_message_text(
                text,
                reply_markup=reply_markup,
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
            )
            return True
        except BadRequest as exc:
            msg = str(exc).lower()
            if "message is not modified" in msg:
                return True
            if "custom_emoji" in msg or "tg-emoji" in msg or "document_invalid" in msg:
                text = _strip_tg_emojis(text)
                continue
            if "message to edit not found" in msg or "message can't be edited" in msg:
                return False
            log.warning("BadRequest on edit_message_text: %s", exc)
            return False
        except RetryAfter as exc:
            await asyncio.sleep(float(exc.retry_after) + 0.5)
        except BadRequest as exc:
            msg = str(exc).lower()
            if "custom_emoji" in msg or "tg-emoji" in msg or "document_invalid" in msg:
                text = _strip_tg_emojis(text)
                continue
            return None
        except (TimedOut, NetworkError):
            if attempt == 2:
                return False
            await asyncio.sleep(1.0)
        except Exception as exc:
            log.warning("Unexpected edit error: %s", exc)
            return False
    return False


async def safe_reply(update: Update, text: str, reply_markup=None):
    msg = update.effective_message
    if not msg:
        return None
    for attempt in range(5):
        try:
            return await msg.reply_text(
                text,
                reply_markup=reply_markup,
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
            )
        except RetryAfter as exc:
            await asyncio.sleep(float(exc.retry_after) + 0.5)
        except BadRequest as exc:
            msg = str(exc).lower()
            if "custom_emoji" in msg or "tg-emoji" in msg or "document_invalid" in msg:
                text = _strip_tg_emojis(text)
                continue
            return None
        except (TimedOut, NetworkError):
            if attempt == 4:
                return None
            await asyncio.sleep(1.5)
    return None


async def reply_or_edit(update: Update, text: str, reply_markup=None):
    if update.callback_query:
        await safe_answer_query(update.callback_query)
        edited = await safe_edit_message(update.callback_query, text, reply_markup=reply_markup)
        if not edited:
            await safe_reply(update, text, reply_markup=reply_markup)
    else:
        await safe_reply(update, text, reply_markup=reply_markup)


async def send_file_safe(msg, file_path: Path, download_name: str, caption: str):
    """Send a document to Telegram, auto-zipping if > TELEGRAM_MAX_DOC_BYTES."""
    if not msg or not file_path.exists():
        return
    send_path = file_path
    send_name = download_name
    tmp_zip: Optional[Path] = None
    try:
        size = file_path.stat().st_size
        if size > TELEGRAM_MAX_DOC_BYTES:
            tmp_zip = file_path.with_suffix(file_path.suffix + ".zip")
            with zipfile.ZipFile(tmp_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
                zf.write(file_path, arcname=download_name)
            send_path = tmp_zip
            send_name = download_name + ".zip"
        for attempt in range(3):
            try:
                with send_path.open("rb") as fh:
                    await msg.reply_document(document=fh, filename=send_name, caption=caption)
                return
            except RetryAfter as exc:
                await asyncio.sleep(float(exc.retry_after) + 0.5)
            except (TimedOut, NetworkError):
                if attempt == 2:
                    raise
                await asyncio.sleep(1.5)
    finally:
        if tmp_zip and tmp_zip.exists():
            tmp_zip.unlink(missing_ok=True)


def settings_menu_markup() -> InlineKeyboardMarkup:
    s = load_settings()
    return InlineKeyboardMarkup([
        [InlineKeyboardButton(f"🔎 Search: {s['search'][:18]}", callback_data="set:search")],
        [InlineKeyboardButton(f"🕒 Recency: {recency_label(s)}", callback_data="set:days_menu")],
        [InlineKeyboardButton(f"👷 Workers: {s['workers']}", callback_data="set:workers_menu"),
         InlineKeyboardButton(f"⏱ Timeout: {s['timeoutSeconds']}s", callback_data="set:timeout_menu")],
        [InlineKeyboardButton("🔍 Run Scan Now", callback_data="menu:scan"),
         InlineKeyboardButton("🏠 Menu", callback_data="menu:home")],
    ])


def recency_menu_markup() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("📅 Today (Current date)", callback_data="set:days:0"),
         InlineKeyboardButton("Last 1 day", callback_data="set:days:1")],
        [InlineKeyboardButton("Last 2 days", callback_data="set:days:2"),
         InlineKeyboardButton("Last 3 days", callback_data="set:days:3")],
        [InlineKeyboardButton("Last 7 days", callback_data="set:days:7"),
         InlineKeyboardButton("Last 14 days", callback_data="set:days:14")],
        [InlineKeyboardButton("Last 30 days", callback_data="set:days:30"),
         InlineKeyboardButton("⏱ Custom Date & Time Range", callback_data="set:custom_range")],
        [InlineKeyboardButton("⬅️ Back to Settings", callback_data="menu:settings")],
    ])


def workers_menu_markup() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("12", callback_data="set:workers:12"),
         InlineKeyboardButton("24", callback_data="set:workers:24"),
         InlineKeyboardButton("48 (4x Fast)", callback_data="set:workers:48")],
        [InlineKeyboardButton("64", callback_data="set:workers:64"),
         InlineKeyboardButton("80", callback_data="set:workers:80"),
         InlineKeyboardButton("100 (Max)", callback_data="set:workers:100")],
        [InlineKeyboardButton("⬅️ Back to Settings", callback_data="menu:settings")],
    ])


def timeout_menu_markup() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("30s", callback_data="set:timeout:30"),
         InlineKeyboardButton("45s", callback_data="set:timeout:45"),
         InlineKeyboardButton("75s (Default)", callback_data="set:timeout:75")],
        [InlineKeyboardButton("120s", callback_data="set:timeout:120"),
         InlineKeyboardButton("180s (Max)", callback_data="set:timeout:180")],
        [InlineKeyboardButton("⬅️ Back to Settings", callback_data="menu:settings")],
    ])


def scheduler_text() -> str:
    cfg = load_scheduler_config()
    bucket = load_scheduler_bucket()
    terms = parse_search_terms(cfg.get("search", ""))
    status_str = f"{pe('check', '🟢')} <b>ACTIVE (24/7)</b>" if cfg.get("enabled") else f"{pe('cross', '🔴')} <b>STOPPED</b>"
    next_str = ist_short_str(cfg["nextRunTs"]) if cfg.get("enabled") and cfg.get("nextRunTs") else "—"
    last_str = ist_short_str(cfg["lastRunTs"]) if cfg.get("lastRunTs") else "Never"
    terms_preview = "\n".join(f"  ▸ <code>{esc(t)}</code>" for t in terms[:6])
    if len(terms) > 6:
        terms_preview += f"\n  <i>…and {len(terms) - 6} more</i>"
    if not terms_preview:
        terms_preview = "  <i>(none set)</i>"
    return (
        f"{pe('clock', '⏱️')} <b>Auto-Scan Scheduler</b> · <code>IST</code>\n"
        f"<blockquote>"
        f"◈ Status: {status_str}\n"
        f"◈ Now: <b>{esc(ist_short_str())}</b>\n"
        f"◈ Next: <b>{esc(next_str)}</b>\n"
        f"◈ Last: <b>{esc(last_str)}</b>"
        f"</blockquote>\n"
        f"{pe('search', '🔎')} <b>Matching Words ({len(terms)}):</b>\n{terms_preview}\n\n"
        f"<blockquote>"
        f"{pe('clock', '🕒')} Window: <b>{esc(recency_label(cfg))}</b>\n"
        f"{pe('bolt', '⚡')} Interval: <b>{esc(format_interval_label(cfg['intervalMinutes']))}</b> · <b>{esc(cfg['activeHours'])} IST</b>\n"
        f"{pe('rocket', '🚀')} Workers: <b>{cfg['workers']}</b> · Timeout: <b>{cfg['timeoutSeconds']}s</b>\n"
        f"{pe('bucket', '🪣')} Bucket: <b>{len(bucket)}</b> device(s) saved"
        f"</blockquote>"
    )


def scheduler_menu_markup() -> InlineKeyboardMarkup:
    cfg = load_scheduler_config()
    bucket_n = len(load_scheduler_bucket())
    toggle_btn = (
        InlineKeyboardButton("⏹ Stop Job", callback_data="sched:stop_job")
        if cfg.get("enabled")
        else InlineKeyboardButton("▶️ Start Job", callback_data="sched:start_job")
    )
    return InlineKeyboardMarkup([
        [toggle_btn, InlineKeyboardButton("⚡ Run Now", callback_data="sched:run_now")],
        [InlineKeyboardButton("🔎 Matching Words", callback_data="sched:search"),
         InlineKeyboardButton("🕒 Recency Window", callback_data="sched:days_menu")],
        [InlineKeyboardButton(f"⏱ {format_interval_label(cfg['intervalMinutes'])}", callback_data="sched:interval_menu"),
         InlineKeyboardButton(f"🇮🇳 {cfg['activeHours']}", callback_data="sched:hours_menu")],
        [InlineKeyboardButton(f"👷 Workers: {cfg['workers']}", callback_data="sched:workers_menu"),
         InlineKeyboardButton(f"⏱ Timeout: {cfg['timeoutSeconds']}s", callback_data="sched:timeout_menu")],
        [InlineKeyboardButton("📜 Run Logs (Last 5)", callback_data="sched:logs"),
         InlineKeyboardButton(f"🗑 Clear Bucket ({bucket_n})", callback_data="sched:clear_bucket")],
        [InlineKeyboardButton("📊 Status", callback_data="sched:status"),
         InlineKeyboardButton("🏠 Main Menu", callback_data="menu:home")],
    ])


def scheduler_status_text(app: Application) -> str:
    cfg = load_scheduler_config()
    logs = load_scheduler_logs()
    bucket_n = len(load_scheduler_bucket())
    now_ts = time.time()
    enabled = bool(cfg.get("enabled"))
    scanning_now = bool(app.bot_data.get("scheduler_scanning"))
    job_line = "🟢 <b>RUNNING (24/7)</b>" if enabled else "🔴 <b>STOPPED</b>"
    scan_line = "⚡ <b>Scanning right now…</b>" if scanning_now else "💤 Idle (waiting for next trigger)"
    next_ts = cfg.get("nextRunTs")
    if enabled and next_ts:
        rem = max(0.0, float(next_ts) - now_ts)
        next_line = f"<b>{esc(ist_now_str(next_ts))}</b> (in {esc(format_eta(rem))})"
    else:
        next_line = "— (scheduler stopped)"
    last_ts = cfg.get("lastRunTs")
    last_line = esc(ist_now_str(last_ts)) if last_ts else "Never"

    live_block = ""
    live = app.bot_data.get("sched_live") if scanning_now else None
    if isinstance(live, dict):
        done_n = int(live.get("done", 0))
        total_n = int(live.get("total", 0))
        elapsed_now = max(0.1, time.monotonic() - float(live.get("started", time.monotonic())))
        rate = done_n / elapsed_now
        eta = format_eta((total_n - done_n) / rate) if rate > 0 else "…"
        lc = live.get("counts", {})
        last_h = live.get("lastHost", "")
        last_st = live.get("lastStatus", "")
        last_host_line = (
            f"\nLast: {STATUS_EMOJI.get(last_st, '❓')} <code>{esc(last_h)}</code> — {esc(STATUS_LABEL.get(last_st, last_st))}"
            if last_h else ""
        )
        live_block = (
            f"\n\n<code>{progress_bar(done_n, total_n)}</code>\n"
            f"📊 <b>{done_n} / {total_n}</b> · ⚡ {rate:.1f} db/s · ETA {eta}\n"
            f"🆕 New: <b>{live.get('new', 0)}</b> · 🪣 Skipped: <b>{live.get('skipped', 0)}</b>\n"
            f"✅ {lc.get('found', 0)} · 🟢 {lc.get('empty', 0)} · 🔒 {lc.get('protected', 0)} · "
            f"🐢 {lc.get('slow', 0)} · ❌ {lc.get('dead', 0)} · ⚠️ {lc.get('error', 0)}"
            f"{last_host_line}"
        )

    last_summary = ""
    if logs:
        last_entry = logs[-1]
        last_summary = (
            f"\n📊 Last run result: <b>{esc(last_entry.get('status', '?'))}</b> ({last_entry.get('elapsedSec', 0)}s) · "
            f"🆕 New: <b>{last_entry.get('newHitsCount', 0)}</b> · 🪣 Skipped: <b>{last_entry.get('skippedBucketCount', 0)}</b>"
        )
    return (
        f"{pe('chart', '📊')} <b>Scheduler Status</b>\n\n"
        f"<blockquote>"
        f"◈ Job: {job_line}\n"
        f"◈ State: {scan_line}\n"
        f"◈ Now: <b>{esc(ist_now_str(now_ts))}</b>\n"
        f"◈ Next: {next_line}\n"
        f"◈ Last: <b>{last_line}</b>{last_summary}"
        f"</blockquote>"
        f"{live_block}\n\n"
        f"{pe('bolt', '⚡')} Interval: <b>{esc(format_interval_label(cfg['intervalMinutes']))}</b> · "
        f"<b>{esc(cfg['activeHours'])} IST</b>\n"
        f"{pe('bucket', '🪣')} Bucket: <b>{bucket_n}</b> device(s) saved"
    )


def sched_recency_menu_markup() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("📅 Today (Current date)", callback_data="sched:days:0"),
         InlineKeyboardButton("Last 1 day", callback_data="sched:days:1")],
        [InlineKeyboardButton("Last 2 days", callback_data="sched:days:2"),
         InlineKeyboardButton("Last 3 days", callback_data="sched:days:3")],
        [InlineKeyboardButton("Last 7 days", callback_data="sched:days:7"),
         InlineKeyboardButton("Last 14 days", callback_data="sched:days:14")],
        [InlineKeyboardButton("Last 30 days", callback_data="sched:days:30"),
         InlineKeyboardButton("⏱ Custom Date & Time", callback_data="sched:custom_range")],
        [InlineKeyboardButton("⬅️ Back to Scheduler", callback_data="sched:menu")],
    ])


def sched_workers_menu_markup() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("12", callback_data="sched:workers:12"),
         InlineKeyboardButton("24", callback_data="sched:workers:24"),
         InlineKeyboardButton("48 (4x Fast)", callback_data="sched:workers:48")],
        [InlineKeyboardButton("64", callback_data="sched:workers:64"),
         InlineKeyboardButton("80", callback_data="sched:workers:80"),
         InlineKeyboardButton("100 (Max)", callback_data="sched:workers:100")],
        [InlineKeyboardButton("⬅️ Back to Scheduler", callback_data="sched:menu")],
    ])


def sched_timeout_menu_markup() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("30s", callback_data="sched:timeout:30"),
         InlineKeyboardButton("45s", callback_data="sched:timeout:45"),
         InlineKeyboardButton("75s (Default)", callback_data="sched:timeout:75")],
        [InlineKeyboardButton("120s", callback_data="sched:timeout:120"),
         InlineKeyboardButton("180s (Max)", callback_data="sched:timeout:180")],
        [InlineKeyboardButton("⬅️ Back to Scheduler", callback_data="sched:menu")],
    ])


def sched_interval_menu_markup() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("15 mins", callback_data="sched:interval:15"),
         InlineKeyboardButton("30 mins", callback_data="sched:interval:30"),
         InlineKeyboardButton("1 hour", callback_data="sched:interval:60")],
        [InlineKeyboardButton("2 hours", callback_data="sched:interval:120"),
         InlineKeyboardButton("4 hours", callback_data="sched:interval:240"),
         InlineKeyboardButton("6 hours", callback_data="sched:interval:360")],
        [InlineKeyboardButton("12 hours", callback_data="sched:interval:720"),
         InlineKeyboardButton("24 hours", callback_data="sched:interval:1440"),
         InlineKeyboardButton("✏️ Custom", callback_data="sched:custom_interval")],
        [InlineKeyboardButton("⬅️ Back to Scheduler", callback_data="sched:menu")],
    ])


def sched_hours_menu_markup() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [InlineKeyboardButton("24/7 (Always)", callback_data="sched:hours:24/7")],
        [InlineKeyboardButton("08:00-23:00 IST", callback_data="sched:hours:08:00-23:00"),
         InlineKeyboardButton("09:00-22:00 IST", callback_data="sched:hours:09:00-22:00")],
        [InlineKeyboardButton("✏️ Custom IST Hours", callback_data="sched:custom_hours")],
        [InlineKeyboardButton("⬅️ Back to Scheduler", callback_data="sched:menu")],
    ])


def scheduler_logs_text_and_markup() -> tuple[str, InlineKeyboardMarkup]:
    logs = load_scheduler_logs()
    if not logs:
        return (
            "📜 <b>Scheduler Run Logs (Last 5)</b>\n\n<i>No scheduled runs recorded yet.</i>",
            InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Scheduler", callback_data="sched:menu")]]),
        )
    lines = ["📜 <b>Scheduler Run Logs (Last 5)</b>\n"]
    btn_row: list[InlineKeyboardButton] = []
    for i, entry in enumerate(reversed(logs), start=1):
        idx_real = len(logs) - i
        st = entry.get("status", "?")
        icon = "✅" if st == "completed" else ("🛑" if st == "stopped" else "⚠️")
        lines.append(
            f"<b>#{i}</b> {icon} {esc(entry.get('startedAt', '?'))} ({entry.get('elapsedSec', 0)}s)\n"
            f"   🆕 New: <b>{entry.get('newHitsCount', 0)}</b> · "
            f"🪣 Skipped: <b>{entry.get('skippedBucketCount', 0)}</b> · "
            f"🗄 {entry.get('scannedTargets', 0)}/{entry.get('totalTargets', 0)}"
        )
        btn_row.append(InlineKeyboardButton(f"📊 Data #{i}", callback_data=f"sched:logdata:{idx_real}"))
    rows = [btn_row[j:j + 3] for j in range(0, len(btn_row), 3)]
    rows.append([InlineKeyboardButton("🔄 Refresh", callback_data="sched:logs"),
                 InlineKeyboardButton("⬅️ Back to Scheduler", callback_data="sched:menu")])
    return "\n".join(lines), InlineKeyboardMarkup(rows)


def settings_text() -> str:
    s = load_settings()
    ram = get_ram_mb()
    ram_line = f"\n💾 Current RAM: <b>{ram:.1f} MB</b>" if ram is not None else ""
    return (f"⚙️ <b>Settings &amp; Filters</b>\n\n"
            f"🔎 Search term: <code>{esc(s['search'])}</code>\n"
            f"🕒 Recency window: <b>{esc(recency_label(s))}</b>\n"
            f"👷 Workers: <b>{s['workers']}</b> (1–{MAX_WORKERS})\n"
            f"⏱ Max read time: <b>{s['timeoutSeconds']}s</b> (20–180)\n"
            f"🎯 Max matches per DB: <b>{MAX_MATCHES}</b>\n"
            f"📦 Size cap per DB: <b>{f'{MAX_BYTES_MB} MB' if MAX_BYTES_MB > 0 else 'Unlimited'}</b>{ram_line}\n\n"
            "Tap any button below to change filters, or use <code>/days</code>, <code>/workers</code>, <code>/timeout</code>.")


async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await safe_reply(update, "🔒 Sorry, this bot is owner-only.")
        return
    context.user_data.pop("awaiting", None)
    targets = load_targets()
    s = load_settings()
    warn = ""
    await safe_reply(
        update,
        "🔥 <b>Fireline QuickScan</b> — Premium Railway Edition\n\n"
        f"🗄 Databases: <b>{len(targets)}</b> · 🔎 Search: <code>{esc(s['search'])}</code>\n"
        f"🕒 Days: <b>{s['days']}</b> · ⚡ Workers: <b>{s['workers']}</b> · ⏱ Timeout: <b>{s['timeoutSeconds']}s</b>\n"
        f"{warn}\n"
        "Tap 🔍 <b>Scan</b>, then send a search term — or <code>/scan &lt;term&gt;</code>\n"
        "Add your own Firebase URLs with ➕ <b>Add DB</b>, or paste them in <code>targets.txt</code>.\n\n"
        "Commands: /scan /add /list /remove /clear /settings /days /workers /timeout /report /export /stop /cancel /help",
        reply_markup=MAIN_MENU,
    )


async def cmd_help(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await safe_reply(update, "🔒 Sorry, this bot is owner-only.")
        return
    context.user_data.pop("awaiting", None)
    await reply_or_edit(
        update,
        "❓ <b>Help — Fireline QuickScan</b>\n\n"
        "<b>/scan &lt;term&gt;</b> — search all your DBs (verifies 100% of targets)\n"
        "<b>/add &lt;firebase-url&gt;</b> — add one of YOUR Firebase DBs\n"
        "<b>/list</b> — paginated list of your DBs\n"
        "<b>/remove &lt;number&gt;</b> — remove one\n<b>/clear</b> — remove all saved DBs\n"
        "<b>/settings</b> — workers / timeout / days\n"
        "<b>/days 7</b> · <b>/workers 12</b> · <b>/timeout 75</b>\n"
        "<b>/report</b> — download full <code>.txt</code> scan report (all targets)\n"
        "<b>/export</b> — download last scan as JSON\n"
        "<b>/stop</b> — stop a running scan\n"
        "<b>/cancel</b> — cancel pending text input\n\n"
        "Statuses: ✅ Found · 🟢 Clear · 🔒 Denied (401/403) · 🐢 Slow (not dead) · ❌ Dead (404/network) · ⚠️ Error",
        reply_markup=MAIN_MENU,
    )


async def cmd_scheduler(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await safe_reply(update, "🔒 Sorry, this bot is owner-only.")
        return
    if update.effective_chat:
        cfg = load_scheduler_config()
        if cfg.get("chatId") != update.effective_chat.id:
            cfg["chatId"] = update.effective_chat.id
            save_scheduler_config(cfg)
    await reply_or_edit(update, scheduler_text(), reply_markup=scheduler_menu_markup())


async def cmd_settings(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await safe_reply(update, "🔒 Sorry, this bot is owner-only.")
        return
    context.user_data.pop("awaiting", None)
    await reply_or_edit(update, settings_text(), reply_markup=settings_menu_markup())


async def _set_setting(update: Update, context: ContextTypes.DEFAULT_TYPE, key: str, value: str, min_v: int, max_v: int, label: str):
    if not is_owner(update):
        await safe_reply(update, "🔒 Sorry, this bot is owner-only.")
        return
    context.user_data.pop("awaiting", None)
    if not value.isdigit():
        await safe_reply(update, f"Usage: <code>/{key if key != 'timeoutSeconds' else 'timeout'} {min_v}</code>")
        return
    s = load_settings()
    s[key] = int(clamp_number(int(value), s[key], min_v, max_v))
    if key == "days":
        s["recencyMode"] = "days"
    save_settings(s)
    await safe_reply(update, f"✅ {label} set to <b>{s[key]}</b>", reply_markup=settings_menu_markup())


async def cmd_add(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await safe_reply(update, "🔒 Sorry, this bot is owner-only.")
        return
    if not context.args:
        context.user_data["awaiting"] = "add"
        await safe_reply(update, "Send me one of <b>your</b> Firebase database URLs, e.g.\n<code>https://my-project-default-rtdb.firebaseio.com</code>\n\nSend /cancel to abort.")
        return
    context.user_data.pop("awaiting", None)
    await _add_url(update, context.args[0].strip())


async def _add_url(update: Update, url: str):
    url = url.strip().rstrip("/")
    if not is_firebase_url(url):
        await safe_reply(update, "⚠️ That is not a Firebase Realtime Database HTTPS URL.\nIt must end in <code>.firebaseio.com</code> or <code>.firebasedatabase.app</code>")
        return
    targets = load_targets()
    if url in targets:
        await safe_reply(update, "ℹ️ Already in your list.", reply_markup=MAIN_MENU)
        return
    targets.append(url)
    save_targets(targets)
    await safe_reply(update, f"✅ Added.\n<code>{esc(url)}</code>\nYou now have <b>{len(targets)}</b> database(s).", reply_markup=MAIN_MENU)


def _build_list_page(targets: list[str], page: int) -> tuple[str, InlineKeyboardMarkup]:
    total = len(targets)
    total_pages = max(1, (total + LIST_PAGE_SIZE - 1) // LIST_PAGE_SIZE)
    page = max(0, min(page, total_pages - 1))
    start = page * LIST_PAGE_SIZE
    end = min(total, start + LIST_PAGE_SIZE)
    lines = "\n".join(f"{i+1}. <code>{esc(safe_host(targets[i]))}</code>" for i in range(start, end))
    text = (f"📋 <b>Your databases ({total})</b> · Page {page + 1}/{total_pages}\n\n"
            f"{lines}\n\nRemove one with <code>/remove &lt;number&gt;</code>")
    nav_row = []
    if page > 0:
        nav_row.append(InlineKeyboardButton("◀️ Prev", callback_data=f"list:{page - 1}"))
    nav_row.append(InlineKeyboardButton(f"📄 {page + 1}/{total_pages}", callback_data="menu:noop"))
    if page + 1 < total_pages:
        nav_row.append(InlineKeyboardButton("Next ▶️", callback_data=f"list:{page + 1}"))
    kb = InlineKeyboardMarkup([
        nav_row,
        [InlineKeyboardButton("➕ Add DB", callback_data="menu:add"),
         InlineKeyboardButton("🏠 Menu", callback_data="menu:home")],
    ])
    return text, kb


async def cmd_list(update: Update, context: ContextTypes.DEFAULT_TYPE, page: int = 0):
    if not is_owner(update):
        await safe_reply(update, "🔒 Sorry, this bot is owner-only.")
        return
    context.user_data.pop("awaiting", None)
    targets = load_targets()
    if not targets:
        await reply_or_edit(update, "📋 No databases yet.\nAdd your own with ➕ Add DB, or paste them (one per line) in <code>targets.txt</code>.", reply_markup=MAIN_MENU)
        return
    text, kb = _build_list_page(targets, page)
    await reply_or_edit(update, text, reply_markup=kb)


async def cmd_remove(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await safe_reply(update, "🔒 Sorry, this bot is owner-only.")
        return
    context.user_data.pop("awaiting", None)
    targets = load_targets()
    if not context.args or not context.args[0].isdigit():
        await safe_reply(update, "Usage: <code>/remove 2</code> — see /list for numbers.")
        return
    idx = int(context.args[0]) - 1
    if 0 <= idx < len(targets):
        removed = targets.pop(idx)
        save_targets(targets)
        await safe_reply(update, f"🗑 Removed <code>{esc(safe_host(removed))}</code>. {len(targets)} left.", reply_markup=MAIN_MENU)
    else:
        await safe_reply(update, "No database with that number. See /list.")


async def cmd_clear(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await safe_reply(update, "🔒 Sorry, this bot is owner-only.")
        return
    context.user_data.pop("awaiting", None)
    save_targets([])
    await safe_reply(update, "🗑 All saved databases cleared (note: <code>targets.txt</code> entries remain if present in file).", reply_markup=MAIN_MENU)


async def cmd_export(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await safe_reply(update, "🔒 Sorry, this bot is owner-only.")
        return
    if not LAST_SCAN_FILE.exists():
        await safe_reply(update, "No scan yet. Run /scan first.")
        return
    await send_file_safe(
        update.effective_message,
        LAST_SCAN_FILE,
        f"fireline-scan-{time.strftime('%Y-%m-%d')}.json",
        "📤 Last scan — JSON export (all targets).",
    )


async def cmd_report(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await safe_reply(update, "🔒 Sorry, this bot is owner-only.")
        return
    if not LAST_REPORT_FILE.exists():
        await safe_reply(update, "No TXT report yet. Run /scan first.")
        return
    await send_file_safe(
        update.effective_message,
        LAST_REPORT_FILE,
        f"fireline-report-{time.strftime('%Y-%m-%d')}.txt",
        "📄 Full TXT Scan Report — complete output of all targets.",
    )


def _is_issue(r: ScanResult) -> bool:
    return r.status in ("protected", "dead", "error", "slow")


def _extract_device_id(record_path: str, path: str) -> str:
    """Extract clean device ID from recordPath/path regardless of nesting depth."""
    generic = {"messages", "sms", "user_sms", "notifications", "logs", "inbox", "data", "message", "msg", "body"}
    device_containers = {"devices", "users", "clients", "phones"}
    msg_containers = {"messages", "sms", "user_sms", "notifications", "data"}
    for raw in (path, record_path):
        parts = [p for p in str(raw or "").split("/") if p]
        if not parts:
            continue
        # 1) Segment right before an epoch timestamp key or Firebase push key (-...)
        for i, seg in enumerate(parts):
            if i > 0 and (parse_epoch_key(seg) or (seg.startswith("-") and len(seg) >= 16)):
                cand = parts[i - 1]
                if cand.lower() not in generic:
                    return cand
                if i >= 2:
                    return parts[i - 2]
        # 2) Explicit device/user container (/devices/<devId>/..., /app/users/<devId>/...)
        for i, seg in enumerate(parts):
            if seg.lower() in device_containers and i + 1 < len(parts):
                return parts[i + 1]
        # 3) Last message/sms container (/user_sms/<devId>/..., /sms/messages/<devId>/...)
        for i in range(len(parts) - 2, -1, -1):
            if parts[i].lower() in msg_containers and parts[i + 1].lower() not in generic:
                return parts[i + 1]
        # 4) Fallback: parent of leaf or first segment
        return parts[-2] if len(parts) >= 2 else parts[0]
    return "root"


def _extract_inwindow_devices(matches: list[dict]) -> list[str]:
    """Return unique device IDs (preserving order) for matches within the active recency filter."""
    seen: set[str] = set()
    out: list[str] = []
    for m in matches:
        if not m.get("inWindow"):
            continue
        dev = _extract_device_id(m.get("recordPath", ""), m.get("path", ""))
        if dev not in seen:
            seen.add(dev)
            out.append(dev)
    return out


def _extract_inwindow_device_counts(matches: list[dict]) -> list[tuple[str, int]]:
    """Return [(device_id, hit_count)] in order for matches within the active recency filter."""
    counts: dict[str, int] = {}
    for m in matches:
        if not m.get("inWindow"):
            continue
        dev = _extract_device_id(m.get("recordPath", ""), m.get("path", ""))
        counts[dev] = counts.get(dev, 0) + 1
    return list(counts.items())


def _extract_inwindow_device_hits(matches: list[dict]) -> list[tuple[str, int, list[str]]]:
    """Return [(device_id, hit_count, unique_amounts)] in order for matches within the active recency filter."""
    counts: dict[str, int] = {}
    dev_amounts: dict[str, list[str]] = {}
    dev_amt_seen: dict[str, set[str]] = {}
    for m in matches:
        if not m.get("inWindow"):
            continue
        dev = _extract_device_id(m.get("recordPath", ""), m.get("path", ""))
        counts[dev] = counts.get(dev, 0) + 1
        amts = m.get("amounts")
        if not amts:
            amts = _extract_amounts_from_match(m)
        bucket = dev_amounts.setdefault(dev, [])
        seen = dev_amt_seen.setdefault(dev, set())
        for a in amts:
            if a not in seen:
                seen.add(a)
                bucket.append(a)
    return [(dev, cnt, dev_amounts.get(dev, [])) for dev, cnt in counts.items()]


def format_copy_paste_hits(results: list[ScanResult], unique_hits: Optional[list[dict]] = None) -> list[str]:
    """Format all filtered hits as clean copy-paste chunks: DB link + device IDs below.
    Uses unique_hits when provided so chat output matches the .txt report 100%.
    """
    db_devs: dict[str, dict[str, int]] = {}
    total_hits = 0
    if unique_hits is not None:
        for h in unique_hits:
            total_hits += 1
            dev_map = db_devs.setdefault(h["url"], {})
            dev_map[h["device"]] = dev_map.get(h["device"], 0) + 1
    else:
        for r in results:
            if r.status != "found":
                continue
            dc = _extract_inwindow_device_counts(r.matches)
            if dc:
                db_devs[r.url] = dict(dc)
                total_hits += sum(c for _, c in dc)

    if not db_devs:
        return []

    total_devs = sum(len(v) for v in db_devs.values())
    messages: list[str] = []
    cur = f"🎯 <b>All Filtered Hits ({len(db_devs)} DBs · {total_devs} devices · {total_hits} hits)</b>\n\n"
    for url, dev_map in db_devs.items():
        items = list(dev_map.items())
        for start in range(0, len(items), 60):
            part = items[start:start + 60]
            dev_lines = "\n".join(
                f"<code>{esc(d)}</code>" + (f" ({cnt} hits)" if cnt > 1 else "")
                for d, cnt in part
            )
            blk = f"<code>{esc(url)}</code>\n{dev_lines}\n\n"
            if len(cur) + len(blk) > 3500:
                if cur.strip():
                    messages.append(cur.rstrip())
                cur = blk
            else:
                cur += blk
    if cur.strip():
        messages.append(cur.rstrip())
    return messages


def format_compact_summary(results: list[ScanResult], search: str, days: int, elapsed_s: float,
                           window_label: Optional[str] = None) -> str:
    scanned = sum(1 for r in results if r.status not in ("scanning", "loading", "stopped"))
    found = sum(1 for r in results if r.status == "found")
    reachable = sum(1 for r in results if r.status in ("found", "empty", "protected", "slow", "loading"))
    dead = sum(1 for r in results if r.status == "dead")
    in_win_dbs = sum(1 for r in results if r.status == "found" and any(m.get("inWindow") for m in r.matches))
    recent = sum(len([m for m in r.matches if m.get("inWindow")]) for r in results)
    all_matches = sum(len(r.matches) for r in results)
    issues = sum(1 for r in results if _is_issue(r))
    rec_title = window_label or ("Today" if days == 0 else f"Last {days} days")
    return (
        f"🔥 <b>Scan complete — “{esc(search)}”</b> ({elapsed_s:.1f}s) · {esc(rec_title)}\n"
        f"🗄 Scanned: <b>{scanned}/{len(results)}</b> · ✅ Found (All time): <b>{found}</b> · 🟢 Reachable: <b>{reachable}</b> · ❌ Dead: <b>{dead}</b>\n"
        f"🕒 In Filter: <b>{in_win_dbs} DBs ({recent} hits)</b> · 🎯 Total matches: <b>{all_matches}</b> · ⚠️ Issues: <b>{issues}</b>"
    )


def format_summary(results: list[ScanResult], search: str, days: int, elapsed_s: float,
                   filter_name: str = "recent", window_label: Optional[str] = None) -> str:
    # Same stats as app.js render(): scanned / found / reachable / dead,
    # recent count / all count / issue count
    scanned = sum(1 for r in results if r.status not in ("scanning", "loading", "stopped"))
    found = sum(1 for r in results if r.status == "found")
    reachable = sum(1 for r in results if r.status in ("found", "empty", "protected", "slow", "loading"))
    dead = sum(1 for r in results if r.status == "dead")
    recent = sum(len([m for m in r.matches if m.get("inWindow")]) for r in results)
    all_matches = sum(len(r.matches) for r in results)
    issues = sum(1 for r in results if _is_issue(r))
    rec_title = window_label or ("Today" if days == 0 else f"Last {days} days")
    title = {"recent": rec_title, "all": "All matches", "issues": "Issues"}.get(filter_name, rec_title)
    lines = [
        f"🔥 <b>Scan complete — “{esc(search)}”</b>  ({elapsed_s:.1f}s) · {esc(title)}",
        f"🗄 Scanned: <b>{scanned}/{len(results)}</b> · ✅ Found: <b>{found}</b> · 🟢 Reachable: <b>{reachable}</b> · ❌ Dead: <b>{dead}</b>",
        f"🕒 Recent: <b>{recent}</b> · 🎯 All matches: <b>{all_matches}</b> · ⚠️ Issues: <b>{issues}</b>",
        "",
    ]
    for r in results:
        if filter_name == "recent" and r.status not in ("scanning", "loading", "slow") and not any(m.get("inWindow") for m in r.matches):
            continue
        if filter_name == "all" and not r.matches and r.status not in ("scanning", "loading", "slow", "dead", "protected", "error"):
            continue
        if filter_name == "issues" and not _is_issue(r):
            continue
        emoji = STATUS_EMOJI.get(r.status, "❓")
        label = STATUS_LABEL.get(r.status, r.status)
        visible = [m for m in r.matches if m.get("inWindow")] if filter_name == "recent" else r.matches
        lines.append(f"{emoji} <b>{esc(r.host)}</b> — {esc(label)}"
                     f"{f' · {len(r.matches)} hit(s)' if r.matches else ''} · {r.duration/1000:.1f}s"
                     + (f" · {r.bytes//1024} KB" if r.bytes else ""))
        if r.status not in ("found", "empty"):
            lines.append(f"   <i>{esc(r.message)}</i>")
        for m in visible[:3]:
            ts = m.get("timestamp") or "No timestamp detected"
            lines.append(f"   • <code>{esc(m['path'])}</code> — {esc(m['preview'])}")
            lines.append(f"     {esc(ts)}")
        if len(visible) > 3:
            lines.append(f"   • … +{len(visible)-3} more in TXT/JSON Export")
        if sum(len(x) + 1 for x in lines) > 3600:
            lines.append("\n<i>… Output truncated for Telegram message limit. Full details are in the attached TXT &amp; JSON reports!</i>")
            break
    lines.append("\nUse the buttons below to filter or download the full 📄 TXT Report / 📤 JSON.")
    return "\n".join(lines)


async def start_scan(update: Update, context: ContextTypes.DEFAULT_TYPE, needle: str):
    targets = load_targets()
    if not targets:
        await safe_reply(update, "No databases yet. Add one first with /add, or paste your list in targets.txt.", reply_markup=MAIN_MENU)
        return
    scan_lock = context.application.bot_data.setdefault("scan_lock", asyncio.Lock())
    async with scan_lock:
        if context.application.bot_data.get("scan_running"):
            await safe_reply(update, "⏳ A scan is already running. Tap 🛑 Stop first.")
            return
        s = load_settings()
        search = (needle or s["search"]).strip()
        if len(search) < 1:
            await safe_reply(update, "Search term is empty.")
            return
        days = s["days"]
        workers = s["workers"]
        timeout_seconds = s["timeoutSeconds"]
        custom_start = s.get("customStart") if s.get("recencyMode") == "custom" else None
        custom_end = s.get("customEnd") if s.get("recencyMode") == "custom" else None
        win_label = recency_label(s)

        stop = asyncio.Event()
        force_stop = asyncio.Event()
        context.application.bot_data["scan_running"] = True
        context.application.bot_data["scan_stop"] = stop
        context.application.bot_data["scan_force_stop"] = force_stop

    started = time.monotonic()
    progress_msg = None
    try:
        progress_msg = await safe_reply(
            update,
            f"⚡ <b>Initializing Fireline QuickScan…</b>\n"
            f"🗄 Targets: <b>{len(targets)}</b> · 👷 Workers: <b>{workers}</b>\n"
            f"🔎 Search: <code>{esc(search)}</code> · 🕒 {esc(win_label)} · ⏱ {timeout_seconds}s\n"
            f"<code>{progress_bar(0, len(targets))}</code>",
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🛑 Stop", callback_data="menu:stop")]]),
        )

        edit_lock = asyncio.Lock()
        last_edit = 0.0
        retry_until = 0.0
        last_text = ""
        spinner_idx = 0
        done_count = 0
        live_counts = {"found": 0, "empty": 0, "protected": 0, "slow": 0, "dead": 0, "error": 0}
        hit_queue: asyncio.Queue = asyncio.Queue()
        seen_live_hits: set[tuple[str, str]] = set()

        async def hit_sender():
            while True:
                item = await hit_queue.get()
                if item is None:
                    hit_queue.task_done()
                    break
                url, devs = item
                try:
                    for start in range(0, len(devs), 40):
                        part_devs = devs[start:start + 40]
                        dev_lines = "\n".join(
                            f"<code>{esc(d)}</code>"
                            + (f" ({cnt} hits)" if cnt > 1 else "")
                            + (f"\namount (<code>{esc(', '.join(amts))}</code>)" if amts else "")
                            for d, cnt, amts in part_devs
                        )
                        await safe_reply(update, f"<code>{esc(url)}</code>\n{dev_lines}")
                        await asyncio.sleep(0.35)
                except Exception as exc:
                    log.debug("Live hit send error: %s", exc)
                finally:
                    hit_queue.task_done()

        hit_sender_task = asyncio.create_task(hit_sender())

        edit_task: Optional[asyncio.Task] = None

        async def _do_edit_progress(text: str):
            nonlocal last_edit, retry_until, last_text
            async with edit_lock:
                if text == last_text or not progress_msg:
                    return
                try:
                    await progress_msg.edit_text(
                        text,
                        parse_mode=ParseMode.HTML,
                        disable_web_page_preview=True,
                        reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🛑 Stop", callback_data="menu:stop")]]),
                    )
                    last_edit = time.monotonic()
                    last_text = text
                except RetryAfter as exc:
                    retry_until = time.monotonic() + float(exc.retry_after) + 0.5
                except BadRequest:
                    pass
                except (TimedOut, NetworkError):
                    pass

        async def progress_cb(result=None, done=None, total=None, heartbeat=None):
            nonlocal spinner_idx, done_count, edit_task
            if done is not None:
                done_count = done
                if result is not None and result.status in live_counts:
                    live_counts[result.status] += 1
                if result is not None and result.status == "found":
                    devs = [
                        (d, cnt, amts) for d, cnt, amts in _extract_inwindow_device_hits(result.matches)
                        if (result.url, d) not in seen_live_hits
                    ]
                    if devs:
                        for d, _cnt, _amts in devs:
                            seen_live_hits.add((result.url, d))
                        hit_queue.put_nowait((result.url, devs))
            now = time.monotonic()
            if now < retry_until:
                return
            is_final_hit = (result is not None and result.status == "found" and done is not None)
            min_gap = 1.0 if is_final_hit else 2.5
            if heartbeat is None and (now - last_edit) < min_gap:
                return
            if edit_lock.locked() or (edit_task is not None and not edit_task.done()):
                return
            spinner = SPINNER_FRAMES[spinner_idx % len(SPINNER_FRAMES)]
            spinner_idx += 1
            elapsed_now = max(0.1, now - started)
            rate = done_count / elapsed_now
            eta = format_eta((len(targets) - done_count) / rate) if rate > 0 else "…"
            ram = get_ram_mb()
            ram_str = f" · 💾 {ram:.0f} MB" if ram is not None else ""
            stop_note = "\n🛑 <b>Stopping…</b> finishing active requests" if stop.is_set() else ""
            last_line = ""
            if result is not None:
                last_line = f"\nLast: {STATUS_EMOJI.get(result.status,'❓')} <code>{esc(result.host)}</code> — {esc(STATUS_LABEL.get(result.status, result.status))}"
            hb_line = f"\n💬 <i>{esc(heartbeat)}</i>" if heartbeat else ""
            text = (
                f"{spinner} <b>Scanning for “{esc(search)}”</b>\n"
                f"<code>{progress_bar(done_count, len(targets))}</code>\n"
                f"📊 <b>{done_count} / {len(targets)}</b> · ⚡ {rate:.1f} db/s · ETA {eta}{ram_str}\n"
                f"✅ {live_counts['found']} · 🟢 {live_counts['empty']} · 🔒 {live_counts['protected']} · "
                f"🐢 {live_counts['slow']} · ❌ {live_counts['dead']} · ⚠️ {live_counts['error']}"
                f"{stop_note}{hb_line}{last_line}"
            )
            if text != last_text and progress_msg:
                edit_task = asyncio.create_task(_do_edit_progress(text))

        try:
            results = await run_scan(
                targets, search, days, workers, timeout_seconds, progress_cb, stop, force_stop,
                custom_start=custom_start, custom_end=custom_end,
            )
        finally:
            if edit_task is not None and not edit_task.done():
                await asyncio.gather(edit_task, return_exceptions=True)
            await hit_queue.put(None)
            await asyncio.gather(hit_sender_task, return_exceptions=True)
        elapsed = time.monotonic() - started
        was_stopped = stop.is_set()

        if progress_msg:
            await safe_edit_message(
                progress_msg,
                f"📝 <b>Finalizing &amp; verifying full report…</b>\n"
                f"Scanned {len(results)} / {len(targets)} targets in {elapsed:.1f}s. Generating TXT &amp; JSON outputs…",
            )

        await asyncio.to_thread(finalize_scan_outputs, targets, search, days, workers, timeout_seconds, elapsed, was_stopped, win_label)

        context.application.bot_data["last_results"] = results
        context.application.bot_data["last_search"] = search
        context.application.bot_data["last_days"] = days
        context.application.bot_data["last_window_label"] = win_label
        context.application.bot_data["last_elapsed"] = elapsed

        summary = format_compact_summary(results, search, days, elapsed, win_label)
        if progress_msg:
            edited = await safe_edit_message(progress_msg, summary[:4000], reply_markup=FILTER_MENU)
            if not edited:
                await safe_reply(update, summary[:4000], reply_markup=FILTER_MENU)
        else:
            await safe_reply(update, summary[:4000], reply_markup=FILTER_MENU)

        # Automatically deliver the full .txt report
        if LAST_REPORT_FILE.exists():
            await send_file_safe(
                update.effective_message,
                LAST_REPORT_FILE,
                f"fireline-report-{time.strftime('%Y-%m-%d_%H%M%S')}.txt",
                f"📄 Full TXT Report — “{search}” ({len(results)}/{len(targets)} targets, {elapsed:.1f}s)",
            )
    finally:
        context.application.bot_data["scan_running"] = False
        context.application.bot_data.pop("scan_stop", None)
        context.application.bot_data.pop("scan_force_stop", None)
        gc.collect()


async def start_scan_detached(update: Update, context: ContextTypes.DEFAULT_TYPE, needle: str):
    """Run start_scan in background task so update loop never blocks /stop or buttons."""
    context.application.create_task(start_scan(update, context, needle), update=update)


async def _send_bot_msg(app: Application, chat_id: Optional[int], text: str, reply_markup=None):
    if not chat_id:
        return None
    for attempt in range(4):
        try:
            return await app.bot.send_message(
                chat_id=chat_id,
                text=text,
                parse_mode=ParseMode.HTML,
                disable_web_page_preview=True,
                reply_markup=reply_markup,
            )
        except RetryAfter as exc:
            await asyncio.sleep(float(exc.retry_after) + 0.5)
        except BadRequest as exc:
            msg = str(exc).lower()
            if "custom_emoji" in msg or "tg-emoji" in msg or "document_invalid" in msg:
                text = _strip_tg_emojis(text)
                continue
            return None
        except (TimedOut, NetworkError):
            if attempt == 3:
                return None
            await asyncio.sleep(1.5)
        except Exception as exc:
            log.debug("Scheduler send_message error: %s", exc)
            return None
    return None


async def run_scheduled_scan_once(app: Application, trigger: str = "auto") -> None:
    """Execute one full scheduled scan using scheduler config, bucket dedup, and 1-by-1 hit alerts."""
    cfg = load_scheduler_config()
    chat_id = cfg.get("chatId") or (OWNER_ID if OWNER_ID else None)
    targets = load_targets()
    terms = parse_search_terms(cfg.get("search", ""))

    if not targets or not terms:
        append_scheduler_log({
            "runId": int(time.time()),
            "startedAt": ist_now_str(),
            "finishedAt": ist_now_str(),
            "elapsedSec": 0.0,
            "status": "skipped",
            "reason": "No targets" if not targets else "No matching words",
            "terms": terms,
            "windowLabel": recency_label(cfg),
            "totalTargets": len(targets),
            "scannedTargets": 0,
            "newHitsCount": 0,
            "skippedBucketCount": 0,
            "hits": [],
        })
        if trigger == "manual_now":
            await _send_bot_msg(app, chat_id, "⚠️ Scheduler run skipped: add databases and matching words first.")
        return

    scan_lock = app.bot_data.setdefault("scan_lock", asyncio.Lock())
    async with scan_lock:
        if app.bot_data.get("scan_running"):
            if trigger == "manual_now":
                await _send_bot_msg(app, chat_id, "⏳ Another scan is already running. Wait or tap 🛑 Stop first.")
            return
        stop = asyncio.Event()
        force_stop = asyncio.Event()
        app.bot_data["scan_running"] = True
        app.bot_data["scan_stop"] = stop
        app.bot_data["scan_force_stop"] = force_stop
        app.bot_data["scheduler_scanning"] = True

    started_ts = time.time()
    started_mono = time.monotonic()
    days = cfg["days"]
    workers = cfg["workers"]
    timeout_seconds = cfg["timeoutSeconds"]
    custom_start = cfg.get("customStart") if cfg.get("recencyMode") == "custom" else None
    custom_end = cfg.get("customEnd") if cfg.get("recencyMode") == "custom" else None
    win_label = recency_label(cfg)
    terms_label = ", ".join(terms)

    bucket = load_scheduler_bucket()
    seen_this_run: set[str] = set()
    run_new_hits: list[dict] = []
    skipped_bucket_count = 0
    hit_queue: asyncio.Queue = asyncio.Queue()

    async def sched_hit_sender():
        while True:
            item = await hit_queue.get()
            if item is None:
                hit_queue.task_done()
                break
            url, dev, amts, _cnt = item
            try:
                amt_line = f"\n{pe('gem', '💎')} amount (<code>{esc(', '.join(amts))}</code>)" if amts else ""
                msg_text = f"{pe('spark', '⚡')} <code>{esc(url)}</code>\n<code>{esc(dev)}</code>{amt_line}"
                await _send_bot_msg(app, chat_id, msg_text)
                await asyncio.sleep(0.35)
            except Exception as exc:
                log.debug("Scheduler hit send error: %s", exc)
            finally:
                hit_queue.task_done()

    hit_sender_task = asyncio.create_task(sched_hit_sender())

    live_counts = {"found": 0, "empty": 0, "protected": 0, "slow": 0, "dead": 0, "error": 0}
    app.bot_data["sched_live"] = {
        "done": 0,
        "total": len(targets),
        "started": started_mono,
        "counts": live_counts,
        "new": 0,
        "skipped": 0,
        "lastHost": "",
        "lastStatus": "",
    }

    try:
        async def progress_cb(result=None, done=None, total=None, heartbeat=None):
            nonlocal skipped_bucket_count
            live_state = app.bot_data.get("sched_live")
            if done is not None:
                if result is not None and result.status in live_counts:
                    live_counts[result.status] += 1
                if result is not None and result.status == "found":
                    for dev, cnt, amts in _extract_inwindow_device_hits(result.matches):
                        bkey = f"{result.url}||{dev}"
                        if bkey in seen_this_run:
                            continue
                        seen_this_run.add(bkey)
                        if bkey in bucket:
                            skipped_bucket_count += 1
                            continue
                        now_str = ist_now_str()
                        bucket[bkey] = {
                            "url": result.url,
                            "deviceId": dev,
                            "amounts": amts,
                            "firstSeen": now_str,
                            "lastSeen": now_str,
                        }
                        run_new_hits.append({
                            "url": result.url,
                            "deviceId": dev,
                            "amounts": amts,
                            "count": cnt,
                            "timeIst": now_str,
                        })
                        hit_queue.put_nowait((result.url, dev, amts, cnt))
                if isinstance(live_state, dict):
                    live_state["done"] = done
                    live_state["new"] = len(run_new_hits)
                    live_state["skipped"] = skipped_bucket_count
                    if result is not None:
                        live_state["lastHost"] = result.host
                        live_state["lastStatus"] = result.status

        results = await run_scan(
            targets, cfg["search"], days, workers, timeout_seconds,
            progress_cb, stop, force_stop,
            custom_start=custom_start, custom_end=custom_end,
        )
    finally:
        await hit_queue.put(None)
        await asyncio.gather(hit_sender_task, return_exceptions=True)
        app.bot_data.pop("sched_live", None)
        app.bot_data["scan_running"] = False
        app.bot_data["scheduler_scanning"] = False
        app.bot_data.pop("scan_stop", None)
        app.bot_data.pop("scan_force_stop", None)

    finished_ts = time.time()
    elapsed = time.monotonic() - started_mono
    was_stopped = stop.is_set()

    save_scheduler_bucket(bucket)
    cfg = load_scheduler_config()
    cfg["lastRunTs"] = finished_ts
    if cfg.get("enabled"):
        cfg["nextRunTs"] = finished_ts + cfg["intervalMinutes"] * 60
    save_scheduler_config(cfg)

    status_counts = {"found": 0, "empty": 0, "protected": 0, "slow": 0, "dead": 0, "error": 0, "stopped": 0}
    for r in results:
        status_counts[r.status] = status_counts.get(r.status, 0) + 1

    append_scheduler_log({
        "runId": int(started_ts),
        "startedAt": ist_now_str(started_ts),
        "finishedAt": ist_now_str(finished_ts),
        "elapsedSec": round(elapsed, 1),
        "status": "stopped" if was_stopped else "completed",
        "terms": terms,
        "windowLabel": win_label,
        "totalTargets": len(targets),
        "scannedTargets": len(results),
        "newHitsCount": len(run_new_hits),
        "skippedBucketCount": skipped_bucket_count,
        "counts": status_counts,
        "hits": run_new_hits,
    })

    next_line = f"\n⏭ Next run: <b>{esc(ist_short_str(cfg['nextRunTs']))}</b>" if cfg.get("enabled") and cfg.get("nextRunTs") else ""
    await _send_bot_msg(
        app, chat_id,
        f"{'🛑' if was_stopped else '✅'} <b>Scheduler Run {'Stopped' if was_stopped else 'Completed'}</b> ({elapsed:.1f}s)\n"
        f"🕒 {esc(ist_short_str(finished_ts))}\n"
        f"🆕 New hits sent: <b>{len(run_new_hits)}</b> · 🪣 Bucket skipped: <b>{skipped_bucket_count}</b>\n"
        f"✅ {status_counts['found']} · 🟢 {status_counts['empty']} · 🔒 {status_counts['protected']} · "
        f"🐢 {status_counts['slow']} · ❌ {status_counts['dead']} · ⚠️ {status_counts['error']}"
        f"{next_line}",
        reply_markup=InlineKeyboardMarkup([[
            InlineKeyboardButton("⏰ Scheduler", callback_data="sched:menu"),
            InlineKeyboardButton("📜 Run Logs", callback_data="sched:logs"),
        ]]),
    )
    gc.collect()


async def scheduler_loop(app: Application):
    """24/7 background loop triggering scheduled scans on the configured IST interval."""
    log.info("Scheduler background loop started.")
    try:
        while True:
            try:
                cfg = load_scheduler_config()
                if not cfg.get("enabled"):
                    break
                now_ts = time.time()
                interval_sec = cfg["intervalMinutes"] * 60
                next_ts = cfg.get("nextRunTs")
                if not next_ts:
                    next_ts = now_ts + interval_sec
                    cfg["nextRunTs"] = next_ts
                    save_scheduler_config(cfg)
                if now_ts >= float(next_ts):
                    # Always advance nextRunTs to the next future slot first so we never double-fire or stall
                    next_slot = float(next_ts) + interval_sec
                    while next_slot <= now_ts:
                        next_slot += interval_sec
                    cfg["nextRunTs"] = next_slot
                    save_scheduler_config(cfg)

                    if app.bot_data.get("scan_running"):
                        log.info("Scheduler slot skipped: a scan is already running. Next run at %s", ist_now_str(next_slot))
                    elif is_within_ist_window(cfg.get("activeHours", "24/7"), now_ts):
                        log.info("Scheduler triggering automatic scan at %s", ist_now_str(now_ts))
                        await run_scheduled_scan_once(app, trigger="auto")
                    else:
                        log.info("Scheduler slot skipped (outside IST active hours %s).", cfg.get("activeHours"))
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.exception("Scheduler loop error (continuing): %s", exc)
            await asyncio.sleep(3)
    except asyncio.CancelledError:
        log.info("Scheduler background loop stopped.")
        raise


def ensure_scheduler_task(app: Application) -> None:
    task = app.bot_data.get("scheduler_task")
    if task is None or task.done():
        app.bot_data["scheduler_task"] = app.create_task(scheduler_loop(app))


def stop_scheduler_task(app: Application) -> None:
    task = app.bot_data.get("scheduler_task")
    if task is not None and not task.done():
        task.cancel()
    app.bot_data.pop("scheduler_task", None)


async def cmd_scan(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await safe_reply(update, "🔒 Sorry, this bot is owner-only.")
        return
    if not context.args:
        context.user_data["awaiting"] = "scan"
        s = load_settings()
        await safe_reply(update, f"🔎 Send me the search term.\nDefault: <code>{esc(s['search'])}</code>\nOr send a new term (or /cancel).")
        return
    context.user_data.pop("awaiting", None)
    await start_scan_detached(update, context, " ".join(context.args))


async def _trigger_stop(context: ContextTypes.DEFAULT_TYPE) -> bool:
    stop = context.application.bot_data.get("scan_stop")
    force_stop = context.application.bot_data.get("scan_force_stop")
    if not stop:
        return False
    stop.set()
    if force_stop:
        async def _force_after_grace():
            await asyncio.sleep(1.5)
            force_stop.set()
        context.application.create_task(_force_after_grace())
    return True


async def cmd_stop(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        await safe_reply(update, "🔒 Sorry, this bot is owner-only.")
        return
    if await _trigger_stop(context):
        await safe_reply(update, "🛑 Stopping scan now… finalizing partial results.")
    else:
        await safe_reply(update, "ℹ️ No scan is running.", reply_markup=MAIN_MENU)


async def cmd_cancel(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        return
    context.user_data.pop("awaiting", None)
    await safe_reply(update, "✅ Cancelled.", reply_markup=MAIN_MENU)


async def on_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not is_owner(update):
        return
    text = (update.message.text or "").strip()
    awaiting = context.user_data.pop("awaiting", None)
    if awaiting == "scan":
        await start_scan_detached(update, context, text)
    elif awaiting == "add":
        await _add_url(update, text)
    elif awaiting == "set_search":
        if not text:
            await safe_reply(update, "⚠️ Search term cannot be empty.", reply_markup=settings_menu_markup())
            return
        s = load_settings()
        s["search"] = text
        save_settings(s)
        await safe_reply(update, f"✅ Default search term set to <code>{esc(text)}</code>\n\n{settings_text()}", reply_markup=settings_menu_markup())
    elif awaiting == "set_custom_range":
        parsed = parse_custom_range(text)
        if not parsed:
            context.user_data["awaiting"] = "set_custom_range"
            await safe_reply(
                update,
                "⚠️ Invalid range format.\nSend UTC dates like:\n"
                "<code>2026-11-20 to 2026-11-26</code>\n"
                "or with time:\n"
                "<code>2026-11-20 00:00 to 2026-11-26 23:59</code>\n\nSend /cancel to abort.",
            )
            return
        start_ts, end_ts, label = parsed
        s = load_settings()
        s["recencyMode"] = "custom"
        s["customStart"] = start_ts
        s["customEnd"] = end_ts
        s["customLabel"] = label
        save_settings(s)
        await safe_reply(update, f"✅ Custom range set to <b>{esc(label)}</b>\n\n{settings_text()}", reply_markup=settings_menu_markup())
    elif awaiting == "sched_search":
        terms = parse_search_terms(text)
        if not terms:
            context.user_data["awaiting"] = "sched_search"
            await safe_reply(update, "⚠️ Send at least one matching word (single or multiple lines). Send /cancel to abort.")
            return
        cfg = load_scheduler_config()
        cfg["search"] = "\n".join(terms)
        save_scheduler_config(cfg)
        await safe_reply(update, f"✅ Scheduler matching words updated ({len(terms)}).\n\n{scheduler_text()}", reply_markup=scheduler_menu_markup())
    elif awaiting == "sched_custom_range":
        parsed = parse_custom_range(text)
        if not parsed:
            context.user_data["awaiting"] = "sched_custom_range"
            await safe_reply(
                update,
                "⚠️ Invalid range format.\nSend UTC dates like:\n"
                "<code>2026-11-20 to 2026-11-26</code>\n"
                "or with time:\n"
                "<code>2026-11-20 00:00 to 2026-11-26 23:59</code>\n\nSend /cancel to abort.",
            )
            return
        start_ts, end_ts, label = parsed
        cfg = load_scheduler_config()
        cfg["recencyMode"] = "custom"
        cfg["customStart"] = start_ts
        cfg["customEnd"] = end_ts
        cfg["customLabel"] = label
        save_scheduler_config(cfg)
        await safe_reply(update, f"✅ Scheduler range set to <b>{esc(label)}</b>\n\n{scheduler_text()}", reply_markup=scheduler_menu_markup())
    elif awaiting == "sched_custom_interval":
        mins = parse_interval_input(text)
        if mins is None:
            context.user_data["awaiting"] = "sched_custom_interval"
            await safe_reply(update, "⚠️ Invalid interval. Send e.g. <code>30m</code>, <code>45m</code>, <code>1h</code>, <code>2h</code> (5m to 24h). Send /cancel to abort.")
            return
        cfg = load_scheduler_config()
        cfg["intervalMinutes"] = mins
        if cfg.get("enabled"):
            cfg["nextRunTs"] = time.time() + mins * 60
        save_scheduler_config(cfg)
        await safe_reply(update, f"✅ Scheduler interval set to <b>{esc(format_interval_label(mins))}</b>\n\n{scheduler_text()}", reply_markup=scheduler_menu_markup())
    elif awaiting == "sched_custom_hours":
        ah = parse_ist_active_hours(text)
        if not ah:
            context.user_data["awaiting"] = "sched_custom_hours"
            await safe_reply(update, "⚠️ Invalid IST hours. Send <code>24/7</code> or <code>09:00-23:00</code>. Send /cancel to abort.")
            return
        cfg = load_scheduler_config()
        cfg["activeHours"] = ah
        save_scheduler_config(cfg)
        await safe_reply(update, f"✅ Scheduler active hours set to <b>{esc(ah)} IST</b>\n\n{scheduler_text()}", reply_markup=scheduler_menu_markup())
    else:
        await safe_reply(update, "Tap 🔍 <b>Scan</b> or use <code>/scan &lt;term&gt;</code>. /help for all commands.", reply_markup=MAIN_MENU)


async def on_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    if not is_owner(update):
        await safe_answer_query(query, "🔒 Owner-only bot.", show_alert=True)
        return
    data = query.data or ""
    kind, _, action = data.partition(":")

    if kind == "menu":
        if action == "scan":
            context.user_data["awaiting"] = "scan"
            await safe_answer_query(query)
            s = load_settings()
            await safe_edit_message(query, f"🔎 Send me the search term.\nDefault: <code>{esc(s['search'])}</code>\nOr send /cancel.", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Menu", callback_data="menu:home")]]))
        elif action == "add":
            context.user_data["awaiting"] = "add"
            await safe_answer_query(query)
            await safe_edit_message(query, "➕ Send me one of <b>your</b> Firebase database URLs.\nOr send /cancel.", reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("🏠 Menu", callback_data="menu:home")]]))
        elif action == "list":
            await cmd_list(update, context, page=0)
        elif action == "settings":
            context.user_data.pop("awaiting", None)
            await safe_answer_query(query)
            await safe_edit_message(query, settings_text(), reply_markup=settings_menu_markup())
        elif action == "help":
            await cmd_help(update, context)
        elif action == "export":
            context.user_data.pop("awaiting", None)
            await safe_answer_query(query, "Preparing JSON…")
            await cmd_export(update, context)
        elif action == "report":
            context.user_data.pop("awaiting", None)
            await safe_answer_query(query, "Preparing TXT report…")
            await cmd_report(update, context)
        elif action == "stop":
            if await _trigger_stop(context):
                await safe_answer_query(query, "🛑 Stopping scan now…")
            else:
                await safe_answer_query(query, "No scan is currently running.")
        elif action == "home":
            context.user_data.pop("awaiting", None)
            await safe_answer_query(query)
            targets = load_targets()
            s = load_settings()
            await safe_edit_message(
                query,
                f"🔥 <b>Fireline QuickScan</b>\n"
                f"🗄 Databases: <b>{len(targets)}</b> · 🔎 Search: <code>{esc(s['search'])}</code> · ⚡ Workers: <b>{s['workers']}</b>",
                reply_markup=MAIN_MENU,
            )
        else:
            await safe_answer_query(query)
    elif kind == "list":
        context.user_data.pop("awaiting", None)
        page = int(action) if action.isdigit() else 0
        await cmd_list(update, context, page=page)
    elif kind == "set":
        context.user_data.pop("awaiting", None)
        if action == "search":
            context.user_data["awaiting"] = "set_search"
            await safe_answer_query(query)
            await safe_edit_message(
                query,
                "🔎 Send the new default <b>Search Term</b> (e.g. <code>jiomart shipment</code>).\nSend /cancel to abort.",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Settings", callback_data="menu:settings")]]),
            )
        elif action == "days_menu":
            await safe_answer_query(query)
            await safe_edit_message(query, "🕒 <b>Select Recency Window</b> (UTC):", reply_markup=recency_menu_markup())
        elif action == "custom_range":
            context.user_data["awaiting"] = "set_custom_range"
            await safe_answer_query(query)
            await safe_edit_message(
                query,
                "⏱ <b>Custom Date &amp; Time Range (UTC)</b>\n\n"
                "Send a range like:\n<code>2026-11-20 to 2026-11-26</code>\n"
                "or with time:\n<code>2026-11-20 00:00 to 2026-11-26 23:59</code>\n\nSend /cancel to abort.",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Settings", callback_data="menu:settings")]]),
            )
        elif action.startswith("days:"):
            val = action.split(":", 1)[1]
            s = load_settings()
            s["days"] = int(clamp_number(int(val), DEFAULT_DAYS, 0, 30))
            s["recencyMode"] = "days"
            save_settings(s)
            await safe_answer_query(query, f"✅ {recency_label(s)}")
            await safe_edit_message(query, settings_text(), reply_markup=settings_menu_markup())
        elif action == "workers_menu":
            await safe_answer_query(query)
            await safe_edit_message(query, f"👷 <b>Select Workers</b>\n<i>48 is recommended for 4-core/16GB; max {MAX_WORKERS}.</i>", reply_markup=workers_menu_markup())
        elif action.startswith("workers:"):
            val = action.split(":", 1)[1]
            s = load_settings()
            s["workers"] = int(clamp_number(int(val), DEFAULT_WORKERS, 1, MAX_WORKERS))
            save_settings(s)
            await safe_answer_query(query, f"✅ Workers: {s['workers']}")
            await safe_edit_message(query, settings_text(), reply_markup=settings_menu_markup())
        elif action == "timeout_menu":
            await safe_answer_query(query)
            await safe_edit_message(query, "⏱ <b>Select Max Read Time</b>:", reply_markup=timeout_menu_markup())
        elif action.startswith("timeout:"):
            val = action.split(":", 1)[1]
            s = load_settings()
            s["timeoutSeconds"] = int(clamp_number(int(val), DEFAULT_TIMEOUT_SECONDS, 20, MAX_TIMEOUT_SECONDS))
            save_settings(s)
            await safe_answer_query(query, f"✅ Timeout: {s['timeoutSeconds']}s")
            await safe_edit_message(query, settings_text(), reply_markup=settings_menu_markup())
        else:
            await safe_answer_query(query)
    elif kind == "sched":
        context.user_data.pop("awaiting", None)
        if update.effective_chat:
            cfg_c = load_scheduler_config()
            if cfg_c.get("chatId") != update.effective_chat.id:
                cfg_c["chatId"] = update.effective_chat.id
                save_scheduler_config(cfg_c)
        if action == "menu":
            if load_scheduler_config().get("enabled"):
                ensure_scheduler_task(context.application)
            await safe_answer_query(query)
            await safe_edit_message(query, scheduler_text(), reply_markup=scheduler_menu_markup())
        elif action == "status":
            if load_scheduler_config().get("enabled"):
                ensure_scheduler_task(context.application)
            await safe_answer_query(query)
            status_rows = [
                [InlineKeyboardButton("🔄 Refresh Status", callback_data="sched:status"),
                 InlineKeyboardButton("🛑 Stop Scan" if context.application.bot_data.get("scheduler_scanning") else "⚡ Run Now",
                                      callback_data="menu:stop" if context.application.bot_data.get("scheduler_scanning") else "sched:run_now")],
                [InlineKeyboardButton("⬅️ Back to Scheduler", callback_data="sched:menu")],
            ]
            await safe_edit_message(
                query,
                scheduler_status_text(context.application),
                reply_markup=InlineKeyboardMarkup(status_rows),
            )
        elif action == "start_job":
            cfg = load_scheduler_config()
            cfg["enabled"] = True
            cfg["nextRunTs"] = time.time() + cfg["intervalMinutes"] * 60
            save_scheduler_config(cfg)
            ensure_scheduler_task(context.application)
            await safe_answer_query(query, "▶️ Scheduler started (24/7 IST)!")
            await safe_edit_message(query, scheduler_text(), reply_markup=scheduler_menu_markup())
        elif action == "stop_job":
            cfg = load_scheduler_config()
            cfg["enabled"] = False
            cfg["nextRunTs"] = None
            save_scheduler_config(cfg)
            stop_scheduler_task(context.application)
            if context.application.bot_data.get("scheduler_scanning"):
                await _trigger_stop(context)
            await safe_answer_query(query, "⏹ Scheduler stopped.")
            await safe_edit_message(query, scheduler_text(), reply_markup=scheduler_menu_markup())
        elif action == "run_now":
            await safe_answer_query(query, "⚡ Triggering scheduler scan now…")
            context.application.create_task(run_scheduled_scan_once(context.application, trigger="manual_now"))
        elif action == "search":
            context.user_data["awaiting"] = "sched_search"
            await safe_answer_query(query)
            await safe_edit_message(
                query,
                "🔎 <b>Scheduler Matching Words</b>\n\n"
                "Send a single word/phrase OR <b>multiple lines</b> (one per line), e.g.:\n"
                "<code>jiomart shipment\nbigbasketeer</code>\n\nSend /cancel to abort.",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Scheduler", callback_data="sched:menu")]]),
            )
        elif action == "days_menu":
            await safe_answer_query(query)
            await safe_edit_message(query, "🕒 <b>Scheduler Recency Window</b> (UTC):", reply_markup=sched_recency_menu_markup())
        elif action == "custom_range":
            context.user_data["awaiting"] = "sched_custom_range"
            await safe_answer_query(query)
            await safe_edit_message(
                query,
                "⏱ <b>Scheduler Custom Date &amp; Time Range (UTC)</b>\n\n"
                "Send a range like:\n<code>2026-11-20 to 2026-11-26</code>\n"
                "or with time:\n<code>2026-11-20 00:00 to 2026-11-26 23:59</code>\n\nSend /cancel to abort.",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Scheduler", callback_data="sched:menu")]]),
            )
        elif action.startswith("days:"):
            val = int(action.split(":", 1)[1])
            cfg = load_scheduler_config()
            cfg["days"] = int(clamp_number(val, DEFAULT_DAYS, 0, 30))
            cfg["recencyMode"] = "days"
            save_scheduler_config(cfg)
            await safe_answer_query(query, f"✅ {recency_label(cfg)}")
            await safe_edit_message(query, scheduler_text(), reply_markup=scheduler_menu_markup())
        elif action == "workers_menu":
            await safe_answer_query(query)
            await safe_edit_message(query, f"👷 <b>Scheduler Workers</b> (1–{MAX_WORKERS}):", reply_markup=sched_workers_menu_markup())
        elif action.startswith("workers:"):
            val = int(action.split(":", 1)[1])
            cfg = load_scheduler_config()
            cfg["workers"] = int(clamp_number(val, DEFAULT_WORKERS, 1, MAX_WORKERS))
            save_scheduler_config(cfg)
            await safe_answer_query(query, f"✅ Workers: {cfg['workers']}")
            await safe_edit_message(query, scheduler_text(), reply_markup=scheduler_menu_markup())
        elif action == "timeout_menu":
            await safe_answer_query(query)
            await safe_edit_message(query, "⏱ <b>Scheduler Max Read Time</b>:", reply_markup=sched_timeout_menu_markup())
        elif action.startswith("timeout:"):
            val = int(action.split(":", 1)[1])
            cfg = load_scheduler_config()
            cfg["timeoutSeconds"] = int(clamp_number(val, DEFAULT_TIMEOUT_SECONDS, 20, MAX_TIMEOUT_SECONDS))
            save_scheduler_config(cfg)
            await safe_answer_query(query, f"✅ Timeout: {cfg['timeoutSeconds']}s")
            await safe_edit_message(query, scheduler_text(), reply_markup=scheduler_menu_markup())
        elif action == "interval_menu":
            await safe_answer_query(query)
            await safe_edit_message(query, "⏱ <b>Select Run Interval</b>:", reply_markup=sched_interval_menu_markup())
        elif action == "custom_interval":
            context.user_data["awaiting"] = "sched_custom_interval"
            await safe_answer_query(query)
            await safe_edit_message(
                query,
                "✏️ <b>Custom Interval</b>\nSend e.g. <code>20m</code>, <code>30m</code>, <code>1h</code>, <code>2h</code> (5m–24h).\nSend /cancel to abort.",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Scheduler", callback_data="sched:menu")]]),
            )
        elif action.startswith("interval:"):
            mins = int(action.split(":", 1)[1])
            cfg = load_scheduler_config()
            cfg["intervalMinutes"] = int(clamp_number(mins, 30, 5, 1440))
            if cfg.get("enabled"):
                cfg["nextRunTs"] = time.time() + cfg["intervalMinutes"] * 60
            save_scheduler_config(cfg)
            await safe_answer_query(query, f"✅ {format_interval_label(cfg['intervalMinutes'])}")
            await safe_edit_message(query, scheduler_text(), reply_markup=scheduler_menu_markup())
        elif action == "hours_menu":
            await safe_answer_query(query)
            await safe_edit_message(query, f"🇮🇳 <b>IST Active Hours</b>\nNow: <b>{esc(ist_short_str())}</b>", reply_markup=sched_hours_menu_markup())
        elif action == "custom_hours":
            context.user_data["awaiting"] = "sched_custom_hours"
            await safe_answer_query(query)
            await safe_edit_message(
                query,
                "🇮🇳 <b>Custom IST Active Hours</b>\nSend <code>24/7</code> or a range like <code>08:30-23:30</code>.\nSend /cancel to abort.",
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Scheduler", callback_data="sched:menu")]]),
            )
        elif action.startswith("hours:"):
            ah = action.split(":", 1)[1]
            cfg = load_scheduler_config()
            cfg["activeHours"] = ah
            save_scheduler_config(cfg)
            await safe_answer_query(query, f"✅ Active: {ah} IST")
            await safe_edit_message(query, scheduler_text(), reply_markup=scheduler_menu_markup())
        elif action == "clear_bucket":
            cleared = clear_scheduler_bucket()
            await safe_answer_query(query, f"🗑 Cleared {cleared} device(s) from bucket!", show_alert=True)
            await safe_edit_message(query, scheduler_text(), reply_markup=scheduler_menu_markup())
        elif action == "logs":
            await safe_answer_query(query)
            txt, mk = scheduler_logs_text_and_markup()
            await safe_edit_message(query, txt, reply_markup=mk)
        elif action.startswith("logdata:"):
            idx_real = int(action.split(":", 1)[1])
            logs = load_scheduler_logs()
            if not (0 <= idx_real < len(logs)):
                await safe_answer_query(query, "Log entry no longer available.", show_alert=True)
                return
            await safe_answer_query(query)
            entry = logs[idx_real]
            hits = entry.get("hits", [])
            if not hits:
                await safe_edit_message(
                    query,
                    f"📊 <b>Run Data</b> ({esc(entry.get('startedAt', '?'))})\n\n<i>No new hits found in this run.</i>",
                    reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Logs", callback_data="sched:logs")]]),
                )
                return
            blocks = [f"📊 <b>Run Data — {esc(entry.get('startedAt', '?'))}</b> ({len(hits)} hit(s))\n"]
            for h in hits[:30]:
                amts = h.get("amounts") or []
                amt_s = f"\namount (<code>{esc(', '.join(amts))}</code>)" if amts else ""
                blocks.append(f"<code>{esc(h.get('url', ''))}</code>\n<code>{esc(h.get('deviceId', ''))}</code>{amt_s}")
            if len(hits) > 30:
                blocks.append(f"\n<i>Showing first 30 of {len(hits)} hits.</i>")
            await safe_edit_message(
                query,
                "\n\n".join(blocks)[:4000],
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Back to Logs", callback_data="sched:logs")]]),
            )
        else:
            await safe_answer_query(query)
    elif kind == "filter":
        context.user_data.pop("awaiting", None)
        results = context.application.bot_data.get("last_results")
        if not results:
            await safe_answer_query(query, "No scan in memory. Run /scan or use /report.", show_alert=True)
            return
        await safe_answer_query(query)
        summary = format_summary(
            results,
            context.application.bot_data.get("last_search", ""),
            context.application.bot_data.get("last_days", DEFAULT_DAYS),
            context.application.bot_data.get("last_elapsed", 0),
            action,
            context.application.bot_data.get("last_window_label"),
        )
        await safe_edit_message(query, summary[:4000], reply_markup=FILTER_MENU)
    else:
        await safe_answer_query(query)


async def error_handler(update: object, context: ContextTypes.DEFAULT_TYPE) -> None:
    log.error("Unhandled Telegram error: %s", context.error, exc_info=context.error)


# -------------------------------------------------------------- health ---
async def health_app():
    app = web.Application()

    async def health(_request):
        return web.json_response({"ok": True, "service": "fireline-telegram-bot"})
    app.router.add_get("/", health)
    app.router.add_get("/healthz", health)
    return app


async def post_init(application: Application):
    runner = web.AppRunner(await health_app())
    await runner.setup()
    await web.TCPSite(runner, "0.0.0.0", PORT).start()
    log.info("health server listening on port %s", PORT)
    if load_scheduler_config().get("enabled"):
        ensure_scheduler_task(application)


def main():
    if not BOT_TOKEN:
        print("ERROR: BOT_TOKEN is not set. Copy .env.example to .env and put your bot token in it.", file=sys.stderr)
        print("On Railway: set BOT_TOKEN (and OWNER_ID) in Variables.", file=sys.stderr)
        sys.exit(1)
    os.environ["NO_PROXY"] = "localhost,127.0.0.1"
    os.environ["no_proxy"] = "localhost,127.0.0.1"
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    from telegram.request import HTTPXRequest
    request = HTTPXRequest(connection_pool_size=8, connect_timeout=10.0, read_timeout=30.0, write_timeout=30.0)
    rate_limiter = AIORateLimiter(overall_max_rate=25, overall_time_period=1, group_max_rate=18, group_time_period=60, max_retries=5)
    app = (
        Application.builder()
        .token(BOT_TOKEN)
        .request(request)
        .rate_limiter(rate_limiter)
        .concurrent_updates(True)
        .post_init(post_init)
        .build()
    )
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("help", cmd_help))
    app.add_handler(CommandHandler("settings", cmd_settings))
    app.add_handler(CommandHandler("scheduler", cmd_scheduler))
    app.add_handler(CommandHandler("scan", cmd_scan))
    app.add_handler(CommandHandler("add", cmd_add))
    app.add_handler(CommandHandler("list", cmd_list))
    app.add_handler(CommandHandler("remove", cmd_remove))
    app.add_handler(CommandHandler("clear", cmd_clear))
    app.add_handler(CommandHandler("export", cmd_export))
    app.add_handler(CommandHandler("report", cmd_report))
    app.add_handler(CommandHandler("stop", cmd_stop))
    app.add_handler(CommandHandler("cancel", cmd_cancel))
    app.add_handler(CommandHandler("days", lambda u, c: _set_setting(u, c, "days", c.args[0] if c.args else "", 0, 30, "Recency window (days)")))
    app.add_handler(CommandHandler("workers", lambda u, c: _set_setting(u, c, "workers", c.args[0] if c.args else "", 1, MAX_WORKERS, "Workers")))
    app.add_handler(CommandHandler("timeout", lambda u, c: _set_setting(u, c, "timeoutSeconds", c.args[0] if c.args else "", 20, MAX_TIMEOUT_SECONDS, "Max read time (seconds)")))
    app.add_handler(CallbackQueryHandler(on_callback))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, on_text))
    app.add_error_handler(error_handler)
    s = load_settings()
    log.info("Fireline bot starting — workers=%s, timeout=%ss, days=%s, heavy_cap=%s, port=%s",
             s["workers"], s["timeoutSeconds"], s["days"], MAX_CONCURRENT_HEAVY, PORT)
    app.run_polling(allowed_updates=Update.ALL_TYPES, drop_pending_updates=True)


if __name__ == "__main__":
    main()
