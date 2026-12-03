#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""
trading_secretary.py  --  hardened EGX (Egyptian Exchange) trading secretary
==========================================================================

What it does
------------
* Watches every stock in your Google Sheet with REAL-TIME EGP prices from TradingView
  (`tradingview-ta`), protected by price sanity guards (scale / currency / stale-quote checks).
  Thander is NOT used as a price feed - you execute manually there.
* During active EGX hours only (Cairo time, Sun-Thu) it raises live Telegram alerts:
  profit-taking, rebound setups and rotation ideas.  Guidance is fee-aware (net P&L, breakeven,
  price levels) and always one of four manual stances: Hold / Trim / Take Profit / Watch / Wait / Rotate.
  It never recommends stop-loss orders or any automated execution.
* News is collected, de-duplicated and filtered SILENTLY in the background all day.  You get ONE
  consolidated End-of-Day and/or Pre-Market digest: what matters vs. noise, impact and affected
  tickers/sectors, and a strict 5-state market outlook
  (Bullish | Bearish | Choppy / Volatile | Flat / Quiet | Sharp Spike).
* All user-facing text is English.

Analysis engines (every analysis states which one produced it)
--------------------------------------------------------------
    1. DeepSeek     (DEEPSEEK_API_KEY,   DEEPSEEK_BASE_URL,   DEEPSEEK_MODEL)
    2. OpenRouter   (OPENROUTER_API_KEY, OPENROUTER_BASE_URL, OPENROUTER_MODEL)
    3. Groq         (GROQ_API_KEY,       GROQ_BASE_URL,       GROQ_MODEL)
    4. Rule-Based   deterministic quant engine - used only if all three LLM tiers fail, time out
                    or are not configured.

Hang-proof / crash-proof design
-------------------------------
Every external call (TradingView, yfinance, Google Sheets, LLM APIs, Telegram, RSS) has an explicit
timeout AND a hard wall-clock cap (the call runs in a daemon thread that is abandoned if it overruns).
State files are written atomically (temp file + fsync + os.replace) and flushed on Ctrl+C.

Secrets are NEVER hard-coded.  Put them in environment variables or in a `.env` next to this script:

    TELEGRAM_BOT_TOKEN=...          TELEGRAM_CHAT_ID=...
    DEEPSEEK_API_KEY=...            DEEPSEEK_BASE_URL=https://api.deepseek.com/v1   DEEPSEEK_MODEL=deepseek-chat
    OPENROUTER_API_KEY=...          OPENROUTER_BASE_URL=https://openrouter.ai/api/v1  OPENROUTER_MODEL=openrouter/auto
    GROQ_API_KEY=...                GROQ_BASE_URL=https://api.groq.com/openai/v1      GROQ_MODEL=llama-3.3-70b-versatile

Digest settings (all optional)
------------------------------
    DIGEST_MODES=eod,premarket      which digests to send (eod, premarket, or both; "off" disables)
    DIGEST_EOD_TIME=14:45           Cairo time of the End-of-Day digest (trading days)
    DIGEST_PREMARKET_TIME=09:15     Cairo time of the Pre-Market digest (trading days)
    DIGEST_GRACE_MINUTES=180        late-start window: still send a missed digest within this time
    DIGEST_MAX_ITEMS=8              maximum "What matters" items per digest

Price policy (EGP correctness) - all optional
---------------------------------------------
    YF_BLOCKLIST=ORAS   TICKER_SOURCE_OVERRIDES=ORAS=tradingview;ETEL=tradingview,yfinance
    PRICE_SOURCE_ORDER=tradingview,yfinance   TV_SCREENERS=egypt   TV_EXCHANGE=EGX   TV_SYMBOL_MAP=ABC=ABCD
    SANITY_HISTORY_TOL_PCT=25  SANITY_SHEET_TOL_PCT=60  SANITY_SCALE_RATIO=2.5

Quick usage
-----------
    python trading_secretary.py --self-test                  # offline unit checks
    python trading_secretary.py --check-only                 # prices + signals + rule-based analysis, sends NOTHING
    python trading_secretary.py --once --dry-run             # one full pass (incl. on-demand digest), prints instead of sending
    python trading_secretary.py --once                       # one full pass, REAL Telegram
    python trading_secretary.py --reset-history ORAS         # drop a ticker's polluted price history (no name = all)
    python trading_secretary.py --digest eod --dry-run       # preview the End-of-Day digest now
    python trading_secretary.py                              # production: live alerts during EGX hours + scheduled digests
"""
from __future__ import annotations

import argparse
import hashlib
import html
import json
import os
import queue
import re
import signal
import statistics
import sys
import threading
import time
import traceback
import xml.etree.ElementTree as ET
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import date, datetime, time as dtime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any, Callable, Optional
from urllib.parse import quote_plus

# --------------------------------------------------------------------------
# Console must never crash on Arabic / emoji (Windows cp1252 consoles etc.)
# --------------------------------------------------------------------------
for _stream in (sys.stdout, sys.stderr):
    try:
        _stream.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[attr-defined]
    except Exception:
        pass

# --------------------------------------------------------------------------
# Third-party imports (all optional except requests -> degrade gracefully)
# --------------------------------------------------------------------------
try:
    import requests
except Exception:  # pragma: no cover
    print("FATAL: the 'requests' package is required:  pip install requests")
    sys.exit(2)

try:
    from tradingview_ta import TA_Handler, Interval
    HAVE_TV = True
except Exception:
    TA_Handler = Interval = None  # type: ignore
    HAVE_TV = False

try:
    import gspread
    from google.oauth2.service_account import Credentials
    HAVE_GSPREAD = True
except Exception:
    gspread = Credentials = None  # type: ignore
    HAVE_GSPREAD = False


try:
    import yfinance as yf
except Exception:
    yf = None

try:
    import logging
    logging.getLogger("yfinance").setLevel(logging.CRITICAL)
    logging.getLogger("peewee").setLevel(logging.CRITICAL)
except Exception:
    pass

BASE_DIR = Path(__file__).resolve().parent


# ==========================================================================
# 0. CONFIGURATION  (environment variables / .env override every default)
# ==========================================================================
def _load_dotenv(path: Path) -> None:
    """Tiny .env loader (no python-dotenv dependency). Existing env vars win."""
    try:
        if not path.exists():
            return
        for line in path.read_text(encoding="utf-8-sig").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            k, v = k.strip(), v.strip().strip('"').strip("'")
            if k and k not in os.environ:
                os.environ[k] = v
    except Exception:
        pass


_load_dotenv(BASE_DIR / ".env")


def _env(name: str, default: str = "") -> str:
    v = os.environ.get(name)
    if v is None:
        return default
    v = v.strip()
    return v if v else default


def _env_float(name: str, default: float) -> float:
    try:
        return float(_env(name, str(default)))
    except Exception:
        return default


def _env_int(name: str, default: int) -> int:
    try:
        return int(float(_env(name, str(default))))
    except Exception:
        return default


def _env_bool(name: str, default: bool = False) -> bool:
    v = _env(name, "1" if default else "0").lower()
    return v in ("1", "true", "yes", "y", "on")


KNOWN_SOURCES = ("tradingview", "yfinance", "cache", "sheet")


def _env_list(name: str, default: str = "") -> list[str]:
    return [x.strip() for x in re.split(r"[,;|\s]+", _env(name, default)) if x.strip()]


def parse_sources(text: str) -> list[str]:
    """'tradingview, yfinance' -> ['tradingview','yfinance'] (unknown names dropped, no duplicates)."""
    out: list[str] = []
    for part in re.split(r"[,+|\s]+", text or ""):
        part = part.strip().lower()
        if part in KNOWN_SOURCES and part not in out:
            out.append(part)
    return out


def parse_source_overrides(text: str) -> dict[str, list[str]]:
    """'ORAS=tradingview;ETEL=tradingview,yfinance' -> {'ORAS': ['tradingview'], 'ETEL': [...]}"""
    out: dict[str, list[str]] = {}
    for item in re.split(r"[;\n]+", text or ""):
        if "=" not in item:
            continue
        k, v = item.split("=", 1)
        k, srcs = k.strip().upper(), parse_sources(v)
        if k and srcs:
            out[k] = srcs
    return out


def parse_symbol_map(text: str) -> dict[str, str]:
    """'ABC=ABCD;X=Y' -> {'ABC': 'ABCD', 'X': 'Y'}  (sheet ticker -> TradingView symbol)."""
    out: dict[str, str] = {}
    for item in re.split(r"[;,\n]+", text or ""):
        if "=" in item:
            k, v = item.split("=", 1)
            if k.strip() and v.strip():
                out[k.strip().upper()] = v.strip().upper()
    return out


# ---- secrets (NO hard-coded defaults) ------------------------------------
# ---- LLM fallback chain (OpenAI-compatible Chat Completions) -------------------------------
DEEPSEEK_API_KEY = _env("DEEPSEEK_API_KEY")
DEEPSEEK_BASE_URL = _env("DEEPSEEK_BASE_URL", "https://api.deepseek.com/v1")
DEEPSEEK_MODEL = _env("DEEPSEEK_MODEL", "deepseek-chat")
OPENROUTER_API_KEY = _env("OPENROUTER_API_KEY")
OPENROUTER_BASE_URL = _env("OPENROUTER_BASE_URL", "https://openrouter.ai/api/v1")
OPENROUTER_MODEL = _env("OPENROUTER_MODEL", "openrouter/auto")
GROQ_API_KEY = _env("GROQ_API_KEY")
GROQ_BASE_URL = _env("GROQ_BASE_URL", "https://api.groq.com/openai/v1")
GROQ_MODEL = _env("GROQ_MODEL", "llama-3.3-70b-versatile")
TELEGRAM_BOT_TOKEN = _env("TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = _env("TELEGRAM_CHAT_ID")

# ---- Google Sheet ---------------------------------------------------------
SERVICE_ACCOUNT_FILE = _env("SERVICE_ACCOUNT_FILE", "service_account.json")
SPREADSHEET_ID = _env("SPREADSHEET_ID", "1ohn4We3mc4nCZzxNusHri34peyttsHXbb_jP8bDYwjU")
WORKSHEET_NAME = _env("WORKSHEET_NAME", "")  # legacy single-tab; "" = first sheet
# Tabs scanned by the monitor (comma separated). First-listed tab wins on conflicts.
WORKSHEET_NAMES = [s.strip() for s in _env("WORKSHEET_NAMES", "Active_Positions,Watchlist_20Plus").split(",") if s.strip()]
SHEET_FALLBACK_XLSX = _env("SHEET_FALLBACK_XLSX", "")  # optional offline copy of the sheet
SHEET_REFRESH_SECONDS = _env_float("SHEET_REFRESH_SECONDS", 300.0)

# ---- timeouts (seconds) ----------------------------------------------------
LOOP_INTERVAL_SECONDS = _env_float("LOOP_INTERVAL_SECONDS", 5.0)
CYCLE_PRICE_BUDGET_SECONDS = _env_float("CYCLE_PRICE_BUDGET_SECONDS", 3.5)
TV_TIMEOUT = 8.0
YF_TIMEOUT = 10.0
SHEET_TIMEOUT = 12.0
LLM_TIMEOUT = _env_float("LLM_TIMEOUT", 25.0)
TELEGRAM_TIMEOUT = 10.0
NEWS_TIMEOUT = 8.0
HARD_CAP_MARGIN = 3.0            # hard wall-clock cap = timeout + margin
PRICE_CALL_BUDGET_SECONDS = 12.0  # max total time spent on ONE ticker
MAX_ABANDONED_THREADS = 40        # circuit: too many hung calls -> refuse new ones

# ---- price engine ------------------------------------------------------------
PRICE_REFRESH_SECONDS = _env_float("PRICE_REFRESH_SECONDS", 15.0)  # per-stock refresh (round-robin)
MAX_PRICE_FETCHES_PER_CYCLE = _env_int("MAX_PRICE_FETCHES_PER_CYCLE", 12)
PRICE_WORKERS = _env_int("PRICE_WORKERS", 6)
PRICE_MAX_AGE_SECONDS = _env_float("PRICE_MAX_AGE_SECONDS", 90.0)  # older quotes can't trigger signals
PRICE_MAX_JUMP_PCT = _env_float("PRICE_MAX_JUMP_PCT", 18.0)        # bad-tick filter
TV_RETRIES = 2
YF_TRY_BARE_SYMBOL = _env_bool("YF_TRY_BARE_SYMBOL", False)  # bare tickers may hit US stocks!

# ---- price source policy + sanity guard (EGP correctness) ------------------------
PRICE_SOURCE_ORDER = parse_sources(_env("PRICE_SOURCE_ORDER", "tradingview,yfinance")) or ["tradingview", "yfinance"]
YF_BLOCKLIST = {t.upper() for t in _env_list("YF_BLOCKLIST", "ORAS")}   # yfinance never used for these
TICKER_SOURCE_OVERRIDES = parse_source_overrides(_env("TICKER_SOURCE_OVERRIDES", ""))
TRUSTED_PRICE_SOURCES = set(_env_list("TRUSTED_PRICE_SOURCES", "tradingview,injected"))
TV_SCREENERS = _env_list("TV_SCREENERS", "egypt") or ["egypt"]            # EGX lives on the 'egypt' screener
TV_EXCHANGE = _env("TV_EXCHANGE", "EGX")
TV_SYMBOL_MAP = parse_symbol_map(_env("TV_SYMBOL_MAP", ""))
YF_MAX_STALE_DAYS = _env_int("YF_MAX_STALE_DAYS", 5)
PRICE_MIN_EGP = _env_float("PRICE_MIN_EGP", 0.05)
PRICE_MAX_EGP = _env_float("PRICE_MAX_EGP", 50000.0)
SANITY_ENABLED = _env_bool("PRICE_SANITY_ENABLED", True)
SANITY_HISTORY_POINTS = _env_int("SANITY_HISTORY_POINTS", 20)
SANITY_MIN_HISTORY_POINTS = _env_int("SANITY_MIN_HISTORY_POINTS", 3)
SANITY_HISTORY_TOL_PCT = _env_float("SANITY_HISTORY_TOL_PCT", 25.0)
SANITY_SHEET_TOL_PCT = _env_float("SANITY_SHEET_TOL_PCT", 60.0)
SANITY_SCALE_RATIO = _env_float("SANITY_SCALE_RATIO", 2.5)      # >= x2.5 or <= /2.5 => wrong scale/currency
UNVERIFIED_CONFIRM_TICKS = _env_int("UNVERIFIED_CONFIRM_TICKS", 3)

# ---- history ------------------------------------------------------------------
HISTORY_FILE = BASE_DIR / "price_history.json"
STATE_FILE = BASE_DIR / "alert_state.json"
SHEET_CACHE_FILE = BASE_DIR / "sheet_cache.json"
HISTORY_KEEP_DAYS = 14
HISTORY_MIN_GAP_SECONDS = _env_float("HISTORY_MIN_GAP_SECONDS", 180.0)
HISTORY_MAX_POINTS = _env_int("HISTORY_MAX_POINTS", 2500)
HISTORY_FLUSH_SECONDS = 30.0
STATE_FLUSH_SECONDS = 15.0

# ---- signal thresholds ---------------------------------------------------------
FEE_RATE = _env_float("FEE_RATE", 0.002)                 # per-leg commission assumption (0.2 %)
DEFAULT_FEE_DRAG_PCT = _env_float("DEFAULT_FEE_DRAG_PCT", 0.6)
ROOM_BUFFER_PCT = _env_float("ROOM_BUFFER_PCT", 0.5)
PROFIT_TARGET_PCT = _env_float("PROFIT_TARGET_PCT", 4.0)
TRAIL_PCT = _env_float("TRAIL_PCT", 1.5)
RESISTANCE_TOUCH_PCT = _env_float("RESISTANCE_TOUCH_PCT", 0.3)
WEEKLY_HIGH_MIN_STEP_PCT = _env_float("WEEKLY_HIGH_MIN_STEP_PCT", 0.1)
DIP_NEAR_SUPPORT_PCT = _env_float("DIP_NEAR_SUPPORT_PCT", 1.0)
DIP_PULLBACK_PCT = _env_float("DIP_PULLBACK_PCT", 3.0)
DIP_BELOW_REF_PCT = _env_float("DIP_BELOW_REF_PCT", 2.0)
SUPPORT_BREAK_PCT = _env_float("SUPPORT_BREAK_PCT", 1.5)
ROTATION_MIN_GAIN_PCT = _env_float("ROTATION_MIN_GAIN_PCT", 2.5)
MIN_HISTORY_POINTS_FOR_HIGH = _env_int("MIN_HISTORY_POINTS_FOR_HIGH", 5)
MIN_HISTORY_SPAN_SECONDS = _env_float("MIN_HISTORY_SPAN_SECONDS", 1800.0)

# ---- alert cooldowns / throttles -------------------------------------------------
SELL_COOLDOWN = _env_float("SELL_COOLDOWN", 1800.0)
SELL_ESCALATE_PCT = 1.0
DIP_COOLDOWN = _env_float("DIP_COOLDOWN", 3600.0)
DIP_ESCALATE_PCT = 2.0
ROTATION_COOLDOWN = _env_float("ROTATION_COOLDOWN", 14400.0)
NEWS_COOLDOWN = 12 * 3600.0
TEXT_DEDUPE_SECONDS = 6 * 3600.0
MAX_ALERTS_PER_CYCLE = 3
MAX_ALERTS_PER_HOUR = _env_int("MAX_ALERTS_PER_HOUR", 30)
ALERT_QUEUE_SIZE = 200
TELEGRAM_MIN_GAP_SECONDS = 1.2
TELEGRAM_RETRIES = 3

# ---- LLM tuning ------------------------------------------------------------------------------
LLM_ENABLED = _env_bool("LLM_ENABLED", True)
LLM_CHAIN = [x.lower() for x in _env_list("LLM_CHAIN", "deepseek,openrouter,groq")] or ["deepseek", "openrouter", "groq"]
LLM_RETRIES = 2
LLM_MIN_INTERVAL_SECONDS = _env_float("LLM_MIN_INTERVAL_SECONDS", 2.0)      # per provider
LLM_MAX_CALLS_PER_HOUR = _env_int("LLM_MAX_CALLS_PER_HOUR", 120)            # per provider
LLM_CAN_VETO = _env_bool("LLM_CAN_VETO", True)                              # low-conviction weak signals are dropped
LLM_BACKOFF_BASE = _env_float("LLM_BACKOFF_BASE", 30.0)                     # exponential: base * 2^(streak-1)
LLM_BACKOFF_CAP = _env_float("LLM_BACKOFF_CAP", 900.0)
LLM_WAIT_TURN_SECONDS = _env_float("LLM_WAIT_TURN_SECONDS", 10.0)
RULES_CAN_VETO = _env_bool("RULES_CAN_VETO", False)             # rule-based engine never drops alerts by default
TECH_ENABLED = _env_bool("TECH_ENABLED", True)                  # daily TradingView technicals for the analyst
TECH_TTL_SECONDS = _env_float("TECH_TTL_SECONDS", 900.0)

# ---- news (silent accumulation -> digest) ---------------------------------------------------------
NEWS_ENABLED = _env_bool("NEWS_ENABLED", True)
NEWS_TICK_SECONDS = _env_float("NEWS_TICK_SECONDS", 20.0)   # one feed polled per tick (round-robin)
NEWS_OFFHOURS_TICK_SECONDS = _env_float("NEWS_OFFHOURS_TICK_SECONDS", 60.0)
NEWS_MIN_SCORE = _env_float("NEWS_MIN_SCORE", 4.0)
NEWS_LLM_MIN_SCORE = _env_float("NEWS_LLM_MIN_SCORE", 7.0)
NEWS_MAX_AGE_HOURS = _env_float("NEWS_MAX_AGE_HOURS", 30.0)
NEWS_MAX_BYTES = 1_500_000
NEWS_EXTRA_FEEDS = _env("NEWS_EXTRA_FEEDS", "")  # "Name|https://url;Name2|https://url2"
NEWS_CLUSTER_WINDOW_SECONDS = _env_float("NEWS_CLUSTER_WINDOW_SECONDS", 120.0)  # wait this long so other outlets merge in
NEWS_CLUSTER_SIM = _env_float("NEWS_CLUSTER_SIM", 0.5)            # token-Jaccard threshold for "same story"
NEWS_MEMORY_SECONDS = _env_float("NEWS_MEMORY_SECONDS", 20 * 3600.0)  # same story seen again within this -> silently merged
NEWS_HIGH_SCORE = _env_float("NEWS_HIGH_SCORE", 9.0)             # generic items need this score to count as important
NEWS_FX_MOVE_PCT = _env_float("NEWS_FX_MOVE_PCT", 1.0)           # routine USD/EGP quotes matter only after this move
NEWS_LINKS = _env("NEWS_LINKS", "none").lower()                  # none | direct (short publisher links only)
NEWS_SECTOR_MAP = _env("NEWS_SECTOR_MAP", "")                    # "fertilizer=ABUK,MFPC;banks=COMI"
NEWS_BUCKET_FILE = BASE_DIR / "news_digest.json"
NEWS_BUCKET_KEEP_HOURS = _env_float("NEWS_BUCKET_KEEP_HOURS", 40.0)
_dm = {x.lower() for x in _env_list("DIGEST_MODES", "eod,premarket")}
DIGEST_MODES = {"eod", "premarket"} if (_dm & {"both", "all"}) else (_dm & {"eod", "premarket"})   # "off" -> empty set
DIGEST_EOD_TIME_STR = _env("DIGEST_EOD_TIME", "14:45")
DIGEST_PREMARKET_TIME_STR = _env("DIGEST_PREMARKET_TIME", "09:15")
DIGEST_GRACE_MINUTES = _env_float("DIGEST_GRACE_MINUTES", 180.0)
DIGEST_MAX_ITEMS = _env_int("DIGEST_MAX_ITEMS", 8)


# ---- session ---------------------------------------------------------------------------
EGX_OPEN_TIME_STR = _env("EGX_OPEN_TIME", "10:00")
EGX_CLOSE_TIME_STR = _env("EGX_CLOSE_TIME", "14:30")
EGX_TRADING_DAYS_STR = _env("EGX_TRADING_DAYS", "SUN,MON,TUE,WED,THU")
EGX_HOLIDAYS = {d.strip() for d in _env("EGX_HOLIDAYS", "").split(",") if d.strip()}  # YYYY-MM-DD
CYCLE_LOG_EVERY = max(1, _env_int("CYCLE_LOG_EVERY", 1))
SHUTDOWN_DRAIN_SECONDS = 6.0

# ---- runtime flags (set by CLI) -----------------------------------------------------------
DRY_RUN = _env_bool("DRY_RUN", False)
FORCE_MODE = _env_bool("RUN_OUTSIDE_MARKET_HOURS", False)
INJECTED_PRICES: dict[str, float] = {}
CHECK_ONLY = False   # --check-only: nothing is queued/sent and no repair writes happen

STOP = threading.Event()


# ==========================================================================
# 1. TIME, LOGGING, SMALL UTILITIES
# ==========================================================================
def _load_tz():
    try:
        from zoneinfo import ZoneInfo
        return ZoneInfo("Africa/Cairo"), True
    except Exception:
        return timezone(timedelta(hours=2), "EET"), False


CAIRO_TZ, TZ_OK = _load_tz()


def cairo_now() -> datetime:
    return datetime.now(CAIRO_TZ)


def _parse_hhmm(s: str, default: dtime) -> dtime:
    try:
        h, m = s.strip().split(":")
        return dtime(int(h), int(m))
    except Exception:
        return default


EGX_OPEN = _parse_hhmm(EGX_OPEN_TIME_STR, dtime(10, 0))
EGX_CLOSE = _parse_hhmm(EGX_CLOSE_TIME_STR, dtime(14, 30))
_DAY_MAP = {"MON": 0, "TUE": 1, "WED": 2, "THU": 3, "FRI": 4, "SAT": 5, "SUN": 6}
EGX_TRADING_WEEKDAYS = {_DAY_MAP[d.strip().upper()[:3]] for d in EGX_TRADING_DAYS_STR.split(",")
                        if d.strip().upper()[:3] in _DAY_MAP} or {6, 0, 1, 2, 3}


def is_trading_day(d: date) -> bool:
    return d.weekday() in EGX_TRADING_WEEKDAYS and d.isoformat() not in EGX_HOLIDAYS


def market_status(now: Optional[datetime] = None) -> tuple[bool, float]:
    """Return (is_open, seconds_until_next_open). Cairo time, Sun-Thu by default."""
    now = now or cairo_now()
    if is_trading_day(now.date()) and EGX_OPEN <= now.time().replace(tzinfo=None) < EGX_CLOSE:
        return True, 0.0
    for add in range(0, 15):
        d = now.date() + timedelta(days=add)
        if not is_trading_day(d):
            continue
        open_dt = datetime.combine(d, EGX_OPEN, tzinfo=now.tzinfo)
        if open_dt > now:
            return False, (open_dt - now).total_seconds()
    return False, 3600.0


def fmt_duration(sec: float) -> str:
    sec = int(max(0, sec))
    return f"{sec // 3600:02d}:{(sec % 3600) // 60:02d}:{sec % 60:02d}"


def scrub(text: Any) -> str:
    """Remove secrets from anything that gets printed (requests errors embed the bot URL!)."""
    s = str(text)
    for secret in (TELEGRAM_BOT_TOKEN, DEEPSEEK_API_KEY, OPENROUTER_API_KEY, GROQ_API_KEY):
        if secret and len(secret) > 6:
            s = s.replace(secret, "***")
    s = re.sub(r"bot\d{6,}:[A-Za-z0-9_\-]{20,}", "bot***", s)
    return s


_LOG_LOCK = threading.Lock()


def log(msg: Any, level: str = "INFO") -> None:
    try:
        line = f"[{cairo_now().strftime('%H:%M:%S')}] {level:<5} {scrub(msg)}"
        with _LOG_LOCK:
            print(line, flush=True)
    except Exception:
        pass


_LAST_LOGGED: dict[str, float] = {}


def log_throttled(key: str, msg: Any, level: str = "WARN", every: float = 60.0) -> None:
    """Log the same kind of message at most once per `every` seconds."""
    now = time.monotonic()
    if now - _LAST_LOGGED.get(key, -1e9) >= every:
        _LAST_LOGGED[key] = now
        log(msg, level)


def interruptible_sleep(seconds: float) -> None:
    """Sleep in short slices so Ctrl+C is handled immediately on Windows too."""
    end = time.monotonic() + seconds
    while not STOP.is_set():
        rem = end - time.monotonic()
        if rem <= 0:
            return
        time.sleep(min(0.25, rem))


class Stats:
    def __init__(self) -> None:
        self._d: dict[str, int] = defaultdict(int)
        self._l = threading.Lock()

    def inc(self, key: str, n: int = 1) -> None:
        with self._l:
            self._d[key] += n

    def get(self, key: str) -> int:
        with self._l:
            return self._d.get(key, 0)

    def snapshot(self) -> dict[str, int]:
        with self._l:
            return dict(self._d)


STATS = Stats()


# ==========================================================================
# 2. BOUNDED CALLS, CIRCUIT BREAKERS, ATOMIC JSON
# ==========================================================================
class CallTimeout(Exception):
    """Raised when an external call exceeded its hard wall-clock budget."""


_ABANDONED: set[threading.Thread] = set()
_ABANDONED_LOCK = threading.Lock()


def _abandoned_count() -> int:
    with _ABANDONED_LOCK:
        dead = [t for t in _ABANDONED if not t.is_alive()]
        for t in dead:
            _ABANDONED.discard(t)
        return len(_ABANDONED)


def run_with_timeout(fn: Callable, timeout: float, *args, label: str = "call", **kwargs):
    """
    Run fn(*args, **kwargs) in a daemon thread and wait at most `timeout` seconds.
    If it does not finish, the thread is ABANDONED (daemon -> never blocks exit)
    and CallTimeout is raised.  This is the last line of defence against libraries
    that ignore their own timeout arguments.
    """
    if _abandoned_count() >= MAX_ABANDONED_THREADS:
        STATS.inc("calls_refused")
        raise CallTimeout(f"{label}: too many hung calls ({MAX_ABANDONED_THREADS}); refusing new ones")
    box: dict[str, Any] = {}

    def target() -> None:
        try:
            box["v"] = fn(*args, **kwargs)
        except BaseException as e:  # noqa: BLE001 - propagate to caller thread
            box["e"] = e

    th = threading.Thread(target=target, daemon=True, name=f"call-{label}")
    th.start()
    th.join(timeout)
    if th.is_alive():
        with _ABANDONED_LOCK:
            _ABANDONED.add(th)
        STATS.inc("calls_timeout")
        raise CallTimeout(f"{label}: no result after {timeout:.0f}s")
    if "e" in box:
        raise box["e"]
    return box.get("v")


class CircuitBreaker:
    """After `threshold` consecutive failures the source is skipped for an exponentially growing time."""

    def __init__(self, name: str, threshold: int = 4, base: float = 20.0, cap: float = 300.0) -> None:
        self.name, self.threshold, self.base, self.cap = name, threshold, base, cap
        self.fails = 0
        self.trips = 0
        self.open_until = 0.0
        self._l = threading.Lock()

    def allow(self) -> bool:
        return time.monotonic() >= self.open_until

    def remaining(self) -> float:
        return max(0.0, self.open_until - time.monotonic())

    def ok(self) -> None:
        with self._l:
            self.fails = 0
            self.trips = 0
            self.open_until = 0.0

    def fail(self) -> None:
        with self._l:
            self.fails += 1
            if self.fails >= self.threshold:
                self.trips += 1
                cooldown = min(self.cap, self.base * (2 ** (self.trips - 1)))
                self.open_until = time.monotonic() + cooldown
                self.fails = 0
                log(f"circuit '{self.name}' OPEN for {cooldown:.0f}s (repeated failures)", "WARN")

    def block_for(self, seconds: float, reason: str = "") -> None:
        with self._l:
            self.open_until = max(self.open_until, time.monotonic() + seconds)
        log_throttled(f"block-{self.name}", f"'{self.name}' paused {seconds:.0f}s ({reason})", "WARN", 30)


def atomic_write_json(path: Path, data: Any, indent: Optional[int] = None) -> bool:
    """Write JSON atomically: temp file -> fsync -> os.replace. Never leaves a half-written file."""
    tmp = path.with_name(f"{path.name}.{os.getpid()}.tmp")
    try:
        payload = json.dumps(data, ensure_ascii=False, indent=indent, separators=(",", ":") if indent is None else None)
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(payload)
            f.flush()
            try:
                os.fsync(f.fileno())
            except Exception:
                pass
        for i in range(6):  # Windows: AV / indexers can briefly lock the target
            try:
                os.replace(tmp, path)
                return True
            except PermissionError:
                time.sleep(0.1 * (i + 1))
        return False
    except Exception as e:
        log(f"atomic write failed for {path.name}: {e}", "WARN")
        return False
    finally:
        try:
            if tmp.exists():
                tmp.unlink()
        except Exception:
            pass


def safe_load_json(path: Path, default: Any) -> Any:
    """Load JSON; a corrupt file is quarantined (.corrupt) instead of crashing the app."""
    try:
        if not path.exists():
            return default
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception as e:
        log(f"{path.name} unreadable ({e}); quarantining and starting fresh", "WARN")
        try:
            os.replace(path, path.with_name(path.name + ".corrupt"))
        except Exception:
            pass
        return default


# ==========================================================================
# 3. PRICE HISTORY  (backward-compatible helpers, in-memory + atomic flush)
# ==========================================================================
_HISTORY_LOCK = threading.RLock()
_HISTORY: Optional[dict] = None
_HISTORY_DIRTY = False
_LAST_HISTORY_SAVE = 0.0


def load_price_history() -> dict:
    """Return the price history dict (loaded once from disk, then served from memory)."""
    global _HISTORY
    with _HISTORY_LOCK:
        if _HISTORY is None:
            data = safe_load_json(HISTORY_FILE, {})
            _HISTORY = data if isinstance(data, dict) else {}
        return _HISTORY


def save_price_history(history: dict) -> None:
    """Atomically persist `history` to price_history.json (never raises)."""
    global _HISTORY, _HISTORY_DIRTY, _LAST_HISTORY_SAVE
    try:
        with _HISTORY_LOCK:
            if atomic_write_json(HISTORY_FILE, history):
                _HISTORY = history
                _HISTORY_DIRTY = False
                _LAST_HISTORY_SAVE = time.monotonic()
    except Exception:
        pass


def flush_history(force: bool = False) -> None:
    with _HISTORY_LOCK:
        if not _HISTORY_DIRTY and not force:
            return
        if not force and time.monotonic() - _LAST_HISTORY_SAVE < HISTORY_FLUSH_SECONDS:
            return
        if _HISTORY is not None:
            save_price_history(_HISTORY)


def _parse_dt(s: Any) -> Optional[datetime]:
    try:
        return datetime.fromisoformat(str(s))
    except Exception:
        return None


def record_price_point(ticker: str, price: float, force: bool = False) -> None:
    """
    Append a price point. To keep the 7-day window intact at a 5-second cadence, points are
    down-sampled (HISTORY_MIN_GAP_SECONDS) EXCEPT when the price sets a new weekly high.
    """
    global _HISTORY_DIRTY
    clean = (ticker or "").strip().upper()
    try:
        price = float(price)
    except Exception:
        return
    if not clean or price <= 0 or price != price:
        return
    with _HISTORY_LOCK:
        history = load_price_history()
        entries = history.setdefault(clean, [])
        now = datetime.now()
        should = force or not entries
        if not should:
            last_dt = _parse_dt(entries[-1].get("ts")) if isinstance(entries[-1], dict) else None
            should = last_dt is None or (now - last_dt).total_seconds() >= HISTORY_MIN_GAP_SECONDS
        if not should:
            wk = get_weekly_high(clean)
            should = wk is None or price > wk
        if not should:
            return
        entries.append({"ts": now.isoformat(timespec="seconds"), "price": price})
        cutoff = now - timedelta(days=HISTORY_KEEP_DAYS)
        kept = []
        for item in entries:
            try:
                dt = _parse_dt(item["ts"])
                if dt is not None and dt >= cutoff:
                    kept.append({"ts": item["ts"], "price": float(item["price"])})
            except Exception:
                continue
        history[clean] = kept[-HISTORY_MAX_POINTS:]
        _HISTORY_DIRTY = True
    flush_history()


def get_weekly_high(ticker: str) -> Optional[float]:
    """Highest recorded price in the last 7 days (None if no data)."""
    clean = (ticker or "").strip().upper()
    cutoff = datetime.now() - timedelta(days=7)
    best: Optional[float] = None
    with _HISTORY_LOCK:
        entries = load_price_history().get(clean, [])
        for item in reversed(entries):
            try:
                dt = _parse_dt(item["ts"])
                if dt is None:
                    continue
                if dt < cutoff:
                    break
                val = float(item["price"])
                if val > 0 and (best is None or val > best):
                    best = val
            except Exception:
                continue
    return best


def get_history_stats(ticker: str) -> tuple[int, float]:
    """(number of points in last 7 days, time span in seconds they cover)."""
    clean = (ticker or "").strip().upper()
    cutoff = datetime.now() - timedelta(days=7)
    pts, first, last = 0, None, None
    with _HISTORY_LOCK:
        for item in reversed(load_price_history().get(clean, [])):
            dt = _parse_dt(item.get("ts")) if isinstance(item, dict) else None
            if dt is None:
                continue
            if dt < cutoff:
                break
            pts += 1
            first = dt
            last = last or dt
    span = (last - first).total_seconds() if first and last else 0.0
    return pts, span


def get_last_cached_price(ticker: str) -> Optional[float]:
    clean = (ticker or "").strip().upper()
    with _HISTORY_LOCK:
        for item in reversed(load_price_history().get(clean, [])):
            try:
                val = float(item["price"])
                if val > 0:
                    return val
            except Exception:
                continue
    return None


# ==========================================================================
# 4. LIVE PRICES  (TradingView primary; yfinance only where allowed; sanity-guarded EGP)
# ==========================================================================
TV_BREAKER = CircuitBreaker("tradingview", threshold=8, base=30.0, cap=300.0)
YF_BREAKER = CircuitBreaker("yfinance", threshold=5, base=60.0, cap=600.0)
_TV_SCREENER_HINT: dict[str, str] = {}
_TV_TICKER_SKIP: dict[str, tuple[int, float]] = {}  # ticker -> (consecutive fails, skip-until monotonic)
_YF_SEM = threading.Semaphore(2)
LIVE_SOURCES = ("tradingview", "yfinance", "injected")
SOURCE_LABELS = {"tradingview": "TradingView", "yfinance": "Yahoo (delayed)", "injected": "INJECTED (test)",
                 "cache": "Cache (last saved price)", "sheet": "Sheet (reference)", "none": "-"}
SHEET_REFS: dict[str, dict[str, float]] = {}   # per-ticker sheet reference prices (set by SheetCache)


class BadQuote(Exception):
    """A source answered but the quote is unusable (wrong currency / exchange / stale) - not a network failure."""


@dataclass
class PriceResult:
    price: Optional[float]
    source: str                       # tradingview | yfinance | injected | cache | sheet | none
    status: str = "none"              # ok | unverified | fallback | none
    notes: list = field(default_factory=list)
    reset_history: bool = False


def _median(vals) -> Optional[float]:
    v = sorted(x for x in vals if x is not None and x > 0)
    if not v:
        return None
    n, mid = len(v), len(v) // 2
    return v[mid] if n % 2 else (v[mid - 1] + v[mid]) / 2.0


def source_order_for(clean: str) -> list[str]:
    """Per-ticker order: override > global; yfinance removed for YF_BLOCKLIST tickers; cache/sheet always last."""
    base = TICKER_SOURCE_OVERRIDES.get(clean) or PRICE_SOURCE_ORDER
    out: list[str] = []
    for src in base:
        if src == "yfinance" and clean in YF_BLOCKLIST:
            continue
        if src not in out:
            out.append(src)
    for src in ("cache", "sheet"):
        if src not in out:
            out.append(src)
    return out


def history_reference(clean: str) -> tuple[Optional[float], int]:
    """(median of the last SANITY_HISTORY_POINTS recorded prices, count). None if too little history."""
    vals: list[float] = []
    with _HISTORY_LOCK:
        for item in load_price_history().get(clean, [])[-SANITY_HISTORY_POINTS:]:
            try:
                v = float(item["price"])
                if v > 0:
                    vals.append(v)
            except Exception:
                continue
    return (_median(vals) if len(vals) >= SANITY_MIN_HISTORY_POINTS else None), len(vals)


def sheet_reference(clean: str) -> Optional[float]:
    return _median(list((SHEET_REFS.get(clean) or {}).values()))


def reset_ticker_history(clean: str, reason: str) -> int:
    """Drop a ticker's (mis-scaled / polluted) history. In --check-only it only reports."""
    global _HISTORY_DIRTY
    with _HISTORY_LOCK:
        hist = load_price_history()
        n = len(hist.get(clean, []))
        if CHECK_ONLY:
            log(f"{clean}: [check-only] would reset {n} history points ({reason})", "WARN")
            return 0
        hist.pop(clean, None)
        _HISTORY_DIRTY = True
    flush_history(force=True)
    log(f"{clean}: price history RESET ({n} points dropped) - {reason}", "WARN")
    return n


def assess_price(ticker: str, price: Optional[float], source: str, hist_ref: Optional[float], hist_n: int,
                 sheet_ref: Optional[float]) -> tuple[str, list[str], bool]:
    """
    Pure sanity guard -> (status, notes, reset_history); status: ok | unverified | reject.
      * bounds + NaN check
      * cross-check against recent history median and sheet reference prices
      * scale/currency mismatch (ratio >= SANITY_SCALE_RATIO either way) => reject
      * trusted source (TradingView): ONE agreeing reference is enough; untrusted (yfinance): ALL must agree
    """
    if price is None or price != price or price <= 0:
        return "reject", ["non-positive / NaN price"], False
    if price < PRICE_MIN_EGP or price > PRICE_MAX_EGP:
        return "reject", [f"outside plausible EGP bounds [{PRICE_MIN_EGP:g}, {PRICE_MAX_EGP:g}]"], False
    if source == "injected":
        return "ok", ["injected test price (sanity bypassed)"], False
    if not SANITY_ENABLED:
        return "ok", [], False
    trusted = source in TRUSTED_PRICE_SOURCES
    checks = []
    if hist_ref:
        checks.append(("history", hist_ref, SANITY_HISTORY_TOL_PCT))
    if sheet_ref:
        checks.append(("sheet", sheet_ref, SANITY_SHEET_TOL_PCT))
    if not checks:
        return ("ok" if trusted else "unverified"), ["no reference prices (history/sheet) to cross-check"], False
    res: dict[str, tuple] = {}
    for label, ref, tol in checks:
        ratio = price / ref
        dev = abs(ratio - 1.0) * 100.0
        scale_bad = ratio >= SANITY_SCALE_RATIO or ratio <= 1.0 / SANITY_SCALE_RATIO
        res[label] = (dev <= tol, scale_bad, ref, dev, ratio)

    def desc(l: str) -> str:
        return f"{l} ref {res[l][2]:,.2f} (dev {res[l][3]:.0f}%, x{res[l][4]:.2f})"

    passed = [l for l in res if res[l][0]]
    failed = [l for l in res if l not in passed]
    notes: list[str] = []
    if (bool(passed) if trusted else not failed):
        reset = False
        for l in failed:
            notes.append(f"{l} disagrees ({desc(l)}) but {'/'.join(passed)} agrees")
            if l == "history" and res[l][1] and "sheet" in passed and trusted:
                reset = True
                notes.append("history is mis-scaled (stale/bad EGP data) -> reset")
        return "ok", notes, reset
    bad_scale = [l for l in failed if res[l][1]]
    if bad_scale:
        notes.append(f"scale/currency mismatch: price {price:,.2f} vs " + "; ".join(desc(l) for l in bad_scale))
        return "reject", notes, False
    notes.append("deviates from references: " + "; ".join(desc(l) for l in failed))
    return "unverified", notes, False


# ---- TradingView -----------------------------------------------------------------
def _tv_fetch_once(symbol: str, screener: str, interval: Any = None) -> Optional[dict]:
    kwargs = dict(symbol=TV_SYMBOL_MAP.get(symbol, symbol), screener=screener, exchange=TV_EXCHANGE,
                  interval=interval or Interval.INTERVAL_1_MINUTE)
    try:
        handler = TA_Handler(timeout=TV_TIMEOUT, **kwargs)  # newer tradingview-ta versions
    except TypeError:
        handler = TA_Handler(**kwargs)
    analysis = handler.get_analysis()
    ex = str(getattr(analysis, "exchange", "") or "").upper()
    if ex and ex != TV_EXCHANGE.upper():
        raise BadQuote(f"exchange mismatch ({ex} != {TV_EXCHANGE})")
    ind = dict(getattr(analysis, "indicators", None) or {})
    price = ind.get("close")
    if price is None or not float(price) > 0:
        return None
    return {"price": float(price), "indicators": ind, "summary": dict(getattr(analysis, "summary", None) or {})}


def _tv_try(clean: str, screener: str, interval: Any, deadline: float, notes: Optional[list]) -> tuple[Optional[float], str]:
    """One screener/interval with bounded retries -> (price, kind); kind: ok | nodata | unknown | net | stop."""
    for attempt in range(TV_RETRIES):
        if STOP.is_set() or time.monotonic() >= deadline - 1.0:
            return None, "stop"
        try:
            res = run_with_timeout(_tv_fetch_once, TV_TIMEOUT + HARD_CAP_MARGIN, clean, screener, interval, label=f"tv-{clean}")
            if res and res.get("price"):
                return res["price"], "ok"
            return None, "nodata"
        except CallTimeout:
            pass
        except BadQuote as e:
            if notes is not None:
                notes.append(f"tradingview: {e}")
            return None, "unknown"
        except Exception as e:
            msg = str(e).lower()
            if "not found" in msg or "symbol" in msg or "exchange" in msg:
                return None, "unknown"   # wrong screener / unknown symbol: do not retry the same one
        if attempt + 1 < TV_RETRIES:
            STOP.wait(0.4 * (attempt + 1))
    return None, "net"


def _price_from_tradingview(clean: str, deadline: float, notes: Optional[list] = None) -> Optional[float]:
    if not HAVE_TV or not TV_BREAKER.allow():
        return None
    skip = _TV_TICKER_SKIP.get(clean)
    if skip and time.monotonic() < skip[1]:
        return None
    first = _TV_SCREENER_HINT.get(clean)
    order = ([first] if first else []) + [x for x in TV_SCREENERS if x != first]
    i5 = getattr(Interval, "INTERVAL_5_MINUTES", None)
    intervals = [Interval.INTERVAL_1_MINUTE] + ([i5] if i5 else [])
    net_error = False
    for screener in order:
        kind = "nodata"
        for interval in intervals:
            price, kind = _tv_try(clean, screener, interval, deadline, notes)
            if kind == "ok":
                TV_BREAKER.ok()
                _TV_SCREENER_HINT[clean] = screener
                _TV_TICKER_SKIP.pop(clean, None)
                return price
            if kind == "net":
                net_error = True
            if kind != "nodata":
                break
        if kind == "stop":
            return None
    if net_error:
        TV_BREAKER.fail()
    fails = (_TV_TICKER_SKIP.get(clean, (0, 0.0))[0]) + 1
    _TV_TICKER_SKIP[clean] = (fails, time.monotonic() + (600.0 if fails >= 3 else 0.0))
    return None


# ---- yfinance (delayed; currency + staleness checked) ---------------------------------
def _yf_fetch_once(symbol: str) -> Optional[float]:
    with _YF_SEM:
        tk = yf.Ticker(symbol)
        hist = tk.history(period="5d", interval="1d", timeout=YF_TIMEOUT)
        currency = None
        try:
            currency = tk.fast_info["currency"]
        except Exception:
            currency = None
    if currency and str(currency).upper() != "EGP":
        raise BadQuote(f"{symbol} is quoted in {currency}, not EGP")
    if hist is None or hist.empty or "Close" not in hist:
        return None
    closes = hist["Close"].dropna()
    if closes.empty or float(closes.iloc[-1]) <= 0:
        return None
    try:
        age_days = (datetime.now() - closes.index[-1].to_pydatetime().replace(tzinfo=None)).days
    except Exception:
        age_days = 0
    if age_days > YF_MAX_STALE_DAYS:
        raise BadQuote(f"{symbol} last bar is {age_days} days old (stale)")
    return float(closes.iloc[-1])


def _price_from_yfinance(clean: str, deadline: float, notes: Optional[list] = None) -> Optional[float]:
    if yf is None or not YF_BREAKER.allow():
        return None
    variants = [f"{clean}.CA"] + ([clean] if YF_TRY_BARE_SYMBOL else [])
    net_error = False
    for symbol in variants:
        for attempt in range(2):
            if STOP.is_set() or time.monotonic() >= deadline - 1.0:
                return None
            try:
                price = run_with_timeout(_yf_fetch_once, YF_TIMEOUT + HARD_CAP_MARGIN, symbol, label=f"yf-{symbol}")
                if price:
                    YF_BREAKER.ok()
                    return price
                break
            except BadQuote as e:
                if notes is not None:
                    notes.append(f"yfinance: {e}")
                break
            except CallTimeout:
                net_error = True
            except Exception:
                net_error = True
            if attempt + 1 < 2:
                STOP.wait(0.5 * (attempt + 1))
    if net_error:
        YF_BREAKER.fail()
    return None


def _fetch_price_raw(clean: str, fallback_price: Optional[float] = None,
                     deadline: Optional[float] = None) -> PriceResult:
    """
    Walk the ticker's source order (see source_order_for); every live quote must pass assess_price().
    Rejected quotes are skipped, unverified ones are kept only if nothing verified is found.
    Result.source is the EXACT source; status ok|unverified|fallback|none. Does NOT record history.
    """
    deadline = deadline or (time.monotonic() + PRICE_CALL_BUDGET_SECONDS)
    if clean in INJECTED_PRICES:
        return PriceResult(INJECTED_PRICES[clean], "injected", "ok", ["injected test price (sanity bypassed)"])
    hist_ref, hist_n = history_reference(clean)
    sheet_ref = sheet_reference(clean)
    notes: list[str] = []
    best_unv: Optional[PriceResult] = None
    for src in source_order_for(clean):
        if src in ("tradingview", "yfinance"):
            if STOP.is_set() or time.monotonic() >= deadline:
                continue
            price = (_price_from_tradingview(clean, deadline, notes) if src == "tradingview"
                     else _price_from_yfinance(clean, deadline, notes))
            if not price:
                continue
            status, why, reset = assess_price(clean, price, src, hist_ref, hist_n, sheet_ref)
            if status == "reject":
                STATS.inc("price_rejected")
                notes.append(f"{src} {price:,.2f} rejected")
                log_throttled(f"rej-{clean}-{src}", f"{clean}: {src} price {price:,.2f} EGP REJECTED - {'; '.join(why)}", "WARN", 120)
                continue
            if status == "ok":
                if reset:
                    reset_ticker_history(clean, "; ".join(why))
                return PriceResult(price, src, "ok", why, reset)
            if best_unv is None:
                best_unv = PriceResult(price, src, "unverified", why)
            log_throttled(f"unv-{clean}-{src}", f"{clean}: {src} price {price:,.2f} EGP UNVERIFIED - {'; '.join(why)}", "WARN", 120)
            continue
        if best_unv is not None:
            return best_unv
        if src == "cache":
            cached = get_last_cached_price(clean)
            if cached is not None:
                if sheet_ref and (cached / sheet_ref >= SANITY_SCALE_RATIO or cached / sheet_ref <= 1.0 / SANITY_SCALE_RATIO):
                    notes.append(f"cached {cached:,.2f} ignored (scale mismatch vs sheet {sheet_ref:,.2f})")
                    continue
                return PriceResult(cached, "cache", "fallback", notes + ["last recorded price (not live)"])
        elif src == "sheet" and fallback_price is not None:
            return PriceResult(fallback_price, "sheet", "fallback", notes + ["sheet reference price (not live)"])
    if best_unv is not None:
        return best_unv
    return PriceResult(None, "none", "none", notes)


def get_live_price(ticker: str, fallback_price: Optional[float] = None) -> Optional[float]:
    """
    Best verified price for an EGX ticker (backward compatible).
    Order per ticker policy (TradingView -> yfinance unless blocked) -> cache -> sheet. Unverified quotes are
    NOT returned (the sheet price is used instead). Bounded, never raises.
    """
    clean = (ticker or "").strip().upper()
    if not clean:
        return fallback_price
    try:
        res = _fetch_price_raw(clean, fallback_price)
        if res.status == "unverified":
            log_throttled(f"gl-{clean}", f"{clean}: live price {res.price} unverified -> using sheet/cache instead", "WARN", 120)
            return fallback_price if fallback_price is not None else get_last_cached_price(clean)
        if res.price is not None and res.status == "ok" and res.source in ("tradingview", "yfinance"):
            record_price_point(clean, res.price)
        return res.price
    except Exception:
        return get_last_cached_price(clean) or fallback_price


@dataclass
class Quote:
    price: float
    source: str
    wall_ts: float
    mono_ts: float
    verified: bool = True
    notes: list = field(default_factory=list)

    @property
    def live(self) -> bool:
        return self.source in LIVE_SOURCES

    def age(self) -> float:
        return time.monotonic() - self.mono_ts


class PriceEngine:
    """
    Round-robin price refresher.  Each cycle fetches the stalest tickers (max
    MAX_PRICE_FETCHES_PER_CYCLE) with a small pool of daemon threads, and stops
    DISPATCHING at the cycle deadline.  Slow fetches finish in the background and
    simply update the cache when done, so the 5-second loop is never held up.
    """

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.quotes: dict[str, Quote] = {}
        self.last_attempt: dict[str, float] = {}
        self.inflight: set[str] = set()
        self._suspect: dict[str, float] = {}
        self._unverified: dict[str, tuple[int, float]] = {}
        self._last_src: dict[str, tuple] = {}

    def get_quote(self, ticker: str) -> Optional[Quote]:
        with self._lock:
            return self.quotes.get(ticker)

    def live_count(self, tickers) -> int:
        with self._lock:
            return sum(1 for t in tickers if t in self.quotes and self.quotes[t].live and self.quotes[t].verified
                       and self.quotes[t].age() <= PRICE_MAX_AGE_SECONDS)

    def unverified_count(self, tickers) -> int:
        with self._lock:
            return sum(1 for t in tickers if t in self.quotes and self.quotes[t].live and not self.quotes[t].verified)

    def source_summary(self, tickers) -> str:
        with self._lock:
            parts = []
            for t in tickers:
                q = self.quotes.get(t)
                if q:
                    parts.append(f"{t}={q.price:,.2f}@{q.source}{'' if q.verified else '?'}")
            return " ".join(parts)

    def _note_source(self, t: str, price: float, source: str, verified: bool, notes: list) -> None:
        key = (source, verified)
        extra = f" | {'; '.join(notes[:2])}" if notes else ""
        if self._last_src.get(t) != key:
            self._last_src[t] = key
            log(f"PRICE {t}: {price:,.2f} EGP via {source}{'' if verified else ' [UNVERIFIED]'}{extra}",
                "INFO" if verified else "WARN")
        elif not verified:
            log_throttled(f"unvq-{t}", f"PRICE {t}: {price:,.2f} EGP via {source} [UNVERIFIED]{extra}", "WARN", 120)

    def _fetch_one(self, t: str, fallback: Optional[float], results: dict) -> None:
        try:
            res = _fetch_price_raw(t, fallback, time.monotonic() + PRICE_CALL_BUDGET_SECONDS)
        except Exception as e:
            log_throttled(f"fetch-{t}", f"{t}: price fetch error: {e}", "WARN", 120)
            res = PriceResult(None, "none")
        price, source = res.price, res.source
        with self._lock:
            self.inflight.discard(t)
            if price is not None and source in LIVE_SOURCES:
                verified, notes = res.status == "ok", list(res.notes)
                prev = self.quotes.get(t)
                if verified and prev and prev.live and prev.verified and prev.price > 0:
                    jump = abs(price / prev.price - 1.0) * 100.0
                    if jump > PRICE_MAX_JUMP_PCT:
                        sus = self._suspect.get(t)
                        if sus is None or abs(price / sus - 1.0) > 0.01:
                            self._suspect[t] = price  # needs one confirming tick
                            results["fail"] += 1
                            log_throttled(f"jump-{t}", f"{t}: suspicious jump {jump:.1f}% ignored until confirmed", "WARN", 60)
                            return
                if verified:
                    self._suspect.pop(t, None)
                    self._unverified.pop(t, None)
                else:  # promote only after N consecutive agreeing ticks from a TRUSTED source
                    cnt, last = self._unverified.get(t, (0, 0.0))
                    cnt = cnt + 1 if last and abs(price / last - 1.0) <= 0.01 else 1
                    self._unverified[t] = (cnt, price)
                    if source in TRUSTED_PRICE_SOURCES and cnt >= UNVERIFIED_CONFIRM_TICKS:
                        verified = True
                        notes.append(f"deviation confirmed by {cnt} consecutive ticks")
                        self._unverified.pop(t, None)
                        STATS.inc("price_promoted")
                    else:
                        STATS.inc("price_unverified")
                self.quotes[t] = Quote(price, source, time.time(), time.monotonic(), verified, notes)
                results["ok" if verified else "fail"] += 1
                self._note_source(t, price, source, verified, notes)
            else:
                results["fail"] += 1
                if t not in self.quotes and price is not None:  # informational only (cache / sheet)
                    self.quotes[t] = Quote(price, source, time.time(), time.monotonic(), False, list(res.notes))

    def refresh(self, tickers: list[str], fallbacks: dict[str, Optional[float]], deadline: float,
                force: bool = False, max_fetches: Optional[int] = None) -> tuple[int, int]:
        now = time.monotonic()
        with self._lock:
            if len(self.inflight) >= 2 * MAX_PRICE_FETCHES_PER_CYCLE:
                return 0, 0
            due = [t for t in tickers if t not in self.inflight
                   and (force or now - self.last_attempt.get(t, 0.0) >= PRICE_REFRESH_SECONDS)]
            due.sort(key=lambda x: self.last_attempt.get(x, 0.0))
            due = due[: (max_fetches or MAX_PRICE_FETCHES_PER_CYCLE)]
            for t in due:
                self.inflight.add(t)
                self.last_attempt[t] = now
        if not due:
            return 0, 0
        pending = deque(due)
        results = {"ok": 0, "fail": 0}

        def worker() -> None:
            while not STOP.is_set() and time.monotonic() < deadline:
                try:
                    t = pending.popleft()
                except IndexError:
                    return
                self._fetch_one(t, fallbacks.get(t), results)

        threads = [threading.Thread(target=worker, daemon=True, name=f"price-{i}")
                   for i in range(min(PRICE_WORKERS, len(due)))]
        for th in threads:
            th.start()
        for th in threads:
            th.join(max(0.0, deadline - time.monotonic()))
        # Tickers we never dispatched go back to "due" immediately.
        with self._lock:
            for t in list(pending):
                self.inflight.discard(t)
                self.last_attempt[t] = 0.0
        STATS.inc("prices_ok", results["ok"])
        STATS.inc("prices_fail", results["fail"])
        return results["ok"], results["fail"]


# ==========================================================================
# 5. GOOGLE SHEET  (all tabs, cached, refreshed in background)
# ==========================================================================
COLUMN_ALIASES = {
    "ticker": ["Ticker", "Ticker (A)", "Symbol"],
    "stock_name": ["Stock Name", "Stock Name (B)", "Name"],
    "ref_price": ["Reference / Watch Price (EGP)", "Reference / Watch Price (EGP) (D)", "Watch Price"],
    "support": ["Key Support Level (EGP)", "Key Support Level (EGP) (E)", "Support"],
    "resistance": ["Key Resistance / Breakout Level (EGP)", "Key Resistance / Breakout Level (EGP) (F)", "Resistance"],
    "fee_drag_pct": [
        "Est. Round-Trip + Next-Buy Fee Drag (%)",
        "Est. Round-Trip + Next-Buy Fee Drag (%) (G)",
        "Fee Drag (%)",
    ],
    "setup_type": ["Setup Type", "Setup Type (I)", "Setup"],
    "ready_for_entry": ["Ready for Entry?", "Ready for Entry? (K)", "Ready for Entry"],
    "notes": ["Notes for AI Assistant", "Notes for AI Assistant (L)", "Notes", "TradingView Alert / Setup Notes"],
    "current_price_sheet": ["Current / Alert Price (EGP)", "Current / Alert Price (EGP) (Q)", "Current Price"],
    "breakeven_sell": ["Minimum Breakeven Sell Price (3 Fees Covered)", "Breakeven Sell Price"],
    "min_profitable_sell": ["Minimum Profitable Sell Price (Fees + Buffer)", "Min Profitable Sell Price"],
    "net_pnl_3_fees": ["Net P&L After All 3 Commissions (EGP)", "Net P&L After 3 Commissions"],
    "clears_3_fee_gate": ["Clears 3-Fee Gate?", "Clears 3-Fee Gate"],
    # --- added for position-aware signals ---
    "shares": ["Shares / Quantity", "Shares", "Quantity", "Qty"],
    "avg_entry": ["Avg Entry Price (EGP)", "Avg Entry Price", "Avg Cost"],
    "status": ["Status"],
    "momentum": ["Momentum / Trend Bias", "Momentum Bias", "Momentum"],
}


def normalize_header(text: str) -> str:
    return re.sub(r"\s+", " ", str(text or "").strip().lower())


def extract_field(row: dict, alias_key: str, default: str = "N/A") -> str:
    normalized_row = {normalize_header(k): v for k, v in row.items()}
    for candidate in COLUMN_ALIASES.get(alias_key, []):
        val = normalized_row.get(normalize_header(candidate))
        if val is not None and str(val).strip() != "":
            return str(val).strip()
    return default


def parse_number(value) -> Optional[float]:
    if value is None:
        return None
    value = str(value)
    if not value or value == "N/A":
        return None
    cleaned = re.sub(r"[^0-9.\-]", "", value)
    try:
        return float(cleaned)
    except ValueError:
        return None


def parse_alert_email_text(email_text: str) -> tuple[str, Optional[float]]:
    ticker_match = re.search(r"TICKER\s*:\s*([A-Za-z0-9.\-]+)", email_text, re.IGNORECASE)
    price_match = re.search(r"PRICE\s*:\s*([0-9]+(?:\.[0-9]+)?)", email_text, re.IGNORECASE)
    ticker = ticker_match.group(1).upper().strip() if ticker_match else ""
    price = float(price_match.group(1)) if price_match else None
    return ticker, price


def _resolve_path(p: str) -> str:
    cand = Path(p)
    if cand.is_absolute():
        return str(cand)
    for base in (Path.cwd(), BASE_DIR):
        if (base / cand).exists():
            return str(base / cand)
    return str(BASE_DIR / cand)


_GS_LOCK = threading.Lock()
_GS_CLIENT = None


def _gs_client():
    global _GS_CLIENT
    with _GS_LOCK:
        if _GS_CLIENT is None:
            if not HAVE_GSPREAD:
                raise RuntimeError("gspread / google-auth not installed")
            scopes = ["https://www.googleapis.com/auth/spreadsheets.readonly",
                      "https://www.googleapis.com/auth/drive.readonly"]
            creds = Credentials.from_service_account_file(_resolve_path(SERVICE_ACCOUNT_FILE), scopes=scopes)
            client = gspread.authorize(creds)
            try:
                client.set_timeout(SHEET_TIMEOUT)  # gspread >= 5.x
            except Exception:
                pass
            _GS_CLIENT = client
        return _GS_CLIENT


def _gs_reset() -> None:
    global _GS_CLIENT
    with _GS_LOCK:
        _GS_CLIENT = None


def _rows_from_values(values: list[list]) -> list[dict]:
    """Robust replacement for get_all_records: tolerates blank / duplicate / legend headers."""
    if not values:
        return []
    ticker_aliases = {normalize_header(a) for a in COLUMN_ALIASES["ticker"]}
    header_idx = 0
    for i, r in enumerate(values[:10]):
        if any(normalize_header(c) in ticker_aliases for c in r):
            header_idx = i
            break
    seen: dict[str, int] = {}
    keys: list[Optional[str]] = []
    for h in values[header_idx]:
        h = str(h if h is not None else "").strip()
        if not h or len(h) > 80:
            keys.append(None)
            continue
        n = seen.get(h, 0)
        seen[h] = n + 1
        keys.append(h if n == 0 else f"{h}__{n + 1}")
    rows: list[dict] = []
    for r in values[header_idx + 1:]:
        if not any(str(c).strip() for c in r if c is not None):
            continue
        d = {}
        for k, c in zip(keys, r):
            if k:
                d[k] = c if isinstance(c, (str, int, float, bool)) else ("" if c is None else str(c))
        rows.append(d)
    return rows


def get_sheet_records(spreadsheet_id: str, worksheet_name: str = "") -> list[dict]:
    """Rows of one worksheet as dicts (time-boxed). Raises on failure - callers isolate it."""
    def _fetch():
        client = _gs_client()
        spreadsheet = client.open_by_key(spreadsheet_id)
        ws = spreadsheet.worksheet(worksheet_name) if worksheet_name else spreadsheet.sheet1
        return ws.get_all_values()

    try:
        values = run_with_timeout(_fetch, SHEET_TIMEOUT + HARD_CAP_MARGIN, label="sheet")
    except Exception:
        _gs_reset()  # re-authenticate next time
        raise
    return _rows_from_values(values)


def read_xlsx_records(path: str, names: list[str]) -> dict[str, list[dict]]:
    """Offline fallback: read the same tabs from a local .xlsx (needs openpyxl)."""
    import openpyxl  # optional dependency
    wb = openpyxl.load_workbook(path, data_only=True, read_only=True)
    out: dict[str, list[dict]] = {}
    for name in (names or wb.sheetnames):
        if name in wb.sheetnames:
            vals = [["" if c is None else c for c in row] for row in wb[name].iter_rows(values_only=True)]
            out[name] = _rows_from_values(vals)
    wb.close()
    return out


TICKER_RX = re.compile(r"^[A-Z0-9][A-Z0-9.\-]{1,9}$")
IGNORE_TICKERS = {"TOTAL", "TOTALS", "SUM", "PORTFOLIO", "CASH", "TICKER"}


@dataclass
class StockCtx:
    ticker: str
    name: str
    row: dict
    is_position: bool = False
    shares: Optional[float] = None
    avg_entry: Optional[float] = None
    min_sell: Optional[float] = None
    breakeven: Optional[float] = None
    support: Optional[float] = None
    resistance: Optional[float] = None
    ref_price: Optional[float] = None
    fee_pct: Optional[float] = None
    ready: str = ""
    sheet_price: Optional[float] = None


def _num_field(row: dict, key: str) -> Optional[float]:
    raw = extract_field(row, key, "")
    if not raw or "verify" in raw.lower():
        return None
    return parse_number(raw)


def _pct_value(x: Optional[float]) -> Optional[float]:
    if x is None:
        return None
    return x * 100.0 if 0 < x < 0.05 else x  # "0.006" (fraction) -> 0.6 (%)


def build_ctx_from_row(row: dict, ticker: Optional[str] = None) -> StockCtx:
    t = (ticker or extract_field(row, "ticker", "")).strip().upper()
    shares, avg = _num_field(row, "shares"), _num_field(row, "avg_entry")
    status = extract_field(row, "status", "").lower()
    is_pos = bool(shares and shares > 0 and avg and avg > 0) and status not in ("closed", "sold", "exited", "inactive")
    return StockCtx(
        ticker=t, name=extract_field(row, "stock_name", t), row=row, is_position=is_pos,
        shares=shares, avg_entry=avg, min_sell=_num_field(row, "min_profitable_sell"),
        breakeven=_num_field(row, "breakeven_sell"), support=_num_field(row, "support"),
        resistance=_num_field(row, "resistance"), ref_price=_num_field(row, "ref_price"),
        fee_pct=_pct_value(_num_field(row, "fee_drag_pct")),
        ready=extract_field(row, "ready_for_entry", ""), sheet_price=_num_field(row, "current_price_sheet"),
    )


def build_contexts(tabs: dict[str, list[dict]]) -> dict[str, StockCtx]:
    """Merge all tabs per ticker (first-listed tab wins) and build typed contexts."""
    merged: dict[str, dict] = {}
    for tab in reversed(list(tabs)):
        for row in tabs[tab]:
            t = extract_field(row, "ticker", "").strip().upper()
            if not t or t in IGNORE_TICKERS or not TICKER_RX.match(t):
                continue
            base = merged.setdefault(t, {})
            for k, v in row.items():
                if v is not None and str(v).strip() != "":
                    base[k] = v
    out: dict[str, StockCtx] = {}
    for t, row in merged.items():
        try:
            out[t] = build_ctx_from_row(row, t)
        except Exception as e:
            log_throttled(f"ctx-{t}", f"{t}: could not parse sheet row: {e}", "WARN", 300)
    return out


class SheetCache:
    """Holds the latest sheet contents; refresh runs in a background thread; falls back to disk / xlsx."""

    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.tabs: dict[str, list[dict]] = {}
        self.ctxs: dict[str, StockCtx] = {}
        self.loaded_wall = 0.0
        self.last_attempt = 0.0
        self.refreshing = False
        self.source = "none"
        self.breaker = CircuitBreaker("sheet", threshold=3, base=30.0, cap=300.0)

    def snapshot(self) -> dict[str, StockCtx]:
        with self.lock:
            return dict(self.ctxs)

    def _tab_names(self) -> list[str]:
        return WORKSHEET_NAMES or [WORKSHEET_NAME]

    def _apply(self, tabs: dict[str, list[dict]], source: str) -> None:
        global SHEET_REFS
        ctxs = build_contexts(tabs)
        refs: dict[str, dict[str, float]] = {}
        for t, c in ctxs.items():
            vals = {k: v for k, v in (("sheet_price", c.sheet_price), ("ref_price", c.ref_price),
                                      ("avg_entry", c.avg_entry if c.is_position else None),
                                      ("support", c.support), ("resistance", c.resistance)) if v and v > 0}
            if vals:
                refs[t] = vals
        SHEET_REFS = refs
        with self.lock:
            self.tabs, self.ctxs, self.source = tabs, ctxs, source
            self.loaded_wall = time.time()

    def _refresh_network(self) -> bool:
        self.last_attempt = time.monotonic()
        new_tabs: dict[str, list[dict]] = {}
        errors = 0
        for name in self._tab_names():
            if STOP.is_set():
                return False
            try:
                rows = get_sheet_records(SPREADSHEET_ID, name)
                new_tabs[name or "sheet1"] = rows
            except Exception as e:
                errors += 1
                log_throttled(f"sheet-{name}", f"sheet tab '{name or 'sheet1'}' failed: {type(e).__name__}: {e}", "WARN", 120)
        if not new_tabs:
            self.breaker.fail()
            STATS.inc("sheet_fail")
            return False
        with self.lock:
            merged = dict(self.tabs)
        merged.update(new_tabs)  # keep the old copy of any tab that failed this time
        self._apply(merged, "google-sheet")
        atomic_write_json(SHEET_CACHE_FILE, {"saved_at": time.time(), "tabs": merged})
        self.breaker.ok()
        STATS.inc("sheet_ok")
        return True

    def _load_disk(self) -> bool:
        data = safe_load_json(SHEET_CACHE_FILE, {})
        tabs = data.get("tabs") if isinstance(data, dict) else None
        if isinstance(tabs, dict) and tabs:
            self._apply(tabs, "disk-cache")
            return True
        return False

    def _load_xlsx(self) -> bool:
        if not SHEET_FALLBACK_XLSX:
            return False
        try:
            tabs = read_xlsx_records(_resolve_path(SHEET_FALLBACK_XLSX), self._tab_names())
            if tabs:
                self._apply(tabs, "xlsx-fallback")
                return True
        except Exception as e:
            log(f"xlsx fallback failed: {e}", "WARN")
        return False

    def load_initial(self) -> None:
        if self._refresh_network():
            log(f"sheet loaded from Google: {len(self.ctxs)} stocks", "INFO")
            return
        if self._load_disk():
            log(f"sheet offline -> using disk cache: {len(self.ctxs)} stocks", "WARN")
        elif self._load_xlsx():
            log(f"sheet offline -> using xlsx fallback: {len(self.ctxs)} stocks", "WARN")
        else:
            log("sheet unavailable and no cache - will retry in the background", "ERROR")

    def maybe_refresh_async(self) -> None:
        with self.lock:
            if self.refreshing:
                return
            interval = SHEET_REFRESH_SECONDS if self.source == "google-sheet" else 45.0
            if time.monotonic() - self.last_attempt < interval or not self.breaker.allow():
                return
            self.refreshing = True

        def _bg() -> None:
            try:
                if self._refresh_network():
                    log_throttled("sheet-ok", f"sheet refreshed ({len(self.ctxs)} stocks)", "INFO", 600)
            except Exception as e:
                log(f"sheet refresh crashed: {e}", "WARN")
            finally:
                with self.lock:
                    self.refreshing = False

        threading.Thread(target=_bg, daemon=True, name="sheet-refresh").start()


# ==========================================================================
# 6. ALERT STATE  (cooldowns + de-duplication, persisted atomically)
# ==========================================================================
class AlertState:
    def __init__(self) -> None:
        self.lock = threading.RLock()
        data = safe_load_json(STATE_FILE, {})
        data = data if isinstance(data, dict) else {}
        self.alerts: dict[str, dict] = data.get("alerts", {}) if isinstance(data.get("alerts"), dict) else {}
        self.news_seen: dict[str, float] = data.get("news_seen", {}) if isinstance(data.get("news_seen"), dict) else {}
        self.text_hashes: dict[str, float] = data.get("text_hashes", {}) if isinstance(data.get("text_hashes"), dict) else {}
        self.rate: dict[str, list] = data.get("rate", {}) if isinstance(data.get("rate"), dict) else {}
        self.digest_sent: dict[str, float] = data.get("digest_sent", {}) if isinstance(data.get("digest_sent"), dict) else {}
        self.dirty = False
        self.last_save = 0.0

    # ---- cooldown / escalation ------------------------------------------------
    def check(self, key: str, price: Optional[float], cooldown: float,
              escalate_pct: float = 0.0, direction: int = 1) -> bool:
        with self.lock:
            rec = self.alerts.get(key)
            if not rec:
                return True
            if time.time() - float(rec.get("ts", 0)) >= cooldown:
                return True
            if escalate_pct > 0 and price and rec.get("price"):
                move = (price / float(rec["price"]) - 1.0) * 100.0 * direction
                if move >= escalate_pct:
                    return True
            return False

    def reserve(self, key: str, price: Optional[float], cooldown: float) -> None:
        with self.lock:
            self.alerts[key] = {"ts": time.time(), "price": price, "cooldown": cooldown}
            self.dirty = True

    def retry_later(self, key: str, seconds: float) -> None:
        with self.lock:
            rec = self.alerts.get(key)
            if rec:
                rec["ts"] = time.time() - float(rec.get("cooldown", 0)) + seconds
                self.dirty = True

    def drop(self, key: str) -> None:
        with self.lock:
            self.alerts.pop(key, None)
            self.dirty = True

    # ---- text de-duplication ----------------------------------------------------
    @staticmethod
    def _h(text: str) -> str:
        return hashlib.sha1(re.sub(r"\s+", " ", text).strip().encode("utf-8", "ignore")).hexdigest()[:16]

    def text_seen(self, text: str) -> bool:
        with self.lock:
            ts = self.text_hashes.get(self._h(text))
            return ts is not None and time.time() - ts < TEXT_DEDUPE_SECONDS

    def mark_text(self, text: str) -> None:
        with self.lock:
            self.text_hashes[self._h(text)] = time.time()
            self.dirty = True

    # ---- hourly rate caps ----------------------------------------------------------
    def rate_ok(self, name: str, limit: int, window: float = 3600.0) -> bool:
        with self.lock:
            now = time.time()
            lst = [t for t in self.rate.get(name, []) if now - t < window]
            self.rate[name] = lst
            return len(lst) < limit

    def rate_note(self, name: str) -> None:
        with self.lock:
            self.rate.setdefault(name, []).append(time.time())
            self.dirty = True

    # ---- news de-dup -----------------------------------------------------------------
    def news_has(self, h: str) -> bool:
        with self.lock:
            return h in self.news_seen

    def news_mark(self, h: str) -> None:
        with self.lock:
            self.news_seen[h] = time.time()
            self.dirty = True

    # ---- persistence --------------------------------------------------------------------
    def prune(self) -> None:
        now = time.time()
        with self.lock:
            self.alerts = {k: v for k, v in self.alerts.items() if now - float(v.get("ts", 0)) < 3 * 86400}
            self.text_hashes = {k: v for k, v in self.text_hashes.items() if now - v < TEXT_DEDUPE_SECONDS}
            self.news_seen = dict(sorted(((k, v) for k, v in self.news_seen.items() if now - v < 3 * 86400),
                                         key=lambda kv: kv[1])[-2000:])
            self.rate = {k: [t for t in v if now - t < 7200] for k, v in self.rate.items()}
            self.digest_sent = {k: v for k, v in self.digest_sent.items() if now - float(v) < 10 * 86400}

    def flush(self, force: bool = False) -> None:
        with self.lock:
            if not (self.dirty or force):
                return
            if not force and time.monotonic() - self.last_save < STATE_FLUSH_SECONDS:
                return
            self.prune()
            payload = {"alerts": self.alerts, "news_seen": self.news_seen,
                       "text_hashes": self.text_hashes, "rate": self.rate, "digest_sent": self.digest_sent}
            if atomic_write_json(STATE_FILE, payload, indent=1):
                self.dirty = False
                self.last_save = time.monotonic()


# ==========================================================================
# 7. LLM FALLBACK CHAIN  (DeepSeek -> OpenRouter -> Groq, OpenAI-compatible Chat Completions)
#    Final safety net: the deterministic Rule-Based quant engine (section 9B).
# ==========================================================================
ENGINE_DEEPSEEK, ENGINE_OPENROUTER, ENGINE_GROQ, ENGINE_RULES = "DeepSeek", "OpenRouter", "Groq", "Rule-Based"
LLM_ENGINES = (ENGINE_DEEPSEEK, ENGINE_OPENROUTER, ENGINE_GROQ)

STANCES = ("Hold", "Trim / Take Profit", "Watch / Wait", "Rotate")
OUTLOOK_STATES = ("Bullish", "Bearish", "Choppy / Volatile", "Flat / Quiet", "Sharp Spike")

_ARABIC_RX = re.compile("[\\u0600-\\u06FF\\u0750-\\u077F\\u08A0-\\u08FF\\uFB50-\\uFDFF\\uFE70-\\uFEFF]+")
_FORBIDDEN_RX = re.compile(r"stop[\s-]*loss|trailing[\s-]*stop|stop[\s-]*(?:order|limit|trigger)|\bstops?\b|"
                           r"automat\w*\s+(?:order|execution|trigger)|bracket order|oco order", re.IGNORECASE)


class LLMUnavailable(Exception):
    """No LLM tier produced a usable answer (disabled / unconfigured / failing / timed out)."""


def has_arabic(text: str) -> bool:
    return bool(_ARABIC_RX.search(text or ""))


def english_only(text: str) -> str:
    """Defence in depth: strip any Arabic characters from text that is about to be shown to the user."""
    if not has_arabic(text):
        return text
    out = _ARABIC_RX.sub("", text)
    out = re.sub(r"\(\s*[,;/|·-]*\s*\)|\"\s*\"|'\s*'|«\s*»", "", out)
    out = re.sub(r"[ \t]{2,}", " ", out)
    out = re.sub(r"[ \t]+([,.;:])", r"\1", out)
    return re.sub(r"\n{3,}", "\n\n", out).strip()


def scrub_llm_text(text: str, limit: int = 1800, line_filter: bool = True) -> str:
    """Clean an LLM answer: no markdown noise, no <think> blocks, no Arabic, and NO stop-loss / auto-execution advice.
    line_filter=False (JSON replies) keeps whole lines; the JSON parser then vets each field instead."""
    t = re.sub(r"<think>.*?</think>", "", text or "", flags=re.DOTALL | re.IGNORECASE)
    t = re.sub(r"```[a-zA-Z]*", "", t).replace("**", "").replace("__", "").strip()
    t = english_only(t)
    kept = [ln for ln in t.splitlines() if not (line_filter and _FORBIDDEN_RX.search(ln))]
    return "\n".join(kept).strip()[:limit]


def normalize_stance(text: str) -> str:
    """Map free text to one of the four allowed manual stances ('' if none recognisable)."""
    t = (text or "").lower()
    for st in STANCES:
        if t.strip(" .:-") == st.lower():
            return st
    if re.search(r"\b(trim|take[\s-]*profit|sell|reduce)\b", t):
        return "Trim / Take Profit"
    if "rotat" in t:
        return "Rotate"
    if re.search(r"\b(watch|wait|monitor|observe|buy|entry|accumulate)\b", t):
        return "Watch / Wait"
    if re.search(r"\b(hold|keep|stay)\b", t):
        return "Hold"
    return ""


def normalize_outlook(text: str) -> str:
    """Map free text to EXACTLY one of the five outlook states ('' if it does not clearly match one)."""
    t = re.sub(r"[^a-z/ ]+", " ", (text or "").lower())
    t = re.sub(r"\s+", " ", t).strip()
    if "spike" in t or "surge" in t:
        return "Sharp Spike"
    if "chop" in t or "volatil" in t or "whipsaw" in t:
        return "Choppy / Volatile"
    if "flat" in t or "quiet" in t or "range" in t or "sideways" in t:
        return "Flat / Quiet"
    if "bull" in t:
        return "Bullish"
    if "bear" in t:
        return "Bearish"
    return ""


@dataclass
class LLMProvider:
    name: str
    api_key: str
    base_url: str
    model: str
    extra_headers: dict = field(default_factory=dict)

    @property
    def configured(self) -> bool:
        return bool(self.api_key and self.base_url and self.model)


def _norm_base_url(url: str) -> str:
    u = (url or "").strip().rstrip("/")
    return re.sub(r"/openai/1$", "/openai/v1", u)      # tolerate the common ".../openai/1" typo


def llm_providers() -> list[LLMProvider]:
    """The chain in priority order (reads the module globals each call so tests / --no-llm can override them)."""
    table = {
        "deepseek": LLMProvider(ENGINE_DEEPSEEK, DEEPSEEK_API_KEY, _norm_base_url(DEEPSEEK_BASE_URL), DEEPSEEK_MODEL),
        "openrouter": LLMProvider(ENGINE_OPENROUTER, OPENROUTER_API_KEY, _norm_base_url(OPENROUTER_BASE_URL), OPENROUTER_MODEL,
                                  {"HTTP-Referer": "https://localhost/egx-trading-secretary", "X-Title": "EGX Trading Secretary"}),
        "groq": LLMProvider(ENGINE_GROQ, GROQ_API_KEY, _norm_base_url(GROQ_BASE_URL), GROQ_MODEL),
    }
    order = [k for k in LLM_CHAIN if k in table] or ["deepseek", "openrouter", "groq"]
    return [table[k] for k in dict.fromkeys(order)]


def llm_ready() -> bool:
    return bool(LLM_ENABLED and any(p.configured for p in llm_providers()))


class LLMGate:
    """Per-provider min-interval + hourly cap + circuit breaker tripped by 429 / 5xx / timeouts (exponential backoff)."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.lock = threading.Lock()
        self.last_call = 0.0
        self.calls: deque = deque()
        self.blocked_until = 0.0
        self.last_reason = ""
        self.streak = 0

    def success(self) -> None:
        with self.lock:
            self.streak = 0

    def backoff(self, reason: str, base: Optional[float] = None, floor: float = 0.0) -> float:
        with self.lock:
            self.streak += 1
            secs = min(LLM_BACKOFF_CAP, max(floor, (base or LLM_BACKOFF_BASE) * (2 ** (self.streak - 1))))
        self.block(secs, f"{reason} (failure #{self.streak})")
        return secs

    def block(self, seconds: float, reason: str) -> None:
        with self.lock:
            self.blocked_until = max(self.blocked_until, time.monotonic() + seconds)
            self.last_reason = reason
        log_throttled(f"llm-block-{self.name}", f"{self.name} paused {seconds:.0f}s: {reason} -> next tier takes over", "WARN", 30)

    def status(self) -> str:
        rem = self.blocked_until - time.monotonic()
        return f"paused {rem:.0f}s ({self.last_reason})" if rem > 0 else "ready"

    def can_call(self) -> tuple[bool, str, float]:
        with self.lock:
            now = time.monotonic()
            if now < self.blocked_until:
                return False, f"paused: {self.last_reason}", self.blocked_until - now
            while self.calls and now - self.calls[0] > 3600:
                self.calls.popleft()
            if len(self.calls) >= LLM_MAX_CALLS_PER_HOUR:
                return False, "hourly call cap reached", 60.0
            gap = LLM_MIN_INTERVAL_SECONDS - (now - self.last_call)
            if gap > 0:
                return False, "throttled", gap
            return True, "ok", 0.0

    def note_call(self) -> None:
        with self.lock:
            self.last_call = time.monotonic()
            self.calls.append(self.last_call)

    def wait_turn(self, max_wait: float) -> bool:
        end = time.monotonic() + max_wait
        while not STOP.is_set():
            ok, why, wait_s = self.can_call()
            if ok:
                return True
            if why != "throttled" or time.monotonic() + wait_s > end:
                return False
            STOP.wait(min(wait_s, 1.0) + 0.05)
        return False


LLM_GATES: dict[str, LLMGate] = {}
_LLM_GATES_LOCK = threading.Lock()


def llm_gate(name: str) -> LLMGate:
    with _LLM_GATES_LOCK:
        return LLM_GATES.setdefault(name, LLMGate(name))


def llm_status() -> str:
    if not LLM_ENABLED:
        return "off"
    parts = [f"{p.name}:{llm_gate(p.name).status() if p.configured else 'not configured'}" for p in llm_providers()]
    return " ".join(parts)


def _parse_retry_after(resp: Any) -> float:
    try:
        return float(resp.headers.get("Retry-After", 0) or 0)
    except Exception:
        return 0.0


def _llm_call_one(p: LLMProvider, system: str, prompt: str, max_tokens: int, temperature: float) -> str:
    """One bounded call to one provider (<= LLM_RETRIES tries). Raises LLMUnavailable on any problem."""
    gate = llm_gate(p.name)
    ok, why, _ = gate.can_call()
    if not ok and why == "throttled":
        gate.wait_turn(LLM_WAIT_TURN_SECONDS)
        ok, why, _ = gate.can_call()
    if not ok:
        raise LLMUnavailable(why)
    url = f"{p.base_url}/chat/completions"
    headers = {"Authorization": f"Bearer {p.api_key}", "Content-Type": "application/json", **p.extra_headers}
    messages = ([{"role": "system", "content": system}] if system else []) + [{"role": "user", "content": prompt}]
    payload = {"model": p.model, "messages": messages, "temperature": temperature, "max_tokens": max_tokens}
    for attempt in range(LLM_RETRIES):
        gate.note_call()
        try:
            resp = run_with_timeout(lambda: requests.post(url, headers=headers, json=payload, timeout=(5, LLM_TIMEOUT)),
                                    LLM_TIMEOUT + HARD_CAP_MARGIN, label=f"llm-{p.name}")
        except CallTimeout:
            gate.backoff("timeout", 20.0)
            raise LLMUnavailable("timeout")
        except Exception as e:
            gate.backoff(f"network error {type(e).__name__}", 20.0)
            raise LLMUnavailable(f"network error ({type(e).__name__})")
        sc = int(getattr(resp, "status_code", 0) or 0)
        if sc == 429:
            gate.backoff("429 rate limit", 60.0, floor=_parse_retry_after(resp))
            raise LLMUnavailable("HTTP 429")
        if sc >= 500:
            if attempt + 1 < LLM_RETRIES:
                STOP.wait(1.5 * (attempt + 1))
                continue
            gate.backoff(f"HTTP {sc}")
            raise LLMUnavailable(f"HTTP {sc}")
        if sc in (401, 403):
            gate.block(900, "auth/permission error (check API key)")
            raise LLMUnavailable(f"HTTP {sc} auth")
        if sc == 404:
            gate.block(600, f"model or endpoint not found ({p.model})")
            raise LLMUnavailable("HTTP 404 model")
        if sc >= 400:
            gate.backoff(f"HTTP {sc}", 15.0)
            raise LLMUnavailable(f"HTTP {sc}")
        try:
            data = resp.json()
            text = (data["choices"][0]["message"]["content"] or "").strip()
        except Exception:
            gate.backoff("malformed response", 15.0)
            raise LLMUnavailable("malformed response")
        text = re.sub(r"<think>.*?</think>", "", text, flags=re.DOTALL | re.IGNORECASE).strip()
        if not text:
            gate.backoff("empty response", 15.0)
            raise LLMUnavailable("empty response")
        gate.success()
        return text
    raise LLMUnavailable("exhausted retries")


SYSTEM_PROMPT = (
    "You are a calm, precise trading secretary for a retail investor on the Egyptian Exchange (EGX). "
    "The investor executes trades MANUALLY on the Thander app and has NO stop-loss tool or automated order features. "
    "Rules: respond ONLY in clear, professional English (translate any non-English input). "
    "Never recommend stop-loss orders, trailing stops, automated triggers, bracket orders or any unsupported execution feature. "
    "Keep guidance practical: fee-aware net P&L, breakeven, price levels, and one manual stance: "
    "Hold, Trim / Take Profit, Watch / Wait, or Rotate. Never invent prices, facts or figures. "
    "You provide decision support, not investment advice.")


def llm_generate(prompt: str, system: str = SYSTEM_PROMPT, max_tokens: int = 700, temperature: float = 0.2,
                 validate: Optional[Callable[[str], bool]] = None, line_filter: bool = True) -> tuple[str, str]:
    """
    Walk the chain DeepSeek -> OpenRouter -> Groq. Returns (cleaned_text, engine_name).
    A tier whose answer is empty (after scrubbing) or fails `validate` counts as failed and the next tier is tried.
    Raises LLMUnavailable (with every tier's reason) when none works -> caller uses the Rule-Based engine.
    """
    if not LLM_ENABLED:
        raise LLMUnavailable("LLM disabled")
    tiers = [p for p in llm_providers() if p.configured]
    if not tiers:
        raise LLMUnavailable("no LLM tier is configured (all keys missing)")
    reasons: list[str] = []
    for p in llm_providers():
        if not p.configured:
            reasons.append(f"{p.name}: not configured")
            continue
        try:
            raw = _llm_call_one(p, system, prompt, max_tokens, temperature)
            text = scrub_llm_text(raw, limit=6000, line_filter=line_filter)
            if not text or (validate is not None and not validate(text)):
                llm_gate(p.name).backoff("unusable answer", 10.0)
                raise LLMUnavailable("unusable answer")
            STATS.inc(f"llm_ok_{p.name}")
            STATS.inc("llm_ok")
            return text, p.name
        except LLMUnavailable as e:
            STATS.inc(f"llm_fail_{p.name}")
            reasons.append(f"{p.name}: {e}")
        except Exception as e:  # defensive
            STATS.inc(f"llm_fail_{p.name}")
            reasons.append(f"{p.name}: {type(e).__name__}")
    STATS.inc("llm_chain_exhausted")
    raise LLMUnavailable("; ".join(reasons))


def build_prompt(row: dict, ticker: str, current_price: Optional[float],
                 trigger_note: str = "", news_note: str = "") -> str:
    """Per-stock analysis prompt (English, fee-aware, manual-execution aware)."""
    stock_name = extract_field(row, "stock_name")
    ref_price = extract_field(row, "ref_price")
    support = extract_field(row, "support")
    resistance = extract_field(row, "resistance")
    fee_drag_pct = extract_field(row, "fee_drag_pct")
    setup_type = extract_field(row, "setup_type")
    ready_for_entry = extract_field(row, "ready_for_entry")
    notes = extract_field(row, "notes")
    sheet_price = extract_field(row, "current_price_sheet")
    breakeven_sell = extract_field(row, "breakeven_sell")
    min_profitable_sell = extract_field(row, "min_profitable_sell")
    net_pnl_3_fees = extract_field(row, "net_pnl_3_fees")
    clears_3_fee_gate = extract_field(row, "clears_3_fee_gate")
    shares = extract_field(row, "shares")
    avg_entry = extract_field(row, "avg_entry")
    effective_price = current_price if current_price is not None else sheet_price
    ref_num, fee_num = parse_number(ref_price), parse_number(fee_drag_pct)
    estimated_note = ""
    if isinstance(effective_price, float) and ref_num and ref_num > 0 and fee_num is not None:
        gross_move_pct = ((effective_price - ref_num) / ref_num) * 100
        estimated_note = (f"Estimated Gross Move vs Ref (%): {gross_move_pct:.2f}% | "
                          f"Estimated Net Move After 3-Fee Drag (%): {gross_move_pct - fee_num:.2f}%")
    extra = ""
    if trigger_note:
        extra += f"\nTrigger that fired (rule-based): {trigger_note}"
    if news_note:
        extra += f"\nRecent related headlines: {news_note}"
    return f"""
Analyze this EGX trading situation using the data below:
- Ticker: {ticker} | Stock: {stock_name}
- Current Price (EGP, TradingView real-time): {effective_price}
- Position: shares={shares} | avg entry={avg_entry}
- Reference / Watch Price (EGP): {ref_price}
- Key Support Level (EGP): {support}
- Key Resistance / Breakout Level (EGP): {resistance}
- Round-Trip + Next-Buy Fee Drag (%): {fee_drag_pct}
- Breakeven Sell Price (3 Fees): {breakeven_sell}
- Min Profitable Sell Price: {min_profitable_sell}
- Net P&L After 3 Commissions: {net_pnl_3_fees}
- Clears 3-Fee Gate: {clears_3_fee_gate}
- Setup Type: {setup_type} | Ready for Entry: {ready_for_entry}
- Notes: {notes}
- Calculated Helper: {estimated_note if estimated_note else "N/A"}{extra}

Strict rules:
1. Apply the three-commission logic (buy + sell + next rebuy commission): do NOT suggest selling unless the price yields a positive net profit after all three.
2. Compare the price with support, resistance, watch price, breakeven / minimum profitable sell, net P&L and the 3-fee gate.
3. Reply in English only, plain text for Telegram: no JSON, no markdown, no asterisks.
4. Output format: line 1 exactly "Stance: <Hold | Trim / Take Profit | Watch / Wait | Rotate>"; line 2 exactly "Conviction: <High | Medium | Low>"
   (Low = the trigger is not convincing); then at most 5 short lines, under 800 characters in total.
5. Never mention stop-loss, trailing stops or automated orders; refer only to price levels to watch and manual decisions.
""".strip()


def parse_llm_analysis(text: str, default_stance: str = "Watch / Wait") -> tuple[str, str, str]:
    """-> (stance, conviction, body_without_header_lines). Falls back to `default_stance` if the model skipped the header."""
    stance, conv, body = "", "", []
    for ln in text.splitlines():
        s = ln.strip()
        if not s:
            continue
        m = re.match(r"(?i)^stance\s*[:\-]\s*(.+)$", s)
        if m and not stance:
            stance = normalize_stance(m.group(1))
            continue
        m = re.match(r"(?i)^conviction\s*[:\-]\s*(\w+)", s)
        if m and not conv:
            conv = m.group(1).capitalize() if m.group(1).lower() in ("high", "medium", "low") else ""
            continue
        body.append(s)
    return (stance or default_stance), conv, "\n".join(body)


# ==========================================================================
# 8. TELEGRAM  (bounded retries, pacing, 429-aware, token-safe logging)
# ==========================================================================
_TG_LOCK = threading.Lock()
_TG_LAST_SEND = 0.0
_TG_BLOCK_UNTIL = 0.0
_TG_WARNED = False


def telegram_configured() -> bool:
    return bool(TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID)


def _tg_pace() -> None:
    global _TG_LAST_SEND
    with _TG_LOCK:
        wait = TELEGRAM_MIN_GAP_SECONDS - (time.monotonic() - _TG_LAST_SEND)
        if wait > 0:
            STOP.wait(wait) if not STOP.is_set() else time.sleep(min(wait, 0.2))
        _TG_LAST_SEND = time.monotonic()


def send_telegram_message(text: str) -> dict:
    """
    Send a Telegram message (plain text). Bounded: timeout per request, <= TELEGRAM_RETRIES
    attempts, honours 429 retry_after (short waits only). Raises RuntimeError on final failure.
    """
    global _TG_BLOCK_UNTIL, _TG_WARNED
    raw_text = (text or "").strip()
    if has_arabic(raw_text):
        STATS.inc("arabic_stripped")
    text = english_only(raw_text)[:4000]
    if DRY_RUN:
        log("[DRY-RUN] Telegram would send:\n" + "\n".join("    | " + ln for ln in text.splitlines()), "ALERT")
        return {"ok": True, "dry_run": True}
    if not telegram_configured():
        if not _TG_WARNED:
            _TG_WARNED = True
            log("Telegram NOT configured (TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID) - alerts only print here", "WARN")
        log("ALERT (not sent):\n" + text, "ALERT")
        raise RuntimeError("telegram not configured")
    if time.monotonic() < _TG_BLOCK_UNTIL:
        raise RuntimeError(f"telegram paused {_TG_BLOCK_UNTIL - time.monotonic():.0f}s (rate limit)")
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {"chat_id": TELEGRAM_CHAT_ID, "text": text, "disable_web_page_preview": True}
    last_err = "unknown"
    for attempt in range(TELEGRAM_RETRIES):
        if STOP.is_set() and attempt > 0:
            break
        _tg_pace()
        try:
            resp = run_with_timeout(lambda: requests.post(url, json=payload, timeout=(5, TELEGRAM_TIMEOUT)),
                                    TELEGRAM_TIMEOUT + HARD_CAP_MARGIN, label="telegram")
            if resp.status_code == 429:
                try:
                    ra = float(resp.json().get("parameters", {}).get("retry_after", 5))
                except Exception:
                    ra = 5.0
                if ra <= 10 and attempt + 1 < TELEGRAM_RETRIES:
                    STOP.wait(ra + 0.5)
                    last_err = f"429 retry_after={ra:.0f}"
                    continue
                _TG_BLOCK_UNTIL = time.monotonic() + min(ra, 300)
                raise RuntimeError(f"Telegram 429 retry_after={ra:.0f}s")
            if resp.status_code >= 500:
                last_err = f"HTTP {resp.status_code}"
                STOP.wait(1.0 * (attempt + 1))
                continue
            if 400 <= resp.status_code < 500:
                raise RuntimeError(f"Telegram HTTP {resp.status_code}: {scrub(resp.text[:150])}")  # bad token/chat: no retry
            return resp.json()
        except RuntimeError:
            raise
        except Exception as e:  # timeouts / connection errors
            last_err = f"{type(e).__name__}: {scrub(e)[:100]}"
            STOP.wait(1.0 * (attempt + 1))
    raise RuntimeError(f"Telegram send failed: {last_err}")


# ==========================================================================
# 9. SIGNALS  (profit-taking, rebound setups, rotation) + English message builders
# ==========================================================================
DISCLAIMER = "⚠️ Automated signal for decision support only - not investment advice. You decide and execute manually."


def fnum(x: Optional[float], nd: int = 2) -> str:
    return "N/A" if x is None else f"{x:,.{nd}f}"


@dataclass
class Signal:
    kind: str                      # SELL | DIP | ROTATION | DIGEST
    key: str
    ticker: str
    price: Optional[float]
    header: str
    body: str                      # reasons + facts (always sent)
    action: str                    # rule-based suggested manual action (used when no AI prompt applies)
    strength: int = 1              # 1 weak, 2 strong
    cooldown: float = 1800.0
    escalate_pct: float = 0.0
    direction: int = 1
    prompt: Optional[str] = None   # LLM prompt (None = never use an LLM)
    priority: int = 5              # lower = more urgent
    extra: dict = field(default_factory=dict)


LIVE_KINDS = ("SELL", "DIP", "ROTATION")      # price-driven alerts: only sent during active EGX hours


def net_pnl_estimate(ctx: StockCtx, price: float) -> Optional[float]:
    """Approximate net P&L after buy + sell + next-buy commissions (FEE_RATE per leg)."""
    if not ctx.shares or not ctx.avg_entry:
        return None
    return ctx.shares * (price - ctx.avg_entry) - FEE_RATE * ctx.shares * (ctx.avg_entry + 2 * price)


def detect_signals(ctx: StockCtx, price: float, prev_high: Optional[float], hist_points: int,
                   hist_span: float, delayed: bool = False, src_label: str = "") -> tuple[list[Signal], dict]:
    """
    Pure rule-based detector (no I/O) -> (signals, snapshot).
      * SELL: only for held stocks that clear the 3-fee gate (price >= min profitable sell) AND show
              a new weekly high / resistance touch / profit target / give-back from the peak.
      * DIP : only for non-held stocks pulling back to support / off the weekly high / below the watch
              price, with enough room to the nearest target to beat fees + buffer, and support not broken.
    """
    p = price
    t = ctx.ticker
    fee = ctx.fee_pct if ctx.fee_pct is not None else DEFAULT_FEE_DRAG_PCT
    hist_ok = bool(prev_high) and hist_points >= MIN_HISTORY_POINTS_FOR_HIGH and hist_span >= MIN_HISTORY_SPAN_SECONDS
    sigs: list[Signal] = []
    gain: Optional[float] = None
    gate_ok = False
    min_sell: Optional[float] = None
    if ctx.is_position and ctx.avg_entry:
        gain = (p / ctx.avg_entry - 1.0) * 100.0
        min_sell = ctx.min_sell or ctx.avg_entry * (1 + (fee + ROOM_BUFFER_PCT) / 100.0)
        gate_ok = p >= min_sell
    snap = {"ticker": t, "name": ctx.name, "price": p, "gain": gain, "gate_ok": gate_ok, "fee": fee,
            "is_position": ctx.is_position, "src_label": src_label}
    src_note = f"\n📡 Price source: {src_label} | Currency: EGP" if src_label else ""
    delayed_note = "\nNote: price comes from Yahoo and may be delayed." if delayed else ""

    # ------------------------------------------------ SELL / profit taking
    if gate_ok and gain is not None:
        reasons: list[str] = []
        if hist_ok and p > prev_high * (1 + WEEKLY_HIGH_MIN_STEP_PCT / 100.0):
            reasons.append(f"New weekly high: {fnum(p)} vs previous {fnum(prev_high)}")
        if ctx.resistance and p >= ctx.resistance * (1 - RESISTANCE_TOUCH_PCT / 100.0):
            reasons.append(f"Reached the resistance zone {fnum(ctx.resistance)}")
        if gain >= PROFIT_TARGET_PCT:
            reasons.append(f"Gain of {gain:.1f}% above average entry (target >= {PROFIT_TARGET_PCT:.1f}%)")
        if hist_ok and ctx.avg_entry:
            gain_at_high = (prev_high / ctx.avg_entry - 1.0) * 100.0
            if gain_at_high >= PROFIT_TARGET_PCT and p <= prev_high * (1 - TRAIL_PCT / 100.0):
                reasons.append(f"Gave back {(prev_high - p) / prev_high * 100.0:.1f}% from the peak ({fnum(prev_high)}) "
                               f"after a {gain_at_high:.1f}% gain - profit is slipping")
        if reasons:
            strength = 2 if (len(reasons) >= 2 or gain >= 2 * PROFIT_TARGET_PCT) else 1
            net = net_pnl_estimate(ctx, p)
            facts = [f"Price: {fnum(p)} | Avg entry: {fnum(ctx.avg_entry)} | P&L: {gain:+.1f}%",
                     f"Minimum profitable sell (3 fees): {fnum(min_sell)}"]
            if net is not None:
                facts.append(f"Estimated net after fees: {net:+,.0f} EGP on {fnum(ctx.shares, 0)} shares")
            action = ("Stance: Trim / Take Profit - consider selling most of the position manually to lock in the gain."
                      if strength == 2 else
                      "Stance: Trim / Take Profit - consider trimming roughly half manually and holding the rest.")
            header = f"💰{'🔥' if strength == 2 else ''} Take-Profit Signal - {t} ({ctx.name})"
            body = "Reasons:\n" + "\n".join(f"• {r}" for r in reasons) + "\n" + "\n".join(facts) + delayed_note + src_note
            trig = " | ".join(reasons)
            sigs.append(Signal(
                kind="SELL", key=f"SELL:{t}", ticker=t, price=p, header=header, body=body, action=action,
                strength=strength, cooldown=SELL_COOLDOWN, escalate_pct=SELL_ESCALATE_PCT, direction=1,
                prompt=build_prompt(ctx.row, t, p, trigger_note="SELL / profit-taking: " + trig),
                priority=1 if strength == 2 else 2,
                extra={"gain": gain, "ctx": ctx, "reasons": list(reasons), "src_label": src_label}))

    # ------------------------------------------------ DIP / rebound setups (non-held only)
    if not ctx.is_position:
        reasons = []
        sup = ctx.support
        breakdown = bool(sup) and p < sup * (1 - SUPPORT_BREAK_PCT / 100.0)
        if sup and not breakdown and p <= sup * (1 + DIP_NEAR_SUPPORT_PCT / 100.0):
            reasons.append(f"At / near support {fnum(sup)}")
        if hist_ok:
            pullback = (prev_high - p) / prev_high * 100.0
            if pullback >= DIP_PULLBACK_PCT:
                reasons.append(f"Pulled back {pullback:.1f}% from the weekly high {fnum(prev_high)}")
        if ctx.ref_price and p <= ctx.ref_price * (1 - DIP_BELOW_REF_PCT / 100.0):
            reasons.append(f"{(ctx.ref_price - p) / ctx.ref_price * 100.0:.1f}% below the watch price {fnum(ctx.ref_price)}")
        targets = [x for x in (ctx.resistance, prev_high if hist_ok else None, ctx.ref_price) if x and x > p]
        target = min(targets) if targets else None
        room = (target / p - 1.0) * 100.0 if target else None
        need = fee + ROOM_BUFFER_PCT
        if reasons and not breakdown and room is not None and room >= need:
            if ctx.ready.upper().startswith("YES"):
                reasons.append("Sheet: ready for entry (Ready = YES)")
            strength = 2 if len(reasons) >= 2 else 1
            score = len(reasons) + room / need
            facts = [f"Price: {fnum(p)} | Nearest target: {fnum(target)} | Upside room: {room:.1f}%",
                     f"Estimated fee drag: {fee:.2f}% (+ {ROOM_BUFFER_PCT:.1f}% buffer)"]
            if sup:
                facts.append(f"Support: {fnum(sup)} - a break of more than {SUPPORT_BREAK_PCT:.1f}% below it invalidates the setup")
            action = "Stance: Watch / Wait - constructive rebound setup; any entry is your manual decision, scaled gradually near support."
            header = f"🟢{'🔥' if strength == 2 else ''} Rebound Setup (dip near support) - {t} ({ctx.name})"
            body = "Reasons:\n" + "\n".join(f"• {r}" for r in reasons) + "\n" + "\n".join(facts) + delayed_note + src_note
            sigs.append(Signal(
                kind="DIP", key=f"DIP:{t}", ticker=t, price=p, header=header, body=body, action=action,
                strength=strength, cooldown=DIP_COOLDOWN, escalate_pct=DIP_ESCALATE_PCT, direction=-1,
                prompt=build_prompt(ctx.row, t, p, trigger_note="DIP / rebound setup: " + " | ".join(reasons)),
                priority=3, extra={"room": room, "score": score, "fee": fee, "target": target,
                                   "ctx": ctx, "reasons": list(reasons), "src_label": src_label}))
    return sigs, snap


def build_rotation(snaps: dict[str, dict], sigs: list[Signal], ctxs: dict[str, StockCtx]) -> Optional[Signal]:
    """Sell an extended winner and rotate the cash into the best dipped candidate (if the math beats fees)."""
    sell_tickers = {s.ticker for s in sigs if s.kind == "SELL"}
    sells = [s for s in snaps.values() if s["gate_ok"] and s["gain"] is not None
             and (s["ticker"] in sell_tickers or s["gain"] >= ROTATION_MIN_GAIN_PCT)]
    dips = sorted((s for s in sigs if s.kind == "DIP"), key=lambda s: s.extra.get("score", 0), reverse=True)
    if not sells or not dips:
        return None
    sell = max(sells, key=lambda s: s["gain"])
    for dip in dips:
        if dip.ticker == sell["ticker"]:
            continue
        cost = sell["fee"] + dip.extra.get("fee", DEFAULT_FEE_DRAG_PCT) + ROOM_BUFFER_PCT
        room = dip.extra.get("room", 0.0)
        if room < cost:
            continue
        sc, dc = ctxs.get(sell["ticker"]), ctxs.get(dip.ticker)
        header = f"🔄 Rotation Idea - trim {sell['ticker']} -> rotate into {dip.ticker}"
        reasons_txt = dip.body.split("\n", 1)[1] if "\n" in dip.body else dip.body
        reasons_txt = reasons_txt.split("\n📡")[0]
        body = (f"Trim: {sell['ticker']} ({sell['name']}) - gain {sell['gain']:+.1f}% at {fnum(sell['price'])} "
                f"(clears the 3-fee gate)\n"
                f"Rotate into: {dip.ticker} ({dc.name if dc else ''}) - price {fnum(dip.price)}, upside room {room:.1f}% "
                f"vs estimated rotation cost {cost:.1f}%\n"
                f"Rebound reasons:\n{reasons_txt}\n"
                f"📡 Price sources: {sell.get('src_label') or '-'} (trim) | {dip.extra.get('src_label') or '-'} (rotate into)")
        action = ("Stance: Rotate - trim the extended winner manually, then build the rebound position gradually "
                  "without exceeding your usual position size.")
        prompt = None
        if sc and dc:
            prompt = ("ROTATION analysis. Compare the TRIM candidate and the ROTATE-INTO candidate below and decide whether "
                      "rotating liquidity is worth it after all commissions.\n=== TRIM CANDIDATE ===\n"
                      + build_prompt(sc.row, sc.ticker, sell["price"], trigger_note="extended winner, cleared 3-fee gate")
                      + "\n=== ROTATE-INTO CANDIDATE ===\n"
                      + build_prompt(dc.row, dc.ticker, dip.price, trigger_note="dip rebound: " + reasons_txt[:300]))
        return Signal(kind="ROTATION", key=f"ROTATE:{sell['ticker']}>{dip.ticker}", ticker=f"{sell['ticker']}>{dip.ticker}",
                      price=None, header=header, body=body, action=action, strength=2, cooldown=ROTATION_COOLDOWN,
                      prompt=prompt, priority=2,
                      extra={"sell": sell["ticker"], "dip": dip.ticker, "sell_ctx": sc, "dip_ctx": dc,
                             "sell_price": sell["price"], "dip_price": dip.price, "cost": cost, "room": room,
                             "sell_reasons": next((x.extra.get("reasons") for x in sigs
                                                   if x.kind == "SELL" and x.ticker == sell["ticker"]), None),
                             "dip_reasons": dip.extra.get("reasons")})
    return None


# ==========================================================================
# 9B. ANALYST LAYER: LLM chain (DeepSeek -> OpenRouter -> Groq) + deterministic Rule-Based quant engine
# ==========================================================================
def engine_label(engine: str) -> str:
    return {ENGINE_DEEPSEEK: "🤖 Engine: DeepSeek", ENGINE_OPENROUTER: "🤖 Engine: OpenRouter",
            ENGINE_GROQ: "🤖 Engine: Groq", ENGINE_RULES: "⚙️ Engine: Rule-Based (deterministic quant)"}.get(engine, f"Engine: {engine}")


@dataclass
class AnalysisResult:
    engine: str                    # DeepSeek | OpenRouter | Groq | Rule-Based
    stance: str                    # Hold | Trim / Take Profit | Watch / Wait | Rotate
    verdict_key: str               # SELL | PARTIAL_SELL | BUY | BUY_SCALE | ROTATE | WAIT | IMPORTANT | INFO | AI
    text: str                      # English body
    score: int = 0                 # -100..100 (rules only)
    risk: str = ""
    conviction: str = ""
    label: str = ""                # short setup label (rules only)
    fallback_reason: str = ""      # why no LLM tier was used (rules only)
    quant: Optional["AnalysisResult"] = None   # cross-check shown beside an LLM answer

    @property
    def is_llm(self) -> bool:
        return self.engine in LLM_ENGINES

    def render(self) -> str:
        head = engine_label(self.engine)
        if self.is_llm:
            out = f"{head}\nStance: {self.stance}" + (f" | Conviction: {self.conviction}" if self.conviction else "")
            out += f"\n{self.text}" if self.text else ""
            if self.quant is not None:
                out += f"\n📐 Quant cross-check: {self.quant.stance} ({self.quant.score:+d}/100)"
            return out
        if self.fallback_reason:
            head += f" - LLM tiers unavailable: {self.fallback_reason}"
        return f"{head}\nStance: {self.stance}\n{self.text}"


def parse_technicals(ind: dict, summary: Optional[dict] = None) -> dict:
    """Pick the indicators the analyst uses from a tradingview-ta indicators dict (pure)."""
    def g(k: str) -> Optional[float]:
        try:
            v = ind.get(k)
            return float(v) if v is not None and float(v) == float(v) else None
        except Exception:
            return None
    macd, sig = g("MACD.macd"), g("MACD.signal")
    return {"rsi": g("RSI"), "macd_hist": (macd - sig) if macd is not None and sig is not None else None,
            "ema20": g("EMA20"), "sma50": g("SMA50"), "sma200": g("SMA200"), "adx": g("ADX"),
            "stoch_k": g("Stoch.K"), "close": g("close"), "rec": str((summary or {}).get("RECOMMENDATION", "") or "")}


_TECH_CACHE: dict[str, tuple[float, Optional[dict]]] = {}
_TECH_LOCK = threading.Lock()


def get_technicals(clean: str, ref_price: Optional[float]) -> Optional[dict]:
    """Daily TradingView technicals (cached). Bounded, never raises, None when unavailable or mis-scaled."""
    if not TECH_ENABLED or not HAVE_TV or clean in INJECTED_PRICES:
        return None
    now = time.monotonic()
    with _TECH_LOCK:
        hit = _TECH_CACHE.get(clean)
        if hit and now - hit[0] < TECH_TTL_SECONDS:
            return hit[1]
    if not TV_BREAKER.allow():
        return None
    tech: Optional[dict] = None
    try:
        screener = _TV_SCREENER_HINT.get(clean) or TV_SCREENERS[0]
        res = run_with_timeout(_tv_fetch_once, TV_TIMEOUT + HARD_CAP_MARGIN, clean, screener,
                               Interval.INTERVAL_1_DAY, label=f"tech-{clean}")
        if res:
            tech = parse_technicals(res["indicators"], res["summary"])
            c = tech.get("close")
            if ref_price and c and abs(c / ref_price - 1.0) * 100.0 > SANITY_HISTORY_TOL_PCT * 2:
                log_throttled(f"tech-{clean}", f"{clean}: daily technicals ignored (close {c:,.2f} vs price {ref_price:,.2f})", "WARN", 600)
                tech = None
    except Exception as e:
        log_throttled(f"tech-{clean}", f"{clean}: technicals unavailable ({type(e).__name__})", "WARN", 300)
    with _TECH_LOCK:   # failures are cached for only ~2 minutes
        _TECH_CACHE[clean] = (now if tech else now - TECH_TTL_SECONDS + 120.0, tech)
    return tech


def history_features(clean: str, price: float) -> dict:
    """Momentum / range / volatility features from price_history.json (last 7 days)."""
    now = datetime.now()
    cutoff = now - timedelta(days=7)
    pts: list[tuple[datetime, float]] = []
    with _HISTORY_LOCK:
        for it in load_price_history().get(clean, []):
            try:
                dt, v = _parse_dt(it["ts"]), float(it["price"])
                if dt and dt >= cutoff and v > 0:
                    pts.append((dt, v))
            except Exception:
                continue
    f: dict = {"n": len(pts)}
    if len(pts) < 3:
        return f
    hi, lo = max(max(v for _, v in pts), price), min(min(v for _, v in pts), price)
    f.update(high=hi, low=lo, range_pos=(price - lo) / (hi - lo) if hi > lo else 0.5, from_high=(hi - price) / hi * 100.0)

    def ret(hours: float) -> Optional[float]:
        target = now - timedelta(hours=hours)
        older = [(dt, v) for dt, v in pts if dt <= target]
        if not older or (target - older[-1][0]).total_seconds() > hours * 3600:
            return None
        return (price / older[-1][1] - 1.0) * 100.0
    f["ret_1h"], f["ret_1d"] = ret(1.0), ret(24.0)
    steps = [(pts[i][1] / pts[i - 1][1] - 1.0) * 100.0 for i in range(max(1, len(pts) - 60), len(pts))]
    f["vol"] = statistics.pstdev(steps) if len(steps) >= 5 else None
    return f


def _risk_label(vol: Optional[float], bump: int = 0) -> str:
    lvl = 1 if vol is None else (0 if vol < 0.5 else 1 if vol < 1.2 else 2)
    return ("Low", "Medium", "High")[max(0, min(2, lvl + bump))]


def _quant_core(ctx: StockCtx, price: Optional[float], kind: str, reasons: Optional[list],
                tech: Optional[dict], feats: Optional[dict]) -> AnalysisResult:
    p = price if price is not None else ctx.sheet_price
    if p is None:
        return AnalysisResult(ENGINE_RULES, "Watch / Wait", "WAIT", "• No reliable price is available for analysis.")
    if kind == "AUTO":
        kind = "SELL" if ctx.is_position else "DIP"
    feats = feats if feats is not None else history_features(ctx.ticker, p)
    tech = tech or {}
    fee = ctx.fee_pct if ctx.fee_pct is not None else DEFAULT_FEE_DRAG_PCT
    reasons = reasons or []
    lines: list[str] = []
    score = 0.0
    vol = feats.get("vol")

    def finish(stance: str, key: str, label: str, action: str, risk: str) -> AnalysisResult:
        sc = int(max(-100, min(100, round(score))))
        if tech.get("rec"):
            lines.append(f"• TradingView daily indicators: {tech['rec']}")
        body = f"Quant score: {sc:+d}/100 | Risk: {risk} | Setup: {label}\n" + "\n".join(lines + [f"Action: {action}"])
        return AnalysisResult(ENGINE_RULES, stance, key, body, sc, risk, label=label)

    mom: list[str] = []
    rsi, mh, e20, adx, sk = tech.get("rsi"), tech.get("macd_hist"), tech.get("ema20"), tech.get("adx"), tech.get("stoch_k")
    if kind == "SELL":
        if not (ctx.is_position and ctx.avg_entry):
            return AnalysisResult(ENGINE_RULES, "Watch / Wait", "WAIT", "• This stock is not an open position.")
        gain = (p / ctx.avg_entry - 1.0) * 100.0
        min_sell = ctx.min_sell or ctx.avg_entry * (1 + (fee + ROOM_BUFFER_PCT) / 100.0)
        gate = p >= min_sell
        net = net_pnl_estimate(ctx, p)
        lines.append(f"• Fees: P&L {gain:+.1f}% | minimum profitable sell {fnum(min_sell)} {'(cleared)' if gate else '(NOT cleared)'}"
                     + (f" | net ≈ {net:+,.0f} EGP" if net is not None else ""))
        if not gate:
            lines.append("• No selling before the three commissions are covered.")
            return finish("Hold", "WAIT", "Below fee gate", "Keep holding the position.", _risk_label(vol))
        score += min(30.0, gain / max(PROFIT_TARGET_PCT, 0.1) * 15.0) + min(24.0, 8.0 * len(reasons))
        if rsi is not None:
            if rsi >= 70:
                score += 15; mom.append(f"RSI {rsi:.0f} overbought")
            elif rsi >= 60:
                score += 5; mom.append(f"RSI {rsi:.0f}")
            elif rsi <= 45:
                score -= 10; mom.append(f"RSI {rsi:.0f} (not overbought - the move may continue)")
            else:
                mom.append(f"RSI {rsi:.0f}")
        if mh is not None:
            if mh < 0:
                score += 10; mom.append("MACD bearish (momentum fading)")
            else:
                score -= 3; mom.append("MACD bullish")
        if e20:
            if p < e20:
                score += 8; mom.append("price below EMA20")
            else:
                mom.append("above EMA20")
        if adx is not None and adx >= 25 and e20 and p > e20 and (mh or 0) > 0:
            score -= 12; mom.append(f"strong uptrend (ADX {adx:.0f}) - a partial trim fits better than a full exit")
        if sk is not None and sk >= 80:
            score += 6; mom.append(f"Stoch {sk:.0f} elevated")
        r1, rp = feats.get("ret_1h"), feats.get("range_pos")
        if r1 is not None and r1 <= -0.5 and gain >= PROFIT_TARGET_PCT:
            score += 8; mom.append(f"down {r1:+.1f}% over the last hour")
        if rp is not None and rp >= 0.95:
            score += 6; mom.append(f"at {rp * 100:.0f}% of the weekly range")
        if mom:
            lines.append("• Momentum: " + " | ".join(mom))
        risk = _risk_label(vol)
        if score >= 45:
            return finish("Trim / Take Profit", "SELL", "Strong take-profit", "Consider selling most of the position manually to lock in the gain.", risk)
        if score >= 20:
            return finish("Trim / Take Profit", "PARTIAL_SELL", "Partial take-profit", "Consider trimming about half manually and holding the rest.", risk)
        return finish("Hold", "WAIT", "Signal incomplete", "Keep holding; watch the peak and the resistance zone.", risk)

    # ---------------- DIP / entry-watch side (observational - the user decides manually)
    sup = ctx.support
    inval = sup * (1 - SUPPORT_BREAK_PCT / 100.0) if sup else p * 0.97      # price level that would invalidate the setup
    down_pct = max((p - inval) / p * 100.0, 0.1)
    hi = feats.get("high") if feats.get("n", 0) >= MIN_HISTORY_POINTS_FOR_HIGH else None
    targets = [x for x in (ctx.resistance, hi, ctx.ref_price) if x and x > p]
    target = min(targets) if targets else None
    room = (target / p - 1.0) * 100.0 if target else None
    need = fee + ROOM_BUFFER_PCT
    if sup and p < sup * (1 - SUPPORT_BREAK_PCT / 100.0):
        lines.append(f"• Support {fnum(sup)} is broken by more than {SUPPORT_BREAK_PCT:.1f}% - the rebound idea is invalidated.")
        return finish("Watch / Wait", "WAIT", "Support broken", "No entry; wait for price to reclaim and hold above support.", "High")
    score += min(30.0, 10.0 * len(reasons))
    if room is not None:
        ratio, rr = room / need, room / down_pct
        score += 20 if ratio >= 3 else 12 if ratio >= 2 else 5 if ratio >= 1 else -20
        score += 15 if rr >= 2 else 5 if rr >= 1 else -15
        lines.append(f"• Fees: drag {fee:.2f}% + buffer {ROOM_BUFFER_PCT:.1f}% = {need:.2f}% needed | upside room {room:.1f}% toward {fnum(target)}")
        lines.append(f"• Reward / downside: invalidation level {fnum(inval)} (-{down_pct:.1f}%) vs +{room:.1f}% => {rr:.1f}:1")
    else:
        score -= 10
        lines.append("• No target above the current price.")
    if rsi is not None:
        if rsi <= 35:
            score += 15; mom.append(f"RSI {rsi:.0f} oversold")
        elif rsi <= 45:
            score += 6; mom.append(f"RSI {rsi:.0f}")
        elif rsi >= 60:
            score -= 8; mom.append(f"RSI {rsi:.0f} elevated for an entry")
        else:
            mom.append(f"RSI {rsi:.0f}")
    if mh is not None and mh > 0:
        score += 6; mom.append("MACD improving")
    sma50, sma200 = tech.get("sma50"), tech.get("sma200")
    knife = bool(sma50 and p < sma50 and mh is not None and mh < 0 and adx is not None and adx >= 25)
    if knife:
        score -= 20; mom.append(f"strong downtrend (ADX {adx:.0f}, below SMA50) - falling-knife risk")
    if sma200:
        score += 5 if p > sma200 else -5
    r1, rp = feats.get("ret_1h"), feats.get("range_pos")
    if r1 is not None and r1 > 0 and rp is not None and rp <= 0.35:
        score += 5; mom.append("rebound starting")
    if rp is not None and rp <= 0.2:
        score += 6
    if vol is not None and vol > 1.5:
        score -= 5
    if ctx.ready.upper().startswith("YES"):
        score += 5
    if mom:
        lines.append("• Momentum: " + " | ".join(mom))
    risk = _risk_label(vol, 1 if knife else 0)
    if score >= 50:
        return finish("Watch / Wait", "BUY", "Constructive rebound setup",
                      f"Constructive near support. Any entry is your manual decision - scale in gradually; the setup is invalid below {fnum(inval)}.", risk)
    if score >= 25:
        return finish("Watch / Wait", "BUY_SCALE", "Developing rebound setup",
                      f"Developing setup; wait for confirmation before any manual entry. Invalid below {fnum(inval)}.", risk)
    return finish("Watch / Wait", "WAIT", "Weak setup", "Signal is weak; wait for a confirmed rebound.", risk)


def quant_analyze(ctx: StockCtx, price: Optional[float], kind: str = "AUTO", reasons: Optional[list] = None,
                  tech: Optional[dict] = None, feats: Optional[dict] = None) -> AnalysisResult:
    """Deterministic fee-aware technical / momentum / risk engine. Never raises."""
    try:
        return _quant_core(ctx, price, kind, reasons, tech, feats)
    except Exception as e:
        return AnalysisResult(ENGINE_RULES, "Watch / Wait", "WAIT", f"• Quant calculation unavailable ({type(e).__name__}).")


def quant_rotation(sig: Signal) -> AnalysisResult:
    ex = sig.extra
    sc, dc = ex.get("sell_ctx"), ex.get("dip_ctx")
    if not (sc and dc):
        return AnalysisResult(ENGINE_RULES, "Hold", "WAIT", "• Rotation data is incomplete.")
    a = quant_analyze(sc, ex.get("sell_price"), "SELL", ex.get("sell_reasons"), get_technicals(sc.ticker, ex.get("sell_price")))
    b = quant_analyze(dc, ex.get("dip_price"), "DIP", ex.get("dip_reasons"), get_technicals(dc.ticker, ex.get("dip_price")))
    cost, room = float(ex.get("cost", 0.0)), float(ex.get("room", 0.0))
    edge = room - cost
    ok = a.score >= 20 and b.score >= 25 and edge >= 0
    stance = "Rotate" if ok else "Hold"
    text = (f"Net edge after rotation cost: {edge:+.1f}%\n"
            f"• Trim side {sc.ticker}: {a.stance} ({a.score:+d})\n• Rotate-into side {dc.ticker}: {b.stance} ({b.score:+d})\n"
            f"• Rotation cost {cost:.1f}% vs upside room {room:.1f}%\n"
            f"Action: {'Trim the extended winner manually, then build the rebound position gradually.' if ok else 'No rotation now; one side is not convincing enough.'}")
    return AnalysisResult(ENGINE_RULES, stance, "ROTATE" if ok else "WAIT", text, int((a.score + b.score) / 2),
                          _risk_label(None, 1 if not ok else 0))


def _quant_for_signal(sig: Signal) -> AnalysisResult:
    try:
        if sig.kind in ("SELL", "DIP") and sig.extra.get("ctx") is not None:
            ctx = sig.extra["ctx"]
            return quant_analyze(ctx, sig.price, sig.kind, sig.extra.get("reasons"), get_technicals(ctx.ticker, sig.price))
        if sig.kind == "ROTATION":
            return quant_rotation(sig)
    except Exception as e:
        return AnalysisResult(ENGINE_RULES, "Watch / Wait", "WAIT", f"• Quant analysis unavailable ({type(e).__name__}).")
    return AnalysisResult(ENGINE_RULES, "Watch / Wait", "INFO", sig.action or "Informational.")


def analyze_signal(sig: Signal) -> Optional[AnalysisResult]:
    """
    LLM chain first (DeepSeek -> OpenRouter -> Groq); the deterministic quant engine ALWAYS runs and takes over
    when every LLM tier is disabled / unconfigured / failing / timed out.  Never raises.  Returns None only when an
    LLM judged a weak signal low-conviction (LLM_CAN_VETO) or RULES_CAN_VETO is on and the rules say wait.
    """
    quant = _quant_for_signal(sig)
    tag = f"{sig.kind} {sig.ticker}"
    if not sig.prompt:
        STATS.inc("analysis_rules")
        log(f"analysis {tag}: RULE-BASED (no LLM prompt for this alert type)", "INFO")
        return quant
    reason = ""
    try:
        hint = "\n\nQuantitative pre-analysis (deterministic, for cross-check): " + quant.text.replace("\n", " | ")[:400]
        raw, engine = llm_generate(sig.prompt + hint, max_tokens=500)
        stance, conv, body = parse_llm_analysis(raw, default_stance=quant.stance)
        if LLM_CAN_VETO and sig.strength < 2 and sig.kind in ("SELL", "DIP") and conv.lower() == "low":
            STATS.inc("alerts_vetoed")
            log(f"analysis {tag}: {engine} vetoed weak signal (low conviction)", "INFO")
            return None
        STATS.inc("analysis_llm")
        STATS.inc(f"analysis_{engine}")
        log(f"analysis {tag}: {engine} | quant cross-check {quant.stance} ({quant.score:+d})", "INFO")
        return AnalysisResult(engine, stance, "AI", body[:1200], conviction=conv, quant=quant)
    except LLMUnavailable as e:
        reason = str(e)
    except Exception as e:  # defensive: analysis must never block an alert
        reason = scrub(e)[:60]
    STATS.inc("llm_fallback")
    STATS.inc("analysis_rules")
    quant.fallback_reason = _short(reason, 160)
    log(f"analysis {tag}: RULE-BASED (LLM tiers unavailable: {reason[:120]})", "WARN")
    if RULES_CAN_VETO and sig.strength < 2 and sig.kind in ("SELL", "DIP") and quant.verdict_key == "WAIT":
        STATS.inc("alerts_vetoed")
        return None
    return quant


def heuristic_analysis(ctx: StockCtx, price: Optional[float], note: str = "", tech: Optional[dict] = None) -> str:
    """Rule-Based English analysis for one stock (offline unless `tech` is supplied)."""
    p = price if price is not None else ctx.sheet_price
    res = quant_analyze(ctx, p, "AUTO", tech=tech)
    res.fallback_reason = note.strip() if note else ""
    return f"📊 {ctx.ticker} ({ctx.name}) | Price: {fnum(p)} EGP\n{res.render()}"


def analyze_with_llm(row: dict, ticker: str, current_price: Optional[float]) -> str:
    """LLM-chain analysis for one sheet row (never raises, never hangs). Falls back to the Rule-Based engine."""
    ctx = build_ctx_from_row(row, ticker)
    quant = quant_analyze(ctx, current_price if current_price is not None else ctx.sheet_price, "AUTO",
                          tech=get_technicals(ticker, current_price))
    try:
        raw, engine = llm_generate(build_prompt(row, ticker, current_price) +
                                   "\n\nQuantitative pre-analysis: " + quant.text.replace("\n", " | ")[:400], max_tokens=500)
        stance, conv, body = parse_llm_analysis(raw, default_stance=quant.stance)
        STATS.inc("analysis_llm"); STATS.inc(f"analysis_{engine}")
        res = AnalysisResult(engine, stance, "AI", body[:1200], conviction=conv, quant=quant)
        return f"📊 {ticker} ({ctx.name}) | Price: {fnum(current_price)} EGP\n{res.render()}"
    except Exception as e:
        STATS.inc("llm_fallback"); STATS.inc("analysis_rules")
        quant.fallback_reason = _short(str(e) if isinstance(e, LLMUnavailable) else scrub(e), 160)
        log(f"analysis {ticker}: RULE-BASED (LLM tiers unavailable: {quant.fallback_reason[:100]})", "WARN")
        return f"📊 {ticker} ({ctx.name}) | Price: {fnum(current_price)} EGP\n{quant.render()}"


# ==========================================================================
# 10. NEWS  (resilient RSS polling, relevance scoring, de-duplication - collected silently, delivered as a digest)
# ==========================================================================
def _kw(words: list[str]) -> list[tuple[str, "re.Pattern"]]:
    out = []
    for w in words:
        pat = r"\b" + re.escape(w) + r"\b" if w.isascii() else re.escape(w)
        out.append((w, re.compile(pat, re.IGNORECASE)))
    return out


NEWS_CATEGORIES: dict[str, tuple[float, list, str]] = {
    "macro": (3.0, _kw(["central bank of egypt", "CBE", "interest rate", "rate hike", "rate cut", "MPC", "monetary policy",
                        "inflation", "CPI", "egyptian pound", "devaluation", "exchange rate", "IMF", "dollar", "treasury bills",
                        "سعر الفائدة", "البنك المركزي", "لجنة السياسة النقدية", "التضخم", "الجنيه", "سعر الصرف",
                        "صندوق النقد", "الدولار", "أذون الخزانة"]), "Macro / monetary policy"),
    "commodity": (2.0, _kw(["oil", "brent", "natural gas", "LNG", "fertilizer", "fertiliser", "urea", "ammonia", "steel",
                            "cement", "suez canal", "gas supply", "النفط", "برنت", "الغاز", "الأسمدة", "اليوريا",
                            "الحديد", "الأسمنت", "قناة السويس"]), "Commodities / energy / industry"),
    "market": (2.0, _kw(["EGX", "EGX30", "egyptian exchange", "IPO", "dividend", "tender offer", "acquisition", "merger",
                         "earnings", "net profit", "FRA", "capital increase", "trading halt", "suspended",
                         "البورصة المصرية", "البورصة", "المؤشر الرئيسي", "توزيعات", "استحواذ", "أرباح",
                         "الرقابة المالية", "زيادة رأس المال", "وقف التداول", "طرح"]), "Equities / corporate"),
}
_EGYPT_CTX = re.compile(r"\b(egypt|egyptian|cairo|egx|cbe)\b|مصر|المصري|المصرية|القاهرة|البورصة", re.IGNORECASE)
_NAME_NOISE = re.compile(r"\b(co|company|plc|sae|s\.a\.e|industries|group|holding|holdings|egypt|for|and|&)\b\.?", re.IGNORECASE)

DEFAULT_NEWS_FEEDS: list[tuple[str, str]] = []


def _gn(query: str, lang: str = "en") -> str:
    hl = "ar" if lang == "ar" else "en"
    return f"https://news.google.com/rss/search?q={quote_plus(query)}&hl={hl}&gl=EG&ceid=EG:{hl}"


DEFAULT_NEWS_FEEDS += [
    ("GN: EGX", _gn('EGX OR "Egyptian Exchange" OR "EGX30" when:1d')),
    ("GN: CBE & rates", _gn('"Central Bank of Egypt" OR "Egypt interest rate" OR "Egypt inflation" when:1d')),
    ("GN: EGP & IMF", _gn('"Egyptian pound" OR "Egypt IMF" OR "Egypt devaluation" when:1d')),
    ("GN: commodities", _gn('Egypt fertilizer OR "Egypt gas" OR "Egypt cement" OR "Egypt steel" OR "Suez Canal" when:1d')),
    ("GN: البورصة", _gn("البورصة المصرية when:1d", "ar")),
    ("GN: المركزي", _gn("البنك المركزي المصري سعر الفائدة when:1d", "ar")),
    ("GN: الجنيه", _gn("الجنيه المصري الدولار when:1d", "ar")),
    ("DailyNewsEgypt", "https://dailynewsegypt.com/feed/"),
    ("EgyptIndependent", "https://www.egyptindependent.com/feed/"),
]
for _item in [x for x in NEWS_EXTRA_FEEDS.split(";") if "|" in x]:
    try:
        _n, _u = _item.split("|", 1)
        DEFAULT_NEWS_FEEDS.append((_n.strip(), _u.strip()))
    except Exception:
        pass


@dataclass
class NewsItem:
    title: str
    link: str
    source: str
    summary: str
    published: Optional[datetime]


def _strip_tags(s: str) -> str:
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", s or ""))).strip()


def parse_rss(content: bytes) -> list[NewsItem]:
    """Parse RSS/Atom defensively (rejects DTD/entities -> no XML bombs)."""
    if b"<!ENTITY" in content or b"<!DOCTYPE" in content[:2000].replace(b"<!doctype", b"<!DOCTYPE") and b"<!ENTITY" in content:
        raise ValueError("XML with entities rejected")
    root = ET.fromstring(content)
    items: list[NewsItem] = []
    for node in list(root.iter("item")) + list(root.iter("{http://www.w3.org/2005/Atom}entry")):
        def txt(tag: str) -> str:
            el = node.find(tag)
            if el is None:
                el = node.find("{http://www.w3.org/2005/Atom}" + tag)
            return (el.text or "").strip() if el is not None and el.text else ""
        title = _strip_tags(txt("title"))
        if not title:
            continue
        link = txt("link")
        if not link:
            le = node.find("{http://www.w3.org/2005/Atom}link")
            link = le.get("href", "") if le is not None else ""
        src_el = node.find("source")
        source = _strip_tags(src_el.text) if src_el is not None and src_el.text else ""
        pub = None
        raw = txt("pubDate") or txt("published") or txt("updated")
        if raw:
            try:
                pub = parsedate_to_datetime(raw)
            except Exception:
                try:
                    pub = datetime.fromisoformat(raw.replace("Z", "+00:00"))
                except Exception:
                    pub = None
        if pub is not None and pub.tzinfo is None:
            pub = pub.replace(tzinfo=timezone.utc)
        items.append(NewsItem(title, link, source, _strip_tags(txt("description") or txt("summary"))[:400], pub))
    return items


def fetch_feed(url: str) -> list[NewsItem]:
    """Download + parse one feed. Hard-capped in time and size. Raises on failure (caller isolates)."""
    def _get() -> bytes:
        resp = requests.get(url, timeout=(4, NEWS_TIMEOUT), stream=True,
                            headers={"User-Agent": "Mozilla/5.0 (EGX-Secretary)", "Accept": "application/rss+xml, text/xml, */*"})
        resp.raise_for_status()
        buf, size = [], 0
        for chunk in resp.iter_content(65536):
            size += len(chunk)
            if size > NEWS_MAX_BYTES:
                break
            buf.append(chunk)
        resp.close()
        return b"".join(buf)

    content = run_with_timeout(_get, NEWS_TIMEOUT + HARD_CAP_MARGIN, label="news")
    return parse_rss(content)


def score_headline(item: NewsItem, aliases: dict[str, list]) -> tuple[float, list[str], list[str]]:
    text = f"{item.title} {item.summary}"
    score, tags = 0.0, []
    for _cat, (w, pats, label) in NEWS_CATEGORIES.items():
        hits = [kw for kw, rx in pats if rx.search(text)]
        if hits:
            score += w + min(len(hits) - 1, 2) * 0.5
            tags.append(label)
    if _EGYPT_CTX.search(text):
        score += 1.0
    tickers = [t for t, rxs in aliases.items() if any(rx.search(text) for rx in rxs)]
    if tickers:
        score += 3.0
    if item.published is not None:
        age_h = (datetime.now(timezone.utc) - item.published).total_seconds() / 3600.0
        if age_h <= 2:
            score += 1.0
    if any(rx.search(text) for _w, rx in NEWS_NOISE):
        score -= 4.0   # sports / lifestyle / daily gold roundups etc.
    return score, tags, tickers


def _short_name(name: str) -> str:
    s = _NAME_NOISE.sub(" ", name or "")
    return re.sub(r"\s+", " ", s).strip(" .,-")


def build_aliases(ctxs: dict[str, StockCtx]) -> dict[str, list]:
    out: dict[str, list] = {}
    for t, c in ctxs.items():
        pats = [re.compile(r"\b" + re.escape(t) + r"\b", re.IGNORECASE)]
        if c.name and len(c.name) >= 6:
            pats.append(re.compile(re.escape(c.name), re.IGNORECASE))
            sn = _short_name(c.name)
            if len(sn) >= 6:
                pats.append(re.compile(re.escape(sn), re.IGNORECASE))
        out[t] = pats
    return out


def _title_hash(title: str) -> str:
    t = re.sub(r"\s[-–|]\s[^-–|]{2,40}$", "", title.lower())
    t = re.sub(r"[^\w\u0600-\u06FF]+", "", t)
    return hashlib.sha1(t.encode("utf-8", "ignore")).hexdigest()[:16]


# ==========================================================================
# 10B. NEWS ADVISOR  (clustering, relevance, impact classification; feeds the silent accumulator)
# ==========================================================================
NEWS_NOISE = _kw(["football", "soccer", "premier league", "champions league", "celebrity", "horoscope", "recipe",
                  "weather", "fashion", "gold prices today", "gold price today", "أسعار الذهب اليوم", "سعر الذهب اليوم",
                  "كرة القدم", "الدوري", "مباراة", "حظك", "الطقس", "مسلسل", "الأبراج"])
NEWS_POS = _kw(["profit rises", "profits rise", "net profit up", "record profit", "beats estimates", "surge", "soar",
                "jumps", "rallies", "upgrade", "dividend", "bonus shares", "wins contract", "awarded", "strong demand",
                "record high", "حقق أرباحا", "ارتفاع الأرباح", "نمو الأرباح", "توزيعات", "أسهم مجانية", "قفز", "يرتفع",
                "ارتفع", "ترقية", "عقد جديد", "فوز بعقد"])
NEWS_NEG = _kw(["profit falls", "profits fall", "net loss", "losses", "misses estimates", "plunge", "slump", "tumbles",
                "drops", "declines", "downgrade", "penalty", "trading halt", "suspended", "lawsuit", "default",
                "delisting", "shortage", "تراجع", "هبوط", "انخفض", "خسائر", "خسارة", "تراجع الأرباح", "وقف التداول",
                "غرامة", "إيقاف", "نقص", "تعثر", "شطب"])
SECTORS: dict[str, dict] = {
    "fertilizer": {"label": "Fertilizers & chemicals", "tickers": ["ABUK", "MFPC", "SKPC"], "name": ["fertili", "chemical", "petrochem"],
                   "news": ["fertilizer", "fertiliser", "urea", "ammonia", "nitrogen", "gas supply", "gas supplies",
                            "الأسمدة", "اليوريا", "الأمونيا", "إمدادات الغاز"]},
    "banks": {"label": "Banks", "tickers": ["COMI", "CIEB", "HDBK", "ADIB", "QNBA"], "name": ["bank"],
              "news": ["egyptian banks", "banking sector", "bank lending", "bank deposits", "savings certificates",
                       "البنوك", "القطاع المصرفي", "شهادات الادخار"]},
    "real_estate": {"label": "Real estate & construction", "tickers": ["TMGH", "PHDC", "OCDI", "EMFD", "ORAS"],
                    "name": ["real estate", "development", "housing", "properties", "construction", "cement", "palm hills", "talaat"],
                    "news": ["real estate", "property market", "housing", "developers", "construction sector", "cement",
                             "العقارات", "التطوير العقاري", "المقاولات", "الأسمنت"]},
    "telecom": {"label": "Telecom", "tickers": ["ETEL"], "name": ["telecom"],
                "news": ["telecom", "mobile operators", "5g", "spectrum", "الاتصالات", "المحمول"]},
    "food": {"label": "Food", "tickers": ["EFID", "JUFO", "DOMT"], "name": ["food", "edita", "juhayna", "dairy", "domty"],
             "news": ["food prices", "wheat", "sugar prices", "edible oil", "dairy", "الغذاء", "القمح", "السكر", "الزيوت"]},
    "oil_gas": {"label": "Oil & energy", "tickers": ["AMOC"], "name": ["oil", "petroleum", "lubricant"],
                "news": ["crude oil", "brent", "oil prices", "lubricants", "petroleum", "النفط", "برنت", "الخام", "البترول"]},
    "steel": {"label": "Steel", "tickers": ["ESRS"], "name": ["steel"],
              "news": ["steel", "rebar", "iron ore", "الحديد", "حديد التسليح"]},
}
SECTOR_NEWS_RX = {k: _kw(v["news"]) for k, v in SECTORS.items()}
# Macro events -> effect on the market (+1/-1) and on sectors. Heuristic first-order effects, NOT forecasts.
MACRO_RULES: list[dict] = [
    {"label": "Pound weakening", "market": 0, "sec": {"fertilizer": 1, "oil_gas": 1, "food": -1, "real_estate": -1, "telecom": -1},
     "rx": _kw(["devaluation", "devalues", "devalue", "float the pound", "floating the pound", "weaker pound", "pound slides",
                "pound weakens", "pound falls", "تعويم", "خفض قيمة الجنيه", "تراجع الجنيه", "انخفاض الجنيه", "هبوط الجنيه"])},
    {"label": "Pound strengthening", "market": 0, "sec": {"fertilizer": -1, "oil_gas": -1, "food": 1, "real_estate": 1, "telecom": 1},
     "rx": _kw(["pound strengthens", "pound gains", "pound rallies", "stronger pound", "ارتفاع الجنيه", "تحسن الجنيه", "صعود الجنيه"])},
    {"label": "Rate cut", "market": 1, "sec": {"real_estate": 1},
     "rx": _kw(["rate cut", "cuts interest", "cut interest rates", "cuts rates", "lowers interest", "خفض الفائدة",
                "خفض أسعار الفائدة", "خفض سعر الفائدة"])},
    {"label": "Rate hike", "market": -1, "sec": {"real_estate": -1},
     "rx": _kw(["rate hike", "raises interest", "hikes interest", "hikes rates", "raise interest rates", "رفع الفائدة",
                "رفع أسعار الفائدة", "رفع سعر الفائدة"])},
    {"label": "IMF support", "market": 1, "sec": {},
     "rx": _kw(["IMF tranche", "IMF disburse", "IMF approves", "IMF deal", "IMF agreement", "شريحة صندوق النقد",
                "موافقة صندوق النقد", "اتفاق مع صندوق النقد"])},
    {"label": "Gas supply cut", "market": 0, "sec": {"fertilizer": -1, "steel": -1},
     "rx": _kw(["gas supply cut", "gas supplies cut", "gas shortage", "cut gas supplies", "halt gas supplies",
                "reduce gas supplies", "خفض إمدادات الغاز", "نقص الغاز", "توقف إمدادات الغاز", "قطع الغاز"])},
    {"label": "Fertilizer price rise", "market": 0, "sec": {"fertilizer": 1},
     "rx": _kw(["urea prices rise", "urea prices jump", "urea prices surge", "fertilizer prices rise", "ارتفاع أسعار اليوريا",
                "ارتفاع أسعار الأسمدة"])},
]
HIGH_IMPACT_RX = _kw(["interest rate decision", "MPC", "monetary policy committee", "holds interest", "keeps interest",
                      "raises key rates", "لجنة السياسة النقدية", "تثبيت أسعار الفائدة", "يثبت الفائدة", "قرار المركزي",
                      "trading halt", "suspends trading", "وقف التداول", "Moody's", "Fitch", "S&P Global Ratings",
                      "credit rating", "التصنيف الائتماني"])
HIGH_IMPACT_MACRO_LABELS = {"Pound weakening", "Pound strengthening", "Rate cut", "Rate hike"}
_FX_WORDS = _kw(["dollar", "usd", "egyptian pound", "egp", "الدولار", "الجنيه"])
_FX_QUOTE = _kw(["rate", "price", "exchange", "trades", "closes", "opens", "against", "سعر", "مقابل", "يسجل", "يرتفع",
                 "يتراجع", "يستقر", "أسعار"])
FX_TOPIC = "FX:USDEGP"
_AR_MARKS = re.compile(r"[\u0617-\u061A\u064B-\u0652\u0640]")


def _norm_ar(text: str) -> str:
    text = re.sub(r"[أإآ]", "ا", _AR_MARKS.sub("", text or ""))
    return text.replace("ة", "ه").replace("ى", "ي")


_NEWS_STOPWORDS = {_norm_ar(w) for w in (
    "the a an of in on at to for and or as is are was by with from after over amid says say egypt egyptian new today news "
    "في من على الى إلى عن مع هذا هذه بعد قبل ان أن مصر المصري المصرية اليوم").split()}


def split_headline(title: str, source: str = "") -> tuple[str, str]:
    """Strip the ' - Outlet' suffix Google News appends -> (clean_title, outlet_from_suffix)."""
    t = re.sub(r"\s+", " ", html.unescape(title or "")).strip()
    m = re.search(r"\s[-–—|]\s([^-–—|]{2,45})$", t)
    if not m:
        return t, ""
    suffix, src = m.group(1).strip(), (source or "").lower().strip()
    if (src and (suffix.lower() in src or src in suffix.lower())) or (not src and len(suffix.split()) <= 4):
        return t[:m.start()].strip(), suffix
    return t, ""


def news_tokens(title: str) -> frozenset:
    toks = set()
    for m in re.finditer(r"\d+(?:[.,]\d+)?|[a-z]+|[\u0600-\u06FF]+", _norm_ar((title or "").lower())):
        w = m.group(0).replace(",", ".")
        if w[0].isdigit():
            toks.add(w)
            continue
        if w.startswith("ال") and len(w) > 4:
            w = w[2:]
        if len(w) >= 3 and w not in _NEWS_STOPWORDS:
            toks.add(w)
    return frozenset(toks)


def is_same_story(a: frozenset, b: frozenset) -> bool:
    """Near-duplicate test on token sets (Jaccard, +bonus for shared numbers, or high containment)."""
    if len(a) < 3 or len(b) < 3:
        return False
    inter = a & b
    if not inter:
        return False
    jac = len(inter) / len(a | b)
    bonus = 0.2 if (any(x[0].isdigit() for x in inter) and len(inter) >= 3) else 0.0
    cont = len(inter) / min(len(a), len(b))
    return jac + bonus >= NEWS_CLUSTER_SIM or (cont >= 0.75 and len(inter) >= 4)


def fx_value(text: str) -> Optional[float]:
    vals = []
    for m in re.finditer(r"(?<![\d.,])(\d{2,3}(?:[.,]\d{1,3})?)(?!\d)", text or ""):
        v = float(m.group(1).replace(",", "."))
        if 10.0 <= v <= 500.0:
            vals.append(v)
    return _median(vals) if vals else None


def news_topic_key(text: str) -> tuple[str, Optional[float]]:
    """Routine USD/EGP quote headlines from many outlets share ONE topic (merged into a single summary)."""
    if any(rx.search(text) for _w, rx in _FX_WORDS) and any(rx.search(text) for _w, rx in _FX_QUOTE):
        v = fx_value(text)
        if v is not None:
            return FX_TOPIC, v
    return "", None


def _short(text: str, n: int) -> str:
    text = re.sub(r"\s+", " ", text or "").strip()
    return text if len(text) <= n else text[: n - 1].rstrip() + "…"


def _parse_sector_map(text: str) -> dict[str, set]:
    out: dict[str, set] = {}
    for item in re.split(r"[;\n]+", text or ""):
        if "=" in item:
            k, v = item.split("=", 1)
            out[k.strip().lower()] = {x.strip().upper() for x in re.split(r"[,\s]+", v) if x.strip()}
    return out


def build_sector_index(ctxs: dict) -> dict[str, set]:
    """ticker -> sector keys (defaults, NEWS_SECTOR_MAP overrides, and stock-name keywords)."""
    extra = _parse_sector_map(NEWS_SECTOR_MAP)
    idx: dict[str, set] = defaultdict(set)
    for t, c in ctxs.items():
        nm = (getattr(c, "name", "") or "").lower()
        for key, sec in SECTORS.items():
            if t in sec["tickers"] or t in extra.get(key, ()) or any(w in nm for w in sec["name"]):
                idx[t].add(key)
    return dict(idx)


def sectors_in_text(text: str) -> set:
    return {k for k, rxs in SECTOR_NEWS_RX.items() if any(rx.search(text) for _w, rx in rxs)}


@dataclass(eq=False)
class NewsCluster:
    items: list = field(default_factory=list)       # (NewsItem, clean_title)
    tokens: frozenset = frozenset()
    topic: str = ""
    sources: list = field(default_factory=list)
    score: float = 0.0
    tags: list = field(default_factory=list)
    tickers: list = field(default_factory=list)
    fx_vals: list = field(default_factory=list)
    fx_move: float = 0.0     # signed % vs last reference
    fx_dir: int = 0          # +1 dollar up (pound weaker), -1 dollar down
    created: float = field(default_factory=time.monotonic)
    hold_until: float = 0.0
    defers: int = 0
    cid: str = ""

    def add(self, it: "NewsItem", clean: str, src: str, score: float, tags: list, tickers: list, fx: Optional[float]) -> None:
        self.items.append((it, clean))
        if src and src not in self.sources:
            self.sources.append(src)
        self.score = max(self.score, score)
        self.tags += [x for x in tags if x not in self.tags]
        self.tickers += [x for x in tickers if x not in self.tickers]
        if fx is not None:
            self.fx_vals.append(fx)
        if not self.cid:
            self.cid = _title_hash(clean)

    @property
    def best_title(self) -> str:
        return self.items[0][1] if self.items else ""

    @property
    def fx(self) -> Optional[float]:
        return _median(self.fx_vals)

    @property
    def text(self) -> str:
        return " ".join(f"{c} {it.summary}" for it, c in self.items[:6])


def news_link_for(c: NewsCluster) -> str:
    """Never dump long Google News redirect URLs; show a link only when it is a short direct publisher URL."""
    if NEWS_LINKS == "none":
        return ""
    for it, _c in c.items:
        link = it.link or ""
        if link and (NEWS_LINKS == "all" or ("news.google." not in link and len(link) <= 110)):
            return link
    return ""


def classify_cluster(c: NewsCluster, ctxs: dict, held: set, sector_idx: dict) -> Optional[dict]:
    """Relevance gate: portfolio / watchlist / sector / macro / high-score only. Generic and noisy items -> None."""
    text = c.text
    noise = any(rx.search(text) for _w, rx in NEWS_NOISE)
    direct = [t for t in c.tickers if t in ctxs]
    secs = sectors_in_text(text) if c.score >= NEWS_MIN_SCORE else set()
    via_sector = sorted({t for t, ss in sector_idx.items() if ss & secs} - set(direct))
    macro = any(rx.search(text) for r in MACRO_RULES for _w, rx in r["rx"]) or any(rx.search(text) for _w, rx in HIGH_IMPACT_RX)
    held_d = [t for t in direct if t in held]
    held_s = [t for t in via_sector if t in held]
    info = {"direct": direct, "via_sector": via_sector, "sectors": sorted(secs), "macro": macro, "noise": noise,
            "held": held_d + held_s, "watch": [t for t in direct + via_sector if t not in held]}
    if held_d:
        info.update(tier="portfolio", rank=0)
    elif held_s:
        info.update(tier="portfolio", rank=1)
    elif direct:
        info.update(tier="watchlist", rank=2)
    elif via_sector:
        info.update(tier="watchlist", rank=3)
    elif macro and not noise:
        info.update(tier="macro", rank=4)
    elif c.score >= NEWS_HIGH_SCORE and not noise:
        info.update(tier="high", rank=5)
    else:
        return None
    if noise and info["rank"] >= 2 and not direct:
        return None
    return info


@dataclass
class NewsAssessment:
    impact: str                       # positive | negative | mixed | neutral
    confidence: str                   # high | medium | low
    summary: str
    stance: str                       # Hold | Trim / Take Profit | Watch / Wait | Rotate
    note: str = ""                    # one practical manual line
    why: list = field(default_factory=list)
    per_ticker: dict = field(default_factory=dict)   # ticker -> +1 / -1
    sectors: list = field(default_factory=list)      # English sector labels
    source: str = ENGINE_RULES                       # engine that produced this assessment
    fallback_reason: str = ""


def assess_news_rules(text: str, info: dict, ctxs: dict, sector_idx: dict, use_lexicon: bool = True) -> tuple[str, str, list, dict]:
    """Deterministic impact: lexicon + macro/sector rules applied to the user's own names. -> (impact, confidence, why, per_ticker)"""
    pos = min(3, sum(1 for _w, rx in NEWS_POS if rx.search(text))) if use_lexicon else 0
    neg = min(3, sum(1 for _w, rx in NEWS_NEG if rx.search(text))) if use_lexicon else 0
    why: list[str] = []
    per: dict[str, int] = {}
    scope = list(ctxs) if info.get("tier") in ("macro", "high") else list(dict.fromkeys(list(info.get("direct") or []) + list(info.get("via_sector") or [])))
    for r in MACRO_RULES:
        if not any(rx.search(text) for _w, rx in r["rx"]):
            continue
        up, down = [], []
        for t in scope:
            e = sum(r["sec"].get(sk, 0) for sk in sector_idx.get(t, ()))
            if e:
                (up if e > 0 else down).append(t)
                per[t] = per.get(t, 0) + (1 if e > 0 else -1)
        pos, neg = pos + (1 if up else 0), neg + (1 if down else 0)
        if up or down:
            bits = ([f"supports {', '.join(up[:3])}"] if up else []) + ([f"pressures {', '.join(down[:3])}"] if down else [])
            why.append(f"{r['label']}: " + " / ".join(bits))
        elif r["market"]:
            pos, neg = pos + (r["market"] > 0), neg + (r["market"] < 0)
            why.append(f"{r['label']}: broad market {'tailwind' if r['market'] > 0 else 'headwind'}")
    diff = pos - neg
    impact = "mixed" if (pos and neg and abs(diff) < 2) else "positive" if diff >= 1 else "negative" if diff <= -1 else "neutral"
    conf = "high" if abs(diff) >= 3 else "medium" if abs(diff) == 2 else "low"
    if impact in ("positive", "negative") and not per:
        sign = 1 if impact == "positive" else -1
        per = {t: sign for t in (info.get("direct") or [])}
    if pos and not why:
        why.append("Positive wording in the news")
    if neg and not why:
        why.append("Negative wording in the news")
    return impact, conf, why, {t: v for t, v in per.items() if v}


def news_stance(impact: str, tier: str, per: dict, held: list) -> tuple[str, str]:
    """-> (stance, one practical manual line). Never mentions stop-loss or automated execution."""
    if tier == "portfolio":
        if impact == "negative":
            return "Hold", "Review the position and avoid adding until the impact is clear; do not sell on the headline alone."
        if impact == "positive":
            return "Hold", "Do not chase the price; any profit-taking stays subject to the fee gate."
        return "Hold", "No immediate action; watch the price reaction before deciding."
    if tier == "watchlist":
        if impact == "positive":
            return "Watch / Wait", "No entry on the headline alone; wait for price confirmation near support."
        if impact == "negative":
            return "Watch / Wait", "Postpone any entry until the impact settles."
        return "Watch / Wait", "Follow only; no entry without a price signal."
    parts = [f"{t} may {'benefit' if v > 0 else 'be hurt'}" for t, v in list(per.items())[:3]]
    return "Watch / Wait", ("; ".join(parts) + ". " if parts else "") + "No direct action; observe the session open and how your stocks react."


# ---- bucket items (what the silent accumulator stores) ---------------------------------------------------------
def _is_high_impact(text: str) -> bool:
    return any(rx.search(text) for _w, rx in HIGH_IMPACT_RX) or any(
        r["label"] in HIGH_IMPACT_MACRO_LABELS and any(rx.search(text) for _w, rx in r["rx"]) for r in MACRO_RULES)


def english_title_for(c: "NewsCluster", info: Optional[dict] = None) -> str:
    """Always-English headline: an English headline from the cluster, else a deterministic English description."""
    if c.topic == FX_TOPIC and c.fx:
        return f"USD/EGP quoted around {c.fx:,.2f}" + (f" ({c.fx_move:+.1f}% vs last reference)" if c.fx_move else "")
    for _it, cl in c.items:
        if cl and not has_arabic(cl):
            return _short(cl, 150)
    text = c.text
    labels = list(c.tags)
    labels += [r["label"] for r in MACRO_RULES if any(rx.search(text) for _w, rx in r["rx"])]
    labels += [SECTORS[k]["label"] for k in sectors_in_text(text)]
    labels += [t for t in (info or {}).get("direct", [])]
    labels = list(dict.fromkeys(labels))[:3]
    return f"Arabic-language report ({', '.join(labels)})" if labels else "Arabic-language market report"


def make_bucket_item(c: "NewsCluster", info: dict) -> dict:
    text = c.text
    return {"cid": c.cid, "title": english_title_for(c, info), "headlines": [_short(cl, 160) for _it, cl in c.items[:3]],
            "text": text[:700], "sources": [s for s in c.sources[:6] if s and not has_arabic(s)], "n": len(c.items),
            "tier": info["tier"], "rank": info["rank"], "direct": info["direct"], "via_sector": info["via_sector"],
            "sectors": info["sectors"], "macro": bool(info["macro"]), "high_impact": _is_high_impact(text),
            "held": info["held"], "watch": info["watch"], "score": round(c.score, 2), "ts": time.time(),
            "topic": c.topic, "fx": c.fx, "fx_move": c.fx_move, "fx_dir": c.fx_dir, "link": news_link_for(c)}


class NewsBucket:
    """Silent accumulator: classified stories + noise counters, persisted atomically so a restart loses nothing."""

    def __init__(self, path: Optional[Path] = None) -> None:
        self.path = path or NEWS_BUCKET_FILE
        self.lock = threading.RLock()
        data = safe_load_json(self.path, {})
        data = data if isinstance(data, dict) else {}
        self.items: list[dict] = [x for x in data.get("items", []) if isinstance(x, dict) and x.get("cid")]
        n = data.get("noise") if isinstance(data.get("noise"), dict) else {}
        self.noise = {"merged": int(n.get("merged", 0)), "dropped": int(n.get("dropped", 0)),
                      "llm_dropped": int(n.get("llm_dropped", 0)), "samples": [str(s) for s in n.get("samples", [])][:5]}
        self.dirty = False

    def add(self, item: dict) -> None:
        with self.lock:
            for ex in self.items:
                if ex["cid"] == item["cid"]:
                    ex["sources"] = list(dict.fromkeys(ex.get("sources", []) + item.get("sources", [])))[:6]
                    ex["n"] = ex.get("n", 1) + item.get("n", 1)
                    ex["score"] = max(ex.get("score", 0), item.get("score", 0))
                    self.dirty = True
                    return
            self.items.append(item)
            self.dirty = True

    def note_merged(self, n: int = 1) -> None:
        with self.lock:
            self.noise["merged"] += n
            self.dirty = True

    def note_dropped(self, title: str = "", llm: bool = False) -> None:
        with self.lock:
            self.noise["llm_dropped" if llm else "dropped"] += 1
            if title and not has_arabic(title) and not title.startswith("Arabic-language") and len(self.noise["samples"]) < 5 \
                    and title not in self.noise["samples"]:
                self.noise["samples"].append(_short(title, 80))
            self.dirty = True

    def snapshot(self) -> tuple[list[dict], dict]:
        with self.lock:
            return [dict(x) for x in self.items], {**self.noise, "samples": list(self.noise["samples"])}

    def remove(self, cids: set, reset_noise: bool = True) -> None:
        with self.lock:
            self.items = [x for x in self.items if x["cid"] not in cids]
            if reset_noise:
                self.noise = {"merged": 0, "dropped": 0, "llm_dropped": 0, "samples": []}
            self.dirty = True

    def prune(self) -> None:
        cutoff = time.time() - NEWS_BUCKET_KEEP_HOURS * 3600.0
        with self.lock:
            n = len(self.items)
            self.items = [x for x in self.items if float(x.get("ts", 0)) >= cutoff][-300:]
            if len(self.items) != n:
                self.dirty = True

    def flush(self, force: bool = False) -> None:
        with self.lock:
            if not (self.dirty or force):
                return
            self.prune()
            if atomic_write_json(self.path, {"items": self.items, "noise": self.noise}):
                self.dirty = False


def rule_assess_item(it: dict, ctxs: dict, sector_idx: dict) -> NewsAssessment:
    text, lex = it.get("text", ""), True
    if it.get("topic") == FX_TOPIC:   # dollar up = pound weaker (exporters gain, importers/consumers lose); dollar down = the reverse
        lex = False
        text += " pound weakens" if (it.get("fx_dir") or 0) > 0 else " pound strengthens" if (it.get("fx_dir") or 0) < 0 else ""
    impact, conf, why, per = assess_news_rules(text, it, ctxs, sector_idx, use_lexicon=lex)
    summary = _short(it.get("title", ""), 150)
    if len(it.get("sources", [])) > 1:
        summary += f" (reported by {len(it['sources'])} outlets)"
    secs = [SECTORS[k]["label"] for k in it.get("sectors", []) if k in SECTORS][:2]
    stance, note = news_stance(impact, it.get("tier", "macro"), per, it.get("held", []))
    return NewsAssessment(impact, conf, summary, stance, note, why, per, secs)


# ---- outlook (strict 5 states) -----------------------------------------------------------------------------------
def classify_outlook(entries: list) -> tuple[str, str]:
    """
    Deterministic outlook from the final assessments. entries = [(bucket_item, NewsAssessment)].
    Returns (state, reasoning) where state is EXACTLY one of OUTLOOK_STATES.
    """
    w = {"high": 2, "medium": 1, "low": 1}
    pos = sum(w.get(a.confidence, 1) for _i, a in entries if a.impact == "positive")
    neg = sum(w.get(a.confidence, 1) for _i, a in entries if a.impact == "negative")
    mixed = sum(1 for _i, a in entries if a.impact in ("mixed", "neutral"))
    high = [it for it, _a in entries if it.get("high_impact")]
    net = pos - neg
    n = len(entries)
    facts = f"{n} key item(s): weighted positive {pos} vs negative {neg}, {mixed} mixed/neutral"
    if n == 0:
        return "Flat / Quiet", "No material, relevant news was collected; no catalyst for a directional move."
    if (high and abs(net) >= 3) or abs(net) >= 6:
        side = "upside" if net > 0 else "downside"
        return "Sharp Spike", f"A major macro/regulatory catalyst with a one-sided skew ({side}) raises the chance of a sudden large move. {facts}."
    if pos >= 2 and neg >= 2 and min(pos, neg) / max(pos, neg) >= 0.5:
        return "Choppy / Volatile", f"Strong news on both sides points to two-way, unstable trading. {facts}."
    if mixed >= 2 and abs(net) < 2:
        return "Choppy / Volatile", f"Mixed signals with no clear winner; expect erratic moves. {facts}."
    if net >= 2:
        return "Bullish", f"News flow skews positive and supportive. {facts}."
    if net <= -2:
        return "Bearish", f"News flow skews negative and pressures sentiment. {facts}."
    if high:
        return "Choppy / Volatile", f"An important event is in play but its direction is unclear. {facts}."
    return "Flat / Quiet", f"Little directional news; trading is likely to stay subdued. {facts}."


# ---- LLM digest prompt / parser ----------------------------------------------------------------------------------
def build_digest_prompt(items: list, rules: dict, ctxs: dict, held: set, kind: str) -> str:
    held_txt = ", ".join(f"{t} ({ctxs[t].name})" for t in sorted(held) if t in ctxs) or "none"
    watch_txt = ", ".join(sorted(t for t in ctxs if t not in held)) or "none"
    lines = []
    for i, it in enumerate(items, 1):
        r = rules.get(it["cid"])
        heads = " || ".join(it.get("headlines") or [it.get("title", "")])
        lines.append(f"[{i}] tier={it.get('tier')} | tickers={','.join(it.get('direct', []) + it.get('via_sector', [])) or '-'} | "
                     f"outlets={len(it.get('sources', []))} | rule-based hint: impact={r.impact if r else '-'} | headlines: {heads}")
    horizon = "the coming trading session" if kind in ("eod", "manual") else "today's trading session"
    return ("Prepare a consolidated EGX news digest assessment. Headlines may be Arabic: translate to English.\n"
            f"Holdings (open positions): {held_txt}\nWatchlist: {watch_txt}\nOutlook horizon: {horizon}\n\nStories:\n"
            + "\n".join(lines) + "\n\nReturn ONLY one JSON object (no markdown, no prose):\n"
            '{"outlook":{"state":"Bullish|Bearish|Choppy / Volatile|Flat / Quiet|Sharp Spike","reasoning":"max 240 chars"},'
            '"items":[{"id":1,"relevant":true,"impact":"positive|negative|mixed","confidence":"high|medium|low",'
            '"tickers":["ABUK"],"sectors":["Fertilizers"],"summary":"max 150 chars","stance":"Hold|Trim / Take Profit|Watch / Wait|Rotate",'
            '"note":"max 110 chars, practical, manual"}]}\n'
            "Outlook state definitions (use EXACTLY one of the five strings):\n"
            "- Bullish: net positive news flow with broad support.\n- Bearish: net negative news flow pressuring sentiment.\n"
            "- Choppy / Volatile: conflicting or mixed news, two-way risk.\n- Flat / Quiet: little material news.\n"
            "- Sharp Spike: a major macro/regulatory event likely to cause a sudden large move.\n"
            "Rules: English only; relevant=false for generic or low-impact stories; be conservative; no URLs; do NOT quote prices, "
            "profits or fees (the system adds those); do not invent facts; never mention stop-loss or automated orders.")


def parse_digest_json(text: str, n: int) -> dict:
    """Tolerant parser -> {"outlook": {"state","reasoning"} | None, "items": {id: fields}}. Garbage -> empty result."""
    empty: dict = {"outlook": None, "items": {}}
    t = re.sub(r"```(?:json)?", "", text or "").strip()
    i, j = t.find("{"), t.rfind("}")
    if i < 0 or j <= i:
        return empty
    try:
        obj = json.loads(t[i:j + 1])
    except Exception:
        return empty
    if not isinstance(obj, dict):
        return empty
    def clean(v, m):
        s = _short(english_only(re.sub(r"https?://\S+|[*_`]", "", str(v or ""))), m)
        return "" if _FORBIDDEN_RX.search(s) else s      # stop-loss / auto-execution wording is never passed through
    out: dict = {"outlook": None, "items": {}}
    ol = obj.get("outlook")
    if isinstance(ol, dict):
        state = normalize_outlook(str(ol.get("state", "")))
        if state:
            out["outlook"] = {"state": state, "reasoning": clean(ol.get("reasoning"), 260)}
    for o in obj.get("items") or []:
        try:
            k = int(o.get("id"))
        except Exception:
            continue
        if not 1 <= k <= n:
            continue
        imp = str(o.get("impact", "")).lower().strip()
        conf = str(o.get("confidence", "")).lower().strip()
        rel = o.get("relevant", True)
        stance = normalize_stance(str(o.get("stance", "")))
        note = clean(o.get("note"), 140)
        out["items"][k] = {"relevant": (str(rel).lower() != "false") if not isinstance(rel, bool) else rel,
                           "impact": imp if imp in ("positive", "negative", "mixed", "neutral") else "",
                           "confidence": conf if conf in ("high", "medium", "low") else "",
                           "tickers": [str(x).upper() for x in (o.get("tickers") or []) if isinstance(x, str)][:5],
                           "sectors": [clean(x, 30) for x in (o.get("sectors") or []) if isinstance(x, str)][:2],
                           "summary": clean(o.get("summary"), 200), "stance": stance, "note": note}
    return out


IMPACT_LABEL = {"positive": "Positive", "negative": "Negative", "mixed": "Mixed", "neutral": "Mixed"}
IMPACT_EMOJI = {"positive": "🟢", "negative": "🔴", "mixed": "🟡", "neutral": "🟡"}
CONF_LABEL = {"high": "high", "medium": "medium", "low": "low"}
DIGEST_TITLES = {"eod": "📰 EGX End-of-Day News Digest", "premarket": "🌅 EGX Pre-Market News Digest",
                 "manual": "📰 EGX News Digest (on-demand)"}
DIGEST_FOOTER = ("⚠️ Automated, headline-based estimate for decision support - not investment advice. The outlook classifies "
                 "news flow; it is not a price forecast. You decide and execute manually.")
NEWS_FOOTER = DIGEST_FOOTER


def news_quant_lines(info: dict, ctxs: dict, lookup: Optional[Callable]) -> list[str]:
    """Crisp numbers only (net after fees, sell gate, support / resistance). lookup(t) -> (price, is_live) | None."""
    out: list[str] = []
    if lookup is None:
        return out

    def get(t: str):
        try:
            r = lookup(t)
        except Exception:
            return None, True
        if r is None:
            return None, True
        return (r if isinstance(r, tuple) else (r, True))

    for t in (info.get("held") or [])[:3]:
        ctx = ctxs.get(t)
        p, live = get(t)
        if not ctx or p is None or not ctx.avg_entry:
            continue
        gain = (p / ctx.avg_entry - 1.0) * 100.0
        fee = ctx.fee_pct if ctx.fee_pct is not None else DEFAULT_FEE_DRAG_PCT
        ms = ctx.min_sell or ctx.avg_entry * (1 + (fee + ROOM_BUFFER_PCT) / 100.0)
        net = net_pnl_estimate(ctx, p)
        parts = [f"{t}: {p:,.2f}{'' if live else ' (last known)'} ({gain:+.1f}%)"]
        if net is not None:
            parts.append(f"net ≈ {net:+,.0f} EGP")
        parts.append(f"sell gate {fnum(ms)}{' ✓' if p >= ms else ''}")
        out.append(" | ".join(parts))
    for t in (info.get("watch") or [])[:2]:
        ctx = ctxs.get(t)
        p, live = get(t)
        if not ctx or p is None:
            continue
        parts = [f"{t}: {p:,.2f}{'' if live else ' (last known)'}"]
        if ctx.support:
            parts.append(f"support {fnum(ctx.support)}")
        if ctx.resistance:
            parts.append(f"resistance {fnum(ctx.resistance)}")
        out.append(" | ".join(parts))
    return out


def _entry_names(it: dict, a: NewsAssessment, held: set) -> str:
    names = []
    for t in list(dict.fromkeys(list(a.per_ticker) + list(it.get("held", [])) + list(it.get("watch", []))))[:5]:
        arrow = {1: " ▲", -1: " ▼"}.get(a.per_ticker.get(t, 0), "")
        names.append(f"{t}{arrow} ({'position' if t in held else 'watchlist'})")
    return " · ".join(names + list(a.sectors[:2])) or "Broad market"


def format_digest_entry(idx: int, it: dict, a: NewsAssessment, quant: list[str], held: set) -> str:
    lines = [f"{idx}) {IMPACT_EMOJI[a.impact]} {IMPACT_LABEL[a.impact]} ({CONF_LABEL.get(a.confidence, 'low')} confidence) - {_entry_names(it, a, held)}",
             f"   {_short(a.summary, 170)}"]
    if a.why and a.source == ENGINE_RULES:
        lines.append("   Why: " + _short(" • ".join(a.why[:2]), 130))
    lines.append(f"   Stance: {a.stance}" + (f" - {_short(a.note, 120)}" if a.note else ""))
    for q in quant[:2]:
        lines.append(f"   {q}")
    src = ", ".join(it.get("sources", [])[:2]) + (f" +{len(it['sources']) - 2}" if len(it.get("sources", [])) > 2 else "")
    if src:
        lines.append(f"   Sources: {src}")
    link = it.get("link") or ""
    if NEWS_LINKS == "direct" and link and link.isascii():
        lines.append(f"   {link}")
    return "\n".join(lines)


def compose_digest(kind: str, now: datetime, entries: list, noise: dict, extra_ranked: int, outlook: tuple[str, str],
                   engine_line: str, quant_by_cid: dict, held: set, limit: int = 3900) -> str:
    """Assemble the digest; the header, outlook and disclaimer are ALWAYS kept - items are trimmed to fit."""
    title = DIGEST_TITLES.get(kind, DIGEST_TITLES["manual"])
    head = f"{title}\n{now.strftime('%a %d %b %Y, %H:%M')} Cairo\n{engine_line}"
    state, reasoning = outlook
    horizon = "Next session" if kind in ("eod", "manual") else "Today's session"
    tail_outlook = f"📊 MARKET OUTLOOK ({horizon}): {state}\nReasoning: {_short(reasoning, 330)}"
    filtered = noise.get("merged", 0), noise.get("dropped", 0) + noise.get("llm_dropped", 0)
    noise_lines = [f"🔇 NOISE FILTERED: {filtered[0]} duplicate headline(s) merged · {filtered[1]} low-impact/irrelevant item(s) dropped"
                   + (f" · {extra_ranked} lower-ranked item(s) not shown" if extra_ranked else "")]
    if noise.get("samples"):
        noise_lines.append("e.g. " + " | ".join(_short(s, 60) for s in noise["samples"][:3]))
    groups: dict[str, list[str]] = {"positive": [], "negative": [], "mixed": []}
    for it, a in entries:
        key = "mixed" if a.impact == "neutral" else a.impact
        for t in list(dict.fromkeys(list(a.per_ticker) + list(it.get("held", [])) + list(it.get("watch", []))))[:4] + list(a.sectors[:1]):
            if t not in groups[key]:
                groups[key].append(t)
    impact_map = "🗺 IMPACT MAP: " + " | ".join(f"{IMPACT_EMOJI[k]} {IMPACT_LABEL[k]}: {', '.join(v[:8])}" for k, v in groups.items() if v) \
        if any(groups.values()) else ""
    fixed = "\n\n".join([x for x in ("\n".join(noise_lines), impact_map, tail_outlook, DIGEST_FOOTER) if x])
    budget = limit - len(head) - len(fixed) - 40
    blocks: list[str] = []
    for i, (it, a) in enumerate(entries, 1):
        b = format_digest_entry(i, it, a, quant_by_cid.get(it["cid"], []), held)
        if len(b) + 2 > budget:
            blocks.append(f"... and {len(entries) - i + 1} more item(s) omitted for length.")
            break
        blocks.append(b)
        budget -= len(b) + 2
    if entries:
        matters = "🎯 WHAT MATTERS\n" + "\n\n".join(blocks)
    else:
        matters = "🎯 WHAT MATTERS\nNothing material for your positions or watchlist."
    return "\n\n".join([head, matters, fixed])


def digest_schedule_due(now: datetime, sent: dict) -> Optional[str]:
    """Pure scheduler: which digest ('premarket' | 'eod') is due right now on a trading day, if any."""
    if not is_trading_day(now.date()):
        return None
    t_now = now.time().replace(tzinfo=None)
    for kind, tstr, dflt in (("premarket", DIGEST_PREMARKET_TIME_STR, dtime(9, 15)), ("eod", DIGEST_EOD_TIME_STR, dtime(14, 45))):
        if kind not in DIGEST_MODES:
            continue
        sched = datetime.combine(now.date(), _parse_hhmm(tstr, dflt), tzinfo=now.tzinfo)
        if not (sched <= now < sched + timedelta(minutes=DIGEST_GRACE_MINUTES)):
            continue
        if kind == "premarket" and t_now >= EGX_OPEN:
            continue                      # a pre-market digest is only useful before the open
        if f"{kind}:{now.date().isoformat()}" in sent:
            continue
        return kind
    return None


class NewsEngine(threading.Thread):
    """
    Poll feeds round-robin -> cluster near-duplicates -> relevance gate -> SILENTLY accumulate in the bucket.
    At the scheduled End-of-Day / Pre-Market time (or on demand) it builds ONE consolidated digest.
    """

    def __init__(self, sheet: SheetCache, state: AlertState, alert_q: "queue.Queue[Signal]") -> None:
        super().__init__(daemon=True, name="news-engine")
        self.sheet, self.state, self.alert_q = sheet, state, alert_q
        self.breakers: dict[str, CircuitBreaker] = {}
        self.idx = 0
        self.recent: deque = deque(maxlen=60)  # (ticker-tags, title)
        self._aliases: dict[str, list] = {}
        self._aliases_ts = 0.0
        self.last_ok = 0.0
        self._lock = threading.RLock()
        self.pending: list[NewsCluster] = []
        self.memory: deque = deque(maxlen=300)          # (tokens, topic, wall ts) of stories already decided
        self.price_lookup: Optional[Callable[[str], Any]] = None
        self.bucket = NewsBucket()

    def feeds(self) -> list[tuple[str, str]]:
        feeds = list(DEFAULT_NEWS_FEEDS)
        try:
            for t, c in list(self.sheet.snapshot().items()):
                if c.is_position and c.name:
                    q = f'"{_short_name(c.name) or c.name}" OR {t} EGX when:2d'
                    feeds.append((f"GN: {t}", _gn(q)))
        except Exception:
            pass
        return feeds

    def _aliases_now(self) -> dict[str, list]:
        if self.sheet.loaded_wall != self._aliases_ts:
            self._aliases = build_aliases(self.sheet.snapshot())
            self._aliases_ts = self.sheet.loaded_wall
        return self._aliases

    def headlines_for(self, ticker: str, limit: int = 3) -> str:
        hits = [title for tickers, title in self.recent if ticker in tickers]
        return " || ".join(hits[:limit])

    # ---- ingest + clustering ------------------------------------------------------------
    def _ingest(self, it: NewsItem, score: float, tags: list, tickers: list, feed_name: str) -> None:
        clean, suffix = split_headline(it.title, it.source)
        src = (it.source or suffix or ("" if feed_name.startswith("GN:") else feed_name)).strip()
        toks = news_tokens(clean)
        topic, fx = news_topic_key(f"{clean} {it.summary}")
        now_w = time.time()
        with self._lock:
            for c in self.pending:
                if (topic and c.topic == topic) or is_same_story(toks, c.tokens):
                    c.add(it, clean, src, score, tags, tickers, fx)
                    STATS.inc("news_merged")
                    self.bucket.note_merged()
                    return
            for mtoks, mtopic, ts in self.memory:
                if now_w - ts <= NEWS_MEMORY_SECONDS and topic != FX_TOPIC and is_same_story(toks, mtoks):
                    STATS.inc("news_merged")      # same story already decided -> stay silent
                    self.bucket.note_merged()
                    return
            c = NewsCluster(tokens=toks, topic=topic)
            c.add(it, clean, src, score, tags, tickers, fx)
            self.pending.append(c)
            STATS.inc("news_clustered")

    def _remember(self, c: NewsCluster) -> None:
        if c.topic != FX_TOPIC:
            self.memory.append((c.tokens, c.topic, time.time()))

    def poll_feed(self, name: str, url: str) -> int:
        br = self.breakers.setdefault(name, CircuitBreaker(f"feed:{name}", threshold=3, base=120.0, cap=1800.0))
        if not br.allow():
            return 0
        try:
            items = fetch_feed(url)
            br.ok()
            self.last_ok = time.monotonic()
            STATS.inc("news_polled")
        except Exception as e:
            br.fail()
            STATS.inc("news_feed_fail")
            log_throttled(f"feed-{name}", f"news feed '{name}' failed: {type(e).__name__}: {scrub(e)[:100]}", "WARN", 300)
            return 0
        aliases = self._aliases_now()
        added = 0
        for it in items[:40]:
            try:
                h = _title_hash(it.title)
                if self.state.news_has(h):
                    continue
                if it.published is not None and (datetime.now(timezone.utc) - it.published).total_seconds() > NEWS_MAX_AGE_HOURS * 3600:
                    self.state.news_mark(h)
                    continue
                score, tags, tickers = score_headline(it, aliases)
                self.state.news_mark(h)
                if tickers:
                    self.recent.appendleft((tickers, it.title))
                if score >= NEWS_MIN_SCORE or tickers:
                    self._ingest(it, score, tags, tickers, name)
                    added += 1
            except Exception:
                continue
        return added

    # ---- gate for routine USD/EGP quotes -----------------------------------------------------------
    def _fx_gate(self, c: NewsCluster, info: Optional[dict]) -> bool:
        v, key = c.fx, "NEWSFX:USDEGP"
        if v is None:
            return False
        with self.state.lock:
            rec = self.state.alerts.get(key)
        if info is not None and info["macro"]:      # devaluation / CBE language: always important
            if rec and rec.get("price"):
                c.fx_move = (v / float(rec["price"]) - 1.0) * 100.0
                c.fx_dir = 1 if c.fx_move > 0 else -1 if c.fx_move < 0 else 0
            self.state.reserve(key, v, 3 * 86400.0)
            return True
        if not rec or not rec.get("price"):
            self.state.reserve(key, v, 3 * 86400.0)   # silent baseline
            return False
        move = (v / float(rec["price"]) - 1.0) * 100.0
        if abs(move) >= NEWS_FX_MOVE_PCT:
            c.fx_move, c.fx_dir = move, (1 if move > 0 else -1)
            self.state.reserve(key, v, 3 * 86400.0)
            return True
        return False

    # ---- silent accumulation: settled clusters -> bucket (NO Telegram traffic) ----------------------
    def settle(self, force: bool = False) -> int:
        now = time.monotonic()
        with self._lock:
            ready = [c for c in self.pending if force or now - c.created >= NEWS_CLUSTER_WINDOW_SECONDS]
            if not ready:
                return 0
            self.pending = [c for c in self.pending if c not in ready]
        ctxs = self.sheet.snapshot()
        held = {t for t, x in ctxs.items() if x.is_position}
        sector_idx = build_sector_index(ctxs)
        added = 0
        for c in ready:
            try:
                info = classify_cluster(c, ctxs, held, sector_idx)
                if c.topic == FX_TOPIC:
                    if not self._fx_gate(c, info):
                        STATS.inc("news_dropped_generic")
                        self.bucket.note_dropped()
                        continue
                    info = info or {"direct": [], "via_sector": [], "sectors": [], "macro": True, "noise": False,
                                    "held": [], "watch": [], "tier": "macro", "rank": 4}
                if info is None:
                    STATS.inc("news_dropped_generic")
                    self.bucket.note_dropped(english_title_for(c))
                    self._remember(c)
                    continue
                self.bucket.add(make_bucket_item(c, info))
                self._remember(c)
                STATS.inc("news_accumulated")
                added += 1
            except Exception as e:
                log_throttled("news-settle", f"news settle error: {type(e).__name__}: {e}", "WARN", 120)
        self.bucket.flush()
        return added

    # ---- digest ----------------------------------------------------------------------------------------
    def _advise(self, top: list, rules: dict, ctxs: dict, held: set, kind: str) -> tuple[dict, str, str, tuple[str, str], set, str]:
        """-> (assessments by cid, engine, outlook_source_engine, outlook, dropped_cids, fallback_reason)"""
        assess = dict(rules)
        dropped: set = set()
        engine, outlook_engine, fallback = ENGINE_RULES, ENGINE_RULES, ""
        parsed_outlook = None
        if top and llm_ready():
            try:
                prompt = build_digest_prompt(top, rules, ctxs, held, kind)
                valid = lambda t: bool(parse_digest_json(t, len(top))["items"] or parse_digest_json(t, len(top))["outlook"])
                raw, eng = llm_generate(prompt, max_tokens=1600, validate=valid, line_filter=False)
                parsed = parse_digest_json(raw, len(top))
                engine = eng
                parsed_outlook = parsed["outlook"]
                for i, it in enumerate(top, 1):
                    g, a = parsed["items"].get(i), assess[it["cid"]]
                    if not g:
                        continue
                    if not g["relevant"] and LLM_CAN_VETO and it.get("tier") != "portfolio":
                        dropped.add(it["cid"])
                        continue
                    a = NewsAssessment(**{**a.__dict__})
                    known = [t for t in g["tickers"] if t in ctxs]
                    a.source, a.fallback_reason = eng, ""
                    a.impact = g["impact"] or a.impact
                    a.confidence = g["confidence"] or a.confidence
                    a.summary = g["summary"] or a.summary
                    if g["stance"]:
                        a.stance = g["stance"]
                    a.note = g["note"] or a.note
                    a.sectors = g["sectors"] or a.sectors
                    if known and not a.per_ticker:
                        sign = {"positive": 1, "negative": -1}.get(a.impact, 0)
                        a.per_ticker = {t: sign for t in known if sign}
                    if len(it.get("sources", [])) > 1 and "outlets" not in a.summary:
                        a.summary += f" (reported by {len(it['sources'])} outlets)"
                    assess[it["cid"]] = a
            except LLMUnavailable as e:
                fallback = _short(str(e), 200)
            except Exception as e:
                fallback = _short(scrub(e), 100)
        elif top:
            fallback = "no LLM tier configured" if LLM_ENABLED else "LLM disabled"
        entries = [(it, assess[it["cid"]]) for it in top if it["cid"] not in dropped]
        if parsed_outlook:
            outlook, outlook_engine = (parsed_outlook["state"], parsed_outlook["reasoning"] or "Assessed from the day's news flow."), engine
        else:
            outlook = classify_outlook(entries)
        return assess, engine, outlook_engine, outlook, dropped, fallback

    def build_digest(self, kind: str, scheduled: bool = False) -> Optional[Signal]:
        """Settle everything pending, assess the accumulated stories and return ONE Signal(kind='DIGEST')."""
        self.settle(force=True)
        ctxs = self.sheet.snapshot()
        held = {t for t, x in ctxs.items() if x.is_position}
        sector_idx = build_sector_index(ctxs)
        items, noise = self.bucket.snapshot()
        items.sort(key=lambda x: (x.get("rank", 9), -float(x.get("score", 0))))
        top, extra_ranked = items[:DIGEST_MAX_ITEMS], max(0, len(items) - DIGEST_MAX_ITEMS)
        rules = {it["cid"]: rule_assess_item(it, ctxs, sector_idx) for it in top}
        assess, engine, outlook_engine, outlook, dropped, fallback = self._advise(top, rules, ctxs, held, kind)
        for it in top:
            if it["cid"] in dropped:
                self.bucket.note_dropped(it.get("title", ""), llm=True)
        noise = self.bucket.snapshot()[1]
        entries = [(it, assess[it["cid"]]) for it in top if it["cid"] not in dropped]
        quant = {it["cid"]: news_quant_lines({"held": [t for t in it.get("held", []) if t in held],
                                              "watch": it.get("watch", [])}, ctxs, self.price_lookup) for it, _a in entries
                 if it.get("tier") in ("portfolio", "watchlist")}
        if engine == ENGINE_RULES:
            engine_line = engine_label(ENGINE_RULES) + (f" - LLM tiers unavailable: {fallback}" if fallback else "")
        else:
            engine_line = engine_label(engine) + ("" if outlook_engine == engine else " (outlook computed by Rule-Based engine)")
        text = compose_digest(kind, cairo_now(), entries, noise, extra_ranked + len(dropped), outlook, engine_line, quant, held)
        cids = {it["cid"] for it in items}
        date_s = cairo_now().date().isoformat()
        key = f"DIGEST:{kind}:{date_s}" if scheduled else f"DIGEST:manual:{int(time.time())}"
        title = DIGEST_TITLES.get(kind, DIGEST_TITLES["manual"])
        body = text.split("\n", 1)[1] if "\n" in text else text

        def on_sent() -> None:
            if not DRY_RUN:
                self.bucket.remove(cids, reset_noise=True)
                self.bucket.flush(force=True)

        def on_fail() -> None:
            if scheduled:
                self.state.digest_sent.pop(f"{kind}:{date_s}", None)

        return Signal(kind="DIGEST", key=key, ticker="MARKET", price=None, header=title, body=body, action="", strength=2,
                      cooldown=3600.0, prompt=None, priority=7,
                      extra={"final": True, "digest_kind": kind, "engine": engine, "outlook": outlook[0], "outlook_reasoning": outlook[1],
                             "n_items": len(entries), "on_sent": on_sent, "on_fail": on_fail})

    def send_digest(self, kind: str, scheduled: bool = False) -> bool:
        sig = self.build_digest(kind, scheduled)
        if sig is None:
            return False
        if scheduled:
            with self.state.lock:
                self.state.digest_sent[f"{kind}:{cairo_now().date().isoformat()}"] = time.time()
                self.state.dirty = True
        try:
            self.alert_q.put_nowait(sig)
            STATS.inc("digests_queued")
            log(f"digest queued: {kind} | engine={sig.extra['engine']} | outlook={sig.extra['outlook']} | items={sig.extra['n_items']}", "INFO")
            return True
        except queue.Full:
            sig.extra["on_fail"]()
            return False

    def digest_tick(self) -> None:
        kind = digest_schedule_due(cairo_now(), self.state.digest_sent)
        if kind:
            self.send_digest(kind, scheduled=True)

    def poll_next(self) -> None:
        feeds = self.feeds()
        if not feeds:
            return
        name, url = feeds[self.idx % len(feeds)]
        self.idx += 1
        self.poll_feed(name, url)

    def poll_all(self, budget: float) -> int:
        end = time.monotonic() + budget
        for name, url in self.feeds():
            if STOP.is_set() or time.monotonic() >= end:
                break
            self.poll_feed(name, url)
        return self.settle(force=True)

    def run(self) -> None:
        STOP.wait(3.0)
        while not STOP.is_set():
            try:
                self.poll_next()
                self.settle()
                self.digest_tick()
            except Exception as e:
                log_throttled("news-loop", f"news loop error: {e}", "WARN", 120)
            STOP.wait(NEWS_TICK_SECONDS if (market_status()[0] or FORCE_MODE) else NEWS_OFFHOURS_TICK_SECONDS)


# ==========================================================================
# 11. ALERT WORKER  (LLM enrichment + Telegram send, off the main loop)
# ==========================================================================
def test_banner() -> str:
    if FORCE_MODE and not market_status()[0]:
        return "🧪 [TEST - outside EGX trading hours]\n"
    return ""


def session_open() -> bool:
    """Live trading / price alerts are gated to active EGX hours (Cairo time, Sun-Thu) unless --test / --once forces them."""
    return bool(FORCE_MODE or market_status()[0])


class AlertWorker(threading.Thread):
    def __init__(self, state: AlertState, alert_q: "queue.Queue[Signal]") -> None:
        super().__init__(daemon=True, name="alert-worker")
        self.state, self.q = state, alert_q
        self.hard_stop = threading.Event()
        self.sent_texts: list[str] = []
        self.busy = False
        self.attempts: dict[str, int] = defaultdict(int)

    def compose(self, sig: Signal) -> Optional[str]:
        """Final Telegram text; None only if the AI vetoes a weak signal. The analysis engine is always stated."""
        if sig.extra.get("final"):                       # consolidated digest: already fully formed
            return english_only(f"{test_banner()}{sig.header}\n{sig.body}")
        res = analyze_signal(sig)
        if res is None:
            return None
        return english_only(f"{test_banner()}{sig.header}\n{sig.body}\n\n{res.render()}\n\n{DISCLAIMER}")

    def handle(self, sig: Signal) -> None:
        if sig.kind in LIVE_KINDS and not session_open():
            STATS.inc("alerts_gated")
            log(f"alert {sig.kind} {sig.ticker} held back: EGX session is closed", "INFO")
            return
        text = self.compose(sig)
        if text is None:
            return
        if self.state.text_seen(text):
            STATS.inc("alerts_suppressed")
            return
        try:
            send_telegram_message(text)
            self.state.mark_text(text)
            self.sent_texts.append(text)
            STATS.inc("alerts_sent")
            log(f"alert sent: {sig.kind} {sig.ticker}", "ALERT")
            cb = sig.extra.get("on_sent")
            if cb:
                cb()
        except Exception as e:
            STATS.inc("alerts_failed")
            n = self.attempts[sig.key] = self.attempts[sig.key] + 1
            if n < 3 and not DRY_RUN:
                self.state.retry_later(sig.key, 90.0 * n)  # allow a later retry
            cb = sig.extra.get("on_fail")
            if cb:
                cb()
            log(f"alert NOT sent ({sig.kind} {sig.ticker}): {scrub(e)[:120]}", "WARN")

    def run(self) -> None:
        while not self.hard_stop.is_set():
            try:
                sig = self.q.get(timeout=0.5)
            except queue.Empty:
                if STOP.is_set():
                    break
                continue
            self.busy = True
            try:
                self.handle(sig)
            except Exception as e:
                log(f"alert worker error: {e}", "ERROR")
            finally:
                self.busy = False
                try:
                    self.q.task_done()
                except Exception:
                    pass


# ==========================================================================
# 12. THE APPLICATION  (5-second loop, housekeeping, shutdown)
# ==========================================================================
class TradingSecretary:
    def __init__(self, use_news: bool = True) -> None:
        self.sheet = SheetCache()
        self.engine = PriceEngine()
        self.state = AlertState()
        self.alert_q: "queue.Queue[Signal]" = queue.Queue(maxsize=ALERT_QUEUE_SIZE)
        self.worker = AlertWorker(self.state, self.alert_q)
        self.news = self._new_news_engine() if (use_news and NEWS_ENABLED) else None
        self.cycle = 0
        self.started = time.monotonic()
        self.started_wall = cairo_now()
        self._started_threads = False
        self._err_logged: dict[str, float] = {}

    def _price_for_news(self, t: str) -> Optional[tuple]:
        """(price, is_live): a verified live TradingView quote when fresh, else the last known price (flagged)."""
        q = self.engine.get_quote(t)
        if q and q.live and q.verified and q.age() <= 900.0:
            return q.price, True
        p = get_last_cached_price(t)
        return (p, False) if p else None

    def _new_news_engine(self) -> "NewsEngine":
        eng = NewsEngine(self.sheet, self.state, self.alert_q)
        eng.price_lookup = self._price_for_news   # crisp net-after-fees / sell-gate numbers come from verified quotes
        return eng

    # ---- threads -------------------------------------------------------------------
    def start_workers(self) -> None:
        if not self._started_threads:
            self.worker.start()
            if self.news:
                self.news.start()
            self._started_threads = True

    def ensure_threads_alive(self) -> None:
        """Watchdog: restart a background thread if it ever died from an unexpected error."""
        if not self._started_threads or STOP.is_set():
            return
        if not self.worker.is_alive():
            log("alert worker died - restarting", "WARN")
            self.worker = AlertWorker(self.state, self.alert_q)
            self.worker.start()
        if self.news is not None and not self.news.is_alive():
            log("news engine died - restarting", "WARN")
            old = self.news
            self.news = self._new_news_engine()
            self.news.idx = old.idx
            self.news.start()

    # ---- signals ----------------------------------------------------------------------
    def _enqueue(self, sig: Signal) -> bool:
        self.state.reserve(sig.key, sig.price, sig.cooldown)
        self.state.rate_note("alerts")
        try:
            self.alert_q.put_nowait(sig)
            STATS.inc("alerts_queued")
            return True
        except queue.Full:
            self.state.drop(sig.key)
            STATS.inc("alerts_dropped")
            log_throttled("qfull", "alert queue full - dropping alert", "WARN", 60)
            return False

    def collect_signals(self, ctxs: dict[str, StockCtx], record: bool = True) -> tuple[list[Signal], dict]:
        """Evaluate every stock with a VERIFIED, fresh live quote. Unverified/rejected prices never raise signals."""
        sigs: list[Signal] = []
        snaps: dict[str, dict] = {}
        for t, ctx in ctxs.items():
            try:
                q = self.engine.get_quote(t)
                if q is None or not q.live or q.age() > PRICE_MAX_AGE_SECONDS:
                    continue
                if not q.verified:
                    STATS.inc("signals_skipped_unverified")
                    log_throttled(f"unvs-{t}", f"{t}: price {q.price:,.2f} EGP ({q.source}) UNVERIFIED - signals skipped"
                                  + (f" ({q.notes[0]})" if q.notes else ""), "WARN", 300)
                    continue
                label = SOURCE_LABELS.get(q.source, q.source) + " ✓"
                prev_high = get_weekly_high(t)       # BEFORE recording this tick
                pts, span = get_history_stats(t)
                s_, snap = detect_signals(ctx, q.price, prev_high, pts, span, delayed=(q.source == "yfinance"), src_label=label)
                if record and q.source != "injected":
                    record_price_point(t, q.price)   # AFTER comparing; injected test prices never pollute history
                snaps[t] = snap
                sigs.extend(s_)
            except Exception as e:                   # per-item isolation
                log_throttled(f"sig-{t}", f"{t}: signal evaluation failed: {e}", "WARN", 120)
        return sigs, snaps

    def process_signals(self, ctxs: dict[str, StockCtx]) -> int:
        if not session_open():          # live price alerts only during active EGX hours (Cairo, Sun-Thu)
            STATS.inc("signal_cycles_gated")
            return 0
        sigs, snaps = self.collect_signals(ctxs)
        if not sigs and not snaps:
            return 0
        final: list[Signal] = []
        covered: set[tuple[str, str]] = set()
        try:
            rot = build_rotation(snaps, sigs, ctxs)
            if rot and self.state.check(rot.key, None, rot.cooldown):
                final.append(rot)
                covered = {("SELL", rot.extra["sell"]), ("DIP", rot.extra["dip"])}
        except Exception as e:
            log_throttled("rot", f"rotation check failed: {e}", "WARN", 120)
        for s in sigs:
            if (s.kind, s.ticker) in covered:
                continue
            if self.state.check(s.key, s.price, s.cooldown, s.escalate_pct, s.direction):
                final.append(s)
        final.sort(key=lambda s: s.priority)
        queued = 0
        for s in final:
            if queued >= MAX_ALERTS_PER_CYCLE:
                break
            if not self.state.rate_ok("alerts", MAX_ALERTS_PER_HOUR):
                log_throttled("hourcap", "hourly alert cap reached - holding alerts", "WARN", 300)
                break
            if self._enqueue(s):
                queued += 1
        return queued

    # ---- one 5-second cycle -----------------------------------------------------------
    def run_cycle(self, loop_start: float, is_open: bool) -> None:
        self.cycle += 1
        STATS.inc("cycles")
        self.sheet.maybe_refresh_async()
        ctxs = self.sheet.snapshot()
        if not ctxs:
            log_throttled("nostocks", "no stocks loaded yet (waiting for sheet / cache)", "WARN", 30)
            return
        fallbacks = {t: c.sheet_price for t, c in ctxs.items()}
        deadline = loop_start + CYCLE_PRICE_BUDGET_SECONDS
        ok, fail = self.engine.refresh(list(ctxs), fallbacks, deadline)
        queued = self.process_signals(ctxs)
        elapsed = time.monotonic() - loop_start
        if elapsed > LOOP_INTERVAL_SECONDS:
            STATS.inc("overruns")
        if self.cycle % CYCLE_LOG_EVERY == 0:
            live = self.engine.live_count(ctxs)
            mode = "EGX OPEN" if is_open else "TEST/OFF-HOURS"
            unv = self.engine.unverified_count(ctxs)
            log(f"cycle #{self.cycle:<5} {mode:<14} stocks={len(ctxs)} live={live}{f' unverified={unv}' if unv else ''} fetch ok/fail={ok}/{fail} "
                f"queued={queued} sent={STATS.get('alerts_sent')} q={self.alert_q.qsize()} "
                f"llm={'on' if llm_ready() else 'off'} sheet={self.sheet.source} {elapsed:.2f}s")

    def housekeeping(self) -> None:
        flush_history()
        if self.news is not None:
            self.news.bucket.flush()
        self.state.flush()
        self.ensure_threads_alive()
        _abandoned_count()

    # ---- main loop ------------------------------------------------------------------------
    def run_forever(self, force: bool, max_cycles: Optional[int], exit_when_closed: bool) -> None:
        self.start_workers()
        self.sheet.load_initial()
        last_idle_log = 0.0
        while not STOP.is_set():
            loop_start = time.monotonic()
            is_open, secs_to_open = market_status()
            if not is_open and not force:
                if exit_when_closed:
                    log("EGX is closed and --exit-when-closed was given - exiting cleanly")
                    return
                if time.monotonic() - last_idle_log > 300 or last_idle_log == 0.0:
                    last_idle_log = time.monotonic()
                    nxt = cairo_now() + timedelta(seconds=secs_to_open)
                    log(f"EGX closed - sleeping until {nxt.strftime('%a %Y-%m-%d %H:%M')} Cairo (in {fmt_duration(secs_to_open)})")
                if secs_to_open < 180:
                    self.sheet.maybe_refresh_async()
                self.housekeeping()
                interruptible_sleep(min(30.0, max(1.0, secs_to_open)))
                continue
            try:
                self.run_cycle(loop_start, is_open)
            except Exception as e:  # nothing may kill the loop
                STATS.inc("cycle_errors")
                log(f"cycle error: {type(e).__name__}: {e}\n{traceback.format_exc(limit=3)}", "ERROR")
            self.housekeeping()
            if max_cycles and self.cycle >= max_cycles:
                log(f"reached --max-cycles {max_cycles}")
                return
            elapsed = time.monotonic() - loop_start
            interruptible_sleep(max(0.0, LOOP_INTERVAL_SECONDS - elapsed))

    # ---- single full pass (--once and check_weekly_high_and_alerts) ---------------------------
    def run_single_pass(self, include_news: bool = True, price_budget: float = 45.0,
                        drain_seconds: float = 90.0, digest_kind: str = "manual") -> list[str]:
        self.start_workers()
        if not self.sheet.snapshot():
            self.sheet.load_initial()
        ctxs = self.sheet.snapshot()
        if not ctxs:
            log("no stocks available - nothing to do", "WARN")
            return []
        start_sent = len(self.worker.sent_texts)
        deadline = time.monotonic() + price_budget
        ok, fail = self.engine.refresh(list(ctxs), {t: c.sheet_price for t, c in ctxs.items()}, deadline,
                                       force=True, max_fetches=len(ctxs))
        # wait for in-flight stragglers (bounded)
        while time.monotonic() < deadline and not STOP.is_set():
            with self.engine._lock:
                if not self.engine.inflight:
                    break
            time.sleep(0.2)
        log(f"single pass: prices ok/fail={ok}/{fail}, verified live={self.engine.live_count(ctxs)}/{len(ctxs)}, "
            f"unverified={self.engine.unverified_count(ctxs)}")
        log("price sources: " + self.engine.source_summary(ctxs) + "   (? = unverified)")
        queued = self.process_signals(ctxs)
        if include_news and self.news is not None:
            self.news.poll_all(25.0)                      # collect + silently accumulate
            if self.news.send_digest(digest_kind):        # one consolidated on-demand digest
                queued += 1
        log(f"single pass: {queued} alert(s) queued")
        end = time.monotonic() + drain_seconds
        while time.monotonic() < end and not STOP.is_set() and (self.alert_q.unfinished_tasks > 0 or self.worker.busy):
            time.sleep(0.3)
        return list(self.worker.sent_texts[start_sent:])

    # ---- --check-only ------------------------------------------------------------------------------
    def run_check_only(self) -> int:
        """Fetch prices, evaluate signals, print the rule-based analysis. Sends/queues NOTHING, alert state untouched."""
        if not self.sheet.snapshot():
            self.sheet.load_initial()
        ctxs = self.sheet.snapshot()
        if not ctxs:
            log("no stocks available - nothing to check", "WARN")
            return 2
        deadline = time.monotonic() + 45.0
        self.engine.refresh(list(ctxs), {t: c.sheet_price for t, c in ctxs.items()}, deadline,
                            force=True, max_fetches=len(ctxs))
        while time.monotonic() < deadline and not STOP.is_set():
            with self.engine._lock:
                if not self.engine.inflight:
                    break
            time.sleep(0.2)
        log("CHECK-ONLY price report (ticker | EGP | source | status | sheet-ref | history-ref | notes)")
        verified = 0
        for t in ctxs:
            q = self.engine.get_quote(t)
            href, hn = history_reference(t)
            sref = sheet_reference(t)
            if q is None:
                log(f"  {t:<8} no price at all | sheet-ref {fnum(sref)} | history-ref {fnum(href)} (n={hn})", "WARN")
                continue
            status = "VERIFIED" if (q.live and q.verified) else ("UNVERIFIED" if q.live else "NOT-LIVE")
            verified += 1 if status == "VERIFIED" else 0
            log(f"  {t:<8} {q.price:>10,.2f} | {q.source:<11} | {status:<10} | sheet {fnum(sref)} | hist {fnum(href)} (n={hn})"
                + (f" | {'; '.join(q.notes[:2])}" if q.notes else ""), "INFO" if status == "VERIFIED" else "WARN")
        sigs, snaps = self.collect_signals(ctxs, record=False)
        rot = None
        try:
            rot = build_rotation(snaps, sigs, ctxs)
        except Exception as e:
            log(f"rotation check failed: {e}", "WARN")
        shown = sigs + ([rot] if rot else [])
        log(f"CHECK-ONLY: {len(shown)} signal(s) would fire (nothing sent)")
        for sg in shown:
            res = _quant_for_signal(sg)
            log(f"--- {sg.kind} {sg.ticker}\n{sg.header}\n{sg.body}\n{res.render()}", "ALERT")
        return 0 if verified else 3

    # ---- --digest eod|premarket ----------------------------------------------------------------------
    def run_digest_once(self, kind: str) -> list[str]:
        """Poll the news feeds now, then build and send ONE digest of that kind (does not consume the daily schedule)."""
        self.start_workers()
        if not self.sheet.snapshot():
            self.sheet.load_initial()
        if self.news is None:
            log("news is disabled - no digest to build", "WARN")
            return []
        start_sent = len(self.worker.sent_texts)
        self.news.poll_all(25.0)
        self.news.send_digest(kind, scheduled=False)
        end = time.monotonic() + 60.0
        while time.monotonic() < end and not STOP.is_set() and (self.alert_q.unfinished_tasks > 0 or self.worker.busy):
            time.sleep(0.3)
        return list(self.worker.sent_texts[start_sent:])

    # ---- shutdown ---------------------------------------------------------------------------------
    def shutdown(self, reason: str = "") -> None:
        STOP.set()
        log(f"shutting down ({reason or 'requested'}) ...")
        end = time.monotonic() + SHUTDOWN_DRAIN_SECONDS
        try:
            while time.monotonic() < end and (self.alert_q.unfinished_tasks > 0 or self.worker.busy):
                time.sleep(0.2)
        except Exception:
            pass
        self.worker.hard_stop.set()
        try:
            flush_history(force=True)
            if not CHECK_ONLY:
                self.state.flush(force=True)
                if self.news is not None:
                    self.news.bucket.flush(force=True)
        except Exception as e:
            log(f"flush error: {e}", "WARN")
        self.print_summary()

    def print_summary(self) -> None:
        s = STATS.snapshot()
        runtime = time.monotonic() - self.started
        log("=" * 64)
        log(f"SUMMARY  runtime {fmt_duration(runtime)} | cycles {s.get('cycles', 0)} | overruns {s.get('overruns', 0)} | cycle errors {s.get('cycle_errors', 0)}")
        log(f"prices ok/fail {s.get('prices_ok', 0)}/{s.get('prices_fail', 0)} | timeouts {s.get('calls_timeout', 0)} | sheet ok/fail {s.get('sheet_ok', 0)}/{s.get('sheet_fail', 0)}")
        log(f"alerts queued {s.get('alerts_queued', 0)} | sent {s.get('alerts_sent', 0)} | failed {s.get('alerts_failed', 0)} | vetoed {s.get('alerts_vetoed', 0)} | suppressed {s.get('alerts_suppressed', 0)}")
        log(f"analysis engines: DeepSeek {s.get('analysis_DeepSeek', 0)} | OpenRouter {s.get('analysis_OpenRouter', 0)} | Groq {s.get('analysis_Groq', 0)} | Rule-Based {s.get('analysis_rules', 0)} | price rejected {s.get('price_rejected', 0)} | unverified {s.get('price_unverified', 0)} | promoted {s.get('price_promoted', 0)}")
        log(f"llm ok {s.get('llm_ok', 0)} | chain exhausted -> rule-based {s.get('llm_fallback', 0)} | gated (market closed) {s.get('alerts_gated', 0)} | news polled {s.get('news_polled', 0)} | digests queued {s.get('digests_queued', 0)}")
        log(f"news collector: clusters {s.get('news_clustered', 0)} | accumulated {s.get('news_accumulated', 0)} | duplicates merged {s.get('news_merged', 0)} | generic/low-impact dropped {s.get('news_dropped_generic', 0)}")
        log(f"state saved: {HISTORY_FILE.name}, {STATE_FILE.name}, {NEWS_BUCKET_FILE.name}")
        log("=" * 64)


_APP: Optional[TradingSecretary] = None


def get_app() -> TradingSecretary:
    global _APP
    if _APP is None:
        _APP = TradingSecretary()
    return _APP


# ==========================================================================
# 13. BACKWARD-COMPATIBLE ENTRY POINTS
# ==========================================================================
def _is_opportunity_text(text: str) -> bool:
    t = (text or "").lower()
    return any(k in t for k in ("trim / take profit", "rotate", "constructive"))


def run_signal_pipeline(email_text: str) -> str:
    """Webhook/e-mail style entry: 'TICKER: XXXX PRICE: 12.3' -> analysis -> Telegram. Bounded & isolated."""
    ticker, price = parse_alert_email_text(email_text)
    if not ticker:
        raise ValueError("No stock ticker (TICKER) was found in the message text.")
    app = get_app()
    ctxs = app.sheet.snapshot()
    if not ctxs:
        app.sheet.load_initial()
        ctxs = app.sheet.snapshot()
    ctx = ctxs.get(ticker)
    if not ctx:
        raise ValueError(f"Ticker {ticker} was not found in the Ticker column of the sheet.")
    price = get_live_price(ticker, price)
    log(f"DEBUG -> Ticker: {ticker} | live/used price: {price}")
    analysis_text = analyze_with_llm(ctx.row, ticker, price)
    try:
        send_telegram_message(analysis_text)
    except Exception as e:
        log(f"telegram send failed in run_signal_pipeline: {scrub(e)}", "WARN")
    return analysis_text


def run_all_sheet_stocks(only_opportunities: bool = False, budget_seconds: float = 900.0) -> list[str]:
    """Analyse EVERY sheet stock (LLM chain with Rule-Based fallback) and send to Telegram. Per-item isolated."""
    results: list[str] = []
    app = get_app()
    try:
        if not app.sheet.snapshot():
            app.sheet.load_initial()
    except Exception as e:
        log(f"Error reading sheet in run_all_sheet_stocks: {e}", "ERROR")
        return results
    end = time.monotonic() + budget_seconds
    for ticker, ctx in list(app.sheet.snapshot().items()):
        if STOP.is_set() or time.monotonic() >= end:
            break
        try:
            live_price = get_live_price(ticker, ctx.sheet_price)
            log(f"DEBUG ALL -> Ticker: {ticker} | price: {live_price}")
            analysis_text = analyze_with_llm(ctx.row, ticker, live_price)
            results.append(analysis_text)
            if not only_opportunities or _is_opportunity_text(analysis_text):
                try:
                    send_telegram_message(test_banner() + analysis_text)
                except Exception as e:
                    log(f"send failed for {ticker}: {scrub(e)[:100]}", "WARN")
        except Exception as e:
            log(f"Error analyzing/sending {ticker}: {scrub(e)[:100]}", "WARN")
            continue
    return results


def check_weekly_high_and_alerts() -> list[str]:
    """
    One full evaluation pass over every sheet stock (backward compatible name).
    Fetches live prices (bounded), compares against the 7-day high BEFORE recording the new point,
    then raises ONLY high-value alerts (profit-taking / rebound / rotation) with cooldowns.
    Returns the list of alert texts actually sent.
    """
    try:
        return get_app().run_single_pass(include_news=False)
    except Exception as e:
        log(f"check_weekly_high_and_alerts failed: {e}", "ERROR")
        return []


# ==========================================================================
# 14. SELF-TEST  (offline; verifies the hang-proofing and the signal logic)
# ==========================================================================
def self_test() -> int:
    import tempfile
    global HISTORY_FILE, STATE_FILE, SHEET_CACHE_FILE, _HISTORY, _HISTORY_DIRTY, DRY_RUN, TECH_ENABLED, NEWS_BUCKET_FILE
    TECH_ENABLED = False   # self-test must stay offline
    tmp = Path(tempfile.mkdtemp(prefix="egx_selftest_"))
    HISTORY_FILE, STATE_FILE, SHEET_CACHE_FILE, NEWS_BUCKET_FILE = tmp / "h.json", tmp / "s.json", tmp / "c.json", tmp / "n.json"
    _HISTORY, _HISTORY_DIRTY, DRY_RUN = None, False, True
    results: list[tuple[str, bool, str]] = []

    def check(name: str, cond: bool, info: str = "") -> None:
        results.append((name, bool(cond), info))

    # 1. hung call is abandoned quickly
    t0 = time.monotonic()
    try:
        run_with_timeout(lambda: time.sleep(5), 0.5, label="selftest")
        check("run_with_timeout aborts hung call", False)
    except CallTimeout:
        check("run_with_timeout aborts hung call", time.monotonic() - t0 < 1.5, f"{time.monotonic() - t0:.2f}s")
    # 2. atomic IO + corrupt recovery
    p = tmp / "x.json"
    check("atomic_write_json", atomic_write_json(p, {"a": 1}) and json.loads(p.read_text()) == {"a": 1})
    p.write_text("{broken", encoding="utf-8")
    check("corrupt JSON quarantined", safe_load_json(p, {"d": 1}) == {"d": 1} and (tmp / "x.json.corrupt").exists())
    # 3. circuit breaker
    cb = CircuitBreaker("t", threshold=2, base=5)
    cb.fail(); cb.fail()
    check("circuit breaker opens", not cb.allow())
    # 4. history helpers
    record_price_point("TEST", 10.0)
    record_price_point("TEST", 10.5)  # new high -> recorded despite gap
    record_price_point("TEST", 10.2)  # within gap, not a high -> skipped
    check("history down-sampling + weekly high", get_weekly_high("TEST") == 10.5 and len(load_price_history()["TEST"]) == 2)
    flush_history(force=True)
    check("history flushed atomically", HISTORY_FILE.exists() and "TEST" in json.loads(HISTORY_FILE.read_text()))
    # 5. market hours (Cairo): 2026-12-02 is a Wednesday
    wed_open = datetime(2026, 12, 2, 11, 0, tzinfo=CAIRO_TZ)
    fri = datetime(2026, 12, 4, 11, 0, tzinfo=CAIRO_TZ)
    thu_late = datetime(2026, 12, 3, 15, 0, tzinfo=CAIRO_TZ)
    check("market open Wed 11:00", market_status(wed_open)[0])
    check("market closed Fri", not market_status(fri)[0])
    nxt = market_status(thu_late)[1]
    check("next open after Thu close = Sun 10:00", abs(nxt - (3 * 86400 - 5 * 3600)) < 60 or nxt > 2 * 86400, fmt_duration(nxt))
    # 6. sheet parsing + signals
    held = build_ctx_from_row({"Ticker": "ABUK", "Stock Name": "Abou Kir", "Shares / Quantity": 41, "Avg Entry Price (EGP)": 75.87,
                               "Minimum Profitable Sell Price (Fees + Buffer)": "76.556", "Key Resistance / Breakout Level (EGP)": "[VERIFY]"})
    check("position detected, [VERIFY] ignored", held.is_position and held.resistance is None)
    s, snap = detect_signals(held, 70.0, 72.0, 50, 90000)
    check("no SELL below 3-fee gate", not any(x.kind == "SELL" for x in s))
    s, snap = detect_signals(held, 80.5, 78.0, 50, 90000)
    check("SELL when gate cleared + target + weekly high", any(x.kind == "SELL" and x.strength == 2 for x in s))
    watch = build_ctx_from_row({"Ticker": "EFID", "Stock Name": "Edita", "Reference / Watch Price (EGP)": 21.8,
                                "Key Support Level (EGP)": 20.9, "Key Resistance / Breakout Level (EGP)": 23.0,
                                "Est. Round-Trip + Next-Buy Fee Drag (%)": "0.60%"})
    s2, _ = detect_signals(watch, 21.0, 22.5, 50, 90000)
    check("DIP near support with room", any(x.kind == "DIP" for x in s2))
    s3, _ = detect_signals(watch, 19.0, 22.5, 50, 90000)
    check("no DIP when support broken", not any(x.kind == "DIP" for x in s3))
    snaps = {"ABUK": snap, "EFID": _[0] if False else detect_signals(watch, 21.0, 22.5, 50, 90000)[1]}
    rot = build_rotation(snaps, s + s2, {"ABUK": held, "EFID": watch})
    check("ROTATION pairs extended winner with dip", rot is not None and rot.key == "ROTATE:ABUK>EFID")
    # 7. cooldown / de-dup
    st = AlertState()
    check("first alert allowed", st.check("SELL:X", 10.0, 1800, 1.0, 1))
    st.reserve("SELL:X", 10.0, 1800)
    check("duplicate suppressed", not st.check("SELL:X", 10.0, 1800, 1.0, 1))
    check("escalation (+1.5%) allowed", st.check("SELL:X", 10.2, 1800, 1.0, 1))
    # 8. news scoring + XML safety
    it = NewsItem("Central Bank of Egypt holds interest rate steady", "http://x", "Ahram", "", datetime.now(timezone.utc))
    sc, tags, _t = score_headline(it, {})
    check("news scoring flags CBE headline", sc >= NEWS_MIN_SCORE, f"score={sc}")
    it2 = NewsItem("Local football results", "http://x", "x", "", datetime.now(timezone.utc))
    check("irrelevant headline ignored", score_headline(it2, {})[0] < NEWS_MIN_SCORE)
    try:
        parse_rss(b'<?xml version="1.0"?><!DOCTYPE x [<!ENTITY a "b">]><rss><channel><item><title>&a;</title></item></channel></rss>')
        check("XML entities rejected", False)
    except Exception:
        check("XML entities rejected", True)
    # 9. telegram dry-run + token scrubbing
    check("telegram dry-run", send_telegram_message("test").get("dry_run") is True)
    check("heuristic fallback text", "Stance" in heuristic_analysis(held, 80.5))
    # 10. ORAS-style bad EGP quotes: sanity guard + source policy
    st, why, _r = assess_price("ORAS", 71.05, "yfinance", 782.0, 20, 780.0)
    check("sanity rejects mis-scaled yfinance quote (71.05 vs ~782)", st == "reject", "; ".join(why)[:90])
    st, why, rst = assess_price("ORAS", 782.5, "tradingview", 71.0, 20, 780.0)
    check("good TradingView price accepted, polluted history flagged", st == "ok" and rst)
    check("TradingView 71.05 rejected when history+sheet say ~780", assess_price("ORAS", 71.05, "tradingview", 782.0, 20, 780.0)[0] == "reject")
    check("untrusted source with no references = unverified", assess_price("X", 12.0, "yfinance", None, 0, None)[0] == "unverified")
    check("trusted source with no references = ok", assess_price("X", 12.0, "tradingview", None, 0, None)[0] == "ok")
    check("big non-scale deviation = unverified (not rejected)", assess_price("X", 15.0, "tradingview", 10.0, 20, None)[0] == "unverified")
    check("bounds guard", assess_price("X", -1.0, "tradingview", None, 0, None)[0] == "reject")
    check("ORAS never routed to yfinance", "yfinance" not in source_order_for("ORAS") and "yfinance" in source_order_for("ETEL"))
    check("override parsing", parse_source_overrides("ORAS=tradingview;ABC=yfinance,sheet") == {"ORAS": ["tradingview"], "ABC": ["yfinance", "sheet"]})
    calls = {"yf": 0}
    o_tv, o_yf = globals()["_price_from_tradingview"], globals()["_price_from_yfinance"]
    def _yf_stub(clean, deadline, notes=None):
        calls["yf"] += 1
        return 71.05
    globals()["_price_from_tradingview"], globals()["_price_from_yfinance"] = (lambda c, d, n=None: 71.05), _yf_stub
    SHEET_REFS["ORAS"] = {"sheet_price": 780.0, "ref_price": 782.52}
    res = _fetch_price_raw("ORAS", 780.0)
    check("bad ORAS TV quote rejected -> sheet fallback (not live)", res.source == "sheet" and res.status == "fallback", f"{res.source}/{res.status}")
    check("yfinance never queried for blocklisted ORAS", calls["yf"] == 0)
    globals()["_price_from_tradingview"] = lambda c, d, n=None: 782.52
    res = _fetch_price_raw("ORAS", 780.0)
    check("correct ORAS TV quote verified", res.source == "tradingview" and res.status == "ok" and abs(res.price - 782.52) < 1e-9)
    globals()["_price_from_tradingview"], globals()["_price_from_yfinance"] = o_tv, o_yf
    # 11. LLM fallback chain: DeepSeek -> OpenRouter -> Groq -> Rule-Based (HTTP stubbed, fully offline)
    import dataclasses
    import queue as _q
    saved = {k: globals()[k] for k in ("LLM_ENABLED", "LLM_MIN_INTERVAL_SECONDS", "DEEPSEEK_API_KEY", "OPENROUTER_API_KEY", "GROQ_API_KEY",
                                       "GROQ_BASE_URL", "FORCE_MODE", "DRY_RUN")}
    o_post, o_wait = requests.post, STOP.wait
    globals().update(LLM_ENABLED=True, LLM_MIN_INTERVAL_SECONDS=0.0, DEEPSEEK_API_KEY="dk-test", OPENROUTER_API_KEY="ok-test",
                     GROQ_API_KEY="gk-test", GROQ_BASE_URL="https://api.groq.com/openai/1", FORCE_MODE=True)

    class FR:
        def __init__(self, code: int = 200, content: str = "", headers: Optional[dict] = None) -> None:
            self.status_code, self._c, self.headers, self.text = code, content, headers or {}, content

        def json(self) -> dict:
            return {"choices": [{"message": {"content": self._c}}]}

    plan: dict[str, Any] = {}
    urls: list[str] = []

    def fake_post(url, headers=None, json=None, timeout=None, **kw):  # noqa: A002
        urls.append(url)
        for k, beh in plan.items():
            if k in url:
                if isinstance(beh, Exception):
                    raise beh
                return beh
        raise requests.ConnectionError("no route (stub)")
    requests.post = fake_post
    STOP.wait = lambda t=None: False          # no real sleeping on retries inside the test
    sig_sell = next(x for x in detect_signals(held, 80.5, 78.0, 50, 90000, src_label="TradingView ✓")[0] if x.kind == "SELL")
    good = "Stance: Trim / Take Profit\nConviction: High\nPrice cleared the 3-fee gate and sits at resistance."

    LLM_GATES.clear(); plan.clear(); urls.clear(); plan["deepseek"] = FR(200, good)
    ar = analyze_signal(sig_sell)
    check("tier 1 DeepSeek answers -> tagged DeepSeek", ar is not None and ar.engine == "DeepSeek" and "Engine: DeepSeek" in ar.render())
    check("DeepSeek default endpoint", urls and urls[0] == "https://api.deepseek.com/v1/chat/completions", urls[0] if urls else "")
    check("analysis keeps a Rule-Based cross-check", ar.quant is not None and "Quant cross-check" in ar.render())

    LLM_GATES.clear(); plan.clear(); urls.clear()
    plan.update({"deepseek": FR(429, "", {"Retry-After": "1"}), "openrouter": FR(200, "Stance: Hold\nConviction: Medium\nWait for confirmation.")})
    ar = analyze_signal(sig_sell)
    check("DeepSeek 429 -> OpenRouter answers -> tagged OpenRouter", ar.engine == "OpenRouter" and "Engine: OpenRouter" in ar.render())
    check("429 pauses DeepSeek (circuit breaker)", not llm_gate("DeepSeek").can_call()[0])
    check("OpenRouter endpoint", any(u == "https://openrouter.ai/api/v1/chat/completions" for u in urls))

    LLM_GATES.clear(); plan.clear(); urls.clear()
    plan.update({"deepseek": FR(500), "openrouter": requests.ConnectionError("down"), "groq": FR(200, "Stance: Watch / Wait\nConviction: Medium\nOK.")})
    ar = analyze_signal(sig_sell)
    check("DeepSeek 5xx + OpenRouter down -> Groq answers -> tagged Groq", ar.engine == "Groq" and "Engine: Groq" in ar.render())
    check("Groq '/openai/1' typo normalised to '/openai/v1'", any(u == "https://api.groq.com/openai/v1/chat/completions" for u in urls),
          next((u for u in urls if "groq" in u), ""))

    LLM_GATES.clear(); plan.clear(); urls.clear()
    ar = analyze_signal(sig_sell)
    check("all three tiers fail -> Rule-Based, alert NOT dropped", ar is not None and ar.engine == "Rule-Based" and "Engine: Rule-Based" in ar.render())
    check("fallback reason lists every tier", all(n in ar.fallback_reason for n in ("DeepSeek", "OpenRouter", "Groq")), ar.fallback_reason[:80])

    LLM_GATES.clear(); plan.clear()
    globals().update(DEEPSEEK_API_KEY="", OPENROUTER_API_KEY="", GROQ_API_KEY="")
    ar = analyze_signal(sig_sell)
    check("no tier configured -> Rule-Based", ar.engine == "Rule-Based" and "configured" in ar.fallback_reason and not llm_ready())
    globals().update(DEEPSEEK_API_KEY="dk-test", OPENROUTER_API_KEY="ok-test", GROQ_API_KEY="gk-test")

    LLM_GATES.clear(); plan.clear()
    plan["deepseek"] = FR(200, "Stance: Hold\nConviction: High\nSet a stop-loss at 70 and a trailing stop.\nالسعر جيد جدا\nWatch the 82 resistance level.")
    ar = analyze_signal(sig_sell)
    check("LLM stop-loss advice and Arabic are scrubbed", ar.engine == "DeepSeek" and "stop" not in ar.render().lower()
          and not has_arabic(ar.render()) and "82 resistance" in ar.render(), ar.text[:80])
    LLM_GATES.clear(); plan.clear(); plan["deepseek"] = FR(401, "unauthorized")
    analyze_signal(sig_sell)
    check("401 blocks the tier for a long time", llm_gate("DeepSeek").blocked_until - time.monotonic() > 600)
    LLM_GATES.clear(); plan.clear(); plan["deepseek"] = FR(200, "Stance: Hold\nConviction: Low\nNot convincing.")
    weak = dataclasses.replace(sig_sell, strength=1)
    check("low-conviction weak signal is vetoed", analyze_signal(weak) is None)
    check("strong signal is never vetoed", analyze_signal(sig_sell) is not None)
    check("stance parser keeps only the four allowed stances",
          parse_llm_analysis("Stance: Sell now\nConviction: High\nx")[0] == "Trim / Take Profit"
          and parse_llm_analysis("no header here", "Hold")[0] == "Hold"
          and normalize_stance("Hold") == "Hold" and normalize_stance("Rotate") == "Rotate")
    g = LLMGate("T"); b1 = g.backoff("503", 10.0); b2 = g.backoff("503", 10.0)
    check("LLM backoff doubles and resets on success", b2 == 2 * b1 and g.streak == 2 and (g.success() or g.streak == 0))

    # 12. NEWS: silent accumulation -> one consolidated digest (rule-based first, then LLM)
    globals()["LLM_ENABLED"] = False

    def NI(title: str, src: str = "", link: str = "") -> NewsItem:
        return NewsItem(title, link, src, "", datetime.now(timezone.utc))

    def mk_engine():
        sh = SheetCache()
        sh.ctxs = {"ABUK": held, "EFID": watch}
        eng = NewsEngine(sh, AlertState(), _q.Queue())
        eng.bucket = NewsBucket(tmp / f"bucket_{time.monotonic_ns()}.json")
        prices = {"ABUK": 81.0, "EFID": 21.0}
        eng.price_lookup = lambda t: (prices[t], True) if t in prices else None
        return eng, eng.alert_q

    scan: list[str] = []          # every user-facing text produced below is scanned for Arabic / stop-loss language
    check("headline suffix stripped", split_headline("Egypt holds rates - Ahram Online", "Ahram Online") == ("Egypt holds rates", "Ahram Online"))
    ta = news_tokens("Egypt's central bank holds rates steady at 27.25%")
    tb = news_tokens("Central Bank of Egypt keeps interest rates unchanged at 27.25%")
    check("same story across outlets clusters", is_same_story(ta, tb))
    check("different stories stay apart", not is_same_story(ta, news_tokens("Edita reports quarterly profit growth")))
    eng, qq = mk_engine()
    eng._ingest(NI("Dollar rate today 49.90 EGP in Egyptian banks - Ahram Online", "Ahram Online"), 5.0, [], [], "GN: x")
    eng._ingest(NI("USD to EGP: dollar price 49.92 pounds - Daily News Egypt", "Daily News Egypt"), 5.0, [], [], "GN: y")
    check("USD/EGP quotes from 2 outlets merged into 1 cluster", len(eng.pending) == 1 and len(eng.pending[0].sources) == 2)
    eng.settle(force=True)
    check("routine FX quote: silent baseline, nothing accumulated", not eng.bucket.items and qq.qsize() == 0)
    eng._ingest(NI("Dollar rate jumps to 51.20 EGP at banks - Ahram Online", "Ahram Online"), 5.0, [], [], "GN: x")
    eng.settle(force=True)
    check("FX move >= 1% is accumulated SILENTLY (no Telegram traffic)", len(eng.bucket.items) == 1 and qq.qsize() == 0)
    sg = eng.build_digest("eod")
    scan.append(sg.header + "\n" + sg.body)
    txt = sg.header + "\n" + sg.body
    check("dollar jump = Mixed impact, ABUK up / EFID down, % move shown",
          "Mixed" in txt and "ABUK ▲" in txt and "EFID ▼" in txt and "+2." in txt, txt[:120].replace("\n", " "))

    eng, qq = mk_engine()
    eng._ingest(NI("Abou Kir Fertilizers profit falls as gas supply cut hits output - Reuters", "Reuters",
                   "https://news.google.com/rss/articles/CBMiVERYLONGREDIRECT" + "x" * 150), 6.0, [], ["ABUK"], "GN: ABUK")
    eng.settle(force=True)
    n0 = STATS.get("news_merged")
    eng._ingest(NI("Abou Kir Fertilizers profit falls as gas supply cut hits output - Ahram Online", "Ahram Online"), 6.0, [], ["ABUK"], "GN: z")
    check("same story from another outlet later is merged silently", STATS.get("news_merged") == n0 + 1 and not eng.pending and eng.bucket.noise["merged"] == 1)
    eng._ingest(NI("Local football league results and fixtures"), 0.0, [], [], "GN: q")
    eng._ingest(NI("Egypt devaluation: pound slides after central bank move - Reuters", "Reuters"), 6.0, [], [], "GN: m")
    eng._ingest(NI("ارتفاع أسعار الأسمدة واليوريا في السوق المصري - الأهرام", "الأهرام"), 6.0, [], [], "GN: ar")
    eng.settle(force=True)
    check("nothing was sent while accumulating", qq.qsize() == 0)
    check("generic/noise headline filtered", eng.bucket.noise["dropped"] >= 1)
    sg = eng.build_digest("eod", scheduled=True)
    txt = sg.header + "\n" + sg.body
    scan.append(txt)
    check("digest is one consolidated DIGEST signal", sg.kind == "DIGEST" and sg.extra["final"] and sg.extra["digest_kind"] == "eod")
    check("digest has What Matters / Noise / Impact / Outlook sections",
          all(x in txt for x in ("WHAT MATTERS", "NOISE FILTERED", "IMPACT MAP", "MARKET OUTLOOK")), txt[:80].replace("\n", " "))
    check("outlook is EXACTLY one of the 5 states", sg.extra["outlook"] in OUTLOOK_STATES and f"MARKET OUTLOOK (Next session): {sg.extra['outlook']}" in txt, sg.extra["outlook"])
    check("engine tagged Rule-Based when no LLM is available", sg.extra["engine"] == "Rule-Based" and "Engine: Rule-Based" in txt)
    check("Negative portfolio item + Hold stance + crisp numbers", "Negative" in txt and "Stance: Hold" in txt and "net ≈" in txt and "sell gate" in txt)
    check("Arabic headline rendered in English (no Arabic characters)", "Arabic-language report" in txt and not has_arabic(txt))
    check("no Google News redirect URL in digest", "news.google" not in txt and "http" not in txt)
    check("digest fits Telegram limit", len(sg.header + "\n" + sg.body) <= 4000, str(len(txt)))
    cmp_text = AlertWorker(eng.state, qq).compose(sg)
    check("worker composes digest verbatim (no per-item AI call)", cmp_text is not None and "MARKET OUTLOOK" in cmp_text)
    globals()["DRY_RUN"] = False
    sg.extra["on_sent"]()
    globals()["DRY_RUN"] = True
    check("bucket cleared only after a successful send", not eng.bucket.items and eng.bucket.noise["merged"] == 0)

    # outlook classifier: each of the 5 states + free-text normaliser
    def A(imp: str, conf: str = "high") -> NewsAssessment:
        return NewsAssessment(imp, conf, "s", "Hold")
    hi, lo = {"high_impact": True}, {"high_impact": False}
    check("outlook Bullish", classify_outlook([(lo, A("positive")), (lo, A("positive"))])[0] == "Bullish")
    check("outlook Bearish", classify_outlook([(lo, A("negative")), (lo, A("negative"))])[0] == "Bearish")
    check("outlook Choppy / Volatile", classify_outlook([(lo, A("positive")), (lo, A("positive")), (lo, A("negative")), (lo, A("negative"))])[0] == "Choppy / Volatile")
    check("outlook Flat / Quiet", classify_outlook([])[0] == "Flat / Quiet" and classify_outlook([(lo, A("positive", "low"))])[0] == "Flat / Quiet")
    check("outlook Sharp Spike", classify_outlook([(hi, A("negative")), (lo, A("negative"))])[0] == "Sharp Spike")
    check("outlook normaliser accepts variants, rejects junk",
          normalize_outlook("choppy / volatile") == "Choppy / Volatile" and normalize_outlook("Sharp spike!") == "Sharp Spike"
          and normalize_outlook("flat/quiet") == "Flat / Quiet" and normalize_outlook("moonshot") == "" and normalize_outlook("") == "")

    # digest scheduling (Cairo time, Sun-Thu): 2026-12-02 is a Wednesday, 12-04 a Friday
    d_pre, d_eod = datetime(2026, 12, 2, 9, 20, tzinfo=CAIRO_TZ), datetime(2026, 12, 2, 14, 50, tzinfo=CAIRO_TZ)
    check("pre-market digest due 09:20 on a trading day", digest_schedule_due(d_pre, {}) == "premarket")
    check("end-of-day digest due 14:50 on a trading day", digest_schedule_due(d_eod, {}) == "eod")
    check("not due mid-session or on Friday", digest_schedule_due(datetime(2026, 12, 2, 12, 0, tzinfo=CAIRO_TZ), {}) is None
          and digest_schedule_due(datetime(2026, 12, 4, 14, 50, tzinfo=CAIRO_TZ), {}) is None)
    check("a digest is sent once per day", digest_schedule_due(d_eod, {"eod:2026-12-02": 1.0}) is None)
    check("late start beyond the grace window skips the digest", digest_schedule_due(datetime(2026, 12, 2, 19, 0, tzinfo=CAIRO_TZ), {}) is None)

    # LLM-assessed digest: valid outlook is used, Arabic/stop-loss leakage scrubbed, junk outlook falls back to rules
    globals().update(LLM_ENABLED=True)
    LLM_GATES.clear(); plan.clear()
    js = ('```json\n{"outlook":{"state":"sharp spike","reasoning":"Major central bank decision expected. السوق"},"items":[{"id":1,"relevant":true,'
          '"impact":"Negative","confidence":"high","tickers":["abuk"],"sectors":["Fertilizers"],"summary":"ABUK profit falls after a gas supply cut",'
          '"stance":"hold","note":"Set a stop-loss at 70"}]}\n```')
    plan["deepseek"] = FR(200, js)
    eng, qq = mk_engine()
    eng._ingest(NI("Abou Kir Fertilizers profit falls as gas supply cut hits output - Reuters", "Reuters"), 6.0, [], ["ABUK"], "GN: ABUK")
    sg = eng.build_digest("premarket")
    txt = sg.header + "\n" + sg.body
    scan.append(txt)
    check("LLM digest: engine DeepSeek + outlook Sharp Spike", sg.extra["engine"] == "DeepSeek" and sg.extra["outlook"] == "Sharp Spike" and "Engine: DeepSeek" in txt)
    check("pre-market digest titled + horizon", "Pre-Market News Digest" in txt and "MARKET OUTLOOK (Today's session)" in txt)
    check("LLM digest scrubbed (no Arabic, no stop-loss)", not has_arabic(txt) and "stop-loss" not in txt.lower())
    LLM_GATES.clear(); plan["deepseek"] = FR(200, js.replace("sharp spike", "moonshot"))
    eng, qq = mk_engine()
    eng._ingest(NI("Abou Kir Fertilizers profit falls as gas supply cut hits output - Reuters", "Reuters"), 6.0, [], ["ABUK"], "GN: ABUK")
    sg = eng.build_digest("eod")
    check("invalid LLM outlook -> deterministic outlook, still one of 5 states",
          sg.extra["outlook"] in OUTLOOK_STATES and "outlook computed by Rule-Based" in sg.body)
    LLM_GATES.clear(); plan.clear()
    eng, qq = mk_engine()
    eng._ingest(NI("Abou Kir Fertilizers profit falls as gas supply cut hits output - Reuters", "Reuters"), 6.0, [], ["ABUK"], "GN: ABUK")
    sg = eng.build_digest("eod")
    check("all LLM tiers down -> digest still delivered by Rule-Based", sg.extra["engine"] == "Rule-Based" and "LLM tiers unavailable" in sg.body)
    globals()["LLM_ENABLED"] = False
    eng, qq = mk_engine()
    syl = ["ka", "mo", "ri", "tu", "ve", "lo", "sa", "ni"]
    for i in range(14):
        w = [syl[(i * k + j) % 8] + syl[(i // 8 + j * 3 + k) % 8] + syl[(i * 5 + k * 7 + j) % 8] for k, j in ((1, 2), (3, 1), (5, 4), (7, 3))]
        eng._ingest(NI(f"{' '.join(x + syl[i % 8] + syl[(i * 3) % 8] for x in w)} announces record profit - Reuters", "Reuters"), 6.0, [], ["ABUK"], "GN: bulk")
    sg = eng.build_digest("eod")
    check("long digests are trimmed to fit, outlook + disclaimer always kept",
          len(sg.header + "\n" + sg.body) <= 4000 and "MARKET OUTLOOK" in sg.body and "not investment advice" in sg.body
          and sg.extra["n_items"] == DIGEST_MAX_ITEMS, f"len={len(sg.body)} items={sg.extra['n_items']}")

    # session gating: price alerts are held back when EGX is closed; digests are not
    o_ms = globals()["market_status"]
    globals().update(FORCE_MODE=False, market_status=lambda now=None: (False, 3600.0))
    wk = AlertWorker(AlertState(), _q.Queue())
    g0 = STATS.get("alerts_gated")
    wk.handle(sig_sell)
    check("SELL alert held back while EGX is closed", STATS.get("alerts_gated") == g0 + 1 and not wk.sent_texts)
    wk.handle(sg)
    check("digest is delivered outside trading hours", len(wk.sent_texts) == 1)
    globals().update(market_status=lambda now=None: (True, 0.0))
    wk2 = AlertWorker(AlertState(), _q.Queue()); wk2.handle(sig_sell)
    check("SELL alert flows while EGX is open", len(wk2.sent_texts) == 1)
    globals().update(market_status=o_ms)

    # language / execution-reality scan over every user-facing text
    globals()["FORCE_MODE"] = True
    for s_ in detect_signals(held, 80.5, 78.0, 50, 90000, src_label="TradingView ✓")[0] + detect_signals(watch, 21.0, 22.5, 50, 90000)[0] + [rot]:
        scan += [s_.header, s_.body, s_.action, _quant_for_signal(s_).render()]
    scan += [heuristic_analysis(held, 80.5), heuristic_analysis(watch, 21.0), DISCLAIMER, DIGEST_FOOTER, test_banner()]
    check("100% English: no Arabic characters in any alert / digest / analysis text", not any(has_arabic(x) for x in scan))
    check("no stop-loss / automated-execution language anywhere", not any(_FORBIDDEN_RX.search(x) for x in scan),
          next((x[:60] for x in scan if _FORBIDDEN_RX.search(x)), ""))
    check("english_only() strips Arabic from outgoing Telegram text", "Arabic" not in english_only("Hello السوق (الأهرام) world") and not has_arabic(english_only("Hello السوق world")))
    check("Thander is never used as a price source", "thander" not in " ".join(PRICE_SOURCE_ORDER + list(LIVE_SOURCES)).lower())

    # CLI: every documented flag parses cleanly
    cli_ok = True
    for argv in (["--check-only"], ["--once"], ["--dry-run"], ["--self-test"], ["--reset-history"], ["--reset-history", "ORAS"],
                 ["--reset-history", "ORAS,ETEL"], ["--once", "--dry-run"], ["--check-only", "--dry-run"], ["--digest", "eod", "--dry-run"],
                 ["--no-llm"], ["--no-gemini"], ["--once", "--test", "--inject", "ETEL=150"]):
        try:
            build_arg_parser().parse_args(argv)
        except SystemExit:
            cli_ok = False
            print("  CLI rejected:", argv)
    check("CLI accepts --check-only --once --dry-run --self-test --reset-history", cli_ok)

    requests.post, STOP.wait = o_post, o_wait
    globals().update(saved)
    LLM_GATES.clear()
    ok_all = all(r[1] for r in results)
    for name, ok, info in results:
        print(f"  [{'PASS' if ok else 'FAIL'}] {name} {('- ' + info) if info else ''}")
    print(f"\nSELF-TEST {'PASSED' if ok_all else 'FAILED'} ({sum(1 for r in results if r[1])}/{len(results)})")
    return 0 if ok_all else 1


# ==========================================================================
# 15. CLI
# ==========================================================================
def _install_signal_handlers() -> None:
    def handler(signum, frame):  # noqa: ARG001
        if STOP.is_set():  # second Ctrl+C: leave NOW (files are written atomically, so nothing is corrupted)
            os._exit(130)
        STOP.set()
        raise KeyboardInterrupt

    for name in ("SIGINT", "SIGBREAK", "SIGTERM"):
        sig = getattr(signal, name, None)
        if sig is not None:
            try:
                signal.signal(sig, handler)
            except Exception:
                pass


def build_arg_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="EGX trading secretary (hang-proof, English-only, LLM fallback chain)")
    ap.add_argument("--once", action="store_true", help="run ONE full pass (prices + signals + news + on-demand digest) and exit; works any time")
    ap.add_argument("--dry-run", action="store_true", help="never send Telegram; print alerts and digests to the console")
    ap.add_argument("--check-only", action="store_true", help="fetch prices + evaluate signals + rule-based analysis; sends/queues NOTHING")
    ap.add_argument("--self-test", action="store_true", help="offline checks of timeouts, LLM chain, digest, state files and signal logic")
    ap.add_argument("--reset-history", nargs="*", default=None, metavar="TICKER",
                    help="drop price history for these tickers, e.g. ORAS ETEL or ORAS,ETEL (no ticker = all), then exit")
    ap.add_argument("--digest", choices=("eod", "premarket"), default="", help="build and send that news digest now, then exit")
    ap.add_argument("--test", action="store_true", help="run even outside EGX hours (alerts are tagged [TEST])")
    ap.add_argument("--max-cycles", type=int, default=0, help="stop after N loop cycles")
    ap.add_argument("--exit-when-closed", action="store_true", help="exit cleanly instead of sleeping when EGX is closed")
    ap.add_argument("--no-news", action="store_true", help="disable the news collector and digests")
    ap.add_argument("--no-llm", action="store_true", help="disable all LLM tiers (Rule-Based engine only)")
    ap.add_argument("--no-gemini", action="store_true", help=argparse.SUPPRESS)      # deprecated alias of --no-llm
    ap.add_argument("--inject", default="", help="force prices for testing, e.g. ETEL=150,AMOC=11.2")
    ap.add_argument("--check-weekly", action="store_true", help="legacy: run check_weekly_high_and_alerts() once")
    ap.add_argument("--analyze-all", action="store_true", help="legacy: run_all_sheet_stocks() once")
    ap.add_argument("--only-opportunities", action="store_true", help="with --analyze-all: send only opportunity texts")
    return ap


def main(argv: Optional[list[str]] = None) -> int:
    global DRY_RUN, FORCE_MODE, LLM_ENABLED, NEWS_ENABLED, CHECK_ONLY
    args = build_arg_parser().parse_args(argv)

    if args.self_test:
        return self_test()

    if args.reset_history is not None:
        names = [x.strip().upper() for part in args.reset_history for x in part.split(",") if x.strip()]
        if not names:
            names = sorted(load_price_history().keys())
        for tk in names:
            n = reset_ticker_history(tk, "manual --reset-history")
            print(f"{tk}: {n} history point(s) removed")
        flush_history(force=True)
        if not names:
            print("no price history to reset")
        return 0
    CHECK_ONLY = args.check_only
    DRY_RUN = DRY_RUN or args.dry_run or args.check_only
    FORCE_MODE = FORCE_MODE or args.test or args.once or args.check_only or bool(args.digest)
    if args.check_only or args.no_llm or args.no_gemini:
        LLM_ENABLED = False          # check-only is quota-free: Rule-Based engine only
    if args.no_news or args.check_only:
        NEWS_ENABLED = False
    for part in [p for p in args.inject.split(",") if "=" in p]:
        k, v = part.split("=", 1)
        try:
            INJECTED_PRICES[k.strip().upper()] = float(v)
        except ValueError:
            print(f"ignoring bad --inject item: {part}")

    _install_signal_handlers()
    is_open, secs = market_status()
    tiers = " -> ".join(f"{p.name}{'' if p.configured else '(not configured)'}" for p in llm_providers())
    log("=" * 64)
    log(f"EGX trading secretary | Cairo {cairo_now().strftime('%a %Y-%m-%d %H:%M:%S')} | market {'OPEN' if is_open else 'CLOSED'}"
        f"{'' if TZ_OK else ' | WARNING: tzdata missing (pip install tzdata) - using fixed UTC+2'}")
    log(f"mode: {'ONCE ' if args.once else ''}{'TEST ' if FORCE_MODE else ''}{'DRY-RUN ' if DRY_RUN else ''}"
        f"| loop {LOOP_INTERVAL_SECONDS:.0f}s | telegram {'ON' if telegram_configured() and not DRY_RUN else 'OFF'} "
        f"| tradingview {'ON' if HAVE_TV else 'OFF (pip install tradingview-ta)'} | yfinance {'ON' if yf else 'OFF'} | news {'ON' if NEWS_ENABLED else 'OFF'}")
    log(f"price policy: order={','.join(PRICE_SOURCE_ORDER)} | TV screeners={','.join(TV_SCREENERS)}/{TV_EXCHANGE} | "
        f"yfinance BLOCKED for: {','.join(sorted(YF_BLOCKLIST)) or '-'} | overrides: {TICKER_SOURCE_OVERRIDES or '-'} | "
        f"sanity {'ON' if SANITY_ENABLED else 'OFF'} (hist ±{SANITY_HISTORY_TOL_PCT:.0f}%, sheet ±{SANITY_SHEET_TOL_PCT:.0f}%, scale x{SANITY_SCALE_RATIO:g})")
    log(f"analysis engines: {tiers} -> Rule-Based" + ("" if llm_ready() else "   [no LLM tier active: Rule-Based engine only]"))
    log(f"news: silent accumulation | digests: {','.join(sorted(DIGEST_MODES)) or 'off'} "
        f"(pre-market {DIGEST_PREMARKET_TIME_STR}, end-of-day {DIGEST_EOD_TIME_STR} Cairo) | max {DIGEST_MAX_ITEMS} items | links={NEWS_LINKS}")
    if INJECTED_PRICES:
        log(f"price injection active: {INJECTED_PRICES}", "WARN")
    log("=" * 64)

    app = TradingSecretary(use_news=not (args.no_news or args.check_only))
    global _APP
    _APP = app
    code = 0
    try:
        if args.check_only:
            code = app.run_check_only()
        elif args.digest:
            sent = app.run_digest_once(args.digest)
            log(f"--digest finished: {len(sent)} digest(s) delivered")
        elif args.check_weekly:
            alerts = check_weekly_high_and_alerts()
            log(f"alerts sent: {len(alerts)}")
        elif args.analyze_all:
            res = run_all_sheet_stocks(only_opportunities=args.only_opportunities)
            log(f"analysed {len(res)} stocks")
        elif args.once:
            sent = app.run_single_pass(include_news=True)
            log(f"--once finished: {len(sent)} alert(s) delivered")
        else:
            app.run_forever(force=FORCE_MODE, max_cycles=args.max_cycles or None,
                            exit_when_closed=args.exit_when_closed)
    except KeyboardInterrupt:
        log("Ctrl+C received - stopping cleanly", "WARN")
    except Exception as e:
        code = 1
        log(f"FATAL: {type(e).__name__}: {e}\n{traceback.format_exc(limit=5)}", "ERROR")
    finally:
        try:
            app.shutdown("Ctrl+C" if STOP.is_set() else "finished")
        except BaseException:
            pass
    return code


if __name__ == "__main__":
    try:
        rc = main()
    except KeyboardInterrupt:
        rc = 130
    sys.stdout.flush()
    os._exit(rc)  # never wait on abandoned daemon threads
