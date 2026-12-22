"""
stream_chat_bridge.py — Unified YouTube + Kick Live Chat Bridge for Phonebox (v1.0)
======================================================================================
Runs YouTube Live Chat, optional Streamlabs alerts, and Kick Live Chat inside a single
Python process and pushes normalized JSON updates to Phonebox's local HTTP API.

Companion widget: stream_chat_widget.html

Dependencies:
    pip install pytchat httpx requests websocket-client
    # Optional (only if STREAMLABS_SOCKET_TOKEN is set):
    pip install "python-socketio[client]"

Usage:
    python stream_chat_bridge.py
    python stream_chat_bridge.py --yt @YourHandle --kick https://kick.com/popout/you/chat
    python stream_chat_bridge.py --no-kick
    python stream_chat_bridge.py --no-yt

Phonebox push endpoints (must stay separate so the two workers never overwrite each other):
    YouTube + Streamlabs -> http://127.0.0.1:8765/api/push/ytchat
    Kick                 -> http://127.0.0.1:8765/api/push/kickchat

Push payload envelope (sent as {"value": json.dumps(body)}):
    {
        "runId":   "<time_ns string; changes once per script run so widget resets cleanly>",
        "source":  "yt" | "kick",
        "status":  "connecting" | "live" | "reconnecting" | "ended",
        "videoId": "<YT video ID>" (or "channel": "<Kick slug>" for Kick),
        "stats": {
            "totalMessages":  int,  # excludes alerts
            "uniqueChatters": int,
            "msgsPerMin":     int,  # rolling 60s window, refreshed by silent 15s heartbeat
            "elapsedSec":     int
        },
        "items": [                  # sliding window of up to MAX_MESSAGES entries
            {
                "id":       str,    # unique message ID (used for dedupe; duplicate text IS kept)
                "source":   "yt" | "kick",
                "author":   str,
                "text":     str,    # plain-text fallback
                "parts":    list,   # strings and {"img": url, "alt": str, "sticker"?: bool}
                "role":     "" | "owner" | "mod" | "member" | "newSponsor" | "paid" | "alert",
                "badge":    str,    # amount string, "NEW MEMBER", "NEW SUB", "GIFT x5", etc.
                "bot":      bool,   # true -> violet BOT pill (text stays full brightness)
                "mention":  bool,   # true -> purple left border highlight
                "question": bool,   # true -> sky-blue left border highlight
                "pinSec":   int,    # >0 pins event in widget top banner for N seconds
                "tier":     int,    # 0..6 Super/Gift intensity (>=4 gets stronger glow)
                "ts":       int     # unix timestamp (seconds)
            }
        ],
        "summary": { ... }          # present only on final push when stream ends / stops
    }

Summary payload schema (also appended as JSONL to LOGS_DIR):
    {
        "source":          "yt" | "kick",
        "videoId":         str,     # kept for log reference
        "channelName":     str,     # shown in widget recap header
        "streamDate":      str,     # e.g. "22 Dec 2026"
        "durationSec":     int,
        "totalMessages":   int,
        "uniqueChatters":  int,
        "peakPerMin":      int,     # chat-only (alerts excluded so peak matches avg)
        "peakMinuteLabel": str,     # e.g. "20:08 (+4m)"
        "avgPerMin":       float,
        "paidCount":       int,
        "memberCount":     int,
        "alertCount":      int,
        "superTotals":     [{"currency": str, "amount": float, "formatted": str}],
        "timeline":        [int],   # up to 36 points for widget sparkline
        "topChatters":     [{"name": str, "count": int}]  # up to TOP_CHATTERS_LIMIT
    }
"""

import argparse
from collections import Counter, defaultdict, deque
from datetime import datetime
import json
import os
import re
import signal
import threading
import time
import uuid

import httpx
import pytchat
import requests
import websocket


# =====================================================================
# 1. CONFIGURATION — Edit values here for your channels & preferences
# =====================================================================

# Toggle platforms on/off (can also override at runtime with --no-yt / --no-kick)
ENABLE_YT = True
ENABLE_KICK = True

# --- YouTube ---
# Leave YT_VIDEO_ID empty to auto-detect the live stream via YT_CHANNEL_HANDLE/live.
YT_VIDEO_ID = os.environ.get("YT_VIDEO_ID", "").strip()
YT_CHANNEL_HANDLE = os.environ.get("YT_CHANNEL", "").strip()  # "@Handle", channel URL, or UC... ID
PHONEBOX_BASE_URL = os.environ.get("PHONEBOX_URL", "http://127.0.0.1:8765").rstrip("/")
PHONEBOX_YT_URL = f"{PHONEBOX_BASE_URL}/api/push/ytchat"
STREAMLABS_SOCKET_TOKEN = os.environ.get("STREAMLABS_SOCKET_TOKEN", "").strip()  # optional

# --- Kick ---
# Accepts channel URL ("https://kick.com/name"), popout chat URL
# ("https://kick.com/popout/yourchannel/chat"), bare username, or numeric chatroom ID.
KICK_CHANNEL = os.environ.get("KICK_CHANNEL", "").strip()
# Optional overrides: setting both skips the initial kick.com/api lookup (faster startup).
KICK_CHATROOM_ID = int(os.environ.get("KICK_CHATROOM_ID", "0") or 0)
KICK_CHANNEL_ID = int(os.environ.get("KICK_CHANNEL_ID", "0") or 0)
PHONEBOX_KICK_URL = f"{PHONEBOX_BASE_URL}/api/push/kickchat"

# Kick migrated off Pusher (Oct 2026) to Centrifugo. These URLs are negotiated dynamically;
# KICK_DEFAULT_CENTRIFUGO_URL is only a fallback if the descriptor response omits a URL.
KICK_WEB_API = "https://web.kick.com/api/v1"
KICK_DEFAULT_CENTRIFUGO_URL = os.environ.get(
    "KICK_CENTRIFUGO_URL",
    "wss://realtime.us-west-2.platform.kick.com/connection/websocket",
)
KICK_PUSHER_URL = os.environ.get("KICK_PUSHER_URL", "")  # legacy fallback only

# --- Session History Logs (JSONL, one record per ended stream) ---
LOGS_DIR = os.environ.get("CHAT_LOGS_DIR", os.path.join(os.path.dirname(os.path.abspath(__file__)), "logs"))
YT_HISTORY_LOG = os.path.join(LOGS_DIR, "stream_history.jsonl")
KICK_HISTORY_LOG = os.path.join(LOGS_DIR, "kick_stream_history.jsonl")

# --- Limits & Timings ---
MAX_MESSAGES = 30            # entries included per push snapshot
MAX_SEEN_IDS = 1000          # bounded dedupe history across reconnects
TOP_CHATTERS_LIMIT = 10      # leaderboard length in recap
STATS_HEARTBEAT_SEC = 15     # silent stats refresh so msgs/min decays when chat is quiet
KICK_REQUIRE_LIVE = True     # true -> skip Kick on startup if offline (protects previous recap)
STREAM_END_GRACE_SEC = 180   # wait up to 3 min after a drop/disconnect before ending & saving recap
RECONNECT_WAIT_POLL_SEC = 15 # poll interval during reconnect grace window
YT_LIVE_POLL_INTERVAL_SEC = 10
KICK_LIVE_POLL_INTERVAL_SEC = 20
KICK_RECONNECT_DELAY_SEC = 3

# --- Dynamic Pinned Banner Durations (seconds) ---
PIN_NEW_MEMBER_SEC = 30      # YT new member & Kick new/resub
PIN_ALERT_SEC = 30           # Streamlabs alert & Kick host
PIN_SUPER_BASE_SEC = 20      # Starting pin duration for lowest Super Chat / gift tier
PIN_SUPER_STEP_SEC = 10      # Extra seconds added per higher tier

# Super Chat amount tier cutoffs (each threshold crossed adds PIN_SUPER_STEP_SEC).
# Example INR: <100 -> 20s, 100..199 -> 30s, 200..499 -> 40s, 500..999 -> 50s, etc.
SUPER_TIERS = {
    "INR": [100, 200, 500, 1000, 2000, 5000],
    "JPY": [500, 1000, 2000, 5000, 10000, 20000],
    "KRW": [5000, 10000, 20000, 50000, 100000, 200000],
    "DEFAULT": [5, 10, 20, 50, 100, 200],  # USD, EUR, GBP, CAD, AUD, etc.
}

CURRENCY_SYMBOLS = {
    "INR": "₹",
    "USD": "$",
    "EUR": "€",
    "GBP": "£",
    "JPY": "¥",
    "CAD": "CA$",
    "AUD": "A$",
    "KRW": "₩",
}

# --- Bot & Mention Detection ---
# Known bots (matched lowercase without leading @). They get a BOT pill without muted text.
BOT_NAMES = {
    "nightbot",
    "streamelements",
    "streamlabs",
    "fossabot",
    "moobot",
    "wizebot",
    "botrix",
    "kickbot",
    "kofibot",
    "sery_bot",
    "pokemoncommunitygame",
}

# Extra mention aliases (lowercase, without @).
# YT owner display name and Kick channel slug are also added automatically at runtime.
EXTRA_MENTIONS = [
    m.strip().lstrip("@").lower()
    for m in os.environ.get("OWNER_MENTIONS", "").split(",")
    if m.strip()
]

# Precompiled regexes
URL_RE = re.compile(r"https?://\S+", re.IGNORECASE)
AMOUNT_RE = re.compile(r"([^\d\s.,]+)?\s*(\d[\d,]*(?:\.\d+)?)")
YT_VIDEO_ID_RE = re.compile(r"(?:v=|youtu\.be/|live/)([A-Za-z0-9_-]{11})")
CANONICAL_VID_RE = re.compile(
    r'<link[^>]+rel="canonical"[^>]+href="https://www\.youtube\.com/watch\?v=([A-Za-z0-9_-]{11})"'
)
OWNER_PROFILE_RE = re.compile(r'"ownerProfileUrl":"(https?://www\.youtube\.com/[^"]+)"')
KICK_EMOTE_RE = re.compile(r"\[emote:(\d+):([^\]]+)\]")
# Matches both kick.com/<slug> and kick.com/popout/<slug>/chat
KICK_URL_RE = re.compile(r"kick\.com/(?:popout/)?([A-Za-z0-9_-]+)", re.IGNORECASE)

KICK_BROWSER_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json",
    "Origin": "https://kick.com",
    "Referer": "https://kick.com/",
}


# =====================================================================
# 2. SHARED HELPERS — Normalization, parsing, pin math & timeline
# =====================================================================

def normalize_name(name: str) -> str:
    return name.strip().lstrip("@").lower()


def is_bot_author(name: str) -> bool:
    return normalize_name(name) in BOT_NAMES


def is_question_text(text: str) -> bool:
    """True if message contains '?' outside URL query parameters (e.g. ignores ?v=...)."""
    if not text or "?" not in text:
        return False
    return "?" in URL_RE.sub("", text)


def check_owner_mention(text: str, aliases: set[str]) -> bool:
    """Whole-word match for any alias (with or without leading '@')."""
    if not text or not aliases:
        return False
    low = text.lower()
    for alias in aliases:
        if not alias or len(alias) < 3:
            continue
        if re.search(rf"(?<![A-Za-z0-9_])@?{re.escape(alias)}(?![A-Za-z0-9_])", low):
            return True
    return False


def parse_amount(raw: str | float | int | None, currency_hint: str = "") -> tuple[float, str]:
    """Parse formatted money strings (e.g. '₹250.00', 'CA$15') into (amount, currency_code)."""
    cur = (currency_hint or "").strip().upper()
    if isinstance(raw, (int, float)):
        return float(raw), cur or "USD"
    s = str(raw or "").strip()
    if not s:
        return 0.0, cur
    m = AMOUNT_RE.search(s)
    if not m:
        return 0.0, cur
    sym = (m.group(1) or "").strip()
    try:
        amt = float(m.group(2).replace(",", ""))
    except ValueError:
        amt = 0.0
    if not cur:
        sym_up = sym.upper()
        if "₹" in sym or "RS" in sym_up or "INR" in sym_up:
            cur = "INR"
        elif "€" in sym or "EUR" in sym_up:
            cur = "EUR"
        elif "£" in sym or "GBP" in sym_up:
            cur = "GBP"
        elif "¥" in sym or "JPY" in sym_up:
            cur = "JPY"
        elif "₩" in sym or "KRW" in sym_up:
            cur = "KRW"
        elif "CA$" in sym_up or "CAD" in sym_up:
            cur = "CAD"
        elif "A$" in sym_up or "AUD" in sym_up:
            cur = "AUD"
        elif "$" in sym or "USD" in sym_up:
            cur = "USD"
        else:
            cur = sym_up or "USD"
    return amt, cur


def calc_super_pin_duration(amount: float, currency: str) -> tuple[int, int]:
    """Return (pin_seconds, tier_index) for Super Chats / donations."""
    thresholds = SUPER_TIERS.get(currency.upper(), SUPER_TIERS["DEFAULT"])
    tier = sum(1 for t in thresholds if amount >= t)
    return PIN_SUPER_BASE_SEC + tier * PIN_SUPER_STEP_SEC, tier


def calc_gift_pin_duration(count: int) -> tuple[int, int]:
    """Return (pin_seconds, tier_index) for Kick gifted subs / scaled Kicks."""
    thresholds = [2, 5, 10, 20, 50, 100]
    tier = sum(1 for t in thresholds if count >= t)
    return PIN_SUPER_BASE_SEC + tier * PIN_SUPER_STEP_SEC, tier


def format_currency_total(currency: str, amount: float) -> str:
    sym = CURRENCY_SYMBOLS.get(currency, f"{currency} ")
    if abs(amount - round(amount)) < 0.01:
        return f"{sym}{int(round(amount)):,}"
    return f"{sym}{amount:,.2f}"


def build_timeline(buckets: Counter[int], start_ts: float, end_ts: float, max_points: int = 36) -> list[int]:
    """Build messages-per-minute array, downsampled with max-pooling for long streams."""
    start_min = int(start_ts // 60)
    end_min = max(start_min, int(end_ts // 60))
    raw = [buckets.get(m, 0) for m in range(start_min, end_min + 1)]
    if len(raw) <= max_points:
        return raw
    out = []
    step = len(raw) / max_points
    for i in range(max_points):
        lo = int(i * step)
        hi = max(lo + 1, int((i + 1) * step))
        chunk = raw[lo:hi]
        out.append(max(chunk) if chunk else 0)
    return out


# =====================================================================
# 3. PLATFORM STATE — Isolated per-platform counters, lock, HTTP & logs
# =====================================================================

class PlatformState:
    """Thread-safe state container. Each platform owns its own requests.Session and lock."""

    def __init__(self, source: str, push_url: str, log_path: str, id_field: str = "videoId"):
        self.source = source          # "yt" or "kick"
        self.push_url = push_url
        self.log_path = log_path
        self.id_field = id_field      # "videoId" for YT, "channel" for Kick
        self.target_id = ""           # YT video ID or Kick slug
        self.channel_name = ""        # human-friendly name shown in recap header
        self.started = False          # prevents writing empty summaries if startup failed

        self.run_id = str(time.time_ns())
        self.started_at = time.time()
        self.start_minute = int(self.started_at // 60)
        self.current_status = "connecting"

        self.messages: list[dict] = []
        self.seen_ids: set[str] = set()
        self.seen_order: deque[str] = deque()
        self.mention_aliases: set[str] = set(EXTRA_MENTIONS)

        self.total_messages = 0
        self.paid_count = 0
        self.member_count = 0
        self.alert_count = 0
        self.author_counts: Counter[str] = Counter()
        self.chat_minute_buckets: Counter[int] = Counter()  # chat only (alerts excluded)
        self.recent_msg_times: deque[float] = deque()       # rolling 60s window
        self.super_totals: dict[str, float] = defaultdict(float)

        self.lock = threading.Lock()
        self.http = requests.Session()

    def mark_seen(self, msg_id: str) -> bool:
        """Deduplicate by message ID only (keeps identical text messages if sent separately)."""
        if msg_id in self.seen_ids:
            return False
        self.seen_ids.add(msg_id)
        self.seen_order.append(msg_id)
        if len(self.seen_order) > MAX_SEEN_IDS:
            self.seen_ids.discard(self.seen_order.popleft())
        return True

    def record_stat(self, author: str, kind: str = "chat", amount: float = 0.0, currency: str = "") -> None:
        now = time.time()
        if kind == "alert":
            self.alert_count += 1
            return
        # Keep alerts out of rate buckets so peakPerMin and avgPerMin measure the same thing.
        self.chat_minute_buckets[int(now // 60)] += 1
        self.recent_msg_times.append(now)
        self.total_messages += 1
        if author:
            self.author_counts[author] += 1
        if kind == "paid":
            self.paid_count += 1
            if amount > 0 and currency:
                self.super_totals[currency] += amount
        elif kind == "newSponsor":
            self.member_count += 1

    def build_live_stats(self) -> dict:
        now = time.time()
        cutoff = now - 60.0
        while self.recent_msg_times and self.recent_msg_times[0] < cutoff:
            self.recent_msg_times.popleft()
        return {
            "totalMessages": self.total_messages,
            "uniqueChatters": len(self.author_counts),
            "msgsPerMin": len(self.recent_msg_times),
            "elapsedSec": max(0, int(now - self.started_at)),
        }

    def push_state(self, label: str, include_items: bool = True) -> None:
        try:
            with self.lock:
                body = {
                    "runId": self.run_id,
                    "source": self.source,
                    "status": self.current_status,
                    self.id_field: self.target_id,
                    "stats": self.build_live_stats(),
                    "items": self.messages[-MAX_MESSAGES:] if include_items else [],
                }
                payload = {"value": json.dumps(body, ensure_ascii=False)}
            self.http.post(self.push_url, json=payload, timeout=3)
            # Heartbeats run silently to avoid spamming the console.
            if label != "heartbeat":
                print(f"[{self.source.upper()}] Pushed {label}")
        except Exception as e:
            print(f"[{self.source.upper()}] Push error:", e)

    def set_status(self, status: str, label: str = "") -> None:
        with self.lock:
            if self.current_status == status:
                return
            self.current_status = status
        self.push_state(label or f"status={status}", include_items=False)

    def build_summary(self) -> dict:
        end_ts = time.time()
        elapsed = max(0, int(end_ts - self.started_at))
        mins = max(1.0, elapsed / 60.0)
        with self.lock:
            peak_min_key = None
            peak_val = 0
            if self.chat_minute_buckets:
                peak_min_key, peak_val = max(self.chat_minute_buckets.items(), key=lambda kv: kv[1])

            peak_minute_label = ""
            if peak_min_key is not None and peak_val > 0:
                offset_min = max(0, peak_min_key - self.start_minute)
                wall_time = datetime.fromtimestamp(peak_min_key * 60).strftime("%H:%M")
                peak_minute_label = f"{wall_time} (+{offset_min}m)"

            revenue_list = [
                {"currency": cur, "amount": round(amt, 2), "formatted": format_currency_total(cur, amt)}
                for cur, amt in sorted(self.super_totals.items(), key=lambda kv: -kv[1])
                if amt > 0
            ]

            return {
                "source": self.source,
                "videoId": self.target_id,
                "channelName": self.channel_name or self.target_id,
                "streamDate": datetime.fromtimestamp(self.started_at).strftime("%d %b %Y"),
                "durationSec": elapsed,
                "totalMessages": self.total_messages,
                "uniqueChatters": len(self.author_counts),
                "peakPerMin": peak_val,
                "peakMinuteLabel": peak_minute_label,
                "avgPerMin": round(self.total_messages / mins, 1),
                "paidCount": self.paid_count,
                "memberCount": self.member_count,
                "alertCount": self.alert_count,
                "superTotals": revenue_list,
                "timeline": build_timeline(self.chat_minute_buckets, self.started_at, end_ts),
                "topChatters": [
                    {"name": name.lstrip("@"), "count": cnt}
                    for name, cnt in self.author_counts.most_common(TOP_CHATTERS_LIMIT)
                ],
            }

    def save_summary_log(self, summary: dict) -> None:
        try:
            os.makedirs(LOGS_DIR, exist_ok=True)
            record = {
                "endedAt": datetime.now().isoformat(timespec="seconds"),
                "runId": self.run_id,
                **summary,
            }
            with open(self.log_path, "a", encoding="utf-8") as f:
                f.write(json.dumps(record, ensure_ascii=False) + "\n")
            print(f"[{self.source.upper()}] Saved summary to {self.log_path}")
        except Exception as e:
            print(f"[{self.source.upper()}] History log save error:", e)

    def push_summary(self) -> None:
        if not self.started:
            return
        try:
            summary = self.build_summary()
            self.save_summary_log(summary)
            with self.lock:
                self.current_status = "ended"
                self.messages.clear()
            payload = {
                "value": json.dumps(
                    {
                        "runId": self.run_id,
                        "source": self.source,
                        "status": "ended",
                        self.id_field: self.target_id,
                        "items": [],
                        "summary": summary,
                    },
                    ensure_ascii=False,
                )
            }
            self.http.post(self.push_url, json=payload, timeout=3)
            print(
                f"[{self.source.upper()}] Ended — pushed summary "
                f"({summary['totalMessages']} msgs, {summary['uniqueChatters']} chatters)"
            )
        except Exception as e:
            print(f"[{self.source.upper()}] Summary push error:", e)


def start_heartbeat(state: PlatformState, stop_event: threading.Event) -> None:
    """Silently refresh live header stats every STATS_HEARTBEAT_SEC while live."""
    def beat():
        while not stop_event.wait(STATS_HEARTBEAT_SEC):
            if state.current_status == "live":
                state.push_state("heartbeat", include_items=False)

    threading.Thread(target=beat, daemon=True, name=f"{state.source}-heartbeat").start()


# =====================================================================
# 4. YOUTUBE WORKER — pytchat + /live auto-detect + Streamlabs alerts
# =====================================================================

def extract_yt_video_id(arg: str) -> str | None:
    arg = arg.strip()
    m = YT_VIDEO_ID_RE.search(arg)
    if m:
        return m.group(1)
    if re.fullmatch(r"[A-Za-z0-9_-]{11}", arg):
        return arg
    return None


def resolve_yt_channel_live_url(raw: str) -> str | None:
    raw = raw.strip()
    if not raw:
        return None
    if raw.startswith(("http://", "https://")):
        base = raw.rstrip("/")
        return base if base.endswith("/live") else f"{base}/live"
    if raw.startswith("@"):
        return f"https://www.youtube.com/{raw}/live"
    if raw.startswith("UC") and len(raw) >= 20:
        return f"https://www.youtube.com/channel/{raw}/live"
    return f"https://www.youtube.com/@{raw}/live"


def find_yt_live_video(http: requests.Session, live_url: str) -> str | None:
    """Follow /live redirect and confirm broadcast is actually live before returning video ID."""
    try:
        resp = http.get(
            live_url,
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=10,
            allow_redirects=True,
        )
        m = YT_VIDEO_ID_RE.search(resp.url)
        vid = m.group(1) if m else None
        html = resp.text
        if not vid:
            cm = CANONICAL_VID_RE.search(html)
            if cm:
                vid = cm.group(1)
        if vid and ('"isLiveNow":true' in html or '"isLive":true' in html):
            return vid
    except Exception as e:
        print(f"[YT] Auto-detect error for {live_url}: {e}")
    return None


def discover_yt_video_id(http: requests.Session, arg: str = "") -> str:
    """Resolution priority: CLI --yt > YT_CHANNEL_HANDLE/live > YT_VIDEO_ID (or its owner /live)."""
    if arg:
        vid = extract_yt_video_id(arg)
        if vid:
            return vid
        live_url = resolve_yt_channel_live_url(arg)
        if live_url:
            print(f"[YT] Checking channel live URL: {live_url}")
            found = find_yt_live_video(http, live_url)
            if found:
                print(f"[YT] Auto-detected live stream: {found}")
                return found
            print(f"[YT] No active live stream found at {live_url}")
            return ""

    if YT_CHANNEL_HANDLE:
        live_url = resolve_yt_channel_live_url(YT_CHANNEL_HANDLE)
        if live_url:
            print(f"[YT] Checking channel live URL: {live_url}")
            found = find_yt_live_video(http, live_url)
            if found:
                print(f"[YT] Auto-detected live stream: {found}")
                return found

    if YT_VIDEO_ID:
        try:
            html = http.get(
                f"https://www.youtube.com/watch?v={YT_VIDEO_ID}",
                headers={"User-Agent": "Mozilla/5.0"},
                timeout=8,
            ).text
            if '"isLiveNow":true' in html or '"isLive":true' in html:
                return YT_VIDEO_ID
            om = OWNER_PROFILE_RE.search(html)
            if om:
                owner_url = om.group(1).replace("\\u0026", "&").rstrip("/")
                live_url = f"{owner_url}/live"
                print(f"[YT] Default video isn't live — checking {live_url}")
                found = find_yt_live_video(http, live_url)
                if found:
                    print(f"[YT] Auto-detected live stream: {found}")
                    return found
        except Exception as e:
            print("[YT] Live auto-detect fallback error:", e)
        return YT_VIDEO_ID

    return ""


def fetch_yt_channel_name(http: requests.Session, vid: str) -> str:
    """Read YouTube channel display name from watch-page metadata."""
    try:
        html = http.get(
            f"https://www.youtube.com/watch?v={vid}",
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=8,
        ).text
        m = re.search(r'"ownerChannelName":"([^"]+)"', html)
        if m:
            return m.group(1).replace("\\u0026", "&").strip()
    except Exception:
        pass
    return ""


def clean_yt_handle_label(raw: str) -> str:
    raw = (raw or "").strip()
    if not raw:
        return ""
    m = re.search(r"youtube\.com/@([^/?#]+)", raw, re.IGNORECASE)
    if m:
        return m.group(1)
    if raw.startswith("@"):
        return raw.lstrip("@")
    if "youtube.com/" in raw.lower() or len(raw) == 11:
        return ""
    return raw


def is_yt_stream_live(http: requests.Session, vid: str) -> bool | None:
    try:
        html = http.get(
            f"https://www.youtube.com/watch?v={vid}",
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=8,
        ).text
        if '"isLiveNow":true' in html or '"isLive":true' in html:
            return True
        if '"isLiveNow":false' in html:
            return False
    except Exception as e:
        print("[YT] Live status check error:", e)
    return None


def build_yt_message_parts(message_ex, fallback_text: str) -> list:
    """Convert pytchat messageEx into text runs and inline emoji image dicts."""
    if not message_ex:
        return [fallback_text] if fallback_text else []
    parts = []
    for item in message_ex:
        if isinstance(item, str):
            if item:
                parts.append(item)
        elif isinstance(item, dict):
            url = str(item.get("url") or "").strip()
            alt = str(item.get("txt") or item.get("id") or "").strip()
            if url.startswith("//"):
                url = "https:" + url
            if url.startswith(("https://", "http://")):
                parts.append({"img": url, "alt": alt})
            elif alt:
                parts.append(alt)
    return parts if parts else ([fallback_text] if fallback_text else [])


def yt_role_for(c) -> str:
    if c.type in ("superChat", "superSticker"):
        return "paid"
    if c.type == "newSponsor":
        return "newSponsor"  # green highlight (distinct from amber Super Chats)
    if c.author.isChatOwner:
        return "owner"
    if c.author.isChatModerator:
        return "mod"
    if c.author.isChatSponsor:
        return "member"
    return ""


def build_yt_entry(c, state: PlatformState) -> tuple[dict, str, float, str]:
    author = c.author.name
    if c.author.isChatOwner:
        owner_norm = normalize_name(author)
        if owner_norm:
            state.mention_aliases.add(owner_norm)

    role = yt_role_for(c)
    is_bot = is_bot_author(author)
    badge = c.amountString or ("NEW MEMBER" if c.type == "newSponsor" else "")
    raw_text = c.message or badge
    parts = build_yt_message_parts(getattr(c, "messageEx", None), raw_text)

    # Append Super Sticker image if present
    sticker_url = str(getattr(c, "sticker", "") or "").strip()
    if sticker_url.startswith("//"):
        sticker_url = "https:" + sticker_url
    if sticker_url and sticker_url.startswith(("https://", "http://")):
        parts.append({"img": sticker_url, "alt": badge or "Super Sticker", "sticker": True})

    kind = "chat"
    amount = 0.0
    currency = ""
    pin_sec = 0
    tier = 0

    if c.type in ("superChat", "superSticker"):
        kind = "paid"
        amt_val = getattr(c, "amountValue", 0.0) or 0.0
        cur_val = str(getattr(c, "currency", "") or "").strip().upper()
        if amt_val > 0 and cur_val:
            amount, currency = float(amt_val), cur_val
        else:
            amount, currency = parse_amount(c.amountString, cur_val)
        pin_sec, tier = calc_super_pin_duration(amount, currency)
    elif c.type == "newSponsor":
        kind = "newSponsor"
        pin_sec = PIN_NEW_MEMBER_SEC

    entry = {
        "id": c.id,
        "source": "yt",
        "author": author,
        "text": raw_text,
        "parts": parts,
        "role": role,
        "badge": badge,
        "bot": is_bot,
        "mention": (not c.author.isChatOwner) and check_owner_mention(raw_text, state.mention_aliases),
        "question": is_question_text(raw_text),
        "pinSec": pin_sec,
        "tier": tier,
        "ts": int(time.time()),
    }
    return entry, kind, amount, currency


def start_streamlabs_listener(state: PlatformState) -> None:
    if not STREAMLABS_SOCKET_TOKEN:
        return
    try:
        import socketio
    except ImportError:
        print("[YT] Streamlabs token set, but python-socketio is not installed; skipping alerts.")
        return

    sio = socketio.Client(reconnection=True)

    @sio.on("event")
    def on_event(data):
        etype = str(data.get("type") or "alert").lower()
        for msg in data.get("message") or []:
            name = msg.get("name") or msg.get("from") or "Viewer"
            raw_amt = msg.get("formatted_amount") or msg.get("amount") or ""
            body = str(msg.get("message") or "")
            badge = f"{etype.upper()}{' ' + str(raw_amt) if raw_amt else ''}"

            pin_sec = PIN_ALERT_SEC
            tier = 0
            if etype in ("donation", "superchat", "tip") and raw_amt:
                amt, cur = parse_amount(raw_amt, str(msg.get("currency") or ""))
                if amt > 0:
                    pin_sec, tier = calc_super_pin_duration(amt, cur)

            entry = {
                "id": f"sl-{time.time_ns()}",
                "source": "yt",
                "author": name,
                "text": body or badge,
                "parts": [body or badge],
                "role": "alert",
                "badge": badge,
                "bot": False,
                "mention": False,
                "question": False,
                "pinSec": pin_sec,
                "tier": tier,
                "ts": int(time.time()),
            }
            with state.lock:
                state.record_stat(name, "alert")
                state.messages.append(entry)
                del state.messages[:-MAX_MESSAGES]
            state.push_state(f"SL {badge}: {name}")

    def run():
        try:
            sio.connect(
                f"https://sockets.streamlabs.com?token={STREAMLABS_SOCKET_TOKEN}",
                transports=["websocket"],
            )
            sio.wait()
        except Exception as e:
            print("[YT] Streamlabs socket error:", e)

    threading.Thread(target=run, daemon=True, name="streamlabs").start()


def start_yt_live_watcher(
    vid_holder: dict,
    reconnect_event: threading.Event,
    ended_event: threading.Event,
    stop_event: threading.Event,
) -> None:
    """Flag reconnect_event when YouTube reports broadcast ended (grace loop decides final end)."""
    def watch():
        watch_session = requests.Session()
        saw_live = False
        not_live_streak = 0
        last_vid = ""
        while not ended_event.is_set() and not stop_event.is_set():
            vid = vid_holder["vid"]
            if vid != last_vid:
                last_vid = vid
                saw_live = False
                not_live_streak = 0
            try:
                html = watch_session.get(
                    f"https://www.youtube.com/watch?v={vid}",
                    headers={"User-Agent": "Mozilla/5.0"},
                    timeout=8,
                ).text
                if '"isLiveNow":true' in html or '"isLive":true' in html:
                    saw_live = True
                    not_live_streak = 0
                    reconnect_event.clear()
                elif '"isLiveNow":false' in html and saw_live:
                    not_live_streak += 1
                    if not_live_streak >= 2:
                        print("[YT] Broadcast appears offline — entering reconnect grace window.")
                        reconnect_event.set()
            except Exception:
                pass
            ended_event.wait(YT_LIVE_POLL_INTERVAL_SEC)

    threading.Thread(target=watch, daemon=True, name="yt-watcher").start()


def wait_for_yt_reconnect(http: requests.Session, vid_holder: dict, yt_arg: str, stop_event: threading.Event) -> str:
    """
    Poll for up to STREAM_END_GRACE_SEC after a drop/disconnect.
    Checks both the current video ID and the channel's /live URL (in case OBS started a new broadcast).
    Returns the resumed video ID, or "" if the grace window expired.
    """
    deadline = time.time() + STREAM_END_GRACE_SEC
    current_vid = vid_holder["vid"]
    live_url = resolve_yt_channel_live_url(yt_arg) if (yt_arg and not extract_yt_video_id(yt_arg)) else resolve_yt_channel_live_url(YT_CHANNEL_HANDLE)

    attempt = 0
    while time.time() < deadline and not stop_event.is_set():
        attempt += 1
        remaining = max(0, int(deadline - time.time()))
        if is_yt_stream_live(http, current_vid) is True:
            print(f"[YT] Stream {current_vid} is back live!")
            return current_vid
        if live_url:
            found = find_yt_live_video(http, live_url)
            if found:
                if found != current_vid:
                    print(f"[YT] Detected new live stream {found} (was {current_vid}) — resuming session!")
                else:
                    print(f"[YT] Stream {found} is back live!")
                return found
        print(f"[YT] Waiting for stream to resume ({remaining}s left, check #{attempt})...")
        stop_event.wait(min(RECONNECT_WAIT_POLL_SEC, max(1, remaining)))

    return ""


def run_yt_worker(state: PlatformState, stop_event: threading.Event, yt_arg: str = "") -> None:
    vid = discover_yt_video_id(state.http, yt_arg)
    if not vid:
        print("[YT] Channel is offline — skipping YouTube (protects previous recap).")
        return

    state.target_id = vid
    state.channel_name = (
        fetch_yt_channel_name(state.http, vid)
        or clean_yt_handle_label(yt_arg)
        or clean_yt_handle_label(YT_CHANNEL_HANDLE)
        or vid
    )
    state.started = True
    state.push_state("clean canvas")

    vid_holder = {"vid": vid}
    reconnect_event = threading.Event()
    ended_event = threading.Event()
    start_streamlabs_listener(state)
    start_yt_live_watcher(vid_holder, reconnect_event, ended_event, stop_event)
    start_heartbeat(state, ended_event)
    print(f"[YT] Listening to {state.channel_name} ({vid})...")

    try:
        while not ended_event.is_set() and not stop_event.is_set():
            vid = vid_holder["vid"]
            # http2=False avoids occasional pytchat stalls on Windows/httpx.
            client = httpx.Client(http2=False, timeout=15.0)
            chat = pytchat.create(video_id=vid, interruptable=False, client=client)
            try:
                if chat.is_alive() and not reconnect_event.is_set():
                    state.set_status("live", "status=live")
                while (
                    chat.is_alive()
                    and not reconnect_event.is_set()
                    and not ended_event.is_set()
                    and not stop_event.is_set()
                ):
                    added = False
                    for c in chat.get().sync_items():
                        if not state.mark_seen(c.id):
                            continue
                        entry, kind, amount, currency = build_yt_entry(c, state)
                        with state.lock:
                            state.record_stat(entry["author"], kind, amount, currency)
                            state.messages.append(entry)
                            del state.messages[:-MAX_MESSAGES]
                        added = True
                    if added:
                        state.push_state(state.messages[-1]["author"])
                    time.sleep(0.25)

                if ended_event.is_set() or stop_event.is_set():
                    break

                if not reconnect_event.is_set():
                    try:
                        chat.raise_for_status()
                    except Exception as e:
                        print(f"[YT] pytchat disconnected ({type(e).__name__}: {e})")
            finally:
                client.close()

            reconnect_event.clear()
            state.set_status("reconnecting", "status=reconnecting")

            resumed_vid = wait_for_yt_reconnect(state.http, vid_holder, yt_arg, stop_event)
            if not resumed_vid or stop_event.is_set():
                if not stop_event.is_set():
                    print(f"[YT] Still offline after {STREAM_END_GRACE_SEC}s — ending session.")
                break

            vid_holder["vid"] = resumed_vid
            state.target_id = resumed_vid
            print(f"[YT] Reconnecting pytchat to {resumed_vid}...")
            stop_event.wait(2)
    except Exception as e:
        print(f"[YT] Worker error: {e}")
    finally:
        ended_event.set()
        state.push_summary()


# =====================================================================
# 5. KICK WORKER — Centrifugo realtime protocol (+ Pusher fallback)
# =====================================================================

def parse_kick_target(raw: str) -> tuple[str, int]:
    """Return (channel_slug, chatroom_id) from channel URL, popout URL, slug, or numeric ID."""
    s = raw.strip()
    if not s:
        return "", 0
    if s.isdigit():
        return "", int(s)
    m = KICK_URL_RE.search(s)
    if m:
        return m.group(1).lower(), 0
    return s.lstrip("@").strip("/").lower(), 0


def kick_request_json(
    http: requests.Session,
    method: str,
    url: str,
    json_body: dict | None = None,
    retries: int = 12,
) -> tuple[int, dict | None]:
    """
    HTTP helper with fast retries.
    kick.com / web.kick.com can intermittently send TCP RST (WinError 10054) in ~100ms
    on new connections; retrying quickly with a shared Session keeps HTTP keep-alive warm.
    """
    for attempt in range(retries + 1):
        try:
            resp = http.request(
                method,
                url,
                headers=KICK_BROWSER_HEADERS,
                json=json_body,
                timeout=8,
            )
            if resp.status_code == 200:
                return 200, resp.json()
            print(f"[KICK] {method} {url} -> HTTP {resp.status_code}: {resp.text[:180]}")
            return resp.status_code, None
        except Exception as e:
            if attempt < retries:
                time.sleep(min(1.5, 0.25 + 0.08 * attempt))
                continue
            print(f"[KICK] {method} {url} error after {retries + 1} attempts: {e}")
    return 0, None


def resolve_kick_channel_info(http: requests.Session, slug: str) -> tuple[int, int, bool | None, str]:
    """Return (channel_id, chatroom_id, is_live, display_name) via Kick's public API."""
    for version in ("v2", "v1"):
        status, data = kick_request_json(http, "GET", f"https://kick.com/api/{version}/channels/{slug}")
        if status == 200 and isinstance(data, dict):
            chan_id = int(data.get("id") or 0)
            chatroom = data.get("chatroom") or {}
            room_id = int(chatroom.get("id") or 0)
            livestream = data.get("livestream")
            is_live = bool(livestream and livestream.get("is_live", True))
            user_info = data.get("user") or {}
            display_name = str(user_info.get("username") or data.get("slug") or slug).strip()
            if room_id or chan_id:
                return chan_id, room_id, is_live, display_name
    return 0, 0, None, slug


def _find_first_str(obj, predicate) -> str:
    if isinstance(obj, str):
        return obj if predicate(obj) else ""
    if isinstance(obj, dict):
        for v in obj.values():
            found = _find_first_str(v, predicate)
            if found:
                return found
    elif isinstance(obj, list):
        for v in obj:
            found = _find_first_str(v, predicate)
            if found:
                return found
    return ""


def _find_token(obj) -> str:
    if isinstance(obj, dict):
        tok = obj.get("token") or obj.get("access_token")
        if isinstance(tok, str) and len(tok) > 10:
            return tok
        for v in obj.values():
            found = _find_token(v)
            if found:
                return found
    elif isinstance(obj, list):
        for v in obj:
            found = _find_token(v)
            if found:
                return found
    return ""


def _extract_ws_channels(obj, room_id: int) -> list[str]:
    found = []
    if isinstance(obj, dict):
        for k, v in obj.items():
            if k in ("channel", "name") and isinstance(v, str) and v.startswith(("chatrooms.", "chatroom_", "channel.", "channel_")):
                found.append(v)
            elif k == "channels" and isinstance(v, list):
                for item in v:
                    if isinstance(item, str) and item:
                        found.append(item)
                    else:
                        found.extend(_extract_ws_channels(item, room_id))
            else:
                found.extend(_extract_ws_channels(v, room_id))
    elif isinstance(obj, list):
        for v in obj:
            found.extend(_extract_ws_channels(v, room_id))

    if not found and room_id:
        return [f"chatrooms.{room_id}.v2"]
    deduped = []
    for ch in found:
        if ch not in deduped:
            deduped.append(ch)
    if room_id and f"chatrooms.{room_id}.v2" not in deduped:
        deduped.append(f"chatrooms.{room_id}.v2")
    return deduped


def negotiate_kick_realtime(http: requests.Session, channel_id: int, room_id: int) -> dict:
    """
    2-step Kick Centrifugo handshake:
      1. POST /realtime/channels/{channel_id}/chat/connection -> WebSocket URL
      2. POST /realtime/auth/connection {"client_id": uuid}   -> guest JWT (TTL ~45 min)
    """
    client_id = str(uuid.uuid4())
    ws_url = KICK_DEFAULT_CENTRIFUGO_URL
    token = ""
    channels = [f"chatrooms.{room_id}.v2"] if room_id else []
    provider = "centrifugo"

    if channel_id:
        desc_body = {
            "client": {"id": client_id, "type": "web"},
            "capabilities": {"accepted_providers": [{"provider": "centrifugo"}]},
        }
        status, desc = kick_request_json(
            http,
            "POST",
            f"{KICK_WEB_API}/realtime/channels/{channel_id}/chat/connection",
            json_body=desc_body,
        )
        if status == 200 and desc:
            found_ws = _find_first_str(desc, lambda s: s.startswith(("wss://", "ws://")))
            if found_ws:
                ws_url = found_ws
                if "pusher.com" in found_ws:
                    provider = "pusher"
            token = _find_token(desc)
            channels = _extract_ws_channels(desc, room_id)

    if provider == "centrifugo" and not token:
        status, auth = kick_request_json(
            http,
            "POST",
            f"{KICK_WEB_API}/realtime/auth/connection",
            json_body={"client_id": client_id},
        )
        if status == 200 and auth:
            token = _find_token(auth)

    return {
        "provider": provider,
        "ws_url": ws_url,
        "token": token,
        "channels": channels,
        "client_id": client_id,
    }


def extract_kick_event_from_pub(pub_data) -> tuple[str, dict] | None:
    """Unwrap Centrifugo/Pusher publication data into (event_name, event_dict)."""
    if isinstance(pub_data, str):
        try:
            pub_data = json.loads(pub_data)
        except json.JSONDecodeError:
            return None
    if not isinstance(pub_data, dict):
        return None

    # Standard envelope: {"event": "App\\Events\\ChatMessageEvent", "data": "{...}"}
    if "event" in pub_data and "data" in pub_data:
        ev = str(pub_data.get("event") or "")
        inner = pub_data.get("data")
        if isinstance(inner, str):
            try:
                inner = json.loads(inner)
            except json.JSONDecodeError:
                return None
        if isinstance(inner, dict):
            return ev, inner
        return None

    # Direct raw message payload fallback
    if "content" in pub_data and "sender" in pub_data:
        return "App\\Events\\ChatMessageEvent", pub_data

    if "type" in pub_data and isinstance(pub_data.get("payload"), dict):
        t = str(pub_data["type"])
        if "ChatMessage" in t or t == "message":
            return "App\\Events\\ChatMessageEvent", pub_data["payload"]
        return t, pub_data["payload"]

    return None


def build_kick_parts(content: str) -> list:
    """Convert Kick [emote:ID:NAME] tokens into inline emote image dicts."""
    if not content:
        return []
    parts = []
    pos = 0
    for m in KICK_EMOTE_RE.finditer(content):
        if m.start() > pos:
            parts.append(content[pos:m.start()])
        emote_id, emote_name = m.group(1), m.group(2)
        parts.append({
            "img": f"https://files.kick.com/emotes/{emote_id}/fullsize",
            "alt": emote_name,
        })
        pos = m.end()
    if pos < len(content):
        parts.append(content[pos:])
    return parts if parts else [content]


def strip_kick_emotes(content: str) -> str:
    return KICK_EMOTE_RE.sub(lambda m: f":{m.group(2)}:", content or "")


def kick_role_from_badges(badges: list[dict]) -> tuple[str, bool]:
    types = {str(b.get("type") or "").lower() for b in (badges or [])}
    is_bot_badge = "bot" in types
    if "broadcaster" in types:
        return "owner", is_bot_badge
    if "moderator" in types:
        return "mod", is_bot_badge
    if "subscriber" in types or "founder" in types or "og" in types or "vip" in types:
        return "member", is_bot_badge
    return "", is_bot_badge


def parse_kick_event(event_name: str, data: dict, aliases: set[str]) -> tuple[dict, str] | None:
    """Map Kick event types into the normalized widget entry format."""
    if event_name == "App\\Events\\ChatMessageEvent":
        msg_id = str(data.get("id") or f"kick-{time.time_ns()}")
        sender = data.get("sender") or {}
        author = str(sender.get("username") or sender.get("slug") or "Viewer")
        identity = sender.get("identity") or {}
        role, is_bot_badge = kick_role_from_badges(identity.get("badges") or [])
        content = str(data.get("content") or "")
        plain_text = strip_kick_emotes(content)

        return {
            "id": f"kick-{msg_id}",
            "source": "kick",
            "author": author,
            "text": plain_text,
            "parts": build_kick_parts(content),
            "role": role,
            "badge": "",
            "bot": is_bot_badge or is_bot_author(author),
            "mention": role != "owner" and check_owner_mention(plain_text, aliases),
            "question": is_question_text(plain_text),
            "pinSec": 0,
            "tier": 0,
            "ts": int(time.time()),
        }, "chat"

    if event_name == "App\\Events\\SubscriptionEvent":
        author = str(data.get("username") or "Viewer")
        months = int(data.get("months") or 1)
        badge = f"RESUB {months}m" if months > 1 else "NEW SUB"
        text = f"Subscribed for {months} month{'s' if months != 1 else ''}!"
        return {
            "id": f"kick-sub-{time.time_ns()}",
            "source": "kick",
            "author": author,
            "text": text,
            "parts": [text],
            "role": "newSponsor",
            "badge": badge,
            "bot": False,
            "mention": False,
            "question": False,
            "pinSec": PIN_NEW_MEMBER_SEC,
            "tier": 0,
            "ts": int(time.time()),
        }, "newSponsor"

    if event_name == "App\\Events\\GiftedSubscriptionsEvent":
        author = str(data.get("gifter_username") or "Anonymous")
        gifted = data.get("gifted_usernames") or []
        cnt = max(1, len(gifted))
        pin_sec, tier = calc_gift_pin_duration(cnt)
        text = f"Gifted {cnt} subscription{'s' if cnt != 1 else ''}!"
        return {
            "id": f"kick-gift-{time.time_ns()}",
            "source": "kick",
            "author": author,
            "text": text,
            "parts": [text],
            "role": "paid",
            "badge": f"GIFT x{cnt}",
            "bot": False,
            "mention": False,
            "question": False,
            "pinSec": pin_sec,
            "tier": tier,
            "ts": int(time.time()),
        }, "paid"

    if event_name == "App\\Events\\StreamHostEvent":
        author = str(data.get("host_username") or "Channel")
        viewers = int(data.get("number_viewers") or 0)
        text = f"Hosted with {viewers} viewer{'s' if viewers != 1 else ''}!"
        return {
            "id": f"kick-host-{time.time_ns()}",
            "source": "kick",
            "author": author,
            "text": text,
            "parts": [text],
            "role": "alert",
            "badge": f"HOST {viewers}" if viewers else "HOST",
            "bot": False,
            "mention": False,
            "question": False,
            "pinSec": PIN_ALERT_SEC,
            "tier": 0,
            "ts": int(time.time()),
        }, "alert"

    if event_name == "App\\Events\\KicksGifted":
        sender = data.get("sender") or {}
        author = str(sender.get("username") or data.get("username") or "Viewer")
        gift = data.get("gift") or {}
        amount = int(gift.get("amount") or data.get("amount") or 0)
        gift_name = str(gift.get("name") or "Kicks")
        pin_sec, tier = calc_gift_pin_duration(max(1, amount // 100))
        text = str(data.get("message") or f"Sent {gift_name}!")
        return {
            "id": f"kick-kicks-{time.time_ns()}",
            "source": "kick",
            "author": author,
            "text": text,
            "parts": build_kick_parts(text),
            "role": "paid",
            "badge": f"{amount} KICKS" if amount else "KICKS",
            "bot": False,
            "mention": False,
            "question": False,
            "pinSec": pin_sec,
            "tier": tier,
            "ts": int(time.time()),
        }, "paid"

    return None


def start_kick_live_watcher(
    slug: str,
    state: PlatformState,
    ws_holder: dict,
    ended_event: threading.Event,
    stop_event: threading.Event,
) -> None:
    """
    Poll Kick channel live status during an active session.
    Brief drops switch status to 'reconnecting' for up to STREAM_END_GRACE_SEC
    before finalizing the session recap and closing the socket.
    """
    if not slug:
        return

    def watch():
        watch_http = requests.Session()
        offline_since = None
        while not ended_event.is_set() and not stop_event.is_set():
            wait_sec = RECONNECT_WAIT_POLL_SEC if offline_since is not None else KICK_LIVE_POLL_INTERVAL_SEC
            if ended_event.wait(wait_sec) or stop_event.is_set():
                return

            _, _, is_live, _ = resolve_kick_channel_info(watch_http, slug)
            if is_live is True:
                if offline_since is not None:
                    print(f"[KICK] '{slug}' is back live — resuming session!")
                    offline_since = None
                    state.set_status("live", "status=live")
            elif is_live is False:
                if offline_since is None:
                    offline_since = time.time()
                    print(f"[KICK] '{slug}' appears offline — waiting up to {STREAM_END_GRACE_SEC}s for reconnect...")
                    state.set_status("reconnecting", "status=reconnecting")
                else:
                    elapsed_off = time.time() - offline_since
                    remaining = max(0, int(STREAM_END_GRACE_SEC - elapsed_off))
                    if elapsed_off >= STREAM_END_GRACE_SEC:
                        print(f"[KICK] Still offline after {STREAM_END_GRACE_SEC}s — ending session.")
                        ended_event.set()
                        ws = ws_holder["ws"]
                        if ws:
                            try:
                                ws.close()
                            except Exception:
                                pass
                        return
                    print(f"[KICK] Waiting for stream to resume ({remaining}s left)...")
            # If is_live is None (transient 10054/network glitch), leave session running untouched.

    threading.Thread(target=watch, daemon=True, name="kick-watcher").start()


def run_kick_worker(state: PlatformState, stop_event: threading.Event, kick_arg: str = "") -> None:
    raw_target = kick_arg or KICK_CHANNEL
    slug, parsed_id = parse_kick_target(raw_target)
    room_id = parsed_id or int(KICK_CHATROOM_ID or 0)
    channel_id = int(KICK_CHANNEL_ID or 0)

    if slug:
        state.mention_aliases.add(slug)

    display_name = slug
    is_live_now = None
    need_lookup = slug and (not room_id or not channel_id or KICK_REQUIRE_LIVE)
    if need_lookup:
        print(f"[KICK] Checking channel/live status for '{slug}'...")
        found_chan_id, found_room_id, is_live_now, found_name = resolve_kick_channel_info(state.http, slug)
        if not channel_id:
            channel_id = found_chan_id
        if not room_id:
            room_id = found_room_id
        if found_name:
            display_name = found_name

    # Protect previous recap on accidental run when Kick is offline.
    if slug and KICK_REQUIRE_LIVE and is_live_now is not True:
        reason = "offline" if is_live_now is False else "status unconfirmed"
        print(f"[KICK] '{slug}' is {reason} — skipping Kick (protects previous recap).")
        return

    if not room_id and not channel_id:
        print(
            "[KICK] Could not resolve chatroom ID — skipping Kick.\n"
            "       Set KICK_CHATROOM_ID (and KICK_CHANNEL_ID) at the top of this file "
            "or pass --kick <chatroom_id>."
        )
        return

    state.target_id = slug or f"room:{room_id}"
    state.channel_name = display_name or state.target_id
    state.started = True
    state.push_state("clean canvas")

    ended_event = threading.Event()
    ws_holder = {"ws": None}
    start_heartbeat(state, ended_event)
    start_kick_live_watcher(slug, state, ws_holder, ended_event, stop_event)
    print(f"[KICK] Listening to {state.channel_name} (channel={channel_id}, room={room_id})...")

    def emit_event(event_name: str, data: dict):
        parsed = parse_kick_event(event_name, data, state.mention_aliases)
        if not parsed:
            return
        entry, kind = parsed
        if not state.mark_seen(entry["id"]):
            return
        with state.lock:
            state.record_stat(entry["author"], kind)
            state.messages.append(entry)
            del state.messages[:-MAX_MESSAGES]
        state.push_state(entry["author"])

    def close_watcher():
        stop_event.wait()
        ws = ws_holder["ws"]
        if ws:
            try:
                ws.close()
            except Exception:
                pass

    threading.Thread(target=close_watcher, daemon=True, name="kick-closer").start()

    try:
        while not stop_event.is_set() and not ended_event.is_set():
            rt = negotiate_kick_realtime(state.http, channel_id, room_id)
            provider = rt["provider"]
            ws_url = rt["ws_url"]
            token = rt["token"]
            channels = rt["channels"] or ([f"chatrooms.{room_id}.v2"] if room_id else [])

            if provider == "centrifugo" and not token:
                print("[KICK] Could not obtain Centrifugo token from web.kick.com; retrying in 5s...")
                state.set_status("reconnecting", "status=reconnecting")
                stop_event.wait(5)
                continue

            cmd_id = {"n": 1}

            def next_id() -> int:
                v = cmd_id["n"]
                cmd_id["n"] += 1
                return v

            def schedule_refresh(ws_ref, info):
                """Refresh Centrifugo JWT 2 min before expiry (reschedules recursively for long streams)."""
                if not (isinstance(info, dict) and info.get("expires") and info.get("ttl")):
                    return
                wait_sec = max(60, int(info["ttl"]) - 120)
                client_uid = rt["client_id"]

                def refresh_task():
                    if stop_event.wait(wait_sec) or ws_holder["ws"] is not ws_ref:
                        return
                    st_code, auth_resp = kick_request_json(
                        state.http,
                        "POST",
                        f"{KICK_WEB_API}/realtime/auth/connection",
                        json_body={"client_id": client_uid},
                    )
                    new_tok = _find_token(auth_resp) if (st_code == 200 and auth_resp) else ""
                    if new_tok and ws_holder["ws"] is ws_ref:
                        try:
                            ws_ref.send(json.dumps({"id": next_id(), "refresh": {"token": new_tok}}))
                            print("[KICK] Refreshed Centrifugo session token.")
                            return
                        except Exception:
                            pass
                    # Fallback: close socket so outer loop reconnects with a fresh token.
                    if ws_holder["ws"] is ws_ref:
                        try:
                            ws_ref.close()
                        except Exception:
                            pass

                threading.Thread(target=refresh_task, daemon=True, name="kick-refresh").start()

            def on_open(ws):
                if provider == "pusher":
                    for ch in channels:
                        ws.send(json.dumps({"event": "pusher:subscribe", "data": {"auth": "", "channel": ch}}))
                    print(f"[KICK] Subscribed via Pusher to {', '.join(channels)}...")
                else:
                    ws.send(json.dumps({"id": next_id(), "connect": {"token": token}}))
                    print(f"[KICK] Authenticating with Centrifugo ({ws_url})...")

            def handle_centrifugo_frame(ws, frame: dict):
                # Centrifugo heartbeat: empty JSON object {} must be echoed back as {}.
                if not frame:
                    try:
                        ws.send("{}")
                    except Exception:
                        pass
                    return

                if "error" in frame:
                    print(f"[KICK] Centrifugo error: {frame['error']}")
                    return

                if "connect" in frame:
                    schedule_refresh(ws, frame.get("connect"))
                    for ch in channels:
                        ws.send(json.dumps({"id": next_id(), "subscribe": {"channel": ch}}))
                    print(f"[KICK] Connected — subscribing to {', '.join(channels)}...")
                    return

                if "refresh" in frame:
                    schedule_refresh(ws, frame.get("refresh"))
                    return

                if "subscribe" in frame:
                    state.set_status("live", f"status=live (room {room_id})")
                    return

                push = frame.get("push")
                pub = push.get("pub") if isinstance(push, dict) else frame.get("pub")
                if isinstance(pub, dict) and "data" in pub:
                    unwrapped = extract_kick_event_from_pub(pub["data"])
                    if unwrapped:
                        emit_event(*unwrapped)

            def handle_pusher_frame(ws, envelope: dict):
                event_name = envelope.get("event") or ""
                if event_name == "pusher:ping":
                    try:
                        ws.send(json.dumps({"event": "pusher:pong", "data": {}}))
                    except Exception:
                        pass
                    return
                if event_name == "pusher_internal:subscription_succeeded":
                    state.set_status("live", f"status=live (room {room_id})")
                    return
                raw_data = envelope.get("data")
                if isinstance(raw_data, str):
                    try:
                        data = json.loads(raw_data)
                    except json.JSONDecodeError:
                        return
                elif isinstance(raw_data, dict):
                    data = raw_data
                else:
                    return
                emit_event(event_name, data)

            def on_message(ws, raw_msg: str):
                # Centrifugo may batch multiple newline-delimited JSON objects per WS frame.
                for line in raw_msg.splitlines():
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        obj = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if not isinstance(obj, dict):
                        continue
                    if provider == "pusher":
                        handle_pusher_frame(ws, obj)
                    else:
                        handle_centrifugo_frame(ws, obj)

            def on_error(ws, error):
                if not stop_event.is_set():
                    print("[KICK] WebSocket error:", error)

            def on_close(ws, close_status_code, close_msg):
                if not stop_event.is_set():
                    print(f"[KICK] WebSocket closed ({close_status_code}: {close_msg}).")

            ws = websocket.WebSocketApp(
                ws_url,
                header=[
                    "Origin: https://kick.com",
                    f"User-Agent: {KICK_BROWSER_HEADERS['User-Agent']}",
                ],
                on_open=on_open,
                on_message=on_message,
                on_error=on_error,
                on_close=on_close,
            )
            ws_holder["ws"] = ws
            ws.run_forever(ping_interval=0)
            if stop_event.is_set() or ended_event.is_set():
                break
            state.set_status("reconnecting", "status=reconnecting")
            stop_event.wait(KICK_RECONNECT_DELAY_SEC)
    except Exception as e:
        print(f"[KICK] Worker error: {e}")
    finally:
        ended_event.set()
        state.push_summary()


# =====================================================================
# 6. ENTRY POINT — CLI overrides & graceful Ctrl+C / SIGTERM shutdown
# =====================================================================

def main() -> None:
    parser = argparse.ArgumentParser(description="Combined YouTube + Kick Live Chat bridge for Phonebox (v1.0).")
    parser.add_argument("--yt", default="", help="YouTube video ID, URL, or @channel override")
    parser.add_argument("--kick", default="", help="Kick channel URL, popout chat URL, slug, or chatroom ID override")
    parser.add_argument("--no-yt", action="store_true", help="Disable YouTube listener")
    parser.add_argument("--no-kick", action="store_true", help="Disable Kick listener")
    args = parser.parse_args()

    use_yt = ENABLE_YT and not args.no_yt
    use_kick = ENABLE_KICK and not args.no_kick
    if not use_yt and not use_kick:
        print("Both YouTube and Kick are disabled.")
        raise SystemExit(1)

    stop_event = threading.Event()

    def handle_stop(*_):
        if not stop_event.is_set():
            print("\nStopping all chat bridges...")
            stop_event.set()

    signal.signal(signal.SIGINT, handle_stop)
    signal.signal(signal.SIGTERM, handle_stop)

    threads: list[threading.Thread] = []
    states: list[PlatformState] = []

    if use_yt:
        yt_state = PlatformState("yt", PHONEBOX_YT_URL, YT_HISTORY_LOG, id_field="videoId")
        states.append(yt_state)
        threads.append(threading.Thread(target=run_yt_worker, args=(yt_state, stop_event, args.yt), name="yt-worker"))

    if use_kick:
        kick_state = PlatformState("kick", PHONEBOX_KICK_URL, KICK_HISTORY_LOG, id_field="channel")
        states.append(kick_state)
        threads.append(threading.Thread(target=run_kick_worker, args=(kick_state, stop_event, args.kick), name="kick-worker"))

    for t in threads:
        t.start()

    try:
        while any(t.is_alive() for t in threads):
            time.sleep(0.25)
    except KeyboardInterrupt:
        handle_stop()
    finally:
        stop_event.set()
        for t in threads:
            t.join(timeout=6)
        if not any(s.started for s in states):
            print("Neither channel is live — exiting without touching Phonebox or logs.")
        else:
            print("All chat streams ended.")


if __name__ == "__main__":
    main()
