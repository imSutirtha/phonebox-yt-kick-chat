<div align="center">

<img src="assets/stream_chat_logo.svg" alt="PhoneBox YouTube + Kick Live Chat Logo" width="108" />

# PhoneBox · YouTube + Kick Live Chat

**A sleek, local-first multi-stream chat widget & Python bridge for [PhoneBox](https://github.com/ersinkoc/phonebox).**

Merge **YouTube Live Chat**, **Kick Live Chat**, and optional **Streamlabs alerts** into one glassmorphic panel — complete with inline emojis & emotes, dynamic pinned Super Chats, reconnect grace handling, and a tabbed end-of-stream recap.

<p>
  <a href="https://github.com/imSutirtha/phonebox-yt-kick-chat/releases"><img src="https://img.shields.io/badge/version-1.0.0-38bdf8?style=flat-square" alt="Version 1.0.0" /></a>
  <img src="https://img.shields.io/badge/python-3.10%2B-3776AB?style=flat-square&logo=python&logoColor=white" alt="Python 3.10+" />
  <img src="https://img.shields.io/badge/YouTube-FF0000?style=flat-square&logo=youtube&logoColor=white" alt="YouTube" />
  <img src="https://img.shields.io/badge/Kick-53FC18?style=flat-square&logo=kick&logoColor=black" alt="Kick" />
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-a78bfa?style=flat-square" alt="MIT License" /></a>
</p>

<p>
  <a href="#screenshots">Screenshots</a> ·
  <a href="#features">Features</a> ·
  <a href="#quick-start">Quick Start</a> ·
  <a href="#configuration">Configuration</a> ·
  <a href="#how-it-works">How It Works</a> ·
  <a href="#compatibility-data--privacy">Privacy</a> ·
  <a href="#troubleshooting">Troubleshooting</a>
</p>

</div>

---

## Screenshots

<p align="center">
  <img src="assets/live-chat-1.png" alt="PhoneBox dashboard featuring the YouTube + Kick Live Chat widget, purple mention highlight, Kick emotes, scroll pause pill, and custom shortcut button" width="92%" />
  <br/>
  <sub><em>Live merged feed on a PhoneBox tablet panel — featuring custom shortcut logo, purple <code>@mention</code> highlight, inline Kick emotes, and touch-friendly scroll pause (<code>↓ 29 new</code>).</em></sub>
</p>

<p align="center">
  <img src="assets/live-chat-2.png" alt="Merged YouTube and Kick live chat feed highlighting a viewer question in sky blue" width="92%" />
  <br/>
  <sub><em>Real-time YouTube & Kick messages together with sky-blue question highlighting, clean handle formatting, and live <code>msgs · /m</code> header stats.</em></sub>
</p>

### End-of-Stream Recap

When your stream ends, the widget transitions smoothly into an interactive recap screen with **`ALL` / `YT` / `KICK`** tabs, channel names, stream date, activity sparklines, and a **Top 10** leaderboard.

<table>
  <tr>
    <th align="center">Combined (<code>ALL</code>)</th>
    <th align="center">YouTube (<code>YT</code>)</th>
    <th align="center">Kick (<code>KICK</code>)</th>
  </tr>
  <tr>
    <td align="center"><img src="assets/recap-all.png" alt="Combined YouTube and Kick stream recap" width="260" /></td>
    <td align="center"><img src="assets/recap-yt.png" alt="YouTube stream recap" width="260" /></td>
    <td align="center"><img src="assets/recap-kick.png" alt="Kick stream recap" width="260" /></td>
  </tr>
</table>

---

## Features

| Capability | What It Does |
| :--- | :--- |
| **Unified Live Feed** | Merges YouTube (`YT`) and Kick (`KICK`) messages into one feed with crisp platform badges and dual status dots. |
| **Zero Core Changes** | Uses PhoneBox's official local push API (`/api/push/ytchat`, `/api/push/kickchat`) and `window.phonebox.on('push')` — no recompiling required. |
| **Native Emojis & Emotes** | Renders YouTube standard & custom channel emojis, Super Stickers, and Kick `[emote:id:name]` images inline. |
| **Dynamic Pinned Banner** | Pins new Members/Subs/Hosts (`30s`) and Super Chats/Gifts (`20s` base + `10s` per tier) with a live countdown bar, tap-to-dismiss, and `+N` queue counter. |
| **Streamer-First Highlights** | Color-coded left borders for **Super/Gift** (amber), **New Member/Sub** (green), **Alert/Host** (teal), **`@mention`** (purple), and **Questions** (sky blue). Known bots get a violet `BOT` pill without dimming message text. |
| **Live Activity Header** | Tracks `CONNECTING`, `LIVE CHAT`, `RECONNECTING`, and `STREAM ENDED` states with rolling `msgs/min` kept fresh by silent 15s heartbeats. |
| **Touch Scroll Pause** | Auto-scrolls only near the bottom; scrolling up pauses smoothly and reveals a tappable `↓ N new` pill. |
| **Offline-Tap Protection** | If neither channel is live when launched, exits cleanly without clearing your previous recap or logging an empty session. |
| **Reconnect Grace Window** | Holds dropped streams in `RECONNECTING` for up to `180s` (configurable) and resumes seamlessly — even if YouTube OBS restarts into a new video ID. |
| **Session Recap & Logs** | Tabbed `ALL` / `YT` / `KICK` summary with dual-line sparkline, currency-grouped revenue totals, Top 10 chatters, and JSONL history logs in `./logs`. |

---

## Quick Start

### Prerequisites
- **[PhoneBox](https://github.com/ersinkoc/phonebox)** desktop agent running locally (default `http://127.0.0.1:8765`)
- **Python 3.10+**

### 1. Clone & Install

```powershell
git clone https://github.com/imSutirtha/phonebox-yt-kick-chat.git
cd phonebox-yt-kick-chat
pip install -r requirements.txt
```

> Optional — only needed if you set `STREAMLABS_SOCKET_TOKEN`:
> ```powershell
> pip install "python-socketio[client]"
> ```

### 2. Add the Widget to PhoneBox

1. Open the PhoneBox layout editor.
2. Add a **Custom HTML** widget where you want the chat panel.
3. Paste the full contents of [`stream_chat_widget.html`](stream_chat_widget.html) and save.

### 3. Start the Bridge

Pass your channels via CLI flags (or configure defaults in Section 1 of [`stream_chat_bridge.py`](stream_chat_bridge.py) / env vars from [`config.example.env`](config.example.env)):

```powershell
# Both YouTube + Kick
python stream_chat_bridge.py --yt @YourYouTubeHandle --kick https://kick.com/yourkickchannel

# Kick popout chat URL also works
python stream_chat_bridge.py --yt @YourYouTubeHandle --kick https://kick.com/popout/yourkickchannel/chat

# Single platform
python stream_chat_bridge.py --yt @YourYouTubeHandle --no-kick
python stream_chat_bridge.py --kick yourkickchannel --no-yt
```

### 4. *(Optional)* Create a One-Tap Shortcut Button

1. Add a **Command / Shortcut** button in PhoneBox pointing to:
   ```text
   python C:\path\to\phonebox-yt-kick-chat\stream_chat_bridge.py --yt @YourHandle --kick yourchannel
   ```
2. Set the button icon to [`assets/stream_chat_logo.svg`](assets/stream_chat_logo.svg) *(vector, 2.5 KB)* or [`assets/stream_chat_logo.png`](assets/stream_chat_logo.png) *(256×256 transparent PNG, 21 KB)*.

---

## Configuration

All defaults live in the **Configuration** block at the top of [`stream_chat_bridge.py`](stream_chat_bridge.py) and can also be overridden via environment variables:

| Environment Variable | Default | Purpose |
| :--- | :--- | :--- |
| `YT_CHANNEL` | `""` | YouTube `@handle`, channel URL, or `UC...` ID (auto-detects active `/live` broadcast) |
| `YT_VIDEO_ID` | `""` | Optional fixed video ID (blank = automatic `/live` discovery) |
| `KICK_CHANNEL` | `""` | Kick channel URL, `/popout/<slug>/chat` URL, slug, or numeric chatroom ID |
| `KICK_CHANNEL_ID` | `0` | Optional Kick numeric channel ID (skips initial API lookup) |
| `KICK_CHATROOM_ID` | `0` | Optional Kick numeric chatroom ID (skips initial API lookup) |
| `STREAMLABS_SOCKET_TOKEN` | `""` | Optional Streamlabs Socket API token for live donation/follow/sub alerts |
| `OWNER_MENTIONS` | `""` | Extra comma-separated `@mention` aliases (owner names are added automatically) |
| `PHONEBOX_URL` | `http://127.0.0.1:8765` | Base URL of your local PhoneBox desktop agent |
| `CHAT_LOGS_DIR` | `./logs` | Output folder for `stream_history.jsonl` and `kick_stream_history.jsonl` |

In-file tuning constants:

| Constant | Default | Purpose |
| :--- | :--- | :--- |
| `KICK_REQUIRE_LIVE` | `True` | Skip Kick on startup when offline (protects your previous recap) |
| `STREAM_END_GRACE_SEC` | `180` | Wait window (seconds) before finalizing recap after a mid-stream drop |
| `TOP_CHATTERS_LIMIT` | `10` | Number of entries shown in the recap leaderboard |
| `MAX_MESSAGES` | `30` | Rolling snapshot size sent per push update |
| `MAX_SEEN_IDS` | `1000` | Bounded FIFO dedupe history (duplicate message text is intentionally kept) |

<details>
<summary><strong>Dynamic Pinned Banner Durations</strong></summary>

| Event | Duration |
| :--- | :--- |
| New YouTube Member / Kick Sub or Resub | `30s` |
| Streamlabs Alert / Kick Host | `30s` |
| Super Chat / Gift (base tier) | `20s` |
| Each higher amount / gift tier | `+10s` |

Default **INR (`₹`)** cutoffs: `<100` → 20s · `100–199` → 30s · `200–499` → 40s · `500–999` → 50s · `1000–1999` → 60s · `2000–4999` → 70s · `5000+` → 80s.  
Default **USD/EUR/GBP/etc.** cutoffs: `<5` → 20s · `5–9.99` → 30s · `10–19.99` → 40s · `20–49.99` → 50s · `50–99.99` → 60s · `100–199.99` → 70s · `200+` → 80s.  
Higher tiers (`tier >= 4`) automatically receive a stronger amber/orange glow.

</details>

<details>
<summary><strong>Visual Customization (<code>stream_chat_widget.html</code>)</strong></summary>

All visual tokens sit at the top of `stream_chat_widget.html`:
- **Chat message font size:** `.msg { font-size: 15px; }`
- **Author name font size:** `.author { font-size: 14px; }`
- **Glass card opacity:** `.panel { background: linear-gradient(...); }`
- **Visible scrollback cap:** `const MAX_DOM = 50;`
- **Dedupe ring cap:** `const MAX_SEEN = 1000;`

</details>

---

## How It Works

Each platform runs in an isolated worker thread with its own lock, HTTP session, dedupe buffer, and log file — pushing to separate PhoneBox keys so neither platform ever overwrites the other.

```mermaid
flowchart LR
    YT["YouTube Live Chat<br/>(pytchat)"] --> B["stream_chat_bridge.py"]
    SL["Streamlabs Alerts<br/>(optional Socket.IO)"] --> B
    K["Kick Live Chat<br/>(Centrifugo WS)"] --> B
    B -->|"POST /api/push/ytchat"| PB["PhoneBox Agent<br/>127.0.0.1:8765"]
    B -->|"POST /api/push/kickchat"| PB
    B -->|"JSONL summaries"| L["./logs/"]
    PB -->|"window.phonebox.on('push')"| W["stream_chat_widget.html"]
```

---

## Troubleshooting

<details>
<summary><strong>Kick API <code>ConnectionResetError (10054)</code></strong></summary>

Some ISPs intermittently reset new TLS connections to `kick.com`. The bridge automatically retries up to 12 times with a shared `requests.Session` (HTTP keep-alive) — seeing a retry warning on `v2` before `v1` succeeds is normal. Setting `KICK_CHANNEL_ID` and `KICK_CHATROOM_ID` skips the lookup step for faster startup.

</details>

<details>
<summary><strong>Script exits immediately when launched</strong></summary>

By design, if neither YouTube nor Kick is currently live, the script exits cleanly without clearing your previous recap on PhoneBox or logging an empty session. Set `KICK_REQUIRE_LIVE = False` if you explicitly want to monitor Kick's offline chatroom.

</details>

<details>
<summary><strong>Kick protocol note (Centrifugo)</strong></summary>

Kick migrated live chat away from Pusher to **Centrifugo** (`wss://realtime.*.platform.kick.com/connection/websocket`) in October 2026. This bridge negotiates the Centrifugo endpoint and guest JWT automatically via `web.kick.com/api/v1/realtime/*` and refreshes the session token before its ~45-minute TTL expires.

</details>

---

## Compatibility, Data & Privacy

- **Tested with:** PhoneBox Agent **`0.13.0`** on **Windows** (paired Android panel over Wi-Fi).
- **PhoneBox API access:** Only sends `POST` requests to `http://127.0.0.1:8765/api/push/ytchat` and `/api/push/kickchat` (or your custom `PHONEBOX_URL`). Does **not** read or modify `/api/settings` or `/api/state`.
- **What it reads:** Public YouTube Live Chat messages and watch-page live metadata (`ownerChannelName`, `isLiveNow`), public Kick channel/chatroom metadata and live chat events, and (opt-in only) Streamlabs Socket.IO alert events when `STREAMLABS_SOCKET_TOKEN` is set.
- **What it stores:** Only ended-stream summary records (message counts, unique chatters, peak/avg per minute, activity timeline, Top 10 chatters, channel name, video ID, and date) as JSONL files in `./logs/` (`CHAT_LOGS_DIR`). No credentials or full chat transcripts are written to disk.

### Outbound Network Connections

| Host | What Is Sent & Frequency | How to Turn Off |
| :--- | :--- | :--- |
| `www.youtube.com` | Public channel `/live` handle or video ID for broadcast discovery and `isLiveNow` checks (startup + every `10s`), plus `pytchat` live chat polling | `--no-yt` or `ENABLE_YT = False` |
| `kick.com`, `web.kick.com` | Public Kick channel slug to look up channel/chatroom IDs and live status (startup + every `20s`, or `15s` during reconnect grace), and a generated random UUID (`client_id`) to request a Centrifugo WebSocket URL and guest JWT (~every `43 min` refresh) | `--no-kick` or `ENABLE_KICK = False` |
| `realtime.*.platform.kick.com` | Persistent WebSocket subscribing to `chatrooms.<id>.v2` for live Kick chat events | `--no-kick` or `ENABLE_KICK = False` |
| `sockets.streamlabs.com` | Persistent Socket.IO WebSocket that sends your `STREAMLABS_SOCKET_TOKEN` in the connection URL *(opt-in only; disabled by default)* | Leave `STREAMLABS_SOCKET_TOKEN` blank |
| YouTube / Google & Kick image CDNs *(from the paired phone)* | Public inline emoji, Super Sticker, and Kick emote image URLs embedded inside live chat messages (loaded by the WebView when displayed — e.g. `yt3.ggpht.com`, `lh3.googleusercontent.com`, `files.kick.com`) | Remove `<img>` rendering in `renderPartsHtml()` inside `stream_chat_widget.html` |

---

## Disclaimer

This addon uses **unofficial, community-maintained** endpoints for YouTube ([`pytchat`](https://github.com/taizan-hokkx/pytchat)) and Kick (`web.kick.com` Centrifugo). Upstream platform changes may require future updates. This project is an independent community addon and is not affiliated with PhoneBox, YouTube, or Kick.

## License

Released under the [MIT License](LICENSE) · Copyright © 2026 **imSutirtha**.
