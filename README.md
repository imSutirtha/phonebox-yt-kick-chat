# PhoneBox YouTube + Kick Live Chat Addon

A lightweight community addon for [PhoneBox](https://github.com/ersinkoc/phonebox) that merges **YouTube Live Chat**, **Kick Live Chat**, and optional **Streamlabs alerts** into one glassmorphic PhoneBox custom widget — with inline emojis/emotes, dynamic pinned Super Chats/subs, reconnect grace handling, and an end-of-stream recap screen.

Uses PhoneBox's existing local push API (`/api/push/ytchat`, `/api/push/kickchat`) and `window.phonebox.on('push', ...)` — no changes or recompilation required.

<p align="center">
  <img src="assets/stream_chat_logo.svg" alt="YouTube and Kick Live Chat Logo" width="96" />
</p>

## Features

- **Unified live feed** — YouTube (`YT`) and Kick (`KICK`) messages merged in real time with platform badges and dual status dots.
- **Crisp emojis & emotes** — Renders YouTube standard/custom emojis, Super Stickers, and Kick `[emote:id:name]` images inline.
- **Live activity header** — Shows connection state (`CONNECTING`, `LIVE CHAT`, `RECONNECTING`, `STREAM ENDED`), total messages, and rolling `msgs/min` (kept fresh with silent 15s heartbeats).
- **Dynamic pinned banner** — Pins new Members/Subs/Hosts/Alerts (`30s`) and Super Chats/Gifts (`20s` base + `10s` per increasing amount tier) with a live countdown bar, tap-to-dismiss, and `+N` queue counter.
- **Streamer-friendly highlights**:
  - Amber left border: Super Chat / Super Sticker / Gift
  - Emerald green left border: New Member / Sub
  - Teal left border: Streamlabs Alert / Kick Host
  - Purple left border: `@mention` of the channel owner
  - Sky-blue left border: Viewer question (`?`, ignores URL query params)
  - Violet `BOT` pill for known bots (message text stays full brightness)
- **Touch-friendly scroll pause** — Auto-scrolls only near the bottom; scrolling up shows a tappable `↓ N new` button.
- **Accidental-tap protection** — If neither channel is live on startup, exits cleanly without clearing your previous recap or logging an empty session.
- **Mid-stream reconnect grace window** — Holds the session in `RECONNECTING` for up to 3 minutes (`STREAM_END_GRACE_SEC = 180`) on drops or OBS restarts, and even detects when YouTube resumes under a new video ID.
- **End-of-stream recap** — `ALL` / `YT` / `KICK` tabs, channel names + stream date, dual-line activity sparkline, revenue/event pills, and **Top 10** chatters. Also saves JSONL session logs to `./logs`.

> **Note:** This addon uses **unofficial** YouTube (`pytchat`) and Kick (`web.kick.com` Centrifugo) endpoints. Platform changes may require updates in the future.

---

## Requirements

- [PhoneBox](https://github.com/ersinkoc/phonebox) desktop agent running locally (default `http://127.0.0.1:8765`)
- Python 3.10+

Install Python dependencies:

```bash
pip install -r requirements.txt
```

Optional (only if you use Streamlabs alerts):

```bash
pip install "python-socketio[client]"
```

---

## Setup (Step by Step)

### 1. Add the Custom Widget in PhoneBox
1. Open the PhoneBox layout editor.
2. Add a **Custom HTML** widget where you want the live chat panel.
3. Paste the entire contents of [`stream_chat_widget.html`](stream_chat_widget.html) into the widget.

### 2. Run the Python Bridge
You can configure your channels using **CLI flags**, **environment variables** (see [`config.example.env`](config.example.env)), or by editing Section 1 of [`stream_chat_bridge.py`](stream_chat_bridge.py).

**Quick run with CLI flags:**
```bash
python stream_chat_bridge.py --yt @YourYouTubeHandle --kick https://kick.com/yourkickchannel
```

**Kick popout URL also works:**
```bash
python stream_chat_bridge.py --yt @YourYouTubeHandle --kick https://kick.com/popout/yourkickchannel/chat
```

**Single platform:**
```bash
python stream_chat_bridge.py --yt @YourYouTubeHandle --no-kick
python stream_chat_bridge.py --kick yourkickchannel --no-yt
```

### 3. (Optional) Add a One-Tap PhoneBox Shortcut Button
1. In PhoneBox, add a **Command / Shortcut** button pointing to:
   ```text
   python C:\path\to\phonebox-yt-kick-chat\stream_chat_bridge.py --yt @YourHandle --kick yourchannel
   ```
2. Upload [`assets/stream_chat_logo.svg`](assets/stream_chat_logo.svg) (or [`assets/stream_chat_logo.png`](assets/stream_chat_logo.png)) as the button icon.

---

## Configuration Reference

All defaults live at the top of [`stream_chat_bridge.py`](stream_chat_bridge.py):

| Env Var / Setting | Default | Description |
| --- | --- | --- |
| `YT_CHANNEL` | `""` | YouTube `@handle`, channel URL, or `UC...` ID |
| `YT_VIDEO_ID` | `""` | Optional fixed video ID (blank = auto-detect `/live`) |
| `KICK_CHANNEL` | `""` | Kick channel URL, `/popout/<slug>/chat`, or slug |
| `KICK_CHANNEL_ID` / `KICK_CHATROOM_ID` | `0` | Optional numeric IDs to skip initial API lookup |
| `KICK_REQUIRE_LIVE` | `True` | Skip Kick on startup when offline (protects recap) |
| `STREAM_END_GRACE_SEC` | `180` | Wait window (s) before ending a dropped stream |
| `TOP_CHATTERS_LIMIT` | `10` | Leaderboard entries in end-of-stream recap |
| `STREAMLABS_SOCKET_TOKEN` | `""` | Optional Streamlabs Socket API token |
| `OWNER_MENTIONS` | `""` | Extra comma-separated mention highlight aliases |
| `PHONEBOX_URL` | `http://127.0.0.1:8765` | PhoneBox desktop agent base URL |
| `CHAT_LOGS_DIR` | `./logs` | Folder for `stream_history.jsonl` / `kick_stream_history.jsonl` |

---

## Visual Tweaks

Inside [`stream_chat_widget.html`](stream_chat_widget.html):
- **Chat text size:** `.msg { font-size: 15px; }`
- **Author text size:** `.author { font-size: 14px; }`
- **Glass opacity:** `.panel { background: linear-gradient(...); }`
- **Scrollback DOM cap:** `const MAX_DOM = 50;`
- **Dedupe history cap:** `const MAX_SEEN = 1000;`

---

## Troubleshooting

- **Kick API `ConnectionResetError (10054)`:** Some ISPs/networks intermittently reset new TCP connections to `kick.com`. The script automatically retries up to 12 times and keeps HTTP keep-alive warm — an occasional retry log on `v2` before `v1` succeeds is harmless.
- **Kick chatroom/channel IDs:** Setting `KICK_CHANNEL_ID` and `KICK_CHATROOM_ID` directly speeds up startup.
- **Offline exit:** If neither channel is live when you launch the script, it exits immediately without overwriting your previous recap on PhoneBox.

## License

MIT — see [`LICENSE`](LICENSE).
