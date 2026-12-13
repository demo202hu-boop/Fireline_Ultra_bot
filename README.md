# Fireline QuickScan — Standalone Python Telegram Bot

Direct 1:1 conversion of the TypeScript version in `fireline.zip` — same logic, only the transport changed from web UI to Telegram.

| Zip (TypeScript) | This Python version |
|---|---|
| `scan.ts` — probe, full read, `findMatches` | `main.py` — same functions, same order, same messages |
| `MAX_MATCHES = 75` | `MAX_MATCHES = 75` |
| Workers default 12, max 24 | Workers default 12, max 24 — `/workers 12` |
| Timeout default 75s, max 180s, min 20s, probe = min(timeout, 20) | Same — `/timeout 75` |
| Days default 2, clamped 1–30 | Same — `/days 2` |
| Search default `bigbasketeer` | Same default in Settings |
| Preview 160 chars, same timestamp keys | Same |
| Statuses: scanning / loading / found / empty / protected / slow / dead / error | Same, same labels |
| Slow = never dead. 401/403 = protected. 404 = dead. Network fail = dead. | Same `classifyError()` |
| SSE stream: start / result / heartbeat (2s) / complete | Telegram progress edits, heartbeat every 2s |
| Web tabs: Recent / All matches / Issues | Telegram buttons after a scan: Last N days / All matches / Issues |
| Export JSON: `{search, recencyDays, scannedAt, results}` | Same format in `/export` |
| Targets textarea in the web UI | `targets.txt` (one per line) + `/add` in Telegram |

## The one thing NOT copied

The zip's `app.js` had a preloaded list of 103 Firebase URLs (`DEFAULT_TARGETS`). Those belong to other projects, so they are **not** in this bot. The bot ships with an empty list.

Add your own databases in either of these ways — same format as the old textarea:
1. In Telegram: `/add https://my-project-default-rtdb.firebaseio.com`
2. Or paste them (one per line) into `targets.txt` before deploying

Only scan databases you own or are authorised to read. Read-only: only Firebase `GET` requests, no writes.

## Railway safety note

`scan.ts` had no size cap on a full read. On Railway free (512 MB RAM) one huge uncapped payload can crash the process, so this version has one extra limit only: `MAX_BYTES_MB` (default 25). A read over that is reported as **slow** — the same status and message as a timeout in the original — not dead. Normal databases are far below this. If Railway restarts, lower workers with `/workers 6`.

## Telegram UI

```
/start    — menu
/scan <term>          — e.g. /scan bigbasket
/add <firebase-url>   — add one of YOUR databases
/list                 — show your databases
/remove <number>      — remove one
/clear                — remove all
/settings             — workers / timeout / days / search term
/days 7               — recency window (1–30)
/workers 12           — workers (1–24)
/timeout 75           — max read time in seconds (20–180)
/export               — download last scan as JSON
/stop                 — stop a running scan
/help                 — all commands
```

After a scan, tap **Last N days / All matches / Issues** to switch views, exactly like the web tabs.

## Run locally (step by step)

1. Install Python 3.12 (python.org, tick "Add to PATH" on Windows).
2. In this folder:
   ```bash
   pip install -r requirements.txt
   cp .env.example .env
   ```
   On Windows, use `copy .env.example .env`.
3. Put your bot token in `.env` after `BOT_TOKEN=` (from **@BotFather** → `/newbot`).
4. Put your Telegram user ID after `OWNER_ID=` (from **@userinfobot**).
5. Add your Firebase URLs to `targets.txt`, or add them later with `/add`.
6. Run it:
   ```bash
   python main.py
   ```
7. In Telegram, open your bot, send `/start`, then `/scan`.

## Deploy on Railway free (step by step)

1. Push this folder to GitHub (new repo). **Do NOT push `.env`** — it is in `.gitignore`.
2. Railway → **New Project → Deploy from GitHub repo** → pick your repo.
3. Railway detects Python and runs `python main.py` (from `railway.json`).
4. Service → **Variables** → add `BOT_TOKEN` and `OWNER_ID`. Leave `PORT` alone.
5. **Deploy**. Open your bot in Telegram → `/start`.

No webhook, no domain, no database to set up. Polling + a tiny `/healthz` server on `$PORT`.

## Files

```text
main.py               — whole bot + scanner (same logic as scan.ts) + /healthz
requirements.txt      — python-telegram-bot + aiohttp only
railway.json          — Railway start command
Procfile              — worker: python main.py
runtime.txt           — python-3.12.3
.env.example          — copy to .env, never commit the real one
targets.txt           — your own Firebase URLs, one per line (empty by default)
data/targets.json     — your saved DBs (created by the bot, git-ignored)
data/settings.json    — workers / timeout / days (created by the bot)
data/last_scan.json   — last scan export (created by the bot, git-ignored)
```
