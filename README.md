# Solana Early Trending (`@solearlytrending`) — Signal Filter & Scorer

Zero-leakage empirical analysis + real-time scoring bot built from **2,400 Telegram messages (944 Entry Signals, 533 linked price alerts)** spanning `2026-12-21` -> `2026-12-27`.

## Files
- `fetch_history.mjs` — Pulls historical messages directly from `https://t.me/s/solearlytrending` (no OTP login needed).
- `parse_and_analyze.mjs` — Extracts every exact call-time field + links `is up X` price alerts back to their Entry Signal (`data/parsed_signals.csv` & `.json`).
- `discover_patterns.mjs` — Quant analysis (correlations, quantile buckets, UTC sessions, Train/Test rule search).
- `scorer.mjs` — Shared `0–100` scoring engine (`HIGH` / `WATCH` / `NEUTRAL` / `SKIP`).
- `validate_scorer.mjs` — Out-of-sample validation on unseen future data (`Dec 25 -> Dec 27`).
- `live_watcher.mjs` — Live poller + scorer + forward `DexScreener` snapshot logger (`data/live_signals.jsonl`).

## Run Commands
```powershell
# Re-validate scorer on historical data
node d:\BINANCE\validate_scorer.mjs

# Test live watcher once
node d:\BINANCE\live_watcher.mjs --once

# Run live watcher continuously (polls every 15s)
node d:\BINANCE\live_watcher.mjs
```

## Optional Telegram Bot Alerts
To receive `HIGH` (Score >= 75) alerts on your own Telegram, add these 2 lines to `d:\BINANCE\.env`:
```env
ALERT_BOT_TOKEN=your_botfather_token
ALERT_CHAT_ID=your_telegram_chat_id
```

## Important Disclaimer
- Channel alerts are **lower-bound outcomes** starting at `2.0X`; actual live trades face **slippage, priority fees, fast wicks, and rug pulls**.
- Always **paper-trade first** and never risk money you can't afford to lose.
