import fs from "node:fs";
import http from "node:http";

// Load local .env if present (Render injects env vars directly)
if (fs.existsSync("./.env")) {
  for (const line of fs.readFileSync("./.env", "utf8").split(/\r?\n/)) {
    const m = line.match(/^\s*([A-Z0-9_]+)\s*=\s*(.*)\s*$/);
    if (m && !process.env[m[1]]) process.env[m[1]] = m[2].trim();
  }
}

const PORT = parseInt(process.env.PORT || "3000", 10);
const BOT_TOKEN = process.env.ALERT_BOT_TOKEN || "";
const CHAT_ID = process.env.ALERT_CHAT_ID || "";
const SELF_URL = process.env.RENDER_EXTERNAL_URL || process.env.SELF_URL || "";

// 5-minute scan + Render keep-alive ping
const SCAN_INTERVAL_MS = 5 * 60 * 1000;
const ALERT_COOLDOWN_MS = 2 * 60 * 60 * 1000; // Max 1 signal per coin every 2h
const MAX_HOLD_MS = 8 * 60 * 60 * 1000;       // 8h max hold timeout
const TP_PCT = 2.5;
const SL_PCT = 1.5;
const FEE_PCT = 0.2;                          // 0.1% buy + 0.1% sell Spot fee
const PAPER_SIZE_USD = 25;                    // Simulated $25/trade

// Top 40 liquid non-meme coins (DeFi, Blue-Chips, L1, L2, AI, Infra)
const WATCH_COINS = [
  "ENAUSDT", "ONDOUSDT", "PENDLEUSDT", "UNIUSDT", "RAYUSDT", "JUPUSDT", "AAVEUSDT", "SOLUSDT",
  "BTCUSDT", "ETHUSDT", "BNBUSDT", "XRPUSDT", "ADAUSDT", "AVAXUSDT", "LINKUSDT", "SUIUSDT",
  "ARBUSDT", "OPUSDT", "NEARUSDT", "INJUSDT", "DOTUSDT", "ATOMUSDT", "LTCUSDT", "BCHUSDT",
  "APTUSDT", "SEIUSDT", "TIAUSDT", "RUNEUSDT", "LDOUSDT", "SNXUSDT", "CRVUSDT", "COMPUSDT",
  "GRTUSDT", "RENDERUSDT", "FETUSDT", "FILUSDT", "ICPUSDT", "ALGOUSDT", "TRXUSDT", "XLMUSDT",
];

const stats = {
  mode: "top40-15m-green-bounce-paper-scanner",
  startedAt: new Date().toISOString(),
  lastScanAt: null,
  lastPingAt: null,
  scansDone: 0,
  alertsSent: 0,
  lastSource: null,
  lastError: null,
};

const lastAlertMap = new Map(); // coin -> timestamp ms
const openPaperTrades = new Map(); // coin -> { id, sym, entry, tp, sl, openedAt, rsi, volRatio }
const closedPaperTrades = [];      // recent closed trades (newest first)
let latestScanRows = [];
let nextTradeId = 1;
let tgUpdateOffset = 0;

function escHtml(s) {
  return String(s ?? "").replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
}

function fmtPrice(p) {
  if (typeof p !== "number" || !Number.isFinite(p)) return "?";
  if (p >= 1000) return `$${p.toFixed(0)}`;
  if (p >= 100) return `$${p.toFixed(1)}`;
  if (p >= 1) return `$${p.toFixed(3)}`;
  return `$${p.toFixed(4)}`;
}

// TradingView-exact Wilder's RSI(14)
function calcRSI(closes, period = 14) {
  const out = new Array(closes.length).fill(null);
  if (closes.length < period + 1) return out;
  let g = 0, l = 0;
  for (let i = 1; i <= period; i++) {
    const d = closes[i] - closes[i - 1];
    if (d >= 0) g += d;
    else l -= d;
  }
  let ag = g / period;
  let al = l / period;
  out[period] = al === 0 ? 100 : 100 - 100 / (1 + ag / al);
  for (let i = period + 1; i < closes.length; i++) {
    const d = closes[i] - closes[i - 1];
    ag = (ag * (period - 1) + (d > 0 ? d : 0)) / period;
    al = (al * (period - 1) + (d < 0 ? -d : 0)) / period;
    out[i] = al === 0 ? 100 : 100 - 100 / (1 + ag / al);
  }
  return out;
}

// TradingView-exact EMA
function calcEMA(closes, period) {
  if (closes.length < period) return null;
  const k = 2 / (period + 1);
  let ema = closes.slice(0, period).reduce((a, b) => a + b, 0) / period;
  for (let i = period; i < closes.length; i++) {
    ema = closes[i] * k + ema * (1 - k);
  }
  return ema;
}

async function sendTelegram(text) {
  if (!BOT_TOKEN || !CHAT_ID) return false;
  try {
    const r = await fetch(`https://api.telegram.org/bot${BOT_TOKEN}/sendMessage`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        chat_id: CHAT_ID,
        text,
        parse_mode: "HTML",
        disable_web_page_preview: true,
      }),
      signal: AbortSignal.timeout(8000),
    });
    const d = await r.json();
    if (d.ok) stats.alertsSent++;
    return Boolean(d.ok);
  } catch (e) {
    console.error("TG send err:", e.message);
    return false;
  }
}

// Multi-exchange free 15m candle fetcher: Binance Vision -> Bybit -> OKX
// Returns normalized [[open, high, low, close, volume], ...] oldest -> newest
async function fetch15mKlines(sym) {
  // 1) OKX first if Binance Vision previously blocked, else Binance Vision
  const order = stats.lastSource === "okx" ? ["okx", "bybit", "binance"] : ["binance", "bybit", "okx"];
  for (const src of order) {
    try {
      if (src === "binance") {
        const r = await fetch(`https://data-api.binance.vision/api/v3/klines?symbol=${sym}&interval=15m&limit=100`, {
          signal: AbortSignal.timeout(5000),
        });
        if (r.ok) {
          const rows = await r.json();
          if (Array.isArray(rows) && rows.length >= 40) {
            stats.lastSource = "binance-vision";
            return rows.map((k) => [Number(k[1]), Number(k[2]), Number(k[3]), Number(k[4]), Number(k[5])]);
          }
        }
      } else if (src === "bybit") {
        const r = await fetch(`https://api.bybit.com/v5/market/kline?category=spot&symbol=${sym}&interval=15&limit=100`, {
          signal: AbortSignal.timeout(5000),
        });
        if (r.ok) {
          const d = await r.json();
          const list = d?.result?.list;
          if (Array.isArray(list) && list.length >= 40) {
            stats.lastSource = "bybit";
            return [...list].reverse().map((k) => [Number(k[1]), Number(k[2]), Number(k[3]), Number(k[4]), Number(k[5])]);
          }
        }
      } else if (src === "okx") {
        const base = sym.replace("USDT", "");
        const r = await fetch(`https://www.okx.com/api/v5/market/candles?instId=${base}-USDT&bar=15m&limit=100`, {
          signal: AbortSignal.timeout(5000),
        });
        if (r.ok) {
          const d = await r.json();
          const list = d?.data;
          if (Array.isArray(list) && list.length >= 40) {
            stats.lastSource = "okx";
            return [...list].reverse().map((k) => [Number(k[1]), Number(k[2]), Number(k[3]), Number(k[4]), Number(k[5])]);
          }
        }
      }
    } catch {}
  }
  return null;
}

async function analyzeCoin15m(sym) {
  const rows = await fetch15mKlines(sym);
  if (!rows || rows.length < 35) return null;

  const closes = rows.map((k) => k[3]);
  const vols = rows.map((k) => k[4]);
  const rsiArr = calcRSI(closes, 14);
  const ema50 = calcEMA(closes, 50);

  // Use last COMPLETED 15m candle (index length-2) to avoid repainting fake signals!
  const i = rows.length - 2;
  const open = rows[i][0];
  const high = rows[i][1];
  const low = rows[i][2];
  const close = rows[i][3];
  const live = rows[rows.length - 1];
  const livePrice = live[3];
  const liveHigh = live[1];
  const liveLow = live[2];
  const candleChgPct = open > 0 ? ((close - open) / open) * 100 : 0;

  const currRsi = rsiArr[i];
  const prevRsi = rsiArr[i - 1];
  if (currRsi === null || prevRsi === null) return null;

  const avgVol = vols.slice(i - 20, i).reduce((a, b) => a + b, 0) / 20;
  const volRatio = avgVol > 0 ? vols[i] / avgVol : 1;
  const greenBounce = close > open;

  // Proven Strategy C (10.4d backtest: +4.8% net after 0.2% fee!)
  const signal = prevRsi <= 32 && currRsi > prevRsi && greenBounce && volRatio >= 1.5;

  return {
    sym: sym.replace("USDT", ""),
    price: livePrice,
    candleClose: close,
    candleChgPct: Number(candleChgPct.toFixed(2)),
    liveHigh,
    liveLow,
    currRsi: Number(currRsi.toFixed(1)),
    prevRsi: Number(prevRsi.toFixed(1)),
    volRatio: Number(volRatio.toFixed(2)),
    greenBounce,
    ema50,
    signal,
  };
}

function buildStatsHtml() {
  const wins = closedPaperTrades.filter((t) => t.outcome === "WIN").length;
  const losses = closedPaperTrades.filter((t) => t.outcome === "LOSS").length;
  const timeouts = closedPaperTrades.filter((t) => t.outcome === "TIMEOUT").length;
  const totalClosed = closedPaperTrades.length;
  const totalNetPct = closedPaperTrades.reduce((a, t) => a + t.netPct, 0);
  const totalUsd = (totalNetPct / 100) * PAPER_SIZE_USD;
  const wr = totalClosed > 0 ? ((wins / totalClosed) * 100).toFixed(1) : "0.0";

  let out = `<b>📊 Paper-Trade Scoreboard (15m Green Bounce)</b>\n`;
  out += `<i>Rules: TP +${TP_PCT}% | SL -${SL_PCT}% | Fee ${FEE_PCT}% | Max 8h | $${PAPER_SIZE_USD}/trade</i>\n\n`;
  out += `<b>Closed:</b> ${totalClosed} (<b>${wins}W / ${losses}L / ${timeouts}T</b>) | Win Rate: <b>${wr}%</b>\n`;
  out += `<b>Net P&amp;L:</b> <b>${totalNetPct >= 0 ? "+" : ""}${totalNetPct.toFixed(2)}%</b> (<b>${totalUsd >= 0 ? "+" : ""}$${totalUsd.toFixed(2)}</b>)\n`;
  out += `<b>Open Now:</b> ${openPaperTrades.size}\n`;

  if (openPaperTrades.size > 0) {
    out += `\n<b>⏳ Open Paper Trades:</b>\n`;
    for (const t of openPaperTrades.values()) {
      const cur = latestScanRows.find((r) => r.sym === t.sym)?.price ?? t.entry;
      const pct = ((cur - t.entry) / t.entry) * 100;
      const mins = Math.round((Date.now() - t.openedAt) / 60000);
      out += `• <b>#${t.id} ${t.sym}</b> ${fmtPrice(t.entry)} → ${fmtPrice(cur)} (<b>${pct >= 0 ? "+" : ""}${pct.toFixed(2)}%</b>) | ${mins}m\n`;
    }
  }

  if (closedPaperTrades.length > 0) {
    out += `\n<b>🧾 Last 5 Closed:</b>\n`;
    for (const t of closedPaperTrades.slice(0, 5)) {
      const icon = t.outcome === "WIN" ? "✅" : t.outcome === "LOSS" ? "❌" : "⏱";
      out += `${icon} <b>#${t.id} ${t.sym}</b> ${t.outcome} (<b>${t.netPct >= 0 ? "+" : ""}${t.netPct.toFixed(2)}%</b>) | ${t.holdMin}m\n`;
    }
  }
  return out;
}

function buildScanTopHtml() {
  const ist = new Date(Date.now() + 5.5 * 3600 * 1000).toISOString().slice(11, 16);
  const sorted = [...latestScanRows].sort((a, b) => a.prevRsi - b.prevRsi).slice(0, 10);
  let out = `<b>🔎 Top 10 Closest Dip Coins (${ist} IST | 15m)</b>\n`;
  out += `<i>Watching ${latestScanRows.length}/${WATCH_COINS.length} coins via ${stats.lastSource || "?"}</i>\n\n`;
  for (const r of sorted) {
    const icon = r.signal ? "🟢" : r.prevRsi <= 32 ? "🟡" : "⚪";
    out += `${icon} <b>${r.sym}</b> ${fmtPrice(r.price)} | RSI ${r.prevRsi}→<b>${r.currRsi}</b> | Vol <b>${r.volRatio}x</b> ${r.greenBounce ? "🟩" : "🟥"}\n`;
  }
  out += `\n<i>Trigger: prevRSI≤32 + turning UP + 🟩 Green + Vol≥1.5x</i>`;
  return out;
}

async function runScan(isBoot = false) {
  try {
    // Batch 10 coins at a time so free APIs stay fast & happy
    const results = [];
    for (let i = 0; i < WATCH_COINS.length; i += 10) {
      const chunk = WATCH_COINS.slice(i, i + 10);
      const part = await Promise.all(chunk.map((c) => analyzeCoin15m(c)));
      results.push(...part.filter(Boolean));
    }

    latestScanRows = results;
    stats.lastScanAt = new Date().toISOString();
    stats.scansDone++;
    if (results.length > 0) stats.lastError = null;
    else stats.lastError = "No coins fetched";

    const now = Date.now();
    const bySym = new Map(results.map((r) => [r.sym, r]));

    // 1) Update / resolve open paper trades using ONLY live price/high/low AFTER entry (never prev candle!)
    for (const [sym, t] of [...openPaperTrades.entries()]) {
      const row = bySym.get(sym);
      if (!row) continue;
      let outcome = null;
      let exitPrice = row.price;
      let rawPct = ((row.price - t.entry) / t.entry) * 100;

      // Only check liveCandle high/low after the entry candle period has rolled forward, plus livePrice immediately
      const pastEntryBar = now - t.openedAt >= 15 * 60 * 1000;
      const checkLow = pastEntryBar ? Math.min(row.price, row.liveLow) : row.price;
      const checkHigh = pastEntryBar ? Math.max(row.price, row.liveHigh) : row.price;

      // Conservative check: SL checked before TP if both touched
      if (checkLow <= t.sl) {
        outcome = "LOSS";
        exitPrice = t.sl;
        rawPct = -SL_PCT;
      } else if (checkHigh >= t.tp) {
        outcome = "WIN";
        exitPrice = t.tp;
        rawPct = TP_PCT;
      } else if (now - t.openedAt >= MAX_HOLD_MS) {
        outcome = "TIMEOUT";
        exitPrice = row.price;
        rawPct = ((row.price - t.entry) / t.entry) * 100;
      }

      if (outcome) {
        openPaperTrades.delete(sym);
        const netPct = rawPct - FEE_PCT;
        const holdMin = Math.max(1, Math.round((now - t.openedAt) / 60000));
        closedPaperTrades.unshift({ id: t.id, sym, entry: t.entry, exit: exitPrice, outcome, netPct, holdMin, closedAt: new Date().toISOString() });
        if (closedPaperTrades.length > 100) closedPaperTrades.pop();

        const icon = outcome === "WIN" ? "✅" : outcome === "LOSS" ? "❌" : "⏱";
        const usd = (netPct / 100) * PAPER_SIZE_USD;
        await sendTelegram(
          `<b>${icon} PAPER TRADE CLOSED #${t.id} — ${sym} (${outcome})</b>\n` +
          `Entry: ${fmtPrice(t.entry)} → Exit: <b>${fmtPrice(exitPrice)}</b>\n` +
          `Net (after ${FEE_PCT}% fee): <b>${netPct >= 0 ? "+" : ""}${netPct.toFixed(2)}%</b> (<b>${usd >= 0 ? "+" : ""}$${usd.toFixed(2)}</b>)\n` +
          `Hold time: <b>${holdMin}m</b>\n` +
          `Type <code>/stats</code> for full scoreboard!`
        );
      }
    }

    if (isBoot) {
      await sendTelegram(
        `<b>🟢 Top-40 15m Green-Bounce Scanner LIVE!</b>\n` +
        `Watching: <b>${results.length}/${WATCH_COINS.length} liquid coins</b> (source: <code>${stats.lastSource || "?"}</code>)\n` +
        `Rule: <code>prevRSI≤32 + turn UP + 🟩 Green + Vol≥1.5x</code>\n` +
        `Paper Trade: <b>TP +${TP_PCT}% | SL -${SL_PCT}% | Fee ${FEE_PCT}%</b> ($${PAPER_SIZE_USD}/trade)\n` +
        `Ping/Scan: <b>Every 5 mins</b>\n` +
        `Commands: <code>/scan</code> | <code>/stats</code> | <code>/ping</code>\n\n` +
        buildScanTopHtml()
      );
      return;
    }

    // 2) Fire new 15m Green-Bounce alerts (with BTC crash filter!) + auto-open paper trade
    const btcRow = bySym.get("BTC");
    const btcDumping = btcRow && btcRow.candleChgPct <= -0.8;
    for (const row of results) {
      if (!row.signal) continue;
      if (row.sym !== "BTC" && btcDumping) continue; // Skip alt bounces while BTC dumps!
      if (openPaperTrades.has(row.sym)) continue;
      const lastAt = lastAlertMap.get(row.sym) || 0;
      if (now - lastAt < ALERT_COOLDOWN_MS) continue;
      lastAlertMap.set(row.sym, now);

      const entry = row.price;
      const tp = entry * (1 + TP_PCT / 100);
      const sl = entry * (1 - SL_PCT / 100);
      const id = nextTradeId++;
      openPaperTrades.set(row.sym, { id, sym: row.sym, entry, tp, sl, openedAt: now, rsi: row.currRsi, volRatio: row.volRatio });

      await sendTelegram(
        `<b>⚡ 15M GREEN BOUNCE #${id} — ${row.sym}</b>\n` +
        `Entry (Paper $${PAPER_SIZE_USD}): <b>${fmtPrice(entry)}</b>\n` +
        `• TP (+${TP_PCT}%): <b>${fmtPrice(tp)}</b>\n` +
        `• SL (-${SL_PCT}%): <b>${fmtPrice(sl)}</b>\n` +
        `• Max Hold: <b>8h</b>\n\n` +
        `Why: RSI <b>${row.prevRsi}→${row.currRsi}</b> + 🟩 Green Bounce + Vol <b>${row.volRatio}x</b>\n` +
        `Binance: https://www.binance.com/en/trade/${row.sym}_USDT\n` +
        `<i>Auto-tracking in /stats (paper mode — $0 real risk!)</i>`
      );
    }
  } catch (e) {
    stats.lastError = e.message;
    console.error("Scan err:", e.message);
  }
}

async function selfPing() {
  const target = SELF_URL ? `${SELF_URL.replace(/\/$/, "")}/health` : `http://127.0.0.1:${PORT}/health`;
  try {
    await fetch(target, { signal: AbortSignal.timeout(10000) });
    stats.lastPingAt = new Date().toISOString();
  } catch (e) {
    console.error("Ping err:", e.message);
  }
}

// Telegram command listener (/scan, /stats, /ping, /help)
async function pollTelegramCommands() {
  if (!BOT_TOKEN) return;
  try {
    const r = await fetch(
      `https://api.telegram.org/bot${BOT_TOKEN}/getUpdates?offset=${tgUpdateOffset}&timeout=15&allowed_updates=["message"]`,
      { signal: AbortSignal.timeout(22000) }
    );
    const d = await r.json();
    if (!d.ok || !Array.isArray(d.result)) return;

    for (const u of d.result) {
      tgUpdateOffset = Math.max(tgUpdateOffset, u.update_id + 1);
      const msg = u.message;
      if (!msg || !msg.text) continue;
      if (CHAT_ID && String(msg.chat?.id) !== String(CHAT_ID)) continue;

      const txt = msg.text.trim().toLowerCase();
      if (txt === "/scan" || txt === "scan" || txt === "/start") {
        await runScan(false);
        await sendTelegram(buildScanTopHtml());
      } else if (txt === "/stats" || txt === "stats") {
        await sendTelegram(buildStatsHtml());
      } else if (txt === "/ping" || txt === "ping" || txt === "/status") {
        const upMin = Math.floor(process.uptime() / 60);
        await sendTelegram(
          `<b>🏓 Bot Alive!</b>\n` +
          `Mode: <code>Top-40 15m Green-Bounce (Paper)</code>\n` +
          `Coins: <b>${latestScanRows.length}/${WATCH_COINS.length}</b> | Source: <code>${stats.lastSource || "?"}</code>\n` +
          `Uptime: <b>${upMin}m</b> | Scans: <b>${stats.scansDone}</b> | Open: <b>${openPaperTrades.size}</b>\n` +
          `Last Scan: <code>${stats.lastScanAt || "-"}</code>\n` +
          `Last Ping: <code>${stats.lastPingAt || "-"}</code>`
        );
      } else if (txt === "/help" || txt === "help") {
        await sendTelegram(
          `<b>🤖 Commands</b>\n` +
          `• <code>/scan</code> — Top 10 closest 15m dip coins\n` +
          `• <code>/stats</code> — Live paper-trade Win/Loss & Net %\n` +
          `• <code>/ping</code> — Render uptime & status`
        );
      }
    }
  } catch {}
}

// HTTP server (Render health check + /stats + /scan JSON)
const server = http.createServer((req, res) => {
  const path = (req.url || "/").split("?")[0];
  res.setHeader("Content-Type", "application/json");
  if (path === "/stats") {
    res.writeHead(200);
    res.end(JSON.stringify({
      open: [...openPaperTrades.values()],
      closed: closedPaperTrades,
      totalClosed: closedPaperTrades.length,
      wins: closedPaperTrades.filter((t) => t.outcome === "WIN").length,
      losses: closedPaperTrades.filter((t) => t.outcome === "LOSS").length,
      timeouts: closedPaperTrades.filter((t) => t.outcome === "TIMEOUT").length,
      netPct: Number(closedPaperTrades.reduce((a, t) => a + t.netPct, 0).toFixed(2)),
    }, null, 2));
    return;
  }
  if (path === "/scan") {
    res.writeHead(200);
    res.end(JSON.stringify({ ts: stats.lastScanAt, source: stats.lastSource, count: latestScanRows.length, rows: latestScanRows }, null, 2));
    return;
  }
  res.writeHead(200);
  res.end(JSON.stringify({
    ok: true,
    service: "top40-15m-green-bounce-paper-scanner",
    uptimeSec: Math.round(process.uptime()),
    coinsWatched: WATCH_COINS.length,
    coinsFetched: latestScanRows.length,
    openPaperTrades: openPaperTrades.size,
    closedPaperTrades: closedPaperTrades.length,
    ...stats,
  }));
});

server.listen(PORT, async () => {
  console.log(`Top-40 15m Green-Bounce Scanner listening on :${PORT}`);
  await runScan(true);
  await selfPing();

  // 5-minute loop: Render keep-alive ping + live 40-coin scan + paper tracker
  setInterval(async () => {
    await selfPing();
    await runScan(false);
  }, SCAN_INTERVAL_MS);

  if (BOT_TOKEN) {
    (async function loop() {
      while (true) {
        await pollTelegramCommands();
      }
    })();
  }
});
