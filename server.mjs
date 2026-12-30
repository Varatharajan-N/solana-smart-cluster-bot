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
const ALERT_COOLDOWN_MS = 2 * 60 * 60 * 1000; // Max 1 alert per coin+TF every 2h

// Top 8 high-volatility liquid DeFi/Blue-Chip coins + BTC/ETH market context
const WATCH_COINS = [
  "ENAUSDT", "ONDOUSDT", "PENDLEUSDT", "UNIUSDT",
  "RAYUSDT", "JUPUSDT", "AAVEUSDT", "SOLUSDT",
  "BTCUSDT", "ETHUSDT",
];
const ALERT_COINS = new Set([
  "ENA", "ONDO", "PENDLE", "UNI", "RAY", "JUP", "AAVE", "SOL",
]);

const stats = {
  mode: "defi-bluechip-rsi-ema-scanner",
  startedAt: new Date().toISOString(),
  lastScanAt: null,
  lastPingAt: null,
  scansDone: 0,
  alertsSent: 0,
  lastSource: null,
  lastError: null,
};

const lastAlertMap = new Map(); // "AAVE:1h" -> timestamp ms
let latestSnapshot = { ts: null, h1: [], h4: [] };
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

function fmtPct(a, b) {
  if (!b) return "?";
  const v = ((a - b) / b) * 100;
  return `${v >= 0 ? "+" : ""}${v.toFixed(1)}%`;
}

// TradingView-exact Wilder's RSI(14)
function calcRSI(closes, period = 14) {
  if (closes.length < period + 1) return null;
  let gains = 0;
  let losses = 0;
  for (let i = 1; i <= period; i++) {
    const diff = closes[i] - closes[i - 1];
    if (diff >= 0) gains += diff;
    else losses -= diff;
  }
  let avgGain = gains / period;
  let avgLoss = losses / period;
  for (let i = period + 1; i < closes.length; i++) {
    const diff = closes[i] - closes[i - 1];
    const g = diff > 0 ? diff : 0;
    const l = diff < 0 ? -diff : 0;
    avgGain = (avgGain * (period - 1) + g) / period;
    avgLoss = (avgLoss * (period - 1) + l) / period;
  }
  if (avgLoss === 0) return 100;
  const rs = avgGain / avgLoss;
  return 100 - 100 / (1 + rs);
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

// Multi-exchange free public candle fetcher (normalized to [open, high, low, close, volume] oldest->newest)
async function fetchKlines(sym, interval) {
  const errs = [];
  // 1) Binance Vision public CDN
  try {
    const r = await fetch(`https://data-api.binance.vision/api/v3/klines?symbol=${sym}&interval=${interval}&limit=250`, {
      signal: AbortSignal.timeout(7000),
    });
    if (r.ok) {
      const rows = await r.json();
      if (Array.isArray(rows) && rows.length >= 210) {
        stats.lastSource = "binance-vision";
        return rows.map((k) => [Number(k[1]), Number(k[2]), Number(k[3]), Number(k[4]), Number(k[5])]);
      }
    } else errs.push(`bn:${r.status}`);
  } catch (e) {
    errs.push(`bn:${e.name}`);
  }

  // 2) Bybit v5 Spot public API (Singapore cloud friendly)
  try {
    const byInt = interval === "1h" ? "60" : "240";
    const r = await fetch(`https://api.bybit.com/v5/market/kline?category=spot&symbol=${sym}&interval=${byInt}&limit=250`, {
      signal: AbortSignal.timeout(7000),
    });
    if (r.ok) {
      const d = await r.json();
      const list = d?.result?.list;
      if (Array.isArray(list) && list.length >= 210) {
        stats.lastSource = "bybit";
        return [...list].reverse().map((k) => [Number(k[1]), Number(k[2]), Number(k[3]), Number(k[4]), Number(k[5])]);
      }
    } else errs.push(`bb:${r.status}`);
  } catch (e) {
    errs.push(`bb:${e.name}`);
  }

  // 3) OKX public API fallback
  try {
    const base = sym.replace("USDT", "");
    const bar = interval === "1h" ? "1H" : "4H";
    const r = await fetch(`https://www.okx.com/api/v5/market/candles?instId=${base}-USDT&bar=${bar}&limit=250`, {
      signal: AbortSignal.timeout(7000),
    });
    if (r.ok) {
      const d = await r.json();
      const list = d?.data;
      if (Array.isArray(list) && list.length >= 210) {
        stats.lastSource = "okx";
        return [...list].reverse().map((k) => [Number(k[1]), Number(k[2]), Number(k[3]), Number(k[4]), Number(k[5])]);
      }
    } else errs.push(`okx:${r.status}`);
  } catch (e) {
    errs.push(`okx:${e.name}`);
  }

  stats.lastError = `${sym}:${interval} [${errs.join(",")}]`;
  return null;
}

async function analyzeCoin(sym, interval) {
  const rows = await fetchKlines(sym, interval);
  if (!rows) return null;

  const closes = rows.map((k) => k[3]);
  const highs = rows.map((k) => k[1]);
  const vols = rows.map((k) => k[4]);

  const prev = rows[rows.length - 2];
  const price = closes[closes.length - 1];
  const rsi = calcRSI(closes, 14);
  const ema20 = calcEMA(closes, 20);
  const ema50 = calcEMA(closes, 50);
  const ema200 = calcEMA(closes, 200);

  const lookback = interval === "1h" ? 24 : 6;
  const high24 = Math.max(...highs.slice(-lookback));
  const distHighPct = ((price - high24) / high24) * 100;

  const avgVol = vols.slice(-22, -2).reduce((a, b) => a + b, 0) / 20;
  const volRatio = avgVol > 0 ? vols[vols.length - 2] / avgVol : 1;
  const prevGreen = prev[3] > prev[0];

  const checks = {
    rsiDip: rsi !== null && rsi <= 38,
    trendOk: ema200 !== null && price >= ema200 * 0.98,
    nearSupport: distHighPct <= -4 && distHighPct >= -18,
    bounceConfirm: volRatio >= 1.25 && prevGreen,
  };
  const passCount = Object.values(checks).filter(Boolean).length;

  let zone = "WAIT";
  if (rsi !== null && rsi >= 68) zone = "HOT";
  else if (passCount >= 3 && checks.rsiDip && checks.trendOk) zone = "BUY_ZONE";
  else if (passCount >= 3 && checks.bounceConfirm && checks.trendOk) zone = "BUY_BOUNCE";
  else if (checks.trendOk && rsi !== null && rsi <= 46 && distHighPct <= -3) zone = "WATCH";
  else if (!checks.trendOk && rsi !== null && rsi <= 35) zone = "FALLING_KNIFE";
  else if (checks.trendOk) zone = "UPTREND";
  else zone = "WEAK";

  return {
    sym: sym.replace("USDT", ""),
    interval,
    price,
    rsi: rsi !== null ? Number(rsi.toFixed(1)) : null,
    ema20,
    ema50,
    ema200,
    vsEma20: fmtPct(price, ema20),
    vsEma50: fmtPct(price, ema50),
    vsEma200: fmtPct(price, ema200),
    distHighPct: Number(distHighPct.toFixed(1)),
    volRatio: Number(volRatio.toFixed(2)),
    prevGreen,
    passCount,
    checks,
    zone,
  };
}

function buildScanSummaryHtml(snap) {
  const ist = new Date(Date.now() + 5.5 * 3600 * 1000).toISOString().slice(11, 16);
  const emoji = (z) => {
    if (z === "BUY_ZONE" || z === "BUY_BOUNCE") return "🟢";
    if (z === "WATCH") return "🟡";
    if (z === "HOT") return "🔥";
    if (z === "FALLING_KNIFE") return "⚠️";
    if (z === "UPTREND") return "🔵";
    return "⚪";
  };

  let out = `<b>📊 DeFi & Blue-Chip Live Scan (${ist} IST)</b>\n`;
  out += `<i>Binance Spot • TradingView RSI(14) & EMA(20/50/200)</i>\n\n`;

  out += `<b>⏱ 1H (Dip Check)</b>\n`;
  for (const x of snap.h1) {
    out += `${emoji(x.zone)} <b>${x.sym}</b> ${fmtPrice(x.price)} | RSI <b>${x.rsi}</b> | E200 ${x.vsEma200} | ${x.passCount}/4\n`;
  }

  out += `\n<b>⏱ 4H (Big Trend)</b>\n`;
  for (const x of snap.h4) {
    out += `${emoji(x.zone)} <b>${x.sym}</b> ${fmtPrice(x.price)} | RSI <b>${x.rsi}</b> | E200 ${x.vsEma200} | ${x.passCount}/4\n`;
  }

  const hot = [...snap.h1, ...snap.h4].filter((x) => ALERT_COINS.has(x.sym) && (x.zone === "BUY_ZONE" || x.zone === "BUY_BOUNCE"));
  if (hot.length === 0) {
    out += `\n<i>Right now confirmed BUY ZONE illa — patience! Good dip varum bodhu auto alert varum.</i>`;
  } else {
    out += `\n🟢 <b>Active Buy Zones:</b> ${hot.map((h) => `${h.sym}(${h.interval})`).join(", ")}`;
  }
  return out;
}

async function runScan(isBoot = false) {
  try {
    const [h1, h4] = await Promise.all([
      Promise.all(WATCH_COINS.map((c) => analyzeCoin(c, "1h"))).then((arr) => arr.filter(Boolean)),
      Promise.all(WATCH_COINS.map((c) => analyzeCoin(c, "4h"))).then((arr) => arr.filter(Boolean)),
    ]);

    latestSnapshot = { ts: new Date().toISOString(), h1, h4 };
    stats.lastScanAt = latestSnapshot.ts;
    stats.scansDone++;
    if (h1.length > 0 || h4.length > 0) stats.lastError = null;

    if (isBoot) {
      await sendTelegram(
        `<b>🟢 DeFi & Blue-Chip Scanner LIVE!</b>\n` +
        `Old meme-coin bot paused.\n` +
        `Watching: <code>ENA, ONDO, PENDLE, UNI, RAY, JUP, AAVE, SOL</code> (+ BTC/ETH ref)\n` +
        `Interval: <b>Every 5 mins</b> (scan + Render ping)\n` +
        `Command: <code>/scan</code> type panna instant live report varum!\n\n` +
        buildScanSummaryHtml(latestSnapshot)
      );
      return;
    }

    // Check alerts for both 1H and 4H
    const now = Date.now();
    for (const row of [...h1, ...h4]) {
      if (!ALERT_COINS.has(row.sym)) continue;
      if (row.zone !== "BUY_ZONE" && row.zone !== "BUY_BOUNCE") continue;

      const key = `${row.sym}:${row.interval}`;
      const prevAt = lastAlertMap.get(key) || 0;
      if (now - prevAt < ALERT_COOLDOWN_MS) continue;
      lastAlertMap.set(key, now);

      const tp = row.price * 1.06;
      const sl = row.price * 0.965;
      const reasons = [];
      if (row.checks.rsiDip) reasons.push(`RSI Dip (${row.rsi})`);
      if (row.checks.trendOk) reasons.push(`Trend Safe (E200 ${row.vsEma200})`);
      if (row.checks.nearSupport) reasons.push(`Pullback (${row.distHighPct}% off 24h high)`);
      if (row.checks.bounceConfirm) reasons.push(`Green Bounce (${row.volRatio}x vol)`);

      const msg =
        `<b>🟢 ${row.zone === "BUY_ZONE" ? "BUY ZONE (DIP)" : "BOUNCE CONFIRM"} — ${row.sym} (${row.interval.toUpperCase()})</b>\n` +
        `Price: <b>${fmtPrice(row.price)}</b> | Score: <b>${row.passCount}/4</b>\n` +
        `RSI(14): <b>${row.rsi}</b> | Vol: <b>${row.volRatio}x</b>\n` +
        `EMA20: ${row.vsEma20} | EMA50: ${row.vsEma50} | EMA200: ${row.vsEma200}\n\n` +
        `<b>Plan (Spot Only, max $25):</b>\n` +
        `• Entry: <b>${fmtPrice(row.price)}</b>\n` +
        `• TP (+6%): <b>${fmtPrice(tp)}</b>\n` +
        `• SL (-3.5%): <b>${fmtPrice(sl)}</b>\n\n` +
        `Why: ${escHtml(reasons.join(" + "))}\n` +
        `Binance: https://www.binance.com/en/trade/${row.sym}_USDT`;
      await sendTelegram(msg);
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

// Telegram command listener (/scan, /ping, /help)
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
        await sendTelegram(buildScanSummaryHtml(latestSnapshot));
      } else if (txt === "/ping" || txt === "ping" || txt === "/status") {
        const upMin = Math.floor(process.uptime() / 60);
        await sendTelegram(
          `<b>🏓 Bot Alive!</b>\n` +
          `Mode: <code>DeFi & Blue-Chip Scanner</code>\n` +
          `Uptime: <b>${upMin}m</b> | Scans: <b>${stats.scansDone}</b> | Alerts: <b>${stats.alertsSent}</b>\n` +
          `Last Scan: <code>${stats.lastScanAt || "-"}</code>\n` +
          `Last Ping: <code>${stats.lastPingAt || "-"}</code>`
        );
      } else if (txt === "/help" || txt === "help") {
        await sendTelegram(
          `<b>🤖 Commands</b>\n` +
          `• <code>/scan</code> — Instant live RSI/EMA scan (10 coins)\n` +
          `• <code>/ping</code> — Render bot uptime & status\n` +
          `Auto Buy-Zone alerts check every <b>5 mins</b>!`
        );
      }
    }
  } catch {}
}

// Start HTTP server (Render health check + /scan JSON)
const server = http.createServer((req, res) => {
  const path = (req.url || "/").split("?")[0];
  res.setHeader("Content-Type", "application/json");
  if (path === "/scan") {
    res.writeHead(200);
    res.end(JSON.stringify(latestSnapshot, null, 2));
    return;
  }
  res.writeHead(200);
  res.end(
    JSON.stringify({
      ok: true,
      service: "defi-bluechip-rsi-ema-scanner",
      uptimeSec: Math.round(process.uptime()),
      coinsWatched: WATCH_COINS.length,
      ...stats,
    })
  );
});

server.listen(PORT, async () => {
  console.log(`DeFi & Blue-Chip RSI/EMA Scanner listening on :${PORT}`);
  await runScan(true);
  await selfPing();

  // 5-minute loop: live scan + Render keep-alive ping
  setInterval(async () => {
    await selfPing();
    await runScan(false);
  }, SCAN_INTERVAL_MS);

  // Telegram commands loop
  if (BOT_TOKEN) {
    (async function loop() {
      while (true) {
        await pollTelegramCommands();
      }
    })();
  }
});
