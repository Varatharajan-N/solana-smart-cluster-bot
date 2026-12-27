import fs from "node:fs";

const CLUSTER_DB_FILE = "d:/BINANCE/data/smart_cluster_db.json";
const STATE_FILE = "d:/BINANCE/data/ws_cluster_state.json";
const LOG_FILE = "d:/BINANCE/data/ws_cluster_alerts.jsonl";

const FAST_WINDOW_MS = 5 * 60 * 1000;      // 5 minutes = FAST IGNITION cluster
const SLOW_WINDOW_MS = 6 * 60 * 60 * 1000; // 6 hours   = SLOW ACCUMULATION cluster

const EXCLUDE_CEX_PLATFORM = new Set([
  "is6MTRHEgyFLNTfYcuV4QBWLjrZBfmhVNYR6ccgr8KV",
  "AxiomRXZAq1Jgjj9pHmNqVP7Lhu67wLXZJZbaK87TTSk",
]);

const IGNORE_MINTS = new Set([
  "So11111111111111111111111111111111111111112", // WSOL
  "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v", // USDC
  "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB", // USDT
]);

function loadEnv() {
  const env = {};
  if (fs.existsSync("d:/BINANCE/.env")) {
    for (const line of fs.readFileSync("d:/BINANCE/.env", "utf8").split("\n")) {
      const m = line.match(/^\s*([A-Z0-9_]+)\s*=\s*(.*)\s*$/);
      if (m) env[m[1]] = m[2].trim();
    }
  }
  return env;
}
const ENV = loadEnv();
const HELIUS_KEY = ENV.HELIUS_API_KEY || "";
const BOT_TOKEN = ENV.ALERT_BOT_TOKEN || "";
const CHAT_ID = ENV.ALERT_CHAT_ID || "";

if (!HELIUS_KEY) {
  console.error("Missing HELIUS_API_KEY in d:/BINANCE/.env");
  process.exit(1);
}

const RPC_HTTP = `https://mainnet.helius-rpc.com/?api-key=${HELIUS_KEY}`;
const RPC_WS = `wss://mainnet.helius-rpc.com/?api-key=${HELIUS_KEY}`;

// Load watched wallets from smart_cluster_db.json
const db = JSON.parse(fs.readFileSync(CLUSTER_DB_FILE, "utf8"));
const WALLET_META = new Map(); // addr -> { role, wins, losses }

for (const w of db.earlySmartWallets || []) {
  WALLET_META.set(w.wallet, { role: "SMART", wins: w.wins, losses: w.losses });
}
for (const p of db.sharedParents || []) {
  if (!EXCLUDE_CEX_PLATFORM.has(p.parent) && !WALLET_META.has(p.parent)) {
    WALLET_META.set(p.parent, { role: "PARENT", wins: p.count, losses: 0 });
  }
}
for (const v of db.sharedVaults || []) {
  if (!EXCLUDE_CEX_PLATFORM.has(v.vault) && !WALLET_META.has(v.vault)) {
    WALLET_META.set(v.vault, { role: "VAULT", wins: v.count, losses: 0 });
  }
}
const WATCH_LIST = [...WALLET_META.keys()];

// Persistent Sliding-Window Token Memory Map: CA -> { firstTsMs, firstPriceUsd, buyers: { wallet: { tsMs, role, wins, losses } } }
let tokenMemory = new Map();
function loadState() {
  if (!fs.existsSync(STATE_FILE)) return;
  try {
    const raw = JSON.parse(fs.readFileSync(STATE_FILE, "utf8"));
    const now = Date.now();
    for (const [ca, rec] of Object.entries(raw)) {
      if (now - rec.lastTsMs <= SLOW_WINDOW_MS) tokenMemory.set(ca, rec);
    }
  } catch {}
}
function saveState() {
  const obj = {};
  const now = Date.now();
  for (const [ca, rec] of tokenMemory.entries()) {
    if (now - rec.lastTsMs <= SLOW_WINDOW_MS) obj[ca] = rec;
    else tokenMemory.delete(ca);
  }
  fs.writeFileSync(STATE_FILE, JSON.stringify(obj));
}

async function fetchDexPrice(ca) {
  try {
    const r = await fetch(`https://api.dexscreener.com/latest/dex/tokens/${ca}`, {
      signal: AbortSignal.timeout(6000),
    });
    if (!r.ok) return null;
    const d = await r.json();
    const pair = (d.pairs || []).sort((a, b) => (b.liquidity?.usd || 0) - (a.liquidity?.usd || 0))[0];
    if (!pair) return null;
    return {
      priceUsd: parseFloat(pair.priceUsd) || null,
      fdv: pair.fdv || null,
      symbol: pair.baseToken?.symbol || "?",
      pairUrl: pair.url || `https://dexscreener.com/solana/${ca}`,
    };
  } catch {
    return null;
  }
}

async function sendTelegramAlert(text) {
  if (!BOT_TOKEN || !CHAT_ID) return;
  try {
    await fetch(`https://api.telegram.org/bot${BOT_TOKEN}/sendMessage`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ chat_id: CHAT_ID, text, disable_web_page_preview: true }),
      signal: AbortSignal.timeout(8000),
    });
  } catch {}
}

function fmtGap(ms) {
  const sec = Math.max(0, Math.round(ms / 1000));
  if (sec < 60) return `${sec}s`;
  const min = Math.floor(sec / 60);
  if (min < 60) return `${min}m`;
  const hr = Math.floor(min / 60);
  return `${hr}h ${min % 60}m`;
}

// Core Cluster Engine (works for BOTH live WebSocket events AND self-test!)
async function handleSmartBuy(wallet, ca, tsMs, dexOverride = undefined, silentLog = false) {
  if (IGNORE_MINTS.has(ca)) return null;
  const meta = WALLET_META.get(wallet) || { role: "SMART", wins: 0, losses: 0 };

  // Clean expired memory (>6h)
  const now = tsMs;
  let rec = tokenMemory.get(ca);
  if (!rec || now - rec.lastTsMs > SLOW_WINDOW_MS) {
    rec = { firstTsMs: now, lastTsMs: now, firstPriceUsd: null, symbol: "?", buyers: {} };
    tokenMemory.set(ca, rec);
  }
  const alreadyBought = Boolean(rec.buyers[wallet]);
  rec.buyers[wallet] = { tsMs: now, role: meta.role, wins: meta.wins, losses: meta.losses };
  rec.lastTsMs = now;

  const dex = dexOverride !== undefined ? dexOverride : await fetchDexPrice(ca);
  if (dex?.symbol && rec.symbol === "?") rec.symbol = dex.symbol;
  if (dex?.priceUsd && rec.firstPriceUsd === null) rec.firstPriceUsd = dex.priceUsd;

  const count = Object.keys(rec.buyers).length;
  const gapMs = now - rec.firstTsMs;
  const priceRatio = dex?.priceUsd && rec.firstPriceUsd ? dex.priceUsd / rec.firstPriceUsd : null;

  let clusterType = "SINGLE";
  if (count >= 2 && gapMs <= FAST_WINDOW_MS) clusterType = "FAST";
  else if (count >= 2) clusterType = "SLOW";

  let safety = "NEUTRAL";
  if (priceRatio !== null) {
    if (priceRatio <= 1.35) safety = "🔥 GOLD (near/below 1st buy)";
    else if (priceRatio <= 2.5) safety = "🟡 MOVING (1.35x-2.5x)";
    else safety = "⚠️ LATE (>2.5x already!)";
  }

  const event = {
    ca,
    symbol: rec.symbol,
    wallet,
    role: meta.role,
    clusterCount: count,
    clusterType,
    gap: fmtGap(gapMs),
    priceUsd: dex?.priceUsd ?? null,
    firstPriceUsd: rec.firstPriceUsd,
    priceRatio: priceRatio ? Number(priceRatio.toFixed(2)) : null,
    safety,
    pairUrl: dex?.pairUrl || `https://dexscreener.com/solana/${ca}`,
    ts: new Date(now).toISOString(),
  };

  if (!alreadyBought && !silentLog) {
    fs.appendFileSync(LOG_FILE, JSON.stringify(event) + "\n");
    saveState();

    if (clusterType === "FAST" || clusterType === "SLOW") {
      const icon = clusterType === "FAST" ? "⚡ FAST CLUSTER" : "🐢 SLOW CLUSTER";
      console.log(`\n[${icon}] ${event.symbol} | ${count} wallets | Gap: ${event.gap} | ${safety}`);
      console.log(`  Latest buyer: ${wallet.slice(0, 8)}.. (${meta.role} ${meta.wins}W/${meta.losses}L)`);
      console.log(`  CA: ${ca}`);
      console.log(`  Dex: ${event.pairUrl}`);
      await sendTelegramAlert(
        `${icon} (${count} wallets | gap ${event.gap})\n` +
        `${event.symbol} | ${safety}\n` +
        `CA: ${ca}\n${event.pairUrl}`
      );
    } else {
      console.log(`[1st Buy] ${event.symbol} | ${wallet.slice(0, 8)}.. (${meta.role} ${meta.wins}W/${meta.losses}L) | CA: ${ca.slice(0, 12)}.. (tracking for 6h)`);
    }
  }
  return event;
}

// Parse Helius getTransaction to find ONLY newly bought mints (token balance increased!)
const seenSigs = new Set();
async function inspectSignature(wallet, sig) {
  if (seenSigs.has(sig)) return;
  seenSigs.add(sig);
  if (seenSigs.size > 5000) {
    const arr = [...seenSigs].slice(-2500);
    seenSigs.clear();
    arr.forEach((s) => seenSigs.add(s));
  }
  try {
    const r = await fetch(RPC_HTTP, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        jsonrpc: "2.0",
        id: 1,
        method: "getTransaction",
        params: [sig, { encoding: "jsonParsed", maxSupportedTransactionVersion: 0 }],
      }),
      signal: AbortSignal.timeout(8000),
    });
    if (!r.ok) return;
    const d = await r.json();
    const tx = d.result;
    if (!tx || tx.meta?.err) return;

    const pre = new Map();
    for (const b of tx.meta.preTokenBalances || []) {
      if (b.owner === wallet) pre.set(b.mint, parseFloat(b.uiTokenAmount?.uiAmountString || "0"));
    }
    const boughtMints = [];
    for (const b of tx.meta.postTokenBalances || []) {
      if (b.owner !== wallet || IGNORE_MINTS.has(b.mint)) continue;
      const postAmt = parseFloat(b.uiTokenAmount?.uiAmountString || "0");
      const preAmt = pre.get(b.mint) || 0;
      if (postAmt > preAmt) boughtMints.push(b.mint);
    }

    const tsMs = tx.blockTime ? tx.blockTime * 1000 : Date.now();
    for (const ca of boughtMints) {
      await handleSmartBuy(wallet, ca, tsMs);
    }
  } catch {}
}

function connectWS(isTestMode = false) {
  return new Promise((resolve) => {
    const ws = new WebSocket(RPC_WS);
    const subToWallet = new Map();
    const pendingReq = new Map();
    let confirmedCount = 0;
    let nextId = 1;
    let testTimer = null;

    ws.addEventListener("open", () => {
      console.log(`Connected to Helius WebSocket! Subscribing to ${WATCH_LIST.length} wallets...`);
      for (const w of WATCH_LIST) {
        const id = nextId++;
        pendingReq.set(id, w);
        ws.send(JSON.stringify({
          jsonrpc: "2.0",
          id,
          method: "logsSubscribe",
          params: [{ mentions: [w] }, { commitment: "confirmed" }],
        }));
      }
      if (isTestMode) {
        testTimer = setTimeout(() => {
          console.log(`WebSocket test timeout reached: ${confirmedCount}/${WATCH_LIST.length} subscribed.`);
          ws.close();
          resolve({ confirmed: confirmedCount, total: WATCH_LIST.length });
        }, 12000);
      }
    });

    ws.addEventListener("message", async (ev) => {
      let msg;
      try { msg = JSON.parse(ev.data); } catch { return; }

      // Subscription confirmation
      if (msg.id && pendingReq.has(msg.id)) {
        const w = pendingReq.get(msg.id);
        pendingReq.delete(msg.id);
        if (typeof msg.result === "number") {
          subToWallet.set(msg.result, w);
          confirmedCount++;
          if (confirmedCount === WATCH_LIST.length) {
            console.log(`ALL ${confirmedCount}/${WATCH_LIST.length} wallets LIVE subscribed (~0.4s block latency)!`);
            if (isTestMode) {
              clearTimeout(testTimer);
              ws.close();
              resolve({ confirmed: confirmedCount, total: WATCH_LIST.length });
            }
          }
        }
        return;
      }

      // Live transaction notification
      if (msg.method === "logsNotification") {
        const subId = msg.params?.subscription;
        const val = msg.params?.result?.value;
        const wallet = subToWallet.get(subId);
        if (!wallet || !val?.signature || val.err) return;
        await inspectSignature(wallet, val.signature);
      }
    });

    ws.addEventListener("error", (e) => {
      if (!isTestMode) console.error("WebSocket error:", e.message || e);
    });

    ws.addEventListener("close", () => {
      if (isTestMode) return;
      console.log("WebSocket closed — reconnecting in 3s...");
      setTimeout(() => connectWS(false), 3000);
    });
  });
}

async function runSelfTest() {
  console.log(`=== SELF-TEST MODE (Live Helius WS + Fast/Slow Cluster Engine) ===`);
  const wsRes = await connectWS(true);

  console.log(`\n--- Testing FAST Cluster (<5m gap) & SLOW Cluster (90m gap) ---`);
  const w1 = WATCH_LIST[0];
  const w2 = WATCH_LIST[1];
  const w3 = WATCH_LIST[2];
  const t0 = Date.now();

  // Case 1: FAST cluster (90s gap, price near entry -> GOLD!)
  await handleSmartBuy(w1, "TEST_FAST_CA_1111111111111111111111111111111", t0, { priceUsd: 0.0001, symbol: "FASTCOIN", pairUrl: "https://dexscreener.com/solana/test" }, false);
  const fastEvt = await handleSmartBuy(w2, "TEST_FAST_CA_1111111111111111111111111111111", t0 + 90 * 1000, { priceUsd: 0.00011, symbol: "FASTCOIN", pairUrl: "https://dexscreener.com/solana/test" }, false);

  // Case 2: SLOW accumulation cluster (90m gap, price still near entry -> GOLD!)
  await handleSmartBuy(w1, "TEST_SLOW_CA_2222222222222222222222222222222", t0, { priceUsd: 0.0002, symbol: "SLOWCOIN", pairUrl: "https://dexscreener.com/solana/test2" }, false);
  const slowEvt = await handleSmartBuy(w3, "TEST_SLOW_CA_2222222222222222222222222222222", t0 + 90 * 60 * 1000, { priceUsd: 0.00022, symbol: "SLOWCOIN", pairUrl: "https://dexscreener.com/solana/test2" }, false);

  // Case 3: LATE cluster (already 3.5X -> LATE warning!)
  const lateEvt = await handleSmartBuy(w2, "TEST_SLOW_CA_2222222222222222222222222222222", t0 + 110 * 60 * 1000, { priceUsd: 0.0007, symbol: "SLOWCOIN", pairUrl: "https://dexscreener.com/solana/test2" }, false);

  // Remove synthetic test keys from saved state so production stays clean
  tokenMemory.delete("TEST_FAST_CA_1111111111111111111111111111111");
  tokenMemory.delete("TEST_SLOW_CA_2222222222222222222222222222222");
  saveState();

  const ok =
    wsRes.confirmed > 0 &&
    fastEvt?.clusterType === "FAST" &&
    slowEvt?.clusterType === "SLOW" &&
    lateEvt?.safety?.includes("LATE");

  console.log(`\n=== SELF-TEST SUMMARY ===`);
  console.log(`Live Helius WS Subscribed : ${wsRes.confirmed}/${wsRes.total}`);
  console.log(`FAST Cluster (<5m) check  : ${fastEvt?.clusterType === "FAST" ? "PASS ✅" : "FAIL ❌"}`);
  console.log(`SLOW Cluster (90m) check  : ${slowEvt?.clusterType === "SLOW" ? "PASS ✅" : "FAIL ❌"}`);
  console.log(`LATE Price warning check  : ${lateEvt?.safety?.includes("LATE") ? "PASS ✅" : "FAIL ❌"}`);
  console.log(`OVERALL                   : ${ok ? "ALL PASSED ✅" : "CHECK ERRORS ❌"}`);
  process.exit(ok ? 0 : 1);
}

async function main() {
  if (process.argv.includes("--test")) {
    await runSelfTest();
    return;
  }
  loadState();
  console.log(`=== Helius Real-Time Smart-Wallet Cluster Streamer ===`);
  console.log(`Watching ${WATCH_LIST.length} wallets (SMART + PARENT + VAULT) | Memory window: 6h`);
  console.log(`FAST Cluster: <=5m | SLOW Cluster: 5m-6h | Telegram Alert: ${BOT_TOKEN && CHAT_ID ? "ENABLED" : "OFF"}`);
  await connectWS(false);
}

main();
