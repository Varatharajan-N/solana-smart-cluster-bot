import fs from "node:fs";
import http from "node:http";
import { scoreSignal } from "./scorer.mjs";

// Load local .env if present (Render injects env vars directly)
if (fs.existsSync("./.env")) {
  for (const line of fs.readFileSync("./.env", "utf8").split(/\r?\n/)) {
    const m = line.match(/^\s*([A-Z0-9_]+)\s*=\s*(.*)\s*$/);
    if (m && !process.env[m[1]]) process.env[m[1]] = m[2].trim();
  }
}

const PORT = parseInt(process.env.PORT || "3000", 10);
const HELIUS_KEY = process.env.HELIUS_API_KEY || "";
const GEMINI_KEY = process.env.GEMINI_API_KEY || "";
const BOT_TOKEN = process.env.ALERT_BOT_TOKEN || "";
const CHAT_ID = process.env.ALERT_CHAT_ID || "";
const SELF_URL = process.env.RENDER_EXTERNAL_URL || process.env.SELF_URL || "";

const CHANNEL = "solearlytrending";
const TG_POLL_MS = 5000;                    // Fast 5s channel check
const PING_INTERVAL_MS = 5 * 60 * 1000;     // 5-minute keep-alive self-ping
const FAST_WINDOW_MS = 5 * 60 * 1000;       // 5m = FAST cluster
const SLOW_WINDOW_MS = 6 * 60 * 60 * 1000;  // 6h = SLOW accumulation cluster

const MAX_DYNAMIC_BURNERS = 40;             // Safe Helius quota cap!
const BURNER_TTL_MS = 2 * 60 * 60 * 1000;   // Auto-unsubscribe after 2 hours
const MIN_BURNER_SOL = 0.2;                 // Ignore dust/rent/tip transfers

const EXCLUDE_CEX_PLATFORM = new Set([
  "is6MTRHEgyFLNTfYcuV4QBWLjrZBfmhVNYR6ccgr8KV",
  "AxiomRXZAq1Jgjj9pHmNqVP7Lhu67wLXZJZbaK87TTSk",
]);
const IGNORE_MINTS = new Set([
  "So11111111111111111111111111111111111111112",
  "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v",
  "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB",
]);
const EXCLUDE_BURNER_DEST = new Set([
  ...EXCLUDE_CEX_PLATFORM,
  "11111111111111111111111111111111",
  "CebN5WGQ4jvEPvsVU4EoHEpgzq1VV7AbicfhtW4xC9iM",
  "62qc2CNXwrYqQScmEdiZFFAnJR262PxWEuNQtxfafNgV",
  "7hTckgnGnLQR6sdH7YkqFTAA7VwTfYFaZ6EhEsU3saCX",
  "9rPYyANsfQZw3DnDmKE3YCQF5E8oD89UXoHn9JFEhJUz",
  "AVUCZyuT35YSuj4RH7fwiyPu82Djn2Hfg7y2ND2X3Rn",
  "FWsW1xNtWscwNmKv6wVsU1iTzRN6wmmk3MjxRP5tT7hz",
  "G5UZAVbAf46s7cKWoyKu8kYTip9DGTpbLZ2qa9Aq69dP",
  "96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5",
  "HFqU5x63VTqvQss8hp11i4wVV8bD44PvwucfZ2bU7gRe",
  "Cw8CFyM9FkoMi7K7Crf6HNQqf4uEMzpKw6QNghXLvLkY",
  "ADaUMid9yfUytqMBgopwjb2DTLSokTSzL1zt6iGPaS49",
  "DfXygSm4jCyNCybVYYK6DwvWqjKee8pbDmJGcLWNDXjh",
  "ADuUkR4vqLUMWXxW9gh6D6L8pMSawimctcNZ5pGwDcEt",
  "DttWaMuVvTiduZRnguLF7jNxTgiMBZ1hyAumKUiL2KRL",
  "3AVi9Tg9Uo68tJfuvoKvqKNWKkC5wPdSSdeBnizKZ6jT",
]);

// Load Smart Cluster DB
const db = JSON.parse(fs.readFileSync("./data/smart_cluster_db.json", "utf8"));
const WALLET_META = new Map();
const EARLY_SMART = new Set();
const PARENT_VAULT = new Set();

for (const w of db.earlySmartWallets || []) {
  WALLET_META.set(w.wallet, { role: "SMART", wins: w.wins, losses: w.losses });
  EARLY_SMART.add(w.wallet);
}
for (const p of db.sharedParents || []) {
  if (!EXCLUDE_CEX_PLATFORM.has(p.parent)) {
    PARENT_VAULT.add(p.parent);
    if (!WALLET_META.has(p.parent)) WALLET_META.set(p.parent, { role: "PARENT", wins: p.count, losses: 0 });
  }
}
for (const v of db.sharedVaults || []) {
  if (!EXCLUDE_CEX_PLATFORM.has(v.vault)) {
    PARENT_VAULT.add(v.vault);
    if (!WALLET_META.has(v.vault)) WALLET_META.set(v.vault, { role: "VAULT", wins: v.count, losses: 0 });
  }
}
for (const p of db.allParentWallets || []) {
  if (!EXCLUDE_CEX_PLATFORM.has(p)) PARENT_VAULT.add(p);
}
const WATCH_LIST = [...WALLET_META.keys()];

// Runtime stats & memory
const startedAt = Date.now();
const stats = {
  wsSubscribed: 0,
  wsTotal: WATCH_LIST.length,
  wsReconnects: 0,
  lastPollAt: null,
  lastPingAt: null,
  alertsSent: 0,
  tgSignalsSeen: 0,
  wsBuysSeen: 0,
};

const tokenMemory = new Map(); // CA -> { firstTsMs, lastTsMs, firstPriceUsd, symbol, buyers: { wallet: meta } }
const recentAlerts = [];       // Ring buffer of last 100 sent alerts for /alerts & /audit
const dynamicBurners = new Map(); // burnerAddr -> { parent, addedAt, subId }
const seenMsgIds = new Set();
const seenSigs = new Set();
const recentTimestamps = [];

let activeWs = null;
let wsNextId = 10000;
const wsPendingReq = new Map();
const wsSubToWallet = new Map();

// Bulk funding bots / distributors excluded from spawning dynamic burners
const SKIP_BURNER_SPAWN = new Set([
  "8DfHuYFv7VQ6wgcGtVDN2vtFn5ezF52hHNtPWYcqm8hU",
]);

function subscribeDynamicBurner(burner, parent) {
  if (SKIP_BURNER_SPAWN.has(parent)) return;
  if (!burner || WALLET_META.has(burner) || dynamicBurners.has(burner) || EXCLUDE_BURNER_DEST.has(burner)) return;
  if (!activeWs || activeWs.readyState !== WebSocket.OPEN) return;

  // Enforce strict MAX_DYNAMIC_BURNERS cap (evict oldest!)
  if (dynamicBurners.size >= MAX_DYNAMIC_BURNERS) {
    const oldestKey = dynamicBurners.keys().next().value;
    if (oldestKey) unsubscribeDynamicBurner(oldestKey);
  }

  const meta = { role: `BURNER(${parent.slice(0, 4)})`, wins: 0, losses: 0, isBurner: true };
  WALLET_META.set(burner, meta);
  dynamicBurners.set(burner, { parent, addedAt: Date.now(), subId: null });

  const id = wsNextId++;
  wsPendingReq.set(id, burner);
  activeWs.send(JSON.stringify({
    jsonrpc: "2.0",
    id,
    method: "logsSubscribe",
    params: [{ mentions: [burner] }, { commitment: "confirmed" }],
  }));
  console.log(`[BURNER+] Watching ${burner.slice(0, 6)}.. funded by ${parent.slice(0, 6)}.. (${dynamicBurners.size}/${MAX_DYNAMIC_BURNERS})`);
}

function unsubscribeDynamicBurner(burner) {
  const rec = dynamicBurners.get(burner);
  if (!rec) return;
  if (rec.subId !== null && activeWs && activeWs.readyState === WebSocket.OPEN) {
    activeWs.send(JSON.stringify({
      jsonrpc: "2.0",
      id: wsNextId++,
      method: "logsUnsubscribe",
      params: [rec.subId],
    }));
    wsSubToWallet.delete(rec.subId);
  }
  dynamicBurners.delete(burner);
  WALLET_META.delete(burner);
}

function escHtml(s) {
  return String(s ?? "").replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;");
}

async function sendTelegramMsg(text) {
  if (!BOT_TOKEN || !CHAT_ID) return null;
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
    if (d.ok) {
      stats.alertsSent++;
      return d.result?.message_id ?? true;
    }
    return null;
  } catch (e) {
    console.error("TG send err:", e.message);
    return null;
  }
}

async function sendTelegram(text) {
  return Boolean(await sendTelegramMsg(text));
}

async function editTelegram(messageId, text) {
  if (!BOT_TOKEN || !CHAT_ID || typeof messageId !== "number") return false;
  try {
    const r = await fetch(`https://api.telegram.org/bot${BOT_TOKEN}/editMessageText`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        chat_id: CHAT_ID,
        message_id: messageId,
        text,
        parse_mode: "HTML",
        disable_web_page_preview: true,
      }),
      signal: AbortSignal.timeout(6000),
    });
    const d = await r.json();
    return Boolean(d.ok);
  } catch {
    return false;
  }
}

async function fetchPumpFunMeta(ca) {
  try {
    const r = await fetch(`https://frontend-api-v3.pump.fun/coins/${ca}`, {
      headers: { "User-Agent": "Mozilla/5.0" },
      signal: AbortSignal.timeout(5000),
    });
    if (!r.ok) return null;
    const d = await r.json();
    if (!d?.symbol && !d?.name) return null;
    return {
      symbol: d.symbol || d.name,
      fdv: typeof d.usd_market_cap === "number" ? d.usd_market_cap : null,
      complete: Boolean(d.complete),
    };
  } catch {
    return null;
  }
}

async function fetchHeliusAssetMeta(ca) {
  if (!HELIUS_KEY) return null;
  try {
    const r = await fetch(`https://mainnet.helius-rpc.com/?api-key=${HELIUS_KEY}`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "getAsset", params: { id: ca } }),
      signal: AbortSignal.timeout(5000),
    });
    if (!r.ok) return null;
    const d = await r.json();
    const md = d.result?.content?.metadata;
    if (!md?.symbol && !md?.name) return null;
    return {
      symbol: md.symbol || md.name,
      priceUsd: d.result?.token_info?.price_info?.price_per_token || null,
    };
  } catch {
    return null;
  }
}

// 3-Tier Metadata Fallback: DexScreener -> Pump.fun API -> Helius DAS getAsset (NO "?" bugs!)
async function fetchDexPrice(ca) {
  let out = {
    priceUsd: null,
    fdv: null,
    liqUsd: null,
    symbol: null,
    buys5m: 0,
    sells5m: 0,
    pairUrl: `https://dexscreener.com/solana/${ca}`,
    source: "none",
  };
  try {
    const r = await fetch(`https://api.dexscreener.com/latest/dex/tokens/${ca}`, {
      signal: AbortSignal.timeout(6000),
    });
    if (r.ok) {
      const d = await r.json();
      const pair = (d.pairs || []).sort((a, b) => (b.liquidity?.usd || 0) - (a.liquidity?.usd || 0))[0];
      if (pair) {
        out = {
          priceUsd: parseFloat(pair.priceUsd) || null,
          fdv: pair.fdv || pair.marketCap || null,
          liqUsd: pair.liquidity?.usd ?? null,
          symbol: pair.baseToken?.symbol || pair.baseToken?.name || null,
          buys5m: pair.txns?.m5?.buys ?? 0,
          sells5m: pair.txns?.m5?.sells ?? 0,
          pairUrl: pair.url || out.pairUrl,
          source: "dexscreener",
        };
      }
    }
  } catch {}

  // Fallback 1: Pump.fun API (brand-new bonding curve launches not yet on DexScreener)
  if (!out.symbol || !out.fdv) {
    const pf = await fetchPumpFunMeta(ca);
    if (pf) {
      if (!out.symbol) out.symbol = pf.symbol;
      if (!out.fdv && pf.fdv) out.fdv = pf.fdv;
      if (out.liqUsd === null && !pf.complete) out.source = "pumpfun_curve";
    }
  }

  // Fallback 2: Helius DAS getAsset (on-chain guaranteed symbol & price if indexed)
  if (!out.symbol || !out.priceUsd) {
    const asset = await fetchHeliusAssetMeta(ca);
    if (asset) {
      if (!out.symbol) out.symbol = asset.symbol;
      if (!out.priceUsd && asset.priceUsd) out.priceUsd = asset.priceUsd;
    }
  }

  return out;
}

// --- Instant CA Lookup for @vaadchbot ("Paste any CA -> Story, Launchpad, X-Type, RugCheck, Cluster!") ---
function detectLaunchpad(ca) {
  if (ca.endsWith("pump")) return "Pump.fun";
  if (ca.endsWith("bonk")) return "LetsBonk.fun";
  if (ca.endsWith("bags")) return "Bags.fm";
  if (ca.endsWith("boop")) return "Boop.fun";
  return "Custom / Raydium / Meteora";
}

function classifyXLink(url) {
  if (!url) return "NONE";
  if (/\/communities\//i.test(url)) return "Community";
  if (/\/status\//i.test(url)) return "⚠️ Single Tweet (lazy meme)";
  if (/\/search/i.test(url)) return "Search Link";
  return "✅ Project Profile (strong!)";
}

async function inspectCaForUser(ca) {
  const [dxRaw, pfRaw, assetRaw, rcRaw, heliusTxs] = await Promise.all([
    fetch(`https://api.dexscreener.com/latest/dex/tokens/${ca}`, { signal: AbortSignal.timeout(6000) }).then((r) => (r.ok ? r.json() : null)).catch(() => null),
    fetch(`https://frontend-api-v3.pump.fun/coins/${ca}`, { headers: { "User-Agent": "Mozilla/5.0" }, signal: AbortSignal.timeout(5000) }).then((r) => (r.ok ? r.json() : null)).catch(() => null),
    HELIUS_KEY
      ? fetch(`https://mainnet.helius-rpc.com/?api-key=${HELIUS_KEY}`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "getAsset", params: { id: ca } }),
          signal: AbortSignal.timeout(5000),
        }).then((r) => (r.ok ? r.json() : null)).catch(() => null)
      : Promise.resolve(null),
    fetch(`https://api.rugcheck.xyz/v1/tokens/${ca}/report`, { signal: AbortSignal.timeout(6000) }).then((r) => (r.ok ? r.json() : null)).catch(() => null),
    HELIUS_KEY
      ? fetch(`https://api.helius.xyz/v0/addresses/${ca}/transactions?api-key=${HELIUS_KEY}&limit=80&sort-order=asc`, { signal: AbortSignal.timeout(7000) }).then((r) => (r.ok ? r.json() : null)).catch(() => null)
      : Promise.resolve(null),
  ]);

  const pair = (dxRaw?.pairs || []).sort((a, b) => (b.liquidity?.usd || 0) - (a.liquidity?.usd || 0))[0] || null;
  const md = assetRaw?.result?.content?.metadata || {};
  const fm = rcRaw?.fileMeta || {};
  const name = pair?.baseToken?.name || pfRaw?.name || md.name || fm.name || "Unknown";
  const symbol = pair?.baseToken?.symbol || pfRaw?.symbol || md.symbol || fm.symbol || "?";
  const desc = (pfRaw?.description || md.description || fm.description || "").trim().slice(0, 320);

  const dxX = (pair?.info?.socials || []).find((s) => s.type === "twitter")?.url || "";
  const dxTg = (pair?.info?.socials || []).find((s) => s.type === "telegram")?.url || "";
  const dxWeb = (pair?.info?.websites || [])[0]?.url || "";
  const xUrl = dxX || pfRaw?.twitter || "";
  const tgUrl = dxTg || pfRaw?.telegram || "";
  const webUrl = dxWeb || pfRaw?.website || "";

  const rcFdv =
    typeof rcRaw?.price === "number" && rcRaw?.token?.supply && typeof rcRaw?.token?.decimals === "number"
      ? rcRaw.price * (rcRaw.token.supply / 10 ** rcRaw.token.decimals)
      : null;
  const fdv = pair?.fdv || pair?.marketCap || pfRaw?.usd_market_cap || rcFdv || null;
  const liq = pair?.liquidity?.usd ?? (typeof rcRaw?.totalMarketLiquidity === "number" && rcRaw.totalMarketLiquidity > 0 ? rcRaw.totalMarketLiquidity : null);
  const mcTxt = fdv ? `$${(fdv / 1000).toFixed(1)}K` : "?";
  const isCurve = ca.endsWith("pump") && (pair?.dexId === "pumpfun" || (pfRaw && !pfRaw.complete));
  const liqTxt = liq !== null ? `$${(liq / 1000).toFixed(1)}K${isCurve ? " (Curve)" : ""}` : (isCurve ? "Bonding Curve" : "?");
  const ageMin = pair?.pairCreatedAt ? Math.round((Date.now() - pair.pairCreatedAt) / 60000) : null;

  const chg5m = pair?.priceChange?.m5 ?? "?";
  const chg1h = pair?.priceChange?.h1 ?? "?";
  const b5 = pair?.txns?.m5?.buys ?? 0;
  const s5 = pair?.txns?.m5?.sells ?? 0;
  const vol5m = pair?.volume?.m5 ?? null;
  const vol1h = pair?.volume?.h1 ?? null;
  const volLiq = vol1h && liq && liq > 0 ? (vol1h / liq).toFixed(1) : null;
  const buyPct = b5 + s5 > 0 ? Math.round((b5 / (b5 + s5)) * 100) : null;
  const topHolders = Array.isArray(rcRaw?.topHolders) ? rcRaw.topHolders : [];
  const top10Pct = topHolders.length > 0
    ? topHolders.slice(0, 10).reduce((acc, h) => acc + (Number(h?.pct) || 0), 0).toFixed(1)
    : null;
  const mintAuthOff = rcRaw?.token ? !rcRaw.token.mintAuthority : null;
  const freezeAuthOff = rcRaw?.token ? !rcRaw.token.freezeAuthority : null;

  let smartHits = 0;
  if (Array.isArray(heliusTxs)) {
    const hs = new Set();
    for (const tx of heliusTxs) {
      if (EARLY_SMART.has(tx.feePayer) || PARENT_VAULT.has(tx.feePayer)) hs.add(tx.feePayer);
      for (const tt of tx.tokenTransfers || []) {
        if (tt.mint === ca && (EARLY_SMART.has(tt.toUserAccount) || PARENT_VAULT.has(tt.toUserAccount))) {
          hs.add(tt.toUserAccount);
        }
      }
    }
    smartHits = hs.size;
  }

  const rcScore = rcRaw?.score_normalised ?? "?";
  const rcRisks = (rcRaw?.risks || []).map((r) => r.name).slice(0, 3).join(", ") || "NONE";
  const hasRugCreator = (rcRaw?.risks || []).some((r) => /rugged/i.test(r.name || ""));
  const launchpad = detectLaunchpad(ca);
  const xType = classifyXLink(xUrl);
  const creator = rcRaw?.creator || pfRaw?.creator || assetRaw?.result?.authorities?.[0]?.address || null;

  // Point 1 & 4: Creator On-Chain History + SOL Balance + First Funding Source (Helius!)
  let creatorSol = null;
  let creatorFundedBy = null;
  let creatorLaunches = null;
  let creatorRecentTxs = null;
  if (creator && HELIUS_KEY) {
    const [balRes, cAscRes, cDescRes] = await Promise.all([
      fetch(`https://mainnet.helius-rpc.com/?api-key=${HELIUS_KEY}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "getBalance", params: [creator] }),
        signal: AbortSignal.timeout(5000),
      }).then((r) => (r.ok ? r.json() : null)).catch(() => null),
      fetch(`https://api.helius.xyz/v0/addresses/${creator}/transactions?api-key=${HELIUS_KEY}&limit=10&sort-order=asc`, {
        signal: AbortSignal.timeout(5000),
      }).then((r) => (r.ok ? r.json() : null)).catch(() => null),
      fetch(`https://api.helius.xyz/v0/addresses/${creator}/transactions?api-key=${HELIUS_KEY}&limit=40&sort-order=desc`, {
        signal: AbortSignal.timeout(5000),
      }).then((r) => (r.ok ? r.json() : null)).catch(() => null),
    ]);
    if (typeof balRes?.result?.value === "number") creatorSol = (balRes.result.value / 1e9).toFixed(2);
    if (Array.isArray(cAscRes)) {
      for (const tx of cAscRes) {
        for (const nt of tx.nativeTransfers || []) {
          if (nt.toUserAccount === creator && nt.fromUserAccount && nt.fromUserAccount !== creator && nt.amount >= 5e7) {
            creatorFundedBy = nt.fromUserAccount;
            break;
          }
        }
        if (creatorFundedBy) break;
      }
    }
    if (Array.isArray(cDescRes)) {
      creatorRecentTxs = cDescRes.length;
      creatorLaunches = cDescRes.filter((tx) => tx.type === "CREATE" || (tx.description || "").toLowerCase().includes("create")).length;
    }
  }

  // Point 4: Same-block (slot 0 / +1) bundle buyer count from Helius launch txs
  let launchSlot = null;
  let sameBlockBuyers = 0;
  if (Array.isArray(heliusTxs) && heliusTxs.length > 0) {
    launchSlot = heliusTxs[0].slot ?? null;
    if (launchSlot !== null) {
      const sb = new Set();
      for (const tx of heliusTxs) {
        if (tx.slot !== undefined && tx.slot <= launchSlot + 1 && tx.feePayer) sb.add(tx.feePayer);
      }
      sameBlockBuyers = sb.size;
    }
  }

  // Point 3: Exact token image URL for 1-tap Google Lens reverse search!
  const imgUrl =
    assetRaw?.result?.content?.links?.image ||
    assetRaw?.result?.content?.files?.[0]?.uri ||
    fm.image ||
    pair?.info?.imageUrl ||
    pfRaw?.image_uri ||
    "";

  // Point 2: Automated AI Web Research (Gemini Google Search Grounding) + Free Tweet/Website Reader
  let aiSummary = "";
  let xTweetText = "";
  let webTitle = "";
  const extraPromises = [];

  if (xUrl && /\/status\//i.test(xUrl)) {
    extraPromises.push(
      fetch(`https://publish.twitter.com/oembed?url=${encodeURIComponent(xUrl)}&omit_script=true`, { signal: AbortSignal.timeout(4000) })
        .then((r) => (r.ok ? r.json() : null))
        .then((d) => {
          if (d?.html) {
            xTweetText = d.html.replace(/<[^>]+>/g, " ").replace(/&amp;/g, "&").replace(/&quot;/g, '"').replace(/\s+/g, " ").trim().slice(0, 260);
          }
        })
        .catch(() => {})
    );
  }
  if (webUrl && /^https?:\/\//i.test(webUrl)) {
    extraPromises.push(
      fetch(webUrl, { headers: { "User-Agent": "Mozilla/5.0" }, signal: AbortSignal.timeout(4000) })
        .then((r) => (r.ok ? r.text() : ""))
        .then((h) => {
          const t = h.match(/<title[^>]*>([\s\S]*?)<\/title>/i)?.[1]?.replace(/\s+/g, " ").trim() || "";
          const md = h.match(/<meta[^>]*name=["']description["'][^>]*content=["']([^"']+)["']/i)?.[1]?.trim() || "";
          const combined = [t, md].filter(Boolean).join(" — ");
          if (combined) webTitle = decodeEntities(combined).slice(0, 220);
        })
        .catch(() => {})
    );
  }
  let webSnip = "";
  extraPromises.push(
    fetch(`https://api.duckduckgo.com/?q=${encodeURIComponent(name)}&format=json&no_html=1&skip_disambig=1`, {
      signal: AbortSignal.timeout(4000),
    })
      .then((r) => (r.ok ? r.json() : null))
      .then((d) => {
        const s = d?.AbstractText || d?.RelatedTopics?.[0]?.Text || "";
        if (s) webSnip = s.slice(0, 260);
      })
      .catch(() => {})
  );
  // Wait for gathered context first, then summarize cleanly with Gemini 3 Flash (free tier!)
  if (extraPromises.length > 0) await Promise.all(extraPromises);

  if (GEMINI_KEY) {
    const prompt =
      `You are a blunt, battle-tested pro Solana meme-coin trench trader advising a trader with a small account ($15 capital — protect capital first, never chase hype).\n` +
      `Reply ONLY in simple, casual Tanglish (Tamil written in English letters, do NOT use Tamil script). No markdown symbols, no fluff. Write EXACTLY 4 crisp lines:\n` +
      `Line 1: Story: Edha base panni indha coin vandhadhu (meme/news/tweet/project — unclear or lazy na honest ah sollu).\n` +
      `Line 2: Edge vs Trap: Exact numbers vachi biggest plus point & biggest red flag sollu (e.g. Top10%, Vol/Liq, bundlers, creator history, X type, cluster).\n` +
      `Line 3: Timing: Safe/early entry ah illa late pump / trap ah?\n` +
      `Line 4: Call: SKIP / WATCH / SMALL ENTRY + 1 short blunt reason.\n\n` +
      `DATA:\n` +
      `Token: ${name} (${symbol}) | Launchpad: ${launchpad} | Age: ${ageMin ?? "?"}m\n` +
      `MC: ${mcTxt} | Liq: ${liqTxt} | 5m Vol: ${vol5m ? `$${(vol5m / 1000).toFixed(1)}K` : "?"} | 1h Vol: ${vol1h ? `$${(vol1h / 1000).toFixed(1)}K` : "?"} | Vol/Liq: ${volLiq ?? "?"}x\n` +
      `Move: 5m ${chg5m}% | 1h ${chg1h}% | 5m B/S: ${b5}/${s5}${buyPct !== null ? ` (${buyPct}% buys)` : ""}\n` +
      `Top10 Holders: ${top10Pct ?? "?"}% | MintOff: ${mintAuthOff ?? "?"} | FreezeOff: ${freezeAuthOff ?? "?"}\n` +
      `RugCheck: ${rcScore} | Risks: ${rcRisks} | RugCreator: ${hasRugCreator}\n` +
      `Creator: ${creatorLaunches ?? "?"} recent launches, ${creatorRecentTxs ?? "?"} txs, ${creatorSol ?? "?"} SOL, fundedBy: ${creatorFundedBy ? creatorFundedBy.slice(0, 6) + ".." : "?"}\n` +
      `Slot-0/1 bundle buyers: ${sameBlockBuyers} | Smart Cluster (first 80 tx): ${smartHits}\n` +
      `Socials: X=${xType} (${xUrl || "none"}) | TG=${tgUrl ? "YES" : "NO"} | Web=${webUrl ? "YES" : "NO"}\n` +
      `Creator Desc: ${desc || "(none)"}\n` +
      `Linked Tweet: ${xTweetText || "(none)"}\n` +
      `Website Info: ${webTitle || "(none)"}\n` +
      `Web Context: ${webSnip || "(none)"}`;
    try {
      const r = await fetch(`https://generativelanguage.googleapis.com/v1beta/models/gemini-3-flash-preview:generateContent?key=${GEMINI_KEY}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          contents: [{ parts: [{ text: prompt }] }],
          generationConfig: { thinkingConfig: { thinkingLevel: "minimal" }, maxOutputTokens: 240 },
        }),
        signal: AbortSignal.timeout(6500),
      });
      if (r.ok) {
        const d = await r.json();
        const txt = d?.candidates?.[0]?.content?.parts?.map((p) => p.text || "").join("").trim() || "";
        if (txt) aiSummary = txt.slice(0, 750);
      }
    } catch {}
  }

  let text =
    `<b>🔎 ${escHtml(name)} (${escHtml(symbol)})</b>\n` +
    `CA: <code>${ca}</code>\n` +
    `Platform: <b>${escHtml(launchpad)}</b>` + (ageMin !== null ? ` | Age: <b>${ageMin}m</b>` : "") + `\n\n`;

  if (aiSummary) {
    text += `<b>🧠 AI Pro Trader Call:</b>\n${escHtml(aiSummary)}\n\n`;
  } else if (desc) {
    text += `<b>📖 Story:</b> <i>${escHtml(desc)}</i>\n\n`;
  }
  if (xTweetText) {
    text += `<b>🐦 Linked Tweet:</b> <i>"${escHtml(xTweetText)}"</i>\n\n`;
  }
  if (webTitle) {
    text += `<b>🌐 Website Title:</b> <i>${escHtml(webTitle)}</i>\n\n`;
  }

  text +=
    `<b>📊 Market:</b> MC <b>${mcTxt}</b> | Liq <b>${liqTxt}</b>\n` +
    `<b>⚡ Move:</b> 5m <b>${chg5m}%</b> (B/S ${b5}/${s5}) | 1h <b>${chg1h}%</b>\n` +
    `<b>🛡 RugCheck:</b> Score <b>${rcScore}</b>${hasRugCreator ? " 🚨" : ""} | Risks: ${escHtml(rcRisks)}\n` +
    `<b>🧠 Smart Cluster (first 80 tx):</b> <b>${smartHits}</b> wallets\n` +
    `<b>🐦 X Type:</b> ${escHtml(xType)}\n\n`;

  // Pro Trader 4-Point Block
  text += `<b>🕵️ PRO 4-POINT CHECK (Helius On-Chain)</b>\n`;
  // 1. Creator History
  const devTag = hasRugCreator ? "🚨 RUGGER HISTORY" : (creatorLaunches !== null && creatorLaunches >= 5 ? "⚠️ SERIAL LAUNCHER" : "✅ Clean/Low");
  text += `<b>1️⃣ Creator:</b> ${devTag}`;
  if (creatorSol !== null) text += ` | <b>${creatorSol} SOL</b>`;
  if (creatorLaunches !== null) text += ` | Launches~<b>${creatorLaunches}</b>/${creatorRecentTxs} txs`;
  text += `\n`;
  if (creator) text += `   └ <code>${creator}</code>\n`;

  // 4. Creator Funding Trail + Same-Block Bundles
  text += `<b>4️⃣ Funding & Bundles:</b> `;
  text += `Slot-0/1 buyers: <b>${sameBlockBuyers}</b>\n`;
  if (creatorFundedBy) text += `   └ Funded by: <code>${creatorFundedBy}</code>\n`;

  // 2. X Latest Search & 3. Reverse Image Search
  const qName = encodeURIComponent(`${name} ${symbol}`);
  text +=
    `<b>2️⃣ X First Post:</b> ` +
    `<a href="https://x.com/search?q=${encodeURIComponent(ca)}&src=typed_query&f=live">X Latest (CA)</a> | ` +
    `<a href="https://x.com/search?q=${qName}&src=typed_query&f=live">X Latest (Name)</a>\n`;

  text += `<b>3️⃣ Reverse Image:</b> `;
  if (imgUrl && /^https?:\/\//i.test(imgUrl)) {
    text += `<a href="https://lens.google.com/uploadbyurl?url=${encodeURIComponent(imgUrl)}">Google Lens</a> | <a href="${escHtml(imgUrl)}">View Img</a>\n`;
  } else {
    text += `<i>(No image URL)</i>\n`;
  }

  if (xUrl) text += `• X: ${escHtml(xUrl)}\n`;
  if (webUrl) text += `• WEB: ${escHtml(webUrl)}\n`;
  if (tgUrl) text += `• TG: ${escHtml(tgUrl)}\n`;

  text +=
    `\n🔗 <a href="${pair?.url || `https://dexscreener.com/solana/${ca}`}">DexScreener</a>` +
    (ca.endsWith("pump") ? ` | <a href="https://pump.fun/coin/${ca}">Pump.fun</a>` : "") +
    ` | <a href="https://solscan.io/token/${ca}">Solscan</a>`;
  return text;
}

let tgUpdateOffset = 0;
async function pollTelegramCommands() {
  if (!BOT_TOKEN || !CHAT_ID) return;
  while (true) {
    try {
      const r = await fetch(
        `https://api.telegram.org/bot${BOT_TOKEN}/getUpdates?offset=${tgUpdateOffset}&timeout=15&allowed_updates=["message"]`,
        { signal: AbortSignal.timeout(22000) }
      );
      if (r.ok) {
        const d = await r.json();
        for (const u of d.result || []) {
          tgUpdateOffset = Math.max(tgUpdateOffset, u.update_id + 1);
          const msg = u.message;
          if (!msg || String(msg.chat?.id) !== String(CHAT_ID)) continue;
          const text = (msg.text || "").trim();
          if (!text) continue;

          if (text === "/status") {
            await sendTelegram(
              `<b>🤖 BOT STATUS</b>\n` +
              `Uptime: <b>${Math.round((Date.now() - startedAt) / 60000)}m</b>\n` +
              `WS: <b>${stats.wsSubscribed}/${stats.wsTotal}</b> | Burners: <b>${dynamicBurners.size}/${MAX_DYNAMIC_BURNERS}</b>\n` +
              `Tracked coins: <b>${tokenMemory.size}</b> | Alerts sent: <b>${stats.alertsSent}</b>`
            );
            continue;
          }

          if (text === "/start" || text === "/help") {
            await sendTelegram(
              `<b>✅ Solana Smart-Cluster Bot</b>\n` +
              `Paste <b>any Solana CA</b> here → I'll instantly tell you:\n` +
              `• Story / Description & Launchpad\n` +
              `• X link type (Profile vs Single Tweet)\n` +
              `• Live MC / Liq / 5m Buys vs Sells\n` +
              `• RugCheck & Smart Cluster count\n\n` +
              `Commands: <code>/status</code>`
            );
            continue;
          }

          const caMatch = text.match(/\b([1-9A-HJ-NP-Za-km-z]{32,48})\b/);
          if (caMatch) {
            const ca = caMatch[1];
            console.log(`[CA CHECK] ${ca}`);
            try {
              const reply = await inspectCaForUser(ca);
              const ok = await sendTelegram(reply);
              if (!ok) {
                console.error(`[CA SEND FAIL] retrying plain text for ${ca}`);
                await sendTelegram(`CA: ${ca}\nError formatting HTML — check Dex: https://dexscreener.com/solana/${ca}`);
              }
            } catch (e) {
              console.error(`[CA ERR] ${ca}:`, e.message);
              await sendTelegram(`❌ Error checking ${ca}: ${escHtml(e.message)}`);
            }
          }
        }
      }
    } catch {}
    await new Promise((r) => setTimeout(r, 1000));
  }
}

function fmtGap(ms) {
  const sec = Math.max(0, Math.round(ms / 1000));
  if (sec < 60) return `${sec}s`;
  const min = Math.floor(sec / 60);
  if (min < 60) return `${min}m`;
  return `${Math.floor(min / 60)}h ${min % 60}m`;
}

// Fast pro-trader brief generator — called asynchronously AFTER instant alert fires!
async function getShortStoryBrief(ca, name, symbol, marketCtx = "") {
  try {
    const [pfRaw, assetRaw, dxRaw, rcRaw] = await Promise.all([
      fetch(`https://frontend-api-v3.pump.fun/coins/${ca}`, { headers: { "User-Agent": "Mozilla/5.0" }, signal: AbortSignal.timeout(2500) }).then((r) => (r.ok ? r.json() : null)).catch(() => null),
      HELIUS_KEY
        ? fetch(`https://mainnet.helius-rpc.com/?api-key=${HELIUS_KEY}`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "getAsset", params: { id: ca } }),
            signal: AbortSignal.timeout(2500),
          }).then((r) => (r.ok ? r.json() : null)).catch(() => null)
        : Promise.resolve(null),
      fetch(`https://api.dexscreener.com/latest/dex/tokens/${ca}`, { signal: AbortSignal.timeout(2500) }).then((r) => (r.ok ? r.json() : null)).catch(() => null),
      fetch(`https://api.rugcheck.xyz/v1/tokens/${ca}/report`, { signal: AbortSignal.timeout(2500) }).then((r) => (r.ok ? r.json() : null)).catch(() => null),
    ]);
    const pair = (dxRaw?.pairs || [])[0];
    const md = assetRaw?.result?.content?.metadata || {};
    const desc = (pfRaw?.description || md.description || "").trim().slice(0, 260);
    const xUrl = (pair?.info?.socials || []).find((s) => s.type === "twitter")?.url || pfRaw?.twitter || "";
    const tgUrl = (pair?.info?.socials || []).find((s) => s.type === "telegram")?.url || pfRaw?.telegram || "";
    const webUrl = (pair?.info?.websites || [])[0]?.url || pfRaw?.website || "";
    const xType = classifyXLink(xUrl);
    const top10 = Array.isArray(rcRaw?.topHolders) && rcRaw.topHolders.length > 0
      ? rcRaw.topHolders.slice(0, 10).reduce((a, h) => a + (Number(h?.pct) || 0), 0).toFixed(1)
      : "?";
    const rugCreator = (rcRaw?.risks || []).some((r) => /rugged/i.test(r.name || ""));
    const rcRisks = (rcRaw?.risks || []).map((r) => r.name).slice(0, 2).join(", ") || "NONE";
    const b5 = pair?.txns?.m5?.buys ?? 0;
    const s5 = pair?.txns?.m5?.sells ?? 0;

    let tweetText = "";
    if (xUrl && /\/status\//i.test(xUrl)) {
      const oe = await fetch(`https://publish.twitter.com/oembed?url=${encodeURIComponent(xUrl)}&omit_script=true`, { signal: AbortSignal.timeout(2500) }).then((r) => (r.ok ? r.json() : null)).catch(() => null);
      if (oe?.html) tweetText = oe.html.replace(/<[^>]+>/g, " ").replace(/&amp;/g, "&").replace(/\s+/g, " ").trim().slice(0, 220);
    }

    if (GEMINI_KEY) {
      const prompt =
        `You are a blunt pro Solana meme-coin trader (small account $15 — protect capital first). Reply ONLY in simple Tanglish (English letters, NO Tamil script). Max 2 short plain-text lines (no markdown):\n` +
        `Line 1: Coin story/meme/news (unclear na honest ah "clear ah therila").\n` +
        `Line 2: Pro read (Top10/rug/X/B-S vachi) + SKIP / WATCH / SMALL ENTRY.\n` +
        `Name: ${name} (${symbol}) ${marketCtx ? `| ${marketCtx}` : ""}\n` +
        `X: ${xType} | TG: ${tgUrl ? "YES" : "NO"} | Web: ${webUrl ? "YES" : "NO"} | 5m B/S: ${b5}/${s5} | Top10: ${top10}% | RugCreator: ${rugCreator} | Risks: ${rcRisks}\n` +
        (desc ? `Desc: ${desc}\n` : "") +
        (tweetText ? `Tweet: ${tweetText}\n` : "");
      const gr = await fetch(`https://generativelanguage.googleapis.com/v1beta/models/gemini-3-flash-preview:generateContent?key=${GEMINI_KEY}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          contents: [{ parts: [{ text: prompt }] }],
          generationConfig: { thinkingConfig: { thinkingLevel: "minimal" }, maxOutputTokens: 140 },
        }),
        signal: AbortSignal.timeout(5000),
      }).then((r) => (r.ok ? r.json() : null)).catch(() => null);
      const ai = gr?.candidates?.[0]?.content?.parts?.map((p) => p.text || "").join("").trim();
      if (ai) return { text: ai.slice(0, 320), xUrl, webUrl };
    }
    const rawFallback = desc || tweetText || "";
    return { text: rawFallback ? rawFallback.slice(0, 220) : "Description / X tweet innum podala", xUrl, webUrl };
  } catch {
    return null;
  }
}

async function handleSmartBuy(wallet, ca, tsMs) {
  if (IGNORE_MINTS.has(ca)) return;
  stats.wsBuysSeen++;
  const meta = WALLET_META.get(wallet) || { role: "SMART", wins: 0, losses: 0 };

  let rec = tokenMemory.get(ca);
  if (!rec || tsMs - rec.lastTsMs > SLOW_WINDOW_MS) {
    rec = {
      firstTsMs: tsMs,
      lastTsMs: tsMs,
      firstPriceUsd: null,
      symbol: "?",
      buyers: {},
      alerted2: false,
      alerted3: false,
      alertedUltra: false,
    };
    tokenMemory.set(ca, rec);
  }
  const already = Boolean(rec.buyers[wallet]);
  rec.buyers[wallet] = { tsMs, ...meta };
  rec.lastTsMs = tsMs;
  if (already) return;

  const dex = await fetchDexPrice(ca);
  if (dex?.symbol && (!rec.symbol || rec.symbol === "?")) rec.symbol = dex.symbol;
  if (dex?.priceUsd && rec.firstPriceUsd === null) rec.firstPriceUsd = dex.priceUsd;

  const count = Object.keys(rec.buyers).length;
  const gapMs = tsMs - rec.firstTsMs;
  const ratio = dex?.priceUsd && rec.firstPriceUsd ? dex.priceUsd / rec.firstPriceUsd : null;

  // Hard anti-spam & quality filters (skip $2K-$14K slot-0 casino noise; keep tracking in tokenMemory!)
  if (!rec.symbol || rec.symbol === "?") return;        // Skip completely unknown metadata
  if (!dex?.fdv) return;                                // Must have real MC from Dex or Pump.fun
  if (dex.fdv < 10000 || dex.fdv > 150000) return;      // Validated sweet spot: $10K - $150K MC!
  if (dex.liqUsd !== null && dex.liqUsd < 8000) return; // Skip dead/thin liquidity (< $8K)
  if (ratio !== null && ratio > 2.5) return;            // Skip LATE entries (> 2.5x already)

  let safety = "🟢 EARLY";
  if (ratio !== null) {
    if (ratio <= 1.35) safety = "🔥 GOLD (near 1st buy)";
    else safety = "🟡 MOVING (1.35x-2.5x)";
  }

  // Max 2 cluster alerts per coin: 1st at 2 wallets, 2nd upgrade at 3+ wallets
  const shouldAlert2 = count === 2 && !rec.alerted2;
  const shouldAlert3 = count >= 3 && !rec.alerted3;

  if (shouldAlert2 || shouldAlert3) {
    if (shouldAlert2) rec.alerted2 = true;
    if (shouldAlert3) rec.alerted3 = true;
    const type = shouldAlert3
      ? "🔥 3+ CLUSTER UPGRADE"
      : gapMs <= FAST_WINDOW_MS
        ? "⚡ FAST CLUSTER"
        : "🐢 SLOW CLUSTER";
    const mcTxt = `$${(dex.fdv / 1000).toFixed(1)}K`;
    const liqTxt = dex.liqUsd !== null ? `$${(dex.liqUsd / 1000).toFixed(1)}K` : "Bonding Curve";
    const buildClusterMsg = (storyPart, xPart) =>
      `<b>${type}</b> (${count} wallets | gap ${fmtGap(gapMs)})\n` +
      `Token: <b>${escHtml(rec.symbol)}</b> | MC: <b>${mcTxt}</b> | Liq: <b>${liqTxt}</b>\n` +
      `Entry: ${escHtml(safety)}` +
      storyPart + xPart + `\n` +
      `Latest: <code>${wallet.slice(0, 6)}..</code> (${meta.role} ${meta.wins}W/${meta.losses}L)\n` +
      `CA: <code>${ca}</code>\n` +
      `Dex: ${dex.pairUrl}`;
    const fastMsg = buildClusterMsg(`\n📖 <b>Why/Story:</b> <i>checking...</i>`, "");
    console.log(`\n${fastMsg}\n`);
    const msgId = await sendTelegramMsg(fastMsg);
    const ok = Boolean(msgId);
    if (typeof msgId === "number") {
      getShortStoryBrief(ca, rec.symbol, rec.symbol, `${type} | ${count}W | MC ${mcTxt} | Liq ${liqTxt}`)
        .then((brief) => {
          const storyLine = brief?.text ? `\n📖 <b>Why/Story:</b> ${escHtml(brief.text)}` : "";
          const xLine = brief?.xUrl ? `\n🐦 X: ${escHtml(brief.xUrl)}` : "";
          return editTelegram(msgId, buildClusterMsg(storyLine, xLine));
        })
        .catch(() => {});
    }
    if (ok) {
      recentAlerts.unshift({
        ts: new Date().toISOString(),
        type,
        ca,
        symbol: rec.symbol,
        walletCount: count,
        gap: fmtGap(gapMs),
        entryPriceUsd: dex.priceUsd,
        entryFdv: dex.fdv,
        entryLiqUsd: dex.liqUsd,
        safety,
      });
      if (recentAlerts.length > 100) recentAlerts.pop();
    }
  } else if (count === 1) {
    console.log(`[1st Buy] ${rec.symbol} | ${wallet.slice(0, 6)}.. (${meta.role}) | ${ca.slice(0, 10)}..`);
  }
}

async function inspectSignature(wallet, sig) {
  if (seenSigs.has(sig) || !HELIUS_KEY) return;
  seenSigs.add(sig);
  if (seenSigs.size > 6000) {
    const keep = [...seenSigs].slice(-3000);
    seenSigs.clear();
    keep.forEach((s) => seenSigs.add(s));
  }
  try {
    const r = await fetch(`https://mainnet.helius-rpc.com/?api-key=${HELIUS_KEY}`, {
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
    const tsMs = tx.blockTime ? tx.blockTime * 1000 : Date.now();
    for (const b of tx.meta.postTokenBalances || []) {
      if (b.owner !== wallet || IGNORE_MINTS.has(b.mint)) continue;
      if (parseFloat(b.uiTokenAmount?.uiAmountString || "0") > (pre.get(b.mint) || 0)) {
        await handleSmartBuy(wallet, b.mint, tsMs);
      }
    }

    // 1-Hop Auto-Burner Detection (NO recursive chains — only from original watched wallets!)
    const wMeta = WALLET_META.get(wallet);
    if (wMeta && !wMeta.isBurner) {
      for (const ix of tx.transaction?.message?.instructions || []) {
        if (ix.program === "system" && ix.parsed?.type === "transfer") {
          const info = ix.parsed.info;
          const sol = (info?.lamports || 0) / 1e9;
          if (info?.source === wallet && sol >= MIN_BURNER_SOL && info?.destination) {
            subscribeDynamicBurner(info.destination, wallet);
          }
        }
      }
    }
  } catch {}
}

function connectHeliusWS() {
  if (!HELIUS_KEY) return;
  const ws = new WebSocket(`wss://mainnet.helius-rpc.com/?api-key=${HELIUS_KEY}`);
  activeWs = ws;
  wsPendingReq.clear();
  wsSubToWallet.clear();
  for (const b of dynamicBurners.keys()) WALLET_META.delete(b);
  dynamicBurners.clear();
  let nextId = 1;
  stats.wsSubscribed = 0;

  ws.addEventListener("open", () => {
    console.log(`[WS] Connected! Subscribing to ${WATCH_LIST.length} wallets...`);
    for (const w of WATCH_LIST) {
      const id = nextId++;
      wsPendingReq.set(id, w);
      ws.send(JSON.stringify({
        jsonrpc: "2.0",
        id,
        method: "logsSubscribe",
        params: [{ mentions: [w] }, { commitment: "confirmed" }],
      }));
    }
  });

  ws.addEventListener("message", async (ev) => {
    let msg;
    try { msg = JSON.parse(ev.data); } catch { return; }
    if (msg.id && wsPendingReq.has(msg.id)) {
      const w = wsPendingReq.get(msg.id);
      wsPendingReq.delete(msg.id);
      if (typeof msg.result === "number") {
        wsSubToWallet.set(msg.result, w);
        const bRec = dynamicBurners.get(w);
        if (bRec) {
          bRec.subId = msg.result;
        } else {
          stats.wsSubscribed++;
          if (stats.wsSubscribed === WATCH_LIST.length) {
            console.log(`[WS] ALL ${stats.wsSubscribed}/${WATCH_LIST.length} wallets LIVE (~0.4s latency)!`);
          }
        }
      }
      return;
    }
    if (msg.method === "logsNotification") {
      const w = wsSubToWallet.get(msg.params?.subscription);
      const val = msg.params?.result?.value;
      if (w && val?.signature && !val.err) await inspectSignature(w, val.signature);
    }
  });

  ws.addEventListener("error", (e) => console.error("[WS] Error:", e.message || e));
  ws.addEventListener("close", () => {
    stats.wsReconnects++;
    stats.wsSubscribed = 0;
    console.log("[WS] Closed — reconnecting in 3s...");
    setTimeout(connectHeliusWS, 3000);
  });
}

// --- Telegram @solearlytrending Channel Scorer ---
function decodeEntities(s) {
  return s
    .replace(/&lrm;|&rlm;|\u200e|\u200f/gi, "")
    .replace(/&amp;/g, "&")
    .replace(/&lt;/g, "<")
    .replace(/&gt;/g, ">")
    .replace(/&quot;/g, '"')
    .replace(/&#0*39;/g, "'")
    .replace(/&nbsp;/g, " ")
    .replace(/&#x([0-9a-f]+);/gi, (_, h) => String.fromCodePoint(parseInt(h, 16)))
    .replace(/&#(\d+);/g, (_, d) => String.fromCodePoint(parseInt(d, 10)));
}
function parseMoney(str) {
  if (!str) return null;
  const m = str.replace(/,/g, "").match(/\$?\s*([\d.]+)\s*([KMB])?/i);
  if (!m) return null;
  let val = parseFloat(m[1]);
  const u = (m[2] || "").toUpperCase();
  if (u === "K") val *= 1e3;
  else if (u === "M") val *= 1e6;
  else if (u === "B") val *= 1e9;
  return Number.isFinite(val) ? val : null;
}
function parsePct(str) {
  const m = str?.match(/([\d.]+)\s*%/);
  return m ? parseFloat(m[1]) : null;
}
function extractCA(links) {
  for (const l of links) {
    const m =
      l.href.match(/soulterminal\.ai\/token\/([1-9A-HJ-NP-Za-km-z]{32,48})/) ||
      l.href.match(/solscan\.io\/token\/([1-9A-HJ-NP-Za-km-z]{32,48})/) ||
      l.href.match(/start=(?:15_etb_|ets_|fakevol_|ivb_bundle_|[a-z_]+_)([1-9A-HJ-NP-Za-km-z]{32,48})/);
    if (m) return m[1];
  }
  return null;
}

function parseEntry(chunk) {
  const id = parseInt(chunk.match(/^(\d+)"/)?.[1] || "", 10);
  if (!Number.isFinite(id)) return null;
  const time = chunk.match(/<time datetime="([^"]+)"/)?.[1] || null;
  const rawHtml = chunk.match(/tgme_widget_message_text[^>]*>([\s\S]*?)<\/div>/)?.[1] || "";
  const links = [...rawHtml.matchAll(/<a[^>]*href="([^"]+)"[^>]*>([\s\S]*?)<\/a>/gi)].map((m) => ({
    href: decodeEntities(m[1]),
    label: decodeEntities(m[2].replace(/<[^>]+>/g, "")).trim(),
  }));
  const t = decodeEntities(rawHtml.replace(/<br\s*\/?>/gi, "\n").replace(/<[^>]+>/g, "")).trim();
  if (!t.includes("New Trending") || !t.includes("MC:")) return { id, skip: true };
  const ca = extractCA(links);
  if (!ca) return { id, skip: true };

  const tokenName = (t.split("\n")[0] || "").replace(/^[^\w\u4e00-\u9fff$]*/u, "").replace(/\s*New Trending.*$/i, "").trim();
  const secOk = (t.match(/Security:\s*([^\n]+)/i)?.[1] || "").includes("✅") ? 1 : 0;
  const hasX = links.some((l) => l.label === "X" || /x\.com|twitter\.com/i.test(l.href)) ? 1 : 0;
  const hasWeb = links.some((l) => l.label === "WEB") ? 1 : 0;
  const hasTG = links.some((l) => l.label === "TG") ? 1 : 0;
  const mcMatch = (t.match(/MC:\s*([^\n]+)/i)?.[1] || "").match(/\$[\d.,]+[KMB]?/gi) || [];
  const mc = parseMoney(mcMatch[0]);
  const athMc = parseMoney(mcMatch[1]);
  const liq = parseMoney(t.match(/Liq:\s*(\$[\d.,]+[KMB]?)/i)?.[1]);
  const vol1h = parseMoney(t.match(/Vol:\s*(?:1h:\s*)?(\$[\d.,]+[KMB]?)/i)?.[1]);
  const bundleCurrPct = parseFloat(t.match(/Bundles:\s*\d+\s*•\s*[\d.]+%\s*→\s*([\d.]+)%/i)?.[1] || "0");
  const f20Idx = t.indexOf("First 20:");
  let first20Pct = null, first20DevPct = 0, mapDev = 0;
  if (f20Idx >= 0) {
    const sl = t.slice(f20Idx).split("\n");
    first20Pct = parsePct(sl[0]?.match(/First 20:\s*([\d.]+%)/i)?.[1]);
    first20DevPct = parsePct(sl[0]?.match(/🛠\s*([\d.]+%)/)?.[1]) ?? 0;
    mapDev = ((sl[1] || "") + (sl[2] || "")).split("🛠").length - 1;
  }
  const devMatch = t.match(/Dev:\s*([\d.]+)\s*SOL\s*\|\s*([\d.]+)%/i);
  const devSol = devMatch ? parseFloat(devMatch[1]) : null;
  const devSoldPct = parsePct(t.match(/Sold:\s*([\d.]+%)/i)?.[1]);
  const devBundledPct = parsePct(t.match(/Bundled:\s*([\d.]+%)/i)?.[1]);
  const devAirdropsPct = parsePct(t.match(/Airdrops:\s*([\d.]+%)/i)?.[1]);
  const dt = new Date(time);
  const tsMs = dt.getTime();
  const callsLast30m = recentTimestamps.filter((x) => tsMs - x <= 30 * 60000 && x < tsMs).length;

  return {
    id, time, tsMs, utcHour: dt.getUTCHours(), tokenName, ca, secOk,
    socialCount: hasX + hasWeb + hasTG, mc, athMc, liq, vol1h,
    bundleCurrPct, first20Pct, first20DevPct, mapDev,
    devSol, devBundledPct, devSoldPct, devAirdropsPct,
    mcAthRatio: mc && athMc && athMc > 0 ? mc / athMc : null,
    volLiqRatio: liq && vol1h ? vol1h / liq : null,
    callsLast30m,
  };
}

let seeded = false;
async function pollChannel() {
  try {
    const r = await fetch(`https://t.me/s/${CHANNEL}`, {
      headers: { "User-Agent": "Mozilla/5.0" },
      signal: AbortSignal.timeout(10000),
    });
    if (!r.ok) return;
    const html = await r.text();
    stats.lastPollAt = new Date().toISOString();
    const chunks = html.split(`data-post="${CHANNEL}/`).slice(1);

    for (const c of chunks) {
      const sig = parseEntry(c);
      if (!sig || seenMsgIds.has(sig.id)) continue;
      seenMsgIds.add(sig.id);
      if (sig.skip) continue;
      recentTimestamps.push(sig.tsMs);
      if (!seeded) continue; // Don't spam old posts on startup!

      stats.tgSignalsSeen++;
      const { score, tier, reasons } = scoreSignal(sig);
      const mem = tokenMemory.get(sig.ca);
      const memCount = mem ? Object.keys(mem.buyers).length : 0;

      if (tier === "HIGH" && memCount >= 1 && !mem.alertedUltra) {
        mem.alertedUltra = true;
        const dex = await fetchDexPrice(sig.ca);
        const buildUltraMsg = (storyPart, xPart) =>
          `<b>🔥 ULTRA SIGNAL</b> (Score ${score}/100 | Cluster ${memCount})\n` +
          `<b>${escHtml(sig.tokenName)}</b>\n` +
          `MC: $${((sig.mc || 0) / 1000).toFixed(1)}K | Liq: $${((sig.liq || 0) / 1000).toFixed(1)}K` +
          storyPart + xPart + `\n` +
          `CA: <code>${sig.ca}</code>\n` +
          `Why: ${escHtml(reasons.slice(0, 5).join(", "))}\n` +
          (dex ? `Dex: ${dex.pairUrl}` : `https://dexscreener.com/solana/${sig.ca}`);
        const fastMsg = buildUltraMsg(`\n📖 <b>Why/Story:</b> <i>checking...</i>`, "");
        console.log(`\n${fastMsg}\n`);
        const msgId = await sendTelegramMsg(fastMsg);
        if (typeof msgId === "number") {
          getShortStoryBrief(sig.ca, sig.tokenName, sig.tokenName, `ULTRA Score ${score}/100 | Cluster ${memCount} | MC $${((sig.mc || 0) / 1000).toFixed(1)}K | Liq $${((sig.liq || 0) / 1000).toFixed(1)}K`)
            .then((brief) => {
              const storyLine = brief?.text ? `\n📖 <b>Why/Story:</b> ${escHtml(brief.text)}` : "";
              const xLine = brief?.xUrl ? `\n🐦 X: ${escHtml(brief.xUrl)}` : "";
              return editTelegram(msgId, buildUltraMsg(storyLine, xLine));
            })
            .catch(() => {});
        }
      }
    }
    seeded = true;
    if (seenMsgIds.size > 3000) {
      const keep = [...seenMsgIds].slice(-1500);
      seenMsgIds.clear();
      keep.forEach((id) => seenMsgIds.add(id));
    }
  } catch {}
}

// --- Cleanup expired tokenMemory & inactive dynamic burners every 15 mins ---
setInterval(() => {
  const now = Date.now();
  for (const [ca, rec] of tokenMemory.entries()) {
    if (now - rec.lastTsMs > SLOW_WINDOW_MS) tokenMemory.delete(ca);
  }
  for (const [burner, rec] of dynamicBurners.entries()) {
    if (now - rec.addedAt > BURNER_TTL_MS) {
      unsubscribeDynamicBurner(burner);
    }
  }
}, 15 * 60 * 1000);

// --- HTTP Server for Render + Health Check + Live /alerts & /audit ---
const server = http.createServer(async (req, res) => {
  res.writeHead(200, { "Content-Type": "application/json" });
  const pathUrl = (req.url || "/").split("?")[0];

  if (pathUrl === "/alerts") {
    res.end(JSON.stringify({ count: recentAlerts.length, alerts: recentAlerts }, null, 2));
    return;
  }

  if (pathUrl === "/audit") {
    // Live cross-check: compare every alerted coin's EXACT entry MC/price vs RIGHT NOW price!
    const unique = [];
    const seen = new Set();
    for (const a of recentAlerts) {
      if (!seen.has(a.ca)) {
        seen.add(a.ca);
        unique.push(a);
      }
      if (unique.length >= 20) break;
    }
    const results = [];
    let winners = 0, priced = 0;
    for (const a of unique) {
      const now = await fetchDexPrice(a.ca);
      const mult = a.entryFdv && now?.fdv ? Number((now.fdv / a.entryFdv).toFixed(2)) : null;
      if (mult !== null) {
        priced++;
        if (mult >= 1.5) winners++;
      }
      results.push({
        symbol: a.symbol,
        ca: a.ca,
        alertedAt: a.ts,
        type: a.type,
        entryMc: a.entryFdv,
        nowMc: now?.fdv ?? null,
        multSinceAlert: mult !== null ? `${mult}X` : "N/A",
        nowLiq: now?.liqUsd ?? null,
      });
    }
    res.end(JSON.stringify({
      checked: results.length,
      priced,
      up50PctOrMore: winners,
      hitRate: priced ? `${((100 * winners) / priced).toFixed(1)}%` : "0%",
      results,
    }, null, 2));
    return;
  }

  res.end(JSON.stringify({
    ok: true,
    service: "solana-smart-cluster-bot",
    uptimeSec: Math.round((Date.now() - startedAt) / 1000),
    clusterCoinsTracked: tokenMemory.size,
    recentAlertsCount: recentAlerts.length,
    dynamicBurners: dynamicBurners.size,
    dynamicBurnersCap: MAX_DYNAMIC_BURNERS,
    aiResearch: Boolean(GEMINI_KEY),
    ...stats,
  }));
});

server.listen(PORT, "0.0.0.0", async () => {
  console.log(`[HTTP] Listening on :${PORT} | Self-Ping URL: ${SELF_URL || "(not set yet)"}`);
  console.log(`[BOOT] Watching ${WATCH_LIST.length} wallets | Telegram: ${BOT_TOKEN && CHAT_ID ? "ON" : "OFF"}`);

  // Start Helius WebSocket + Fast Channel Poller + Interactive Telegram CA Lookup
  connectHeliusWS();
  await pollChannel();
  setInterval(pollChannel, TG_POLL_MS);
  pollTelegramCommands();

  // 5-Minute Keep-Alive Self-Ping (keeps Render free tier awake 24/7!)
  setInterval(async () => {
    const target = SELF_URL ? `${SELF_URL.replace(/\/$/, "")}/health` : `http://127.0.0.1:${PORT}/health`;
    try {
      await fetch(target, { signal: AbortSignal.timeout(10000) });
      stats.lastPingAt = new Date().toISOString();
      console.log(`[PING] 5m keep-alive OK -> ${target}`);
    } catch (e) {
      console.error("[PING] err:", e.message);
    }
  }, PING_INTERVAL_MS);

  if (process.env.SEND_BOOT_PING === "1") {
    await sendTelegram(`🚀 Solana Smart-Cluster Bot LIVE on Render!\nWatching ${WATCH_LIST.length} wallets (~0.4s WS) + @${CHANNEL} (5s).\n5-min keep-alive ping: ACTIVE ✅`);
  }
});
