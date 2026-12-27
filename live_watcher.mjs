import fs from "node:fs";
import { scoreSignal } from "./scorer.mjs";

const CHANNEL = "solearlytrending";
const POLL_MS = 15000;
const OUT_FILE = "d:/BINANCE/data/live_signals.jsonl";
const SEEN_FILE = "d:/BINANCE/data/seen_ids.json";
const CLUSTER_DB_FILE = "d:/BINANCE/data/smart_cluster_db.json";
const SMART_FILE = "d:/BINANCE/data/smart_wallets.json";

fs.mkdirSync("d:/BINANCE/data", { recursive: true });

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

const EXCLUDE_CEX_PLATFORM = new Set([
  "is6MTRHEgyFLNTfYcuV4QBWLjrZBfmhVNYR6ccgr8KV",
  "AxiomRXZAq1Jgjj9pHmNqVP7Lhu67wLXZJZbaK87TTSk",
]);

// Load unified Smart Cluster DB (trained strictly on Dec 21 -> Dec 25!)
const EARLY_SMART = new Map();
const PRIVATE_PARENTS = new Set();
const SHARED_VAULTS = new Set();
const ALL_PARENTS = new Set();
const SMART_CREATORS = new Map();

if (fs.existsSync(CLUSTER_DB_FILE)) {
  const db = JSON.parse(fs.readFileSync(CLUSTER_DB_FILE, "utf8"));
  for (const w of db.earlySmartWallets || []) EARLY_SMART.set(w.wallet, w);
  for (const p of db.sharedParents || []) {
    if (!EXCLUDE_CEX_PLATFORM.has(p.parent)) PRIVATE_PARENTS.add(p.parent);
  }
  for (const v of db.sharedVaults || []) {
    if (!EXCLUDE_CEX_PLATFORM.has(v.vault)) SHARED_VAULTS.add(v.vault);
  }
  for (const p of db.allParentWallets || []) {
    if (!EXCLUDE_CEX_PLATFORM.has(p)) ALL_PARENTS.add(p);
  }
}
if (fs.existsSync(SMART_FILE)) {
  const sw = JSON.parse(fs.readFileSync(SMART_FILE, "utf8"));
  for (const c of sw.repeatCreators || []) {
    if (c.wins >= 2 && c.losses === 0) SMART_CREATORS.set(c.creator, c);
  }
}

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
  const unit = (m[2] || "").toUpperCase();
  if (unit === "K") val *= 1e3;
  else if (unit === "M") val *= 1e6;
  else if (unit === "B") val *= 1e9;
  return Number.isFinite(val) ? val : null;
}

function parseAgeMinutes(str) {
  if (!str) return null;
  let total = 0, matched = false;
  for (const m of str.matchAll(/(\d+(?:\.\d+)?)\s*(s|m|h|d|w)/gi)) {
    matched = true;
    const v = parseFloat(m[1]);
    const u = m[2].toLowerCase();
    if (u === "s") total += v / 60;
    else if (u === "m") total += v;
    else if (u === "h") total += v * 60;
    else if (u === "d") total += v * 1440;
    else if (u === "w") total += v * 10080;
  }
  return matched ? total : null;
}

function parsePct(str) {
  if (!str) return null;
  const m = str.match(/([\d.]+)\s*%/);
  return m ? parseFloat(m[1]) : null;
}

function countEmoji(str, emoji) {
  return str ? str.split(emoji).length - 1 : 0;
}

function extractCA(links) {
  for (const l of links) {
    const h = l.href;
    let m = h.match(/soulterminal\.ai\/token\/([1-9A-HJ-NP-Za-km-z]{32,48})/);
    if (m) return m[1];
    m = h.match(/solscan\.io\/token\/([1-9A-HJ-NP-Za-km-z]{32,48})/);
    if (m) return m[1];
    m = h.match(/start=(?:15_etb_|ets_|fakevol_|ivb_bundle_|[a-z_]+_)([1-9A-HJ-NP-Za-km-z]{32,48})/);
    if (m) return m[1];
  }
  return null;
}

function parsePage(html) {
  const chunks = html.split(`data-post="${CHANNEL}/`).slice(1);
  const msgs = [];
  for (const chunk of chunks) {
    const id = parseInt(chunk.match(/^(\d+)"/)?.[1] || "", 10);
    if (!Number.isFinite(id)) continue;
    const time = chunk.match(/<time datetime="([^"]+)"/)?.[1] || null;
    const textMatch = chunk.match(/tgme_widget_message_text[^>]*>([\s\S]*?)<\/div>/);
    const rawHtml = textMatch ? textMatch[1] : "";
    const links = [];
    for (const m of rawHtml.matchAll(/<a[^>]*href="([^"]+)"[^>]*>([\s\S]*?)<\/a>/gi)) {
      links.push({
        href: decodeEntities(m[1]),
        label: decodeEntities(m[2].replace(/<[^>]+>/g, "")).trim(),
      });
    }
    const text = decodeEntities(rawHtml.replace(/<br\s*\/?>/gi, "\n").replace(/<[^>]+>/g, "")).trim();
    msgs.push({ id, time, text, links });
  }
  return msgs;
}

function parseEntrySignal(msg, recentTimestamps) {
  const t = msg.text;
  if (!t.includes("New Trending") || !t.includes("MC:")) return null;
  const ca = extractCA(msg.links);
  if (!ca) return null;

  const nameLine = t.split("\n")[0] || "";
  const tokenName = nameLine.replace(/^[^\w\u4e00-\u9fff$]*/u, "").replace(/\s*New Trending.*$/i, "").trim();
  const ageMin = parseAgeMinutes(t.match(/Age:\s*([^|\n]+)/i)?.[1]?.trim());
  const secLine = t.match(/Security:\s*([^\n]+)/i)?.[1] || "";
  const secOk = secLine.includes("✅") ? 1 : 0;

  const hasX = msg.links.some((l) => l.label === "X" || /x\.com|twitter\.com/i.test(l.href)) ? 1 : 0;
  const hasWeb = msg.links.some((l) => l.label === "WEB") ? 1 : 0;
  const hasTG = msg.links.some((l) => l.label === "TG" || (/t\.me|telegram\.me/i.test(l.href) && !/solearlytrending|soul_scanner|Soul_Sniper/i.test(l.href))) ? 1 : 0;

  const mcLine = t.match(/MC:\s*([^\n]+)/i)?.[1] || "";
  const mcMatch = mcLine.match(/\$[\d.,]+[KMB]?/gi) || [];
  const mc = parseMoney(mcMatch[0]);
  const athMc = parseMoney(mcMatch[1]);
  const liq = parseMoney(t.match(/Liq:\s*(\$[\d.,]+[KMB]?)/i)?.[1]);
  const vol1h = parseMoney(t.match(/Vol:\s*(?:1h:\s*)?(\$[\d.,]+[KMB]?)/i)?.[1]);
  const fakeMatch = t.match(/Fake:\s*(\$[\d.,]+[KMB]?)\s*\[([\d.]+)%\]/i);
  const fakePct = fakeMatch ? parseFloat(fakeMatch[2]) : null;
  const hodls = parseInt((t.match(/Hodls:\s*([\d,]+)/i)?.[1] || "").replace(/,/g, ""), 10);

  const bundleMatch = t.match(/Bundles:\s*(\d+)\s*•\s*([\d.]+)%\s*→\s*([\d.]+)%/i);
  const bundleCurrPct = bundleMatch ? parseFloat(bundleMatch[3]) : 0;

  const f20Idx = t.indexOf("First 20:");
  let first20Pct = null, first20DevPct = 0, mapDev = 0;
  if (f20Idx >= 0) {
    const f20Slice = t.slice(f20Idx).split("\n");
    first20Pct = parsePct(f20Slice[0]?.match(/First 20:\s*([\d.]+%)/i)?.[1]);
    first20DevPct = parsePct(f20Slice[0]?.match(/🛠\s*([\d.]+%)/)?.[1]) ?? 0;
    mapDev = countEmoji((f20Slice[1] || "") + (f20Slice[2] || ""), "🛠");
  }

  const devMatch = t.match(/Dev:\s*([\d.]+)\s*SOL\s*\|\s*([\d.]+)%/i);
  const devSol = devMatch ? parseFloat(devMatch[1]) : null;
  const devHoldPct = devMatch ? parseFloat(devMatch[2]) : null;
  const devBundledPct = parsePct(t.match(/Bundled:\s*([\d.]+%)/i)?.[1]);
  const devSoldPct = parsePct(t.match(/Sold:\s*([\d.]+%)/i)?.[1]);
  const devAirdropsPct = parsePct(t.match(/Airdrops:\s*([\d.]+%)/i)?.[1]);

  const dt = new Date(msg.time);
  const tsMs = dt.getTime();
  const callsLast30m = recentTimestamps.filter((x) => tsMs - x <= 30 * 60000 && x < tsMs).length;

  return {
    id: msg.id,
    time: msg.time,
    tsMs,
    utcHour: dt.getUTCHours(),
    tokenName,
    ca,
    ageMin,
    secOk,
    hasX,
    hasWeb,
    hasTG,
    socialCount: hasX + hasWeb + hasTG,
    mc,
    athMc,
    liq,
    vol1h,
    fakePct,
    hodls: Number.isFinite(hodls) ? hodls : null,
    bundleCurrPct,
    first20Pct,
    first20DevPct,
    mapDev,
    devSol,
    devHoldPct,
    devBundledPct,
    devSoldPct,
    devAirdropsPct,
    liqMcRatio: mc && liq ? liq / mc : null,
    mcAthRatio: mc && athMc && athMc > 0 ? mc / athMc : null,
    volLiqRatio: liq && vol1h ? vol1h / liq : null,
    callsLast30m,
  };
}

// LIVE Helius launch-minute early-buyer + burner parent/vault cluster check!
async function checkHeliusCluster(ca) {
  if (!HELIUS_KEY) return null;
  try {
    const r = await fetch(
      `https://api.helius.xyz/v0/addresses/${ca}/transactions?api-key=${HELIUS_KEY}&limit=80&sort-order=asc`,
      { signal: AbortSignal.timeout(12000) }
    );
    if (!r.ok) return null;
    const txs = await r.json();
    const smartHits = new Set();
    const pvHits = new Set();
    for (const tx of txs) {
      const checkAddr = (addr) => {
        if (!addr) return;
        if (EARLY_SMART.has(addr)) smartHits.add(addr);
        if (PRIVATE_PARENTS.has(addr) || SHARED_VAULTS.has(addr) || ALL_PARENTS.has(addr)) pvHits.add(addr);
      };
      checkAddr(tx.feePayer);
      for (const tt of tx.tokenTransfers || []) {
        if (tt.mint === ca) checkAddr(tt.toUserAccount);
      }
    }
    return {
      smartHits: [...smartHits].map((w) => {
        const info = EARLY_SMART.get(w);
        return { wallet: w, wins: info.wins, losses: info.losses };
      }),
      pvHits: [...pvHits],
      totalCluster: new Set([...smartHits, ...pvHits]).size,
    };
  } catch {
    return null;
  }
}

async function fetchDexSnapshot(ca) {
  try {
    const res = await fetch(`https://api.dexscreener.com/latest/dex/tokens/${ca}`, {
      signal: AbortSignal.timeout(8000),
    });
    if (!res.ok) return null;
    const data = await res.json();
    const pair = (data.pairs || []).sort((a, b) => (b.liquidity?.usd || 0) - (a.liquidity?.usd || 0))[0];
    if (!pair) return null;
    return {
      dexId: pair.dexId,
      priceUsd: pair.priceUsd,
      fdv: pair.fdv,
      liqUsd: pair.liquidity?.usd,
      vol5m: pair.volume?.m5,
      buys5m: pair.txns?.m5?.buys,
      sells5m: pair.txns?.m5?.sells,
      pairUrl: pair.url,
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
  } catch (e) {
    console.error("TG alert error:", e.message);
  }
}

async function main() {
  const once = process.argv.includes("--once");
  let seen = new Set();
  if (fs.existsSync(SEEN_FILE) && !once) {
    seen = new Set(JSON.parse(fs.readFileSync(SEEN_FILE, "utf8")));
  }
  const recentTimestamps = [];

  console.log(`Live Watcher started for @${CHANNEL} (poll every ${POLL_MS / 1000}s)`);
  console.log(`Cluster DB: ${EARLY_SMART.size} Early Smart | ${PRIVATE_PARENTS.size} Private Parents | ${SHARED_VAULTS.size} Shared Vaults | ${ALL_PARENTS.size} All Parents`);
  console.log(`Helius Live Check: ${HELIUS_KEY ? "ENABLED" : "OFF"} | Telegram Alert: ${BOT_TOKEN && CHAT_ID ? "ENABLED" : "OFF"}`);

  const tick = async () => {
    try {
      const res = await fetch(`https://t.me/s/${CHANNEL}`, {
        headers: { "User-Agent": "Mozilla/5.0" },
        signal: AbortSignal.timeout(12000),
      });
      if (!res.ok) return;
      const html = await res.text();
      const msgs = parsePage(html);
      const isSeed = seen.size === 0;
      let newCount = 0;

      for (const m of msgs) {
        if (seen.has(m.id)) continue;
        seen.add(m.id);

        const sig = parseEntrySignal(m, recentTimestamps);
        if (!sig) continue;
        recentTimestamps.push(sig.tsMs);

        if (isSeed && m.id < msgs[msgs.length - 1].id - 15) continue;

        const { score, tier: baseTier, reasons } = scoreSignal(sig);
        const [cluster, dex] = await Promise.all([
          checkHeliusCluster(sig.ca),
          baseTier === "HIGH" || baseTier === "WATCH" ? fetchDexSnapshot(sig.ca) : null,
        ]);

        const cCount = cluster?.totalCluster || 0;
        const sCount = cluster?.smartHits?.length || 0;
        const isUltra = baseTier === "HIGH" && cCount >= 1;
        const finalTier = isUltra ? "ULTRA" : baseTier;

        const record = { ...sig, score, tier: finalTier, baseTier, reasons, cluster, dex, loggedAt: new Date().toISOString() };
        fs.appendFileSync(OUT_FILE, JSON.stringify(record) + "\n");
        newCount++;

        const badge =
          finalTier === "ULTRA" ? "🔥 ULTRA"
          : finalTier === "HIGH" ? "🟢 HIGH"
          : finalTier === "WATCH" ? "🟡 WATCH"
          : finalTier === "NEUTRAL" ? "⚪ NEUTRAL"
          : "🔴 SKIP";

        console.log(`\n[${badge}] Score ${score}/100 | ${sig.tokenName} | MC $${((sig.mc || 0) / 1000).toFixed(1)}K | Cluster: ${cCount} (smart=${sCount}, pv=${cluster?.pvHits?.length || 0})`);
        console.log(`  CA: ${sig.ca}`);
        console.log(`  Why: ${reasons.join(" | ")}`);
        if (sCount > 0) {
          console.log(`  🧠 EARLY SMART CLUSTER: ${cluster.smartHits.map((w) => `${w.wallet.slice(0, 6)}..(${w.wins}W/${w.losses}L)`).join(", ")}`);
        }
        if ((cluster?.pvHits?.length || 0) > 0) {
          console.log(`  🏦 PARENT/VAULT MATCH: ${cluster.pvHits.map((a) => `${a.slice(0, 6)}..`).join(", ")}`);
        }
        if (dex) {
          console.log(`  Live Dex: $${dex.priceUsd} | 5m B/S: ${dex.buys5m}/${dex.sells5m} | ${dex.pairUrl}`);
        }

        if (finalTier === "ULTRA" && !isSeed) {
          const alertText =
            `🔥 ULTRA SIGNAL (Score ${score}/100 | Cluster ${cCount})\n` +
            `${sig.tokenName}\n` +
            `MC: $${((sig.mc || 0) / 1000).toFixed(1)}K | Liq: $${((sig.liq || 0) / 1000).toFixed(1)}K\n` +
            `Smart Wallets: ${sCount} | Parent/Vault: ${cluster?.pvHits?.length || 0}\n` +
            `CA: ${sig.ca}\n` +
            (dex ? `Dex: ${dex.pairUrl}` : `https://dexscreener.com/solana/${sig.ca}`);
          await sendTelegramAlert(alertText);
        }
      }

      if (seen.size > 2000) seen = new Set([...seen].slice(-1000));
      if (!once) fs.writeFileSync(SEEN_FILE, JSON.stringify([...seen]));
      if (newCount === 0 && once) console.log("No new trending signals in latest poll.");
    } catch (e) {
      console.error("Poll error:", e.message);
    }
  };

  await tick();
  if (!once) setInterval(tick, POLL_MS);
}

main();
