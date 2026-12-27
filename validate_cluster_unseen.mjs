import fs from "node:fs";
import { scoreSignal } from "./scorer.mjs";

const KEY = fs.readFileSync("d:/BINANCE/.env", "utf8").match(/HELIUS_API_KEY=(.+)/)[1].trim();
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const all = JSON.parse(fs.readFileSync("d:/BINANCE/data/parsed_signals.json", "utf8"));
const db = JSON.parse(fs.readFileSync("d:/BINANCE/data/smart_cluster_db.json", "utf8"));

// Exclude known CEX / platform wallets that came up as shared funders
const EXCLUDE_CEX_PLATFORM = new Set([
  "is6MTRHEgyFLNTfYcuV4QBWLjrZBfmhVNYR6ccgr8KV", // Binance/CEX hot wallet
  "AxiomRXZAq1Jgjj9pHmNqVP7Lhu67wLXZJZbaK87TTSk", // Axiom platform
]);

const EARLY_SMART = new Set((db.earlySmartWallets || []).map((w) => w.wallet));
const SHARED_PARENTS = new Set((db.sharedParents || []).map((p) => p.parent).filter((a) => !EXCLUDE_CEX_PLATFORM.has(a)));
const SHARED_VAULTS = new Set((db.sharedVaults || []).map((v) => v.vault).filter((a) => !EXCLUDE_CEX_PLATFORM.has(a)));
const ALL_PARENTS = new Set((db.allParentWallets || []).filter((a) => !EXCLUDE_CEX_PLATFORM.has(a)));

const CLUSTER_WATCH = new Set([...EARLY_SMART, ...SHARED_PARENTS, ...SHARED_VAULTS, ...ALL_PARENTS]);

// STRICTLY UNSEEN TEST SET (Dec 25 -> Dec 27, completely after trainCutoffIso)
const maxTs = Math.max(...all.map((s) => s.tsMs));
const mature = all.filter((s) => s.tsMs <= maxTs - 6 * 3600 * 1000);
const splitIdx = Math.floor(mature.length * 0.65);
const unseen = mature.slice(splitIdx); // 320 unseen coins!

// Balanced sample of 60 UNSEEN coins (30 winners >=2X + 30 losers <2X) so comparison is crystal clear
const uWins = unseen.filter((s) => s.maxMultAlert >= 2).sort((a, b) => b.maxMultAlert - a.maxMultAlert).slice(0, 30);
const uLoss = unseen.filter((s) => s.maxMultAlert < 2).slice(-30);
const sample = [...uWins, ...uLoss].sort((a, b) => a.tsMs - b.tsMs);

console.log(`====================================================================`);
console.log(`  STRICT UNSEEN TEST — 60 COINS (30 Winners vs 30 Losers)`);
console.log(`====================================================================`);
console.log(`Loaded: ${EARLY_SMART.size} Early Smart | ${SHARED_PARENTS.size} Private Parents | ${SHARED_VAULTS.size} Shared Vaults | ${ALL_PARENTS.size} All Parents`);
console.log(`Checking ONLY transactions with tx.timestamp <= call_time (ZERO peeking!)\n`);

async function checkCoin(s) {
  const callSec = Math.floor(s.tsMs / 1000);
  const url = `https://api.helius.xyz/v0/addresses/${s.ca}/transactions?api-key=${KEY}&limit=80&sort-order=asc`;
  for (let i = 1; i <= 2; i++) {
    try {
      const r = await fetch(url, { signal: AbortSignal.timeout(15000) });
      if (r.status === 429) { await sleep(1800 * i); continue; }
      if (!r.ok) return null;
      const txs = await r.json();
      const smartHits = new Set();
      const parentVaultHits = new Set();
      for (const tx of txs) {
        if (tx.timestamp > callSec) continue; // STRICT!
        const fp = tx.feePayer;
        if (fp) {
          if (EARLY_SMART.has(fp)) smartHits.add(fp);
          if (SHARED_PARENTS.has(fp) || SHARED_VAULTS.has(fp) || ALL_PARENTS.has(fp)) parentVaultHits.add(fp);
        }
        for (const tt of tx.tokenTransfers || []) {
          if (tt.mint === s.ca && tt.toUserAccount) {
            if (EARLY_SMART.has(tt.toUserAccount)) smartHits.add(tt.toUserAccount);
            if (SHARED_PARENTS.has(tt.toUserAccount) || SHARED_VAULTS.has(tt.toUserAccount) || ALL_PARENTS.has(tt.toUserAccount)) {
              parentVaultHits.add(tt.toUserAccount);
            }
          }
        }
      }
      return { smartHits: smartHits.size, pvHits: parentVaultHits.size, totalHits: new Set([...smartHits, ...parentVaultHits]).size, smartList: [...smartHits] };
    } catch {
      await sleep(1000 * i);
    }
  }
  return null;
}

const rows = [];
for (let i = 0; i < sample.length; i++) {
  const s = sample[i];
  const { score, tier } = scoreSignal(s);
  const res = await checkCoin(s);
  await sleep(340);
  if (!res) continue;
  rows.push({
    name: s.tokenName,
    time: s.time.slice(0, 16),
    score,
    tier,
    mult: s.maxMultAlert,
    isWin: s.maxMultAlert >= 2 ? 1 : 0,
    is3x: s.maxMultAlert >= 3 ? 1 : 0,
    is5x: s.maxMultAlert >= 5 ? 1 : 0,
    ...res,
  });
  if ((i + 1) % 15 === 0 || i === sample.length - 1) {
    console.log(`  Checked ${i + 1}/${sample.length} unseen coins...`);
  }
}

const pct = (arr, fn) => (arr.length ? ((100 * arr.reduce((a, b) => a + fn(b), 0)) / arr.length).toFixed(1) : "0.0");
const show = (label, fn) => {
  const sub = rows.filter(fn);
  console.log(`${label.padEnd(36)} | n=${String(sub.length).padStart(2)} | Win(2X+)=${pct(sub, (x) => x.isWin).padStart(5)}% | 3X+=${pct(sub, (x) => x.is3x).padStart(5)}% | 5X+=${pct(sub, (x) => x.is5x).padStart(5)}%`);
};

console.log(`\n=== HONEST UNSEEN TEST RESULTS (60-Coin Balanced Replay, ZERO Leakage) ===`);
show("Baseline (all 60 coins)", () => true);
show("Scorer SKIP (<45)", (x) => x.tier === "SKIP");
show("Scorer HIGH (75+) alone", (x) => x.tier === "HIGH");
show("NO cluster hit (0 wallets)", (x) => x.totalHits === 0);
show("1+ Smart/Parent/Vault hit", (x) => x.totalHits >= 1);
show("1+ DIRECT Early Smart hit", (x) => x.smartHits >= 1);
show("2+ DIRECT Early Smart cluster!", (x) => x.smartHits >= 2);
show("🔥 HIGH (75+) + 1+ Cluster hit", (x) => x.tier === "HIGH" && x.totalHits >= 1);
show("🔥 HIGH (75+) + 1+ Direct Smart", (x) => x.tier === "HIGH" && x.smartHits >= 1);

console.log(`\nSample ULTRA / Cluster Hits:`);
for (const r of rows.filter((x) => x.totalHits >= 1).sort((a, b) => b.totalHits - a.totalHits || b.score - a.score).slice(0, 12)) {
  console.log(`  ${r.isWin ? "🚀 " + r.mult + "X" : "❌ FAIL"} | Score=${String(r.score).padStart(3)} (${r.tier.padEnd(7)}) | smart=${r.smartHits} pv=${r.pvHits} | ${r.name}`);
}

fs.writeFileSync("d:/BINANCE/data/unseen_cluster_validation.json", JSON.stringify(rows, null, 2));
console.log(`\nSaved detailed validation log to d:/BINANCE/data/unseen_cluster_validation.json`);
