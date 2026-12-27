import fs from "node:fs";

const KEY = fs.readFileSync("d:/BINANCE/.env", "utf8").match(/HELIUS_API_KEY=(.+)/)[1].trim();
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const OUT_FILE = "d:/BINANCE/data/smart_cluster_db.json";

const all = JSON.parse(fs.readFileSync("d:/BINANCE/data/parsed_signals.json", "utf8"));
const maxTs = Math.max(...all.map((s) => s.tsMs));
const mature = all.filter((s) => s.tsMs <= maxTs - 6 * 3600 * 1000);

// Strict TIME SPLIT: first 65% = DISCOVERY (TRAIN), last 35% = UNSEEN TEST (NEVER touched here!)
const splitIdx = Math.floor(mature.length * 0.65);
const train = mature.slice(0, splitIdx);

const trainWinners = train
  .filter((s) => s.maxMultAlert >= 5)
  .sort((a, b) => b.maxMultAlert - a.maxMultAlert);

const trainLosers = train
  .filter((s) => s.maxMultAlert < 2)
  .slice(-trainWinners.length); // Matched count from same period

console.log(`================================================================`);
console.log(`  FULL BURNER-CLUSTER & EARLY-BUYER DB BUILD (TRAIN SPLIT ONLY)`);
console.log(`================================================================`);
console.log(`TRAIN winners (5X-40X) : ${trainWinners.length}`);
console.log(`TRAIN losers  (<2X)    : ${trainLosers.length}`);
console.log(`UNSEEN TEST held out   : ${mature.length - splitIdx} coins (NOT touched!)\n`);

// Known infra / fee / tip / program addresses to exclude
const EXCLUDE_INFRA = new Set([
  "11111111111111111111111111111111",
  "5Q544fKrFoe6tsEbD7S8EmxGTJYAKtTVhAW5Q5pge4j1",
  "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8",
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

async function heliusTx(addr, qs, retries = 3) {
  const url = `https://api.helius.xyz/v0/addresses/${addr}/transactions?api-key=${KEY}&${qs}`;
  for (let i = 1; i <= retries; i++) {
    try {
      const r = await fetch(url, { signal: AbortSignal.timeout(18000) });
      if (r.status === 429) {
        await sleep(2200 * i);
        continue;
      }
      if (!r.ok) return null;
      return await r.json();
    } catch {
      if (i === retries) return null;
      await sleep(1500 * i);
    }
  }
  return null;
}

const walletStats = new Map(); // wallet -> { wins: Set, losses: Set, labels: [] }

async function scanGroup(list, isWin) {
  let ok = 0;
  for (let i = 0; i < list.length; i++) {
    const s = list[i];
    const callSec = Math.floor(s.tsMs / 1000);
    const txs = await heliusTx(s.ca, "limit=80&sort-order=asc");
    if (txs) {
      ok++;
      const buyers = new Set();
      for (const tx of txs) {
        // STRICT: only buyers BEFORE the Telegram call timestamp!
        if (tx.timestamp > callSec) continue;
        const fp = tx.feePayer;
        if (!fp || EXCLUDE_INFRA.has(fp)) continue;
        const gotToken = (tx.tokenTransfers || []).some(
          (tt) => tt.mint === s.ca && tt.toUserAccount === fp && (tt.tokenAmount || 0) > 0
        );
        if (gotToken) buyers.add(fp);
      }
      for (const b of buyers) {
        if (!walletStats.has(b)) walletStats.set(b, { wins: new Set(), losses: new Set(), labels: [] });
        const st = walletStats.get(b);
        if (isWin) {
          if (!st.wins.has(s.ca)) {
            st.wins.add(s.ca);
            st.labels.push(`${s.tokenName}(${s.maxMultAlert}X)`);
          }
        } else {
          st.losses.add(s.ca);
        }
      }
    }
    if ((i + 1) % 10 === 0 || i === list.length - 1) {
      console.log(`  [${isWin ? "TRAIN WIN" : "TRAIN LOSS"}] ${i + 1}/${list.length} scanned (ok=${ok})`);
    }
    await sleep(340);
  }
  return ok;
}

async function main() {
  const winOk = await scanGroup(trainWinners, true);
  const loseOk = await scanGroup(trainLosers, false);

  const allRepeat = [];
  for (const [wallet, st] of walletStats.entries()) {
    const w = st.wins.size;
    const l = st.losses.size;
    if (w >= 2) {
      allRepeat.push({
        wallet,
        wins: w,
        losses: l,
        winRate: parseFloat(((100 * w) / (w + l)).toFixed(1)),
        coins: st.labels,
      });
    }
  }
  allRepeat.sort((a, b) => b.wins - a.wins || b.winRate - a.winRate);

  // High-purity early smart wallets: >=2 wins, <=1 loss (winRate >= 66.7%)
  const earlySmart = allRepeat.filter((w) => w.wins >= 2 && w.losses <= 1 && w.winRate >= 66.7);

  console.log(`\n=== PHASE 1 RESULT ===`);
  console.log(`Scanned: ${winOk}/${trainWinners.length} winners | ${loseOk}/${trainLosers.length} losers`);
  console.log(`Total unique pre-call early buyers : ${walletStats.size}`);
  console.log(`Bought 2+ TRAIN winners            : ${allRepeat.length}`);
  console.log(`High-purity early smart (>=66.7%)  : ${earlySmart.length}\n`);

  for (const e of earlySmart.slice(0, 15)) {
    console.log(`  ✅ ${e.wins}W/${e.losses}L (${e.winRate}%) | ${e.wallet} | ${e.coins.slice(0, 4).join(", ")}`);
  }

  // === PHASE 2: Trace 1-Hop Funding Parent & Profit Vault for every High-Purity Early Smart Wallet ===
  const toTrace = earlySmart.slice(0, 60); // cap safely at 60 wallets
  console.log(`\n=== PHASE 2: Tracing Burner Parent / Vault Family Tree for ${toTrace.length} Early Smart Wallets ===`);

  const parentMap = new Map(); // parent -> Set(wallets)
  const vaultMap = new Map();  // vault -> Set(wallets)
  const familyTree = [];

  for (let i = 0; i < toTrace.length; i++) {
    const sw = toTrace[i];
    const addr = sw.wallet;
    const asc = await heliusTx(addr, "limit=12&sort-order=asc");
    await sleep(300);
    const desc = await heliusTx(addr, "limit=15&sort-order=desc");
    await sleep(300);

    const funders = new Map();
    for (const tx of asc || []) {
      for (const nt of tx.nativeTransfers || []) {
        if (nt.toUserAccount === addr && nt.fromUserAccount && nt.fromUserAccount !== addr && !EXCLUDE_INFRA.has(nt.fromUserAccount)) {
          const sol = (nt.amount || 0) / 1e9;
          if (sol >= 0.05) funders.set(nt.fromUserAccount, (funders.get(nt.fromUserAccount) || 0) + sol);
        }
      }
    }

    const vaults = new Map();
    for (const tx of desc || []) {
      for (const nt of tx.nativeTransfers || []) {
        if (nt.fromUserAccount === addr && nt.toUserAccount && nt.toUserAccount !== addr && !EXCLUDE_INFRA.has(nt.toUserAccount)) {
          const sol = (nt.amount || 0) / 1e9;
          if (sol >= 0.1) vaults.set(nt.toUserAccount, (vaults.get(nt.toUserAccount) || 0) + sol);
        }
      }
    }

    const topFunders = [...funders.entries()].sort((a, b) => b[1] - a[1]).slice(0, 2);
    const topVaults = [...vaults.entries()].sort((a, b) => b[1] - a[1]).slice(0, 2);

    for (const [p] of topFunders) {
      if (!parentMap.has(p)) parentMap.set(p, new Set());
      parentMap.get(p).add(addr);
    }
    for (const [v] of topVaults) {
      if (!vaultMap.has(v)) vaultMap.set(v, new Set());
      vaultMap.get(v).add(addr);
    }

    familyTree.push({
      ...sw,
      funders: topFunders.map(([a, s]) => ({ addr: a, sol: Number(s.toFixed(3)) })),
      vaults: topVaults.map(([a, s]) => ({ addr: a, sol: Number(s.toFixed(3)) })),
    });

    if ((i + 1) % 10 === 0 || i === toTrace.length - 1) {
      console.log(`  [Phase 2] ${i + 1}/${toTrace.length} wallets traced`);
    }
  }

  const sharedParents = [...parentMap.entries()]
    .filter(([, s]) => s.size >= 2)
    .map(([parent, s]) => ({ parent, children: [...s], count: s.size }))
    .sort((a, b) => b.count - a.count);

  const sharedVaults = [...vaultMap.entries()]
    .filter(([, s]) => s.size >= 2)
    .map(([vault, s]) => ({ vault, sources: [...s], count: s.size }))
    .sort((a, b) => b.count - a.count);

  // All 1-hop parent wallets (excluding super-common ones later if >10 children = likely CEX!)
  const singleParents = [...parentMap.entries()]
    .filter(([, s]) => s.size <= 10)
    .map(([parent, s]) => ({ parent, children: [...s], count: s.size }));

  console.log(`\nShared FUNDING Parents (2+ early smart wallets): ${sharedParents.length}`);
  for (const p of sharedParents.slice(0, 10)) {
    console.log(`  🏦 PARENT (${p.count} children): ${p.parent}`);
  }
  console.log(`\nShared PROFIT Vaults (2+ early smart wallets): ${sharedVaults.length}`);
  for (const v of sharedVaults.slice(0, 10)) {
    console.log(`  💰 VAULT  (${v.count} sources): ${v.vault}`);
  }

  const db = {
    generatedAt: new Date().toISOString(),
    splitInfo: {
      trainWinners: trainWinners.length,
      trainLosers: trainLosers.length,
      unseenTestHeldOut: mature.length - splitIdx,
      trainCutoffIso: train[train.length - 1]?.time,
    },
    earlySmartWallets: familyTree,
    allParentWallets: singleParents.map((p) => p.parent),
    sharedParents,
    sharedVaults,
    allRepeatCount: allRepeat.length,
  };
  fs.writeFileSync(OUT_FILE, JSON.stringify(db, null, 2));
  console.log(`\nSaved unified Smart Cluster DB to ${OUT_FILE}`);
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
