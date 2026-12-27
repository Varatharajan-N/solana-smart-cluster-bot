import fs from "node:fs";
import { scoreSignal } from "./scorer.mjs";

const all = JSON.parse(fs.readFileSync("d:/BINANCE/data/parsed_signals.json", "utf8"));
const maxTs = Math.max(...all.map((s) => s.tsMs));
const data = all.filter((s) => s.tsMs <= maxTs - 6 * 3600 * 1000);

const splitIdx = Math.floor(data.length * 0.65);
const train = data.slice(0, splitIdx);
const test = data.slice(splitIdx);

const is2x = (s) => (s.maxMultAlert >= 2 ? 1 : 0);
const is3x = (s) => (s.maxMultAlert >= 3 ? 1 : 0);
const is5x = (s) => (s.maxMultAlert >= 5 ? 1 : 0);
const is10x = (s) => (s.maxMultAlert >= 10 ? 1 : 0);
const pct = (arr, fn) => (arr.length ? (100 * arr.reduce((a, b) => a + fn(b), 0)) / arr.length : 0);

// Conservative EV simulation: SL = -45%, TP = +100% (2X), no extra credit for 3X/5X beyond 2X!
function simEv2x(arr) {
  if (!arr.length) return 0;
  const w = pct(arr, is2x) / 100;
  return w * 1.0 - (1 - w) * 0.45;
}

// Trailing/partial EV: if 2X hit, assume avg realized +1.5x (taking partial + letting runner go); else -0.45x
function simEvRunner(arr) {
  if (!arr.length) return 0;
  let total = 0;
  for (const s of arr) {
    if (s.maxMultAlert >= 5) total += 2.6;
    else if (s.maxMultAlert >= 3) total += 1.6;
    else if (s.maxMultAlert >= 2) total += 0.9;
    else total -= 0.45;
  }
  return total / arr.length;
}

function report(label, arr) {
  console.log(`\n=== ${label} (n=${arr.length} | baseline 2X=${pct(arr, is2x).toFixed(1)}% 3X=${pct(arr, is3x).toFixed(1)}% 5X=${pct(arr, is5x).toFixed(1)}%) ===`);
  console.log(`Tier          |  n  |  2X%  |  3X%  |  5X%  | 10X%  | EV(2X TP/-45%SL) | EV(tiered)`);
  console.log(`--------------+-----+-------+-------+-------+-------+------------------+-----------`);
  const scored = arr.map((s) => ({ ...s, ...scoreSignal(s) }));
  for (const t of ["SKIP", "NEUTRAL", "WATCH", "HIGH"]) {
    const sub = scored.filter((s) => s.tier === t);
    const ev2 = simEv2x(sub);
    const evr = simEvRunner(sub);
    console.log(
      `${t.padEnd(13)} | ${String(sub.length).padStart(3)} | ${pct(sub, is2x).toFixed(1).padStart(4)}% | ${pct(sub, is3x).toFixed(1).padStart(4)}% | ${pct(sub, is5x).toFixed(1).padStart(4)}% | ${pct(sub, is10x).toFixed(1).padStart(4)}% | ${(ev2 >= 0 ? "+" : "") + (ev2 * 100).toFixed(1).padStart(6)}%         | ${(evr >= 0 ? "+" : "") + (evr * 100).toFixed(1).padStart(6)}%`
    );
  }
}

report("TRAIN SET (Dec 21 -> Dec 25)", train);
report("UNSEEN TEST SET (Dec 25 -> Dec 27)", test);
report("ALL DATA (Dec 21 -> Dec 27)", data);
