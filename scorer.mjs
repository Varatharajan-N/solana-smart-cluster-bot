// Shared zero-leakage scoring engine derived from solearlytrending empirical analysis.
// Every feature used here is known AT THE EXACT SECOND the Telegram Entry Signal is posted.

export function scoreSignal(s) {
  let score = 50; // Neutral baseline
  const reasons = [];

  // 1. Security check (+10 / -8)
  if (s.secOk === 1) {
    score += 10;
    reasons.push("+10 Security ✅");
  } else {
    score -= 8;
    reasons.push("-8 Security 🚨/⚠️");
  }

  // 2. Bundle Sweet Spot (CRITICAL non-obvious finding!)
  // 0% bundles = dead/exited trap (11.9% 2X, 0% on test)
  // 2.7% - 10.4% = highest conviction (38.6% 2X, 8.8% 5X)
  // 10.5% - 24.8% = strong (33.3% 2X, 9.6% 5X)
  if (s.bundleCurrPct === 0) {
    score -= 22;
    reasons.push("-22 Bundle 0% (dead trap)");
  } else if (s.bundleCurrPct >= 2.5 && s.bundleCurrPct <= 12) {
    score += 12;
    reasons.push(`+12 Bundle sweet spot (${s.bundleCurrPct}%)`);
  } else if (s.bundleCurrPct > 12 && s.bundleCurrPct <= 25) {
    score += 6;
    reasons.push(`+6 Bundle healthy (${s.bundleCurrPct}%)`);
  } else if (s.bundleCurrPct > 35) {
    score -= 8;
    reasons.push(`-8 Bundle heavy (${s.bundleCurrPct}%)`);
  }

  // 3. Dev Wallet Quality (consistent across Train AND Test!)
  if (s.devSol !== null) {
    if (s.devSol <= 5) {
      score += 12;
      reasons.push(`+12 Dev low SOL (${s.devSol})`);
    } else if (s.devSol >= 20) {
      score -= 8;
      reasons.push(`-8 Dev high SOL (${s.devSol})`);
    }
  }
  if (s.devAirdropsPct === 0 && s.devSol !== null && s.devSol <= 5) {
    score += 6;
    reasons.push("+6 Clean dev (0% airdrop & <=5 SOL)");
  }
  if (s.devSoldPct !== null && s.devSoldPct >= 15) {
    score -= 8;
    reasons.push(`-8 Dev dumped (${s.devSoldPct}%)`);
  }
  if (s.devBundledPct !== null && s.devBundledPct >= 20) {
    score -= 6;
    reasons.push(`-6 Dev heavy bundle (${s.devBundledPct}%)`);
  }

  // 4. First-20 Holder Structure (consistent Train & Test!)
  if (s.first20Pct !== null) {
    if (s.first20Pct <= 35) {
      score += 8;
      reasons.push(`+8 Distributed First20 (${s.first20Pct}%)`);
    } else if (s.first20Pct > 55) {
      score -= 8;
      reasons.push(`-8 Concentrated First20 (${s.first20Pct}%)`);
    }
  }
  if (s.first20DevPct !== null && s.first20DevPct >= 10) {
    score -= 8;
    reasons.push(`-8 High First20 dev (${s.first20DevPct}%)`);
  }
  if (s.mapDev >= 2) {
    score -= 6;
    reasons.push(`-6 Multiple dev wallets in top20 (${s.mapDev})`);
  }

  // 5. Volume / Liquidity Velocity (37.7% 2X & 10.1% 5X in top quartile!)
  if (s.volLiqRatio !== null) {
    if (s.volLiqRatio >= 3.7) {
      score += 10;
      reasons.push(`+10 Strong Vol/Liq (${s.volLiqRatio.toFixed(1)}x)`);
    } else if (s.volLiqRatio >= 1.5 && s.volLiqRatio < 2.4) {
      score -= 5;
      reasons.push(`-5 Weak Vol/Liq (${s.volLiqRatio.toFixed(1)}x)`);
    }
  }

  // 6. Entry vs ATH Drawdown (pullback beats buying exact top!)
  if (s.mcAthRatio !== null && s.mcAthRatio <= 0.83) {
    score += 7;
    reasons.push(`+7 Pullback entry (${Math.round(s.mcAthRatio * 100)}% of ATH)`);
  }

  // 7. Channel Meta — Call Density (calm periods beat spam bursts!)
  if (s.callsLast30m !== undefined) {
    if (s.callsLast30m <= 2) {
      score += 6;
      reasons.push(`+6 Calm channel (${s.callsLast30m} calls/30m)`);
    } else if (s.callsLast30m >= 7) {
      score -= 5;
      reasons.push(`-5 Spam burst (${s.callsLast30m} calls/30m)`);
    }
  }

  // 8. Socials
  if (s.socialCount >= 2) {
    score += 5;
    reasons.push(`+5 Socials (${s.socialCount})`);
  }

  // 9. UTC Session Timing (subtle edge)
  if (s.utcHour >= 0 && s.utcHour < 4 || s.utcHour >= 8 && s.utcHour < 12) {
    score += 4;
    reasons.push(`+4 Strong session (${s.utcHour}:00 UTC)`);
  } else if (s.utcHour >= 20 && s.utcHour < 24) {
    score -= 4;
    reasons.push(`-4 Weak session (${s.utcHour}:00 UTC)`);
  }

  const finalScore = Math.max(0, Math.min(100, Math.round(score)));
  let tier = "SKIP";
  if (finalScore >= 75) tier = "HIGH";
  else if (finalScore >= 60) tier = "WATCH";
  else if (finalScore >= 45) tier = "NEUTRAL";

  return { score: finalScore, tier, reasons };
}
