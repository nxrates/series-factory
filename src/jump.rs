//! Jump threshold pieces shared by `continuity-check` (reference sigma) and
//! `onchain-backfill` (USDT/USDS bridge gate): one definition of the realized
//! volatility behind `K * sigma * sqrt(t)`.

use nxr_sdk::shard::MS_PER_DAY;

/// Realized daily volatility (log units per sqrt(day)) of a series sampled every
/// `step_ms` over `[start, end]`: RMS of the step log returns scaled by the step in
/// days. Stops at the first missing sample; `None` without a sample at `start` or
/// without a nonzero return.
pub fn sigma_daily(mid_at: impl Fn(i64) -> Option<f64>, step_ms: i64, start: i64, end: i64) -> Option<f64> {
    if step_ms <= 0 || end <= start {
        return None;
    }
    let (mut sum_r2, mut sum_t) = (0.0f64, 0.0f64);
    let mut t = start;
    let mut prev = mid_at(t)?;
    while t + step_ms <= end {
        t += step_ms;
        let Some(cur) = mid_at(t) else { break };
        if prev > 0.0 && cur > 0.0 {
            let r = (cur / prev).ln();
            sum_r2 += r * r;
            sum_t += step_ms as f64 / MS_PER_DAY as f64;
        }
        prev = cur;
    }
    (sum_t > 0.0 && sum_r2 > 0.0).then(|| (sum_r2 / sum_t).sqrt())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alternating_returns_give_rms_over_dt() {
        // +-2e-5 log moves every minute: sigma^2 = 4e-10 * 1440.
        let px = |t: i64| Some(if (t / 60_000) % 2 == 0 { 1.0 } else { 2e-5f64.exp() });
        let s = sigma_daily(px, 60_000, 0, MS_PER_DAY).unwrap();
        assert!((s - (4e-10f64 * 1440.0).sqrt()).abs() < 1e-12, "{s}");
        assert!(sigma_daily(|_| Some(1.0), 60_000, 0, MS_PER_DAY).is_none(), "flat");
        assert!(sigma_daily(|_| None, 60_000, 0, MS_PER_DAY).is_none(), "no start sample");
        assert!(sigma_daily(px, 0, 0, MS_PER_DAY).is_none(), "step 0");
    }
}
