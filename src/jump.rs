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

/// [`sigma_daily`] over a gappy series (a live root with holes): a step with a missing
/// endpoint is skipped, not a stop. Returns `(sigma, steps used)`; `None` when under
/// `min_cover` of the steps in `[start, end]` have both endpoints, or every return is zero.
pub fn sigma_daily_sparse(mid_at: impl Fn(i64) -> Option<f64>, step_ms: i64, start: i64, end: i64, min_cover: f64) -> Option<(f64, usize)> {
    if step_ms <= 0 || end <= start {
        return None;
    }
    let (mut sum_r2, mut used, mut steps) = (0.0f64, 0usize, 0usize);
    let mut t = start;
    let mut prev = mid_at(t).filter(|v| *v > 0.0);
    while t + step_ms <= end {
        t += step_ms;
        steps += 1;
        let cur = mid_at(t).filter(|v| *v > 0.0);
        if let (Some(a), Some(b)) = (prev, cur) {
            let r = (b / a).ln();
            sum_r2 += r * r;
            used += 1;
        }
        prev = cur;
    }
    let dt = used as f64 * step_ms as f64 / MS_PER_DAY as f64;
    (used as f64 >= min_cover * steps as f64 && used > 0 && sum_r2 > 0.0).then(|| ((sum_r2 / dt).sqrt(), used))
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

    #[test]
    fn sparse_sigma_skips_holes_and_needs_cover() {
        let px = |t: i64| Some(if (t / 60_000) % 2 == 0 { 1.0 } else { 2e-5f64.exp() });
        let want = (4e-10f64 * 1440.0).sqrt();
        let (s, n) = sigma_daily_sparse(px, 60_000, 0, MS_PER_DAY, 0.5).unwrap();
        assert!((s - want).abs() < 1e-12 && n == 1440, "{s} {n}");
        // a 6 h hole in the middle: same sigma from the rest, fewer steps
        let holed = |t: i64| (!(6 * 3_600_000..12 * 3_600_000).contains(&t)).then(|| px(t)).flatten();
        let (s, n) = sigma_daily_sparse(holed, 60_000, 0, MS_PER_DAY, 0.5).unwrap();
        assert!((s - want).abs() < 1e-12 && n < 1440 && n > 1000, "{s} {n}");
        assert!(sigma_daily(holed, 60_000, 0, MS_PER_DAY).map_or(true, |d| (d - want).abs() < 1e-12));
        // under the cover floor -> None
        assert!(sigma_daily_sparse(holed, 60_000, 0, MS_PER_DAY, 0.9).is_none());
        assert!(sigma_daily_sparse(|_| Some(1.0), 60_000, 0, MS_PER_DAY, 0.5).is_none(), "flat");
    }
}
