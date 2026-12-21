//! continuity-check — per-series continuity assertions over sharded `.idx`.
//!
//! Enforces, over each `--ticker-id` and `[--from, --to]`:
//!   * timestamps strictly increasing in shard order (no duplicate, no out-of-order);
//!   * no gap > `--max-gap-ms` (default 60 s; `--curve-max-gap-ms` 300 s for
//!     `--curve-only-ticker` / `--curve-all` Curve-only legs), including the
//!     leading/trailing edge to the requested range;
//!   * no run of identical `(mid, bid, ask)` spanning >= `--flat-min-ms` (60 s)
//!     unless EVERY row after the first carries `FLAG_HEARTBEAT_SENTINEL`
//!     (a liveness heartbeat from fresh legs, not a stale flat fill; a single
//!     legacy sentinel flag does not excuse the run);
//!   * no return jump > `K * sigma * sqrt(t)` versus a reference `.idx` series
//!     (`--ref-ticker-id` / `--ref-map`), over `--jump-step-ms` (60 s) windows.
//!     `sigma` is the reference series' realized daily volatility in log units
//!     (RMS of window returns scaled by `dt_days`), or `--jump-sigma`.
//!     `--jump-step-ms 0` (every consecutive row) requires `--jump-sigma`.
//!     A missing/empty/late reference (ref_missing > 0 or missing ref shards)
//!     fails the check — it never silently passes. Edge tolerance: a reference
//!     whose first row is at most max_gap after range/start (live per-day shards
//!     are stamped at cycle now, backfill rows start at day_start) is seeded from
//!     that first row; a later first row (> max_gap, e.g. 1 h) still fails.
//!   * `--jump-ref-lag-ms L` (default 0 = strict, unchanged): ONLY for a
//!     wrapped/on-chain series checked against a CEX reference (cbBTC vs BTC/USD):
//!     pool prices trade after the CEX, so a sharp 1-min CEX move shows up in the
//!     pool a window later. A step over K*sigma*sqrt(t) is excused iff the
//!     checked return matches the reference return over a LAGGED window
//!     `[t_prev - d1, t - d2]`, d2 in `[0, L]` on a 5 s grid (`L` itself
//!     included), `t - d2 >= t_prev - d1`, within the same threshold. That is
//!     the model "checked(t) = ref(t - d(t)), 0 <= d <= L" with ONE lag path:
//!     d1 is the lag the previous step ended on (d(t_prev)), so consecutive
//!     reference windows tile time and one CEX move can be claimed by at most
//!     one checked step. While d > 0 every step is matched on the lagged path
//!     (never on the unlagged window, which would skip `[t_prev - d, t_prev]`);
//!     a lag still open at the range end must not hide a reference move over
//!     the open tail. A bad print / spike / level shift, a second checked move
//!     reusing one CEX move, or a pool that follows a CEX wick and never comes
//!     back all still fail. Steps that fail the unlagged check but match the
//!     lagged path are reported as `lag_excused` (+ `lag_examples`).
//!   * `--seam-root R` (with a reference): the two steps straddling the range
//!     edges, `[start - step, start + step]` and `[end - step, end + step]`, are
//!     jump-checked too, the outside endpoint read from R's neighbour days
//!     (`from - 1`, `to + 1`; prod for a staging root). Each endpoint must have a
//!     row within max_gap before it, and the reference must cover the step: a
//!     missing neighbour, a gap or an uncovered reference is `seam_missing`. A
//!     failing seam step counts in `jumps_over_k` (`jump.seams` lists both).
//!     Without it the outer stitch (a whole edge day at a wrong level) is never
//!     compared with its neighbour.
//!
//!   * `--level-root L --level-bridge-id B` (r6): the LEVEL of the checked series against
//!     live data, which step and seam checks cannot see (a constant offset cancels in
//!     returns; the live|backfill stitches inside a partly live day are not range edges).
//!     On every `--jump-step-ms` grid point of the range where both sides are fresh
//!     (row within max_gap), `d = ln(checked / B) - ln(reference)`, the reference being
//!     the live series in L (`--level-ticker-id`, default the checked id) over B, or a
//!     `ts_ms,ratio` CSV (`--level-ref-csv`, an independent chain pool; held price, v3
//!     state only moves on a swap). BACKFILL-flagged rows in L are never a reference.
//!     Threshold `K * sigma * sqrt(step)`, sigma = realized vol of the LIVE ratio
//!     (series / B in L, i.e. the ratio to the bridge, not the bridge's own vol) over
//!     the `--level-sigma-days` (7) before `--from`, holes skipped (>= 50% cover). Fails
//!     (level.ok = false) on any |d| over it, no sigma, or no overlapping point. Reports
//!     mean / mean |d| / max |d| overall and per day, and every reference stitch (a
//!     point where the reference starts or stops being fresh: where a merge switches
//!     between live and backfill rows).
//!
//! Exit 0 clean, 1 violations. Read-only; safe on a live root copy.
//!
//! ```text
//! continuity-check --data-root /data --ticker-id 432566777467109376 \
//!   --from 2026-12-01 --to 2026-12-17 --max-gap-ms 60000 \
//!   --ref-root /data --ref-ticker-id 435315551398526976 --json
//! ```
use anyhow::{bail, Context, Result};
use chrono::NaiveDate;
use clap::Parser;
use nxr_sdk::ipc::record::IndexRecord;
use nxr_sdk::shard::{
    day_start_ms, idx_dir, list_shards, read_shard_aligned, ShardRecord, FLAG_HEARTBEAT_SENTINEL,
    FLAG_HISTORICAL_BACKFILL, MS_PER_DAY,
};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[derive(Parser, Debug)]
#[command(about = "Assert .idx continuity: ordered, no dup ts, gap, flat-fill or jump over K*sigma*sqrt(t).")]
struct Args {
    #[arg(long, default_value = "/data")]
    data_root: PathBuf,
    #[arg(long = "ticker-id")]
    ticker_ids: Vec<u64>,
    #[arg(long)]
    from: Option<NaiveDate>,
    #[arg(long)]
    to: Option<NaiveDate>,
    /// Max gap between consecutive rows (ms), and edge coverage to the range.
    #[arg(long, default_value_t = 60_000)]
    max_gap_ms: i64,
    /// Max gap (ms) for Curve-only legs (`--curve-only-ticker` / `--curve-all`).
    #[arg(long, default_value_t = 300_000)]
    curve_max_gap_ms: i64,
    /// Treat every requested ticker as Curve-only (300 s max gap).
    #[arg(long)]
    curve_all: bool,
    /// Ticker id whose only mark legs are Curve pools (repeatable).
    #[arg(long = "curve-only-ticker")]
    curve_only_tickers: Vec<u64>,
    /// Identical mid/bid/ask run >= this span (ms) is a flat-fill violation,
    /// unless a row carries FLAG_HEARTBEAT_SENTINEL.
    #[arg(long, default_value_t = 60_000)]
    flat_min_ms: i64,
    /// Reference `.idx` ticker id for the jump check (repeatable; positionally
    /// paired with `--ticker-id`; one id applies to every ticker).
    #[arg(long = "ref-ticker-id")]
    ref_ticker_ids: Vec<u64>,
    /// File of `ticker_id=ref_id` lines (`-` = no reference for that ticker).
    #[arg(long)]
    ref_map: Option<PathBuf>,
    /// Root holding the reference `.idx` (default: --data-root).
    #[arg(long)]
    ref_root: Option<PathBuf>,
    /// Jump threshold multiplier K in K * sigma * sqrt(t). Default 10: the
    /// largest 60 s move of the 13 on-chain-only series vs its CEX reference on
    /// known-good 2026-12-14 (GHO/USD vs USDC/USD) is ~8.5 sigma; a real spike
    /// (or depeg) is far beyond 10 sigma.
    #[arg(long, default_value_t = 10.0)]
    jump_k: f64,
    /// Window (ms) of the jump returns. 0 = every consecutive row (requires --jump-sigma).
    #[arg(long, default_value_t = 60_000)]
    jump_step_ms: u64,
    /// Override reference volatility sigma (log units per sqrt(day)).
    #[arg(long)]
    jump_sigma: Option<f64>,
    /// Reference lag tolerance (ms) for the jump check; 0 = strict. Only for a
    /// wrapped/on-chain series vs a CEX reference (see module doc). Max 600000.
    #[arg(long, default_value_t = 0)]
    jump_ref_lag_ms: u64,
    /// Root of the neighbour days (`from - 1`, `to + 1`) for the two range-edge
    /// seam steps (see module doc); needs a reference. Default: no seam check.
    #[arg(long)]
    seam_root: Option<PathBuf>,
    /// Live root for the level check (module doc); needs --level-bridge-id.
    #[arg(long)]
    level_root: Option<PathBuf>,
    /// Bridge ticker id in --level-root (ETH/USD, USDC/USD, ...): level and sigma are on the ratio to it.
    #[arg(long)]
    level_bridge_id: Option<u64>,
    /// Live ticker id compared against (default: the checked id; one --ticker-id only).
    #[arg(long)]
    level_ticker_id: Option<u64>,
    /// `ts_ms,ratio` CSV (onchain-backfill --pool-csv) as the level reference instead of live / bridge.
    #[arg(long)]
    level_ref_csv: Option<PathBuf>,
    /// Trailing days before --from for the live-ratio sigma.
    #[arg(long, default_value_t = 7)]
    level_sigma_days: u64,
    /// File of YYYY-MM-DD lines: days tolerated missing in the checked root
    /// (staging partial root). Reported as allowed_missing_shards; any other
    /// missing day still fails. Reference shards are never tolerated.
    #[arg(long)]
    allow_days: Option<PathBuf>,
    /// Cap examples kept per violation class.
    #[arg(long, default_value_t = 20)]
    max_examples: usize,
    /// Cap gap entries kept in JSON (the count is always exact).
    #[arg(long, default_value_t = 1000)]
    max_gaps: usize,
    #[arg(long)]
    json: bool,
}

#[derive(Clone, Copy, Debug)]
struct Row {
    ts: i64,
    mid: f64,
    bid: f64,
    ask: f64,
    flags: u8,
}

impl Row {
    fn heartbeat(&self) -> bool {
        self.flags & FLAG_HEARTBEAT_SENTINEL != 0
    }
}

struct JumpCfg {
    ref_root: PathBuf,
    ref_id: u64,
    k: f64,
    step_ms: u64,
    sigma: Option<f64>,
    edge_tol_ms: i64,
    /// 0 = strict. See `--jump-ref-lag-ms`.
    lag_ms: i64,
    /// Neighbour-day root for the range-edge seam steps (`--seam-root`).
    seam_root: Option<PathBuf>,
}

/// Grid of the lagged-window search (ms).
const LAG_GRID_MS: i64 = 5_000;

/// Smallest |checked - ln(r(t - d2) / r(t_prev - d1))| over d2 in [0, lag]
/// (LAG_GRID_MS grid, lag itself included) with a non-negative reference
/// window. `d1` is fixed: the lag the previous step ended on (one lag path, so
/// reference windows never overlap and a CEX move is claimed at most once).
/// Returns (excess, d2); None if no lagged window has reference rows.
fn lagged_excess(checked: f64, ref_rows: &[Row], t_prev: i64, t: i64, d1: i64, lag: i64, tol_ms: i64) -> Option<(f64, i64)> {
    let mut ds: Vec<i64> = (0..=lag / LAG_GRID_MS).map(|k| k * LAG_GRID_MS).collect();
    if ds.last() != Some(&lag) {
        ds.push(lag);
    }
    let rp = mid_at_tol(ref_rows, t_prev - d1, tol_ms).filter(|v| *v > 0.0)?;
    let mut best: Option<(f64, i64)> = None;
    for &d2 in &ds {
        if t - d2 < t_prev - d1 || ref_uncovered_steps(ref_rows, t_prev - d1, t - d2, tol_ms) {
            continue;
        }
        let Some(rc) = mid_at_tol(ref_rows, t - d2, tol_ms).filter(|v| *v > 0.0) else { continue };
        let ex = (checked - (rc / rp).ln()).abs();
        if best.is_none_or(|b| ex < b.0) {
            best = Some((ex, d2));
        }
    }
    best
}

fn day_bounds(from: Option<NaiveDate>, to: Option<NaiveDate>) -> (Option<i64>, Option<i64>) {
    (
        from.map(day_start_ms),
        to.map(|d| day_start_ms(d) + MS_PER_DAY),
    )
}

fn load_rows(
    root: &Path,
    id: u64,
    from: Option<NaiveDate>,
    to: Option<NaiveDate>,
) -> Result<(Vec<Row>, Vec<String>)> {
    let dir = idx_dir(root, id);
    let shards = list_shards(&dir, "idx").with_context(|| format!("list shards {}", dir.display()))?;
    let mut missing = vec![];
    if let (Some(f), Some(t)) = (from, to) {
        let have: std::collections::HashSet<NaiveDate> = shards.iter().map(|(d, _)| *d).collect();
        let mut d = f;
        while d <= t {
            if !have.contains(&d) {
                missing.push(d.to_string());
            }
            match d.succ_opt() {
                Some(n) => d = n,
                None => break,
            }
        }
    }
    let mut rows = vec![];
    for (d, p) in shards {
        if from.is_some_and(|f| d < f) || to.is_some_and(|t| d > t) {
            continue;
        }
        for r in read_shard_aligned::<IndexRecord>(&p)? {
            let i = r.index;
            rows.push(Row {
                ts: r.shard_ts_ms(),
                mid: (i.bid + i.ask) * 0.5,
                bid: i.bid,
                ask: i.ask,
                flags: i.flags,
            });
        }
    }
    Ok((rows, missing))
}

/// Mid at the last row with `ts <= t` (reference series must be ascending).
/// `None` before the first row: a late/missing reference must surface as
/// ref_missing, never silently carry its first value backwards.
fn mid_at(rows: &[Row], t: i64) -> Option<f64> {
    let i = rows.partition_point(|r| r.ts <= t);
    if i == 0 { return None; }
    Some(rows[i - 1].mid)
}

/// Bounded edge tolerance: at t before the first row, return the first mid iff
/// the first row is within `tol_ms` after t. Beyond tol -> None (late ref fails).
fn mid_at_tol(rows: &[Row], t: i64, tol_ms: i64) -> Option<f64> {
    match mid_at(rows, t) {
        Some(m) => Some(m),
        None => rows.first().filter(|r| r.ts - t <= tol_ms && r.ts >= t).map(|r| r.mid),
    }
}

fn sigma_from_reference(rows: &[Row], step_ms: u64, start: i64, end: i64, tol_ms: i64) -> Option<f64> {
    if rows.is_empty() {
        return None;
    }
    series_factory::jump::sigma_daily(|t| mid_at_tol(rows, t, tol_ms), step_ms as i64, start, end)
}

/// True when the reference does not cover the interval `[t_prev, t]` within
/// `tol_ms`: every gap between consecutive ref rows inside `[t_prev, t]` must
/// be <= tol. A truncated ref otherwise carries its last mid flat via mid_at
/// and silently weakens the jump guard (MF-2); a hole of 60-120 s with a 60 s
/// step must not slip. Measuring only the span from the last row at-or-before
/// `t_prev` to the first row at-or-after `t` flagged every step whenever ref
/// rows were not exactly on the step grid (off-grid live stamps), and a ref
/// that ended between the two endpoints slipped through.
fn ref_uncovered_steps(ref_rows: &[Row], t_prev: i64, t: i64, tol_ms: i64) -> bool {
    let Some(first) = ref_rows.first() else { return true };
    let before = ref_rows.partition_point(|r| r.ts <= t_prev);
    let after = ref_rows.partition_point(|r| r.ts < t);
    // Leading edge: nothing at-or-before t_prev -> the first row must be
    // within tol after t_prev.
    if before == 0 && first.ts - t_prev > tol_ms {
        return true;
    }
    // Largest consecutive gap over the rows spanning the step (last row
    // at-or-before t_prev up to the first row at-or-after t, capped at the
    // last row), so a hole that starts before or ends after the step counts
    // and off-grid rows still give their real 1 s gaps.
    let start = before.saturating_sub(1);
    let end = after.min(ref_rows.len() - 1);
    if end > start {
        for w in ref_rows[start..=end].windows(2) {
            if w[1].ts - w[0].ts > tol_ms {
                return true;
            }
        }
    }
    // Trailing edge: the ref ended before t: the uncovered tail must be <= tol.
    if after == ref_rows.len() && t - ref_rows[end].ts > tol_ms {
        return true;
    }
    false
}

fn jump_check(
    rows: &[Row],
    ref_rows: &[Row],
    cfg: &JumpCfg,
    range_start: i64,
    range_end: i64,
    max_examples: usize,
) -> serde_json::Value {
    let step = if cfg.step_ms == 0 { 1000 } else { cfg.step_ms as i64 };
    // --jump-step-ms 0 without an explicit sigma is rejected by main(); defensively
    // here too: sigma_from_reference returns None for step 0, and a 0 threshold
    // would flag every nonzero move. Treat missing sigma as all-ref_missing.
    let sigma = cfg
        .sigma
        .or_else(|| sigma_from_reference(ref_rows, cfg.step_ms, range_start, range_end, cfg.edge_tol_ms))
        .unwrap_or(0.0);
    if sigma <= 0.0 || !sigma.is_finite() {
        return serde_json::json!({
            "ref_ticker_id": cfg.ref_id, "step_ms": step, "k": cfg.k,
            "sigma_daily": sigma, "jumps_over_k": 0, "max_excess_bps": 0.0,
            "ref_missing": 1, "ref_sigma_missing": true, "examples": [],
            "ref_lag_ms": cfg.lag_ms, "lag_excused": 0, "lag_examples": [],
        });
    }
    let mut jumps = 0u64;
    let mut max_excess_bps = 0.0f64;
    let mut examples = vec![];
    let mut ref_missing = 0u64;
    let mut lag_excused = 0u64;
    let mut lag_examples = vec![];
    let (mut first, mut last) = (None, None);
    for r in rows {
        if r.ts < range_start || r.ts >= range_end {
            continue;
        }
        first.get_or_insert(r.ts);
        last = Some(r.ts);
    }
    let (Some(t0), Some(t1)) = (first, last) else {
        return serde_json::json!({
            "ref_ticker_id": cfg.ref_id, "step_ms": step, "k": cfg.k,
            "sigma_daily": sigma, "jumps_over_k": 0, "max_excess_bps": 0.0,
            "ref_missing": 0, "examples": [],
            "ref_lag_ms": cfg.lag_ms, "lag_excused": 0, "lag_examples": [],
        });
    };
    let mut t_prev = t0;
    let mut c_prev = mid_at(rows, t_prev);
    // Current lag d(t_prev) of the single lag path (0 = in step with the reference).
    let mut d_prev = 0i64;
    // Cursor over in-range rows for step-0 mode: index advances monotonically,
    // giving O(n log n) total (one partition_point + linear scan) instead of O(n^2).
    let mut cursor = rows.partition_point(|r| r.ts < range_start);
    loop {
        let t = if cfg.step_ms == 0 {
            // every consecutive row: advance cursor to next distinct ts after t_prev
            while cursor < rows.len() && rows[cursor].ts <= t_prev { cursor += 1; }
            match rows.get(cursor) {
                Some(r) if r.ts < range_end => r.ts,
                _ => break,
            }
        } else if t_prev + step <= t1 {
            t_prev + step
        } else {
            break;
        };
        let c_cur = mid_at(rows, t);
        let (r_prev, r_cur) = (mid_at_tol(ref_rows, t_prev, cfg.edge_tol_ms), mid_at_tol(ref_rows, t, cfg.edge_tol_ms));
        // Truncated/holed reference: last-row carry-flat must not pass.
        // If either endpoint is > tol past the last ref row, or ref has an
        // interior hole ending after t_prev, count ref_missing.
        let ref_uncovered = ref_uncovered_steps(ref_rows, t_prev, t, cfg.edge_tol_ms);
        match (c_prev, c_cur, r_prev, r_cur) {
            (Some(cp), Some(cc), Some(rp), Some(rc)) if !ref_uncovered && cp > 0.0 && cc > 0.0 && rp > 0.0 && rc > 0.0 => {
                let dt_days = (t - t_prev) as f64 / MS_PER_DAY as f64;
                let checked = (cc / cp).ln();
                let reference = (rc / rp).ln();
                let excess = (checked - reference).abs();
                let thr = cfg.k * sigma * dt_days.sqrt();
                let excess_bps = excess * 1e4;
                max_excess_bps = max_excess_bps.max(excess_bps);
                // On the lag path (d_prev > 0) the unlagged window is not a valid
                // match: it would skip reference [t_prev - d_prev, t_prev].
                let strict_ok = d_prev == 0 && excess <= thr;
                let lagged = (!strict_ok && cfg.lag_ms > 0)
                    .then(|| lagged_excess(checked, ref_rows, t_prev, t, d_prev, cfg.lag_ms, cfg.edge_tol_ms))
                    .flatten()
                    .filter(|(ex, _)| *ex <= thr);
                if strict_ok {
                } else if let Some((ex, d2)) = lagged {
                    if excess > thr {
                        lag_excused += 1;
                        if lag_examples.len() < max_examples {
                            lag_examples.push(serde_json::json!({
                                "from_ms": t_prev, "to_ms": t, "checked_bps": checked * 1e4,
                                "ref_bps": reference * 1e4, "excess_bps": excess_bps,
                                "lagged_excess_bps": ex * 1e4, "lag_from_ms": d_prev, "lag_to_ms": d2,
                                "threshold_bps": thr * 1e4,
                            }));
                        }
                    }
                    d_prev = d2;
                } else {
                    d_prev = 0;
                    jumps += 1;
                    if examples.len() < max_examples {
                        examples.push(serde_json::json!({
                            "from_ms": t_prev, "to_ms": t, "dt_ms": t - t_prev,
                            "checked_bps": checked * 1e4, "ref_bps": reference * 1e4,
                            "excess_bps": excess_bps, "threshold_bps": thr * 1e4,
                        }));
                    }
                }
            }
            _ => {
                ref_missing += 1;
                d_prev = 0;
            }
        }
        t_prev = t;
        c_prev = c_cur;
    }
    // Lag still open at the end: the checked series has not yet shown reference
    // [t1 - d, t1]. A move over that tail cannot be excused -> count a jump.
    let mut lag_open_ms = 0i64;
    if d_prev > 0 {
        lag_open_ms = d_prev;
        match (mid_at_tol(ref_rows, t_prev - d_prev, cfg.edge_tol_ms), mid_at_tol(ref_rows, t_prev, cfg.edge_tol_ms)) {
            (Some(a), Some(b)) if a > 0.0 && b > 0.0 => {
                let tail = (b / a).ln().abs();
                let thr = cfg.k * sigma * (d_prev as f64 / MS_PER_DAY as f64).sqrt();
                if tail > thr {
                    jumps += 1;
                    if examples.len() < max_examples {
                        examples.push(serde_json::json!({
                            "from_ms": t_prev - d_prev, "to_ms": t_prev, "dt_ms": d_prev,
                            "checked_bps": 0.0, "ref_bps": (b / a).ln() * 1e4,
                            "excess_bps": tail * 1e4, "threshold_bps": thr * 1e4, "lag_open_tail": true,
                        }));
                    }
                }
            }
            _ => ref_missing += 1,
        }
    }
    serde_json::json!({
        "ref_ticker_id": cfg.ref_id, "step_ms": step, "k": cfg.k,
        "sigma_daily": sigma, "jumps_over_k": jumps, "max_excess_bps": max_excess_bps,
        "ref_missing": ref_missing, "examples": examples,
        "ref_lag_ms": cfg.lag_ms, "lag_excused": lag_excused, "lag_examples": lag_examples,
        "lag_open_ms": lag_open_ms,
    })
}

/// Last mid at or before `t`, only if that row is at most `tol_ms` old.
fn fresh_mid(rows: &[Row], t: i64, tol_ms: i64) -> Option<f64> {
    let i = rows.partition_point(|r| r.ts <= t);
    (i > 0 && t - rows[i - 1].ts <= tol_ms).then(|| rows[i - 1].mid)
}

/// The two range-edge seam steps (module doc, `--seam-root`): `before` / `after` are the
/// neighbour-day rows, `rows` the in-range ones. Same threshold as the step check over the
/// two-step span, same one-lag-path rule when `lag_ms > 0` (starting in step, d1 = 0).
fn seam_check(rows: &[Row], before: &[Row], after: &[Row], ref_rows: &[Row], cfg: &JumpCfg, sigma: f64, range_start: i64, range_end: i64) -> Vec<serde_json::Value> {
    let step = if cfg.step_ms == 0 { 60_000 } else { cfg.step_ms as i64 };
    let tol = cfg.edge_tol_ms;
    [("lead", range_start, before, rows), ("trail", range_end, rows, after)]
        .into_iter()
        .map(|(edge, at, a_rows, b_rows)| {
            let (a, b) = (at - step, at + step);
            let base = serde_json::json!({"edge": edge, "from_ms": a, "to_ms": b});
            let missing = |why: &str| {
                let mut v = base.clone();
                v["ok"] = false.into();
                v["missing"] = why.into();
                v
            };
            let (Some(ca), Some(cb)) = (fresh_mid(a_rows, a, tol), fresh_mid(b_rows, b, tol)) else {
                return missing("checked: no row within max_gap of a seam endpoint");
            };
            let (Some(ra), Some(rb)) = (mid_at_tol(ref_rows, a, tol), mid_at_tol(ref_rows, b, tol)) else {
                return missing("reference: no row at a seam endpoint");
            };
            if ref_uncovered_steps(ref_rows, a, b, tol) || !(ca > 0.0 && cb > 0.0 && ra > 0.0 && rb > 0.0) {
                return missing("reference does not cover the seam step");
            }
            let (checked, reference) = ((cb / ca).ln(), (rb / ra).ln());
            let excess = (checked - reference).abs();
            let thr = cfg.k * sigma * ((b - a) as f64 / MS_PER_DAY as f64).sqrt();
            let lagged = (excess > thr && cfg.lag_ms > 0)
                .then(|| lagged_excess(checked, ref_rows, a, b, 0, cfg.lag_ms, tol))
                .flatten()
                .filter(|(ex, _)| *ex <= thr);
            let mut v = base.clone();
            v["ok"] = (excess <= thr || lagged.is_some()).into();
            v["checked_bps"] = (checked * 1e4).into();
            v["ref_bps"] = (reference * 1e4).into();
            v["excess_bps"] = (excess * 1e4).into();
            v["threshold_bps"] = (thr * 1e4).into();
            v["lag_excused"] = (excess > thr && lagged.is_some()).into();
            v
        })
        .collect()
}

fn check(
    data_root: &Path,
    id: u64,
    from: Option<NaiveDate>,
    to: Option<NaiveDate>,
    max_gap: i64,
    flat_min: i64,
    jump: Option<&JumpCfg>,
    max_examples: usize,
    max_gaps: usize,
    allow_days: &[String],
) -> Result<serde_json::Value> {
    let (rows, mut missing_shards) = load_rows(data_root, id, from, to)?;
    let allowed_missing_shards: Vec<String> = missing_shards.iter().filter(|d| allow_days.iter().any(|a| a == *d)).cloned().collect();
    missing_shards.retain(|d| !allow_days.iter().any(|a| a == d));
    let (range_start, range_end) = day_bounds(from, to);
    let mut dups = 0u64;
    let mut ooo = 0u64;
    let mut gap_count = 0u64;
    let mut max_gap_seen = 0i64;
    let mut gaps: Vec<serde_json::Value> = vec![];
    let mut dup_examples = vec![];
    let mut ooo_examples = vec![];
    // Allow-days gap exemption: a gap wholly/partially inside an allowed
    // missing day (skipped_days sidecar) must not count — otherwise any
    // skipped day makes ok=false forever and the commit script aborts.
    let allowed_ranges: Vec<(i64, i64)> = allow_days.iter().filter_map(|dstr| {
        let d: NaiveDate = dstr.parse().ok()?;
        let lo = day_start_ms(d);
        Some((lo, lo + MS_PER_DAY))
    }).collect();
    // A gap is excused only for the part that lies inside allowed days: clip
    // the gap to each allowed range; the uncovered remainder must be within
    // max_gap. A gap straddling an allowed day and a live day still counts.
    let in_allowed = |from_ms: i64, to_ms: i64| {
        let mut uncovered = to_ms - from_ms;
        for &(lo, hi) in &allowed_ranges {
            let (a, b) = (from_ms.max(lo), to_ms.min(hi));
            if b > a { uncovered -= b - a; }
        }
        uncovered <= max_gap
    };
    let mut prev_ts: Option<i64> = range_start;
    let mut have_row = false;
    for r in &rows {
        if let Some(prev) = prev_ts {
            let dt = r.ts - prev;
            if have_row && dt == 0 {
                dups += 1;
                if dup_examples.len() < max_examples {
                    dup_examples.push(serde_json::json!({"ts_ms": r.ts}));
                }
            } else if have_row && dt < 0 {
                ooo += 1;
                if ooo_examples.len() < max_examples {
                    ooo_examples.push(serde_json::json!({"prev_ms": prev, "ts_ms": r.ts}));
                }
            }
            if dt > max_gap && !in_allowed(prev, r.ts) {
                gap_count += 1;
                max_gap_seen = max_gap_seen.max(dt);
                if gaps.len() < max_gaps {
                    gaps.push(serde_json::json!({
                        "from_ms": prev, "to_ms": r.ts, "gap_ms": dt,
                        "leading": !have_row,
                    }));
                }
            } else {
                max_gap_seen = max_gap_seen.max(dt);
            }
        }
        prev_ts = Some(r.ts);
        have_row = true;
    }
    if let (Some(ended), Some(end)) = (prev_ts, range_end) {
        let dt = end - ended;
        if dt > max_gap && !in_allowed(ended, end) {
            gap_count += 1;
            max_gap_seen = max_gap_seen.max(dt);
            if gaps.len() < max_gaps {
                gaps.push(serde_json::json!({"from_ms": ended, "to_ms": end, "gap_ms": dt, "trailing": true}));
            }
        }
    }
    // Flat identical (mid,bid,ask) runs; heartbeat-flagged runs are legal.
    let (mut flat_runs, mut heartbeat_flat_runs, mut flat_max_ms) = (0u64, 0u64, 0i64);
    let mut flat_examples = vec![];
    let same = |a: &Row, b: &Row| {
        a.mid.to_bits() == b.mid.to_bits()
            && a.bid.to_bits() == b.bid.to_bits()
            && a.ask.to_bits() == b.ask.to_bits()
    };
    let mut i = 0;
    while i < rows.len() {
        let mut j = i + 1;
        while j < rows.len() && same(&rows[j], &rows[i]) {
            j += 1;
        }
        if j - i >= 2 {
            let span = rows[j - 1].ts - rows[i].ts;
            if span >= flat_min {
                // Excused ONLY if every row after the first is sentinel-flagged
                // (fresh-leg heartbeat). A single legacy/sentinel flag inside a
                // stale held-price run must not excuse it.
                let all_hb = rows[i + 1..j].iter().all(Row::heartbeat);
                if all_hb && j - i >= 2 {
                    heartbeat_flat_runs += 1;
                } else {
                    flat_runs += 1;
                    flat_max_ms = flat_max_ms.max(span);
                    if flat_examples.len() < max_examples {
                        flat_examples.push(serde_json::json!({
                            "from_ms": rows[i].ts, "to_ms": rows[j - 1].ts, "span_ms": span,
                            "rows": j - i,
                            "heartbeat_flags": rows[i..j].iter().filter(|r| r.heartbeat()).count(),
                        }));
                    }
                }
            }
        }
        i = j;
    }
    let mut ref_missing_shards: Vec<String> = vec![];
    let jump_val = match jump {
        Some(cfg) => {
            // Seams read the reference one day past each edge (the neighbour days must exist).
            let seam = cfg.seam_root.as_deref().zip(from.and_then(|f| f.pred_opt())).zip(to.and_then(|t| t.succ_opt()));
            let (rf, rt) = seam.map_or((from, to), |((_, p), n)| (Some(p), Some(n)));
            let (ref_rows, ref_missing) = if cfg.ref_root.as_path() == data_root && cfg.ref_id == id {
                (rows.clone(), vec![])
            } else {
                load_rows(&cfg.ref_root, cfg.ref_id, rf, rt)?
            };
            ref_missing_shards = ref_missing;
            let rs = range_start.unwrap_or_else(|| rows.first().map(|r| r.ts).unwrap_or(0));
            let re = range_end.unwrap_or_else(|| rows.last().map(|r| r.ts + 1).unwrap_or(0));
            let mut v = jump_check(&rows, &ref_rows, cfg, rs, re, max_examples);
            let mut jumps = v["jumps_over_k"].as_u64().unwrap_or(0);
            let sigma = v["sigma_daily"].as_f64().unwrap_or(0.0);
            if let Some(((sroot, prev), next)) = seam.filter(|_| sigma > 0.0 && sigma.is_finite()) {
                let (before, _) = load_rows(sroot, id, Some(prev), Some(prev))?;
                let (after, _) = load_rows(sroot, id, Some(next), Some(next))?;
                let seams = seam_check(&rows, &before, &after, &ref_rows, cfg, sigma, rs, re);
                let missing = seams.iter().filter(|s| s.get("missing").is_some()).count();
                let failed = seams.iter().filter(|s| s["ok"] == false && s.get("missing").is_none()).count();
                jumps += failed as u64;
                v["seam_missing"] = missing.into();
                v["seam_jumps"] = failed.into();
                v["seams"] = seams.into();
            }
            v["jumps_over_k"] = serde_json::json!(jumps);
            v
        }
        None => serde_json::Value::Null,
    };
    let jumps = jump_val["jumps_over_k"].as_u64().unwrap_or(0);
    let seam_missing = jump_val["seam_missing"].as_u64().unwrap_or(0);
    let ref_missing = jump_val["ref_missing"].as_u64().unwrap_or(0)
        + jump_val["ref_sigma_missing"].as_bool().unwrap_or(false) as u64
        + ref_missing_shards.len() as u64;
    let range_complete = from.is_some() && to.is_some();
    let ok = !rows.is_empty()
        && range_complete
        && dups == 0
        && ooo == 0
        && gap_count == 0
        && flat_runs == 0
        && jumps == 0
        && ref_missing == 0
        && seam_missing == 0
        && missing_shards.is_empty();
    Ok(serde_json::json!({
        "ticker_id": id,
        "range": {"from": from.map(|d| d.to_string()), "to": to.map(|d| d.to_string())},
        "rows": rows.len(),
        "first_ts_ms": rows.first().map(|r| r.ts),
        "last_ts_ms": rows.last().map(|r| r.ts),
        "missing_shards": missing_shards, "allowed_missing_shards": allowed_missing_shards,
        "ref_missing_shards": ref_missing_shards, "ref_missing": ref_missing,
        "range_complete": from.is_some() && to.is_some(),
        "duplicate_ts": dups, "duplicate_examples": dup_examples,
        "out_of_order": ooo, "out_of_order_examples": ooo_examples,
        "gaps_over_max": gap_count, "max_gap_ms": max_gap_seen,
        "max_gap_allowed_ms": max_gap, "gaps": gaps, "gaps_truncated": gap_count as usize > gaps.len(),
        "flat_fill_runs": flat_runs, "flat_fill_max_span_ms": flat_max_ms,
        "flat_min_ms": flat_min, "flat_fill_examples": flat_examples,
        "heartbeat_flat_runs": heartbeat_flat_runs,
        "jump": jump_val, "jumps_over_k": jumps, "seam_missing": seam_missing,
        "ok": ok,
    }))
}

/// `--level-root` (module doc).
struct LevelCfg {
    root: PathBuf,
    ref_id: Option<u64>,
    bridge_id: u64,
    ref_csv: Option<PathBuf>,
    k: f64,
    step_ms: i64,
    tol_ms: i64,
    sigma_days: u64,
}

/// Rows of `id` under `root` without BACKFILL-flagged rows, and how many were dropped.
fn load_live(root: &Path, id: u64, from: NaiveDate, to: NaiveDate) -> Result<(Vec<Row>, usize)> {
    let (rows, _) = load_rows(root, id, Some(from), Some(to))?;
    let n = rows.len();
    let live: Vec<Row> = rows.into_iter().filter(|r| r.flags & FLAG_HISTORICAL_BACKFILL == 0).collect();
    let dropped = n - live.len();
    Ok((live, dropped))
}

/// `ts_ms,price` CSV (header optional), sorted by ts; a non-positive or bad row is an error.
fn load_csv(path: &Path) -> Result<Vec<Row>> {
    let raw = std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    let mut out = vec![];
    for (n, line) in raw.lines().enumerate() {
        let line = line.trim();
        if line.is_empty() || (n == 0 && line.starts_with("ts")) {
            continue;
        }
        let (a, b) = line.split_once(',').with_context(|| format!("{}:{}: want ts_ms,price", path.display(), n + 1))?;
        let (ts, px): (i64, f64) = (a.trim().parse()?, b.trim().parse()?);
        if !(px > 0.0 && px.is_finite()) {
            bail!("{}:{}: price {px} not positive", path.display(), n + 1);
        }
        out.push(Row { ts, mid: px, bid: px, ask: px, flags: 0 });
    }
    out.sort_by_key(|r| r.ts);
    Ok(out)
}

#[derive(Default)]
struct LevelAcc {
    n: usize,
    sum: f64,
    sum_abs: f64,
    max_abs: f64,
    max_at: i64,
}

impl LevelAcc {
    fn add(&mut self, t: i64, d: f64) {
        self.n += 1;
        self.sum += d;
        self.sum_abs += d.abs();
        if d.abs() > self.max_abs || self.n == 1 {
            (self.max_abs, self.max_at) = (d.abs(), t);
        }
    }
    fn json(&self) -> serde_json::Value {
        let m = |x: f64| if self.n > 0 { x / self.n as f64 * 1e4 } else { 0.0 };
        serde_json::json!({"points": self.n, "mean_bps": m(self.sum), "mean_abs_bps": m(self.sum_abs),
            "max_abs_bps": self.max_abs * 1e4, "max_at_ms": (self.n > 0).then_some(self.max_at)})
    }
}

fn level_check(data_root: &Path, id: u64, from: NaiveDate, to: NaiveDate, cfg: &LevelCfg, max_examples: usize) -> Result<serde_json::Value> {
    let (rs, re) = (day_start_ms(from), day_start_ms(to) + MS_PER_DAY);
    let sig_from = from.checked_sub_days(chrono::Days::new(cfg.sigma_days)).context("--level-sigma-days too large")?;
    let ref_id = cfg.ref_id.unwrap_or(id);
    let (checked, _) = load_rows(data_root, id, Some(from), Some(to))?;
    let (live, live_bf) = load_live(&cfg.root, ref_id, sig_from, to)?;
    let (bridge, bridge_bf) = load_live(&cfg.root, cfg.bridge_id, sig_from, to)?;
    let (tol, step) = (cfg.tol_ms, cfg.step_ms);
    // The ratio of a series' last row at or before t (within tol) to the bridge AT THAT ROW'S
    // ts: a stale row over a fresh bridge would mix two instants (a bridge move posing as a
    // level offset at every stitch).
    let ratio = |rows: &[Row], t: i64| -> Option<f64> {
        let r = rows.get(rows.partition_point(|r| r.ts <= t).checked_sub(1)?)?;
        (t - r.ts <= tol).then_some(())?;
        Some(r.mid / fresh_mid(&bridge, r.ts, tol)?).filter(|v| *v > 0.0 && v.is_finite())
    };
    let sigma = series_factory::jump::sigma_daily_sparse(|t| ratio(&live, t), step, day_start_ms(sig_from), rs, 0.5);
    let csv = cfg.ref_csv.as_deref().map(load_csv).transpose()?;
    let reference = |t: i64| match &csv {
        Some(c) => mid_at(c, t),
        None => ratio(&live, t),
    };
    let thr = sigma.map_or(0.0, |(s, _)| cfg.k * s * (step as f64 / MS_PER_DAY as f64).sqrt());
    let (mut all, mut days) = (LevelAcc::default(), BTreeMap::<String, LevelAcc>::new());
    let (mut over, mut examples, mut stitches) = (0usize, vec![], vec![]);
    let mut prev_ref: Option<(i64, bool, Option<f64>)> = None;
    let mut t = rs;
    while t < re {
        let (c, r) = (ratio(&checked, t), reference(t));
        let d = c.zip(r).map(|(c, r)| (c / r).ln());
        if let Some(d) = d {
            all.add(t, d);
            days.entry(nxr_sdk::shard::ts_ms_to_utc_date(t).to_string()).or_default().add(t, d);
            if !(d.abs() <= thr) {
                over += 1;
                if examples.len() < max_examples {
                    examples.push(serde_json::json!({"ts_ms": t, "d_bps": d * 1e4}));
                }
            }
        }
        // A stitch: the reference turns fresh / stale between two grid points. Its level
        // is d at the fresh side (the last live point before a hole, the first after).
        if let Some((pt, pr, pd)) = prev_ref.filter(|p| p.1 != r.is_some()) {
            let (at, dd, edge) = if pr { (pt, pd, "ref_end") } else { (t, d, "ref_start") };
            if stitches.len() < 200 {
                stitches.push(serde_json::json!({"edge": edge, "ts_ms": at, "d_bps": dd.map(|x| x * 1e4),
                    "ok": dd.is_some_and(|x| x.abs() <= thr)}));
            }
        }
        prev_ref = Some((t, r.is_some(), d));
        t += step;
    }
    let missing = if sigma.is_none() { Some("no live-ratio sigma (under 50% cover in the trailing window)") }
        else if all.n == 0 { Some("no grid point with both sides fresh") } else { None };
    let mut v = all.json();
    v["reference"] = match &cfg.ref_csv { Some(p) => format!("csv {}", p.display()), None => format!("live {ref_id} under {}", cfg.root.display()) }.into();
    v["bridge_id"] = cfg.bridge_id.into();
    v["k"] = cfg.k.into();
    v["step_ms"] = step.into();
    v["sigma_daily"] = sigma.map(|s| s.0).into();
    v["sigma_steps"] = sigma.map(|s| s.1).into();
    v["sigma_window"] = serde_json::json!([sig_from.to_string(), from.to_string()]);
    v["threshold_bps"] = (thr * 1e4).into();
    v["over_threshold"] = over.into();
    v["examples"] = examples.into();
    v["days"] = days.iter().map(|(d, a)| { let mut j = a.json(); j["date"] = d.clone().into(); j }).collect::<Vec<_>>().into();
    v["stitches"] = stitches.into();
    v["live_backfill_rows_dropped"] = live_bf.into();
    v["bridge_backfill_rows_dropped"] = bridge_bf.into();
    v["missing"] = missing.into();
    v["ok"] = (missing.is_none() && over == 0).into();
    Ok(v)
}

fn parse_ref_map(path: &Path) -> Result<BTreeMap<u64, Option<u64>>> {
    let raw = std::fs::read_to_string(path).with_context(|| format!("read {}", path.display()))?;
    let mut out = BTreeMap::new();
    for (n, line) in raw.lines().enumerate() {
        let line = line.split('#').next().unwrap().trim();
        if line.is_empty() {
            continue;
        }
        let (a, b) = line
            .split_once('=')
            .with_context(|| format!("{}:{}: expected ticker_id=ref_id", path.display(), n + 1))?;
        let id: u64 = a.trim().parse().with_context(|| format!("{}:{}: bad ticker id", path.display(), n + 1))?;
        let r = match b.trim() {
            "-" | "" => None,
            v => Some(v.parse::<u64>().with_context(|| format!("{}:{}: bad ref id", path.display(), n + 1))?),
        };
        out.insert(id, r);
    }
    Ok(out)
}

fn ref_for(a: &Args, map: &BTreeMap<u64, Option<u64>>, pos: usize, id: u64) -> Option<u64> {
    if let Some(r) = map.get(&id) {
        return *r;
    }
    if a.ref_ticker_ids.len() == 1 {
        Some(a.ref_ticker_ids[0])
    } else {
        a.ref_ticker_ids.get(pos).copied()
    }
}

fn main() -> Result<()> {
    let a = Args::parse();
    if a.ticker_ids.is_empty() {
        bail!("--ticker-id required (repeatable)");
    }
    if a.max_gap_ms <= 0 || a.flat_min_ms <= 0 || a.jump_k <= 0.0 {
        bail!("--max-gap-ms, --flat-min-ms and --jump-k must be positive");
    }
    if a.from.is_none() || a.to.is_none() {
        bail!("--from and --to are both required (an unbounded/absent series must not pass)");
    }
    if a.jump_step_ms == 0 && a.jump_sigma.is_none() {
        bail!("--jump-step-ms 0 requires --jump-sigma (step-0 sigma cannot be derived from a stepped reference)");
    }
    if a.jump_ref_lag_ms > 600_000 {
        bail!("--jump-ref-lag-ms must be <= 600000 (10 min)");
    }
    if let Some(sg) = a.jump_sigma {
        if !(sg > 0.0) || !sg.is_finite() {
            bail!("--jump-sigma must be positive and finite");
        }
    }
    let allow_days: Vec<String> = match &a.allow_days {
        Some(p) => std::fs::read_to_string(p).with_context(|| format!("read {}", p.display()))?.lines().map(|l| l.split('#').next().unwrap().trim().to_string()).filter(|l| !l.is_empty()).collect(),
        None => vec![],
    };
    let map = match &a.ref_map {
        Some(p) => parse_ref_map(p)?,
        None => BTreeMap::new(),
    };
    if a.level_root.is_some() != a.level_bridge_id.is_some() {
        bail!("--level-root and --level-bridge-id go together");
    }
    if a.level_root.is_none() && (a.level_ticker_id.is_some() || a.level_ref_csv.is_some()) {
        bail!("--level-ticker-id / --level-ref-csv need --level-root");
    }
    if a.level_ticker_id.is_some() && a.ticker_ids.len() > 1 {
        bail!("--level-ticker-id needs exactly one --ticker-id");
    }
    let ref_root = a.ref_root.clone().unwrap_or_else(|| a.data_root.clone());
    let mut all_ok = true;
    let mut out = vec![];
    for (pos, id) in a.ticker_ids.iter().enumerate() {
        let curve = a.curve_all || a.curve_only_tickers.contains(id);
        let max_gap = if curve { a.curve_max_gap_ms } else { a.max_gap_ms };
        let jump = ref_for(&a, &map, pos, *id).map(|ref_id| JumpCfg {
            ref_root: ref_root.clone(),
            ref_id,
            k: a.jump_k,
            step_ms: a.jump_step_ms,
            sigma: a.jump_sigma,
            edge_tol_ms: max_gap,
            lag_ms: a.jump_ref_lag_ms as i64,
            seam_root: a.seam_root.clone(),
        });
        let r = check(
            &a.data_root,
            *id,
            a.from,
            a.to,
            max_gap,
            a.flat_min_ms,
            jump.as_ref(),
            a.max_examples,
            a.max_gaps,
            &allow_days,
        )?;
        let mut r = r;
        if let (Some(root), Some(bridge_id), Some(from), Some(to)) = (&a.level_root, a.level_bridge_id, a.from, a.to) {
            let cfg = LevelCfg {
                root: root.clone(),
                ref_id: a.level_ticker_id,
                bridge_id,
                ref_csv: a.level_ref_csv.clone(),
                k: a.jump_k,
                step_ms: if a.jump_step_ms == 0 { 60_000 } else { a.jump_step_ms as i64 },
                tol_ms: max_gap,
                sigma_days: a.level_sigma_days,
            };
            let lv = level_check(&a.data_root, *id, from, to, &cfg, a.max_examples)?;
            r["ok"] = (r["ok"].as_bool().unwrap_or(false) && lv["ok"].as_bool().unwrap_or(false)).into();
            r["level"] = lv;
        }
        all_ok &= r["ok"].as_bool().unwrap_or(false);
        out.push(r);
    }
    if a.json {
        println!("{}", serde_json::to_string_pretty(&serde_json::json!(out))?);
    } else {
        for r in &out {
            println!(
                "ticker {} rows={} dup={} ooo={} gaps>{}={} max_gap_ms={} flat_runs={} hb_flat={} jumps={} ok={}",
                r["ticker_id"], r["rows"], r["duplicate_ts"], r["out_of_order"],
                r["max_gap_allowed_ms"], r["gaps_over_max"], r["max_gap_ms"],
                r["flat_fill_runs"], r["heartbeat_flat_runs"], r["jumps_over_k"], r["ok"]
            );
        }
    }
    std::process::exit(if all_ok { 0 } else { 1 });
}

#[cfg(test)]
mod tests {
    use super::*;
    use mitch::common::message_type;
    use mitch::header::MitchHeader;
    use mitch::index::Index;
    use nxr_sdk::shard::shard_path;

    fn rec(id: u64, ts_ms: i64, price: f64, flags: u8) -> IndexRecord {
        let mut idx = Index::new(id, price, price, 0, 0, 0, 1, 0, 1, 0);
        idx.flags = flags;
        let header = MitchHeader::new(
            message_type::INDEX,
            0,
            mitch::timestamp::from_epoch_ms(ts_ms),
            1,
        );
        IndexRecord { header, index: idx }
    }

    fn write_day(root: &Path, id: u64, date: &str, recs: &[IndexRecord]) {
        let d: NaiveDate = date.parse().unwrap();
        let dir = idx_dir(root, id);
        std::fs::create_dir_all(&dir).unwrap();
        let path = shard_path(&dir, d, "idx");
        std::fs::write(&path, bytemuck::cast_slice(recs)).unwrap();
    }

    fn tmp(tag: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!(
            "continuity-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    #[test]
    fn known_good_window_passes() {
        let root = tmp("good");
        let (id, ref_id) = (11u64, 22u64);
        let day = "2026-12-01";
        let d0 = day_start_ms(day.parse().unwrap());
        let (mut rows, mut refs) = (vec![], vec![]);
        let mut ref_px = 100.0f64;
        for k in 0..(MS_PER_DAY / 60_000) {
            let t = d0 + k * 60_000;
            let (px, flags) = if (600..660).contains(&k) {
                (1.0 + 600.0 * 1e-5, FLAG_HEARTBEAT_SENTINEL)
            } else if k >= 660 {
                (1.0 + (600 + k - 659) as f64 * 1e-5, 0)
            } else {
                (1.0 + k as f64 * 1e-5, 0)
            };
            rows.push(rec(id, t, px, flags));
            // reference: alternating 1e-5 log moves -> nonzero sigma
            if k > 0 {
                ref_px *= if k % 2 == 0 { 1.00001 } else { 0.99999 };
            }
            refs.push(rec(ref_id, t, ref_px, 0));
        }
        write_day(&root, id, day, &rows);
        write_day(&root, ref_id, day, &refs);
        let d: NaiveDate = day.parse().unwrap();
        let r = check(
            &root, id, Some(d), Some(d), 60_000, 60_000,
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 8.0, step_ms: 60_000, sigma: None, edge_tol_ms: 60_000, lag_ms: 0, seam_root: None }),
            10, 100, &[],
        ).unwrap();
        assert_eq!(r["duplicate_ts"], 0);
        assert_eq!(r["out_of_order"], 0);
        assert_eq!(r["gaps_over_max"], 0, "{r}");
        assert_eq!(r["flat_fill_runs"], 0, "{r}");
        assert_eq!(r["heartbeat_flat_runs"], 1, "{r}");
        assert!(r["jump"]["sigma_daily"].as_f64().unwrap() > 0.0, "{r}");
        assert_eq!(r["jumps_over_k"], 0, "{r}");
        assert_eq!(r["ok"], true, "{r}");
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn gappy_window_reports_each_violation() {
        let root = tmp("bad");
        let bad = 33u64;
        let ref_id = 44u64;
        let day = "2026-12-02";
        let d0 = day_start_ms(day.parse().unwrap());
        let mut rows = vec![];
        let mut refs = vec![];
        for k in 0..10i64 {
            rows.push(rec(bad, d0 + k * 1000, 1.0, 0));
            refs.push(rec(ref_id, d0 + k * 1000, 100.0, 0));
        }
        rows.push(rec(bad, d0 + 10_000, 1.0, 0));
        rows.push(rec(bad, d0 + 10_000, 1.0, 0)); // duplicate ts
        rows.push(rec(bad, d0 + 5_000, 1.0, 0)); // out of order
        for k in 0..12i64 {
            rows.push(rec(bad, d0 + 10_000 + k * 10_000, 1.0, 0));
            refs.push(rec(ref_id, d0 + 10_000 + k * 10_000, 100.0, 0));
        }
        // 80 s hole, then an unflagged identical mid/bid/ask run spanning 70 s
        for k in 0..8i64 {
            rows.push(rec(bad, d0 + 200_000 + k * 10_000, 1.0, 0));
            refs.push(rec(ref_id, d0 + 200_000 + k * 10_000, 100.0, 0));
        }
        // a 200 bp step against the flat reference
        rows.push(rec(bad, d0 + 290_000, 1.02, 0));
        refs.push(rec(ref_id, d0 + 290_000, 100.0, 0));
        let mut t = d0 + 350_000;
        while t < d0 + MS_PER_DAY {
            rows.push(rec(bad, t, 1.02, 0));
            refs.push(rec(ref_id, t, 100.0, 0));
            t += 60_000;
        }
        rows.push(rec(bad, d0 + MS_PER_DAY - 1, 1.02, 0));
        refs.push(rec(ref_id, d0 + MS_PER_DAY - 1, 100.0, 0));
        write_day(&root, bad, day, &rows);
        write_day(&root, ref_id, day, &refs);
        let d: NaiveDate = day.parse().unwrap();
        // Explicit sigma: the flat reference yields no derived sigma (now treated
        // as ref_sigma_missing, which would mask the jump assertion below).
        let r = check(
            &root, bad, Some(d), Some(d), 60_000, 60_000,
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 8.0, step_ms: 10_000, sigma: Some(1e-4), edge_tol_ms: 60_000, lag_ms: 0, seam_root: None }),
            5, 100, &[],
        ).unwrap();
        assert!(r["duplicate_ts"].as_u64().unwrap() >= 1, "{r}");
        assert!(r["out_of_order"].as_u64().unwrap() >= 1, "{r}");
        assert!(r["gaps_over_max"].as_u64().unwrap() >= 1, "gap: {r}");
        assert!(r["flat_fill_runs"].as_u64().unwrap() >= 1, "flat: {r}");
        assert!(r["jumps_over_k"].as_u64().unwrap() >= 1, "jump: {r}");
        assert_eq!(r["ok"], false);
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn curve_only_legs_allow_300s_gap() {
        let root = tmp("curve");
        let id = 55u64;
        let d0 = day_start_ms("2026-12-03".parse().unwrap());
        let mut rows = vec![];
        let mut t = d0;
        while t < d0 + MS_PER_DAY {
            if t >= d0 + 60_000 && t < d0 + 180_000 {
                t += 60_000;
                continue;
            }
            rows.push(rec(id, t, 1.0, FLAG_HEARTBEAT_SENTINEL));
            t += 60_000;
        }
        write_day(&root, id, "2026-12-03", &rows);
        let from: NaiveDate = "2026-12-03".parse().unwrap();
        let base = check(&root, id, Some(from), Some(from), 60_000, 60_000, None, 5, 100, &[]).unwrap();
        assert!(base["gaps_over_max"].as_u64().unwrap() >= 1);
        assert_eq!(base["ok"], false);
        let curve = check(&root, id, Some(from), Some(from), 300_000, 60_000, None, 5, 100, &[]).unwrap();
        assert_eq!(curve["gaps_over_max"], 0, "curve: {curve}");
        assert_eq!(curve["ok"], true, "curve: {curve}");
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn ref_map_parses_skip_and_override() {
        let p = std::env::temp_dir().join(format!("crefmap-{}.txt", std::process::id()));
        std::fs::write(&p, "1=2\n3=-\n# comment\n5=6 # trailing\n").unwrap();
        let m = parse_ref_map(&p).unwrap();
        assert_eq!(m.get(&1), Some(&Some(2)));
        assert_eq!(m.get(&3), Some(&None));
        assert_eq!(m.get(&5), Some(&Some(6)));
        std::fs::remove_file(&p).ok();
    }
    #[test]
    fn empty_or_absent_series_without_range_fails() {
        let root = tmp("absent");
        let d: NaiveDate = "2026-12-04".parse().unwrap();
        // absent ticker, unbounded range
        let r = check(&root, 999, None, None, 60_000, 60_000, None, 5, 100, &[]).unwrap();
        assert_eq!(r["ok"], false, "{r}");
        // absent ticker, from-only
        let r = check(&root, 999, Some(d), None, 60_000, 60_000, None, 5, 100, &[]).unwrap();
        assert_eq!(r["ok"], false, "{r}");
        // absent ticker, complete range -> missing shards / empty
        let r = check(&root, 999, Some(d), Some(d), 60_000, 60_000, None, 5, 100, &[]).unwrap();
        assert_eq!(r["ok"], false, "{r}");
        assert!(!r["missing_shards"].as_array().unwrap().is_empty(), "{r}");
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn late_or_empty_reference_fails_ref_missing() {
        // Checked series covers the day; ref starts 1 h late (and empty variant).
        let root = tmp("lateref");
        let (id, ref_id) = (71u64, 72u64);
        let day = "2026-12-05";
        let d0 = day_start_ms(day.parse().unwrap());
        let mut rows = vec![]; let mut refs = vec![];
        let mut t = d0;
        while t < d0 + MS_PER_DAY {
            rows.push(rec(id, t, 1.0 + (t / 60_000 % 97) as f64 * 1e-5, 0));
            if t >= d0 + 3_600_000 { refs.push(rec(ref_id, t, 100.0, 0)); }
            t += 60_000;
        }
        write_day(&root, id, day, &rows);
        write_day(&root, ref_id, day, &refs);
        let d: NaiveDate = day.parse().unwrap();
        let r = check(&root, id, Some(d), Some(d), 60_000, 60_000,
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 10.0, step_ms: 60_000, sigma: Some(0.01), edge_tol_ms: 60_000, lag_ms: 0, seam_root: None }), 10, 100, &[]).unwrap();
        assert!(r["ref_missing"].as_u64().unwrap() > 0, "late ref must count ref_missing: {r}");
        assert_eq!(r["ok"], false, "{r}");

        // Empty reference: no rows at all -> ref_missing>0, ok=false (was ok=true).
        let root2 = tmp("emptyref");
        write_day(&root2, id, day, &rows);
        let r2 = check(&root2, id, Some(d), Some(d), 60_000, 60_000,
            Some(&JumpCfg { ref_root: root2.clone(), ref_id: 4242, k: 10.0, step_ms: 60_000, sigma: Some(0.01), edge_tol_ms: 60_000, lag_ms: 0, seam_root: None }), 10, 100, &[]).unwrap();
        assert!(r2["ref_missing"].as_u64().unwrap() > 0, "{r2}");
        assert_eq!(r2["ok"], false, "{r2}");
        std::fs::remove_dir_all(&root).ok(); std::fs::remove_dir_all(&root2).ok();
    }

    #[test]
    fn ref_missing_shards_fail_ok() {
        let root = tmp("refshards");
        let (id, ref_id) = (73u64, 74u64);
        let d0 = day_start_ms("2026-12-06".parse().unwrap());
        let mut rows = vec![]; let mut refs = vec![];
        let mut t = d0;
        while t < d0 + MS_PER_DAY {
            rows.push(rec(id, t, 1.0 + (t / 60_000 % 89) as f64 * 1e-5, 0));
            refs.push(rec(ref_id, t, 100.0, 0));
            t += 60_000;
        }
        write_day(&root, id, "2026-12-06", &rows);
        write_day(&root, ref_id, "2026-12-06", &refs);
        rows.clear(); // day2: checked present, ref absent
        let d1 = d0 + MS_PER_DAY;
        let mut t = d1;
        while t < d1 + MS_PER_DAY { rows.push(rec(id, t, 1.0, 0)); t += 60_000; }
        write_day(&root, id, "2026-12-07", &rows);
        let from: NaiveDate = "2026-12-06".parse().unwrap();
        let to: NaiveDate = "2026-12-07".parse().unwrap();
        let r = check(&root, id, Some(from), Some(to), 60_000, 60_000,
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 10.0, step_ms: 60_000, sigma: Some(0.01), edge_tol_ms: 60_000, lag_ms: 0, seam_root: None }), 10, 100, &[]).unwrap();
        assert_eq!(r["ref_missing_shards"].as_array().unwrap().len(), 1, "{r}");
        assert_eq!(r["ok"], false, "{r}");
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn single_sentinel_flag_does_not_excuse_stale_flat_run() {
        let root = tmp("staleflat");
        let id = 75u64;
        let d0 = day_start_ms("2026-12-08".parse().unwrap());
        let mut rows = vec![];
        for k in 0..20i64 {
            // one flagged row in the middle of a 19-min identical run
            let flags = if k == 10 { FLAG_HEARTBEAT_SENTINEL } else { 0 };
            rows.push(rec(id, d0 + k * 60_000, 1.0, flags));
        }
        let mut t = d0 + 20 * 60_000;
        while t < d0 + MS_PER_DAY { rows.push(rec(id, t, 1.0 + (t / 60_000) as f64 * 1e-5, 0)); t += 60_000; }
        write_day(&root, id, "2026-12-08", &rows);
        let d: NaiveDate = "2026-12-08".parse().unwrap();
        let r = check(&root, id, Some(d), Some(d), 60_000, 60_000, None, 5, 100, &[]).unwrap();
        assert!(r["flat_fill_runs"].as_u64().unwrap() >= 1, "single flag must not excuse stale run: {r}");
        assert_eq!(r["ok"], false, "{r}");
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn jump_step_zero_without_sigma_is_ref_missing_not_zero_threshold() {
        let root = tmp("step0");
        let (id, ref_id) = (76u64, 77u64);
        let d0 = day_start_ms("2026-12-09".parse().unwrap());
        let mut rows = vec![]; let mut refs = vec![];
        for k in 0..10i64 {
            rows.push(rec(id, d0 + k * 60_000, 1.0 + k as f64 * 0.01, 0)); // 100bp/step moves
            refs.push(rec(ref_id, d0 + k * 60_000, 100.0, 0));
        }
        write_day(&root, id, "2026-12-09", &rows);
        write_day(&root, ref_id, "2026-12-09", &refs);
        let d: NaiveDate = "2026-12-09".parse().unwrap();
        // sigma None + step 0: main() rejects; check() must fail (ref_sigma_missing), not flag every move / pass.
        let r = check(&root, id, Some(d), Some(d), 3_600_000, 3_600_000,
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 10.0, step_ms: 0, sigma: None, edge_tol_ms: 60_000, lag_ms: 0, seam_root: None }), 5, 100, &[]).unwrap();
        assert_eq!(r["jump"]["ref_sigma_missing"], true, "{r}");
        assert_eq!(r["ok"], false, "{r}");
        // step 0 WITH sigma: consecutive-row cursor path runs (O(n log n)) and completes fast.
        let r = check(&root, id, Some(d), Some(d), 3_600_000, 3_600_000,
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 10.0, step_ms: 0, sigma: Some(0.001), edge_tol_ms: 60_000, lag_ms: 0, seam_root: None }), 5, 100, &[]).unwrap();
        assert!(r["jump"]["ref_missing"].as_u64().unwrap() == 0, "{r}");
        assert_eq!(r["jump"]["jumps_over_k"].as_u64().unwrap(), 9, "9 consecutive 100bp steps must all flag: {r}");
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn ref_first_row_within_edge_tol_seeds_sigma_and_passes() {
        // Real 1 s / 30 s late first ref row (extra rows at d0+late, then minute
        // grid). Checked rows TRACK the reference walk exactly (same alternating
        // +-1bp moves from 1.0), so excess=0 regardless of derived sigma.
        // Previously checked sawtooth-wrapped (-9.6bp/97min) vs +-1bp ref ->
        // derived sigma 0.000379/day, jumps_over_k=15, ok=false: RED fixture.
        for late_ms in [1_000i64, 30_000] {
            let root = tmp(&format!("refedge{late_ms}"));
            let (id, ref_id) = (81u64, 82u64);
            let day = "2026-12-10";
            let d0 = day_start_ms(day.parse().unwrap());
            let mut rows = vec![]; let mut refs = vec![];
            let mut px = 1.0f64; let mut ref_px = 100.0f64;
            // walk value at minute k (k=0 baseline)
            let walk = |k: i64| -> f64 { if k % 2 == 0 { 1.00001 } else { 0.99999 } };
            let mut t = d0; let mut k = 0i64;
            // checked + ref minute rows
            while t < d0 + MS_PER_DAY {
                if k > 0 { let m = walk(k); px *= m; ref_px *= m; }
                rows.push(rec(id, t, px, 0));
                refs.push(rec(ref_id, t, ref_px, 0));
                t += 60_000; k += 1;
            }
            // Shift ref first row later by late_ms: rebuild refs with first row at d0+late.
            let mut refs2 = vec![rec(ref_id, d0 + late_ms, 100.0, 0)];
            // subsequent ref rows at d0+60s,120s,... carrying walk from k=1
            let mut rp = 100.0f64;
            for kk in 1..(MS_PER_DAY / 60_000) {
                rp *= walk(kk);
                refs2.push(rec(ref_id, d0 + kk * 60_000, rp, 0));
            }
            write_day(&root, id, day, &rows);
            write_day(&root, ref_id, day, &refs2);
            let d: NaiveDate = day.parse().unwrap();
            for sigma in [None, Some(0.01)] {
                let r = check(&root, id, Some(d), Some(d), 60_000, 60_000,
                    Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 10.0, step_ms: 60_000, sigma, edge_tol_ms: 60_000, lag_ms: 0, seam_root: None }), 5, 100, &[]).unwrap();
                assert_eq!(r["ref_missing"].as_u64().unwrap(), 0, "late={late_ms} sigma={sigma:?}: {r}");
                assert_eq!(r["ok"], true, "late={late_ms} sigma={sigma:?}: {r}");
            }
            std::fs::remove_dir_all(&root).ok();
        }
    }

    #[test]
    fn off_grid_reference_still_covers_every_step() {
        // Live refs carry arbitrary-ms stamps (1 s ref at a 500 ms offset),
        // never aligned to the 60 s step grid. The gap measure must still see
        // full coverage: the old span measure (last row <= t_prev to first row
        // >= t) was always >= step and flagged EVERY step ref_missing.
        let root = tmp("refoffgrid");
        let (id, ref_id) = (91u64, 92u64);
        let day = "2026-12-11";
        let d0 = day_start_ms(day.parse().unwrap());
        let mut rows = vec![]; let mut refs = vec![];
        let mut t = d0;
        while t < d0 + MS_PER_DAY {
            rows.push(rec(id, t, 1.0 + (t / 60_000 % 89) as f64 * 1e-5, 0));
            t += 60_000;
        }
        let mut rt = d0 + 500;
        while rt < d0 + MS_PER_DAY {
            refs.push(rec(ref_id, rt, 100.0 + (rt / 1000 % 89) as f64 * 1e-5, 0));
            rt += 1_000;
        }
        write_day(&root, id, day, &rows);
        write_day(&root, ref_id, day, &refs);
        let d: NaiveDate = day.parse().unwrap();
        let r = check(&root, id, Some(d), Some(d), 60_000, 60_000,
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 10.0, step_ms: 60_000, sigma: Some(0.01), edge_tol_ms: 60_000, lag_ms: 0, seam_root: None }), 10, 100, &[]).unwrap();
        assert_eq!(r["jump"]["ref_missing"].as_u64().unwrap(), 0, "off-grid ref covers every step: {r}");
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn reference_ending_inside_step_counts_tail() {
        // Ref (1 s dense) ends 30 s into a 60 s step, tol 10 s: the uncovered
        // tail t - last.ts = 30 s must count. The old code tested only
        // t_prev - last.ts, negative here, and passed.
        let root = tmp("reftailstep");
        let (id, ref_id) = (93u64, 94u64);
        let day = "2026-12-12";
        let d0 = day_start_ms(day.parse().unwrap());
        let ref_end = d0 + 10 * 3_600_000 + 30_000;
        let mut rows = vec![]; let mut refs = vec![];
        let mut t = d0;
        while t < d0 + MS_PER_DAY {
            rows.push(rec(id, t, 1.0 + (t / 60_000 % 89) as f64 * 1e-5, 0));
            t += 60_000;
        }
        let mut rt = d0;
        while rt <= ref_end {
            refs.push(rec(ref_id, rt, 100.0 + (rt / 1000 % 89) as f64 * 1e-5, 0));
            rt += 1_000;
        }
        write_day(&root, id, day, &rows);
        write_day(&root, ref_id, day, &refs);
        let d: NaiveDate = day.parse().unwrap();
        let r = check(&root, id, Some(d), Some(d), 60_000, 60_000,
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 10.0, step_ms: 60_000, sigma: Some(0.01), edge_tol_ms: 10_000, lag_ms: 0, seam_root: None }), 10, 100, &[]).unwrap();
        assert!(r["jump"]["ref_missing"].as_u64().unwrap() > 0, "ref ending inside the step must count its tail: {r}");
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn truncated_reference_tail_fails_ref_missing() {
        // Ref ends 2h before range end: mid_at carries last price flat.
        // Must count ref_missing and ok=false (MF-2 tail).
        let root = tmp("reftail");
        let (id, ref_id) = (86u64, 87u64);
        let day = "2026-12-12";
        let d0 = day_start_ms(day.parse().unwrap());
        let mut rows = vec![]; let mut refs = vec![];
        let mut t = d0;
        while t < d0 + MS_PER_DAY {
            rows.push(rec(id, t, 1.0 + (t / 60_000 % 89) as f64 * 1e-5, 0));
            if t < d0 + MS_PER_DAY - 7_200_000 { refs.push(rec(ref_id, t, 100.0, 0)); }
            t += 60_000;
        }
        write_day(&root, id, day, &rows);
        write_day(&root, ref_id, day, &refs);
        let d: NaiveDate = day.parse().unwrap();
        let r = check(&root, id, Some(d), Some(d), 60_000, 60_000,
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 10.0, step_ms: 60_000, sigma: Some(0.01), edge_tol_ms: 60_000, lag_ms: 0, seam_root: None }), 10, 100, &[]).unwrap();
        assert!(r["ref_missing"].as_u64().unwrap() > 0, "truncated ref tail must fail: {r}");
        assert_eq!(r["ok"], false, "{r}");
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn interior_hole_reference_fails_ref_missing() {
        // Ref hole 12:00-14:00 interior: steps inside hole must ref_missing.
        let root = tmp("refhole");
        let (id, ref_id) = (88u64, 89u64);
        let day = "2026-12-13";
        let d0 = day_start_ms(day.parse().unwrap());
        let mut rows = vec![]; let mut refs = vec![];
        let mut t = d0;
        while t < d0 + MS_PER_DAY {
            rows.push(rec(id, t, 1.0 + (t / 60_000 % 89) as f64 * 1e-5, 0));
            if !(t >= d0 + 12 * 3_600_000 && t < d0 + 14 * 3_600_000) { refs.push(rec(ref_id, t, 100.0, 0)); }
            t += 60_000;
        }
        write_day(&root, id, day, &rows);
        write_day(&root, ref_id, day, &refs);
        let d: NaiveDate = day.parse().unwrap();
        let r = check(&root, id, Some(d), Some(d), 60_000, 60_000,
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 10.0, step_ms: 60_000, sigma: Some(0.01), edge_tol_ms: 60_000, lag_ms: 0, seam_root: None }), 10, 100, &[]).unwrap();
        assert!(r["ref_missing"].as_u64().unwrap() > 0, "interior ref hole must fail: {r}");
        assert_eq!(r["ok"], false, "{r}");
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn jump_step_zero_row_search_is_linear() {
        // Step 0 walks every distinct ts with a monotone cursor; the old code
        // re-scanned from t_prev each step (O(n^2)). 200k rows must finish
        // quickly and check every step.
        let root = tmp("step0");
        let (id, ref_id) = (98u64, 99u64);
        let day = "2026-12-15";
        let d0 = day_start_ms(day.parse().unwrap());
        let n = 200_000i64;
        let rows: Vec<_> = (0..n).map(|k| rec(id, d0 + k * 400, 1.0 + (k % 89) as f64 * 1e-5, 0)).collect();
        let refs: Vec<_> = (0..n).map(|k| rec(ref_id, d0 + k * 400, 100.0 + (k % 89) as f64 * 1e-5, 0)).collect();
        write_day(&root, id, day, &rows);
        write_day(&root, ref_id, day, &refs);
        let d: NaiveDate = day.parse().unwrap();
        let t0 = std::time::Instant::now();
        let r = check(&root, id, Some(d), Some(d), 60_000, 60_000,
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 10.0, step_ms: 0, sigma: Some(0.01), edge_tol_ms: 60_000, lag_ms: 0, seam_root: None }), 10, 100, &[]).unwrap();
        let el = t0.elapsed();
        assert!(r["jump"]["step_ms"] == 1000, "{r}");
        assert!(el.as_secs() < 10, "step-0 over {n} rows took {el:?}: row search is not linear");
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn ref_hole_at_max_gap_with_step_slips_nothing() {
        // Ref rows every 60 s except a 90 s hole. Step 60 s, tol 60 s: the
        // step crossing the hole (last ref <= t_prev, first ref >= t) spans
        // 90 s > 60 s -> must fail. The old per-endpoint check passed both
        // endpoints (each within 60 s of a ref row) and let the hole through.
        let root = tmp("refhole90");
        let (id, ref_id) = (95u64, 96u64);
        let day = "2026-12-14";
        let d0 = day_start_ms(day.parse().unwrap());
        let hole = (d0 + 10 * 3_600_000, d0 + 10 * 3_600_000 + 90_000);
        let mut rows = vec![]; let mut refs = vec![];
        let mut t = d0;
        while t < d0 + MS_PER_DAY {
            rows.push(rec(id, t, 1.0 + (t / 60_000 % 89) as f64 * 1e-5, 0));
            if !(t > hole.0 && t < hole.1) { refs.push(rec(ref_id, t, 100.0, 0)); }
            t += 60_000;
        }
        write_day(&root, id, day, &rows);
        write_day(&root, ref_id, day, &refs);
        let d: NaiveDate = day.parse().unwrap();
        let r = check(&root, id, Some(d), Some(d), 60_000, 60_000,
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 10.0, step_ms: 60_000, sigma: Some(0.01), edge_tol_ms: 60_000, lag_ms: 0, seam_root: None }), 10, 100, &[]).unwrap();
        assert!(r["ref_missing"].as_u64().unwrap() > 0, "90 s ref hole with 60 s step must fail: {r}");
        assert_eq!(r["ok"], false, "{r}");
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn gap_straddling_allowed_day_still_counts() {
        // Rows on 12-13 only; range from 12-12 (allowed, no shard) to 12-13.
        // The leading gap 12-12T00:00..first row is 12 h, of which 24 h-... is
        // on the allowed day but the remainder is inside the live day -> the
        // uncovered part exceeds max_gap and must count.
        let root = tmp("straddle");
        let id = 97u64;
        let d0 = day_start_ms("2026-12-13".parse().unwrap());
        // rows start 6 h into the live day: 6 h of uncovered live time
        let rows: Vec<_> = (360..(MS_PER_DAY / 60_000)).map(|k| rec(id, d0 + k * 60_000, 1.0 + k as f64 * 1e-5, 0)).collect();
        write_day(&root, id, "2026-12-13", &rows);
        let from: NaiveDate = "2026-12-12".parse().unwrap();
        let to: NaiveDate = "2026-12-13".parse().unwrap();
        let allow = vec!["2026-12-12".to_string()];
        let r = check(&root, id, Some(from), Some(to), 60_000, 60_000, None, 5, 100, &allow).unwrap();
        assert!(r["gaps_over_max"].as_u64().unwrap() >= 1, "straddling gap must count: {r}");
        // Same range, rows from the live day's start: the whole gap lies in
        // the allowed day -> exempt.
        let root2 = tmp("inside");
        let rows: Vec<_> = (0..(MS_PER_DAY / 60_000)).map(|k| rec(id, d0 + k * 60_000, 1.0 + k as f64 * 1e-5, 0)).collect();
        write_day(&root2, id, "2026-12-13", &rows);
        let allow = vec!["2026-12-12".to_string()];
        let r2 = check(&root2, id, Some(from), Some(to), 60_000, 60_000, None, 5, 100, &allow).unwrap();
        assert_eq!(r2["gaps_over_max"], 0, "gap wholly in allowed day must be exempt: {r2}");
        assert_eq!(r2["ok"], true, "{r2}");
        std::fs::remove_dir_all(&root).ok();
        std::fs::remove_dir_all(&root2).ok();
    }

    #[test]
    fn allow_days_tolerates_listed_missing_shard_only() {
        let root = tmp("allowdays");
        let id = 85u64;
        let d0 = day_start_ms("2026-12-11".parse().unwrap());
        let mut rows = vec![];
        let mut t = d0;
        while t < d0 + MS_PER_DAY { rows.push(rec(id, t, 1.0 + (t / 60_000 % 89) as f64 * 1e-5, 0)); t += 60_000; }
        write_day(&root, id, "2026-12-11", &rows);
        let from: NaiveDate = "2026-12-11".parse().unwrap();
        let to: NaiveDate = "2026-12-12".parse().unwrap();
        let allow = vec!["2026-12-12".to_string()];
        let r = check(&root, id, Some(from), Some(to), 60_000, 60_000, None, 5, 100, &allow).unwrap();
        assert_eq!(r["allowed_missing_shards"].as_array().unwrap().len(), 1, "{r}");
        assert_eq!(r["missing_shards"].as_array().unwrap().len(), 0, "{r}");
        assert_eq!(r["gaps_over_max"], 0, "allowed day must be gap-exempt: {r}");
        assert_eq!(r["ok"], true, "allowed missing day must pass ok: {r}");
        let r2 = check(&root, id, Some(from), Some(to), 60_000, 60_000, None, 5, 100, &[]).unwrap();
        assert_eq!(r2["missing_shards"].as_array().unwrap().len(), 1, "{r2}");
        std::fs::remove_dir_all(&root).ok();
    }

    // ---- --seam-root (r5: the range-edge stitch was never jump-checked) ----

    /// Prod root: checked + reference on 12-14..12-16 (1-min rows, reference wiggles 1e-5);
    /// staging root: the checked 12-15 only, at `lvl_bp` off the prod level. Returns the check.
    fn seam_case(lvl_bp: f64, drop_next_day: bool) -> serde_json::Value {
        let (prod, stg) = (tmp("seam-prod"), tmp("seam-stg"));
        let (id, ref_id) = (61u64, 62u64);
        for (k, day) in ["2026-12-14", "2026-12-15", "2026-12-16"].iter().enumerate() {
            let d0 = day_start_ms(day.parse().unwrap());
            let (mut c, mut r, mut st) = (vec![], vec![], vec![]);
            for m in 0..(MS_PER_DAY / 60_000) {
                let t = d0 + m * 60_000;
                let w = if (k as i64 * 1440 + m) % 2 == 0 { 1.000_01 } else { 0.999_99 };
                r.push(rec(ref_id, t, w, 0));
                c.push(rec(id, t, w, 0));
                st.push(rec(id, t, w * (lvl_bp * 1e-4f64).exp(), 0));
            }
            write_day(&prod, ref_id, day, &r);
            if !(drop_next_day && k == 2) {
                write_day(&prod, id, day, &c);
            }
            if k == 1 {
                write_day(&stg, id, day, &st);
            }
        }
        let d: NaiveDate = "2026-12-15".parse().unwrap();
        let cfg = JumpCfg { ref_root: prod.clone(), ref_id, k: 10.0, step_ms: 60_000, sigma: None, edge_tol_ms: 60_000, lag_ms: 0, seam_root: Some(prod.clone()) };
        let r = check(&stg, id, Some(d), Some(d), 60_000, 60_000, Some(&cfg), 10, 100, &[]).unwrap();
        std::fs::remove_dir_all(&prod).ok();
        std::fs::remove_dir_all(&stg).ok();
        r
    }

    #[test]
    fn seams_pass_a_staged_day_at_the_prod_level() {
        let r = seam_case(0.0, false);
        let seams = r["jump"]["seams"].as_array().unwrap();
        assert_eq!(seams.len(), 2, "{r}");
        assert!(seams.iter().all(|s| s["ok"] == true), "{r}");
        assert_eq!(r["jumps_over_k"], 0, "{r}");
        assert_eq!(r["ok"], true, "{r}");
    }

    #[test]
    fn seams_fail_a_staged_day_offset_from_its_neighbours() {
        // 30 bp level offset over the whole staged day: every inner step is clean (the
        // offset cancels), only the two outer stitches see it (thr ~3.7 bp at 2 min).
        let r = seam_case(30.0, false);
        let seams = r["jump"]["seams"].as_array().unwrap();
        assert!(seams.iter().all(|s| s["ok"] == false && s.get("missing").is_none()), "{r}");
        assert!((seams[0]["excess_bps"].as_f64().unwrap() - 30.0).abs() < 0.5, "{r}");
        assert_eq!(r["jump"]["seam_jumps"], 2, "{r}");
        assert_eq!(r["jumps_over_k"], 2, "{r}");
        assert_eq!(r["ok"], false, "{r}");
        // without --seam-root the same day passes: the gap this closes
        let (stg, prod) = (tmp("seam-off-stg"), tmp("seam-off-prod"));
        let d0 = day_start_ms("2026-12-15".parse().unwrap());
        let rows: Vec<IndexRecord> = (0..1440).map(|m| rec(61, d0 + m * 60_000, if m % 2 == 0 { 1.003 } else { 1.002_98 }, 0)).collect();
        let refs: Vec<IndexRecord> = (0..1440).map(|m| rec(62, d0 + m * 60_000, if m % 2 == 0 { 1.000_01 } else { 0.999_99 }, 0)).collect();
        write_day(&stg, 61, "2026-12-15", &rows);
        write_day(&prod, 62, "2026-12-15", &refs);
        let d: NaiveDate = "2026-12-15".parse().unwrap();
        let cfg = JumpCfg { ref_root: prod.clone(), ref_id: 62, k: 10.0, step_ms: 60_000, sigma: None, edge_tol_ms: 60_000, lag_ms: 0, seam_root: None };
        let off = check(&stg, 61, Some(d), Some(d), 60_000, 60_000, Some(&cfg), 10, 100, &[]).unwrap();
        assert_eq!(off["ok"], true, "{off}");
        assert!(off["jump"].get("seams").is_none(), "{off}");
        std::fs::remove_dir_all(&stg).ok();
        std::fs::remove_dir_all(&prod).ok();
    }

    #[test]
    fn seam_without_a_neighbour_day_fails_missing() {
        let r = seam_case(0.0, true);
        let seams = r["jump"]["seams"].as_array().unwrap();
        assert_eq!(seams[0]["ok"], true, "{r}");
        assert_eq!(seams[1]["ok"], false, "{r}");
        assert!(seams[1]["missing"].is_string(), "{r}");
        assert_eq!(r["seam_missing"], 1, "{r}");
        assert_eq!(r["ok"], false, "{r}");
    }

    // ---- --level-root (r6: a level offset passes every return check) ----

    const LV_ID: u64 = 71;
    const LV_BRIDGE: u64 = 72;

    /// Ratio (asset / bridge) wiggles 1e-5 a minute; the bridge trends 2e-4 a minute, so
    /// sigma of the RATIO (~1e-5 / sqrt(min)) is far under the bridge's own. Live root: the
    /// bridge on 12-14..12-15 and the asset on 12-14 plus 12-15 outside `hole` (minutes);
    /// staged root: the asset on 12-15 at `off(minute)` bp off the live level everywhere.
    fn level_case(hole: std::ops::Range<i64>, off: impl Fn(i64) -> f64, live_tail_backfill_bp: Option<f64>, with_sigma_day: bool) -> (PathBuf, PathBuf) {
        let (live, stg) = (tmp("lv-live"), tmp("lv-stg"));
        for (k, day) in ["2026-12-14", "2026-12-15"].iter().enumerate() {
            let d0 = day_start_ms(day.parse().unwrap());
            let (mut a, mut b, mut st) = (vec![], vec![], vec![]);
            for m in 0..1440i64 {
                let t = d0 + m * 60_000;
                let n = k as i64 * 1440 + m;
                let ratio = 1.0 + if n % 2 == 0 { 1e-5 } else { -1e-5 };
                let br = 2000.0 * (2e-4 * n as f64).exp();
                b.push(rec(LV_BRIDGE, t, br, 0));
                if k == 1 && hole.contains(&m) {
                    if let Some(bp) = live_tail_backfill_bp {
                        // a BACKFILL row in the live root (a past merge): never a reference
                        a.push(rec(LV_ID, t, ratio * br * (bp * 1e-4f64).exp(), FLAG_HISTORICAL_BACKFILL));
                    }
                } else if k == 1 || with_sigma_day {
                    a.push(rec(LV_ID, t, ratio * br, 0));
                }
                if k == 1 {
                    st.push(rec(LV_ID, t, ratio * br * (off(m) * 1e-4f64).exp(), 0));
                }
            }
            write_day(&live, LV_BRIDGE, day, &b);
            if !a.is_empty() {
                write_day(&live, LV_ID, day, &a);
            }
            if k == 1 {
                write_day(&stg, LV_ID, day, &st);
            }
        }
        (live, stg)
    }

    fn lv_cfg(live: &Path, csv: Option<PathBuf>) -> LevelCfg {
        LevelCfg { root: live.to_path_buf(), ref_id: None, bridge_id: LV_BRIDGE, ref_csv: csv, k: 10.0, step_ms: 60_000, tol_ms: 60_000, sigma_days: 1 }
    }

    fn run_level(live: &Path, stg: &Path, csv: Option<PathBuf>) -> serde_json::Value {
        let d: NaiveDate = "2026-12-15".parse().unwrap();
        level_check(stg, LV_ID, d, d, &lv_cfg(live, csv), 10).unwrap()
    }

    #[test]
    fn level_passes_the_live_level_and_lists_both_stitches() {
        let (live, stg) = level_case(600..900, |_| 0.0, None, true);
        let v = run_level(&live, &stg, None);
        assert_eq!(v["ok"], true, "{v}");
        // ratio sigma, not the bridge's: thr = 10 * 1e-5 * ~2 (alternating) ~ 2 bp
        let thr = v["threshold_bps"].as_f64().unwrap();
        assert!(thr > 1.0 && thr < 3.0, "{v}");
        // the last live row (09:59) stays fresh (max_gap) at 10:00: 1440 - 299 points
        assert_eq!(v["points"], 1141, "{v}");
        // a stale live row is divided by the bridge at ITS ts: only the 0.2 bp ratio wiggle
        assert!(v["max_abs_bps"].as_f64().unwrap() < 0.21, "{v}");
        let st = v["stitches"].as_array().unwrap();
        assert_eq!(st.len(), 2, "{v}");
        assert_eq!(st[0]["edge"], "ref_end");
        assert_eq!(st[1]["edge"], "ref_start");
        assert!(st.iter().all(|s| s["ok"] == true), "{v}");
        std::fs::remove_dir_all(&live).ok();
        std::fs::remove_dir_all(&stg).ok();
    }

    #[test]
    fn level_fails_a_constant_offset_that_every_step_check_passes() {
        let (live, stg) = level_case(600..900, |_| 3.0, None, true);
        let v = run_level(&live, &stg, None);
        assert_eq!(v["ok"], false, "{v}");
        assert!((v["mean_bps"].as_f64().unwrap() - 3.0).abs() < 0.01, "{v}");
        assert_eq!(v["over_threshold"], 1141, "{v}");
        // the same staged day passes the return check vs the live series (offset cancels)
        let d: NaiveDate = "2026-12-15".parse().unwrap();
        let cfg = JumpCfg { ref_root: live.clone(), ref_id: LV_BRIDGE, k: 10.0, step_ms: 60_000, sigma: None, edge_tol_ms: 60_000, lag_ms: 0, seam_root: None };
        let j = check(&stg, LV_ID, Some(d), Some(d), 60_000, 60_000, Some(&cfg), 10, 100, &[]).unwrap();
        assert_eq!(j["jumps_over_k"], 0, "{j}");
        std::fs::remove_dir_all(&live).ok();
        std::fs::remove_dir_all(&stg).ok();
    }

    #[test]
    fn level_fails_an_inner_stitch_offset() {
        // staged drifts 4 bp off only from 14:00 (inside the live hole 10:00-15:00): the
        // merged day would step 4 bp at the 15:00 live|backfill stitch, inside the range.
        let (live, stg) = level_case(600..900, |m| if m >= 840 { 4.0 } else { 0.0 }, None, true);
        let v = run_level(&live, &stg, None);
        assert_eq!(v["ok"], false, "{v}");
        let st = v["stitches"].as_array().unwrap();
        assert_eq!(st[0]["ok"], true, "{v}");
        assert_eq!(st[1]["ok"], false, "{v}");
        assert!((st[1]["d_bps"].as_f64().unwrap() - 4.0).abs() < 0.01, "{v}");
        assert_eq!(st[1]["ts_ms"], day_start_ms("2026-12-15".parse().unwrap()) + 900 * 60_000, "{v}");
        std::fs::remove_dir_all(&live).ok();
        std::fs::remove_dir_all(&stg).ok();
    }

    #[test]
    fn level_never_uses_live_backfill_rows_and_fails_without_sigma() {
        // BACKFILL rows in the hole carry a 50 bp level: dropped, not compared.
        let (live, stg) = level_case(600..900, |_| 0.0, Some(50.0), true);
        let v = run_level(&live, &stg, None);
        assert_eq!(v["ok"], true, "{v}");
        assert_eq!(v["live_backfill_rows_dropped"], 300, "{v}");
        assert_eq!(v["points"], 1141, "{v}");
        std::fs::remove_dir_all(&live).ok();
        std::fs::remove_dir_all(&stg).ok();
        // no live asset in the trailing window -> no sigma -> fail, never a pass
        let (live, stg) = level_case(600..900, |_| 0.0, None, false);
        let v = run_level(&live, &stg, None);
        assert_eq!(v["ok"], false, "{v}");
        assert!(v["missing"].is_string(), "{v}");
        std::fs::remove_dir_all(&live).ok();
        std::fs::remove_dir_all(&stg).ok();
    }

    #[test]
    fn level_against_an_independent_csv_ratio() {
        let (live, stg) = level_case(0..0, |_| 0.0, None, true);
        let d0 = day_start_ms("2026-12-15".parse().unwrap());
        let csv = |bp: f64, tag: &str| {
            let p = live.join(format!("pool-{tag}.csv"));
            // one swap every 3 min (held between), starting the day before
            let mut body = String::from("ts_ms,price\n");
            for m in (-10..1440i64).step_by(3) {
                let ratio = 1.0 + if (1440 + m) % 2 == 0 { 1e-5 } else { -1e-5 };
                body.push_str(&format!("{},{}\n", d0 + m * 60_000, ratio * (bp * 1e-4f64).exp()));
            }
            std::fs::write(&p, body).unwrap();
            p
        };
        let ok = run_level_csv(&live, &stg, csv(0.0, "same"));
        assert_eq!(ok["ok"], true, "{ok}");
        assert_eq!(ok["points"], 1440, "{ok}");
        let off = run_level_csv(&live, &stg, csv(5.0, "off"));
        assert_eq!(off["ok"], false, "{off}");
        assert!((off["mean_bps"].as_f64().unwrap() + 5.0).abs() < 0.05, "{off}");
        std::fs::remove_dir_all(&live).ok();
        std::fs::remove_dir_all(&stg).ok();
    }

    fn run_level_csv(live: &Path, stg: &Path, csv: PathBuf) -> serde_json::Value {
        let d: NaiveDate = "2026-12-15".parse().unwrap();
        level_check(stg, LV_ID, d, d, &lv_cfg(live, Some(csv)), 10).unwrap()
    }

    // ---- --jump-ref-lag-ms (12-21: on-chain cbBTC lags 1-min BTC/USD spikes) ----

    /// sigma of the 12-21 CBBTC staging check (BTC/USD ref, 12-15..12-18): K=10
    /// at 60 s gives the 102.26 bp threshold both excursions crossed.
    const CBBTC_1221_SIGMA: f64 = 0.03880480542953528;

    fn lag_cfg(lag_ms: i64) -> JumpCfg {
        JumpCfg {
            ref_root: PathBuf::new(),
            ref_id: 2,
            k: 10.0,
            step_ms: 60_000,
            sigma: Some(CBBTC_1221_SIGMA),
            edge_tol_ms: 60_000,
            lag_ms,
            seam_root: None,
        }
    }

    fn row(ts: i64, mid: f64) -> Row {
        Row { ts, mid, bid: mid, ask: mid, flags: 0 }
    }

    /// 1 s rows over [t0, t0 + secs): ref steps +114 bp at second `jump_s`; the
    /// checked series is the reference delayed by `delay_s` (pure pool lag).
    fn lagged_pair(t0: i64, secs: i64, jump_s: i64, delay_s: i64) -> (Vec<Row>, Vec<Row>) {
        let px = |s: i64| {
            let wiggle = if s % 2 == 0 { 1.000_01 } else { 0.999_99 };
            let lvl = if s >= jump_s { (114e-4f64).exp() } else { 1.0 };
            100_000.0 * lvl * wiggle
        };
        let refs = (0..secs).map(|s| row(t0 + s * 1000, px(s))).collect();
        let chk = (0..secs).map(|s| row(t0 + s * 1000, px(s - delay_s))).collect();
        (chk, refs)
    }

    fn run_jump(chk: &[Row], refs: &[Row], lag_ms: i64) -> serde_json::Value {
        let (s, e) = (chk[0].ts, chk.last().unwrap().ts + 1000);
        jump_check(chk, refs, &lag_cfg(lag_ms), s, e, 20)
    }

    #[test]
    fn ref_lag_default_is_strict_and_flags_a_lagged_move() {
        let t0 = day_start_ms("2026-12-18".parse().unwrap());
        let (chk, refs) = lagged_pair(t0, 3600, 1800, 60);
        let r = run_jump(&chk, &refs, 0);
        assert_eq!(r["jumps_over_k"], 2, "lag 0 must stay strict: {r}");
        assert_eq!(r["lag_excused"], 0, "{r}");
        assert_eq!(r["ref_lag_ms"], 0, "{r}");
    }

    #[test]
    fn ref_lag_excuses_a_pool_that_follows_the_cex_late() {
        let t0 = day_start_ms("2026-12-18".parse().unwrap());
        for delay_s in [20, 45, 60, 90] {
            let (chk, refs) = lagged_pair(t0, 3600, 1800, delay_s);
            let r = run_jump(&chk, &refs, 120_000);
            assert_eq!(r["jumps_over_k"], 0, "delay {delay_s}s within lag 120s: {r}");
            assert!(r["lag_excused"].as_u64().unwrap() >= 1, "{r}");
            assert_eq!(r["ref_missing"], 0, "{r}");
            let ex = &r["lag_examples"][0];
            assert!(ex["lagged_excess_bps"].as_f64().unwrap() <= ex["threshold_bps"].as_f64().unwrap(), "{r}");
        }
        // A delay beyond the tolerance is not excused.
        let (chk, refs) = lagged_pair(t0, 3600, 1800, 240);
        let r = run_jump(&chk, &refs, 60_000);
        assert!(r["jumps_over_k"].as_u64().unwrap() >= 1, "240 s delay vs 60 s lag must fail: {r}");
    }

    #[test]
    fn ref_lag_still_fails_a_bad_print_spike_and_a_level_shift() {
        let t0 = day_start_ms("2026-12-18".parse().unwrap());
        // 1) one-minute +300 bp bad print (reverts): no lagged CEX move matches.
        let (mut chk, refs) = lagged_pair(t0, 3600, 1800, 60);
        for r in chk.iter_mut().filter(|r| (t0 + 2_400_000..t0 + 2_460_000).contains(&r.ts)) {
            r.mid *= (300e-4f64).exp();
        }
        let r = run_jump(&chk, &refs, 120_000);
        assert_eq!(r["jumps_over_k"], 2, "spike up + down must both fail with lag on: {r}");
        assert_eq!(r["lag_excused"], 2, "the real lagged move is still excused: {r}");
        // 2) permanent +250 bp level shift (bad leg / wrong decimals).
        let (mut chk, refs) = lagged_pair(t0, 3600, 1800, 0);
        for r in chk.iter_mut().filter(|r| r.ts >= t0 + 3_000_000) {
            r.mid *= (250e-4f64).exp();
        }
        let r = run_jump(&chk, &refs, 300_000);
        assert_eq!(r["jumps_over_k"], 1, "level shift must fail even at lag 300 s: {r}");
        // 3) checked moves the WRONG way to a CEX spike (sign flip), ~ the 12-17 shape
        // doubled: -114 bp while the reference does +114 bp.
        let (mut chk, refs) = lagged_pair(t0, 3600, 1800, 0);
        for r in chk.iter_mut().filter(|r| r.ts >= t0 + 1_800_000) {
            r.mid *= (-228e-4f64).exp();
        }
        let r = run_jump(&chk, &refs, 300_000);
        assert_eq!(r["jumps_over_k"], 1, "opposite move must fail: {r}");
    }

    #[test]
    fn lagged_excess_needs_a_forward_reference_window() {
        let t0 = 1_000_000i64;
        let refs: Vec<Row> = (0..600).map(|s| row(t0 + s * 1000, if s >= 300 { 101.0 } else { 100.0 })).collect();
        // checked +1% over [t0+300s, t0+360s]; ref +1% at t0+300s.
        let checked = (101.0f64 / 100.0).ln();
        // Path already lagging 10 s: window [t0+290s, t0+360s - d2] holds the move.
        let (ex, d2) = lagged_excess(checked, &refs, t0 + 300_000, t0 + 360_000, 10_000, 60_000, 60_000).unwrap();
        assert!(ex < 1e-12 && d2 <= 60_000, "({ex}, {d2})");
        // In step (d1 = 0): window starts at t0+300s, after the move -> no match.
        let (ex0, _) = lagged_excess(checked, &refs, t0 + 300_000, t0 + 360_000, 0, 60_000, 60_000).unwrap();
        assert!((ex0 - checked).abs() < 1e-12, "{ex0}");
        // lag 0 grid = {0}: only the unlagged window.
        let (ex0, d2) = lagged_excess(checked, &refs, t0 + 300_000, t0 + 360_000, 0, 0, 60_000).unwrap();
        assert!((ex0 - checked).abs() < 1e-12 && d2 == 0);
        // grid includes the lag itself when not a multiple of the grid.
        let flat = 0.0f64;
        let (_, d2) = lagged_excess(flat, &refs, t0 + 250_000, t0 + 306_000, 0, 7_000, 60_000).unwrap();
        assert_eq!(d2, 7_000);
    }

    /// 1 s rows: reference +`jump_bps` once at second `jump_s`; checked steps
    /// +`step_bps` at each second in `chk_steps` (cumulative).
    fn multi_pair(t0: i64, secs: i64, jump_s: i64, jump_bps: f64, chk_steps: &[(i64, f64)]) -> (Vec<Row>, Vec<Row>) {
        let wig = |s: i64| if s % 2 == 0 { 1.000_01 } else { 0.999_99 };
        let refs = (0..secs)
            .map(|s| row(t0 + s * 1000, 100_000.0 * wig(s) * if s >= jump_s { (jump_bps * 1e-4).exp() } else { 1.0 }))
            .collect();
        let chk = (0..secs)
            .map(|s| {
                let lvl: f64 = chk_steps.iter().filter(|(at, _)| s >= *at).map(|(_, b)| b * 1e-4).sum();
                row(t0 + s * 1000, 100_000.0 * wig(s) * lvl.exp())
            })
            .collect();
        (chk, refs)
    }

    #[test]
    fn ref_lag_never_lets_two_steps_claim_one_cex_move() {
        let t0 = day_start_ms("2026-12-18".parse().unwrap());
        for lag in [120_000, 300_000] {
            // ref +114 bp once at 1800 s; checked +114 bp at 1830 s AND 1890 s
            // (lasting +114 bp offset).
            let (chk, refs) = multi_pair(t0, 3600, 1800, 114.0, &[(1830, 114.0), (1890, 114.0)]);
            let r = run_jump(&chk, &refs, lag);
            assert!(r["jumps_over_k"].as_u64().unwrap() >= 1, "double claim must fail at lag {lag}: {r}");
            // three steps of +114 bp (lasting +228 bp offset).
            let (chk, refs) = multi_pair(t0, 3600, 1800, 114.0, &[(1830, 114.0), (1890, 114.0), (1950, 114.0)]);
            let r = run_jump(&chk, &refs, lag);
            assert!(r["jumps_over_k"].as_u64().unwrap() >= 2, "triple claim must fail at lag {lag}: {r}");
            // the honest single follow is still excused.
            let (chk, refs) = multi_pair(t0, 3600, 1800, 114.0, &[(1830, 114.0)]);
            let r = run_jump(&chk, &refs, lag);
            assert_eq!(r["jumps_over_k"], 0, "single lagged follow at lag {lag}: {r}");
        }
    }

    #[test]
    fn ref_lag_fails_a_pool_that_follows_a_cex_wick_and_never_returns() {
        let t0 = day_start_ms("2026-12-18".parse().unwrap());
        // ref wick: +114 bp at 1800 s, back at 1830 s. Checked: +114 bp at 1830 s, stays.
        let wig = |s: i64| if s % 2 == 0 { 1.000_01 } else { 0.999_99 };
        let refs: Vec<Row> = (0..3600)
            .map(|s| row(t0 + s * 1000, 100_000.0 * wig(s) * if (1800..1830).contains(&s) { (114e-4f64).exp() } else { 1.0 }))
            .collect();
        let chk: Vec<Row> = (0..3600)
            .map(|s| row(t0 + s * 1000, 100_000.0 * wig(s) * if s >= 1830 { (114e-4f64).exp() } else { 1.0 }))
            .collect();
        for lag in [120_000, 300_000] {
            let r = run_jump(&chk, &refs, lag);
            assert!(r["jumps_over_k"].as_u64().unwrap() >= 1, "wick w/o return must fail at lag {lag}: {r}");
        }
        // ...while a pool that follows the whole wick late passes.
        let chk2: Vec<Row> = (0..3600)
            .map(|s| row(t0 + s * 1000, 100_000.0 * wig(s) * if (1840..1870).contains(&s) { (114e-4f64).exp() } else { 1.0 }))
            .collect();
        let r = run_jump(&chk2, &refs, 120_000);
        assert_eq!(r["jumps_over_k"], 0, "late but complete wick follow: {r}");
    }

    #[test]
    fn ref_lag_open_at_range_end_cannot_hide_a_tail_move() {
        let t0 = day_start_ms("2026-12-18".parse().unwrap());
        // ref jumps 30 s before the last step; checked never follows (range ends).
        let (chk, refs) = multi_pair(t0, 3601, 3570, 114.0, &[]);
        let r = run_jump(&chk, &refs, 120_000);
        assert!(r["jumps_over_k"].as_u64().unwrap() >= 1, "{r}");
    }

    /// Lag tolerance proposed for CBBTC vs BTC/USD (`--ref-lag CBBTC=120000`).
    const FIXTURE_LAG_MS: i64 = 120_000;

    /// The two 12-21 CBBTC staging excursions (staged cbBTC vs prod BTC/USD,
    /// 1 s last-mid per second, +-20 min): strict K=10 flags them, a 120 s lag
    /// excuses them, and an injected bad print in the same real data still fails.
    fn fixture(name: &str) -> (Vec<Row>, Vec<Row>) {
        let p = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures").join(name);
        let (mut chk, mut refs) = (vec![], vec![]);
        for l in std::fs::read_to_string(&p).unwrap().lines().filter(|l| !l.starts_with('#') && !l.is_empty()) {
            let f: Vec<&str> = l.split(',').collect();
            let r = row(f[1].parse().unwrap(), f[2].parse().unwrap());
            if f[0] == "c" { chk.push(r) } else { refs.push(r) }
        }
        (chk, refs)
    }

    #[test]
    fn cbbtc_1221_excursions_fail_strict_pass_lagged_and_bad_print_still_fails() {
        for (name, from_ms) in [("cbbtc-btc-1217-1453.csv", 1_797_519_180_000i64), ("cbbtc-btc-1218-1444.csv", 1_797_605_040_000)] {
            let (chk, refs) = fixture(name);
            assert!(chk.len() > 2000 && refs.len() > 2000, "{name}");
            let (s, e) = (chk[0].ts.div_euclid(60_000) * 60_000, chk.last().unwrap().ts + 1);
            // Same minute grid as the incident (steps from the day start).
            let chk_in: Vec<Row> = chk.iter().copied().filter(|r| r.ts >= s).collect();
            let strict = jump_check(&chk_in, &refs, &lag_cfg(0), s, e, 20);
            let ex = strict["examples"].as_array().unwrap();
            assert!(ex.iter().any(|x| x["from_ms"] == from_ms), "{name}: incident step not reproduced: {strict}");
            assert_eq!(strict["jumps_over_k"], 1, "{name}: {strict}");
            let lagged = jump_check(&chk_in, &refs, &lag_cfg(FIXTURE_LAG_MS), s, e, 20);
            assert_eq!(lagged["jumps_over_k"], 0, "{name}: {lagged}");
            assert!(lagged["lag_excused"].as_u64().unwrap() >= 1, "{name}: {lagged}");
            assert_eq!(lagged["ref_missing"], 0, "{name}: {lagged}");
            // Real bad shard: +200 bp for one minute 5 min after the excursion.
            let mut bad = chk_in.clone();
            for r in bad.iter_mut().filter(|r| (from_ms + 300_000..from_ms + 360_000).contains(&r.ts)) {
                r.mid *= (200e-4f64).exp();
            }
            let b = jump_check(&bad, &refs, &lag_cfg(FIXTURE_LAG_MS), s, e, 20);
            assert_eq!(b["jumps_over_k"], 2, "{name}: bad print must fail with lag: {b}");
        }
    }
}
