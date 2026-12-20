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
    MS_PER_DAY,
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
    if step_ms == 0 || rows.is_empty() || end <= start {
        return None;
    }
    let step = step_ms as i64;
    let (mut sum_r2, mut sum_t) = (0.0f64, 0.0f64);
    let mut t = start;
    let mut prev = mid_at_tol(rows, t, tol_ms)?;
    while t + step <= end {
        t += step;
        let Some(cur) = mid_at_tol(rows, t, tol_ms) else { break };
        if prev > 0.0 && cur > 0.0 {
            let r = (cur / prev).ln();
            sum_r2 += r * r;
            sum_t += step as f64 / (MS_PER_DAY as f64);
        }
        prev = cur;
    }
    (sum_t > 0.0 && sum_r2 > 0.0).then(|| (sum_r2 / sum_t).sqrt())
}

/// True when the reference does not cover the interval `[t_prev, t]` within
/// `tol_ms`: the hole spanning the step (between the last row at-or-before
/// `t_prev` and the first row at-or-after `t`) must be <= tol. A truncated ref
/// otherwise carries its last mid flat via mid_at and silently weakens the
/// jump guard (MF-2); a hole of 60-120 s with a 60 s step must not slip.
fn ref_uncovered_steps(ref_rows: &[Row], t_prev: i64, t: i64, tol_ms: i64) -> bool {
    let Some(first) = ref_rows.first() else { return true };
    let Some(last) = ref_rows.last() else { return true };
    let before = ref_rows.partition_point(|r| r.ts <= t_prev);
    let after = ref_rows.partition_point(|r| r.ts < t);
    // Leading edge: nothing at-or-before t_prev.
    if before == 0 {
        return first.ts - t <= tol_ms;
    }
    // Trailing edge: nothing at-or-after t.
    if after == ref_rows.len() {
        return last.ts < t_prev || t_prev - last.ts > tol_ms;
    }
    ref_rows[after].ts - ref_rows[before - 1].ts > tol_ms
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
        });
    }
    let mut jumps = 0u64;
    let mut max_excess_bps = 0.0f64;
    let mut examples = vec![];
    let mut ref_missing = 0u64;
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
        });
    };
    let mut t_prev = t0;
    let mut c_prev = mid_at(rows, t_prev);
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
                if excess > thr {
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
            _ => ref_missing += 1,
        }
        t_prev = t;
        c_prev = c_cur;
    }
    serde_json::json!({
        "ref_ticker_id": cfg.ref_id, "step_ms": step, "k": cfg.k,
        "sigma_daily": sigma, "jumps_over_k": jumps, "max_excess_bps": max_excess_bps,
        "ref_missing": ref_missing, "examples": examples,
    })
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
            let (ref_rows, ref_missing) = if cfg.ref_root.as_path() == data_root && cfg.ref_id == id {
                (rows.clone(), vec![])
            } else {
                load_rows(&cfg.ref_root, cfg.ref_id, from, to)?
            };
            ref_missing_shards = ref_missing;
            let rs = range_start.unwrap_or_else(|| rows.first().map(|r| r.ts).unwrap_or(0));
            let re = range_end.unwrap_or_else(|| rows.last().map(|r| r.ts + 1).unwrap_or(0));
            let mut v = jump_check(&rows, &ref_rows, cfg, rs, re, max_examples);
            v["jumps_over_k"] = serde_json::json!(v["jumps_over_k"].as_u64().unwrap_or(0));
            v
        }
        None => serde_json::Value::Null,
    };
    let jumps = jump_val["jumps_over_k"].as_u64().unwrap_or(0);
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
        "jump": jump_val, "jumps_over_k": jumps,
        "ok": ok,
    }))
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
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 8.0, step_ms: 60_000, sigma: None, edge_tol_ms: 60_000 }),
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
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 8.0, step_ms: 10_000, sigma: Some(1e-4), edge_tol_ms: 60_000 }),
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
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 10.0, step_ms: 60_000, sigma: Some(0.01), edge_tol_ms: 60_000 }), 10, 100, &[]).unwrap();
        assert!(r["ref_missing"].as_u64().unwrap() > 0, "late ref must count ref_missing: {r}");
        assert_eq!(r["ok"], false, "{r}");

        // Empty reference: no rows at all -> ref_missing>0, ok=false (was ok=true).
        let root2 = tmp("emptyref");
        write_day(&root2, id, day, &rows);
        let r2 = check(&root2, id, Some(d), Some(d), 60_000, 60_000,
            Some(&JumpCfg { ref_root: root2.clone(), ref_id: 4242, k: 10.0, step_ms: 60_000, sigma: Some(0.01), edge_tol_ms: 60_000 }), 10, 100, &[]).unwrap();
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
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 10.0, step_ms: 60_000, sigma: Some(0.01), edge_tol_ms: 60_000 }), 10, 100, &[]).unwrap();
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
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 10.0, step_ms: 0, sigma: None, edge_tol_ms: 60_000 }), 5, 100, &[]).unwrap();
        assert_eq!(r["jump"]["ref_sigma_missing"], true, "{r}");
        assert_eq!(r["ok"], false, "{r}");
        // step 0 WITH sigma: consecutive-row cursor path runs (O(n log n)) and completes fast.
        let r = check(&root, id, Some(d), Some(d), 3_600_000, 3_600_000,
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 10.0, step_ms: 0, sigma: Some(0.001), edge_tol_ms: 60_000 }), 5, 100, &[]).unwrap();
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
                    Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 10.0, step_ms: 60_000, sigma, edge_tol_ms: 60_000 }), 5, 100, &[]).unwrap();
                assert_eq!(r["ref_missing"].as_u64().unwrap(), 0, "late={late_ms} sigma={sigma:?}: {r}");
                assert_eq!(r["ok"], true, "late={late_ms} sigma={sigma:?}: {r}");
            }
            std::fs::remove_dir_all(&root).ok();
        }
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
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 10.0, step_ms: 60_000, sigma: Some(0.01), edge_tol_ms: 60_000 }), 10, 100, &[]).unwrap();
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
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 10.0, step_ms: 60_000, sigma: Some(0.01), edge_tol_ms: 60_000 }), 10, 100, &[]).unwrap();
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
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 10.0, step_ms: 0, sigma: Some(0.01), edge_tol_ms: 60_000 }), 10, 100, &[]).unwrap();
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
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 10.0, step_ms: 60_000, sigma: Some(0.01), edge_tol_ms: 60_000 }), 10, 100, &[]).unwrap();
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
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 10.0, step_ms: 0, sigma: Some(0.01), edge_tol_ms: 60_000 }), 10, 100, &[]).unwrap();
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
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 10.0, step_ms: 60_000, sigma: Some(0.01), edge_tol_ms: 60_000 }), 10, 100, &[]).unwrap();
        assert!(r["ref_missing"].as_u64().unwrap() > 0, "90 s ref hole with 60 s step must fail: {r}");
        assert_eq!(r["ok"], false, "{r}");
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn gap_straddling_allowed_day_still_counts() {
        // Rows on an allowed day 12-12 (allowed, no shard) and 12-13 (live).
        // The single trailing gap 12-12T00:00 -> 12-13T00:00 overlaps the
        // allowed day but is not wholly inside it: must still count.
        let root = tmp("straddle");
        let id = 97u64;
        let d0 = day_start_ms("2026-12-13".parse().unwrap());
        let rows: Vec<_> = (0..(MS_PER_DAY / 60_000)).map(|k| rec(id, d0 + k * 60_000, 1.0 + k as f64 * 1e-5, 0)).collect();
        write_day(&root, id, "2026-12-13", &rows);
        let from: NaiveDate = "2026-12-12".parse().unwrap();
        let to: NaiveDate = "2026-12-13".parse().unwrap();
        let allow = vec!["2026-12-12".to_string()];
        let r = check(&root, id, Some(from), Some(to), 60_000, 60_000, None, 5, 100, &allow).unwrap();
        assert!(r["gaps_over_max"].as_u64().unwrap() >= 1, "straddling gap must count: {r}");
        // Wholly-inside case: rows on 12-12 only, 12-13 allowed and missing.
        let root2 = tmp("inside");
        let d1 = day_start_ms("2026-12-12".parse().unwrap());
        let rows: Vec<_> = (0..(MS_PER_DAY / 60_000)).map(|k| rec(id, d1 + k * 60_000, 1.0 + k as f64 * 1e-5, 0)).collect();
        write_day(&root2, id, "2026-12-12", &rows);
        let allow = vec!["2026-12-13".to_string()];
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
}
