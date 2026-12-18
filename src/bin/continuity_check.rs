//! continuity-check — per-series continuity assertions over sharded `.idx`.
//!
//! Enforces, over each `--ticker-id` and `[--from, --to]`:
//!   * timestamps strictly increasing in shard order (no duplicate, no out-of-order);
//!   * no gap > `--max-gap-ms` (default 60 s; `--curve-max-gap-ms` 300 s for
//!     `--curve-only-ticker` / `--curve-all` Curve-only legs), including the
//!     leading/trailing edge to the requested range;
//!   * no run of identical `(mid, bid, ask)` spanning >= `--flat-min-ms` (60 s)
//!     unless a row of the run is flagged `FLAG_HEARTBEAT_SENTINEL`
//!     (a liveness heartbeat, not a flat-filled stale price);
//!   * no return jump > `K * sigma * sqrt(t)` versus a reference `.idx` series
//!     (`--ref-ticker-id` / `--ref-map`), over `--jump-step-ms` (60 s) windows.
//!     `sigma` is the reference series' realized daily volatility in log units
//!     (RMS of window returns scaled by `dt_days`), or `--jump-sigma`.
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
    /// Window (ms) of the jump returns. 0 = every consecutive row.
    #[arg(long, default_value_t = 60_000)]
    jump_step_ms: u64,
    /// Override reference volatility sigma (log units per sqrt(day)).
    #[arg(long)]
    jump_sigma: Option<f64>,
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
fn mid_at(rows: &[Row], t: i64) -> Option<f64> {
    if rows.is_empty() {
        return None;
    }
    let i = rows.partition_point(|r| r.ts <= t);
    // Before the first row carry the first value (a few ms at the range edge);
    // a missing reference still has no mid only when the series is empty.
    Some(rows[i.saturating_sub(1)].mid)
}

fn sigma_from_reference(rows: &[Row], step_ms: u64, start: i64, end: i64) -> Option<f64> {
    if step_ms == 0 || rows.is_empty() || end <= start {
        return None;
    }
    let step = step_ms as i64;
    let (mut sum_r2, mut sum_t) = (0.0f64, 0.0f64);
    let mut t = start;
    let mut prev = mid_at(rows, t)?;
    while t + step <= end {
        t += step;
        let Some(cur) = mid_at(rows, t) else { break };
        if prev > 0.0 && cur > 0.0 {
            let r = (cur / prev).ln();
            sum_r2 += r * r;
            sum_t += step as f64 / (MS_PER_DAY as f64);
        }
        prev = cur;
    }
    (sum_t > 0.0 && sum_r2 > 0.0).then(|| (sum_r2 / sum_t).sqrt())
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
    let sigma = cfg
        .sigma
        .or_else(|| sigma_from_reference(ref_rows, cfg.step_ms, range_start, range_end))
        .unwrap_or(0.0);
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
    loop {
        let t = if cfg.step_ms == 0 {
            // every consecutive row: next distinct ts after t_prev
            match rows
                .iter()
                .find(|r| r.ts > t_prev && r.ts >= range_start && r.ts < range_end)
            {
                Some(r) => r.ts,
                None => break,
            }
        } else if t_prev + step <= t1 {
            t_prev + step
        } else {
            break;
        };
        let c_cur = mid_at(rows, t);
        let (r_prev, r_cur) = (mid_at(ref_rows, t_prev), mid_at(ref_rows, t));
        match (c_prev, c_cur, r_prev, r_cur) {
            (Some(cp), Some(cc), Some(rp), Some(rc)) if cp > 0.0 && cc > 0.0 && rp > 0.0 && rc > 0.0 => {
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
) -> Result<serde_json::Value> {
    let (rows, missing_shards) = load_rows(data_root, id, from, to)?;
    let (range_start, range_end) = day_bounds(from, to);
    let mut dups = 0u64;
    let mut ooo = 0u64;
    let mut gap_count = 0u64;
    let mut max_gap_seen = 0i64;
    let mut gaps: Vec<serde_json::Value> = vec![];
    let mut dup_examples = vec![];
    let mut ooo_examples = vec![];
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
            if dt > max_gap {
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
        if dt > max_gap {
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
                // A sentinel-flagged row marks the run as a deliberate heartbeat
                // (quiet live ticker or backfill heartbeat), never a stale fill.
                let any_hb = rows[i..j].iter().any(Row::heartbeat);
                if any_hb {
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
    let jump_val = match jump {
        Some(cfg) => {
            let ref_rows = if cfg.ref_root.as_path() == data_root {
                // avoid a second read when the reference is the checked ticker itself
                if cfg.ref_id == id {
                    rows.clone()
                } else {
                    load_rows(&cfg.ref_root, cfg.ref_id, from, to)?.0
                }
            } else {
                load_rows(&cfg.ref_root, cfg.ref_id, from, to)?.0
            };
            let rs = range_start.unwrap_or_else(|| rows.first().map(|r| r.ts).unwrap_or(0));
            let re = range_end.unwrap_or_else(|| rows.last().map(|r| r.ts + 1).unwrap_or(0));
            let mut v = jump_check(&rows, &ref_rows, cfg, rs, re, max_examples);
            v["jumps_over_k"] = serde_json::json!(v["jumps_over_k"].as_u64().unwrap_or(0));
            v
        }
        None => serde_json::Value::Null,
    };
    let jumps = jump_val["jumps_over_k"].as_u64().unwrap_or(0);
    let ok = dups == 0
        && ooo == 0
        && gap_count == 0
        && flat_runs == 0
        && jumps == 0
        && missing_shards.is_empty();
    Ok(serde_json::json!({
        "ticker_id": id,
        "range": {"from": from.map(|d| d.to_string()), "to": to.map(|d| d.to_string())},
        "rows": rows.len(),
        "first_ts_ms": rows.first().map(|r| r.ts),
        "last_ts_ms": rows.last().map(|r| r.ts),
        "missing_shards": missing_shards,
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
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 8.0, step_ms: 60_000, sigma: None }),
            10, 100,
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
        let r = check(
            &root, bad, Some(d), Some(d), 60_000, 60_000,
            Some(&JumpCfg { ref_root: root.clone(), ref_id, k: 8.0, step_ms: 10_000, sigma: None }),
            5, 100,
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
        let base = check(&root, id, Some(from), Some(from), 60_000, 60_000, None, 5, 100).unwrap();
        assert!(base["gaps_over_max"].as_u64().unwrap() >= 1);
        assert_eq!(base["ok"], false);
        let curve = check(&root, id, Some(from), Some(from), 300_000, 60_000, None, 5, 100).unwrap();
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
}
