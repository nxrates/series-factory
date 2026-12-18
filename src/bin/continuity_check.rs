//! continuity-check — per-series continuity assertions over sharded `.idx`.
//!
//! Asserts, over `[--from, --to]` (default: all shards present): timestamps strictly
//! increasing (no dup/out-of-order), no gap > `--max-gap-ms` (default 60_000; pass the
//! series native cadence x slack, e.g. 1000 for 1 s backfill rows with 5 s heartbeat),
//! and no stale flat-fill run (identical mid/bid/ask for >= `--flat-min-ms`, default 60_000).
//! Exit 0 clean, 1 violations. Read-only; safe on a live root copy.
//!
//! ```text
//! continuity-check --data-root /data --ticker-id <id> [--ticker-id <id>...] \
//!   --from 2026-12-01 --to 2026-12-17 --max-gap-ms 60000
//! ```
use anyhow::{bail, Result};
use chrono::NaiveDate;
use clap::Parser;
use nxr_sdk::ipc::record::IndexRecord;
use nxr_sdk::shard::{idx_dir, list_shards, read_shard_aligned, ShardRecord};
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(about = "Assert .idx continuity: ordered, no dup ts, no gap > max, no flat-fill run.")]
struct Args {
    #[arg(long, default_value = "/data")] data_root: PathBuf,
    #[arg(long = "ticker-id")] ticker_ids: Vec<u64>,
    #[arg(long)] from: Option<NaiveDate>,
    #[arg(long)] to: Option<NaiveDate>,
    #[arg(long, default_value_t = 60_000)] max_gap_ms: i64,
    #[arg(long, default_value_t = 60_000)] flat_min_ms: i64,
    #[arg(long)] json: bool,
}

fn check(root: &std::path::Path, id: u64, from: Option<NaiveDate>, to: Option<NaiveDate>, max_gap: i64, flat_min: i64) -> Result<serde_json::Value> {
    let dir = idx_dir(root, id);
    let mut rows: Vec<(i64, f64, f64, f64)> = vec![];
    for (d, p) in list_shards(&dir, "idx")? {
        if from.is_some_and(|f| d < f) || to.is_some_and(|t| d > t) { continue; }
        for r in read_shard_aligned::<IndexRecord>(&p)? {
            let i = r.index; rows.push((r.shard_ts_ms(), i.bid, i.bid, i.ask));
        }
    }
    rows.sort_by_key(|x| x.0);
    let (mut dups, mut ooo, mut gaps, mut max_gap_seen, mut flat_runs, mut flat_max_ms) = (0u64, 0u64, 0u64, 0i64, 0u64, 0i64);
    let mut first_gap: Option<(i64, i64)> = None;
    for w in rows.windows(2) {
        let dt = w[1].0 - w[0].0;
        if dt == 0 { dups += 1; } else if dt < 0 { ooo += 1; }
        if dt > max_gap { gaps += 1; if first_gap.is_none() { first_gap = Some((w[0].0, dt)); } }
        max_gap_seen = max_gap_seen.max(dt);
    }
    // flat-fill: maximal runs of identical (mid,bid,ask) spanning >= flat_min
    let mut i = 0;
    while i < rows.len() {
        let mut j = i + 1;
        while j < rows.len() && rows[j].1 == rows[i].1 && rows[j].2 == rows[i].2 && rows[j].3 == rows[i].3 { j += 1; }
        let span = if j > i { rows[j - 1].0 - rows[i].0 } else { 0 };
        if j - i >= 2 && span >= flat_min { flat_runs += 1; flat_max_ms = flat_max_ms.max(span); }
        i = j;
    }
    let ok = dups == 0 && ooo == 0 && gaps == 0 && flat_runs == 0;
    Ok(serde_json::json!({
        "ticker_id": id, "rows": rows.len(),
        "first_ts_ms": rows.first().map(|r| r.0), "last_ts_ms": rows.last().map(|r| r.0),
        "duplicate_ts": dups, "out_of_order": ooo,
        "gaps_over_max": gaps, "max_gap_ms": max_gap_seen, "max_gap_allowed_ms": max_gap,
        "first_gap": first_gap.map(|(t, dt)| serde_json::json!({"at_ms": t, "gap_ms": dt})),
        "flat_fill_runs": flat_runs, "flat_fill_max_span_ms": flat_max_ms, "flat_min_ms": flat_min,
        "ok": ok,
    }))
}

fn main() -> Result<()> {
    let a = Args::parse();
    if a.ticker_ids.is_empty() { bail!("--ticker-id required (repeatable)"); }
    let mut all_ok = true; let mut out = vec![];
    for id in &a.ticker_ids {
        let r = check(&a.data_root, *id, a.from, a.to, a.max_gap_ms, a.flat_min_ms)?;
        all_ok &= r["ok"].as_bool().unwrap_or(false);
        out.push(r);
    }
    if a.json { println!("{}", serde_json::to_string_pretty(&serde_json::json!(out))?); }
    else {
        for r in &out {
            println!("ticker {} rows={} dup={} gaps>{}={} max_gap_ms={} flat_runs={} ok={}",
                r["ticker_id"], r["rows"], r["duplicate_ts"], r["max_gap_allowed_ms"], r["gaps_over_max"],
                r["max_gap_ms"], r["flat_fill_runs"], r["ok"]);
        }
    }
    std::process::exit(if all_ok { 0 } else { 1 });
}

#[cfg(test)]
mod tests { use super::*; #[test] fn rejects_empty_ids() { assert!(Args::try_parse_from(["x"]).is_err()); } }
