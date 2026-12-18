//! merge-idx-gapfill — idempotently merge staged backfill `.idx` shards into a prod data root.
//!
//! Per UTC day in `[--from, --to]`: read prod shard (if any) + staging shard (if any),
//! dedupe on `ts_ms` (staging wins on collision — it is the repaired value), sort by ts,
//! and rewrite the prod shard + manifest. Re-running yields identical bytes (idempotent).
//! Dry-run by default; `--commit` writes. Days >= today (UTC) are refused (live tail).
//!
//! ```text
//! merge-idx-gapfill --data-root /data --staging-root /staging --ticker-id <id> \
//!   --from 2026-12-01 --to 2026-12-17 [--commit]
//! ```
use anyhow::{bail, Context, Result};
use chrono::NaiveDate;
use clap::Parser;
use nxr_sdk::ipc::record::IndexRecord;
use nxr_sdk::shard::{idx_dir, list_shards, manifest_path, read_shard_aligned, shard_entry_for_idx, shard_path, write_manifest, write_shard_atomic, Manifest, ShardRecord, MS_PER_DAY};
use series_factory::sharding::day_start_ms;
use std::collections::BTreeMap;
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(about = "Idempotently merge staged .idx shards into prod shards (dedupe on ts).")]
struct Args {
    #[arg(long)] data_root: PathBuf,
    #[arg(long)] staging_root: PathBuf,
    #[arg(long)] ticker_id: u64,
    #[arg(long)] from: NaiveDate,
    #[arg(long)] to: NaiveDate,
    #[arg(long)] commit: bool,
}

fn day_start(d: NaiveDate) -> u64 { day_start_ms(d) as u64 }

fn main() -> Result<()> {
    let a = Args::parse();
    let today = chrono::Utc::now().date_naive();
    if a.to >= today { bail!("--to {} must be before today {today} (live tail is not ours)", a.to); }
    if a.from > a.to { bail!("--from after --to"); }
    let pdir = idx_dir(&a.data_root, a.ticker_id);
    let sdir = idx_dir(&a.staging_root, a.ticker_id);
    let _lock = if a.commit {
        Some(nxr_sdk::shard::acquire_idx_writer_lock(&pdir).context("prod writer lock held")?)
    } else { None };
    let mut report = vec![];
    let mut d = a.from;
    while d <= a.to {
        let (lo, hi) = (day_start(d), day_start(d) + MS_PER_DAY as u64);
        let mut by_ts: BTreeMap<i64, IndexRecord> = BTreeMap::new();
        let mut prod_n = 0usize; let mut stag_n = 0usize; let mut collisions = 0usize;
        let pp = shard_path(&pdir, d, "idx");
        if pp.exists() {
            for r in read_shard_aligned::<IndexRecord>(&pp)? {
                let ts = r.shard_ts_ms();
                if (ts as u64) >= lo && (ts as u64) < hi { by_ts.insert(ts, r); prod_n += 1; }
            }
        }
        let sp = shard_path(&sdir, d, "idx");
        if sp.exists() {
            for r in read_shard_aligned::<IndexRecord>(&sp)? {
                let ts = r.shard_ts_ms();
                if (ts as u64) >= lo && (ts as u64) < hi {
                    if by_ts.insert(ts, r).is_some() { collisions += 1; }
                    stag_n += 1;
                }
            }
        }
        let merged: Vec<IndexRecord> = by_ts.into_values().collect();
        report.push(serde_json::json!({"date": d.to_string(), "prod_rows": prod_n, "staging_rows": stag_n, "collisions_staging_wins": collisions, "merged_rows": merged.len()}));
        if a.commit && !merged.is_empty() {
            std::fs::create_dir_all(&pdir)?;
            write_shard_atomic(&pp, bytemuck::cast_slice(&merged))?;
        }
        d = d.succ_opt().ok_or_else(|| anyhow::anyhow!("date overflow"))?;
    }
    if a.commit {
        let mut m = Manifest::new(a.ticker_id.to_string(), a.ticker_id, "idx");
        let mut es = vec![];
        for (date, p) in list_shards(&pdir, "idx")? { es.push(shard_entry_for_idx(date, &p)?); }
        m.set_shards_batch(es);
        write_manifest(&manifest_path(&pdir), &m)?;
    }
    println!("{}", serde_json::to_string_pretty(&serde_json::json!({
        "ticker_id": a.ticker_id, "commit": a.commit,
        "range": {"from": a.from.to_string(), "to": a.to.to_string()}, "days": report,
    }))?);
    Ok(())
}
