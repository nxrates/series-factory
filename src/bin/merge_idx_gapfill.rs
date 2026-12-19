//! merge-idx-gapfill — idempotently merge staged backfill `.idx` shards into a prod data root.
//!
//! Per UTC day in `[--from, --to]`: read prod shard (if any) + staging shard (if any),
//! dedupe on `ts_ms` (PROD wins on collision — live rows are never overwritten by staged
//! copies), sort by ts, and rewrite the prod shard + manifest. Staging rows whose ts
//! already exists in prod are counted as `collisions_prod_wins` and skipped.
//! Re-running yields identical bytes (idempotent).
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
use nxr_sdk::shard::{
    day_start_ms, idx_dir, list_shards, manifest_path, read_manifest, read_shard_aligned, shard_path,
    write_manifest, write_shard_atomic, Manifest, ShardRecord, MS_PER_DAY,
};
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

/// Merge staging rows into prod rows keyed by ts; prod wins on collision.
/// Returns (merged, skipped staging collisions).
fn merge_prod_wins<T>(
    prod: impl IntoIterator<Item = (i64, T)>,
    staging: impl IntoIterator<Item = (i64, T)>,
) -> (std::collections::BTreeMap<i64, T>, usize) {
    let mut by_ts: std::collections::BTreeMap<i64, T> = BTreeMap::new();
    for (ts, r) in prod { by_ts.entry(ts).or_insert(r); }
    let mut collisions = 0usize;
    for (ts, r) in staging {
        if by_ts.contains_key(&ts) { collisions += 1; } else { by_ts.insert(ts, r); }
    }
    (by_ts, collisions)
}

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
        let pp = shard_path(&pdir, d, "idx");
        let sp = shard_path(&sdir, d, "idx");
        let in_day = |r: &IndexRecord| { let ts = r.shard_ts_ms(); (ts as u64) >= lo && (ts as u64) < hi };
        let prod: Vec<(i64, IndexRecord)> = if pp.exists() {
            read_shard_aligned::<IndexRecord>(&pp)?.into_iter().filter(|r| in_day(r)).map(|r| (r.shard_ts_ms(), r)).collect()
        } else { vec![] };
        let stag: Vec<(i64, IndexRecord)> = if sp.exists() {
            read_shard_aligned::<IndexRecord>(&sp)?.into_iter().filter(|r| in_day(r)).map(|r| (r.shard_ts_ms(), r)).collect()
        } else { vec![] };
        let (prod_n, stag_n) = (prod.len(), stag.len());
        let (by_ts, collisions) = merge_prod_wins(prod, stag);
        let merged: Vec<IndexRecord> = by_ts.into_values().collect();
        report.push(serde_json::json!({"date": d.to_string(), "prod_rows": prod_n, "staging_rows": stag_n, "collisions_prod_wins": collisions, "merged_rows": merged.len()}));
        if a.commit && !merged.is_empty() {
            std::fs::create_dir_all(&pdir)?;
            write_shard_atomic(&pp, bytemuck::cast_slice(&merged))?;
        }
        d = d.succ_opt().ok_or_else(|| anyhow::anyhow!("date overflow"))?;
    }
    if a.commit {
        // manifest_path(pdir) is indexes/<id>/manifest.json in the current
        // layout (s10/renko live in bars/<id>/manifest.json, separate files),
        // BUT a legacy/combined manifest may list all three kinds in one
        // file. Never replace it wholesale (old code: Manifest::new +
        // set_shards_batch over idx only wiped s10/renko entries).
        // Fix: read existing manifest, snapshot-drop only idx entries, then
        // refresh_kind re-scans *.idx. ShardEntry has no kind field, so
        // "idx entries" = entries whose date has an .idx shard on disk OR
        // whose date was rewritten this run. Non-idx-only dates (no .idx
        // file) are preserved explicitly; same-date s10/renko entries in a
        // combined manifest are indistinguishable by date — for those the
        // refreshed idx entry replaces the shared date slot (one entry per
        // date per manifest schema). The separate-bars layout is the norm
        // and is unaffected.
        let mp = manifest_path(&pdir);
        let mut m = read_manifest(&mp)?.unwrap_or_else(|| Manifest::new(a.ticker_id.to_string(), a.ticker_id, "idx"));
        m.ticker_id = a.ticker_id;
        // Dates with an idx shard on disk after merge = the idx-owned dates.
        let idx_dates: std::collections::HashSet<String> = list_shards(&pdir, "idx")?
            .iter().map(|(d, _)| d.format("%Y-%m-%d").to_string()).collect();
        // Keep only entries for dates with NO idx shard (non-idx-only dates);
        // refresh_kind below drops idx-date entries and re-adds fresh ones.
        // (refresh_kind itself retains non-listed dates; pre-filter makes
        // the idx-only-drop explicit and protects a combined manifest whose
        // kind field lists s10/renko: those entries on idx dates are
        // replaced by the fresh idx entry — unavoidable in date-keyed schema,
        // and the bars manifest is a separate file in the live layout.)
        let before = m.shards.len();
        m.shards.retain(|e| !idx_dates.contains(&e.date));
        let kept_other_kind_dates = m.shards.len();
        m.refresh_kind::<IndexRecord>(&pdir, "idx")?;
        eprintln!("merge_idx_gapfill: manifest entries before={before} preserved_nonidx_dates={kept_other_kind_dates} after={}", m.shards.len());
        write_manifest(&mp, &m)?;
    }
    println!("{}", serde_json::to_string_pretty(&serde_json::json!({
        "ticker_id": a.ticker_id, "commit": a.commit,
        "range": {"from": a.from.to_string(), "to": a.to.to_string()}, "days": report,
    }))?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::merge_prod_wins;

    #[test]
    fn prod_wins_on_ts_collision_and_counts_skipped_staging() {
        let prod = vec![(100, "prod100"), (200, "prod200")];
        let stag = vec![(200, "stag200"), (300, "stag300"), (100, "stag100")];
        let (merged, collisions) = merge_prod_wins(prod, stag);
        assert_eq!(collisions, 2);
        let got: Vec<(i64, &str)> = merged.into_iter().collect();
        assert_eq!(got, vec![(100, "prod100"), (200, "prod200"), (300, "stag300")]);
    }

    #[test]
    fn staging_only_rows_still_merge() {
        let (merged, collisions) = merge_prod_wins(vec![], vec![(1, "a"), (2, "b")]);
        assert_eq!(collisions, 0);
        assert_eq!(merged.len(), 2);
    }
    #[test]
    fn manifest_refresh_preserves_nonidx_date_entries() {
        // Combined-manifest data-loss regression: an s10-only date entry (no
        // .idx shard that date) must survive an idx refresh.
        use nxr_sdk::shard::{Manifest, ShardEntry};
        let root = std::env::temp_dir().join(format!("merge-manifest-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        let mk = |date: &str| ShardEntry { date: date.into(), first_ts: 0, last_ts: 0, n_records: 1, size_bytes: 56, sha256: "h".into() };
        let mut m = Manifest::new("X".into(), 42, "idx");
        m.shards = vec![mk("2026-12-01"), mk("2026-12-02")];
        // No .idx files on disk: idx_dates empty in merge flow would retain
        // both; here exercise refresh_kind directly (no shards -> keeps entries
        // whose dates are not listed).
        m.refresh_kind::<nxr_sdk::ipc::record::IndexRecord>(&root, "idx").unwrap();
        assert_eq!(m.shards.len(), 2, "refresh with no idx shards must not wipe existing entries");
        let _ = std::fs::remove_dir_all(&root);
    }

}
