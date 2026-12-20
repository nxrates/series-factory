//! merge-idx-gapfill — idempotently merge staged backfill `.idx` shards into a prod data root.
//!
//! Per UTC day in `[--from, --to]`: read prod shard (if any) + staging shard (if any),
//! dedupe on `ts_ms` (PROD wins on collision — live rows are never overwritten by staged
//! copies), sort by ts, and rewrite the prod shard + manifest. Staging rows whose ts
//! already exists in prod are counted as `collisions_prod_wins` and skipped.
//! Staging rows are only merged INSIDE a prod hole wider than `--max-gap-ms`
//! (a day with no prod shard is one big hole): on a day that already has live
//! rows, the 5 s staged heartbeat must not interleave with them as a second
//! dense source. Rows outside such a hole are dropped and counted as
//! `staging_outside_holes`. Re-running yields identical bytes (idempotent).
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
    day_start_ms, idx_dir, manifest_path, read_manifest, read_shard_aligned, shard_path,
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
    /// Prod holes narrower than this are not backfilled (continuity's max gap).
    #[arg(long, default_value_t = 60_000)] max_gap_ms: i64,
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

/// Keep staging rows only inside a hole of the prod shard wider than
/// `max_gap_ms`; `[day_lo, day_hi)` bounds the day so a late first / early last
/// prod row still exposes its edge hole. An empty prod day is one big hole.
/// Returns (kept staging, dropped count).
fn clip_staging_to_prod_holes<T>(
    prod_ts: &std::collections::BTreeSet<i64>,
    staging: Vec<(i64, T)>,
    day_lo: i64,
    day_hi: i64,
    max_gap_ms: i64,
) -> (Vec<(i64, T)>, usize) {
    if prod_ts.is_empty() {
        return (staging, 0);
    }
    let mut holes: Vec<(i64, i64)> = vec![];
    let mut prev = day_lo;
    for &ts in prod_ts {
        if ts - prev > max_gap_ms {
            holes.push((prev, ts));
        }
        prev = prev.max(ts);
    }
    if day_hi - prev > max_gap_ms {
        holes.push((prev, day_hi));
    }
    let in_hole = |ts: i64| holes.iter().any(|&(lo, hi)| ts > lo && ts < hi);
    let mut kept = vec![];
    let mut dropped = 0usize;
    for (ts, r) in staging {
        if in_hole(ts) {
            kept.push((ts, r));
        } else {
            dropped += 1;
        }
    }
    (kept, dropped)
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
    // Manifest guard BEFORE any prod write: a non-idx (combined) manifest
    // would refuse at the end, after the day loop had already rewritten prod
    // shards, leaving prod changed and the manifest stale. Read it up front so
    // a refusal leaves prod bytes untouched.
    let mp = manifest_path(&pdir);
    let mut manifest = if a.commit {
        // manifest_path(pdir) is indexes/<id>/manifest.json in the current
        // layout (s10/renko have their own bars/<id>/manifest.json), but a
        // legacy/combined manifest may list every kind in one file. Never
        // replace it wholesale (old code wiped s10/renko entries). ShardEntry
        // has no kind field, so a same-date s10/renko entry and an idx entry
        // are indistinguishable: refreshing idx would silently drop the other
        // kind for that date. Refuse instead of guessing; the separate-bars
        // layout (the norm) is unaffected because its manifest kind is "idx".
        let mut m = read_manifest(&mp)?.unwrap_or_else(|| Manifest::new(a.ticker_id.to_string(), a.ticker_id, "idx"));
        m.ticker_id = a.ticker_id;
        if m.kind.split(',').any(|k| k != "idx") {
            bail!("{}: manifest kind {:?} lists a non-idx kind; refusing to refresh idx over it (move s10/renko to their own manifest first)", mp.display(), m.kind);
        }
        Some(m)
    } else {
        None
    };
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
        let prod_ts: std::collections::BTreeSet<i64> = prod.iter().map(|(ts, _)| *ts).collect();
        let collisions = stag.iter().filter(|(ts, _)| prod_ts.contains(ts)).count();
        let (stag, outside_holes) = clip_staging_to_prod_holes(&prod_ts, stag, lo as i64, hi as i64, a.max_gap_ms);
        // Staging is clipped to prod holes, so no ts can collide here; the
        // collision count above is the one reported.
        let (by_ts, _) = merge_prod_wins(prod, stag);
        let merged: Vec<IndexRecord> = by_ts.into_values().collect();
        report.push(serde_json::json!({"date": d.to_string(), "prod_rows": prod_n, "staging_rows": stag_n, "staging_outside_holes": outside_holes, "collisions_prod_wins": collisions, "merged_rows": merged.len()}));
        if a.commit && !merged.is_empty() {
            std::fs::create_dir_all(&pdir)?;
            write_shard_atomic(&pp, bytemuck::cast_slice(&merged))?;
        }
        d = d.succ_opt().ok_or_else(|| anyhow::anyhow!("date overflow"))?;
    }
    if let Some(mut m) = manifest {
        let before = m.shards.len();
        m.refresh_kind::<IndexRecord>(&pdir, "idx")?;
        eprintln!("merge_idx_gapfill: manifest entries before={before} after={}", m.shards.len());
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
    use super::{clip_staging_to_prod_holes, merge_prod_wins};
    use std::collections::BTreeSet;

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

    fn prod(ts: &[i64]) -> BTreeSet<i64> { ts.iter().copied().collect() }

    #[test]
    fn clip_keeps_staging_only_inside_a_prod_hole() {
        // Prod every 10 s with holes 30..200 (170 s), 210..300 (90 s),
        // 310..390 (80 s) and edges [0, 10) / [390, 400). max_gap 60 s:
        // every one of them qualifies.
        let p = prod(&[10_000, 20_000, 30_000, 200_000, 210_000, 300_000, 310_000, 390_000]);
        let stag: Vec<(i64, &str)> = (0..400).map(|k| (k * 1000, "s")).collect();
        let (kept, dropped) = clip_staging_to_prod_holes(&p, stag.clone(), 0, 400_000, 60_000);
        assert_eq!(dropped, stag.len() - kept.len());
        let kept_ts: Vec<i64> = kept.iter().map(|(t, _)| *t).collect();
        // never on a prod ts, and only inside a hole > max_gap
        assert!(kept_ts.iter().all(|t| !p.contains(t)));
        assert!(kept_ts.iter().all(|&t| (t > 30_000 && t < 200_000) || (t > 210_000 && t < 300_000) || (t > 310_000 && t < 390_000)), "{kept_ts:?}");
        for t in [40_000, 270_000, 350_000] {
            assert!(kept_ts.contains(&t), "{t} in a large hole: {kept_ts:?}");
        }
        // a 10 s hole (the spacing) is not filled
        assert!(!kept_ts.contains(&15_000));
    }

    #[test]
    fn clip_drops_staging_interleaved_with_live_rows() {
        // Dense prod live rows 5 s apart; 5 s staged heartbeat everywhere.
        let p: BTreeSet<i64> = (0..3600).step_by(5).collect();
        let stag: Vec<(i64, &str)> = (0..3600).step_by(5).map(|t| (t, "s")).collect();
        let (kept, dropped) = clip_staging_to_prod_holes(&p, stag.clone(), 0, 3600, 60_000);
        assert_eq!(kept.len(), 0, "no hole > max_gap: staging must not interleave");
        assert_eq!(dropped, stag.len());
    }

    #[test]
    fn clip_empty_prod_day_keeps_everything() {
        let stag: Vec<(i64, &str)> = (0..100).map(|t| (t, "s")).collect();
        let (kept, dropped) = clip_staging_to_prod_holes(&BTreeSet::new(), stag.clone(), 0, 100, 60_000);
        assert_eq!(dropped, 0);
        assert_eq!(kept.len(), stag.len());
    }

    #[test]
    fn clip_hole_exactly_at_max_gap_is_not_filled() {
        // 60 s hole with max_gap 60 s: not > max_gap -> no staging.
        let p = prod(&[0, 60_000]);
        let (kept, dropped) = clip_staging_to_prod_holes(&p, vec![(30_000, "s")], 0, 120_000, 60_000);
        assert_eq!((kept.len(), dropped), (0, 1));
        // 61 s hole: filled
        let p = prod(&[0, 61_000]);
        let (kept, _) = clip_staging_to_prod_holes(&p, vec![(30_000, "s")], 0, 120_000, 60_000);
        assert_eq!(kept.len(), 1);
    }

    #[test]
    fn manifest_with_nonidx_kind_is_refused() {
        // The commit path bails when the manifest kind lists s10/renko: an
        // idx refresh would silently drop the same-date entry of the other
        // kind (ShardEntry has no kind field). Check the predicate the bail
        // uses, on the kinds that exist in the tree.
        let refuses = |kind: &str| kind.split(',').any(|k| k != "idx");
        assert!(!refuses("idx"));
        assert!(refuses("s10"));
        assert!(refuses("idx,s10"));
        assert!(refuses("idx,renko"));
    }
}
