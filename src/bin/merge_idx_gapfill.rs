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
//! Preflight (pass 1, before the first prod write) runs on the post-merge state
//! of the WHOLE range: rewritten days as merged, untouched days as their prod
//! shard stays on disk.
//!   * Gaps, in process: stitched across midnight from range start to range end
//!     exactly like continuity-check, against `--check-max-gap-ms` (its max gap;
//!     300 s for curve-only tickers). Any hole aborts `--commit`, also on a day
//!     that gained no staging row: the post-merge prod check is strict
//!     range-wide, so a hole anywhere would fail it only after prod was written.
//!   * Every other continuity predicate (duplicate / out-of-order ts, flat runs,
//!     jumps against the reference at the prod|staging seams, missing shards):
//!     continuity-check itself, run on `--preview-root`. A dry run with
//!     `--preview-root DIR` writes the post-merge state there (never prod);
//!     `--commit --preview-root DIR` refuses unless DIR still matches that state
//!     byte for byte, so the rows checked are exactly the rows written.
//!     backfill-manifest-1218.sh runs preview -> continuity-check -> commit.
//!     `--commit` WITHOUT `--preview-root` checks gaps only.
//!
//! Every `--commit` run that passes the preflight refreshes the manifest from
//! the disk listing (written only when it differs), so a run killed after its
//! shard writes is healed by the next run even when that run writes nothing.
//!
//! `--refresh-manifest` (restore aid, no shard write): rebuild manifest.json
//! from the idx shards on disk under the writer lock, dropping entries whose
//! shard is gone (a restore `rm`) and re-hashing the rest (a restore `cp`).
//! Entries the live writer upserted since the backfill are kept, unlike a
//! copy of the pre-merge manifest. `--staging-root/--from/--to` are ignored.
//!
//! ```text
//! merge-idx-gapfill --data-root /data --staging-root /staging --ticker-id <id> \
//!   --from 2026-12-01 --to 2026-12-17 [--preview-root /staging/.merge-preview/<id>] [--commit]
//! merge-idx-gapfill --data-root /data --staging-root /staging --ticker-id <id> \
//!   --from 2026-12-01 --to 2026-12-17 --refresh-manifest
//! ```
use anyhow::{bail, Context, Result};
use chrono::NaiveDate;
use clap::Parser;
use nxr_sdk::ipc::record::IndexRecord;
use nxr_sdk::shard::{
    date_stem, day_start_ms, idx_dir, list_shards, manifest_path, read_manifest, read_shard_aligned,
    shard_path, write_manifest, write_shard_atomic, Manifest, ShardRecord, MS_PER_DAY,
};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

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
    /// Range-wide preflight gap limit: continuity-check's max gap for this
    /// ticker (300 s for curve-only). Defaults to --max-gap-ms.
    #[arg(long)] check_max_gap_ms: Option<i64>,
    /// Dry run: write the post-merge state of every day here (to run
    /// continuity-check on). With --commit: refuse unless it still matches.
    #[arg(long)] preview_root: Option<PathBuf>,
    /// Restore aid: only rebuild manifest.json from the idx shards on disk.
    #[arg(long)] refresh_manifest: bool,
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
    let holes = range_holes(prod_ts.iter().copied(), day_lo, day_hi, max_gap_ms);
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

/// Every hole wider than `max_gap_ms` in ascending `ts` over `[lo, hi)`, edges
/// included. Over the whole range this is continuity-check's gap rule: the
/// previous ts starts at the range start and carries across midnight, and the
/// tail is measured to the range end. Per-day edges would pass a 23:59:00 |
/// 00:01:00 seam (60 s + 60 s) that continuity sees as one 120 s gap.
fn range_holes(ts: impl IntoIterator<Item = i64>, lo: i64, hi: i64, max_gap_ms: i64) -> Vec<(i64, i64)> {
    let mut holes = vec![];
    let mut prev = lo;
    for t in ts {
        if t - prev > max_gap_ms { holes.push((prev, t)); }
        prev = prev.max(t);
    }
    if hi - prev > max_gap_ms { holes.push((prev, hi)); }
    holes
}

fn fmt_ms(ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(ms).map(|t| t.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string()).unwrap_or_else(|| ms.to_string())
}

/// True when the manifest lists only idx shards. A combined manifest also
/// carries s10/renko entries under the same date keys and `ShardEntry` has no
/// kind field, so an idx refresh over it would silently drop the other kind.
fn idx_only_manifest_kind(kind: &str) -> bool { kind.split(',').all(|k| k == "idx") }

/// The fields a refresh can change; `last_updated` is excluded so an
/// unchanged listing is not rewritten (re-runs stay byte-identical).
fn manifest_key(m: &Manifest) -> serde_json::Value {
    serde_json::json!([m.kind, m.shards, m.first_ts, m.last_ts])
}

/// Same directory, by canonical path when both exist.
fn same_dir(a: &Path, b: &Path) -> bool {
    match (a.canonicalize(), b.canonicalize()) {
        (Ok(x), Ok(y)) => x == y,
        _ => a == b,
    }
}

/// Drop manifest entries whose shard is not on disk (refresh_kind keeps
/// them) and reset first/last ts from what is left. Returns dropped dates.
fn prune_missing(m: &mut Manifest, on_disk: &BTreeSet<String>) -> Vec<String> {
    let dropped: Vec<String> = m.shards.iter().filter(|s| !on_disk.contains(&s.date)).map(|s| s.date.clone()).collect();
    m.shards.retain(|s| on_disk.contains(&s.date));
    m.first_ts = m.shards.first().map_or(i64::MAX, |s| s.first_ts);
    m.last_ts = m.shards.last().map_or(i64::MIN, |s| s.last_ts);
    dropped
}

/// `--refresh-manifest`: manifest.json := the idx shards on disk, nothing else.
fn refresh_manifest_only(data_root: &Path, ticker_id: u64) -> Result<()> {
    let pdir = idx_dir(data_root, ticker_id);
    let mp = manifest_path(&pdir);
    if !mp.exists() {
        eprintln!("merge_idx_gapfill: no manifest at {}; nothing to refresh", mp.display());
        return Ok(());
    }
    let _lock = nxr_sdk::shard::acquire_idx_writer_lock(&pdir).context("prod writer lock held")?;
    let mut m = read_manifest(&mp)?.with_context(|| format!("{} vanished", mp.display()))?;
    if !idx_only_manifest_kind(&m.kind) {
        bail!("{}: manifest kind {:?} lists a non-idx kind; refusing to refresh idx over it", mp.display(), m.kind);
    }
    let (before, old) = (m.shards.len(), manifest_key(&m));
    let on_disk: BTreeSet<String> = list_shards(&pdir, "idx")?.iter().map(|(d, _)| date_stem(*d)).collect();
    let dropped = prune_missing(&mut m, &on_disk);
    m.refresh_kind::<IndexRecord>(&pdir, "idx")?;
    let written = manifest_key(&m) != old;
    if written { write_manifest(&mp, &m)?; }
    println!("{}", serde_json::to_string_pretty(&serde_json::json!({
        "ticker_id": ticker_id, "refresh_manifest": true, "written": written,
        "entries_before": before, "entries_after": m.shards.len(), "dropped": dropped,
    }))?);
    Ok(())
}

fn main() -> Result<()> {
    let a = Args::parse();
    if a.refresh_manifest {
        if a.commit || a.preview_root.is_some() { bail!("--refresh-manifest takes no --commit or --preview-root"); }
        return refresh_manifest_only(&a.data_root, a.ticker_id);
    }
    let today = chrono::Utc::now().date_naive();
    if a.to >= today { bail!("--to {} must be before today {today} (live tail is not ours)", a.to); }
    if a.from > a.to { bail!("--from after --to"); }
    let check_gap = a.check_max_gap_ms.unwrap_or(a.max_gap_ms);
    if a.max_gap_ms <= 0 || check_gap <= 0 { bail!("--max-gap-ms and --check-max-gap-ms must be positive"); }
    if let Some(pr) = &a.preview_root {
        if same_dir(pr, &a.data_root) || same_dir(pr, &a.staging_root) {
            bail!("--preview-root {} must differ from --data-root and --staging-root", pr.display());
        }
    }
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
        if !idx_only_manifest_kind(&m.kind) {
            bail!("{}: manifest kind {:?} lists a non-idx kind; refusing to refresh idx over it (move s10/renko to their own manifest first)", mp.display(), m.kind);
        }
        Some(m)
    } else {
        None
    };
    // `post` = the day's shard bytes after this run (merged rows when the day
    // is rewritten, else the prod shard as it stays; None = no shard).
    struct DayPlan { d: NaiveDate, pp: PathBuf, post: Option<Vec<u8>>, kept: usize }
    let mut plans: Vec<DayPlan> = vec![];
    let mut report: Vec<serde_json::Value> = vec![];
    let mut post_ts: Vec<i64> = vec![];
    let mut d = a.from;
    // Pass 1: read and validate every day BEFORE the first prod write. A corrupt
    // or unreadable shard on a later day must not leave earlier days rewritten
    // with a stale manifest.
    while d <= a.to {
        let (lo, hi) = (day_start(d), day_start(d) + MS_PER_DAY as u64);
        let pp = shard_path(&pdir, d, "idx");
        let sp = shard_path(&sdir, d, "idx");
        let in_day = |r: &IndexRecord| { let ts = r.shard_ts_ms(); (ts as u64) >= lo && (ts as u64) < hi };
        let raw_prod = if pp.exists() { read_shard_aligned::<IndexRecord>(&pp)? } else { vec![] };
        let raw_prod_n = raw_prod.len();
        let prod: Vec<(i64, IndexRecord)> = raw_prod.into_iter().filter(|r| in_day(r)).map(|r| (r.shard_ts_ms(), r)).collect();
        let stag: Vec<(i64, IndexRecord)> = if sp.exists() {
            read_shard_aligned::<IndexRecord>(&sp)?.into_iter().filter(|r| in_day(r)).map(|r| (r.shard_ts_ms(), r)).collect()
        } else { vec![] };
        let (prod_n, stag_n) = (prod.len(), stag.len());
        let prod_ts: std::collections::BTreeSet<i64> = prod.iter().map(|(ts, _)| *ts).collect();
        // Pass 2 rewrites the day from `merged`, i.e. from prod rows filtered by
        // in_day() and re-keyed by ts: a prod row outside the day window, or a
        // duplicate prod ts, would be silently deleted by a rewrite. Refuse.
        let (prod_outside, prod_dup) = (raw_prod_n - prod_n, prod_n - prod_ts.len());
        let collisions = stag.iter().filter(|(ts, _)| prod_ts.contains(ts)).count();
        let (stag, outside_holes) = clip_staging_to_prod_holes(&prod_ts, stag, lo as i64, hi as i64, a.max_gap_ms);
        let kept = stag.len();
        if a.commit && kept > 0 && (prod_outside > 0 || prod_dup > 0) {
            bail!("{d}: prod shard has {prod_outside} row(s) outside the day window and {prod_dup} duplicate ts; a rewrite would drop them");
        }
        // Staging is clipped to prod holes, so no ts can collide here; the
        // collision count above is the one reported.
        let (by_ts, _) = merge_prod_wins(prod, stag);
        let merged: Vec<IndexRecord> = by_ts.into_values().collect();
        post_ts.extend(merged.iter().map(|r| r.shard_ts_ms()));
        let post = if kept > 0 {
            Some(bytemuck::cast_slice::<IndexRecord, u8>(&merged).to_vec())
        } else if pp.exists() {
            Some(std::fs::read(&pp).with_context(|| format!("read {}", pp.display()))?)
        } else { None };
        report.push(serde_json::json!({"date": d.to_string(), "prod_rows": prod_n, "prod_rows_outside_day": prod_outside, "prod_dup_ts": prod_dup, "staging_rows": stag_n, "staging_outside_holes": outside_holes, "collisions_prod_wins": collisions, "staging_kept": kept, "merged_rows": merged.len()}));
        plans.push(DayPlan { d, pp, post, kept });
        d = d.succ_opt().ok_or_else(|| anyhow::anyhow!("date overflow"))?;
    }
    // Range-wide, stitched across midnight: a hole on ANY day (staged or not)
    // fails the strict post-merge prod check, so it must fail here, before
    // the first prod write.
    let (range_lo, range_hi) = (day_start_ms(a.from), day_start_ms(a.to) + MS_PER_DAY);
    let holes = range_holes(post_ts.iter().copied(), range_lo, range_hi, check_gap);
    for (p, r) in plans.iter().zip(report.iter_mut()) {
        let (lo, hi) = (day_start_ms(p.d), day_start_ms(p.d) + MS_PER_DAY);
        let on_day: Vec<(i64, i64)> = holes.iter().copied().filter(|&(h0, h1)| h0 < hi && h1 > lo).collect();
        r["prod_holes_after"] = serde_json::json!(on_day);
    }
    if a.commit && !holes.is_empty() {
        let list: Vec<String> = holes.iter().map(|&(h0, h1)| format!("{}..{} ({} ms)", fmt_ms(h0), fmt_ms(h1), h1 - h0)).collect();
        bail!("--commit: {} hole(s) wider than {check_gap} ms remain after merge over {}..{} (staging sparse or missing, or an unstaged day): {}; prod not written", holes.len(), a.from, a.to, list.join("; "));
    }
    if let Some(pr) = &a.preview_root {
        let vdir = idx_dir(pr, a.ticker_id);
        let have = list_shards(&vdir, "idx")?;
        if a.commit {
            // The preview is what continuity-check passed: write only if the
            // post-merge state is still exactly it.
            let want: BTreeMap<NaiveDate, &Vec<u8>> = plans.iter().filter_map(|p| p.post.as_ref().map(|b| (p.d, b))).collect();
            let have_days: BTreeSet<NaiveDate> = have.iter().map(|(d, _)| *d).collect();
            let want_days: BTreeSet<NaiveDate> = want.keys().copied().collect();
            if have_days != want_days {
                bail!("--commit: preview {} holds days {:?} but the post-merge state has {:?}; prod or staging changed since the preview (re-run preview + continuity-check); prod not written", vdir.display(), have_days, want_days);
            }
            for (d, p) in &have {
                if std::fs::read(p).with_context(|| format!("read {}", p.display()))? != *want[d] {
                    bail!("--commit: preview {} differs from the post-merge state of {d}; prod or staging changed since the preview (re-run preview + continuity-check); prod not written", p.display());
                }
            }
        } else {
            if !have.is_empty() { bail!("--preview-root {}: already holds {} shard(s); remove it first", vdir.display(), have.len()); }
            for p in &plans {
                if let Some(b) = &p.post { write_shard_atomic(&shard_path(&vdir, p.d, "idx"), b)?; }
            }
        }
    }
    // Pass 2: write only days that actually gained staging rows. A merge that
    // keeps none (every staging row outside a prod hole) must not rewrite prod,
    // even though the merged set (filtered/re-deduped prod) may differ in bytes.
    let mut wrote: Vec<String> = vec![];
    let mut write_err: Option<anyhow::Error> = None;
    for p in &plans {
        if a.commit && p.kept > 0 {
            let r = match &p.post {
                Some(b) => std::fs::create_dir_all(&pdir).map_err(anyhow::Error::from).and_then(|_| write_shard_atomic(&p.pp, b)),
                None => Err(anyhow::anyhow!("no merged rows")),
            };
            match r {
                Ok(()) => wrote.push(p.pp.display().to_string()),
                Err(e) => { write_err = Some(e.context(format!("write {}", p.pp.display()))); break; }
            }
        }
    }
    // Refresh the manifest on EVERY commit that got here, written or not, and
    // also after a failed write: a run killed after its shard writes left it
    // stale, and the re-run (days now filled, kept == 0) writes no shard.
    let mut manifest_err: Option<anyhow::Error> = None;
    if let Some(mut m) = manifest.take() {
        let (before, old) = (m.shards.len(), manifest_key(&m));
        let r = m.refresh_kind::<IndexRecord>(&pdir, "idx").and_then(|_| {
            if manifest_key(&m) == old { Ok(false) } else { write_manifest(&mp, &m).map(|_| true) }
        });
        match r {
            Ok(true) => eprintln!("merge_idx_gapfill: manifest refreshed, entries before={before} after={}", m.shards.len()),
            Ok(false) => eprintln!("merge_idx_gapfill: manifest matches disk ({before} entries)"),
            Err(e) => manifest_err = Some(e.context(format!("refresh {}", mp.display()))),
        }
    }
    let hint = "restore from the prod snapshot (backfill-manifest-1218.sh prints the commands)";
    let n = wrote.len();
    let days = wrote.join(", ");
    match (write_err, manifest_err) {
        (None, None) => {}
        (Some(we), None) => bail!("write failed after {n} day(s) written [{days}]; manifest refreshed; {hint}: {we:#}"),
        (Some(we), Some(me)) => bail!("write failed after {n} day(s) written [{days}]; manifest refresh ALSO failed, manifest stale ({me:#}); {hint}: {we:#}"),
        (None, Some(me)) => bail!("{n} day(s) written [{days}] but the manifest refresh failed, manifest stale (a re-run with --commit heals it, or {hint}): {me:#}"),
    }
    println!("{}", serde_json::to_string_pretty(&serde_json::json!({
        "ticker_id": a.ticker_id, "commit": a.commit,
        "range": {"from": a.from.to_string(), "to": a.to.to_string()},
        "check_max_gap_ms": check_gap, "range_holes": holes, "days": report,
    }))?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{clip_staging_to_prod_holes, idx_only_manifest_kind, merge_prod_wins, prune_missing, range_holes};
    use nxr_sdk::shard::{Manifest, ShardEntry};
    use std::collections::BTreeSet;

    #[test]
    fn prune_missing_drops_removed_days_and_keeps_live_ones() {
        let e = |d: &str, f: i64, l: i64| ShardEntry { date: d.into(), first_ts: f, last_ts: l, n_records: 1, size_bytes: 1, sha256: String::new() };
        let mut m = Manifest::new("7".into(), 7, "idx");
        m.shards = vec![e("2026-08-10", 10, 19), e("2026-08-11", 20, 29), e("2026-08-12", 30, 39)];
        let disk: BTreeSet<String> = ["2026-08-10", "2026-08-12"].iter().map(|s| s.to_string()).collect();
        assert_eq!(prune_missing(&mut m, &disk), vec!["2026-08-11".to_string()]);
        assert_eq!(m.shards.iter().map(|s| s.date.as_str()).collect::<Vec<_>>(), ["2026-08-10", "2026-08-12"]);
        assert_eq!((m.first_ts, m.last_ts), (10, 39));
        assert!(prune_missing(&mut m, &BTreeSet::new()).len() == 2 && m.shards.is_empty());
        assert_eq!((m.first_ts, m.last_ts), (i64::MAX, i64::MIN));
    }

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
    fn range_holes_reports_every_wide_hole() {
        let (lo, hi) = (0i64, 400_000i64);
        // No row: the whole range is one hole.
        assert_eq!(range_holes([], lo, hi, 60_000), vec![(lo, hi)]);
        // Rows at lo and lo+200_000: holes [lo,lo+200_000) and [lo+200_000,hi).
        assert_eq!(range_holes([lo, lo + 200_000], lo, hi, 60_000), vec![(lo, lo + 200_000), (lo + 200_000, hi)]);
        // Hole exactly at max_gap is not a hole.
        assert!(range_holes([lo, lo + 200_000], lo, hi, 200_000).is_empty());
    }

    #[test]
    fn range_holes_stitches_across_midnight() {
        // Day 1 rows every 60 s to 23:59:00, day 2 rows from 00:01:00: each
        // day's own edge is 60 s (<= max_gap), the seam is 120 s.
        const DAY: i64 = 86_400_000;
        let day1 = (0..1440).map(|k| k * 60_000);
        let day2 = (0..1439).map(|k| DAY + 60_000 + k * 60_000);
        let per_day = range_holes(day1.clone(), 0, DAY, 60_000).len() + range_holes(day2.clone(), DAY, 2 * DAY, 60_000).len();
        assert_eq!(per_day, 0, "per-day edges pass the seam");
        assert_eq!(range_holes(day1.chain(day2), 0, 2 * DAY, 60_000), vec![(DAY - 60_000, DAY + 60_000)]);
    }

    #[test]
    fn idx_only_manifest_kind_accepts_only_idx() {
        // A combined manifest lists s10/renko under the same date keys and
        // ShardEntry has no kind field: an idx refresh would drop them.
        assert!(idx_only_manifest_kind("idx"));
        assert!(!idx_only_manifest_kind("s10"));
        assert!(!idx_only_manifest_kind("idx,s10"));
        assert!(!idx_only_manifest_kind("idx,renko"));
    }
}
