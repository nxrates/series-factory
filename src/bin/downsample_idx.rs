//! Rewrite CLOSED-day `.idx` shards to the stored cadence
//! (`network.storage_interval_ms`), keeping exactly what the live writer keeps
//! when its rows run faster than it stores (core `Aggregator::storage_due`).
//!
//! # Rule (per day, per ticker; S = `--interval-ms`, t = `--tick-ms`)
//!
//! The live writer stores on the first row of each wall-clock bucket
//! `[kS, (k+1)S)`, i.e. at `kS + j`, `0 <= j < t`, and stores each id's LATEST
//! row since the previous storing row, stamped at the storing row. Offline:
//!
//! - window `k` = source records with `ts` in `[kS + t - S, kS + t)`: the rows
//!   since the last storing instant, up to and including this one;
//! - candidate = the LAST record of a non-empty window, stamped
//!   `max(ts, kS)`: a row on the storing tick keeps its own stamp, an earlier
//!   one takes the instant it would have been stored at;
//! - its `FLAG_HEARTBEAT_SENTINEL` bit is cleared, and it goes through the
//!   writer's own `nxr_sdk::shard::DeltaGate` (first of day forced): kept when
//!   bid, ask, vbid, vask or ci moved, re-flagged as a sentinel when unchanged
//!   for 60 s, dropped otherwise;
//! - an empty window stores nothing (the source never goes 60 s without a
//!   record while its writer is alive, so a sentinel never bridges an outage);
//! - a candidate stamped past the day's end belongs to the next day's first
//!   storing tick and is dropped here (that day keeps its own first record).
//!
//! Bodies are copied verbatim (confidence and its encoding flags travel with
//! them); no provenance bit is added: the output is what a live writer at this
//! cadence writes. Idempotent: a shard already at the cadence comes back
//! byte-identical and is reported `UNCHANGED`.
//!
//! # Safety
//!
//! - Closed days only (`date < (now - 1 h)` UTC): the live writer owns today
//!   and takes late frames into yesterday until ~00:30.
//! - Never writes the input in place. Stage mode writes `<out-dir>/<id>/<date>.idx`
//!   (tmp + rename), `--out-dir` must lie outside `--input-dir`.
//! - Every staged shard is verified before it is written: strictly increasing
//!   ts inside the day, every stamp on a storing instant, every body a source
//!   body, and at every storing instant the stored 5-field state equals the
//!   source state (spot equality); count never above the source's.
//! - `--install` recomputes from the CURRENT input and installs only when the
//!   staged bytes are identical to that result (so the source did not move
//!   since staging): original copied to `--backup-dir/<id>/<date>.idx` (or
//!   `--no-backup`), staged bytes written beside it as `<date>.idx.tmp`, fsync,
//!   renamed over it; the ticker's `manifest.json` entry is re-read and
//!   upserted right before its write. Do not install within 5 min of 00:00 UTC
//!   (the live writer rewrites manifests at rotation) or while a shard-writing
//!   Job runs.
//!
//! ```sh
//! downsample-idx --input-dir /data/indexes --out-dir /data/reports/ds200/indexes \
//!     --from 2026-11-28 --to 2026-11-30 [--ticker ID].. [--interval-ms 200 --tick-ms 50]
//! downsample-idx ... --install --backup-dir /data/reports/ds200/backup   # or --no-backup
//! ```
//! Prints one TSV row per shard (`id date status in_n out_n in_bytes out_bytes`)
//! and a total; exit 1 if any shard failed.

use anyhow::{ensure, Context, Result};
use clap::Parser;
use mitch::timestamp::from_epoch_ms;
use nxr_sdk::ipc::record::IndexRecord;
use nxr_sdk::shard::{self, DeltaGate, ShardRecord, FLAG_HEARTBEAT_SENTINEL, MS_PER_DAY};
use std::fs;
use std::path::{Path, PathBuf};

#[derive(Parser, Debug)]
#[command(about = "Rewrite closed-day .idx shards to the stored cadence (staged, verified).")]
struct Args {
    /// `indexes/` root holding `<ticker_id>/<YYYY-MM-DD>.idx`. Read-only unless `--install`.
    #[arg(long)]
    input_dir: PathBuf,
    /// Staging `indexes/` root for the rewritten shards (outside `--input-dir`).
    #[arg(long)]
    out_dir: PathBuf,
    /// First UTC day (YYYY-MM-DD).
    #[arg(long)]
    from: String,
    /// Last UTC day, inclusive; must be closed.
    #[arg(long)]
    to: String,
    /// Stored cadence (`network.storage_interval_ms`).
    #[arg(long, default_value_t = 200)]
    interval_ms: i64,
    /// Row spacing the source was written at (`network.aggregation_interval_ms`).
    #[arg(long, default_value_t = 50)]
    tick_ms: i64,
    /// Only these MITCH ids (default: every ticker dir).
    #[arg(long)]
    ticker: Vec<u64>,
    /// Install staged shards over the input (see module doc).
    #[arg(long)]
    install: bool,
    /// `--install`: keep each original here first.
    #[arg(long)]
    backup_dir: Option<PathBuf>,
    /// `--install` without a backup (the space comes back at once).
    #[arg(long)]
    no_backup: bool,
}

fn main() -> Result<()> {
    nxr_sdk::logging::init("info");
    let a = Args::parse();
    // Even ms: a MITCH tick is 16 us, so only an even ms restamps exactly.
    ensure!(a.tick_ms > 0 && a.tick_ms % 2 == 0 && a.interval_ms >= a.tick_ms && a.interval_ms % a.tick_ms == 0,
        "--interval-ms must be a multiple of an even --tick-ms");
    ensure!(!a.install || (a.backup_dir.is_some() != a.no_backup), "--install needs exactly one of --backup-dir, --no-backup");
    let input = fs::canonicalize(&a.input_dir).with_context(|| a.input_dir.display().to_string())?;
    fs::create_dir_all(&a.out_dir)?;
    let out = fs::canonicalize(&a.out_dir)?;
    ensure!(!out.starts_with(&input) && !input.starts_with(&out), "--out-dir and --input-dir must not nest");
    if let Some(b) = &a.backup_dir {
        fs::create_dir_all(b)?;
        let b = fs::canonicalize(b)?;
        ensure!(!b.starts_with(&input) && !b.starts_with(&out) && !out.starts_with(&b),
            "--backup-dir must lie outside --input-dir and --out-dir");
    }
    let (from, to) = (shard::parse_utc_date(&a.from)?, shard::parse_utc_date(&a.to)?);
    let closed = shard::ts_ms_to_utc_date(nxr_sdk::now_ms() as i64 - 3_600_000);
    ensure!(from <= to && to < closed, "--to must be a closed day (< {closed})");

    let ids: Vec<u64> = if a.ticker.is_empty() {
        let mut v: Vec<u64> = fs::read_dir(&input)?
            .filter_map(|e| e.ok()?.file_name().to_str()?.parse().ok())
            .collect();
        v.sort_unstable();
        v
    } else {
        a.ticker.clone()
    };
    let (mut fail, mut bytes_in, mut bytes_out) = (0u64, 0u64, 0u64);
    for id in ids {
        for date in shard::day_range_inclusive(from, to) {
            let src = shard::shard_path(&input.join(id.to_string()), date, "idx");
            if !src.exists() {
                continue;
            }
            let staged = shard::shard_path(&out.join(id.to_string()), date, "idx");
            match run_one(&a, id, date, &src, &staged) {
                Ok((status, n_in, n_out)) => {
                    bytes_in += n_in as u64 * REC as u64;
                    bytes_out += n_out as u64 * REC as u64;
                    println!("{id}\t{date}\t{status}\t{n_in}\t{n_out}\t{}\t{}", n_in * REC, n_out * REC);
                }
                Err(e) => {
                    fail += 1;
                    println!("{id}\t{date}\tFAIL\t{e:#}");
                }
            }
        }
    }
    println!("TOTAL\tin_bytes={bytes_in}\tout_bytes={bytes_out}\treclaim_bytes={}\tfailed={fail}", bytes_in - bytes_out);
    if fail > 0 {
        std::process::exit(1);
    }
    Ok(())
}

const REC: usize = std::mem::size_of::<IndexRecord>();

fn run_one(a: &Args, id: u64, date: chrono::NaiveDate, src: &Path, staged: &Path) -> Result<(&'static str, usize, usize)> {
    let bytes = fs::read(src)?;
    ensure!(bytes.len() % REC == 0, "torn shard: {} bytes", bytes.len());
    let recs: &[IndexRecord] = bytemuck::cast_slice(&bytes);
    let day = shard::day_start_ms(date);
    let out = downsample(recs, day, a.interval_ms, a.tick_ms)?;
    verify(recs, &out, day, a.interval_ms, a.tick_ms)?;
    let out_bytes: &[u8] = bytemuck::cast_slice(&out);
    if out_bytes == bytes.as_slice() {
        // An install killed between the shard and its manifest heals here.
        if a.install {
            refresh_manifest(src, date)?;
        }
        return Ok(("UNCHANGED", recs.len(), out.len()));
    }
    if !a.install {
        shard::write_shard_atomic(staged, out_bytes)?;
        return Ok(("STAGED", recs.len(), out.len()));
    }
    let have = fs::read(staged).with_context(|| format!("no staged shard {}", staged.display()))?;
    ensure!(have == out_bytes, "staged shard differs from a fresh downsample of the live one: re-stage");
    if let Some(b) = &a.backup_dir {
        let dst = shard::shard_path(&b.join(id.to_string()), date, "idx");
        if dst.exists() {
            ensure!(fs::read(&dst)? == bytes, "backup {} exists with other bytes", dst.display());
        } else {
            shard::write_shard_atomic(&dst, &bytes)?;
        }
    }
    shard::write_shard_atomic(src, out_bytes)?;
    refresh_manifest(src, date)?;
    Ok(("INSTALLED", recs.len(), out.len()))
}

/// Re-read the ticker's live manifest and upsert this day's entry when it
/// does not describe the shard on disk. No manifest: nothing to keep in step.
fn refresh_manifest(src: &Path, date: chrono::NaiveDate) -> Result<()> {
    let mpath = shard::manifest_path(src.parent().context("shard parent")?);
    if let Some(mut m) = shard::read_manifest(&mpath)? {
        let e = shard::shard_entry::<IndexRecord>(date, src)?;
        if !m.shards.iter().any(|x| x.date == e.date && x.sha256 == e.sha256) {
            m.upsert(e);
            shard::write_manifest(&mpath, &m)?;
        }
    }
    Ok(())
}

/// Storing instant `kS` whose window `[kS + t - S, kS + t)` holds `ts`.
fn storing_instant(ts: i64, s: i64, t: i64) -> i64 {
    ((ts - t).div_euclid(s) + 1) * s
}

/// The day's stored rows (module doc). `src` must be one day's shard, ts non-decreasing.
fn downsample(src: &[IndexRecord], day: i64, s: i64, t: i64) -> Result<Vec<IndexRecord>> {
    let day_end = day + MS_PER_DAY;
    let mut prev = day;
    for r in src {
        let ts = r.shard_ts_ms();
        ensure!(ts >= prev && ts < day_end, "ts {ts} out of order or outside the day");
        prev = ts;
    }
    let mut gate = DeltaGate::default();
    let mut out = Vec::with_capacity(src.len() / (s / t) as usize + 1);
    let mut i = 0;
    while i < src.len() {
        let k = storing_instant(src[i].shard_ts_ms(), s, t);
        let mut j = i;
        while j + 1 < src.len() && src[j + 1].shard_ts_ms() < k + t {
            j += 1;
        }
        i = j + 1;
        let mut c = src[j];
        let ts = c.shard_ts_ms();
        if ts < k {
            if k >= day_end {
                break;
            }
            let mut h = c.header;
            h.set_timestamp(from_epoch_ms(k));
            c.header = h;
        }
        let flags = c.index.flags & !FLAG_HEARTBEAT_SENTINEL;
        c.index.flags = flags;
        if let Some(w) = gate.decide(&c, out.is_empty()) {
            gate.commit(&w);
            out.push(w);
        }
    }
    Ok(out)
}

fn state(r: &IndexRecord) -> (f64, f64, u32, u32, u16) {
    let i = r.index;
    (i.bid, i.ask, i.vbid, i.vask, i.ci)
}

fn body(r: &IndexRecord) -> [u8; 40] {
    let mut i = r.index;
    let flags = i.flags & !FLAG_HEARTBEAT_SENTINEL;
    i.flags = flags;
    bytemuck::cast(i)
}

/// Independent of [`downsample`]'s loop: what any correct output must satisfy.
fn verify(src: &[IndexRecord], out: &[IndexRecord], day: i64, s: i64, t: i64) -> Result<()> {
    ensure!(out.len() <= src.len() && out.is_empty() == src.is_empty(), "count {} vs source {}", out.len(), src.len());
    let mut last = i64::MIN;
    for r in out {
        let ts = r.shard_ts_ms();
        ensure!(ts > last && ts >= day && ts < day + MS_PER_DAY, "stored ts {ts} not strictly increasing inside the day");
        ensure!(ts.rem_euclid(s) < t, "stored ts {ts} is not on a storing instant");
        last = ts;
    }
    // Two pointers over storing instants: at each one the source's latest body
    // is the stored latest body (spot equality), and every stored body is that
    // instant's source body.
    let (mut o, mut i) = (0usize, 0usize);
    while i < src.len() {
        let k = storing_instant(src[i].shard_ts_ms(), s, t);
        while i + 1 < src.len() && src[i + 1].shard_ts_ms() < k + t {
            i += 1;
        }
        if k >= day + MS_PER_DAY {
            break;
        }
        let mut stored = None;
        while o < out.len() && out[o].shard_ts_ms() < k + t {
            ensure!(stored.is_none(), "two stored records for instant {k}");
            // A sentinel repeats the stored state, and only a sentinel does.
            let repeat = o.checked_sub(1).is_some_and(|p| state(&out[p]) == state(&out[o]));
            ensure!(repeat == (out[o].index.flags & FLAG_HEARTBEAT_SENTINEL != 0), "sentinel flag wrong at {k}");
            stored = Some(out[o]);
            o += 1;
        }
        match stored {
            Some(r) => ensure!(body(&r) == body(&src[i]), "stored body at {k} is not the source's"),
            None => {
                let prior = o.checked_sub(1).map(|p| out[p]).context("no stored record before the first instant")?;
                ensure!(state(&prior) == state(&src[i]), "state at {k} lost: stored {:?} vs source {:?}", state(&prior), state(&src[i]));
            }
        }
        i += 1;
    }
    ensure!(o == out.len(), "{} stored records match no storing instant", out.len() - o);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use mitch::common::message_type;
    use mitch::MitchHeader;
    use nxr_sdk::mitch::Index;

    const DAY: i64 = 1_764_288_000_000; // 2025-11-28 00:00 UTC

    fn rec(ts: i64, bid: f64, flags: u8) -> IndexRecord {
        let h = MitchHeader::new(message_type::INDEX, 1, from_epoch_ms(ts), 1);
        let mut i = Index::new(42, bid, bid + 0.1, 0, 0, 0, 0, 100, 2, 0);
        i.flags = flags;
        IndexRecord::new(h, i)
    }

    fn ts_bid(v: &[IndexRecord]) -> Vec<(i64, f64)> {
        v.iter().map(|r| (r.shard_ts_ms() - DAY, { r.index.bid })).collect()
    }

    #[test]
    fn storing_instants_follow_the_live_rule() {
        // 50 ms rows with ms jitter; storing instants 0, 200, 400. (Test stamps
    // are even ms: a MITCH tick is 16 us, so an odd ms reads back one lower.)
        assert_eq!(storing_instant(DAY + 1, 200, 50), DAY);
        assert_eq!(storing_instant(DAY + 49, 200, 50), DAY);
        assert_eq!(storing_instant(DAY + 50, 200, 50), DAY + 200);
        assert_eq!(storing_instant(DAY + 199, 200, 50), DAY + 200);
        assert_eq!(storing_instant(DAY + 249, 200, 50), DAY + 200);
    }

    #[test]
    fn latest_row_per_bucket_stamped_at_its_storing_instant() {
        let src = [
            rec(DAY + 2, 1.0, 0),   // the storing row of instant 0: own stamp
            rec(DAY + 52, 2.0, 0),  // superseded inside window [50, 250)
            rec(DAY + 102, 3.0, 0),
            rec(DAY + 202, 3.0, 0), // storing row of 200: latest of its window
            rec(DAY + 252, 4.0, 0), // superseded inside [250, 450)
            rec(DAY + 402, 5.0, 0), // storing row of 400
            rec(DAY + 452, 6.0, 0), // alone in [450, 650): stored at 600
        ];
        let out = downsample(&src, DAY, 200, 50).unwrap();
        assert_eq!(ts_bid(&out), vec![(2, 1.0), (202, 3.0), (402, 5.0), (600, 6.0)]);
        verify(&src, &out, DAY, 200, 50).unwrap();
    }

    #[test]
    fn sentinels_are_recomputed_and_never_bridge_a_gap() {
        // Quiet for 2 min with source sentinels every 60 s, then a 90 s outage.
        let src = [
            rec(DAY + 2, 1.0, 0),
            rec(DAY + 60_002, 1.0, FLAG_HEARTBEAT_SENTINEL),
            rec(DAY + 120_002, 1.0, FLAG_HEARTBEAT_SENTINEL),
            rec(DAY + 210_002, 1.0, 0), // back after the outage, unchanged
        ];
        let out = downsample(&src, DAY, 200, 50).unwrap();
        let flags: Vec<u8> = out.iter().map(|r| r.index.flags).collect();
        assert_eq!(ts_bid(&out).iter().map(|x| x.0).collect::<Vec<_>>(), vec![2, 60_002, 120_002, 210_002]);
        assert_eq!(flags, vec![0, FLAG_HEARTBEAT_SENTINEL, FLAG_HEARTBEAT_SENTINEL, FLAG_HEARTBEAT_SENTINEL]);
        verify(&src, &out, DAY, 200, 50).unwrap();
    }

    #[test]
    fn idempotent_and_shrinks_50ms_rows() {
        // A moving 50 ms series for 10 min: 4 rows per stored row.
        let src: Vec<IndexRecord> = (0..12_000).map(|k| rec(DAY + 50 * k + 2, 100.0 + k as f64, 0)).collect();
        let once = downsample(&src, DAY, 200, 50).unwrap();
        assert_eq!(once.len(), 3_001, "instants 0..=600 000");
        verify(&src, &once, DAY, 200, 50).unwrap();
        let twice = downsample(&once, DAY, 200, 50).unwrap();
        assert_eq!(bytemuck::cast_slice::<_, u8>(&once), bytemuck::cast_slice::<_, u8>(&twice));
        // A native 200 ms shard (rows on the instants) is left as is.
        let native: Vec<IndexRecord> = (0..100).map(|k| rec(DAY + 200 * k + 4, k as f64, 0)).collect();
        assert_eq!(bytemuck::cast_slice::<_, u8>(&downsample(&native, DAY, 200, 50).unwrap()), bytemuck::cast_slice::<_, u8>(&native));
    }

    #[test]
    fn verify_catches_a_lost_move_and_bad_input() {
        let src = [rec(DAY + 2, 1.0, 0), rec(DAY + 52, 2.0, 0)];
        let bad = [rec(DAY + 2, 1.0, 0)];
        assert!(verify(&src, &bad, DAY, 200, 50).is_err(), "the move to 2.0 must be stored");
        let off_grid = [rec(DAY + 2, 1.0, 0), rec(DAY + 120, 2.0, 0)];
        assert!(verify(&src, &off_grid, DAY, 200, 50).is_err());
        let unsorted = [rec(DAY + 52, 1.0, 0), rec(DAY + 2, 2.0, 0)];
        assert!(downsample(&unsorted, DAY, 200, 50).is_err());
        let next_day = [rec(DAY + MS_PER_DAY + 2, 1.0, 0)];
        assert!(downsample(&next_day, DAY, 200, 50).is_err());
    }

    #[test]
    fn a_tail_past_midnight_is_left_to_the_next_day() {
        let src = [rec(DAY + 2, 1.0, 0), rec(DAY + MS_PER_DAY - 20, 2.0, 0)];
        let out = downsample(&src, DAY, 200, 50).unwrap();
        assert_eq!(ts_bid(&out), vec![(2, 1.0)]);
        verify(&src, &out, DAY, 200, 50).unwrap();
    }
}
