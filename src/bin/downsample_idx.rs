//! Rewrite CLOSED-day `.idx` shards to the stored cadence
//! (`network.storage_interval_ms`), keeping exactly what the live writer keeps
//! when its rows run faster than it stores (core `Aggregator::storage_due`),
//! and optionally splice exchange-composite rows into restart holes.
//!
//! # Scope: the fast-row era only
//!
//! Only live rows with `ts` in `[--era-start, --era-end)` are rewritten: the
//! span a node wrote rows faster than it stores (50 ms rows from 2026-11-28,
//! per node from its own cadence switch, up to the roll of the 200 ms storing
//! writer). Rows outside it are copied byte for byte: an older 100/200 ms
//! writer's rows sit at its boot phase, not on the wall-clock grid, and a
//! storing writer stamps at `kS + j` with `j` up to a slow cycle; the window
//! rule below would move either by up to `S - t`. As a cross-check, a shard
//! whose in-era median row spacing is already `>= S` is treated as native and
//! left as it is (`NATIVE`).
//!
//! # Rule (per day, per ticker; S = `--interval-ms`, t = `--tick-ms`)
//!
//! The live writer stores on the first row of each wall-clock bucket
//! `[kS, (k+1)S)`, i.e. at `kS + j`, `0 <= j < t`, and stores each id's LATEST
//! row since the previous storing row, stamped at the storing row. Offline,
//! over each run of rewritten rows (one not interrupted by a copied row):
//!
//! - window `k` = rows with `ts` in `[kS + t - S, kS + t)`: the rows since the
//!   last storing instant, up to and including this one;
//! - candidate = the LAST row of a non-empty window, stamped `max(ts, kS)`: a
//!   row on the storing tick keeps its own stamp, an earlier one takes the
//!   instant it would have been stored at. If that stamp would reach the next
//!   copied row, the candidate keeps its own `ts` (the only off-grid stamp);
//! - its `FLAG_HEARTBEAT_SENTINEL` bit is cleared, and it goes through the
//!   writer's own `nxr_sdk::shard::DeltaGate` (first of day forced): kept when
//!   bid, ask, vbid, vask or ci moved, re-flagged as a sentinel when unchanged
//!   for 60 s, dropped otherwise; a copied row is committed to the gate as is;
//! - an empty window stores nothing (the source never goes 60 s without a
//!   record while its writer is alive, so a sentinel never bridges an outage);
//! - a candidate stamped past the day's end belongs to the next day's first
//!   storing tick and is dropped here (that day keeps its own first record).
//!
//! Bodies are copied verbatim (confidence and its encoding flags travel with
//! them); no provenance bit is added: the output is what a live writer at this
//! cadence writes. Re-running on an output is a no-op (`UNCHANGED`, or
//! `NATIVE` once its rows are 200 ms apart) for the same era bounds.
//!
//! # Hole splice (`--splice-dir`, `--hole`)
//!
//! `--splice-dir` is an `indexes/` root holding `<id>/<date>.idx` composites
//! built from exchange data by `merge-idx --out-dir <splice-dir>/<id> --from-date
//! D --to-date D` (a scratch dir: merge-idx truncates whole days and takes the
//! ticker's writer lock, so it must never point at the live root). A gap
//! between two consecutive live rows (or the day's edges) longer than
//! `--min-gap-ms` and overlapping a `--hole FROM..TO` window takes the
//! composite rows strictly inside both, with `FLAG_HISTORICAL_BACKFILL` set.
//! They are always rewritten (onto the wall-clock grid: merge-idx anchors its
//! cycles at its first record) and pass the same DeltaGate, so splice and
//! downsample are one rewrite per day through one installer.
//!
//! # Safety
//!
//! - Closed days only (`date < (now - 1 h)` UTC): the live writer owns today
//!   and takes late frames into yesterday until ~00:30.
//! - Never writes the input in place. Stage mode writes `<out-dir>/<id>/<date>.idx`
//!   (tmp + fsync + rename + dir fsync), `--out-dir` must lie outside `--input-dir`.
//! - Every staged shard is verified before it is written: strictly increasing
//!   ts inside the day, every copied row present byte for byte, every
//!   rewritten stamp on a storing instant (or its own ts before a copied row),
//!   every body a source body, and at every storing instant the stored 5-field
//!   state equals the source state (spot equality); count never above the
//!   source's.
//! - Free space: before each write, the target filesystem must keep
//!   `--min-free-mb` beyond that write (staged copy, backup, install tmp).
//!   Staging adds ~25% of each 50 ms shard and a backup on the same volume
//!   keeps 100% of it: usage RISES until backups and staging are deleted.
//!   Prefer `--backup-dir` on another volume, and go day by day: stage,
//!   install, check, delete that day's backup and staging.
//! - `--install` recomputes from the CURRENT input and installs only when the
//!   staged bytes are identical to that result (so the source did not move
//!   since staging): original copied to `--backup-dir/<id>/<date>.idx` and read
//!   back (or `--no-backup`; not on a node's first run), staged bytes written
//!   beside it as `<date>.idx.tmp`, fsync, renamed over it, dir fsync, read
//!   back; the ticker's `manifest.json` entry is re-read and upserted right
//!   before its write. Do not install within 5 min of 00:00 UTC (the live
//!   writer rewrites manifests at rotation) or while a shard-writing Job runs.
//!
//! ```sh
//! downsample-idx --input-dir /data/indexes --out-dir /data/reports/ds200/indexes \
//!     --from 2026-11-28 --to 2026-11-30 --era-start 2026-11-28T04:38:00Z \
//!     [--era-end <roll of the storing writer>] [--ticker ID].. [--interval-ms 200 --tick-ms 50] \
//!     [--splice-dir /data/reports/splice --hole 2026-11-29T00:00:25Z..2026-11-29T00:00:45Z]..
//! downsample-idx ... --install --backup-dir /other-volume/ds200/backup   # or --no-backup
//! ```
//! Prints one TSV row per shard (`id date status in_n out_n in_bytes out_bytes
//! spliced`) and a total; exit 1 if any shard failed.

use anyhow::{bail, ensure, Context, Result};
use clap::Parser;
use mitch::timestamp::from_epoch_ms;
use nxr_sdk::ipc::record::IndexRecord;
use nxr_sdk::shard::{
    self, DeltaGate, ShardRecord, FLAG_HEARTBEAT_SENTINEL, FLAG_HISTORICAL_BACKFILL, MS_PER_DAY,
};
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
    /// Start of this node's fast-row era (RFC 3339 or epoch ms): live rows
    /// before it are copied as they are.
    #[arg(long, value_parser = parse_instant)]
    era_start: i64,
    /// End of the fast-row era (the storing writer's roll; RFC 3339 or epoch
    /// ms). Absent = no end.
    #[arg(long, value_parser = parse_instant)]
    era_end: Option<i64>,
    /// Stored cadence (`network.storage_interval_ms`).
    #[arg(long, default_value_t = 200)]
    interval_ms: i64,
    /// Row spacing the source was written at (`network.aggregation_interval_ms`).
    #[arg(long, default_value_t = 50)]
    tick_ms: i64,
    /// Only these MITCH ids (default: every ticker dir).
    #[arg(long)]
    ticker: Vec<u64>,
    /// `indexes/` root of merge-idx composites to splice into holes.
    #[arg(long, requires = "hole")]
    splice_dir: Option<PathBuf>,
    /// Hole window `FROM..TO` (RFC 3339 or epoch ms), repeatable: only gaps
    /// overlapping one are filled.
    #[arg(long, value_parser = parse_window, requires = "splice_dir")]
    hole: Vec<(i64, i64)>,
    /// A live gap shorter than this is not a hole.
    #[arg(long, default_value_t = 1_000)]
    min_gap_ms: i64,
    /// Space every write must leave free on its filesystem, MiB.
    #[arg(long, default_value_t = 4_096)]
    min_free_mb: u64,
    /// Install staged shards over the input (see module doc).
    #[arg(long)]
    install: bool,
    /// `--install`: keep each original here first (best on another volume).
    #[arg(long)]
    backup_dir: Option<PathBuf>,
    /// `--install` without a backup (the space comes back at once).
    #[arg(long)]
    no_backup: bool,
}

fn parse_instant(s: &str) -> Result<i64, String> {
    if let Ok(ms) = s.parse::<i64>() {
        return Ok(ms);
    }
    chrono::DateTime::parse_from_rfc3339(s)
        .map(|d| d.timestamp_millis())
        .map_err(|e| format!("{s}: neither epoch ms nor RFC 3339 ({e})"))
}

fn parse_window(s: &str) -> Result<(i64, i64), String> {
    let (a, b) = s.split_once("..").ok_or_else(|| format!("{s}: expected FROM..TO"))?;
    let (a, b) = (parse_instant(a)?, parse_instant(b)?);
    if a >= b {
        return Err(format!("{s}: FROM must be before TO"));
    }
    Ok((a, b))
}

fn main() -> Result<()> {
    nxr_sdk::logging::init("info");
    let a = Args::parse();
    // Even ms: a MITCH tick is 16 us, so only an even ms restamps exactly.
    ensure!(a.tick_ms > 0 && a.tick_ms % 2 == 0 && a.interval_ms >= a.tick_ms && a.interval_ms % a.tick_ms == 0,
        "--interval-ms must be a multiple of an even --tick-ms");
    ensure!(a.era_end.is_none_or(|e| e > a.era_start), "--era-end must follow --era-start");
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
    if let Some(sp) = &a.splice_dir {
        let sp = fs::canonicalize(sp).with_context(|| sp.display().to_string())?;
        ensure!(!sp.starts_with(&input) && !input.starts_with(&sp), "--splice-dir and --input-dir must not nest");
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
    let (mut fail, mut installed, mut bytes_in, mut bytes_out) = (0u64, 0u64, 0u64, 0u64);
    for id in ids {
        for date in shard::day_range_inclusive(from, to) {
            let src = shard::shard_path(&input.join(id.to_string()), date, "idx");
            if !src.exists() {
                continue;
            }
            let staged = shard::shard_path(&out.join(id.to_string()), date, "idx");
            match run_one(&a, id, date, &src, &staged) {
                Ok((status, n_in, n_out, n_splice)) => {
                    if status == "INSTALLED" {
                        installed += 1;
                    }
                    bytes_in += n_in as u64 * REC as u64;
                    bytes_out += n_out as u64 * REC as u64;
                    println!("{id}\t{date}\t{status}\t{n_in}\t{n_out}\t{}\t{}\t{n_splice}", n_in * REC, n_out * REC);
                }
                Err(e) => {
                    fail += 1;
                    println!("{id}\t{date}\tFAIL\t{e:#}");
                }
            }
        }
    }
    println!("TOTAL\tin_bytes={bytes_in}\tout_bytes={bytes_out}\treclaim_bytes={}\tfailed={fail}",
        bytes_in as i64 - bytes_out as i64);
    if installed > 0 {
        eprintln!(
            "WARNING: {installed} .idx shard(s) INSTALLED. Their .s10/.renko still come from the \
             old rows and now disagree with the new .idx. For every installed day run \
             `s10-from-idx config.yml <BASE-QUOTE> --to-date <D>` then \
             `renko-from-idx <BASE> <QUOTE>`, and verify with integrity-check. \
             See docs/series-factory.md (Storage-cadence rollout runbook)."
        );
    }
    if fail > 0 {
        std::process::exit(1);
    }
    Ok(())
}

const REC: usize = std::mem::size_of::<IndexRecord>();

/// Free bytes for an unprivileged writer on `path`'s filesystem.
fn free_bytes(path: &Path) -> Result<u64> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    let c = CString::new(path.as_os_str().as_bytes())?;
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: `c` is NUL-terminated and `st` is a valid out-pointer.
    let rc = unsafe { libc::statvfs(c.as_ptr(), &mut st) };
    ensure!(rc == 0, "statvfs {}: {}", path.display(), std::io::Error::last_os_error());
    Ok(st.f_bavail as u64 * st.f_frsize as u64)
}

/// Refuse a write of `bytes` under `dir` that would leave less than `--min-free-mb`.
fn ensure_room(a: &Args, dir: &Path, bytes: usize) -> Result<()> {
    let mut probe = dir;
    while !probe.exists() {
        probe = probe.parent().context("no existing ancestor")?;
    }
    let free = free_bytes(probe)?;
    let need = bytes as u64 + a.min_free_mb * 1024 * 1024;
    ensure!(free >= need, "{}: {free} B free, this write needs {need} B (incl. --min-free-mb)", probe.display());
    Ok(())
}

/// Write `bytes` atomically and read them back.
fn write_checked(a: &Args, path: &Path, bytes: &[u8]) -> Result<()> {
    ensure_room(a, path.parent().context("shard parent")?, bytes.len())?;
    shard::write_shard_atomic(path, bytes)?;
    ensure!(fs::read(path)? == bytes, "read-back of {} differs from what was written", path.display());
    Ok(())
}

fn run_one(a: &Args, id: u64, date: chrono::NaiveDate, src: &Path, staged: &Path) -> Result<(&'static str, usize, usize, usize)> {
    let bytes = fs::read(src)?;
    ensure!(bytes.len() % REC == 0, "torn shard: {} bytes", bytes.len());
    let recs: &[IndexRecord] = bytemuck::cast_slice(&bytes);
    let day = shard::day_start_ms(date);
    let comp = match &a.splice_dir {
        Some(sp) => {
            let p = shard::shard_path(&sp.join(id.to_string()), date, "idx");
            if p.exists() { shard::read_shard_aligned::<IndexRecord>(&p)? } else { Vec::new() }
        }
        None => Vec::new(),
    };
    let spliced = splice_rows(recs, &comp, day, &a.hole, a.min_gap_ms);
    let cfg = Cadence { day, s: a.interval_ms, t: a.tick_ms };
    let era = (a.era_start, a.era_end.unwrap_or(i64::MAX));
    let (src_rows, native) = classify(recs, &spliced, era, cfg.s);
    let out = downsample(&src_rows, cfg)?;
    verify(&src_rows, &out, cfg)?;
    let out_bytes: &[u8] = bytemuck::cast_slice(&out);
    let backfilled = |v: &[IndexRecord]| v.iter().filter(|r| r.index.flags & FLAG_HISTORICAL_BACKFILL != 0).count();
    let n_splice = backfilled(&out).saturating_sub(backfilled(recs));
    if out_bytes == bytes.as_slice() {
        // An install killed between the shard and its manifest heals here.
        if a.install {
            refresh_manifest(src, date)?;
        }
        return Ok((if native { "NATIVE" } else { "UNCHANGED" }, recs.len(), out.len(), 0));
    }
    if !a.install {
        write_checked(a, staged, out_bytes)?;
        return Ok(("STAGED", recs.len(), out.len(), n_splice));
    }
    let have = fs::read(staged).with_context(|| format!("no staged shard {}", staged.display()))?;
    ensure!(have == out_bytes, "staged shard differs from a fresh run on the live one: re-stage");
    if let Some(b) = &a.backup_dir {
        let dst = shard::shard_path(&b.join(id.to_string()), date, "idx");
        if dst.exists() {
            ensure!(fs::read(&dst)? == bytes, "backup {} exists with other bytes", dst.display());
        } else {
            write_checked(a, &dst, &bytes)?;
        }
    }
    write_checked(a, src, out_bytes)?;
    refresh_manifest(src, date)?;
    Ok(("INSTALLED", recs.len(), out.len(), n_splice))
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

/// One day's grid: day start, stored cadence `s`, source row spacing `t`.
#[derive(Clone, Copy)]
struct Cadence {
    day: i64,
    s: i64,
    t: i64,
}

/// A source row and whether it is rewritten (`true`) or copied as is.
type Row = (IndexRecord, bool);

/// Composite rows for the holes of `live`: strictly inside a gap longer than
/// `min_gap` (day edges included) and inside a `holes` window, flagged
/// `FLAG_HISTORICAL_BACKFILL`.
fn splice_rows(live: &[IndexRecord], comp: &[IndexRecord], day: i64, holes: &[(i64, i64)], min_gap: i64) -> Vec<IndexRecord> {
    if comp.is_empty() || holes.is_empty() {
        return Vec::new();
    }
    // Gap bounds, exclusive: the day's edges stand in for a missing neighbour.
    let mut bounds = Vec::with_capacity(live.len() + 2);
    bounds.push(day - 1);
    bounds.extend(live.iter().map(|r| r.shard_ts_ms()));
    bounds.push(day + MS_PER_DAY);
    let gaps: Vec<(i64, i64)> = bounds
        .windows(2)
        .filter(|w| w[1] - w[0] > min_gap)
        .map(|w| (w[0], w[1]))
        .collect();
    comp.iter()
        .filter(|r| {
            let ts = r.shard_ts_ms();
            holes.iter().any(|&(a, b)| ts >= a && ts < b)
                && gaps.iter().any(|&(a, b)| ts > a && ts < b)
        })
        .map(|r| {
            let mut r = *r;
            let flags = r.index.flags | FLAG_HISTORICAL_BACKFILL;
            r.index.flags = flags;
            r
        })
        .collect()
}

/// Merge `live` and `spliced` in ts order (live first on a tie) and mark what is
/// rewritten: live rows inside `era` unless the shard is already at the stored
/// cadence (`true` in the result: median in-era spacing `>= s`), and every
/// spliced row.
fn classify(live: &[IndexRecord], spliced: &[IndexRecord], era: (i64, i64), s: i64) -> (Vec<Row>, bool) {
    let in_era = |r: &IndexRecord| (era.0..era.1).contains(&r.shard_ts_ms());
    let mut gaps: Vec<i64> = live
        .windows(2)
        .filter(|w| in_era(&w[0]) && in_era(&w[1]))
        .map(|w| w[1].shard_ts_ms() - w[0].shard_ts_ms())
        .collect();
    let native = !gaps.is_empty() && {
        let m = gaps.len() / 2;
        *gaps.select_nth_unstable(m).1 >= s
    };
    let mut rows = Vec::with_capacity(live.len() + spliced.len());
    let (mut i, mut j) = (0, 0);
    while i < live.len() || j < spliced.len() {
        if j >= spliced.len() || (i < live.len() && live[i].shard_ts_ms() <= spliced[j].shard_ts_ms()) {
            rows.push((live[i], !native && in_era(&live[i])));
            i += 1;
        } else {
            rows.push((spliced[j], true));
            j += 1;
        }
    }
    (rows, native)
}

/// Storing instant `kS` whose window `[kS + t - S, kS + t)` holds `ts`.
fn storing_instant(ts: i64, s: i64, t: i64) -> i64 {
    ((ts - t).div_euclid(s) + 1) * s
}

/// Per row, the ts of the first copied row after it (`i64::MAX` if none).
fn next_copied_ts(rows: &[Row]) -> Vec<i64> {
    let mut next = vec![i64::MAX; rows.len()];
    for i in (0..rows.len().saturating_sub(1)).rev() {
        let r = rows[i + 1];
        next[i] = if r.1 { next[i + 1] } else { r.0.shard_ts_ms() };
    }
    next
}

/// `[i, j]`: the window of rewritten rows starting at `i` (same storing
/// instant, no copied row between), and the ts of the next copied row (or
/// `i64::MAX`), from [`next_copied_ts`].
fn window(rows: &[Row], next: &[i64], i: usize, c: Cadence) -> (usize, i64, i64) {
    let k = storing_instant(rows[i].0.shard_ts_ms(), c.s, c.t);
    let mut j = i;
    while j + 1 < rows.len() && rows[j + 1].1 && rows[j + 1].0.shard_ts_ms() < k + c.t {
        j += 1;
    }
    (j, k, next[j])
}

/// The day's stored rows (module doc). `rows` must be one day's, ts non-decreasing.
fn downsample(rows: &[Row], c: Cadence) -> Result<Vec<IndexRecord>> {
    let day_end = c.day + MS_PER_DAY;
    let mut prev = c.day;
    for (r, _) in rows {
        let ts = r.shard_ts_ms();
        ensure!(ts >= prev && ts < day_end, "ts {ts} out of order or outside the day");
        prev = ts;
    }
    let next = next_copied_ts(rows);
    let mut gate = DeltaGate::default();
    let mut out: Vec<IndexRecord> = Vec::with_capacity(rows.len() / (c.s / c.t) as usize + 1);
    let mut i = 0;
    while i < rows.len() {
        if !rows[i].1 {
            let r = rows[i].0;
            ensure!(out.last().is_none_or(|p| p.shard_ts_ms() < r.shard_ts_ms()), "copied row at {} not after the stored one", r.shard_ts_ms());
            gate.commit(&r);
            out.push(r);
            i += 1;
            continue;
        }
        let (j, k, next_copied) = window(rows, &next, i, c);
        i = j + 1;
        let mut cand = rows[j].0;
        let ts = cand.shard_ts_ms();
        let stamp = if ts.max(k) < next_copied { ts.max(k) } else { ts };
        if stamp >= day_end {
            continue;
        }
        if out.last().is_some_and(|p| p.shard_ts_ms() >= stamp) {
            bail!("rewritten row at {stamp} not after the stored one");
        }
        if stamp != ts {
            let mut h = cand.header;
            h.set_timestamp(from_epoch_ms(stamp));
            cand.header = h;
        }
        let flags = cand.index.flags & !FLAG_HEARTBEAT_SENTINEL;
        cand.index.flags = flags;
        if let Some(w) = gate.decide(&cand, out.is_empty()) {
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

fn raw(r: &IndexRecord) -> &[u8] {
    bytemuck::bytes_of(r)
}

/// Independent of [`downsample`]'s loop: what any correct output must satisfy.
fn verify(rows: &[Row], out: &[IndexRecord], c: Cadence) -> Result<()> {
    let day_end = c.day + MS_PER_DAY;
    ensure!(out.len() <= rows.len() && out.is_empty() == rows.is_empty(), "count {} vs source {}", out.len(), rows.len());
    let mut last = i64::MIN;
    for r in out {
        let ts = r.shard_ts_ms();
        ensure!(ts > last && ts >= c.day && ts < day_end, "stored ts {ts} not strictly increasing inside the day");
        last = ts;
    }
    // Two pointers over source rows: a copied row is stored byte for byte; at
    // each storing instant of rewritten rows the source's latest body is the
    // stored latest body (spot equality), and every stored body is that
    // instant's source body.
    let next = next_copied_ts(rows);
    let (mut o, mut i) = (0usize, 0usize);
    while i < rows.len() {
        if !rows[i].1 {
            ensure!(out.get(o).is_some_and(|r| raw(r) == raw(&rows[i].0)), "copied row {} not stored as is", rows[i].0.shard_ts_ms());
            o += 1;
            i += 1;
            continue;
        }
        let (j, k, next_copied) = window(rows, &next, i, c);
        let src = rows[j].0;
        i = j + 1;
        if k >= day_end && next_copied == i64::MAX {
            continue;
        }
        let mut stored = None;
        while o < out.len() && out[o].shard_ts_ms() < (k + c.t).min(next_copied) {
            ensure!(stored.is_none(), "two stored records for instant {k}");
            let ts = out[o].shard_ts_ms();
            let on_grid = ts.rem_euclid(c.s) < c.t;
            let edge = ts == src.shard_ts_ms() && ts.max(k) >= next_copied;
            ensure!(on_grid || edge, "stored ts {ts} is not on a storing instant");
            // A sentinel repeats the stored state, and only a sentinel does.
            let repeat = o.checked_sub(1).is_some_and(|p| state(&out[p]) == state(&out[o]));
            ensure!(repeat == (out[o].index.flags & FLAG_HEARTBEAT_SENTINEL != 0), "sentinel flag wrong at {k}");
            stored = Some(out[o]);
            o += 1;
        }
        match stored {
            Some(r) => ensure!(body(&r) == body(&src), "stored body at {k} is not the source's"),
            None => {
                let prior = o.checked_sub(1).map(|p| out[p]).context("no stored record before the first instant")?;
                ensure!(state(&prior) == state(&src), "state at {k} lost: stored {:?} vs source {:?}", state(&prior), state(&src));
            }
        }
    }
    ensure!(o == out.len(), "{} stored records match no source row", out.len() - o);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use mitch::common::message_type;
    use mitch::MitchHeader;
    use nxr_sdk::mitch::Index;

    const DAY: i64 = 1_764_288_000_000; // 2025-11-28 00:00 UTC
    const C: Cadence = Cadence { day: DAY, s: 200, t: 50 };

    fn rec(ts: i64, bid: f64, flags: u8) -> IndexRecord {
        let h = MitchHeader::new(message_type::INDEX, 1, from_epoch_ms(ts), 1);
        let mut i = Index::new(42, bid, bid + 0.1, 0, 0, 0, 0, 100, 2, 0);
        i.flags = flags;
        IndexRecord::new(h, i)
    }

    /// Every row rewritten (the whole day inside the era).
    fn fast(src: &[IndexRecord]) -> Vec<Row> {
        src.iter().map(|r| (*r, true)).collect()
    }

    fn ds(src: &[IndexRecord]) -> Vec<IndexRecord> {
        let rows = fast(src);
        let out = downsample(&rows, C).unwrap();
        verify(&rows, &out, C).unwrap();
        out
    }

    fn ts_bid(v: &[IndexRecord]) -> Vec<(i64, f64)> {
        v.iter().map(|r| (r.shard_ts_ms() - DAY, { r.index.bid })).collect()
    }

    fn bytes(v: &[IndexRecord]) -> &[u8] {
        bytemuck::cast_slice(v)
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
        assert_eq!(ts_bid(&ds(&src)), vec![(2, 1.0), (202, 3.0), (402, 5.0), (600, 6.0)]);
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
        let out = ds(&src);
        let flags: Vec<u8> = out.iter().map(|r| r.index.flags).collect();
        assert_eq!(ts_bid(&out).iter().map(|x| x.0).collect::<Vec<_>>(), vec![2, 60_002, 120_002, 210_002]);
        assert_eq!(flags, vec![0, FLAG_HEARTBEAT_SENTINEL, FLAG_HEARTBEAT_SENTINEL, FLAG_HEARTBEAT_SENTINEL]);
    }

    #[test]
    fn idempotent_and_shrinks_50ms_rows() {
        // A moving 50 ms series for 10 min: 4 rows per stored row.
        let src: Vec<IndexRecord> = (0..12_000).map(|k| rec(DAY + 50 * k + 2, 100.0 + k as f64, 0)).collect();
        let once = ds(&src);
        assert_eq!(once.len(), 3_001, "instants 0..=600 000");
        assert_eq!(bytes(&once), bytes(&ds(&once)));
        // A native 200 ms shard (rows on the instants) is left as is.
        let native: Vec<IndexRecord> = (0..100).map(|k| rec(DAY + 200 * k + 4, k as f64, 0)).collect();
        assert_eq!(bytes(&ds(&native)), bytes(&native));
    }

    /// An older writer's rows sit at its boot phase (here +150 ms): the window
    /// rule would move each by 50 ms. The cadence check copies them instead,
    /// and so does a day outside the era.
    #[test]
    fn a_native_cadence_shard_is_never_restamped() {
        let legacy: Vec<IndexRecord> = (0..300).map(|k| rec(DAY + 200 * k + 150, k as f64, 0)).collect();
        assert_ne!(bytes(&ds(&legacy)), bytes(&legacy), "the bare rule would shift it");
        let (rows, native) = classify(&legacy, &[], (i64::MIN, i64::MAX), 200);
        assert!(native && rows.iter().all(|r| !r.1));
        assert_eq!(bytes(&downsample(&rows, C).unwrap()), bytes(&legacy));
        // A 100 ms legacy day (median 100 < 200) before the era: copied.
        let l100: Vec<IndexRecord> = (0..300).map(|k| rec(DAY + 100 * k + 70, k as f64, 0)).collect();
        let (rows, native) = classify(&l100, &[], (DAY + MS_PER_DAY, i64::MAX), 200);
        assert!(!native && rows.iter().all(|r| !r.1));
        let out = downsample(&rows, C).unwrap();
        verify(&rows, &out, C).unwrap();
        assert_eq!(bytes(&out), bytes(&l100));
    }

    /// The cadence switch mid-day: old 200 ms rows copied, 50 ms rows after
    /// `era_start` rewritten; at `era_end` the last fast row keeps its own ts
    /// rather than take an instant past the first copied row.
    #[test]
    fn era_bounds_copy_the_outside_and_rewrite_the_inside() {
        let mut src: Vec<IndexRecord> = (0..10).map(|k| rec(DAY + 200 * k + 130, k as f64, 0)).collect();
        let start = DAY + 2_000;
        src.extend((0..40).map(|k| rec(start + 50 * k + 2, 100.0 + k as f64, 0)));
        let end = start + 2_000; // storing writer from here: rows at kS + 10
        src.extend((0..5).map(|k| rec(end + 200 * k + 10, 300.0 + k as f64, 0)));
        let (rows, native) = classify(&src, &[], (start, end), 200);
        assert!(!native);
        let out = downsample(&rows, C).unwrap();
        verify(&rows, &out, C).unwrap();
        let got = ts_bid(&out);
        assert_eq!(&got[..10], &ts_bid(&src[..10]), "pre-era rows as they were");
        assert_eq!(&got[got.len() - 5..], &ts_bid(&src[src.len() - 5..]), "post-era rows as they were");
        let mid: Vec<i64> = got[10..got.len() - 5].iter().map(|x| x.0).collect();
        assert!(mid.iter().all(|ts| ts % 200 < 50), "rewritten rows on the grid: {mid:?}");
        // A fast row whose instant would reach the first copied row keeps its ts.
        let edge = [rec(DAY + 2, 1.0, 0), rec(DAY + 180, 2.0, 0), rec(DAY + 190, 3.0, 0)];
        let rows = vec![(edge[0], true), (edge[1], true), (edge[2], false)];
        let out = downsample(&rows, C).unwrap();
        verify(&rows, &out, C).unwrap();
        assert_eq!(ts_bid(&out), vec![(2, 1.0), (180, 2.0), (190, 3.0)]);
    }

    /// A restart hole: composite rows strictly inside the gap and the hole
    /// window are spliced, flagged, put on the grid and gated; rows outside
    /// either are not.
    #[test]
    fn splice_fills_only_the_named_hole() {
        let mut live: Vec<IndexRecord> = (0..20).map(|k| rec(DAY + 50 * k + 2, 1.0 + k as f64, 0)).collect();
        let resume = DAY + 10_002;
        live.extend((0..20).map(|k| rec(resume + 50 * k, 50.0 + k as f64, 0)));
        // merge-idx composite on its own 200 ms grid anchored at +37 ms.
        let comp: Vec<IndexRecord> = (0..60).map(|k| rec(DAY + 200 * k + 38, 500.0 + (k / 3) as f64, 0)).collect();
        let spliced = splice_rows(&live, &comp, DAY, &[(DAY + 1_000, DAY + 9_000)], 1_000);
        assert!(!spliced.is_empty());
        assert!(spliced.iter().all(|r| {
            let ts = r.shard_ts_ms();
            ts >= DAY + 1_000 && ts < DAY + 9_000 && r.index.flags & FLAG_HISTORICAL_BACKFILL != 0
        }));
        assert!(splice_rows(&live, &comp, DAY, &[(DAY, DAY + 900)], 1_000).is_empty(), "no gap there");
        let (rows, _) = classify(&live, &spliced, (i64::MIN, i64::MAX), 200);
        let out = downsample(&rows, C).unwrap();
        verify(&rows, &out, C).unwrap();
        let filled: Vec<&IndexRecord> = out.iter().filter(|r| r.index.flags & FLAG_HISTORICAL_BACKFILL != 0).collect();
        assert!(!filled.is_empty());
        assert!(filled.iter().all(|r| r.shard_ts_ms() % 200 < 50), "on the wall-clock grid");
        assert!(filled.len() < spliced.len(), "unchanged composite rows gated away");
    }

    #[test]
    fn verify_catches_a_lost_move_and_bad_input() {
        let src = fast(&[rec(DAY + 2, 1.0, 0), rec(DAY + 52, 2.0, 0)]);
        assert!(verify(&src, &[rec(DAY + 2, 1.0, 0)], C).is_err(), "the move to 2.0 must be stored");
        assert!(verify(&src, &[rec(DAY + 2, 1.0, 0), rec(DAY + 120, 2.0, 0)], C).is_err());
        let copied = vec![(rec(DAY + 2, 1.0, 0), false)];
        assert!(verify(&copied, &[rec(DAY + 2, 1.5, 0)], C).is_err(), "a copied row must stay byte-identical");
        assert!(downsample(&fast(&[rec(DAY + 52, 1.0, 0), rec(DAY + 2, 2.0, 0)]), C).is_err());
        assert!(downsample(&fast(&[rec(DAY + MS_PER_DAY + 2, 1.0, 0)]), C).is_err());
    }

    #[test]
    fn a_tail_past_midnight_is_left_to_the_next_day() {
        let src = [rec(DAY + 2, 1.0, 0), rec(DAY + MS_PER_DAY - 20, 2.0, 0)];
        assert_eq!(ts_bid(&ds(&src)), vec![(2, 1.0)]);
    }

    #[test]
    fn free_space_is_read_and_enforced() {
        let dir = std::env::temp_dir();
        assert!(free_bytes(&dir).unwrap() > 0);
        let a = Args::parse_from(["x", "--input-dir", "/i", "--out-dir", "/o", "--from", "2025-01-01",
            "--to", "2025-01-01", "--era-start", "0", "--min-free-mb", "1000000000"]);
        assert!(ensure_room(&a, &dir.join("missing/below"), 1).is_err(), "a petabyte margin never fits");
    }

    #[test]
    fn instants_and_windows_parse() {
        assert_eq!(parse_instant("1764288000000"), Ok(DAY));
        assert_eq!(parse_instant("2025-11-28T00:00:00Z"), Ok(DAY));
        assert_eq!(parse_window("2025-11-28T00:00:00Z..1764288001000"), Ok((DAY, DAY + 1_000)));
        assert!(parse_window("1..1").is_err());
    }
}
