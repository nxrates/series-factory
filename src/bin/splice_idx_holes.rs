//! `splice-idx-holes` — insert candidate records only inside gaps longer than 60 s.
//!
//! ```text
//! splice-idx-holes --shard 2026-11-20.idx --candidates cand.idx \
//!     --out out.idx --update-manifest [--dry-run]
//! ```
//!
//! Existing records are copied verbatim; the output is byte-identical outside
//! the inserted spans. Hard invariants (`>= 200 ms`, `<= 5 rec/s`, `gap > 60 s`)
//! are enforced in [`series_factory::idx_splice`], not just defaulted. Candidate
//! ticker/day must match the shard. Writing requires `--update-manifest`: the
//! day's `manifest.json` entry (size/sha) is refreshed so `backfill_all` does
//! not treat the grown shard as todo and regenerate over the fill.
use anyhow::{bail, Context, Result};
use chrono::NaiveDate;
use clap::Parser;
use series_factory::idx_splice::{splice, SpliceParams, MAX_PER_SEC, MIN_GAP_MS, MIN_STEP_MS};
use series_factory::sharding::{
    manifest_path, read_manifest, shard_entry_for_idx, write_manifest, Manifest,
};
use std::path::{Path, PathBuf};

#[derive(Parser, Debug)]
#[command(about = "Insert candidate .idx records only inside gaps longer than 60 s.")]
struct Args {
    /// Existing day shard (read-only).
    #[arg(long)]
    shard: PathBuf,
    /// Candidate records, same 56-byte IndexRecord layout, same ticker/day.
    #[arg(long)]
    candidates: PathBuf,
    /// Output shard (required unless --dry-run).
    #[arg(long)]
    out: Option<PathBuf>,
    /// Only gaps strictly longer than this (ms; hard floor 60 s).
    #[arg(long, default_value_t = MIN_GAP_MS)]
    gap_ms: i64,
    /// Minimum spacing between inserted records (ms; hard floor 200).
    #[arg(long, default_value_t = MIN_STEP_MS)]
    min_step_ms: i64,
    /// Maximum inserted records in any rolling second (hard cap 5).
    #[arg(long, default_value_t = MAX_PER_SEC)]
    max_per_sec: u32,
    /// Print the per-day diff; write nothing.
    #[arg(long)]
    dry_run: bool,
    /// Refresh the output directory's manifest.json entry (required to write).
    #[arg(long)]
    update_manifest: bool,
}

fn main() -> Result<()> {
    nxr_sdk::logging::init("info");
    let a = Args::parse();
    let existing =
        std::fs::read(&a.shard).with_context(|| format!("read {}", a.shard.display()))?;
    let cand =
        std::fs::read(&a.candidates).with_context(|| format!("read {}", a.candidates.display()))?;
    let params = SpliceParams {
        gap_ms: a.gap_ms,
        min_step_ms: a.min_step_ms,
        max_per_sec: a.max_per_sec,
    };
    let (out, d) = splice(&existing, &cand, params)?;

    let day = d
        .day()
        .map(|d| d.to_string())
        .unwrap_or_else(|| shard_day(&a.shard).map(|d| d.to_string()).unwrap_or_else(|| "unknown".into()));
    println!(
        "day={day} existing={} candidates={} gaps={} spans_filled={} inserted={} dropped_outside={} dropped_cadence={}",
        d.existing,
        d.candidates,
        d.gaps,
        d.spans_filled,
        d.inserted,
        d.dropped_outside,
        d.dropped_cadence
    );
    for s in &d.spans {
        println!(
            "  span {from}..{to} ({secs}s) inserted={n}",
            from = s.from_ms,
            to = s.to_ms,
            secs = (s.to_ms - s.from_ms) / 1000,
            n = s.inserted
        );
    }

    if a.dry_run {
        println!("dry-run: no file written");
        return Ok(());
    }
    let out_path = a
        .out
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("--out is required unless --dry-run"))?;
    if !a.update_manifest {
        bail!("refusing to write without --update-manifest (manifest.json must record the new size/hash)");
    }
    if same_file(&a.shard, out_path) {
        bail!("--out must differ from --shard");
    }
    if d.inserted == 0 {
        println!("no eligible gap: no-op, nothing written");
        return Ok(());
    }
    nxr_sdk::shard::write_shard_atomic(out_path, &out)
        .with_context(|| format!("write {}", out_path.display()))?;
    update_manifest(out_path)?;
    println!(
        "wrote {} ({} bytes, {} inserted) and refreshed manifest",
        out_path.display(),
        out.len(),
        d.inserted
    );
    Ok(())
}

fn shard_day(p: &Path) -> Option<NaiveDate> {
    let stem = p.file_stem()?.to_str()?;
    NaiveDate::parse_from_str(stem, "%Y-%m-%d").ok()
}

/// Mirror the manifest contract `days_todo` reads: an entry whose `size_bytes`
/// matches the file on disk. `backfill_all` then leaves the spliced day alone.
fn update_manifest(out_path: &Path) -> Result<()> {
    let dir = out_path
        .parent()
        .ok_or_else(|| anyhow::anyhow!("output shard has no parent dir"))?;
    let date = shard_day(out_path)
        .ok_or_else(|| anyhow::anyhow!("output shard name is not YYYY-MM-DD.idx"))?;
    let path = manifest_path(dir);
    let mut m = match read_manifest(&path)? {
        Some(m) => m,
        None => {
            let ticker_id = nxr_sdk::shard::read_shard_aligned::<nxr_sdk::ipc::record::IndexRecord>(
                out_path,
            )?
            .first()
            .map(|r| r.index.ticker)
            .unwrap_or(0);
            Manifest::new(ticker_id.to_string(), ticker_id, "idx")
        }
    };
    m.upsert(shard_entry_for_idx(date, out_path)?);
    write_manifest(&path, &m)?;
    Ok(())
}

fn same_file(a: &Path, b: &Path) -> bool {
    match (a.canonicalize(), b.canonicalize()) {
        (Ok(a), Ok(b)) => a == b,
        _ => a == b,
    }
}
