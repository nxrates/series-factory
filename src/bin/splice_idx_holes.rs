//! `splice-idx-holes` — insert candidate records only inside long gaps.
//!
//! ```text
//! splice-idx-holes --shard 2026-11-20.idx --candidates cand.idx \
//!     --out out.idx --gap-ms 1000 [--dry-run]
//! ```
//!
//! Existing records are copied verbatim; the output is byte-identical outside
//! the inserted spans. Refuses an unsorted/unaligned shard. Writes nothing to
//! the input path and refuses `--out` equal to `--shard`.
use anyhow::{bail, Context, Result};
use clap::Parser;
use series_factory::idx_splice::{splice, SpliceParams};
use std::path::{Path, PathBuf};

#[derive(Parser, Debug)]
#[command(about = "Insert candidate .idx records only inside gaps longer than --gap-ms.")]
struct Args {
    /// Existing day shard (read-only).
    #[arg(long)]
    shard: PathBuf,
    /// Candidate records, same 56-byte IndexRecord layout.
    #[arg(long)]
    candidates: PathBuf,
    /// Output shard (required unless --dry-run).
    #[arg(long)]
    out: Option<PathBuf>,
    /// Only gaps strictly longer than this (ms) may be filled.
    #[arg(long, default_value_t = 1_000)]
    gap_ms: i64,
    /// Minimum spacing between inserted records (ms).
    #[arg(long, default_value_t = 200)]
    min_step_ms: i64,
    /// Maximum inserted records in any rolling second.
    #[arg(long, default_value_t = 5)]
    max_per_sec: u32,
    /// Print the per-day diff; write nothing.
    #[arg(long)]
    dry_run: bool,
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
        .unwrap_or_else(|| "unknown".into());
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
    if same_file(&a.shard, out_path) {
        bail!("--out must differ from --shard");
    }
    if d.inserted == 0 {
        println!("no eligible gap: no-op, nothing written");
        return Ok(());
    }
    nxr_sdk::shard::write_shard_atomic(out_path, &out)
        .with_context(|| format!("write {}", out_path.display()))?;
    println!(
        "wrote {} ({} bytes, {} inserted)",
        out_path.display(),
        out.len(),
        d.inserted
    );
    Ok(())
}

fn same_file(a: &Path, b: &Path) -> bool {
    match (a.canonicalize(), b.canonicalize()) {
        (Ok(a), Ok(b)) => a == b,
        _ => a == b,
    }
}
