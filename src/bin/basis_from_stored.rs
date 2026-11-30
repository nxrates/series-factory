//! `basis-from-stored` — hole candidates from the stored wrapper/BTC series.
//!
//! For each wrapper gap longer than `--gap-ms`, take the last stored wrapper
//! record before the hole and the first after, measure the basis at both edges
//! against the stored BTC series (each a `--edge-age-ms`, default 5 s, as-of
//! match), linearly interpolate the basis across the hole, and emit
//! `candidate(t) = stored_BTC(t) x (1 + basis(t))` on the BTC records inside
//! the hole, downsampled to `>= 200 ms`. If BTC also has a hole there, the span
//! is skipped and counted.
//!
//! `--holdout` is the quality proof: hold out 2-minute windows on non-hole
//! stretches of the same days, predict them with the same interpolation, and
//! report per-day errors in bp against the stored wrapper.
//!
//! Records carry `FLAG_HISTORICAL_BACKFILL | FLAG_NO_BOOK`; no free Index flag
//! bit exists, so none is invented.
use anyhow::{bail, Context, Result};
use chrono::NaiveDate;
use clap::Parser;
use mitch::common::message_type;
use mitch::header::MitchHeader;
use mitch::index::Index;
use mitch::timestamp::from_epoch_ms;
use nxr_sdk::ipc::record::IndexRecord;
use nxr_sdk::shard::{
    read_shard_aligned, ts_ms_to_utc_date, write_shard_atomic, ShardRecord,
    FLAG_HISTORICAL_BACKFILL, FLAG_NO_BOOK,
};
use series_factory::basis::{compose, err_bp, interp_basis};
use series_factory::idx_splice::{MAX_PER_SEC, MIN_GAP_MS, MIN_STEP_MS};
use std::path::PathBuf;

#[derive(Parser, Debug)]
#[command(about = "Interpolate stored wrapper/BTC basis into hole candidates.")]
struct Args {
    /// Stored wrapper day shard (WBTC-USD or CBBTC-USD).
    #[arg(long)]
    wrapper_shard: PathBuf,
    /// Stored BTC-USD day shard for the same UTC day.
    #[arg(long)]
    btc_shard: PathBuf,
    /// Candidate output shard (required unless --holdout).
    #[arg(long)]
    out: Option<PathBuf>,
    /// Only gaps strictly longer than this (ms; hard floor 60 s).
    #[arg(long, default_value_t = MIN_GAP_MS)]
    gap_ms: i64,
    /// Minimum spacing between candidates (ms; hard floor 200).
    #[arg(long, default_value_t = MIN_STEP_MS)]
    min_step_ms: i64,
    /// Max candidates in any rolling second (hard cap 5).
    #[arg(long, default_value_t = MAX_PER_SEC)]
    max_per_sec: u32,
    /// A stored BTC record this old at an edge is not a match.
    #[arg(long, default_value_t = 5_000)]
    edge_age_ms: i64,
    /// Hold-out quality report; writes nothing.
    #[arg(long)]
    holdout: bool,
    /// Hold-out window length.
    #[arg(long, default_value_t = 120_000)]
    holdout_window_ms: i64,
    /// Hold-out window stride.
    #[arg(long, default_value_t = 300_000)]
    holdout_stride_ms: i64,
    #[arg(long)]
    force: bool,
}

struct Rec {
    ts: i64,
    mid: f64,
    ticker: u64,
}

fn load(path: &PathBuf) -> Result<Vec<Rec>> {
    let v: Vec<IndexRecord> = read_shard_aligned(path)
        .with_context(|| format!("read {}", path.display()))?;
    let mut out = Vec::with_capacity(v.len());
    for r in &v {
        let mid = (r.index.bid + r.index.ask) / 2.0;
        if !(mid.is_finite() && mid > 0.0) {
            continue;
        }
        out.push(Rec {
            ts: r.shard_ts_ms(),
            mid,
            ticker: r.index.ticker,
        });
    }
    out.sort_by_key(|r| r.ts);
    Ok(out)
}

fn validate(wrapper: &[Rec], btc: &[Rec]) -> Result<(u64, NaiveDate)> {
    let Some(w) = wrapper.first() else {
        bail!("wrapper shard is empty");
    };
    let ticker = w.ticker;
    let day = ts_ms_to_utc_date(w.ts);
    for r in wrapper {
        if r.ticker != ticker {
            bail!("wrapper shard mixes tickers");
        }
        if ts_ms_to_utc_date(r.ts) != day {
            bail!("wrapper shard straddles UTC days");
        }
    }
    for r in btc {
        if ts_ms_to_utc_date(r.ts) != day {
            bail!("BTC shard is not on the wrapper's day {day}");
        }
    }
    for w in wrapper.windows(2) {
        if w[1].ts <= w[0].ts {
            bail!("wrapper timestamps are not strictly increasing");
        }
    }
    Ok((ticker, day))
}

/// Last record at or before `ts`, within `max_age`.
fn as_of(recs: &[Rec], ts: i64, max_age: i64) -> Option<&Rec> {
    let i = recs.partition_point(|r| r.ts <= ts);
    if i == 0 {
        return None;
    }
    let r = &recs[i - 1];
    (ts - r.ts <= max_age).then_some(r)
}

/// Basis at both edges of `(a, b)`, or None when either BTC match is missing.
fn edge_basis(btc: &[Rec], a: &Rec, b: &Rec, edge_age: i64) -> Option<(f64, f64, f64, f64)> {
    let ba = as_of(btc, a.ts, edge_age)?;
    let bb = as_of(btc, b.ts, edge_age)?;
    Some((
        a.mid / ba.mid - 1.0,
        b.mid / bb.mid - 1.0,
        ba.mid,
        bb.mid,
    ))
}

fn pct(v: &[f64], p: f64) -> f64 {
    if v.is_empty() {
        return f64::NAN;
    }
    v[((v.len() as f64 - 1.0) * p).round() as usize]
}

fn main() -> Result<()> {
    nxr_sdk::logging::init("info");
    let a = Args::parse();
    if a.gap_ms < MIN_GAP_MS {
        bail!("--gap-ms {} < hard minimum {MIN_GAP_MS}", a.gap_ms);
    }
    if a.min_step_ms < MIN_STEP_MS {
        bail!("--min-step-ms {} < hard minimum {MIN_STEP_MS}", a.min_step_ms);
    }
    if a.max_per_sec == 0 || a.max_per_sec > MAX_PER_SEC {
        bail!("--max-per-sec outside 1..={MAX_PER_SEC}");
    }
    let wrapper = load(&a.wrapper_shard)?;
    let btc = load(&a.btc_shard)?;
    let (ticker, day) = validate(&wrapper, &btc)?;

    if a.holdout {
        return holdout(&a, &wrapper, &btc);
    }

    let out_path = a
        .out
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("--out is required unless --holdout"))?;
    if out_path.exists() && !a.force {
        bail!("{} exists (--force to replace)", out_path.display());
    }

    let mut recs: Vec<IndexRecord> = vec![];
    let mut gaps = 0usize;
    let mut filled = 0usize;
    let mut skipped_btc = 0usize;
    let mut skipped_edge = 0usize;
    for w in wrapper.windows(2) {
        let (a_rec, b_rec) = (&w[0], &w[1]);
        if b_rec.ts - a_rec.ts <= a.gap_ms {
            continue;
        }
        gaps += 1;
        let Some((b0, b1, _, _)) = edge_basis(&btc, a_rec, b_rec, a.edge_age_ms) else {
            skipped_edge += 1;
            continue;
        };
        let inside: Vec<&Rec> = btc
            .iter()
            .filter(|r| r.ts > a_rec.ts && r.ts < b_rec.ts)
            .collect();
        if inside.is_empty() {
            skipped_btc += 1;
            continue;
        }
        let mut last = a_rec.ts;
        let mut n = 0usize;
        let mut window: std::collections::VecDeque<i64> = Default::default();
        for r in inside {
            if b_rec.ts - r.ts < a.min_step_ms || r.ts - last < a.min_step_ms {
                continue;
            }
            while window.front().is_some_and(|&t| t <= r.ts - 1_000) {
                window.pop_front();
            }
            if window.len() >= a.max_per_sec as usize {
                continue;
            }
            let Some(basis) = interp_basis(b0, b1, a_rec.ts, b_rec.ts, r.ts) else {
                continue;
            };
            let Ok(mid) = compose(r.mid, basis) else {
                continue;
            };
            let h = MitchHeader::new(message_type::INDEX, 0, from_epoch_ms(r.ts), 1);
            recs.push(IndexRecord::new(
                h,
                Index {
                    ticker,
                    bid: mid,
                    ask: mid,
                    vbid: 0,
                    vask: 0,
                    ci: 0,
                    tick_count: 0,
                    confidence: 0,
                    accepted: 1,
                    rejected: 0,
                    flags: FLAG_HISTORICAL_BACKFILL | FLAG_NO_BOOK,
                },
            ));
            window.push_back(r.ts);
            last = r.ts;
            n += 1;
        }
        if n > 0 {
            filled += 1;
        }
    }
    if recs.is_empty() {
        println!(
            "day={day} ticker={ticker} gaps={gaps} spans_filled=0 candidates=0 skipped_btc_hole={skipped_btc} skipped_edge_no_btc={skipped_edge}"
        );
        println!("no candidates: no shard written");
        return Ok(());
    }
    let bytes: Vec<u8> = recs
        .iter()
        .flat_map(|r| bytemuck::bytes_of(r).to_vec())
        .collect();
    write_shard_atomic(out_path, &bytes)?;
    println!(
        "day={day} ticker={ticker} gaps={gaps} spans_filled={filled} candidates={} skipped_btc_hole={skipped_btc} skipped_edge_no_btc={skipped_edge}",
        recs.len()
    );
    if skipped_btc > 0 || skipped_edge > 0 {
        println!(
            "warning: {skipped_btc} gaps skipped because BTC has a hole there; {skipped_edge} skipped for no BTC edge match within {} ms",
            a.edge_age_ms
        );
    }
    Ok(())
}

fn holdout(a: &Args, wrapper: &[Rec], btc: &[Rec]) -> Result<()> {
    let d = ts_ms_to_utc_date(wrapper[0].ts);
    let ds = nxr_sdk::shard::day_start_ms(d);
    let de = ds + nxr_sdk::shard::MS_PER_DAY;
    let mut errs: Vec<f64> = vec![];
    let mut windows = 0usize;
    let mut skipped_hole = 0usize;
    let mut skipped_btc = 0usize;
    let mut t = ds;
    while t + a.holdout_window_ms < de {
        let (s, e) = (t, t + a.holdout_window_ms);
        // Skip hold-outs that touch an eligible hole or an internal gap > 5 s.
        let touches_hole = wrapper
            .windows(2)
            .any(|w| w[1].ts - w[0].ts > a.gap_ms && w[0].ts < e && w[1].ts > s);
        let internal_gap = wrapper
            .windows(2)
            .any(|w| w[1].ts - w[0].ts > 5_000 && w[0].ts < e && w[1].ts > s);
        if touches_hole || internal_gap {
            skipped_hole += 1;
            t += a.holdout_stride_ms;
            continue;
        }
        // Edges just outside the window.
        let a_rec = wrapper.iter().rev().find(|r| r.ts < s);
        let b_rec = wrapper.iter().find(|r| r.ts > e);
        let (Some(a_rec), Some(b_rec)) = (a_rec, b_rec) else {
            t += a.holdout_stride_ms;
            continue;
        };
        let Some((b0, b1, _, _)) = edge_basis(&btc, a_rec, b_rec, a.edge_age_ms) else {
            skipped_btc += 1;
            t += a.holdout_stride_ms;
            continue;
        };
        let mut n = 0usize;
        for r in wrapper.iter().filter(|r| r.ts >= s && r.ts <= e) {
            let Some(btc_r) = as_of(btc, r.ts, a.edge_age_ms) else {
                continue;
            };
            let Some(basis) = interp_basis(b0, b1, a_rec.ts, b_rec.ts, r.ts) else {
                continue;
            };
            let Ok(pred) = compose(btc_r.mid, basis) else {
                continue;
            };
            if let Some(e) = err_bp(pred, r.mid) {
                errs.push(e);
                n += 1;
            }
        }
        if n > 0 {
            windows += 1;
        }
        t += a.holdout_stride_ms;
    }
    errs.sort_by(|x, y| x.partial_cmp(y).unwrap());
    if errs.is_empty() {
        bail!("no hold-out samples");
    }
    let abs: Vec<f64> = errs.iter().map(|e| e.abs()).collect();
    let mut abs_sorted = abs.clone();
    abs_sorted.sort_by(|x, y| x.partial_cmp(y).unwrap());
    let mean_abs = abs.iter().sum::<f64>() / abs.len() as f64;
    println!(
        "holdout day={d} windows={windows} skipped_hole={skipped_hole} skipped_btc={skipped_btc} samples={} window_ms={} p50_bp={:.3} p90_bp={:.3} p99_bp={:.3} max_abs_bp={:.3} mean_abs_bp={:.3} p50_abs_bp={:.3} p99_abs_bp={:.3}",
        errs.len(),
        a.holdout_window_ms,
        pct(&errs, 0.5),
        pct(&errs, 0.9),
        pct(&errs, 0.99),
        abs_sorted.last().copied().unwrap_or(f64::NAN),
        mean_abs,
        pct(&abs_sorted, 0.5),
        pct(&abs_sorted, 0.99),
    );
    Ok(())
}
