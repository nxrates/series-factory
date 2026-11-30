//! Hole-only splice for `.idx` day shards.
//!
//! Inserts candidate [`IndexRecord`]s **only** where a day shard has a gap
//! longer than a threshold between two existing records. Existing records are
//! copied byte for byte, in order, so the output is identical to the input
//! outside the inserted spans. Nothing is removed, re-timestamped or rewritten.
//!
//! Inserted rows are downsampled to a bounded cadence: at least `min_step_ms`
//! between inserted rows (200 ms = 5 rec/s by default) and at most
//! `max_per_sec` rows in any rolling second. Timestamps stay strictly
//! monotonic because every insertion is strictly between its two bracketing
//! existing records.
//!
//! [`FLAG_ONCHAIN_BASIS`] tags each inserted row as an on-chain-basis backfill
//! (INDEX flag bit 2; reserved in the Index flag space, distinct from the
//! Bar-space synthetic-brick bit — `Index.flags` is never copied into
//! `Bar.flags`). [`FLAG_HISTORICAL_BACKFILL`] and [`FLAG_NO_BOOK`] are set too:
//! the record was not produced live and no real order book backs its bid/ask.
use anyhow::{bail, Result};
use mitch::common::message_type;
use mitch::header::MitchHeader;
use mitch::timestamp::from_epoch_ms;
use nxr_sdk::ipc::record::IndexRecord;
use nxr_sdk::shard::{
    ts_ms_to_utc_date, ShardRecord, FLAG_HISTORICAL_BACKFILL, FLAG_NO_BOOK,
};

pub const RECORD_BYTES: usize = 56;

/// `Index.flags` bit 2: this row is an on-chain-basis backfill (a wrapper
/// basis read from pool swaps over the stored underlying series). Free in the
/// Index flag space; Bar-space bit 2 is `FLAG_RENKO_SYNTHETIC_BRICK` and bar
/// builders never copy index flags.
pub const FLAG_ONCHAIN_BASIS: u8 = 0b0000_0100;

#[derive(Debug, Clone, Copy)]
pub struct SpliceParams {
    /// Only gaps strictly longer than this (milliseconds) may be filled.
    pub gap_ms: i64,
    /// Minimum spacing between inserted rows (milliseconds).
    pub min_step_ms: i64,
    /// Maximum inserted rows in any rolling second.
    pub max_per_sec: u32,
}

impl Default for SpliceParams {
    fn default() -> Self {
        Self {
            gap_ms: 1_000,
            min_step_ms: 200,
            max_per_sec: 5,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct GapSpan {
    /// Existing record immediately before the gap (epoch ms).
    pub from_ms: i64,
    /// Existing record immediately after the gap (epoch ms).
    pub to_ms: i64,
    pub inserted: usize,
}

#[derive(Debug, Clone, Default)]
pub struct SpliceDiff {
    pub existing: usize,
    pub candidates: usize,
    /// Gaps strictly longer than `gap_ms`.
    pub gaps: usize,
    /// Gaps that received at least one record.
    pub spans_filled: usize,
    pub inserted: usize,
    /// Candidates outside every eligible gap (or with a non-monotonic ts).
    pub dropped_outside: usize,
    /// Candidates inside a gap but rejected by the cadence caps.
    pub dropped_cadence: usize,
    pub spans: Vec<GapSpan>,
}

impl SpliceDiff {
    pub fn day(&self) -> Option<chrono::NaiveDate> {
        self.spans.first().map(|s| ts_ms_to_utc_date(s.from_ms))
    }
}

fn recs(bytes: &[u8]) -> Result<Vec<IndexRecord>> {
    if bytes.len() % RECORD_BYTES != 0 {
        bail!(
            "unaligned record stream: {} bytes is not a multiple of {RECORD_BYTES}",
            bytes.len()
        );
    }
    Ok(bytes
        .chunks_exact(RECORD_BYTES)
        .map(bytemuck::pod_read_unaligned::<IndexRecord>)
        .collect())
}

fn rec_ts(r: &IndexRecord) -> i64 {
    r.shard_ts_ms()
}

fn tagged(mut r: IndexRecord) -> IndexRecord {
    r.index.flags |= FLAG_HISTORICAL_BACKFILL | FLAG_NO_BOOK | FLAG_ONCHAIN_BASIS;
    let mts = from_epoch_ms(rec_ts(&r));
    let mut h = MitchHeader::new(
        message_type::INDEX,
        r.header.provider_id(),
        mts,
        r.header.count.max(1),
    );
    h.set_sequence(0);
    r.header = h;
    r
}

/// Splice candidates into `existing`. Returns the output bytes and a diff.
///
/// `existing` must be a whole number of records in strictly increasing ts
/// order; otherwise this refuses (sorting would rewrite bytes outside a hole).
/// A shard with no eligible gap is a byte-identical no-op.
pub fn splice(
    existing: &[u8],
    candidates: &[u8],
    params: SpliceParams,
) -> Result<(Vec<u8>, SpliceDiff)> {
    if params.gap_ms < 0 || params.min_step_ms <= 0 || params.max_per_sec == 0 {
        bail!("invalid splice params: {params:?}");
    }
    let ex = recs(existing)?;
    let mut cand = recs(candidates)?;
    let mut diff = SpliceDiff {
        existing: ex.len(),
        candidates: cand.len(),
        ..Default::default()
    };
    if ex.is_empty() {
        return Ok((existing.to_vec(), diff));
    }
    for w in ex.windows(2) {
        if rec_ts(&w[1]) <= rec_ts(&w[0]) {
            bail!(
                "shard timestamps are not strictly increasing ({} then {}); refusing to splice",
                rec_ts(&w[0]),
                rec_ts(&w[1])
            );
        }
    }
    cand.sort_by_key(rec_ts);
    let cand_ts: Vec<i64> = cand.iter().map(rec_ts).collect();

    let mut out: Vec<u8> = Vec::with_capacity(existing.len() + cand.len() * RECORD_BYTES);
    for i in 0..ex.len() {
        // Existing bytes verbatim: identity outside inserted spans.
        out.extend_from_slice(&existing[i * RECORD_BYTES..(i + 1) * RECORD_BYTES]);
        let Some(next) = ex.get(i + 1) else { continue };
        let a = rec_ts(&ex[i]);
        let b = rec_ts(next);
        if b.saturating_sub(a) <= params.gap_ms {
            continue;
        }
        diff.gaps += 1;
        let lo = cand_ts.partition_point(|&t| t <= a);
        let hi = cand_ts.partition_point(|&t| t < b);
        let mut span = GapSpan {
            from_ms: a,
            to_ms: b,
            inserted: 0,
        };
        let mut last: Option<i64> = None;
        let mut window: std::collections::VecDeque<i64> = Default::default();
        for c in &cand[lo..hi] {
            let t = rec_ts(c);
            if let Some(l) = last {
                if t - l < params.min_step_ms {
                    diff.dropped_cadence += 1;
                    continue;
                }
            }
            while window.front().is_some_and(|&w| w <= t - 1_000) {
                window.pop_front();
            }
            if window.len() >= params.max_per_sec as usize {
                diff.dropped_cadence += 1;
                continue;
            }
            out.extend_from_slice(bytemuck::bytes_of(&tagged(*c)));
            window.push_back(t);
            last = Some(t);
            span.inserted += 1;
            diff.inserted += 1;
        }
        if span.inserted > 0 {
            diff.spans_filled += 1;
            diff.spans.push(span);
        } else {
            diff.dropped_outside += hi - lo;
        }
    }
    // Candidates that landed in no eligible gap at all.
    let in_gap: usize = ex
        .windows(2)
        .filter(|w| rec_ts(&w[1]) - rec_ts(&w[0]) > params.gap_ms)
        .map(|w| {
            let (a, b) = (rec_ts(&w[0]), rec_ts(&w[1]));
            let lo = cand_ts.partition_point(|&t| t <= a);
            let hi = cand_ts.partition_point(|&t| t < b);
            hi - lo
        })
        .sum();
    diff.dropped_outside = cand.len().saturating_sub(in_gap);
    Ok((out, diff))
}

#[cfg(test)]
mod tests {
    use super::*;
    use mitch::index::Index;
    use mitch::timestamp::from_epoch_ms;

    const BASE_MS: i64 = 1_800_000_000_000;

    fn rec(ts: i64, mid: f64) -> IndexRecord {
        let h = MitchHeader::new(
            message_type::INDEX,
            0,
            from_epoch_ms(ts),
            1,
        );
        IndexRecord::new(
            h,
            Index {
                ticker: 42,
                bid: mid,
                ask: mid,
                vbid: 0,
                vask: 0,
                ci: 0,
                tick_count: 0,
                confidence: 0,
                accepted: 1,
                rejected: 0,
                flags: 0,
            },
        )
    }

    fn bytes(recs: &[IndexRecord]) -> Vec<u8> {
        recs.iter().flat_map(|r| bytemuck::bytes_of(r).to_vec()).collect()
    }

    fn day_with_hole() -> (Vec<u8>, Vec<u8>) {
        let mut ex = vec![];
        let mut t = BASE_MS;
        for _ in 0..10 {
            ex.push(rec(t, 100.0));
            t += 200;
        }
        // 10 s hole
        let hole_start = t;
        t += 10_000;
        for _ in 0..10 {
            ex.push(rec(t, 101.0));
            t += 200;
        }
        // candidates every 200 ms across the hole, plus outside it
        let mut cand = vec![];
        let mut c = hole_start;
        while c < hole_start + 10_000 {
            cand.push(rec(c, 100.5));
            c += 200;
        }
        cand.push(rec(hole_start + 10_500, 999.0)); // in second gap? no next record within threshold
        (bytes(&ex), bytes(&cand))
    }

    #[test]
    fn inserts_only_inside_the_hole_and_preserves_every_byte_outside() {
        let (ex, cand) = day_with_hole();
        let (out, d) = splice(&ex, &cand, SpliceParams::default()).unwrap();
        assert_eq!(d.gaps, 1);
        assert_eq!(d.spans_filled, 1);
        assert_eq!(d.inserted, d.spans[0].inserted);
        assert!(d.inserted >= 45 && d.inserted <= 50, "inserted {}", d.inserted);

        // Rebuild the original by removing every tagged (inserted) record.
        let out_recs = recs(&out).unwrap();
        let rebuilt: Vec<u8> = out_recs
            .iter()
            .filter(|r| r.index.flags & FLAG_ONCHAIN_BASIS == 0)
            .flat_map(|r| bytemuck::bytes_of(r).to_vec())
            .collect();
        assert_eq!(rebuilt, ex, "existing records must be byte-identical");
        assert_eq!(out.len(), ex.len() + d.inserted * RECORD_BYTES);
    }

    #[test]
    fn inserted_cadence_is_bounded_and_ts_monotonic() {
        let (ex, cand) = day_with_hole();
        let (out, _) = splice(&ex, &cand, SpliceParams::default()).unwrap();
        let ts: Vec<i64> = recs(&out).unwrap().iter().map(rec_ts).collect();
        for w in ts.windows(2) {
            assert!(w[1] > w[0], "not strictly monotonic: {} {}", w[0], w[1]);
        }
        let inserted: Vec<i64> = recs(&out)
            .unwrap()
            .iter()
            .filter(|r| r.index.flags & FLAG_ONCHAIN_BASIS != 0)
            .map(rec_ts)
            .collect();
        for w in inserted.windows(2) {
            assert!(w[1] - w[0] >= 200, "cadence under 200 ms: {}", w[1] - w[0]);
        }
        for i in 0..inserted.len() {
            let n = inserted[i..].iter().filter(|&&t| t - inserted[i] < 1_000).count();
            assert!(n <= 5, "{n} inserted records in one second");
        }
    }

    #[test]
    fn no_gap_is_a_byte_identical_no_op() {
        let mut ex = vec![];
        let mut t = BASE_MS;
        for _ in 0..20 {
            ex.push(rec(t, 100.0));
            t += 200;
        }
        let ex = bytes(&ex);
        let cand = bytes(&[rec(BASE_MS + 100, 1.0), rec(BASE_MS + 300, 2.0)]);
        let (out, d) = splice(&ex, &cand, SpliceParams::default()).unwrap();
        assert_eq!(d.inserted, 0);
        assert_eq!(d.spans_filled, 0);
        assert_eq!(out, ex);
    }

    #[test]
    fn refuses_unsorted_shard() {
        let ex = bytes(&[rec(BASE_MS + 200, 1.0), rec(BASE_MS, 2.0)]);
        let err = splice(&ex, &[], SpliceParams::default()).unwrap_err();
        assert!(err.to_string().contains("strictly increasing"), "{err}");
    }
}
