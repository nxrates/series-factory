//! Offline backfill of `.idx` for on-chain-only assets from HyperSync
//! pool logs, using the live poller's math (`nxr_onchain::{pool, composite}`, params from
//! `config.yml onchain:`), never a copy of it.
//!
//! ```text
//! HYPERSYNC_API_KEY=... onchain-backfill --config config.yml --asset USDAT \
//!     --from 2026-10-01 --to 2026-10-31 --out-root /staging/root [--force] [--dry-run] [--quote-base comma,list]
//! ```
//! Writes `<out-root>/indexes/<id of ASSET/USD>/<YYYY-MM-DD>.idx` + `manifest.json` and a sidecar
//! `<out-root>/onchain-backfill.<ASSET>.json`. `--to` must be before today (UTC). `--out-root` has no
//! default and existing shards/sidecar are refused without `--force`. The target dir is symlink-checked,
//! flock'd (`.writer.lock`) and refused if it holds a shard dated today or later. Never point it at a
//! live data dir; to promote, copy the `*.idx` files only (the manifest here is a staging manifest).
//!
//! Bars from the staged idx (do not reimplement; `s10-from-idx` is the producer):
//! ```text
//! s10-from-idx config.yml USDAT-USD --in-dir <out-root>/indexes/<id> \
//!     --out-dir <out-root>/bars/<id> --to-date <to>
//! ```
//!
//! Deviations from live (all approximations, recorded in the sidecar):
//! * Samples are the pool state after the last event at or before each 1 s grid second, held
//!   (live polls slot0 each second; the state only moves on a swap). A mint/burn with no swap
//!   leaves `liquidity` stale until the next swap.
//! * V3/V4 depth = `cl_band_depth` over +-`depth_band_bps` with the event `liquidity` constant
//!   across the band (empty tick nets); live walks the initialized ticks.
//! * Curve: price from each `TokenExchange` (out/in, un-biased by the configured `fee_bps`; swaps
//!   under 1 unit ignored); live uses get_dy at 1 unit both ways. Depth = 4 x depth floor (live:
//!   0 / 1x / 4x by a probe swap); AddLiquidity/RemoveLiquidity ignored. Token decimals are 6.
//! * A leg whose last swap is older than `--hold-cap-hours` (default 6) is dropped from the composite.
//! * Curve fills used for price are capped at 1% of 4 x the depth floor (larger swaps carry impact).
//! * Venue trust, chain-dark state and block-age gates are not modeled (always trusted/fresh).
//! * SYRUPUSDC: no vault-rate leg and no rate anchor (no free archive RPC): pool composite only,
//!   peg-band gate skipped.
//! * Quote -> USD: each leg's TWAP stays in its pool quote and converts at t by the NXR
//!   `<Q>/USD` `.idx` mid at t (`--bridge-root`, read-only), as live core converts a ticker to
//!   its storage quote: the jump check's reference is that same series at that same instant.
//!   A USDT/USDS bridge is used only if it passes the strict jump check against USDC/USD
//!   over the grid (`K * sigma * sqrt(60 s)`, K = 10, sigma of USDC/USD over the same steps,
//!   as continuity-check): a failing bridge (12-21: USDT/USD -8.7 bp wick 12-17 19:13, USDS/USD
//!   90 jumps 12-15..12-18) excludes its legs (`bridges_rejected`, `legs_excluded`).
//! * `--allow-empty-legs`: a leg with no usable swap in lookback + range is excluded
//!   (`legs_excluded`) instead of failing the asset (DOLA's dead ethereum uniswap-v4 pool).
//! * Heartbeat: a record is emitted on a mid change and at most 5 s apart. Header provider 0
//!   (composite), flags BACKFILL | NO_BOOK | CONF_ACTIVE.
//! * A bridge series holding any BACKFILL-flagged row in the loaded days is refused: a
//!   backfill never converts through another backfill. (Provider 0 alone is not a backfill
//!   mark: the live aggregator also writes provider 0, `AGGREGATOR_PROVIDER_ID`.)
//!
//! `--pool-csv CHAIN:POOL:BASE:QUOTE` (r6, independent level references): no backfill; writes
//! `<out-root>/pool-<CHAIN>-<POOL>.csv` (`ts_ms,price`, base in quote after each v3 `Swap`,
//! `[from - 1 d, to + 1 d)`) for one Uniswap-v3-style pool named on the command line, not in
//! config (token0/token1 checked on-chain against BASE/QUOTE). continuity-check
//! `--level-ref-csv` compares a series' ratio to its bridge with it.

use anyhow::{anyhow, bail, Context, Result};
use chrono::{NaiveDate, Utc};
use clap::Parser;
use mitch::common::message_type;
use mitch::header::MitchHeader;
use mitch::index::Index;
use nxr_onchain::composite::{composite, PoolView};
use nxr_onchain::events::{CURVE_XCH, V3_SWAP, V3_SWAP_PCS, V4_SWAP};
use nxr_onchain::pool::{cl_band_depth, twap, v3_price_sqrtpx96, Sample};
use nxr_onchain::registry::{load_section, PoolDesc, PoolKind, RpcRow};
use nxr_sdk::ipc::record::IndexRecord;
use nxr_sdk::resolve_ticker_id;
use nxr_sdk::shard::{
    day_start_ms, ShardRecord, FLAG_CONF_ACTIVE, FLAG_HEARTBEAT_SENTINEL, FLAG_HISTORICAL_BACKFILL,
    FLAG_NO_BOOK, MS_PER_DAY,
};
use serde_json::{json, Value};
use series_factory::sharding::{
    idx_dir, list_shards, manifest_path, shard_entry_for_idx, shard_path, ts_ms_to_utc_date, write_manifest, Manifest,
};
use sha3::{Digest, Keccak256};
use std::collections::HashMap;
use std::path::{Path, PathBuf};

const Q96: f64 = 79228162514264337593543950336.0;
/// Build identity, stamped by build.rs (`SF_GIT_SHA` build-arg in the image, else git). Read
/// from a file in OUT_DIR, not `option_env!`: an included file is part of every cache key.
const TOOL_COMMIT: &str = include_str!(concat!(env!("OUT_DIR"), "/sf_git_sha"));
const TOOL_DIRTY: &str = include_str!(concat!(env!("OUT_DIR"), "/sf_git_dirty"));
const DEC: u8 = 6;
const LOOKBACK_MS: u64 = 7 * 86_400_000;
/// Owner cap on total HyperSync requests per second (`--hs-rps` must stay at or under it).
const HS_RPS_MAX: f64 = 5.0;
/// Floor for `--hs-rps` (one call per 100 s) so the token gap always fits a Duration.
const HS_RPS_MIN: f64 = 0.01;
/// Wait on a 429 that carries no usable reset header (HyperSync windows are 60 s).
const HS_RESET_FALLBACK_S: u64 = 60;
/// Longest single wait honoured from a reset header.
const HS_RESET_CAP_S: u64 = 300;
/// Random extra wait after a reset so a fleet does not stampede the new window.
const HS_JITTER_MS: u64 = 3_000;
const HEARTBEAT_MS: u64 = 5_000;
const MIN_CURVE_RAW: u128 = 1_000_000;
const MAX_QUOTE_GAP_MS: u64 = 300_000;
/// Bridge gate: continuity-check's default K and step (a USDT/USDS bridge must pass the
/// same strict jump check against USDC/USD the asset itself faces).
const BRIDGE_JUMP_K: f64 = 10.0;
const BRIDGE_STEP_MS: u64 = 60_000;
/// Static sanity band for rate-anchored assets without a peg (SYRUPUSDC, USDC per token).
const RATE_SANITY: (f64, f64) = (1.0, 1.3);
const ASSETS: [&str; 13] = [
    "GHO", "AUSD", "CBBTC", "CRVUSD", "USDTB", "WEETH", "FRXUSD", "WSTETH", "OUSD", "SYRUPUSDC", "MUSD",
    "USDAT", "DOLA",
];
/// `weights.pool_volume_chains` in config.yml: name -> (hypersync_id, pool_manager).
/// Read from config at runtime; this table is only the fallback when a chain row lacks the fields.
const HS_CHAINS: [(&str, u64, &str); 4] = [
    ("ethereum", 1, "0x000000000004444c5dc75cb358380d2e3de08a90"),
    ("base", 8453, "0x498581ff718922c3f8e6a244956af099b2652b2b"),
    ("monad", 143, "0x188d586ddcf52439676ca21a244753fa19f9ea8e"),
    ("arbitrum", 42161, "0x360e68faccca8ca495c1b759fd9eee466db9fb32"),
];
const CURVE_COINS: &str = "0xc6610657";
const DECIMALS_CALL: &str = "0x313ce567";

#[derive(Parser, Debug)]
#[command(about = "Backfill .idx for on-chain-only assets from HyperSync pool logs.")]
struct Args {
    #[arg(long)]
    config: PathBuf,
    #[arg(long)]
    asset: String,
    /// First UTC day, inclusive.
    #[arg(long)]
    from: NaiveDate,
    /// Last UTC day, inclusive; strictly before today (UTC).
    #[arg(long)]
    to: NaiveDate,
    /// Staging root (required; never a live data dir).
    #[arg(long)]
    out_root: PathBuf,
    /// NXR data root (read-only) holding the `<Q>/USD` `.idx` series that convert pool quotes
    /// to USD: the same series continuity-check reads as the jump reference.
    #[arg(long, default_value = "/data")]
    bridge_root: PathBuf,
    /// Replace existing shards.
    #[arg(long)]
    force: bool,
    /// Curve base coin index; default read from the pool (`coins(k)`) over the config RPCs.
    #[arg(long, value_parser = clap::value_parser!(u8).range(0..=1))]
    curve_base_idx: Option<u8>,
    /// Delete existing shards on days with no rows (default keeps them).
    #[arg(long)]
    prune_empty: bool,
    /// Accept a leg dropped by the hold cap for over 25% of the range.
    #[arg(long)]
    allow_sparse: bool,
    /// Exclude a leg with no usable swap in lookback + range (listed in `legs_excluded`)
    /// instead of failing: a dead pool. Default fails (it may be a wrong pool id or topic).
    #[arg(long)]
    allow_empty_legs: bool,
    /// Count rows to be written per day and write nothing (no shards, sidecar or manifest).
    #[arg(long)]
    dry_run: bool,
    /// Print `{"asset","ticker","ticker_id"}` and exit: no network, no staging write
    /// (backfill-manifest-1218.sh resolves the id without a second full dry-run pass).
    #[arg(long)]
    print_ticker_id: bool,
    /// Restrict to pools quoted in one of these bases (e.g. USDC,ETH). Default: all configured quotes.
    #[arg(long, value_delimiter = ',')]
    quote_base: Vec<String>,
    /// Drop a leg from the composite once its last swap is older than this.
    #[arg(long, default_value_t = 6)]
    hold_cap_hours: u64,
    /// HyperSync requests per second, one token bucket shared by every call (0.01 <= rps <= 5).
    #[arg(long, default_value_t = 0.8)]
    hs_rps: f64,
    /// Total time one HyperSync call may spend retrying (429 / 5xx / transport) before failing.
    #[arg(long, default_value_t = 900)]
    hs_max_retry_secs: u64,
    /// Name of the env var holding the HyperSync key (name only; the value is never logged).
    #[arg(long, default_value = "HYPERSYNC_API_KEY")]
    hs_key_env: String,
    /// `CHAIN:POOL:BASE_TOKEN:QUOTE_TOKEN` of one v3 pool: dump its swap prices as CSV and exit
    /// (module doc). `--asset` is then only a label.
    #[arg(long)]
    pool_csv: Option<String>,
}

// ---------- pure helpers ----------

fn validate_range(from: NaiveDate, to: NaiveDate, today: NaiveDate) -> Result<()> {
    if to >= today {
        bail!("--to {to} must be strictly before today {today} (UTC): the live tail is not ours");
    }
    if from > to {
        bail!("--from {from} is after --to {to}");
    }
    Ok(())
}

fn topic0(sig: &str) -> String {
    format!("0x{}", hex::encode(Keccak256::digest(sig.as_bytes())))
}

fn word(d: &[u8], i: usize) -> Option<&[u8]> {
    d.get(32 * i..32 * i + 32)
}

fn u128_at(d: &[u8], i: usize) -> Option<u128> {
    let w = word(d, i)?;
    w[..16]
        .iter()
        .all(|b| *b == 0)
        .then(|| u128::from_be_bytes(w[16..].try_into().unwrap()))
}

/// Canonically sign-extended 128-bit signed word (int24 / int128).
fn i128_at(d: &[u8], i: usize) -> Option<i128> {
    let w = word(d, i)?;
    let v = i128::from_be_bytes(w[16..].try_into().ok()?);
    let fill = if v < 0 { 0xff } else { 0 };
    w[..16].iter().all(|b| *b == fill).then_some(v)
}

/// v4 `Swap` data: (amount0, amount1, sqrtPriceX96, liquidity, tick, fee) -> (sqrt, liquidity, tick).
fn parse_v4_swap(d: &[u8]) -> Option<(u128, u128, i32)> {
    Some((
        u128_at(d, 2)?,
        u128_at(d, 3)?,
        i32::try_from(i128_at(d, 4)?).ok()?,
    ))
}

/// Curve `TokenExchange` data: (sold_id, tokens_sold, bought_id, tokens_bought).
fn parse_curve(d: &[u8]) -> Option<(i128, u128, i128, u128)> {
    Some((
        i128_at(d, 0)?,
        u128_at(d, 1)?,
        i128_at(d, 2)?,
        u128_at(d, 3)?,
    ))
}

/// One pool, as the events need it.
struct PoolCfg {
    id: String,
    kind: PoolKind,
    hooked: bool,
    base_is_t0: bool,
    band: f64,
    floor: f64,
    fee: f64,
    base_idx: i128,
    /// Curve: largest input (raw) whose fill price is used.
    max_sold_raw: u128,
    /// Token decimals (resolved on-chain; zero/none = 6 legacy path). Powers price/depth scaling.
    d_base: u8,
    d_quote: u8,
    /// Pool quote symbol (USDC/ETH/USDT/USDS...), for the bridge in run_grid.
    quote_sym: String,
}

/// (price, depth) of base in quote after a v4 swap: the live `sample` math, constant-L depth.
fn v4_state(p: &PoolCfg, sqrt: u128, liq: u128, tick: i32) -> Option<(f64, f64)> {
    let (d0, d1) = if p.base_is_t0 { (p.d_base, p.d_quote) } else { (p.d_quote, p.d_base) };
    let px = v3_price_sqrtpx96(sqrt, d0, d1, p.base_is_t0)?;
    let depth = cl_band_depth(sqrt as f64 / Q96, tick, liq, &[], p.band, p.base_is_t0)?;
    let depth = depth / 10f64.powi(p.d_quote as i32);
    depth.is_finite().then_some((px, depth))
}

/// V3 Swap data: (amount0, amount1, sqrtPriceX96, liquidity, tick, fee) -> same shape as V4.
fn parse_v3_swap(d: &[u8]) -> Option<(u128, u128, i32)> {
    parse_v4_swap(d)
}

fn curve_state(
    p: &PoolCfg,
    (sid, sold, bid, bought): (i128, u128, i128, u128),
) -> Option<(f64, f64)> {
    let dust = if p.d_base == DEC && p.d_quote == DEC { MIN_CURVE_RAW } else { 0 };
    if sold.min(bought) < dust || sold > p.max_sold_raw {
        return None;
    }
    // Raw amounts -> human amounts via token decimals (base_idx coin is the base token).
    let (db, dq) = (p.d_base as i32, p.d_quote as i32);
    let px = if sid == p.base_idx {
        (bought as f64 / 10f64.powi(dq)) / (sold as f64 / 10f64.powi(db)) / (1.0 - p.fee)
    } else if bid == p.base_idx {
        (sold as f64 / 10f64.powi(dq)) / (bought as f64 / 10f64.powi(db)) * (1.0 - p.fee)
    } else {
        return None;
    };
    px.is_finite().then_some((px, 4.0 * p.floor))
}

#[derive(Debug, Clone, PartialEq)]
struct Log {
    block: u64,
    idx: u64,
    topics: Vec<String>,
    data: Vec<u8>,
}

fn qty(v: &Value) -> Option<u64> {
    match v {
        Value::Number(n) => n.as_u64(),
        Value::String(s) => match s.strip_prefix("0x") {
            Some(h) => u64::from_str_radix(h, 16).ok(),
            None => s.parse().ok(),
        },
        _ => None,
    }
}

/// One HyperSync response -> (logs with block ts in seconds, next_block).
fn parse_response(resp: &Value) -> Result<(Vec<(Log, u64)>, u64)> {
    let mut ts: HashMap<u64, u64> = HashMap::new();
    let mut logs = vec![];
    for page in resp["data"].as_array().into_iter().flatten() {
        for b in page["blocks"].as_array().into_iter().flatten() {
            if let (Some(n), Some(t)) = (qty(&b["number"]), qty(&b["timestamp"])) {
                ts.insert(n, t);
            }
        }
        for l in page["logs"].as_array().into_iter().flatten() {
            let topics: Vec<String> = match l["topics"].as_array() {
                Some(a) => a
                    .iter()
                    .filter_map(|t| t.as_str())
                    .map(str::to_lowercase)
                    .collect(),
                None => (0..4)
                    .filter_map(|i| l[format!("topic{i}")].as_str())
                    .map(str::to_lowercase)
                    .collect(),
            };
            let data = hex::decode(l["data"].as_str().unwrap_or("").trim_start_matches("0x"))?;
            let block =
                qty(&l["block_number"]).ok_or_else(|| anyhow!("log without block_number"))?;
            let idx = qty(&l["log_index"]).ok_or_else(|| anyhow!("log without log_index"))?;
            logs.push((
                Log {
                    block,
                    idx,
                    topics,
                    data,
                },
                block,
            ));
        }
    }
    let next = qty(&resp["next_block"]).ok_or_else(|| anyhow!("no next_block"))?;
    let out = logs
        .into_iter()
        .map(|(l, b)| {
            ts.get(&b)
                .map(|t| (l, *t))
                .ok_or_else(|| anyhow!("no timestamp for block {b}"))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok((out, next))
}

// ---------- grid ----------

struct Params {
    twap_ms: u64,
    max_age_ms: u64,
    max_dev_bps: u32,
    min_depth: f64,
    warmup_ms: u64,
    min_legs: usize,
    /// (peg, band_bps); None = no anchor available.
    peg: Option<(f64, u32)>,
    /// Static band when there is no peg: on the USD mid, or on the wrapper ratio
    /// `mid / bridge[quote]` when `sanity_bridge` names the bridge quote (ETH wrappers).
    sanity: Option<(f64, f64)>,
    sanity_bridge: Option<String>,
    hold_cap_ms: u64,
    /// Quote symbol (upper) -> USD price series. Legs whose quote has no bridge are dropped in the grid.
    bridges: std::collections::BTreeMap<String, Quote>,
}

struct Leg {
    id: String,
    v4: bool,
    hooked: bool,
    /// Pool quote symbol; the grid bridges it to USD via `Quote` series (USDC direct, ETH via ETH-USD, USDT/USDS ~1 via their USD series when fetched, else skipped leg).
    quote_sym: String,
    /// (ts_ms, price, depth), ts-ascending. Price is base in `quote_sym`; depth is in `quote_sym` units.
    ev: Vec<(u64, f64, f64)>,
}

/// Quote -> USD marks (ts_ms, mid), ts-ascending: the NXR `<Q>/USD` `.idx`, one row per second.
#[derive(Clone)]
struct Quote(Vec<(u64, f64)>);

impl Quote {
    #[cfg(test)]
    fn new(bars: Vec<(u64, f64)>, start: u64, end: u64) -> Result<Self> { Self::new_band(bars, start, end, 0.98, 1.02) }
    fn new_band(bars: Vec<(u64, f64)>, start: u64, end: u64, lo: f64, hi: f64) -> Result<Self> {
        let first = bars.first().ok_or_else(|| anyhow!("no bridge rows"))?;
        if first.0 > start {
            bail!("bridge rows start after the grid start");
        }
        if bars.iter().any(|b| !(lo..=hi).contains(&b.1)) {
            bail!("bridge bar outside {lo}..{hi}");
        }
        if bars.windows(2).any(|w| w[1].0 - w[0].0 > MAX_QUOTE_GAP_MS) {
            bail!("bridge row gap over 5 min");
        }
        if bars.last().unwrap().0 + MAX_QUOTE_GAP_MS < end {
            bail!("bridge rows end more than 5 min before the range end");
        }
        Ok(Self(bars))
    }

    fn at(&self, t: u64) -> f64 {
        let i = self.0.partition_point(|b| b.0 <= t);
        self.0[i.saturating_sub(1)].1
    }
}

/// Strict jump check of a quote bridge against USDC/USD over `[start, end]` on the
/// `BRIDGE_STEP_MS` grid: a step whose log return differs from USDC/USD's by more than
/// `BRIDGE_JUMP_K * sigma * sqrt(step)` (sigma = USDC/USD realized daily vol over the same
/// steps) fails. Returns None when it passes, else the report (count, max, first examples).
fn bridge_gate(sym: &str, q: &Quote, usdc: &Quote, start: u64, end: u64) -> Option<Value> {
    let step = BRIDGE_STEP_MS as i64;
    let at = |b: &Quote, t: i64| Some(b.at(t as u64)).filter(|v| *v > 0.0);
    let sigma = series_factory::jump::sigma_daily(|t| at(usdc, t), step, start as i64, end as i64).unwrap_or(0.0);
    let thr = BRIDGE_JUMP_K * sigma * (step as f64 / MS_PER_DAY as f64).sqrt();
    let (mut jumps, mut max_bps, mut ex) = (0usize, 0.0f64, vec![]);
    let mut t = start as i64;
    while t + step <= end as i64 {
        let (a, b) = (t, t + step);
        t = b;
        let (Some(qa), Some(qb), Some(ua), Some(ub)) = (at(q, a), at(q, b), at(usdc, a), at(usdc, b)) else { continue };
        let excess = ((qb / qa).ln() - (ub / ua).ln()).abs();
        max_bps = max_bps.max(excess * 1e4);
        if !(excess <= thr) {
            jumps += 1;
            if ex.len() < 10 {
                ex.push(json!({"from_ms": a, "to_ms": b, "excess_bps": excess * 1e4}));
            }
        }
    }
    (jumps > 0 || !(thr > 0.0)).then(|| json!({
        "bridge": format!("{sym}/USD"), "vs": "USDC/USD", "k": BRIDGE_JUMP_K, "step_ms": step,
        "sigma_daily": sigma, "threshold_bps": thr * 1e4, "jumps_over_k": jumps,
        "max_excess_bps": max_bps, "examples": ex,
    }))
}

/// The live compose loop at a 1 s cadence over `[from_ms - warmup - twap, end_ms)`, emitting
/// from `from_ms`: per-leg TWAP views -> `composite` -> DQ gate (legs, V4 rule, peg band,
/// continuous warmup) -> record on mid change or every `HEARTBEAT_MS`.
fn run_grid(
    legs: &[Leg],
    p: &Params,
    ticker: u64,
    from_ms: u64,
    end_ms: u64,
) -> (Vec<(u64, IndexRecord)>, GridStats) {
    let mut stats = GridStats {
        held_pct: vec![0.0; legs.len()],
        dropped_pct: vec![0.0; legs.len()],
    };
    let (mut held, mut dropped, mut total) = (vec![0u64; legs.len()], vec![0u64; legs.len()], 0u64);
    // Oldest kept-leg event age at the current tick (ms); sentinel gating below.
    let mut kept_max_age_ms: u64;
    let start = from_ms.saturating_sub(p.warmup_ms + p.twap_ms) / 1000 * 1000;
    let mut cur = vec![0usize; legs.len()];
    let mut last: Vec<Option<(f64, f64)>> = vec![None; legs.len()];
    let mut last_ts = vec![0u64; legs.len()];
    let mut samples: Vec<Vec<Sample>> = vec![vec![]; legs.len()];
    let (mut green_since, mut last_mid, mut last_emit): (Option<u64>, Option<f64>, u64) =
        (None, None, 0);
    let mut out = vec![];
    let mut t = start;
    while t < end_ms {
        let mut views = vec![];
        total += u64::from(t >= from_ms);
        for (i, l) in legs.iter().enumerate() {
            while cur[i] < l.ev.len() && l.ev[cur[i]].0 <= t {
                last[i] = Some((l.ev[cur[i]].1, l.ev[cur[i]].2));
                last_ts[i] = l.ev[cur[i]].0;
                cur[i] += 1;
            }
            let Some((price, depth_usd)) = last[i] else {
                continue;
            };
            let age = t - last_ts[i];
            if t >= from_ms {
                held[i] += u64::from(age > p.max_age_ms);
            }
            if age > p.hold_cap_ms {
                dropped[i] += u64::from(t >= from_ms);
                continue;
            }
            // Live math: the TWAP stays in the pool quote and converts at t
            // (`twap * quote_px` in `composite`) by the NXR <Q>/USD mark at t, the
            // same series and instant the jump check reads as its reference. A
            // bridge folded into the TWAP entered a quote move one window late
            // (12-18 08:07: checked +1.07 bp vs reference -1.27 bp on every stable).
            let qpx = p.bridges.get(&l.quote_sym).map(|b| b.at(t)).unwrap_or(f64::NAN);
            if !qpx.is_finite() || qpx <= 0.0 { continue; }
            samples[i].push(Sample { ts_ms: t, price, depth_usd });
            let lo = samples[i].partition_point(|s| s.ts_ms + p.twap_ms + p.max_age_ms < t);
            if let Some((px, d)) = twap(&samples[i][lo..], t.saturating_sub(p.twap_ms), t) {
                views.push(PoolView {
                    id: l.id.clone(),
                    twap: px,
                    depth_usd: d * qpx,
                    age_ms: 0,
                    quote_px: qpx,
                    // One section floor for every leg (no pool-row overrides
                    // here), so no leg is below_section: the old single
                    // min_depth semantics.
                    floor: p.min_depth,
                    section_floor: p.min_depth,
                });
            }
        }
        let c = composite(&views, p.max_age_ms, p.max_dev_bps);
        kept_max_age_ms = match &c {
            Some(c) => {
                // kept legs only: oldest event age among kept
                let mut m = 0u64;
                for (i, l) in legs.iter().enumerate() {
                    if c.kept.contains(&l.id) { m = m.max(t - last_ts[i]); }
                }
                m
            }
            None => u64::MAX,
        };
        let green = c.as_ref().is_some_and(|c| {
            let enough = c.active >= p.min_legs
                && c.kept.iter().any(|id| {
                    legs.iter()
                        .any(|l| l.id == *id && (!l.v4 || (p.min_legs == 1 && !l.hooked)))
                });
            // c.mid is USD (legs bridged above). Peg/anchor bands are ~1 in USD for stables; fine for the manifest assets.
            let usdc = c.mid;
            let sanity_px = match p.sanity_bridge.as_deref() {
                Some(b) => p.bridges.get(b).map_or(f64::NAN, |q| c.mid / q.at(t)),
                None => usdc,
            };
            let band = match (p.peg, p.sanity) {
                (Some((a, bps)), _) => ((usdc / a - 1.0) * 1e4).abs() <= bps as f64,
                (None, Some((lo, hi))) => sanity_px.is_finite() && (lo..=hi).contains(&sanity_px),
                (None, None) => true,
            };
            enough && band
        });
        green_since = if green { green_since.or(Some(t)) } else { None };
        if let (Some(c), Some(s)) = (c.filter(|_| green), green_since) {
            if t >= from_ms
                && t - s >= p.warmup_ms
                && (last_mid != Some(c.mid) || t - last_emit >= HEARTBEAT_MS)
            {
                let mut idx = Index::new(
                    ticker,
                    c.mid,
                    c.mid,
                    c.ci_enc,
                    0,
                    0,
                    1,
                    c.conf,
                    c.active.min(255) as u8,
                    c.total.saturating_sub(c.active).min(255) as u8,
                );
                // An unchanged mid on the heartbeat tick is the backfill's liveness
                // sentinel ONLY while every kept leg is fresh (event age <= max_age_ms):
                // a held price from a stale leg is a flat fill, not liveness, and must
                // NOT carry the sentinel (continuity-check excuses sentinel runs).
                let beat = last_mid == Some(c.mid) && kept_max_age_ms <= p.max_age_ms;
                idx.flags = FLAG_HISTORICAL_BACKFILL
                    | FLAG_NO_BOOK
                    | FLAG_CONF_ACTIVE
                    | if beat { FLAG_HEARTBEAT_SENTINEL } else { 0 };
                let header = MitchHeader::new(
                    message_type::INDEX,
                    0,
                    mitch::timestamp::from_epoch_ms(t as i64),
                    1,
                );
                out.push((t, IndexRecord { header, index: idx }));
                (last_mid, last_emit) = (Some(c.mid), t);
            }
        }
        t += 1000;
    }
    let pct = |v: &[u64]| {
        v.iter()
            .map(|x| 100.0 * *x as f64 / total.max(1) as f64)
            .collect()
    };
    stats.held_pct = pct(&held);
    stats.dropped_pct = pct(&dropped);
    (out, stats)
}

/// Per leg, % of emitted-range grid seconds on a held price older than `max_age_ms`, and
/// % dropped by the hold cap.
struct GridStats {
    held_pct: Vec<f64>,
    dropped_pct: Vec<f64>,
}

// ---------- output ----------

fn sidecar_path(out_root: &Path, asset: &str) -> PathBuf {
    out_root.join(format!("onchain-backfill.{asset}.json"))
}

fn is_symlink(p: &Path) -> bool {
    std::fs::symlink_metadata(p).is_ok_and(|m| m.file_type().is_symlink())
}

/// Everything that can refuse a run, before any fetch or write.
fn precheck(
    out_root: &Path,
    ticker_id: u64,
    asset: &str,
    from: NaiveDate,
    to: NaiveDate,
    force: bool,
    today: NaiveDate,
) -> Result<PathBuf> {
    let dir = idx_dir(out_root, ticker_id);
    for p in [out_root, &out_root.join("indexes"), &dir] {
        if is_symlink(p) {
            bail!("refusing symlink {}", p.display());
        }
    }
    if dir.exists() {
        if !dir.canonicalize()?.starts_with(out_root.canonicalize()?) {
            bail!("refusing path outside out-root: {}", dir.display());
        }
        if let Some((d, _)) = list_shards(&dir, "idx")?
            .into_iter()
            .find(|(d, _)| *d >= today)
        {
            bail!(
                "{} holds a shard dated {d} (today or later): live dir, refusing",
                dir.display()
            );
        }
    }
    let mut d = from;
    while d <= to {
        let path = shard_path(&dir, d, "idx");
        if path.exists() && !force {
            bail!("refusing to overwrite {} (use --force)", path.display());
        }
        d = d.succ_opt().ok_or_else(|| anyhow!("date overflow"))?;
    }
    for p in [sidecar_path(out_root, asset), manifest_path(&dir)] {
        if p.exists() && !force {
            bail!("refusing to overwrite {} (use --force)", p.display());
        }
    }
    Ok(dir)
}

/// Staged tmp files, removed on drop unless renamed into place.
#[derive(Default)]
struct Staged(Vec<PathBuf>);

impl Staged {
    /// `create_new` tmp next to `path`, unique per process and instant.
    fn put(&mut self, path: &Path, bytes: &[u8]) -> Result<PathBuf> {
        use std::io::Write;
        let ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_nanos();
        let tmp = path.with_extension(format!(
            "{}.{}.{ns}.tmp",
            path.extension().and_then(|e| e.to_str()).unwrap_or("f"),
            std::process::id()
        ));
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp)
            .with_context(|| format!("create {}", tmp.display()))?;
        self.0.push(tmp.clone());
        f.write_all(bytes)?;
        f.sync_data()?;
        Ok(tmp)
    }

    fn commit(&mut self, tmp: &Path, to: &Path) -> Result<()> {
        std::fs::rename(tmp, to).with_context(|| format!("rename -> {}", to.display()))?;
        self.0.retain(|p| p != tmp);
        Ok(())
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        for p in &self.0 {
            let _ = std::fs::remove_file(p);
        }
    }
}

/// Writes one shard per day with rows; returns (written, days without rows). Order: precheck
/// under the writer lock, stage every shard and the sidecar to tmp, precheck again, then rename
/// shards, sidecar, manifest. Existing shards on row-less days stay unless `prune_empty`. An
/// empty or failed run touches nothing. `side(shard entries, skipped days)` builds the sidecar.
#[allow(clippy::too_many_arguments)]
fn write_days(
    out_root: &Path,
    ticker: &str,
    ticker_id: u64,
    asset: &str,
    recs: &[(u64, IndexRecord)],
    from: NaiveDate,
    to: NaiveDate,
    force: bool,
    prune_empty: bool,
    side: impl FnOnce(Vec<Value>, &[NaiveDate]) -> Result<Value>,
) -> Result<(Vec<(NaiveDate, PathBuf)>, Vec<NaiveDate>)> {
    let today = Utc::now().date_naive();
    precheck(out_root, ticker_id, asset, from, to, force, today)?;
    let dir = idx_dir(out_root, ticker_id);
    std::fs::create_dir_all(&dir)?;
    let _lock = nxr_sdk::shard::acquire_idx_writer_lock(&dir)
        .with_context(|| format!("writer lock held on {}", dir.display()))?;
    precheck(out_root, ticker_id, asset, from, to, force, today)?;
    let (mut jobs, mut skipped) = (vec![], vec![]);
    let mut d = from;
    while d <= to {
        let (lo, hi) = (
            day_start_ms(d) as u64,
            (day_start_ms(d) + MS_PER_DAY) as u64,
        );
        let rows: Vec<IndexRecord> = recs
            .iter()
            .filter(|r| r.0 >= lo && r.0 < hi)
            .map(|r| r.1)
            .collect();
        if rows.is_empty() {
            tracing::warn!(%d, "no records (DQ gate never green); no shard written");
            skipped.push(d);
        } else {
            jobs.push((d, shard_path(&dir, d, "idx"), rows));
        }
        d = d.succ_opt().ok_or_else(|| anyhow!("date overflow"))?;
    }
    if jobs.is_empty() {
        bail!("nothing written: the DQ gate was never green in {from}..{to}");
    }
    let mut st = Staged::default();
    let mut staged = vec![];
    let mut entries = vec![];
    for (d, path, rows) in &jobs {
        let tmp = st.put(path, bytemuck::cast_slice(rows))?;
        entries.push(serde_json::to_value(shard_entry_for_idx(*d, &tmp)?)?);
        staged.push(tmp);
    }
    let sp = sidecar_path(out_root, asset);
    let sp_tmp = st.put(
        &sp,
        serde_json::to_string_pretty(&side(entries, &skipped)?)?.as_bytes(),
    )?;
    precheck(out_root, ticker_id, asset, from, to, force, today)?;
    let mut written = vec![];
    for ((d, path, _), tmp) in jobs.iter().zip(&staged) {
        st.commit(tmp, path)?;
        written.push((*d, path.clone()));
    }
    st.commit(&sp_tmp, &sp)?;
    if prune_empty {
        for d in &skipped {
            match std::fs::remove_file(shard_path(&dir, *d, "idx")) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
                _ => {}
            }
        }
    }
    let mut m = Manifest::new(ticker.to_string(), ticker_id, "idx");
    let mut es = vec![];
    for (date, p) in list_shards(&dir, "idx")? {
        es.push(shard_entry_for_idx(date, &p)?);
    }
    m.set_shards_batch(es);
    write_manifest(&manifest_path(&dir), &m)?;
    Ok((written, skipped))
}

// ---------- network ----------

/// Process-wide HyperSync token bucket (burst 1): every call takes one token, tokens
/// refill at `rate` per second, so starts are at least `1/rate` apart across all callers.
struct Bucket {
    gap: std::time::Duration,
    next: std::sync::Mutex<std::time::Instant>,
}

impl Bucket {
    fn new(rate: f64) -> Result<Self> {
        if !(rate.is_finite() && rate >= HS_RPS_MIN && rate <= HS_RPS_MAX) {
            bail!("--hs-rps must be in [{HS_RPS_MIN}, {HS_RPS_MAX}], got {rate}");
        }
        Ok(Self {
            gap: std::time::Duration::from_secs_f64(1.0 / rate),
            next: std::sync::Mutex::new(std::time::Instant::now()),
        })
    }

    /// Take the next token at or after `now`; returns how long to wait for it.
    fn reserve(&self, now: std::time::Instant) -> std::time::Duration {
        let mut n = self.next.lock().unwrap();
        let at = (*n).max(now);
        *n = at + self.gap;
        at - now
    }

    fn wait(&self) {
        std::thread::sleep(self.reserve(std::time::Instant::now()));
    }

    /// Hold every later token until `now + d` (429 reset / Retry-After / server back-off).
    fn back_off(&self, now: std::time::Instant, d: std::time::Duration) {
        let mut n = self.next.lock().unwrap();
        *n = (*n).max(now + d);
    }
}

/// 429, 408 and 5xx are worth another try; any other 4xx is a request or auth fault.
fn retryable(code: u16) -> bool {
    matches!(code, 408 | 429) || code >= 500
}

/// Seconds until the rate window resets, from `retry-after` / `x-ratelimit-reset` /
/// `ratelimit-reset`. A value is a delta in seconds unless it reads as a Unix epoch
/// (>= 1e9 s, or >= 1e12 ms), which is turned into a delta from `now_unix_ms`.
/// Past resets give 0; unparseable or absent headers give None; capped at HS_RESET_CAP_S.
fn reset_wait(header: impl Fn(&str) -> Option<String>, now_unix_ms: u64) -> Option<std::time::Duration> {
    ["retry-after", "x-ratelimit-reset", "ratelimit-reset"].iter().find_map(|h| {
        let v = header(h)?.trim().parse::<f64>().ok().filter(|v| v.is_finite() && *v >= 0.0)?;
        let ms = if v >= 1e12 {
            (v as u64).saturating_sub(now_unix_ms)
        } else if v >= 1e9 {
            ((v * 1000.0) as u64).saturating_sub(now_unix_ms)
        } else {
            (v * 1000.0).ceil() as u64
        };
        Some(std::time::Duration::from_millis(ms.min(HS_RESET_CAP_S * 1000)))
    })
}

/// Wait before retry `attempt` (1-based) after a failure: a 429 waits for the window reset
/// (header, else HS_RESET_FALLBACK_S) + jitter; 5xx / 408 / transport back off 2, 4, 8 .. 60 s.
/// None once `elapsed + wait` would pass `budget` (fail closed).
fn retry_wait(
    rate_limited: bool,
    reset: Option<std::time::Duration>,
    attempt: u32,
    jitter: std::time::Duration,
    elapsed: std::time::Duration,
    budget: std::time::Duration,
) -> Option<std::time::Duration> {
    let base = if rate_limited {
        // a 429 with a sub-second / past reset (clock skew, "0") still waits a full window
        reset
            .filter(|r| *r >= std::time::Duration::from_secs(1))
            .unwrap_or(std::time::Duration::from_secs(HS_RESET_FALLBACK_S))
    } else {
        reset.unwrap_or(std::time::Duration::from_secs((2u64 << attempt.clamp(1, 6) - 1).min(60)))
    };
    let d = base + jitter;
    (elapsed + d <= budget).then_some(d)
}

struct Hs {
    key: String,
    agent: ureq::Agent,
    lim: Bucket,
    budget: std::time::Duration,
}

impl Hs {
    fn new(key_env: &str, rps: f64, budget_secs: u64) -> Result<Self> {
        let lim = Bucket::new(rps)?;
        let key = std::env::var(key_env)
            .ok()
            .filter(|k| !k.trim().is_empty())
            .ok_or_else(|| anyhow!("{key_env} unset or empty"))?;
        let agent = ureq::AgentBuilder::new()
            .redirects(0)
            .timeout(std::time::Duration::from_secs(60))
            .build();
        Ok(Self {
            key,
            agent,
            lim,
            budget: std::time::Duration::from_secs(budget_secs),
        })
    }

    /// One paced request with retry until the retry budget is spent: 429 waits for the
    /// window reset (headers, else 60 s) + jitter and holds the shared bucket; 5xx/408/transport
    /// back off; other 4xx fail at once. Every wait is logged (never the key or body).
    fn call(
        &self,
        what: &str,
        mut f: impl FnMut() -> Result<ureq::Response, ureq::Error>,
    ) -> Result<Value> {
        use rand::Rng;
        let t0 = std::time::Instant::now();
        let mut attempt = 0u32;
        loop {
            self.lim.wait();
            let (rate_limited, reset, last) = match f() {
                Ok(r) => return Ok(serde_json::from_str(&r.into_string()?)?),
                Err(ureq::Error::Status(c, r)) => {
                    if !retryable(c) {
                        bail!("hypersync {what}: http {c}");
                    }
                    let now_ms = Utc::now().timestamp_millis().max(0) as u64;
                    (c == 429, reset_wait(|h| r.header(h).map(str::to_string), now_ms), format!("http {c}"))
                }
                Err(_) => (false, None, "transport error".to_string()),
            };
            attempt += 1;
            let jitter = std::time::Duration::from_millis(rand::thread_rng().gen_range(0..=HS_JITTER_MS));
            let Some(d) = retry_wait(rate_limited, reset, attempt, jitter, t0.elapsed(), self.budget) else {
                bail!(
                    "hypersync {what}: {last}; retry budget {}s spent after {attempt} tries",
                    self.budget.as_secs()
                );
            };
            eprintln!(
                "hypersync {what}: {last}, try {attempt}, waiting {:.1}s ({}; {:.0}s of {}s budget used)",
                d.as_secs_f64(),
                match (rate_limited, reset) {
                    (true, Some(r)) if r >= std::time::Duration::from_secs(1) => "rate-limit reset header",
                    (true, _) => "no usable reset header, 60s fallback",
                    (false, Some(_)) => "retry-after",
                    (false, None) => "back-off",
                },
                t0.elapsed().as_secs_f64(),
                self.budget.as_secs()
            );
            self.lim.back_off(std::time::Instant::now(), d);
        }
    }

    fn post(&self, chain: u64, body: &Value) -> Result<Value> {
        let url = format!("https://{chain}.hypersync.xyz/query");
        let b = body.to_string();
        self.call(&format!("chain {chain}"), || {
            self.agent
                .post(&url)
                .set("Authorization", &format!("Bearer {}", self.key))
                .send_string(&b)
        })
    }

    fn height(&self, chain: u64) -> Result<u64> {
        let url = format!("https://{chain}.hypersync.xyz/height");
        let v = self.call(&format!("height {chain}"), || self.agent.get(&url).call())?;
        qty(&v["height"]).ok_or_else(|| anyhow!("no height"))
    }

    fn block_ts(&self, chain: u64, n: u64) -> Result<Option<u64>> {
        let r = self.post(
            chain,
            &json!({"from_block": n, "to_block": n + 1, "include_all_blocks": true,
                    "field_selection": {"block": ["number", "timestamp"]}}),
        )?;
        Ok(r["data"]
            .as_array()
            .into_iter()
            .flatten()
            .flat_map(|p| p["blocks"].as_array().into_iter().flatten())
            .find_map(|b| qty(&b["timestamp"])))
    }

    /// Lowest block whose timestamp is >= `ts_sec` (height + 1 if none).
    fn first_block_at(&self, chain: u64, ts_sec: u64, height: u64) -> Result<u64> {
        let (mut lo, mut hi) = (0, height + 1);
        while lo < hi {
            let mid = (lo + hi) / 2;
            match self.block_ts(chain, mid)? {
                Some(t) if t < ts_sec => lo = mid + 1,
                Some(_) => hi = mid,
                None => bail!("hypersync returned no block {mid} on chain {chain}"),
            }
        }
        Ok(lo)
    }

    fn logs(
        &self,
        chain: u64,
        from: u64,
        to: u64,
        address: Option<&str>,
        t0: &[&str],
        t1: Option<&str>,
    ) -> Result<Vec<(Log, u64)>> {
        let tops: Vec<String> = t0.iter().map(|s| topic0(s)).collect();
        let mut sel = json!({"topics": [tops]});
        if let Some(t1) = t1 {
            let first = tops.first().cloned().unwrap_or_default();
            sel["topics"] = json!([[first], [t1]]);
        }
        if let Some(a) = address {
            sel["address"] = json!([a]);
        }
        let mut out = paginate(from, to, |cur| {
            let r = self.post(
                chain,
                &json!({"from_block": cur, "to_block": to, "logs": [sel],
                        "field_selection": {
                            "log": ["block_number", "log_index", "data", "topic0", "topic1", "topic2", "topic3"],
                            "block": ["number", "timestamp"]}}),
            )?;
            parse_response(&r)
        })?;
        out.sort_by_key(|(l, _)| (l.block, l.idx));
        Ok(out)
    }
}

/// Pages `[from, to)` by `next_block`; no progress or a short walk is an error, never a quiet stop.
fn paginate<T>(
    from: u64,
    to: u64,
    mut fetch: impl FnMut(u64) -> Result<(Vec<T>, u64)>,
) -> Result<Vec<T>> {
    let (mut cur, mut out) = (from, vec![]);
    while cur < to {
        let (mut page, next) = fetch(cur)?;
        out.append(&mut page);
        if next <= cur {
            bail!("hypersync made no progress at block {cur} (next_block {next}, to {to})");
        }
        cur = next;
    }
    if cur < to {
        bail!("pagination stopped at {cur} before {to}");
    }
    Ok(out)
}

/// `<sym>/USD` marks from the NXR `.idx` under `root` (read-only), days of `[from_ms, to_ms)`:
/// the last mid at or before each second, so `Quote::at(t)` on the 1 s grid equals
/// continuity-check's `mid_at(reference, t)`. Same cover / gap / range checks as `Quote::new_band`.
fn load_bridge(root: &Path, sym: &str, from_ms: u64, to_ms: u64, start: u64, lo: f64, hi: f64) -> Result<Quote> {
    let ticker = format!("{sym}/USD");
    let id = nxr_sdk::try_resolve_ticker_id(&ticker).ok_or_else(|| anyhow!("{ticker}: no MITCH id"))?;
    let dir = idx_dir(root, id);
    let (d0, d1) = (ts_ms_to_utc_date(from_ms as i64), ts_ms_to_utc_date(to_ms.saturating_sub(1) as i64));
    let (mut rows, mut backfilled): (Vec<(u64, f64)>, usize) = (vec![], 0);
    for (d, p) in list_shards(&dir, "idx").with_context(|| format!("{ticker} bridge: list {}", dir.display()))? {
        if d < d0 || d > d1 {
            continue;
        }
        for r in nxr_sdk::shard::read_shard_aligned::<IndexRecord>(&p)? {
            let (ts, i) = (r.shard_ts_ms(), r.index);
            if i.flags & FLAG_HISTORICAL_BACKFILL != 0 {
                backfilled += 1;
            } else if ts >= 0 {
                rows.push((ts as u64, (i.bid + i.ask) * 0.5));
            }
        }
    }
    if backfilled > 0 {
        bail!("{ticker} bridge ({id}) under {}: {backfilled} BACKFILL-flagged rows in {d0}..={d1}; a backfill never converts through a backfill", dir.display());
    }
    Quote::new_band(per_second(rows), start, to_ms, lo, hi).with_context(|| format!("{ticker} bridge ({id}) under {}", dir.display()))
}

/// Last row of each second `(s - 1000, s]`, ts kept: `at(t)` for a whole second `t` is
/// still the last row at or before `t`. Stable sort, so a same-ts later row wins.
fn per_second(mut rows: Vec<(u64, f64)>) -> Vec<(u64, f64)> {
    rows.sort_by_key(|r| r.0);
    let mut out: Vec<(u64, f64)> = Vec::with_capacity(rows.len().min(1 << 20));
    for r in rows {
        match out.last_mut() {
            Some(l) if l.0.div_ceil(1000) == r.0.div_ceil(1000) => *l = r,
            _ => out.push(r),
        }
    }
    out
}

/// First `need` equal 32-byte answers (`0x` + 64 hex), else None.
fn agree(answers: &[String], need: usize) -> Option<String> {
    let ok: Vec<&String> = answers.iter().filter(|a| a.len() == 66).collect();
    ok.iter()
        .find(|a| ok.iter().filter(|b| b == a).count() >= need)
        .map(|a| (*a).clone())
}

/// One RPC's reply to an `eth_call`.
enum Ans {
    Word(String),
    /// 429 / 408 / 5xx, transport fault or a JSON-RPC error: worth another round.
    Retry,
    /// Any other non-2xx or an unreadable body: never retried.
    Fail,
}

/// Rounds of `eth_call` over the config RPCs before giving up (backoff 2, 4, 8 s between).
const ETH_CALL_ROUNDS: u32 = 4;

/// Ask each RPC (`call(i)`) until `need` agree; an RPC that answered is not asked again. A round
/// with a retryable failure is repeated (after `sleep(round)`), at most `rounds` rounds.
fn agree_retrying(n: usize, need: usize, rounds: u32, mut call: impl FnMut(usize) -> Ans, mut sleep: impl FnMut(u32)) -> Option<String> {
    let mut got: Vec<Option<String>> = vec![None; n];
    for round in 1..=rounds {
        let mut retry = false;
        for i in 0..n {
            if got[i].is_some() {
                continue;
            }
            match call(i) {
                Ans::Word(w) => {
                    got[i] = Some(w);
                    let ws: Vec<String> = got.iter().flatten().cloned().collect();
                    if let Some(a) = agree(&ws, need) {
                        return Some(a);
                    }
                }
                Ans::Retry => retry = true,
                Ans::Fail => {}
            }
        }
        if !retry || round == rounds {
            break;
        }
        sleep(round);
    }
    None
}

/// `eth_call` at latest: a 32-byte answer that two config RPCs agree on (one if only one is
/// configured). A rate-limited / flaky RPC is retried (12-21 WEETH staging: rpc 1 HTTP 429).
fn eth_call(rpcs: &[RpcRow], to: &str, data: &str) -> Result<String> {
    let http = btr_rpc::env_http(std::time::Duration::from_secs(15))?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let need = rpcs.len().min(2);
    let body = json!({"jsonrpc": "2.0", "id": 1, "method": "eth_call",
                      "params": [{"to": to, "data": data}, "latest"]});
    let call = |i: usize| {
        let Ok(r) = rt.block_on(http.post_json(&rpcs[i].endpoint().url, &body)) else {
            tracing::warn!(rpc = i, "eth_call transport fault");
            return Ans::Retry;
        };
        if !(200..300).contains(&r.status) {
            tracing::warn!(rpc = i, status = r.status, "eth_call failed");
            return if retryable(r.status) { Ans::Retry } else { Ans::Fail };
        }
        match serde_json::from_slice::<Value>(&r.body) {
            Ok(v) => match v["result"].as_str() {
                Some(res) => Ans::Word(res.to_lowercase()),
                None if v.get("error").is_some() => Ans::Retry,
                None => Ans::Fail,
            },
            Err(_) => Ans::Fail,
        }
    };
    let sleep = |round: u32| std::thread::sleep(std::time::Duration::from_secs(2u64 << (round - 1).min(4)));
    agree_retrying(rpcs.len(), need, ETH_CALL_ROUNDS, call, sleep).ok_or_else(|| {
        anyhow!("eth_call {to}: no {need} agreeing 32-byte answers from {} rpcs in {ETH_CALL_ROUNDS} rounds", rpcs.len())
    })
}

fn same_addr(word_hex: &str, token: &str) -> bool {
    word_hex.len() == 66
        && word_hex[word_hex.len() - 40..].eq_ignore_ascii_case(token.trim_start_matches("0x"))
}

/// Base coin index of a Curve pool: `coins(0)` / `coins(1)`.
fn curve_base_idx(rpcs: &[RpcRow], pool: &str, base_token: &str) -> Result<i128> {
    for k in 0..2u8 {
        if same_addr(
            &eth_call(rpcs, pool, &format!("{CURVE_COINS}{k:064x}"))?,
            base_token,
        ) {
            return Ok(k as i128);
        }
    }
    bail!("could not resolve Curve base coin index for {pool}; pass --curve-base-idx")
}

fn resolve_decimals(rpcs: &[RpcRow], token: &str) -> Result<u8> {
    // Native (zero address) = 18 by definition (live poll.rs).
    if token.trim_start_matches("0x").bytes().all(|b| b == b'0') { return Ok(18); }
    let r = eth_call(rpcs, token, DECIMALS_CALL)?;
    let v = u64::from_str_radix(r.trim_start_matches("0x"), 16).ok()
        .ok_or_else(|| anyhow!("bad decimals answer for {token}"))?;
    u8::try_from(v).ok().filter(|v| *v <= 18).ok_or_else(|| anyhow!("decimals {v} out of range for {token}"))
}

#[derive(Debug, Default, PartialEq)]
struct Counts {
    total: usize,
    usable: usize,
    /// Undecodable logs (a silent loss if frequent).
    parse_dropped: usize,
    /// Curve swaps skipped by the dust floor, the size cap or a foreign coin pair.
    skipped: usize,
}

fn to_events(cfg: &PoolCfg, logs: &[(Log, u64)]) -> (Vec<(u64, f64, f64)>, Counts) {
    let mut c = Counts {
        total: logs.len(),
        ..Default::default()
    };
    let mut ev = vec![];
    for (l, ts) in logs {
        let parsed = match cfg.kind {
            PoolKind::V4 => parse_v4_swap(&l.data),
            PoolKind::V3 => parse_v3_swap(&l.data),
            _ => None,
        };
        let st = if matches!(cfg.kind, PoolKind::V4 | PoolKind::V3) {
            match parsed.and_then(|(sq, li, ti)| v4_state(cfg, sq, li, ti)) {
                Some(s) => Some(s),
                None => {
                    c.parse_dropped += 1;
                    continue;
                }
            }
        } else {
            match parse_curve(&l.data) {
                Some(x) => curve_state(cfg, x),
                None => {
                    c.parse_dropped += 1;
                    continue;
                }
            }
        };
        match st {
            Some(s) => ev.push((ts * 1000, s.0, s.1)),
            None => c.skipped += 1,
        }
    }
    c.usable = ev.len();
    (ev, c)
}

/// A configured leg with no usable event, or over 1% undecodable logs, is a silent loss.
fn check_counts(id: &str, c: &Counts) -> Result<()> {
    if c.usable == 0 {
        bail!("{id}: no usable events in lookback + range ({c:?})");
    }
    if c.parse_dropped * 100 > c.total {
        bail!(
            "{id}: {} of {} logs undecodable (>1%)",
            c.parse_dropped,
            c.total
        );
    }
    Ok(())
}

/// A leg dropped by the hold cap for over 25% of the range makes the series sparse.
fn check_sparse(ids: &[String], st: &GridStats, allow: bool) -> Result<()> {
    for (id, p) in ids.iter().zip(&st.dropped_pct) {
        if *p > 25.0 && !allow {
            bail!(
                "{id}: dropped by the hold cap for {p:.1}% of the range (--allow-sparse to accept)"
            );
        }
    }
    Ok(())
}

fn pool_manager(chain: &str) -> Result<&'static str> {
    HS_CHAINS.iter().find(|(n, _, _)| *n == chain).map(|(_, _, m)| *m)
        .ok_or_else(|| anyhow!("no v4 PoolManager for chain {chain} (add weights.pool_volume_chains row)"))
}
fn chain_id(chain: &str) -> Result<u64> {
    HS_CHAINS.iter().find(|(n, _, _)| *n == chain).map(|(_, i, _)| *i)
        .ok_or_else(|| anyhow!("no HyperSync chain id for {chain}"))
}

/// Price of base in quote after each swap of one v3 pool, from `Swap` data (sqrtPriceX96).
fn pool_prices(logs: &[(Log, u64)], base_is_t0: bool, d_base: u8, d_quote: u8) -> (Vec<(u64, f64)>, usize) {
    let (d0, d1) = if base_is_t0 { (d_base, d_quote) } else { (d_quote, d_base) };
    let mut bad = 0;
    let out = logs
        .iter()
        .filter_map(|(l, ts)| {
            let px = parse_v3_swap(&l.data).and_then(|(sq, _, _)| v3_price_sqrtpx96(sq, d0, d1, base_is_t0)).filter(|p| p.is_finite() && *p > 0.0);
            bad += px.is_none() as usize;
            px.map(|p| (ts * 1000, p))
        })
        .collect();
    (out, bad)
}

/// `--pool-csv` (module doc).
fn pool_csv(a: &Args, spec: &str, sec: &nxr_onchain::registry::OnchainSection) -> Result<()> {
    let parts: Vec<String> = spec.split(':').map(|x| x.trim().to_lowercase()).collect();
    let [chain, pool, base, quote] = parts.as_slice() else { bail!("--pool-csv wants CHAIN:POOL:BASE_TOKEN:QUOTE_TOKEN") };
    let hexaddr = |x: &str| x.len() == 42 && x.starts_with("0x") && x[2..].bytes().all(|b| b.is_ascii_hexdigit());
    if ![pool, base, quote].iter().all(|x| hexaddr(x)) || base == quote {
        bail!("--pool-csv: POOL, BASE and QUOTE must be distinct 0x addresses");
    }
    let rpcs = &sec.chains.get(chain.as_str()).ok_or_else(|| anyhow!("no chain {chain} in config"))?.rpcs;
    let (t0, t1) = (eth_call(rpcs, pool, "0x0dfe1681")?, eth_call(rpcs, pool, "0xd21220a7")?);
    let base_is_t0 = match (same_addr(&t0, base) && same_addr(&t1, quote), same_addr(&t0, quote) && same_addr(&t1, base)) {
        (true, _) => true,
        (_, true) => false,
        _ => bail!("{pool}: token0/token1 are not {base}/{quote}"),
    };
    let (d_base, d_quote) = (resolve_decimals(rpcs, base)?, resolve_decimals(rpcs, quote)?);
    let cid = chain_id(chain)?;
    let (from_ms, end_ms) = (day_start_ms(a.from) as u64 - MS_PER_DAY as u64, (day_start_ms(a.to) + 2 * MS_PER_DAY) as u64);
    let hs = Hs::new(&a.hs_key_env, a.hs_rps, a.hs_max_retry_secs)?;
    let h = hs.height(cid)?;
    let tip = hs.block_ts(cid, h)?.ok_or_else(|| anyhow!("no tip block on chain {cid}"))?;
    let end_ms = end_ms.min(tip * 1000);
    let (b0, b1) = (hs.first_block_at(cid, from_ms / 1000, h)?, hs.first_block_at(cid, end_ms / 1000, h)?);
    let logs = hs.logs(cid, b0, b1, Some(pool.as_str()), &[V3_SWAP, V3_SWAP_PCS], None)?;
    let (px, bad) = pool_prices(&logs, base_is_t0, d_base, d_quote);
    if px.is_empty() || bad * 100 > logs.len() {
        bail!("{pool}: {} swaps, {bad} undecodable: no usable price series", logs.len());
    }
    std::fs::create_dir_all(&a.out_root)?;
    let out = a.out_root.join(format!("pool-{chain}-{pool}.csv"));
    let mut body = String::from("ts_ms,price\n");
    for (t, p) in &px {
        body.push_str(&format!("{t},{p:?}\n"));
    }
    std::fs::write(&out, body)?;
    eprintln!("{} {spec}: {} swaps ({bad} undecodable), base_is_t0={base_is_t0}, decimals {d_base}/{d_quote} -> {}", a.asset, px.len(), out.display());
    Ok(())
}

/// Library tracing goes to STDERR: stdout carries only the dry-run /
/// --print-ticker-id JSON that scripts parse (12-21: nxr_sdk::logging writes to
/// stdout, and an egress ERROR line ahead of the JSON broke resolve_id).
/// Same filter (`RUST_LOG`, else info) and `NXR_LOG_FORMAT=json|compact` as nxr_sdk.
fn init_logging_stderr() {
    use tracing_subscriber::{fmt, EnvFilter};
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let b = fmt().with_env_filter(filter).with_target(true).with_file(false).with_writer(std::io::stderr);
    if std::env::var("NXR_LOG_FORMAT").as_deref() == Ok("json") {
        b.json().flatten_event(true).init();
    } else {
        b.compact().init();
    }
}

fn main() -> Result<()> {
    init_logging_stderr();
    let a = Args::parse();
    let today = Utc::now().date_naive();
    validate_range(a.from, a.to, today)?;
    let asset = a.asset.to_uppercase();
    if let Some(spec) = a.pool_csv.as_deref() {
        return pool_csv(&a, spec, &load_section(&a.config)?);
    }
    if !ASSETS.contains(&asset.as_str()) {
        bail!("--asset must be one of {ASSETS:?}");
    }
    let sec = load_section(&a.config)?;
    if a.print_ticker_id {
        let ticker = format!("{asset}/USD");
        let ticker_id = resolve_ticker_id(&ticker);
        tracing::info!(%asset, ticker_id, "print-ticker-id");
        println!("{}", json!({"asset": asset, "ticker": ticker, "ticker_id": ticker_id}));
        return Ok(());
    }
    let skipped_via: Vec<String> = sec.pools.iter()
        .filter(|p| p.asset.eq_ignore_ascii_case(&asset) && p.via.is_some())
        .map(|p| format!("{}:{}:{}", p.chain, p.dex, p.locator().unwrap_or(""))).collect();
    let qb: Vec<String> = a.quote_base.iter().map(|x| x.to_ascii_uppercase()).collect();
    let descs: Vec<&PoolDesc> = sec
        .pools
        .iter()
        .filter(|p| {
            p.asset.eq_ignore_ascii_case(&asset)
                && matches!(p.kind, PoolKind::V3 | PoolKind::V4 | PoolKind::Curve)
                && !p.kind.is_svm()
                && p.via.is_none()
                && (qb.is_empty() || qb.iter().any(|b| b.eq_ignore_ascii_case(&p.quote)))
        })
        .collect();
    if descs.is_empty() {
        bail!("no v3/v4/curve pools for {asset} in {}", a.config.display());
    }
    let mut skipped_legs: Vec<String> = skipped_via.clone();
    for p in &sec.pools {
        if !p.asset.eq_ignore_ascii_case(&asset) { continue; }
        if p.kind.is_svm() { skipped_legs.push(format!("{}:{}:{} (solana: HyperSync EVM only)", p.chain, p.dex, p.locator().unwrap_or(""))); }
        else if matches!(p.kind, PoolKind::Fluid | PoolKind::Balancer | PoolKind::Ekubo | PoolKind::V2) {}
        if matches!(p.kind, PoolKind::Fluid | PoolKind::Balancer | PoolKind::Ekubo | PoolKind::V2) {
            skipped_legs.push(format!("{}:{}:{} ({:?}: no HyperSync log math yet)", p.chain, p.dex, p.locator().unwrap_or(""), p.kind));
        }
    }
    let ticker = format!("{asset}/USD");
    let ticker_id = resolve_ticker_id(&ticker);
    // Refuse before any network call.
    std::fs::create_dir_all(&a.out_root)?;
    precheck(&a.out_root, ticker_id, &asset, a.from, a.to, a.force, today)?;
    let q = sec.quality.get(&asset);
    let rate_excluded = q.is_some_and(|q| q.rate.is_some());
    let peg = q.and_then(|q| q.peg.map(|p| (p, q.band_bps)));
    // A rate-excluded asset has no vault-rate anchor here. When every leg is ETH-quoted the
    // band is on the wrapper ratio (mid / ETH-USD), not the USD mid (WEETH/WSTETH); otherwise
    // the asset trades near USD (SYRUPUSDC) and the band is on the bridged USD mid.
    let sanity_bridge = (peg.is_none()
        && rate_excluded
        && !descs.is_empty()
        && descs.iter().all(|d| d.quote.eq_ignore_ascii_case("ETH")))
    .then(|| "ETH".to_string());
    let mut params = Params {
        twap_ms: sec.twap_secs * 1000,
        max_age_ms: sec.max_age_ms,
        max_dev_bps: sec.max_dev_bps,
        min_depth: sec.depth_floor(&asset, &descs[0].quote),
        warmup_ms: sec.warmup_secs * 1000,
        min_legs: q.and_then(|q| q.min_legs).unwrap_or(sec.min_legs),
        peg,
        sanity: (peg.is_none() && rate_excluded).then_some(RATE_SANITY),
        sanity_bridge,
        hold_cap_ms: a
            .hold_cap_hours
            .checked_mul(3_600_000)
            .ok_or_else(|| anyhow!("--hold-cap-hours too large"))?,
        bridges: std::collections::BTreeMap::new(),
    };
    if rate_excluded {
        eprintln!("warning: {asset}: vault-rate leg excluded (no free archive RPC); pool composite only, static band {RATE_SANITY:?} on {}", params.sanity_bridge.as_deref().map_or_else(|| "USD mid".to_string(), |b| format!("{b} wrapper ratio")));
    }
    // Config sanity: both tokens named; decimals resolved on-chain (any 0..=18).
    let mut dec_cache: std::collections::HashMap<(String, String), u8> = std::collections::HashMap::new();
    for d in &descs {
        let (Some(bt), Some(qt)) = (d.base_token.as_deref(), d.quote_token.as_deref()) else {
            bail!("pool {} lacks base_token/quote_token", d.locator().unwrap_or(""));
        };
        let rpcs = &sec.chains.get(&d.chain)
            .ok_or_else(|| anyhow!("no chain {}", d.chain))?.rpcs;
        for t in [bt, qt] {
            let k = (d.chain.clone(), t.to_lowercase());
            if !dec_cache.contains_key(&k) { dec_cache.insert(k, resolve_decimals(rpcs, t)?); }
        }
    }
    let dec_of = |chain: &str, tok: &str| *dec_cache.get(&(chain.to_string(), tok.to_lowercase())).unwrap_or(&DEC);
    let (from_ms, end_ms) = (
        day_start_ms(a.from) as u64,
        (day_start_ms(a.to) + MS_PER_DAY) as u64,
    );
    let hs = Hs::new(&a.hs_key_env, a.hs_rps, a.hs_max_retry_secs)?;
    let mut bounds: HashMap<u64, (u64, u64)> = HashMap::new();
    let mut legs = vec![];
    let mut used = vec![];
    let mut all_counts = vec![];
    let mut excluded: Vec<Value> = vec![];
    for d in &descs {
        let cid = chain_id(&d.chain)?;
        let (b0, b1) = match bounds.get(&cid) {
            Some(b) => *b,
            None => {
                let h = hs.height(cid)?;
                let tip = hs
                    .block_ts(cid, h)?
                    .ok_or_else(|| anyhow!("no tip block on chain {cid}"))?;
                if tip * 1000 < end_ms {
                    bail!("HyperSync tip of chain {cid} (ts {tip}) is before the end of --to: data would be truncated");
                }
                let b = (
                    hs.first_block_at(cid, (from_ms - LOOKBACK_MS) / 1000, h)?,
                    hs.first_block_at(cid, end_ms / 1000, h)?,
                );
                bounds.insert(cid, b);
                b
            }
        };
        let (bt, qt) = (
            d.base_token.as_deref().unwrap_or_default().to_lowercase(),
            d.quote_token.as_deref().unwrap_or_default().to_lowercase(),
        );
        let hooked = d
            .hooks
            .as_deref()
            .is_some_and(|h| h.trim_start_matches("0x").bytes().any(|b| b != b'0'));
        let floor = sec.depth_floor(&d.asset, &d.quote);
        let mut cfg = PoolCfg {
            id: format!("{}:{}:{}", d.chain, d.dex, d.locator().unwrap_or("")),
            kind: d.kind,
            hooked,
            base_is_t0: bt < qt,
            band: sec.depth_band_bps as f64 / 1e4,
            floor,
            fee: d.fee_bps as f64 / 1e4,
            base_idx: 0,
            max_sold_raw: (0.01 * 4.0 * floor * 10f64.powi(dec_of(&d.chain, &bt) as i32)) as u128,
            d_base: dec_of(&d.chain, &bt),
            d_quote: dec_of(&d.chain, &qt),
            quote_sym: d.quote.to_ascii_uppercase(),
        };
        let logs = if d.kind == PoolKind::V3 {
            let addr = d.address.as_deref()
                .ok_or_else(|| anyhow!("v3 pool without address"))?.to_lowercase();
            hs.logs(cid, b0, b1, Some(&addr), &[V3_SWAP, V3_SWAP_PCS], None)?
        } else if d.kind == PoolKind::V4 {
            let id = d
                .pool_id
                .as_deref()
                .ok_or_else(|| anyhow!("v4 pool without pool_id"))?
                .to_lowercase();
            hs.logs(
                cid,
                b0,
                b1,
                Some(pool_manager(&d.chain)?),
                &[V4_SWAP],
                Some(&id),
            )?
        } else {
            let addr = d
                .address
                .as_deref()
                .ok_or_else(|| anyhow!("curve pool without address"))?
                .to_lowercase();
            cfg.base_idx = match a.curve_base_idx {
                Some(i) => i as i128,
                None => curve_base_idx(&sec.chains[&d.chain].rpcs, &addr, &bt)?,
            };
            hs.logs(cid, b0, b1, Some(&addr), &[CURVE_XCH], None)?
        };
        let (ev, counts) = to_events(&cfg, &logs);
        if counts.usable == 0 && a.allow_empty_legs {
            eprintln!("warning: {}: no usable events in lookback + range ({counts:?}); leg excluded (--allow-empty-legs)", cfg.id);
            excluded.push(json!({"leg": cfg.id, "reason": "no usable swap in lookback + range", "logs": counts.total}));
            continue;
        }
        check_counts(&cfg.id, &counts)?;
        eprintln!("{}: {counts:?}", cfg.id);
        all_counts.push(
            json!({"leg": cfg.id, "logs": counts.total, "usable": counts.usable,
            "parse_dropped": counts.parse_dropped, "curve_cap_or_dust_skipped": counts.skipped}),
        );
        used.push(cfg.id.clone());
        legs.push(Leg {
            id: cfg.id,
            v4: cfg.kind == PoolKind::V4,
            hooked: cfg.hooked,
            quote_sym: cfg.quote_sym.clone(),
            ev,
        });
    }
    let grid_start = from_ms.saturating_sub(params.warmup_ms + params.twap_ms) / 1000 * 1000;
    // Bridges: every leg quote -> USD from the NXR `<Q>/USD` .idx (the jump reference's own
    // series). USDC/ETH must load; a USDT/USDS series that fails its load checks or the
    // strict jump gate against USDC/USD (`bridge_gate`) drops its legs.
    let mut bridges: std::collections::BTreeMap<String, Quote> = std::collections::BTreeMap::new();
    let mut bridges_rejected: Vec<Value> = vec![];
    let (b0, b1) = (grid_start.saturating_sub(120_000), end_ms);
    let gated = legs.iter().any(|l| l.quote_sym == "USDT" || l.quote_sym == "USDS");
    let usdc_gate = if gated { Some(load_bridge(&a.bridge_root, "USDC", b0, b1, grid_start, 0.98, 1.02)?) } else { None };
    for (sym, lo, hi, required) in [("USDC", 0.98, 1.02, true), ("ETH", 100.0, 20_000.0, true), ("USDT", 0.9, 1.1, false), ("USDS", 0.9, 1.1, false)] {
        if !legs.iter().any(|l| l.quote_sym == sym) {
            continue;
        }
        match load_bridge(&a.bridge_root, sym, b0, b1, grid_start, lo, hi) {
            Ok(q) => match usdc_gate.as_ref().filter(|_| !required).and_then(|u| bridge_gate(sym, &q, u, grid_start, end_ms)) {
                Some(rep) => {
                    eprintln!("warning: {sym}/USD bridge fails the strict jump check vs USDC/USD ({} steps, max {:.2} bp > {:.2} bp); {sym}-quoted legs excluded",
                        rep["jumps_over_k"], rep["max_excess_bps"].as_f64().unwrap_or(0.0), rep["threshold_bps"].as_f64().unwrap_or(0.0));
                    bridges_rejected.push(rep);
                }
                None => { bridges.insert(sym.into(), q); }
            },
            Err(e) if !required => {
                eprintln!("warning: {sym}/USD bridge unavailable ({e:#}); {sym}-quoted legs excluded");
                bridges_rejected.push(json!({"bridge": format!("{sym}/USD"), "unavailable": format!("{e:#}")}));
            }
            Err(e) => return Err(e),
        }
    }
    // Legs without a bridge leave the composite here, so legs_used / sparse checks see the real set.
    let keep: Vec<bool> = legs.iter().map(|l| bridges.contains_key(&l.quote_sym)).collect();
    for (l, _) in legs.iter().zip(&keep).filter(|(_, k)| !**k) {
        excluded.push(json!({"leg": l.id, "reason": format!("{}/USD bridge rejected", l.quote_sym)}));
    }
    let mut it = keep.iter();
    legs.retain(|_| *it.next().unwrap());
    used.retain(|u| legs.iter().any(|l| l.id == *u));
    if legs.is_empty() {
        bail!("{asset}: no leg left after exclusions: {}", serde_json::to_string(&excluded)?);
    }
    let bridge_src: Vec<String> = bridges.keys().map(|q| format!("{q}/USD idx {} under {}", nxr_sdk::try_resolve_ticker_id(&format!("{q}/USD")).unwrap_or(0), a.bridge_root.display())).collect();
    params.bridges = bridges;
    let (recs, stats) = run_grid(&legs, &params, ticker_id, from_ms, end_ms);
    check_sparse(&used, &stats, a.allow_sparse)?;
    // Per-day row counts (dry-run report + sidecar).
    let mut per_day: Vec<Value> = vec![];
    {
        let mut d = a.from;
        while d <= a.to {
            let (lo, hi) = (day_start_ms(d) as u64, (day_start_ms(d) + MS_PER_DAY) as u64);
            let n = recs.iter().filter(|r| r.0 >= lo && r.0 < hi).count();
            per_day.push(json!({"date": d.to_string(), "rows": n}));
            d = d.succ_opt().ok_or_else(|| anyhow!("date overflow"))?;
        }
    }
    if a.dry_run {
        println!("{}", serde_json::to_string_pretty(&json!({
            "asset": asset, "ticker": ticker, "ticker_id": ticker_id, "dry_run": true,
            "range": {"from": a.from.to_string(), "to": a.to.to_string()},
            "legs_used": used,
            "legs_skipped_no_hypersync_math": skipped_legs,
            "rows_per_day": per_day, "legs_skipped": skipped_legs,
            "total_rows": recs.len(), "rows_per_day": per_day,
            "leg_events": all_counts, "bridges": bridge_src,
            "bridges_rejected": bridges_rejected, "legs_excluded": excluded,
        }))?);
        return Ok(());
    }
    let cfg_sha = series_factory::sharding::sha256_file(&a.config)?;
    let (written, _skipped) = write_days(
        &a.out_root,
        &ticker,
        ticker_id,
        &asset,
        &recs,
        a.from,
        a.to,
        a.force,
        a.prune_empty,
        |shards, skipped| {
            Ok(json!({
            "asset": asset, "ticker": ticker, "ticker_id": ticker_id,
            "range": {"from": a.from.to_string(), "to": a.to.to_string()},
            "legs_used": used,
            "legs_skipped_no_hypersync_math": skipped_legs,
            "rows_per_day": per_day,
            "leg_events": all_counts,
            "legs_excluded": excluded.iter().cloned().chain(rate_excluded.then(|| json!("vault rate convertToAssets (no free archive RPC)"))).collect::<Vec<_>>(),
            "bridges_rejected": bridges_rejected,
            "peg_band_gate": params.peg.is_some(),
            "static_sanity_band": params.sanity,
            "static_sanity_bridge": params.sanity_bridge,
            "leg_held_price_pct": used.iter().zip(&stats.held_pct).collect::<Vec<_>>(),
            "leg_dropped_by_hold_cap_pct": used.iter().zip(&stats.dropped_pct).collect::<Vec<_>>(),
            "hold_cap_hours": a.hold_cap_hours,
            "curve_swap_cap": "input <= 1% of 4 x depth floor; dust < 1 unit ignored",
            "skipped_days": skipped.iter().map(|d| d.to_string()).collect::<Vec<_>>(),
            "pruned_empty_days": a.prune_empty,
            "shards": shards,
            "records": recs.len(),
            "notes": ["depth: constant event liquidity over the band (v4), optimistic vs live tick walk; curve depth = 4 x floor",
                      "curve price is a fill price from TokenExchange amounts, fee-unbiased by fee_bps",
                      "no venue trust / chain-dark gates; no warmup stall-credit (any red second restarts warmup)"],
            "weights": "default", "backfill": true, "hypersync_max_rps": a.hs_rps,
            "config_sha256": cfg_sha,
            "bridges": bridge_src, "bridge": "leg TWAP in its pool quote x NXR <Q>/USD idx mid at t (live twap * quote_px)",
            "tool_commit": TOOL_COMMIT,
            "tool_dirty": TOOL_DIRTY,
            "ts": Utc::now().to_rfc3339(), "source": "hypersync",
                }))
        },
    )?;
    eprintln!(
        "{asset}: {} records, {} shards -> {}",
        recs.len(),
        written.len(),
        a.out_root.display()
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use series_factory::sharding::read_manifest;

    /// USDC/USD alternating +-1e-5 each minute over 4 h (60 s threshold ~2 bp).
    fn usdc_and(f: impl Fn(u64, f64) -> f64) -> (Quote, Quote, u64, u64) {
        let t0 = day_start_ms("2026-12-17".parse().unwrap()) as u64;
        let n = 4 * 3600;
        let u: Vec<(u64, f64)> = (0..n).map(|s| (t0 + s * 1000, if s % 120 < 60 { 1.000_01 } else { 0.999_99 })).collect();
        let q: Vec<(u64, f64)> = u.iter().map(|&(t, v)| (t, f(t - t0, v))).collect();
        (Quote(u), Quote(q), t0, t0 + n * 1000 - 1000)
    }

    #[test]
    fn bridge_gate_passes_a_tracking_bridge_and_rejects_a_wick() {
        // A USDT/USD that tracks USDC/USD (constant 3 bp basis) passes.
        let (u, q, a, b) = usdc_and(|_, v| v * 1.0003);
        assert!(bridge_gate("USDT", &q, &u, a, b).is_none());
        // 12-17 19:13: a one-minute -8.7 bp USDT/USD wick (USDC flat) fails on both edges.
        let (u, q, a, b) = usdc_and(|dt, v| if (7_200_000..7_260_000).contains(&dt) { v * (-8.7e-4f64).exp() } else { v });
        let r = bridge_gate("USDT", &q, &u, a, b).expect("wick must reject the bridge");
        assert_eq!(r["jumps_over_k"], 2, "{r}");
        assert!((r["max_excess_bps"].as_f64().unwrap() - 8.7).abs() < 0.01, "{r}");
        assert!(r["threshold_bps"].as_f64().unwrap() < 8.7, "{r}");
        // A flat USDC/USD gives sigma 0: unverifiable, so rejected (fail closed).
        let flat = Quote(u.0.iter().map(|&(t, _)| (t, 1.0)).collect());
        assert!(bridge_gate("USDS", &q, &flat, a, b).is_some());
    }

    fn pcfg(base_is_t0: bool) -> PoolCfg {
        PoolCfg {
            id: "p".into(),
            kind: PoolKind::V4,
            hooked: false,
            base_is_t0,
            band: 0.005,
            floor: 50_000.0,
            fee: 0.0001,
            base_idx: 0,
            max_sold_raw: 2_000_000_000,
            d_base: 6, d_quote: 6, quote_sym: "USDC".into(),
        }
    }

    fn w(v: i128) -> String {
        let pad = if v < 0 { "ff" } else { "00" };
        format!("{}{:032x}", pad.repeat(16), v as u128)
    }

    fn v4_data(sqrt: u128, liq: u128, tick: i32) -> String {
        format!(
            "0x{}{}{}{}{}{}",
            w(-5),
            w(5),
            w(sqrt as i128),
            w(liq as i128),
            w(tick as i128),
            w(0)
        )
    }

    fn response() -> Value {
        let sqrt = (Q96 * 1.0005f64.sqrt()) as u128;
        json!({"data": [{
            "blocks": [{"number": "0x10", "timestamp": "0x6720c000"}],
            "logs": [{"block_number": "0x10", "log_index": "0x2", "topics": ["0xAB", "0xCD"],
                      "data": v4_data(sqrt, 3_000_000_000_000, -7)}]}],
            "next_block": "0x20"})
    }

    #[test]
    fn decodes_price_and_orientation() {
        assert!((v3_price_sqrtpx96(Q96 as u128, 6, 6, true).unwrap() - 1.0).abs() < 1e-12);
        let sqrt = (Q96 * 1.0005f64.sqrt()) as u128;
        let (p0, p1) = (
            v3_price_sqrtpx96(sqrt, 6, 6, true).unwrap(),
            v3_price_sqrtpx96(sqrt, 6, 6, false).unwrap(),
        );
        assert!((p0 - 1.0005).abs() < 1e-9 && (p0 * p1 - 1.0).abs() < 1e-12);
    }

    #[test]
    fn parses_canned_hypersync_page() {
        let (logs, next) = parse_response(&response()).unwrap();
        assert_eq!((logs.len(), next, logs[0].1), (1, 0x20, 0x6720c000));
        let l = &logs[0].0;
        assert_eq!((l.block, l.idx, l.topics[0].as_str()), (16, 2, "0xab"));
        let (sq, liq, tick) = parse_v4_swap(&l.data).unwrap();
        assert_eq!((liq, tick), (3_000_000_000_000, -7));
        let (px, depth) = v4_state(&pcfg(true), sq, liq, tick).unwrap();
        assert!((px - 1.0005).abs() < 1e-9 && depth > 0.0);
    }

    #[test]
    fn curve_price_is_fee_unbiased_and_ignores_dust() {
        let mut c = pcfg(true);
        c.kind = PoolKind::Curve;
        let sell = curve_state(&c, (0, 1_000_000_000, 1, 999_900_000))
            .unwrap()
            .0;
        let buy = curve_state(&c, (1, 1_000_100_000, 0, 1_000_000_000))
            .unwrap()
            .0;
        assert!(
            (sell - 1.0).abs() < 1e-9 && (buy - 1.0).abs() < 1e-4,
            "{sell} {buy}"
        );
        assert!(curve_state(&c, (0, 10, 1, 9)).is_none());
    }

    #[test]
    fn bucket_spaces_calls_and_honours_backoff() {
        let l = Bucket::new(5.0).unwrap();
        let t = std::time::Instant::now();
        let ms: Vec<u128> = (0..4).map(|_| l.reserve(t).as_millis()).collect();
        assert_eq!(ms, vec![0, 200, 400, 600]);
        let now = std::time::Instant::now();
        l.back_off(now, std::time::Duration::from_secs(3));
        assert!(l.reserve(now) >= std::time::Duration::from_millis(2999));
    }

    #[test]
    fn bucket_fractional_rate_is_shared_across_threads() {
        // 0.8 rps = one token per 1250 ms, never more than 48 per minute.
        let l = std::sync::Arc::new(Bucket::new(0.8).unwrap());
        let t = std::time::Instant::now();
        let mut waits: Vec<u128> = std::thread::scope(|sc| {
            let hs: Vec<_> = (0..4).map(|_| { let l = l.clone(); sc.spawn(move || l.reserve(t).as_millis()) }).collect();
            hs.into_iter().map(|h| h.join().unwrap()).collect()
        });
        waits.sort();
        assert_eq!(waits, vec![0, 1250, 2500, 3750]);
        assert_eq!(l.reserve(t + std::time::Duration::from_secs(60)), std::time::Duration::ZERO);
    }

    #[test]
    fn bucket_rejects_bad_rates() {
        for r in [0.0, -1.0, f64::NAN, f64::INFINITY, 5.01, 1e-20, 0.009] {
            assert!(Bucket::new(r).is_err(), "{r}");
        }
        assert!(Bucket::new(5.0).is_ok() && Bucket::new(0.01).is_ok());
    }

    #[test]
    fn parses_reset_headers() {
        let s = std::time::Duration::from_secs;
        let now = 1_766_300_000_000u64; // unix ms
        let h = |k: &'static str, v: &'static str| move |n: &str| (n == k).then(|| v.to_string());
        assert_eq!(reset_wait(h("x-ratelimit-reset", "42"), now), Some(s(42)));
        assert_eq!(reset_wait(h("x-ratelimit-reset", " 1.2 "), now), Some(std::time::Duration::from_millis(1200)));
        assert_eq!(reset_wait(h("ratelimit-reset", "7"), now), Some(s(7)));
        assert_eq!(reset_wait(h("retry-after", "9"), now), Some(s(9)));
        // epoch seconds and epoch millis become deltas; past resets wait 0
        assert_eq!(reset_wait(h("x-ratelimit-reset", "1766300030"), now), Some(s(30)));
        assert_eq!(reset_wait(h("x-ratelimit-reset", "1766300045000"), now), Some(s(45)));
        assert_eq!(reset_wait(h("x-ratelimit-reset", "1766299990"), now), Some(s(0)));
        // capped, and junk / absent headers fall through to None
        assert_eq!(reset_wait(h("x-ratelimit-reset", "86400"), now), Some(s(HS_RESET_CAP_S)));
        assert_eq!(reset_wait(h("x-ratelimit-reset", "soon"), now), None);
        assert_eq!(reset_wait(h("retry-after", "Wed, 21 Oct 2026 07:28:00 GMT"), now), None);
        assert_eq!(reset_wait(h("x-ratelimit-reset", "-3"), now), None);
        assert_eq!(reset_wait(|_: &str| None, now), None);
        // retry-after wins over x-ratelimit-reset
        let both = |n: &str| match n { "retry-after" => Some("5".into()), "x-ratelimit-reset" => Some("50".into()), _ => None };
        assert_eq!(reset_wait(both, now), Some(s(5)));
    }

    #[test]
    fn retry_waits_for_reset_then_fails_closed() {
        let s = std::time::Duration::from_secs;
        let j = std::time::Duration::from_millis(700);
        let b = s(900);
        // 429: reset header + jitter, else 60 s fallback + jitter
        assert_eq!(retry_wait(true, Some(s(42)), 1, j, s(0), b), Some(s(42) + j));
        assert_eq!(retry_wait(true, None, 1, j, s(0), b), Some(s(60) + j));
        // 429 with a past / zero reset (clock skew) still waits the full fallback window
        assert_eq!(retry_wait(true, Some(s(0)), 1, j, s(0), b), Some(s(60) + j));
        assert_eq!(retry_wait(false, Some(s(0)), 1, std::time::Duration::ZERO, s(0), b), Some(s(0)));
        // 5xx / transport: 2, 4, 8 .. capped 60 s
        let z = std::time::Duration::ZERO;
        let bo: Vec<u64> = (1..=7).map(|n| retry_wait(false, None, n, z, s(0), b).unwrap().as_secs()).collect();
        assert_eq!(bo, vec![2, 4, 8, 16, 32, 60, 60]);
        // budget: a wait that would end past it is refused
        assert_eq!(retry_wait(true, None, 15, j, s(840), b), None);
        assert_eq!(retry_wait(true, None, 14, z, s(840), b), Some(s(60)));
        // a 429 storm with 60 s fallbacks stops after at most 15 tries in 900 s
        let (mut el, mut n) = (z, 0u32);
        while let Some(d) = retry_wait(true, None, n + 1, j, el, b) { el += d; n += 1; }
        assert!(n <= 15 && el <= b, "{n} {el:?}");
    }

    #[test]
    fn refuses_today_and_inverted_range() {
        let d = |s: &str| s.parse::<NaiveDate>().unwrap();
        assert!(validate_range(d("2026-10-01"), d("2026-11-02"), d("2026-11-02")).is_err());
        assert!(validate_range(d("2026-10-05"), d("2026-10-01"), d("2026-11-02")).is_err());
        assert!(validate_range(d("2026-10-01"), d("2026-11-01"), d("2026-11-02")).is_ok());
    }

    fn params() -> Params {
        Params {
            twap_ms: 60_000,
            max_age_ms: 10_000,
            max_dev_bps: 50,
            min_depth: 50_000.0,
            warmup_ms: 300_000,
            min_legs: 1,
            peg: Some((1.0, 10)),
            sanity: None,
            sanity_bridge: None,
            hold_cap_ms: 6 * 3_600_000,
            bridges: std::collections::BTreeMap::new(),
        }
    }

    fn legs(day0: u64) -> Vec<Leg> {
        // Pool a drifts, pool b flat; a goes off-peg (30 bp) mid-day.
        let a = vec![
            (day0, 1.0, 1e6),
            (day0 + 3_600_000, 1.0002, 1e6),
            (day0 + 7_200_000, 1.003, 1e6),
        ];
        let b = vec![(day0 - 3_600_000, 1.0, 2e6)];
        vec![
            Leg {
                id: "a".into(),
                v4: false,
                hooked: false,
                quote_sym: "USDC".into(),
                ev: a,
            },
            Leg {
                id: "b".into(),
                v4: true,
                hooked: false,
                quote_sym: "USDC".into(),
                ev: b,
            },
        ]
    }

    fn tmp(tag: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!(
            "onchain-backfill-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    fn quote_at(day0: u64) -> Quote {
        Quote(vec![(day0 - 3_600_000, 1.0)])
    }

    fn day() -> (NaiveDate, u64) {
        let d: NaiveDate = "2026-10-01".parse().unwrap();
        (d, day_start_ms(d) as u64)
    }

    fn grid(legs: &[Leg], p: &Params, day0: u64) -> (Vec<(u64, IndexRecord)>, GridStats) {
        let id = resolve_ticker_id("USDAT/USD");
        let mut p2 = Params {
            twap_ms: p.twap_ms,
            max_age_ms: p.max_age_ms,
            max_dev_bps: p.max_dev_bps,
            min_depth: p.min_depth,
            warmup_ms: p.warmup_ms,
            min_legs: p.min_legs,
            peg: p.peg,
            sanity: p.sanity,
            sanity_bridge: p.sanity_bridge.clone(),
            hold_cap_ms: p.hold_cap_ms,
            bridges: p.bridges.clone(),
        };
        p2.bridges.insert("USDC".into(), quote_at(day0));
        run_grid(legs, &p2, id, day0, day0 + MS_PER_DAY as u64)
    }

    fn mid(r: &(u64, IndexRecord)) -> f64 {
        let i = r.1.index;
        i.bid
    }

    #[test]
    fn grid_is_deterministic_and_gated() {
        let (_, day0) = day();
        let (r1, _) = grid(&legs(day0), &params(), day0);
        let (r2, _) = grid(&legs(day0), &params(), day0);
        let bytes = |r: &Vec<(u64, IndexRecord)>| {
            r.iter()
                .flat_map(|x| bytemuck::bytes_of(&x.1).to_vec())
                .collect::<Vec<u8>>()
        };
        assert!(!r1.is_empty() && bytes(&r1) == bytes(&r2));
        // first record at day start: the warmup was pre-rolled.
        assert_eq!(r1[0].0, day0);
        assert!((mid(&r1[0]) - 1.0).abs() < 1e-6);
        // no record may leave the 10 bp peg band.
        assert!(r1.iter().all(|r| (mid(r) - 1.0).abs() <= 0.0010 + 1e-9));
    }

    #[test]
    fn flat_market_heartbeats_every_5s_and_reports_held_price() {
        let (_, day0) = day();
        // Fresh events every 60 s keep legs fresh (age <= max_age after warmup
        // roll-in): unchanged mid on the heartbeat tick IS sentinel-flagged.
        let ev: Vec<(u64, f64, f64)> = (0..=(MS_PER_DAY as u64 / 60_000) + 20)
            .map(|k| (day0.saturating_sub(600_000) + k * 60_000, 1.0, 1e6)).collect();
        let flat = vec![Leg { id: "a".into(), v4: false, hooked: false, quote_sym: "USDC".into(), ev }];
        let mut p = params();
        p.hold_cap_ms = 48 * 3_600_000;
        p.max_age_ms = 120_000; // leg events stay <=120 s old at any tick
        let (r, st) = grid(&flat, &p, day0);
        assert!(r.len() > 1 && r.windows(2).all(|w| w[1].0 - w[0].0 == HEARTBEAT_MS));
        assert!(r[1..].iter().all(|x| x.1.index.flags & FLAG_HEARTBEAT_SENTINEL != 0));
        assert_eq!(r[0].1.index.flags & FLAG_HEARTBEAT_SENTINEL, 0);
        assert!(st.held_pct[0] <= 0.1 && st.dropped_pct[0] == 0.0, "fresh legs must not report held: {:?}", st.held_pct);
    }

    #[test]
    fn stale_held_price_is_not_heartbeat_flagged() {
        let (_, day0) = day();
        // Only swap is 1 h before day0, held up to 48 h: legs stale the whole day,
        // so repeated mids must NOT carry the sentinel (continuity-check would excuse them).
        let flat = vec![Leg {
            id: "a".into(), v4: false, hooked: false, quote_sym: "USDC".into(),
            ev: vec![(day0 - 3_600_000, 1.0, 1e6)],
        }];
        let mut p = params();
        p.hold_cap_ms = 48 * 3_600_000;
        let (r, st) = grid(&flat, &p, day0);
        assert!(r.len() > 1);
        assert!(r.iter().all(|x| x.1.index.flags & FLAG_HEARTBEAT_SENTINEL == 0),
            "stale held price must never be sentinel-flagged");
        assert!(st.held_pct[0] > 99.9 && st.dropped_pct[0] == 0.0);
    }

    #[test]
    fn sentinel_stops_when_legs_go_stale_midday() {
        let (_, day0) = day();
        // Fresh events for the first hour, then nothing: rows while fresh may be
        // flagged, rows after max_age must not be (checker would excuse them).
        let ev: Vec<(u64, f64, f64)> = (0..60u64).map(|k| (day0 + k * 60_000, 1.0, 1e6)).collect();
        let flat = vec![Leg { id: "a".into(), v4: false, hooked: false, quote_sym: "USDC".into(), ev }];
        let mut p = params();
        p.hold_cap_ms = 48 * 3_600_000;
        p.max_age_ms = 120_000;
        let (r, _) = grid(&flat, &p, day0);
        let stale_from = day0 + 3_600_000 + 120_000;
        let flagged_early = r.iter().filter(|x| x.0 < day0 + 3_600_000 && x.1.index.flags & FLAG_HEARTBEAT_SENTINEL != 0).count();
        let flagged_stale = r.iter().filter(|x| x.0 > stale_from && x.1.index.flags & FLAG_HEARTBEAT_SENTINEL != 0).count();
        assert!(flagged_early > 0, "fresh held rows should be flagged");
        assert_eq!(flagged_stale, 0, "stale held rows must never be flagged");
    }

    #[test]
    fn hold_cap_drops_a_silent_leg() {
        let (_, day0) = day();
        let one = vec![Leg {
            id: "a".into(),
            v4: false,
            hooked: false,
                quote_sym: "USDC".into(),
            ev: vec![(day0 - 3_600_000, 1.0, 1e6)],
        }];
        let mut p = params();
        p.hold_cap_ms = 2 * 3_600_000;
        let (r, st) = grid(&one, &p, day0);
        // alive until 1 h into the day, then dropped (no leg => no composite).
        assert!(r.iter().all(|x| x.0 <= day0 + 3_600_000));
        assert!(st.dropped_pct[0] > 90.0);
    }

    #[test]
    fn static_band_gates_a_peg_less_asset() {
        let (_, day0) = day();
        let mk = |px: f64| {
            vec![Leg {
                id: "a".into(),
                v4: false,
                hooked: false,
                quote_sym: "USDC".into(),
                ev: vec![(day0 - 3_600_000, px, 1e6)],
            }]
        };
        let mut p = params();
        (p.peg, p.sanity) = (None, Some(RATE_SANITY));
        assert!(!grid(&mk(1.18), &p, day0).0.is_empty());
        assert!(grid(&mk(0.95), &p, day0).0.is_empty());
        assert!(grid(&mk(1.5), &p, day0).0.is_empty());
    }

    #[test]
    fn paginate_walks_to_the_end_and_bails_without_progress() {
        let ok = paginate(0, 10, |c| Ok((vec![c], (c + 4).min(10)))).unwrap();
        assert_eq!(ok, vec![0, 4, 8]);
        let stuck = paginate(0, 10, |c| Ok((vec![c], c)));
        assert!(stuck.unwrap_err().to_string().contains("no progress"));
        assert!(paginate::<u8>(0, 10, |c| Ok((vec![], c.saturating_sub(1)))).is_err());
    }

    #[test]
    fn only_rate_limit_and_server_errors_retry() {
        assert!(retryable(429) && retryable(503) && retryable(408));
        assert!(!retryable(400) && !retryable(401) && !retryable(404));
    }

    #[test]
    fn quote_needs_cover_no_big_gap_and_a_sane_range() {
        let m = 60_000u64;
        let bars = |r: std::ops::Range<u64>, v: f64| r.map(|i| (i * m, v)).collect::<Vec<_>>();
        assert!(Quote::new(bars(10..100, 1.0), 10 * m, 99 * m).is_ok());
        assert!(
            Quote::new(bars(11..100, 1.0), 10 * m, 99 * m).is_err(),
            "starts late"
        );
        assert!(
            Quote::new(bars(10..100, 1.05), 10 * m, 99 * m).is_err(),
            "range"
        );
        let mut gap = bars(10..30, 1.0);
        gap.extend(bars(40..100, 1.0));
        assert!(Quote::new(gap, 10 * m, 99 * m).is_err(), "gap");
        assert!(
            Quote::new(bars(10..50, 1.0), 10 * m, 99 * m).is_err(),
            "ends early"
        );
    }

    #[allow(clippy::type_complexity)]
    fn wd(
        root: &Path,
        id: u64,
        recs: &[(u64, IndexRecord)],
        d: NaiveDate,
        to: NaiveDate,
        force: bool,
        prune: bool,
    ) -> Result<(Vec<(NaiveDate, PathBuf)>, Vec<NaiveDate>)> {
        write_days(
            root,
            "USDAT/USD",
            id,
            "USDAT",
            recs,
            d,
            to,
            force,
            prune,
            |sh, sk| Ok(json!({"shards": sh, "skipped": sk.len()})),
        )
    }

    fn recs_for(day0: u64) -> Vec<(u64, IndexRecord)> {
        grid(&legs(day0), &params(), day0).0
    }

    #[test]
    fn e2e_writes_shard_manifest_and_refuses_overwrite() {
        let (d, day0) = day();
        let id = resolve_ticker_id("USDAT/USD");
        let recs = recs_for(day0);
        let root = tmp("e2e");
        let (w, skipped) = wd(&root, id, &recs, d, d, false, false).unwrap();
        assert!(skipped.is_empty() && w.len() == 1);
        let bytes = std::fs::read(&w[0].1).unwrap();
        assert_eq!(bytes.len(), recs.len() * 56);
        let back: &[IndexRecord] = bytemuck::cast_slice(&bytes);
        let (t, f) = {
            let i = back[0].index;
            (i.ticker, i.flags)
        };
        assert_eq!(t, id);
        assert_eq!(
            f,
            FLAG_HISTORICAL_BACKFILL | FLAG_NO_BOOK | FLAG_CONF_ACTIVE
        );
        assert!(manifest_path(&idx_dir(&root, id)).exists());
        assert!(wd(&root, id, &recs, d, d, false, false).is_err());
        assert!(wd(&root, id, &recs, d, d, true, false).is_ok());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn force_keeps_a_rowless_day_unless_pruned_and_a_failed_run_touches_nothing() {
        let (d, day0) = day();
        let d2 = d.succ_opt().unwrap();
        let id = resolve_ticker_id("USDAT/USD");
        let recs = recs_for(day0); // rows on d only
        let root = tmp("stale");
        wd(&root, id, &recs, d, d, false, false).unwrap();
        let dir = idx_dir(&root, id);
        let stale = shard_path(&dir, d2, "idx");
        std::fs::write(&stale, [0u8; 56]).unwrap();
        let before = std::fs::read(shard_path(&dir, d, "idx")).unwrap();
        // empty --force run: error, every old shard, manifest and sidecar untouched
        assert!(wd(&root, id, &[], d, d2, true, true)
            .unwrap_err()
            .to_string()
            .contains("nothing written"));
        assert!(stale.exists());
        assert_eq!(std::fs::read(shard_path(&dir, d, "idx")).unwrap(), before);
        assert!(std::fs::read_dir(&dir).unwrap().all(|e| !e
            .unwrap()
            .file_name()
            .to_string_lossy()
            .ends_with(".tmp")));
        // --force without --prune-empty keeps the stale row-less day
        let (w, skipped) = wd(&root, id, &recs, d, d2, true, false).unwrap();
        assert_eq!((w.len(), skipped.clone()), (1, vec![d2]));
        assert!(stale.exists());
        // --prune-empty removes it and the manifest follows
        wd(&root, id, &recs, d, d2, true, true).unwrap();
        assert!(!stale.exists());
        let m = read_manifest(&manifest_path(&dir)).unwrap().unwrap();
        assert_eq!(m.shards.len(), 1);
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn a_failing_sidecar_leaves_no_shard_and_no_tmp() {
        let (d, day0) = day();
        let id = resolve_ticker_id("USDAT/USD");
        let root = tmp("fail");
        let r = write_days(
            &root,
            "USDAT/USD",
            id,
            "USDAT",
            &recs_for(day0),
            d,
            d,
            false,
            false,
            |_, _| Err(anyhow!("boom")),
        );
        assert!(r.is_err());
        let dir = idx_dir(&root, id);
        assert!(list_shards(&dir, "idx").unwrap().is_empty());
        assert!(std::fs::read_dir(&dir).unwrap().all(|e| !e
            .unwrap()
            .file_name()
            .to_string_lossy()
            .ends_with(".tmp")));
        assert!(!manifest_path(&dir).exists());
        let _ = std::fs::remove_dir_all(&root);
    }

    #[test]
    fn counts_and_sparse_gates() {
        let ok = Counts {
            total: 200,
            usable: 150,
            parse_dropped: 2,
            skipped: 48,
        };
        assert!(check_counts("x", &ok).is_ok());
        assert!(check_counts(
            "x",
            &Counts {
                total: 5,
                usable: 0,
                parse_dropped: 0,
                skipped: 5
            }
        )
        .is_err());
        assert!(check_counts(
            "x",
            &Counts {
                total: 100,
                usable: 90,
                parse_dropped: 2,
                skipped: 8
            }
        )
        .is_err());
        let st = GridStats {
            held_pct: vec![0.0],
            dropped_pct: vec![30.0],
        };
        let ids = vec!["a".to_string()];
        assert!(check_sparse(&ids, &st, false).is_err() && check_sparse(&ids, &st, true).is_ok());
    }

    #[test]
    fn rpc_answers_need_two_agreeing_32_byte_words() {
        let a = format!("0x{:064x}", 6);
        let b = format!("0x{:064x}", 18);
        assert_eq!(
            agree(&[a.clone(), b.clone(), a.clone()], 2),
            Some(a.clone())
        );
        assert_eq!(agree(&[a.clone(), b], 2), None);
        assert_eq!(agree(&[a.clone()], 1), Some(a));
        assert_eq!(
            agree(&["0x06".into(), "0x06".into()], 2),
            None,
            "short words"
        );
    }

    fn usdc_leg(ev: Vec<(u64, f64, f64)>) -> Vec<Leg> {
        vec![Leg { id: "a".into(), v4: false, hooked: false, quote_sym: "USDC".into(), ev }]
    }

    /// Prod USDC/USD (1 s fixture) around the 4 minutes the 12-21 r2 probe failed on
    /// USDTB/OUSD/MUSD/SYRUPUSDC alike: (bridge, grid from, grid end, [(minute, reference bp)]).
    fn usdc_1218_windows() -> Vec<(Quote, u64, u64, Vec<(u64, f64)>)> {
        let p = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/usdc-usd-1218-4min.csv");
        let rows: Vec<(u64, f64)> = std::fs::read_to_string(&p)
            .unwrap()
            .lines()
            .filter(|l| l.starts_with("r,"))
            .map(|l| {
                let f: Vec<&str> = l.split(',').collect();
                (f[1].parse().unwrap(), f[2].parse().unwrap())
            })
            .collect();
        let d = day_start_ms("2026-12-18".parse().unwrap()) as u64;
        let hm = |h: u64, m: u64| d + (h * 60 + m) * 60_000;
        [
            (hm(7, 50), hm(8, 30), vec![(hm(8, 8), -1.274), (hm(8, 9), 0.939)]),
            (hm(21, 25), hm(22, 15), vec![(hm(21, 45), -0.947), (hm(21, 57), 1.451)]),
        ]
        .into_iter()
        .map(|(from, end, mins)| {
            let w: Vec<(u64, f64)> = rows.iter().copied().filter(|r| r.0 + 600_000 >= from && r.0 <= end + 300_000).collect();
            (Quote::new_band(per_second(w), from - 360_000, end, 0.98, 1.02).unwrap(), from, end, mins)
        })
        .collect()
    }

    /// 12-18 08:07/08:08/21:44/21:56: flat USDC pools, prod USDC/USD moving ~1 bp. The old
    /// conversion (1-min USDC-USD marks folded into the 60 s TWAP) reproduces the r2 probe
    /// failure (checked +1.07 vs reference -1.27 bp: > 2.05 bp); the same-source conversion
    /// (TWAP in USDC, x the NXR USDC/USD mid at t) leaves no residual on any minute.
    #[test]
    fn same_source_bridge_passes_the_four_shared_1218_stable_minutes() {
        // K=10 x the r2 probe's sigma (USDC/USD 12-15..18) over 60 s: 2.047 bp.
        let thr = 10.0 * 0.000_776_767_254_854_302_4 * (1.0f64 / 1440.0).sqrt();
        let pool = 1.000_03;
        let id = resolve_ticker_id("USDTB/USD");
        let at = |r: &[(u64, IndexRecord)], t: u64| mid(&r[r.partition_point(|x| x.0 <= t) - 1]);
        for (q, from, end, mins) in usdc_1218_windows() {
            let start = from - 360_000;
            let res = |r: &[(u64, IndexRecord)], m: u64| (at(r, m) / at(r, m - 60_000)).ln() - (q.at(m) / q.at(m - 60_000)).ln();
            let mut p = params();
            p.bridges.insert("USDC".into(), q.clone());
            let (new, _) = run_grid(&usdc_leg(vec![(start - 1000, pool, 1e6)]), &p, id, from, end);
            // Old: each minute's first USDC-USD mark baked into the leg price, then TWAP'd.
            let ev = (start / 1000..end / 1000).map(|s| (s * 1000, pool * q.at(s * 1000 / 60_000 * 60_000), 1e6)).collect();
            p.bridges.insert("USDC".into(), Quote(vec![(start - 1000, 1.0)]));
            let (old, _) = run_grid(&usdc_leg(ev), &p, id, from, end);
            assert!(!new.is_empty() && !old.is_empty());
            for (m, ref_bps) in &mins {
                let r = (q.at(*m) / q.at(m - 60_000)).ln() * 1e4;
                assert!((r - ref_bps).abs() < 0.01, "fixture is not the incident reference at {m}: {r} vs {ref_bps}");
                assert!(res(&old, *m).abs() > thr, "old folded bridge at {m}: {} bp", res(&old, *m) * 1e4);
            }
            let mut m = from + 60_000;
            while m < end {
                assert!(res(&new, m).abs() < 1e-9, "same-source residual at {m}: {} bp", res(&new, m) * 1e4);
                m += 60_000;
            }
        }
    }

    /// The bridge ids are the jump references of the gapfill ref map (USDC/USD for the stables,
    /// ETH/USD for the ETH wrappers): same series, not a look-alike.
    #[test]
    fn bridge_series_are_the_reference_series() {
        assert_eq!(nxr_sdk::try_resolve_ticker_id("USDC/USD"), Some(452_687_840_255_410_176));
        assert_eq!(nxr_sdk::try_resolve_ticker_id("ETH/USD"), Some(438_724_042_582_654_976));
    }

    #[test]
    fn load_bridge_keeps_the_last_mark_of_each_second() {
        let root = tmp("bridge");
        let id = nxr_sdk::try_resolve_ticker_id("USDC/USD").unwrap();
        let (d, day0) = day();
        let rec = |ts: u64, px: f64| {
            let header = MitchHeader::new(message_type::INDEX, 0, mitch::timestamp::from_epoch_ms(ts as i64), 1);
            IndexRecord { header, index: Index::new(id, px, px, 0, 0, 0, 1, 0, 1, 0) }
        };
        // 2 marks a second (at +200 ms and +700 ms), plus one exactly on each whole second.
        let mut recs = vec![];
        for s in 0..600u64 {
            let t = day0 + s * 1000;
            recs.push(rec(t, 1.0 + s as f64 * 1e-6));
            recs.push(rec(t + 200, 1.0 + s as f64 * 1e-6 + 1e-7));
            recs.push(rec(t + 700, 1.0 + s as f64 * 1e-6 + 2e-7));
        }
        let dir = idx_dir(&root, id);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(shard_path(&dir, d, "idx"), bytemuck::cast_slice(&recs)).unwrap();
        let q = load_bridge(&root, "USDC", day0, day0 + 599_000, day0, 0.98, 1.02).unwrap();
        for s in 1..599u64 {
            // On the 1 s grid the kept mark is the last at or before t (the one exactly at t,
            // not t - 300 ms): continuity-check's mid_at(reference, t).
            let t = day0 + s * 1000;
            assert!((q.at(t) - (1.0 + s as f64 * 1e-6)).abs() < 1e-12, "{s}");
        }
        // Same-ts marks: the later one wins.
        assert_eq!(per_second(vec![(1000, 1.0), (1000, 2.0), (1500, 3.0), (2000, 4.0)]), vec![(1000, 2.0), (2000, 4.0)]);
        assert!(q.0.len() <= 601, "one row per second: {}", q.0.len());
        assert!(load_bridge(&root, "USDC", day0, day0 + 3_600_000, day0, 0.98, 1.02).is_err(), "ends early");
        // r6: one BACKFILL-flagged row anywhere in the loaded days refuses the bridge
        // (provider 0 alone is the live aggregator and stays accepted, as above).
        let mut bf = rec(day0 + 300_500, 1.0);
        bf.index.flags = FLAG_HISTORICAL_BACKFILL | FLAG_NO_BOOK;
        recs.push(bf);
        recs.sort_by_key(|r| r.shard_ts_ms());
        std::fs::write(shard_path(&dir, d, "idx"), bytemuck::cast_slice(&recs)).unwrap();
        let Err(e) = load_bridge(&root, "USDC", day0, day0 + 599_000, day0, 0.98, 1.02) else { panic!("a bridge with a BACKFILL row was accepted") };
        assert!(format!("{e:#}").contains("1 BACKFILL-flagged rows"), "{e:#}");
        std::fs::remove_dir_all(&root).ok();
    }

    #[test]
    fn pool_csv_prices_follow_token_order_and_decimals() {
        // sqrtPriceX96 = 2^96 * sqrt(1.0001) with 6/6 decimals: token1 per token0 = 1.0001.
        let sq = (Q96 * 1.0001f64.sqrt()) as u128;
        let data = hex::decode(v4_data(sq, 1_000_000, 1).trim_start_matches("0x")).unwrap();
        let logs = vec![(Log { block: 1, idx: 0, topics: vec![], data: data.clone() }, 100u64), (Log { block: 2, idx: 0, topics: vec![], data: vec![0; 10] }, 112u64)];
        let (px, bad) = pool_prices(&logs, true, 6, 6);
        assert_eq!(bad, 1);
        assert_eq!(px.len(), 1);
        assert_eq!(px[0].0, 100_000);
        assert!((px[0].1 - 1.0001).abs() < 1e-9, "{px:?}");
        let (inv, _) = pool_prices(&logs, false, 6, 6);
        assert!((inv[0].1 * 1.0001 - 1.0).abs() < 1e-9, "{inv:?}");
        // 18/6 decimals (WETH-like token0 per USDC-like token1): raw ratio scaled by 1e12.
        let (sc, _) = pool_prices(&logs, true, 18, 6);
        assert!((sc[0].1 / 1e12 - 1.0001).abs() < 1e-9, "{sc:?}");
    }

    #[test]
    fn tool_commit_is_stamped_one_token() {
        for v in [TOOL_COMMIT, TOOL_DIRTY] {
            assert!(!v.is_empty() && !v.chars().any(char::is_whitespace), "{v:?}");
        }
    }

    #[test]
    fn eth_call_retries_a_rate_limited_rpc_but_never_a_hard_fault() {
        let a = format!("0x{:064x}", 18);
        // 12-21 WEETH: rpc 1 answers 429 once, then agrees -> one backoff, answer.
        let mut asked = vec![0u32; 2];
        let mut slept = vec![];
        let r = agree_retrying(2, 2, ETH_CALL_ROUNDS, |i| {
            asked[i] += 1;
            if i == 1 && asked[1] == 1 { Ans::Retry } else { Ans::Word(a.clone()) }
        }, |r| slept.push(r));
        assert_eq!(r, Some(a.clone()));
        assert_eq!((asked, slept), (vec![1, 2], vec![1]), "rpc 0 is not asked again");
        // a hard fault (404) is not retried.
        let mut slept = 0;
        let r = agree_retrying(2, 2, ETH_CALL_ROUNDS, |i| if i == 0 { Ans::Word(a.clone()) } else { Ans::Fail }, |_| slept += 1);
        assert_eq!((r, slept), (None, 0));
        // a persistent 429 fails closed after the round budget.
        let (mut n, mut slept) = (0, 0);
        let r = agree_retrying(2, 2, ETH_CALL_ROUNDS, |i| { n += 1; if i == 0 { Ans::Word(a.clone()) } else { Ans::Retry } }, |_| slept += 1);
        assert_eq!((r, n, slept), (None, 1 + ETH_CALL_ROUNDS, ETH_CALL_ROUNDS - 1));
        // two answers that disagree never pass.
        let b = format!("0x{:064x}", 6);
        let r = agree_retrying(2, 2, ETH_CALL_ROUNDS, |i| Ans::Word(if i == 0 { a.clone() } else { b.clone() }), |_| {});
        assert_eq!(r, None);
    }

    #[test]
    fn refuses_a_held_writer_lock_a_symlink_and_a_live_dir() {
        let (d, day0) = day();
        let id = resolve_ticker_id("USDAT/USD");
        let recs = recs_for(day0);
        // writer lock held elsewhere
        let root = tmp("lock");
        let dir = idx_dir(&root, id);
        std::fs::create_dir_all(&dir).unwrap();
        let _held = nxr_sdk::shard::acquire_idx_writer_lock(&dir).unwrap();
        let e = wd(&root, id, &recs, d, d, false, false).unwrap_err();
        assert!(e.to_string().contains("writer lock"), "{e}");
        // symlinked ticker dir
        let root2 = tmp("link");
        let real = tmp("real");
        std::fs::create_dir_all(root2.join("indexes")).unwrap();
        std::os::unix::fs::symlink(&real, idx_dir(&root2, id)).unwrap();
        let e = wd(&root2, id, &recs, d, d, false, false).unwrap_err();
        assert!(e.to_string().contains("symlink"), "{e}");
        // a shard dated today marks a live dir
        let root3 = tmp("live");
        let dir3 = idx_dir(&root3, id);
        std::fs::create_dir_all(&dir3).unwrap();
        let today = Utc::now().date_naive();
        std::fs::write(shard_path(&dir3, today, "idx"), [0u8; 56]).unwrap();
        assert!(precheck(&root3, id, "USDAT", d, d, false, today).is_err());
        // an existing sidecar blocks without --force
        let root4 = tmp("side");
        std::fs::write(sidecar_path(&root4, "USDAT"), "{}").unwrap();
        assert!(precheck(&root4, id, "USDAT", d, d, false, today).is_err());
        assert!(precheck(&root4, id, "USDAT", d, d, true, today).is_ok());
        for r in [root, root2, real, root3, root4] {
            let _ = std::fs::remove_dir_all(r);
        }
    }

    #[test]
    fn shipped_config_selects_the_manifest_assets_pools() {
        let p = Path::new(env!("CARGO_MANIFEST_DIR")).join("../config.yml");
        let Ok(sec) = load_section(&p) else { return };
        // Eligible = V3|V4|Curve, non-SVM, no via-chain (counts from config.yml at 12-18; update when pools change).
        // OUSD 1: nx-rates main holds the Base v4 pool 1609 (commented out 12-13, cfg 51395e6b).
        for (asset, n) in [("MUSD",2),("SYRUPUSDC",2),("USDAT",2),("GHO",4),("AUSD",3),("CBBTC",21),("USDTB",1),("CRVUSD",2),("DOLA",2),("FRXUSD",4),("OUSD",1),("WEETH",5),("WSTETH",6)] {
            let c = sec.pools.iter().filter(|x| {
                x.asset.eq_ignore_ascii_case(asset)
                    && matches!(x.kind, PoolKind::V3 | PoolKind::V4 | PoolKind::Curve)
                    && !x.kind.is_svm() && x.via.is_none()
            }).count();
            assert_eq!(c, n, "{asset}");
        }
        // Every eligible pool's chain must resolve a HyperSync id + (for V4) a PoolManager.
        for x in sec.pools.iter().filter(|x| ASSETS.contains(&x.asset.to_ascii_uppercase().as_str())) {
            if chain_id(&x.chain).is_err() && matches!(x.kind, PoolKind::V3|PoolKind::V4|PoolKind::Curve) && !x.kind.is_svm() {
                panic!("{}:{} chain {} has no HyperSync id", x.asset, x.dex, x.chain);
            }
        }
    }
    #[test]
    fn v3_swap_parses_like_v4() {
        let sqrt = (Q96 * 2.0f64.sqrt()) as u128;
        let (sq, li, ti) = parse_v3_swap(&hex::decode(v4_data(sqrt, 123, 7).trim_start_matches("0x")).unwrap()).unwrap();
        assert_eq!((sq, li, ti), (sqrt, 123, 7));
        // 8-decimal base (cbBTC) vs 6-decimal USDC: price scales by 10^(d1-d0).
        let mut c = pcfg(true); c.d_base = 8; c.d_quote = 6;
        let (p8, _) = v4_state(&c, sq, li, ti).unwrap();
        let c6 = pcfg(true);
        let (p6, _) = v4_state(&c6, sq, li, ti).unwrap();
        assert!((p8 / p6 - 100.0).abs() < 1e-6, "{p8} vs {p6}");
    }

    #[test]
    fn shared_event_topics_match_the_canonical_weights_topics() {
        assert_eq!(
            topic0(V3_SWAP),
            "0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67"
        );
        assert_eq!(
            topic0(V3_SWAP_PCS),
            "0x19b47279256b2a23a1665c810c8d55a1758940ee09377d4f8d26497a3577dc83"
        );
        assert_eq!(
            topic0(V4_SWAP),
            "0x40e9cecb9f5f1f1c5b9c97dec2917b7ee92e57ba5563708daca94dd84ad7112f"
        );
        assert_eq!(
            topic0(CURVE_XCH),
            "0x8b3e96f2b889fa771c53c981b40daf005f63f637f1869f707052d15a3dd97140"
        );
    }

    #[test]
    fn wrapper_ratio_band_lets_eth_wrappers_publish() {
        let (_, day0) = day();
        let mk = |ratio: f64, eth_usd: f64| {
            let l = vec![Leg {
                id: "a".into(),
                v4: false,
                hooked: false,
                quote_sym: "ETH".into(),
                ev: vec![(day0 - 3_600_000, ratio, 1e6)],
            }];
            let mut p = params();
            (p.peg, p.sanity, p.sanity_bridge) =
                (None, Some(RATE_SANITY), Some("ETH".to_string()));
            let mut bridges = std::collections::BTreeMap::new();
            bridges.insert("ETH".into(), Quote(vec![(day0 - 3_600_000, eth_usd)]));
            p.bridges = bridges;
            run_grid(&l, &p, resolve_ticker_id("WSTETH/USD"), day0, day0 + 3600_000)
        };
        // wstETH trades ~1.25 ETH (mid ~3750 USD); a USD-mid band (1.0..1.3) would never pass it.
        assert!(!mk(1.25, 3000.0).0.is_empty(), "1.25 ETH ratio must pass");
        assert!(mk(1.40, 3000.0).0.is_empty(), "1.40 ETH ratio must fail");
        // The same ratio in USD (1.25) passes the old band too, so the bridge ratio is the real test.
        assert!(!mk(1.05, 3000.0).0.is_empty());
    }

}
