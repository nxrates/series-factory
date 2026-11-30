//! `basis-from-onchain` — rebuild the WBTC/BTC and cbBTC/BTC basis for a window
//! from on-chain pool swaps (HyperSync) and compose it with the stored BTC
//! series into candidate `WBTC-USD` / `CBBTC-USD` records.
//!
//! Pools are the config's own `onchain.pools` wrapper/USD-stable legs for the
//! asset (V3/V4, quote USDC/USDT, deepest first by config order), read through
//! the chain's HyperSync endpoint. `WBTC/cbBTC vs BTC` is measured as
//! `wrapper_pool_price / stored_BTC_mid - 1`; the candidate mid is
//! `stored_BTC_mid x (1 + basis)`. The quote stable is read at 1 USD (the same
//! convention as the config's `anchor: BTC/USDC`). The key is read from
//! `HYPERSYNC_API_KEY` by name and never printed.
//!
//! ```text
//! HYPERSYNC_API_KEY=... basis-from-onchain --config config.yml --asset WBTC \
//!     --from 2026-11-19 --to 2026-11-22 --btc-dir btc --out-root candidates
//! ```
use anyhow::{anyhow, bail, Context, Result};
use chrono::NaiveDate;
use clap::Parser;
use mitch::common::message_type;
use mitch::header::MitchHeader;
use mitch::index::Index;
use mitch::timestamp::from_epoch_ms;
use nxr_onchain::registry::{load_section, PoolDesc, PoolKind};
use nxr_sdk::ipc::record::IndexRecord;
use nxr_sdk::shard::{
    day_start_ms, list_shards, read_shard_aligned, write_shard_atomic, ShardRecord, MS_PER_DAY,
    FLAG_HISTORICAL_BACKFILL, FLAG_NO_BOOK,
};
use series_factory::basis::{
    base_is_token0, basis_of, compose, median, price_as_of, swap_price, token_decimals,
};
use series_factory::idx_splice::FLAG_ONCHAIN_BASIS;
use sha3::{Digest, Keccak256};
use std::collections::HashMap;
use std::path::PathBuf;

/// Owner cap on total HyperSync requests per second (kept below it).
const HS_RPS: u32 = 3;
const V3_SWAP: &str = "Swap(address,address,int256,int256,uint160,uint128,int24)";
const V4_SWAP: &str = "Swap(bytes32,address,int128,int128,uint160,uint128,int24,uint24)";

#[derive(Parser, Debug)]
#[command(about = "Generate WBTC-USD/CBBTC-USD candidates from on-chain swap basis x stored BTC.")]
struct Args {
    #[arg(long)]
    config: PathBuf,
    /// WBTC or CBBTC.
    #[arg(long)]
    asset: String,
    /// Served ticker to emit (default `<ASSET>-USD`).
    #[arg(long)]
    ticker: Option<String>,
    #[arg(long)]
    from: NaiveDate,
    #[arg(long)]
    to: NaiveDate,
    /// Directory of stored BTC/USD day shards (`<YYYY-MM-DD>.idx`).
    #[arg(long)]
    btc_dir: PathBuf,
    /// Candidate output root; writes `<root>/indexes/<ticker_id>/<day>.idx`.
    #[arg(long)]
    out_root: PathBuf,
    /// Candidate grid step. 200 ms matches the live composite cadence.
    #[arg(long, default_value_t = 200)]
    step_ms: i64,
    /// A pool print older than this is not used.
    #[arg(long, default_value_t = 6)]
    max_stale_hours: u64,
    /// A stored BTC record older than this at the candidate ts is skipped.
    #[arg(long, default_value_t = 5_000)]
    max_btc_age_ms: i64,
    /// Use at most this many configured pools (deepest first by config order).
    #[arg(long, default_value_t = 6)]
    max_pools: usize,
    /// Replace existing candidate shards.
    #[arg(long)]
    force: bool,
}

#[derive(Debug, Clone)]
struct Log {
    block: u64,
    idx: u64,
    data: Vec<u8>,
}

fn qty(v: &serde_json::Value) -> Option<u64> {
    match v {
        serde_json::Value::Number(n) => n.as_u64(),
        serde_json::Value::String(s) => match s.strip_prefix("0x") {
            Some(h) => u64::from_str_radix(h, 16).ok(),
            None => s.parse().ok(),
        },
        _ => None,
    }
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

fn hs_chain(chain: &str) -> Option<u64> {
    Some(match chain {
        "ethereum" => 1,
        "optimism" => 10,
        "bsc" => 56,
        "unichain" => 130,
        "polygon" => 137,
        "monad" => 143,
        "base" => 8453,
        "arbitrum" => 42161,
        "avalanche" => 43114,
        _ => return None,
    })
}

fn pool_manager(chain: &str) -> Option<&'static str> {
    Some(match chain {
        "ethereum" => "0x000000000004444c5dc75cb358380d2e3de08a90",
        "base" => "0x498581ff718922c3f8e6a244956af099b2652b2b",
        "arbitrum" => "0x360e68faccca8ca495c1b759fd9eee466db9fb32",
        "optimism" => "0x9a13f98cb987694c9f086b1f5eb990eea8264ec3",
        "unichain" => "0x1f98400000000000000000000000000000000004",
        "monad" => "0x188d586ddcf52439676ca21a244753fa19f9ea8e",
        _ => return None,
    })
}

// ---------- HyperSync ----------

struct Limiter {
    gap: std::time::Duration,
    next: std::sync::Mutex<std::time::Instant>,
}

impl Limiter {
    fn new(per_sec: u32) -> Self {
        Self {
            gap: std::time::Duration::from_millis(1000 / per_sec as u64),
            next: std::sync::Mutex::new(std::time::Instant::now()),
        }
    }
    fn reserve(&self) -> std::time::Duration {
        let mut n = self.next.lock().unwrap();
        let at = (*n).max(std::time::Instant::now());
        *n = at + self.gap;
        at - std::time::Instant::now()
    }
    fn wait(&self) {
        std::thread::sleep(self.reserve());
    }
    fn back_off(&self, d: std::time::Duration) {
        let mut n = self.next.lock().unwrap();
        *n = (*n).max(std::time::Instant::now() + d);
    }
}

struct Hs {
    key: String,
    agent: ureq::Agent,
    lim: Limiter,
}

impl Hs {
    fn new() -> Result<Self> {
        let key =
            std::env::var("HYPERSYNC_API_KEY").map_err(|_| anyhow!("HYPERSYNC_API_KEY unset"))?;
        let agent = ureq::AgentBuilder::new()
            .redirects(0)
            .timeout(std::time::Duration::from_secs(60))
            .build();
        Ok(Self {
            key,
            agent,
            lim: Limiter::new(HS_RPS),
        })
    }

    fn call(
        &self,
        what: &str,
        mut f: impl FnMut() -> Result<ureq::Response, ureq::Error>,
    ) -> Result<serde_json::Value> {
        let mut last = String::new();
        for n in 0..6 {
            if n > 0 {
                self.lim.back_off(std::time::Duration::from_secs(3 * n));
            }
            self.lim.wait();
            match f() {
                Ok(r) => return Ok(serde_json::from_str(&r.into_string()?)?),
                Err(ureq::Error::Status(c, r)) => {
                    if let Some(s) = r.header("retry-after").and_then(|v| v.parse::<u64>().ok()) {
                        self.lim.back_off(std::time::Duration::from_secs(s.min(120)));
                    }
                    if !(matches!(c, 408 | 429) || c >= 500) {
                        bail!("hypersync {what}: http {c}");
                    }
                    last = format!("http {c}");
                }
                Err(_) => last = "transport error".into(),
            }
        }
        bail!("hypersync {what}: {last}")
    }

    fn post(&self, chain: u64, body: &serde_json::Value) -> Result<serde_json::Value> {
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
            &serde_json::json!({"from_block": n, "to_block": n + 1, "include_all_blocks": true,
                    "field_selection": {"block": ["number", "timestamp"]}}),
        )?;
        Ok(r["data"]
            .as_array()
            .into_iter()
            .flatten()
            .flat_map(|p| p["blocks"].as_array().into_iter().flatten())
            .find_map(|b| qty(&b["timestamp"])))
    }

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
        address: &str,
        topic0: &str,
        topic1: Option<&str>,
    ) -> Result<Vec<(Log, u64)>> {
        let sel = if let Some(t1) = topic1 {
            serde_json::json!({"address": [address], "topics": [[topic0], [t1]]})
        } else {
            serde_json::json!({"address": [address], "topics": [[topic0]]})
        };
        let mut cur = from;
        let mut out = vec![];
        while cur < to {
            let r = self.post(
                chain,
                &serde_json::json!({"from_block": cur, "to_block": to, "logs": [sel.clone()],
                        "field_selection": {
                            "log": ["block_number", "log_index", "data"],
                            "block": ["number", "timestamp"]}}),
            )?;
            let (page, next) = parse_response(&r)?;
            out.extend(page);
            if next <= cur {
                bail!("hypersync made no progress at block {cur} (next_block {next}, to {to})");
            }
            cur = next;
        }
        out.sort_by_key(|(l, _)| (l.block, l.idx));
        Ok(out)
    }
}

fn parse_response(resp: &serde_json::Value) -> Result<(Vec<(Log, u64)>, u64)> {
    let mut ts: HashMap<u64, u64> = HashMap::new();
    let mut logs = vec![];
    for page in resp["data"].as_array().into_iter().flatten() {
        for b in page["blocks"].as_array().into_iter().flatten() {
            if let (Some(n), Some(t)) = (qty(&b["number"]), qty(&b["timestamp"])) {
                ts.insert(n, t);
            }
        }
        for l in page["logs"].as_array().into_iter().flatten() {
            let data = l["data"]
                .as_str()
                .and_then(|s| hex::decode(s.trim_start_matches("0x")).ok())
                .unwrap_or_default();
            if let Some(block) = qty(&l["block_number"]) {
                logs.push((
                    Log {
                        block,
                        idx: qty(&l["log_index"]).unwrap_or(0),
                        data,
                    },
                    *ts.get(&block).unwrap_or(&0),
                ));
            }
        }
    }
    let next = qty(&resp["next_block"]).unwrap_or(0);
    Ok((logs, next))
}

// ---------- pools ----------

struct Leg {
    desc: PoolDesc,
    series: Vec<(i64, f64)>,
}

fn select_pools<'a>(pools: &'a [PoolDesc], asset: &str, max: usize) -> Vec<&'a PoolDesc> {
    let mut v: Vec<&PoolDesc> = pools
        .iter()
        .filter(|p| {
            p.asset.eq_ignore_ascii_case(asset)
                && matches!(p.kind, PoolKind::V3 | PoolKind::V4)
                && matches!(p.quote.to_ascii_uppercase().as_str(), "USDC" | "USDT")
                && p.locator().is_some()
                && hs_chain(&p.chain).is_some()
                && p.base_token.as_deref().and_then(token_decimals).is_some()
                && p.quote_token.as_deref().and_then(token_decimals).is_some()
        })
        .collect();
    v.sort_by_key(|p| p.mitch_id.unwrap_or(u16::MAX));
    v.truncate(max);
    v
}

fn fetch_series(hs: &Hs, pool: &PoolDesc, from_ms: i64, end_ms: i64) -> Result<Vec<(i64, f64)>> {
    let chain = hs_chain(&pool.chain).unwrap();
    let (bt, qt) = (
        pool.base_token.as_deref().unwrap_or_default(),
        pool.quote_token.as_deref().unwrap_or_default(),
    );
    let (db, dq) = (
        token_decimals(bt).ok_or_else(|| anyhow!("unknown base decimals {bt}"))?,
        token_decimals(qt).ok_or_else(|| anyhow!("unknown quote decimals {qt}"))?,
    );
    let base_is_t0 = base_is_token0(bt, qt);
    let h = hs.height(chain)?;
    let tip = hs
        .block_ts(chain, h)?
        .ok_or_else(|| anyhow!("no tip on chain {chain}"))?;
    if (tip as i64) * 1000 < end_ms {
        bail!("HyperSync tip of chain {chain} is before --to; data would be truncated");
    }
    let b0 = hs.first_block_at(chain, (from_ms / 1000) as u64, h)?;
    let b1 = hs.first_block_at(chain, (end_ms / 1000) as u64, h)?;
    let t0 = topic0(if pool.kind == PoolKind::V4 {
        V4_SWAP
    } else {
        V3_SWAP
    });
    let (address, t1) = if pool.kind == PoolKind::V4 {
        (
            pool_manager(&pool.chain)
                .ok_or_else(|| anyhow!("no v4 PoolManager for {}", pool.chain))?,
            pool.pool_id.as_deref(),
        )
    } else {
        (
            pool.address
                .as_deref()
                .ok_or_else(|| anyhow!("v3 pool lacks address"))?,
            None,
        )
    };
    let logs = hs.logs(chain, b0, b1, address, &t0, t1)?;
    let mut out = Vec::with_capacity(logs.len());
    for (l, ts) in logs {
        let Some(sqrt) = u128_at(&l.data, 2) else {
            continue;
        };
        if let Some(p) = swap_price(sqrt, db, dq, base_is_t0) {
            out.push(((ts as i64) * 1000, p));
        }
    }
    out.sort_by_key(|(t, _)| *t);
    Ok(out)
}

// ---------- main ----------

fn main() -> Result<()> {
    nxr_sdk::logging::init("info");
    let a = Args::parse();
    let asset = a.asset.to_ascii_uppercase();
    if !matches!(asset.as_str(), "WBTC" | "CBBTC") {
        bail!("--asset must be WBTC or CBBTC");
    }
    if a.to < a.from {
        bail!("--from after --to");
    }
    if a.step_ms <= 0 {
        bail!("--step-ms must be > 0");
    }
    let ticker = a.ticker.clone().unwrap_or_else(|| format!("{asset}-USD"));
    let ticker_id = nxr_sdk::resolve_ticker_id(&ticker.replace('-', "/"));
    let sec = load_section(&a.config)?;
    let pools = select_pools(&sec.pools, &asset, a.max_pools);
    if pools.is_empty() {
        bail!("no V3/V4 {asset} USDC/USDT pools in {}", a.config.display());
    }
    let (from_ms, end_ms) = (day_start_ms(a.from), day_start_ms(a.to) + MS_PER_DAY);
    let max_stale_ms = (a.max_stale_hours as i64) * 3_600_000;

    let mut btc_by_day: HashMap<NaiveDate, Vec<(i64, f64)>> = HashMap::new();
    for (d, p) in list_shards(&a.btc_dir, "idx")? {
        if d < a.from || d > a.to {
            continue;
        }
        let mut v: Vec<(i64, f64)> = read_shard_aligned::<IndexRecord>(&p)?
            .iter()
            .filter(|r| r.index.bid.is_finite() && r.index.ask.is_finite())
            .map(|r| (r.shard_ts_ms(), (r.index.bid + r.index.ask) / 2.0))
            .filter(|(_, m)| m.is_finite() && *m > 0.0)
            .collect();
        v.sort_by_key(|(t, _)| *t);
        btc_by_day.insert(d, v);
    }
    if btc_by_day.is_empty() {
        bail!(
            "no BTC shards for {}..{} under {}",
            a.from,
            a.to,
            a.btc_dir.display()
        );
    }

    let hs = Hs::new()?;
    let mut legs: Vec<Leg> = vec![];
    for p in pools.iter() {
        let series = fetch_series(&hs, p, from_ms, end_ms)
            .with_context(|| format!("fetch {}:{}", p.chain, p.locator().unwrap_or("")))?;
        if series.is_empty() {
            eprintln!(
                "warning: no swaps for {}:{}; pool skipped",
                p.chain,
                p.locator().unwrap_or("")
            );
            continue;
        }
        eprintln!(
            "pool {}:{} {} ({}) -> {} swaps",
            p.chain,
            p.dex,
            p.locator().unwrap_or(""),
            p.mitch_id
                .map(|m| m.to_string())
                .unwrap_or_else(|| "-".into()),
            series.len()
        );
        legs.push(Leg {
            desc: (*p).clone(),
            series,
        });
    }
    if legs.is_empty() {
        bail!("no usable pool swaps in the window");
    }

    let mut day = a.from;
    let mut total = 0usize;
    let out_dir = a.out_root.join("indexes").join(ticker_id.to_string());
    let meta_path = a.out_root.join(format!("basis-from-onchain.{asset}.json"));
    while day <= a.to {
        let ds = day_start_ms(day);
        let de = ds + MS_PER_DAY;
        let btc_day = btc_by_day.get(&day).map(Vec::as_slice).unwrap_or(&[]);
        let mut recs: Vec<IndexRecord> = vec![];
        let mut ts = ds;
        while ts < de {
            if let Some(btc_mid) = price_as_of(btc_day, ts, a.max_btc_age_ms) {
                let prices: Vec<f64> = legs
                    .iter()
                    .filter_map(|l| price_as_of(&l.series, ts, max_stale_ms))
                    .collect();
                if let Some(wrapper_usd) = median(&prices) {
                    if let Some(basis) = basis_of(wrapper_usd, btc_mid) {
                        if let Ok(mid) = compose(btc_mid, basis) {
                            let h = MitchHeader::new(message_type::INDEX, 0, from_epoch_ms(ts), 1);
                            recs.push(IndexRecord::new(
                                h,
                                Index {
                                    ticker: ticker_id,
                                    bid: mid,
                                    ask: mid,
                                    vbid: 0,
                                    vask: 0,
                                    ci: 0,
                                    tick_count: 0,
                                    confidence: 0,
                                    accepted: 1,
                                    rejected: 0,
                                    flags: FLAG_HISTORICAL_BACKFILL
                                        | FLAG_NO_BOOK
                                        | FLAG_ONCHAIN_BASIS,
                                },
                            ));
                        }
                    }
                }
            }
            ts += a.step_ms;
        }
        let path = out_dir.join(format!("{day}.idx"));
        if path.exists() && !a.force {
            bail!("{} exists (--force to replace)", path.display());
        }
        let bytes: Vec<u8> = recs
            .iter()
            .flat_map(|r| bytemuck::bytes_of(r).to_vec())
            .collect();
        write_shard_atomic(&path, &bytes)?;
        println!(
            "day={day} ticker={ticker} id={ticker_id} records={} pools={}",
            recs.len(),
            legs.len()
        );
        total += recs.len();
        day = day.succ_opt().ok_or_else(|| anyhow!("date overflow"))?;
    }

    let meta = serde_json::json!({
        "asset": asset,
        "ticker": ticker,
        "ticker_id": ticker_id,
        "from": a.from.to_string(),
        "to": a.to.to_string(),
        "step_ms": a.step_ms,
        "max_stale_hours": a.max_stale_hours,
        "max_btc_age_ms": a.max_btc_age_ms,
        "basis": "wrapper_pool_price(USD stable read at 1) / stored BTC/USD mid - 1",
        "compose": "stored BTC/USD mid x (1 + basis)",
        "pools": legs.iter().map(|l| serde_json::json!({
            "chain": l.desc.chain,
            "dex": l.desc.dex,
            "kind": format!("{:?}", l.desc.kind),
            "locator": l.desc.locator(),
            "mitch_id": l.desc.mitch_id,
            "swaps": l.series.len(),
        })).collect::<Vec<_>>(),
        "records": total,
        "source": "hypersync",
    });
    std::fs::write(&meta_path, serde_json::to_string_pretty(&meta)?)?;
    println!(
        "wrote {} candidate records; meta {}",
        total,
        meta_path.display()
    );
    Ok(())
}
