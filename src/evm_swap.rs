//! Shared HyperSync log decoding for EVM pool swaps.
//!
//! Extracted from the `onchain-backfill` bin so the basis tools use one strict
//! parser: a log whose block timestamp is missing from the page is an error,
//! never a silent `ts = 0` (that sorted a print to 1970 and dropped it).
use anyhow::{anyhow, Result};
use sha3::{Digest, Keccak256};
use std::collections::HashMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Log {
    pub block: u64,
    pub idx: u64,
    pub topics: Vec<String>,
    pub data: Vec<u8>,
}

pub fn qty(v: &serde_json::Value) -> Option<u64> {
    match v {
        serde_json::Value::Number(n) => n.as_u64(),
        serde_json::Value::String(s) => match s.strip_prefix("0x") {
            Some(h) => u64::from_str_radix(h, 16).ok(),
            None => s.parse().ok(),
        },
        _ => None,
    }
}

pub fn topic0(sig: &str) -> String {
    format!("0x{}", hex::encode(Keccak256::digest(sig.as_bytes())))
}

pub fn word(d: &[u8], i: usize) -> Option<&[u8]> {
    d.get(32 * i..32 * i + 32)
}

pub fn u128_at(d: &[u8], i: usize) -> Option<u128> {
    let w = word(d, i)?;
    w[..16]
        .iter()
        .all(|b| *b == 0)
        .then(|| u128::from_be_bytes(w[16..].try_into().unwrap()))
}

/// Canonically sign-extended 128-bit signed word (int24 / int128).
pub fn i128_at(d: &[u8], i: usize) -> Option<i128> {
    let w = word(d, i)?;
    let v = i128::from_be_bytes(w[16..].try_into().ok()?);
    let fill = if v < 0 { 0xff } else { 0 };
    w[..16].iter().all(|b| *b == fill).then_some(v)
}

/// v4 `Swap` data: (amount0, amount1, sqrtPriceX96, liquidity, tick, fee) -> (sqrt, liquidity, tick).
pub fn parse_v4_swap(d: &[u8]) -> Option<(u128, u128, i32)> {
    Some((
        u128_at(d, 2)?,
        u128_at(d, 3)?,
        i32::try_from(i128_at(d, 4)?).ok()?,
    ))
}

/// Curve `TokenExchange` data: (sold_id, tokens_sold, bought_id, tokens_bought).
pub fn parse_curve(d: &[u8]) -> Option<(i128, u128, i128, u128)> {
    Some((
        i128_at(d, 0)?,
        u128_at(d, 1)?,
        i128_at(d, 2)?,
        u128_at(d, 3)?,
    ))
}

/// One HyperSync response -> (logs with block ts in seconds, next_block).
///
/// Strict: a log without `block_number`/`log_index`, a page without
/// `next_block`, or a log whose block timestamp is absent from the page is an
/// error. Silence here loses swaps from a basis.
pub fn parse_response(resp: &serde_json::Value) -> Result<(Vec<(Log, u64)>, u64)> {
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_block_timestamp_is_an_error() {
        let resp = serde_json::json!({
            "data": [{
                "blocks": [],
                "logs": [{"block_number": 7, "log_index": 0, "data": "0x", "topics": []}]
            }],
            "next_block": 8
        });
        let err = parse_response(&resp).unwrap_err().to_string();
        assert!(err.contains("no timestamp for block 7"), "{err}");
    }

    #[test]
    fn v4_swap_words_decode() {
        let mut d = vec![0u8; 32 * 6];
        d[32 * 2 + 16..32 * 3].copy_from_slice(&(1u128 << 96).to_be_bytes());
        d[32 * 3 + 16..32 * 4].copy_from_slice(&5u128.to_be_bytes());
        d[32 * 4..32 * 4 + 16].fill(0xff);
        d[32 * 4 + 16..32 * 5].copy_from_slice(&(-7i128).to_be_bytes());
        let (sqrt, liq, tick) = parse_v4_swap(&d).unwrap();
        assert_eq!((sqrt, liq, tick), (1 << 96, 5, -7));
    }
}
