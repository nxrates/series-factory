//! Composed wrapper basis: a wrapper/USD pool price over the stored BTC/USD
//! series, producing a wrapper/USD candidate mid.
//!
//! The served WBTC/USD and CBBTC/USD series are CAT-2 measured wraps:
//! `underlying x (1 + basis)`. The basis is a slowly varying, mean-reverting
//! discount; the fast term is BTC. This module owns the pure math (sqrtPrice
//! orientation, as-of lookup, median, compose). Network and config live in
//! `bin/basis_from_onchain.rs`.
use anyhow::{bail, Result};

/// Token decimals for the pools we price (wrapper 8, USD stables 6).
pub fn token_decimals(addr: &str) -> Option<u8> {
    let a = addr.trim_start_matches("0x").to_ascii_lowercase();
    match a.as_str() {
        // WBTC and cbBTC are 8-decimal ERC-20s.
        "2260fac5e5542a773aa44fbcfedf7c193bc2c599"
        | "cbb7c0000ab88b473b1f5afd9ef808440eed33bf"
        | "2f2a2543b76a4166549f7aab2e75bef0aefc5b0f"
        | "0555e30da8f98308edb960aa94c0db47230d2b9c"
        | "68f180fcce6836688e9084f035309e29bf0a2095"
        | "d18b7ec58cdf4876f6afebd3ed1730e4ce10414b" => Some(8),
        // USDC / USDT are 6.
        "a0b86991c6218b36c1d19d4a2e9eb0ce3606eb48"
        | "dac17f958d2ee523a2206206994597c13d831ec7"
        | "833589fcd6edb6e08f4c7c32d4f71b54bda02913"
        | "af88d065e77c8cc2239327c5edb3a432268e5831"
        | "0b2c639c533813f4aa9d7837caf62653d097ff85"
        | "754704bc059f8c67012fed69bc8a327a5aafb603" => Some(6),
        _ => None,
    }
}

/// `token0`/`token1` orientation from addresses (Uniswap orders by address).
pub fn base_is_token0(base: &str, quote: &str) -> bool {
    base.trim_start_matches("0x")
        .to_ascii_lowercase()
        < quote.trim_start_matches("0x").to_ascii_lowercase()
}

/// Base-in-quote price for a swap's `sqrtPriceX96`, given token decimals.
pub fn swap_price(
    sqrt_px96: u128,
    dec_base: u8,
    dec_quote: u8,
    base_is_t0: bool,
) -> Option<f64> {
    let (d0, d1) = if base_is_t0 {
        (dec_base, dec_quote)
    } else {
        (dec_quote, dec_base)
    };
    nxr_onchain::pool::v3_price_sqrtpx96(sqrt_px96, d0, d1, base_is_t0)
}

/// Price at `ts` from a ts-ascending series: the last observation at or before
/// `ts`, no older than `max_age_ms`.
pub fn price_as_of(series: &[(i64, f64)], ts: i64, max_age_ms: i64) -> Option<f64> {
    let i = series.partition_point(|(t, _)| *t <= ts);
    if i == 0 {
        return None;
    }
    let (t, p) = series[i - 1];
    (ts - t <= max_age_ms && p.is_finite() && p > 0.0).then_some(p)
}

/// Lower median of a set of finite positive prices.
pub fn median(prices: &[f64]) -> Option<f64> {
    let mut v: Vec<f64> = prices.iter().copied().filter(|p| p.is_finite() && *p > 0.0).collect();
    if v.is_empty() {
        return None;
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    Some(v[(v.len() - 1) / 2])
}

/// Measured basis at a stored BTC record: wrapper pool price over the stored
/// BTC/USD mid, minus one. This is the `wrapper` leg's discount factor.
pub fn basis_of(wrapper_usd: f64, btc_mid: f64) -> Option<f64> {
    if !(wrapper_usd.is_finite() && wrapper_usd > 0.0) {
        return None;
    }
    if !(btc_mid.is_finite() && btc_mid > 0.0) {
        return None;
    }
    Some(wrapper_usd / btc_mid - 1.0)
}

/// Compose the served wrapper mid: the stored (fast) BTC series times the
/// measured basis.
pub fn compose(btc_mid: f64, basis: f64) -> Result<f64> {
    if !(btc_mid.is_finite() && btc_mid > 0.0) {
        bail!("btc mid must be finite and positive: {btc_mid}");
    }
    if !basis.is_finite() {
        bail!("basis must be finite: {basis}");
    }
    let mid = btc_mid * (1.0 + basis);
    if !(mid.is_finite() && mid > 0.0) {
        bail!("composed mid is not finite/positive: {mid}");
    }
    Ok(mid)
}

/// Linear interpolation of the basis between two edge observations.
pub fn interp_basis(b0: f64, b1: f64, t0: i64, t1: i64, t: i64) -> Option<f64> {
    if t1 <= t0 || t < t0 || t > t1 {
        return None;
    }
    let w = (t - t0) as f64 / (t1 - t0) as f64;
    let b = b0 + (b1 - b0) * w;
    b.is_finite().then_some(b)
}

/// Error of a prediction against a stored mid, in basis points.
pub fn err_bp(pred: f64, stored: f64) -> Option<f64> {
    (pred.is_finite() && stored.is_finite() && stored > 0.0).then(|| (pred / stored - 1.0) * 1e4)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn orientation_and_decimals_follow_address_order() {
        let wbtc = "0x2260fac5e5542a773aa44fbcfedf7c193bc2c599";
        let usdc = "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48";
        assert!(base_is_token0(wbtc, usdc)); // WBTC sorts below USDC
        assert_eq!(token_decimals(wbtc), Some(8));
        assert_eq!(token_decimals(usdc), Some(6));
    }

    #[test]
    fn sqrt_price_is_price_of_base_in_quote() {
        // sqrtP = 2^97 -> (2^97/2^96)^2 = 4 = token1 per token0.
        let sqrt = 1u128 << 97;
        assert_eq!(swap_price(sqrt, 8, 8, false), Some(0.25));
        assert_eq!(swap_price(sqrt, 8, 8, true), Some(4.0));
    }

    #[test]
    fn as_of_respects_staleness_and_order() {
        let s = [(1_000i64, 100.0), (2_000, 101.0)];
        assert_eq!(price_as_of(&s, 1_500, 1_000), Some(100.0));
        assert_eq!(price_as_of(&s, 5_000, 1_000), None);
        assert_eq!(price_as_of(&s, 500, 1_000), None);
    }

    #[test]
    fn median_ignores_bad_values() {
        assert_eq!(median(&[3.0, f64::NAN, 1.0, 2.0, 0.0]), Some(2.0));
        assert_eq!(median(&[]), None);
    }

    #[test]
    fn interpolation_hits_both_edges_and_the_midpoint() {
        assert_eq!(interp_basis(0.001, 0.003, 0, 100, 0), Some(0.001));
        assert_eq!(interp_basis(0.001, 0.003, 0, 100, 100), Some(0.003));
        assert_eq!(interp_basis(0.001, 0.003, 0, 100, 50), Some(0.002));
        assert_eq!(interp_basis(0.001, 0.003, 0, 100, 101), None);
        assert_eq!(interp_basis(0.001, 0.003, 100, 100, 100), None);
    }

    #[test]
    fn error_is_in_basis_points() {
        assert!((err_bp(101.0, 100.0).unwrap() - 100.0).abs() < 1e-9);
        assert!((err_bp(99.0, 100.0).unwrap() + 100.0).abs() < 1e-9);
        assert_eq!(err_bp(1.0, 0.0), None);
    }

    #[test]
    fn compose_is_the_basis_form() {
        // wrapper trades 50 bp under BTC: 100_000 pool price vs BTC 100_500.
        let b = basis_of(100_000.0, 100_500.0).unwrap();
        assert!((b - (100_000.0 / 100_500.0 - 1.0)).abs() < 1e-12);
        let mid = compose(100_500.0, b).unwrap();
        assert!((mid - 100_000.0).abs() < 1e-9);
    }
}
