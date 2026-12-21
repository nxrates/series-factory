//! Runs the `continuity-check` binary end to end on synthetic `.idx` shards:
//! a known-good window (exit 0) and a known-gappy window (exit 1), including the
//! reference jump check and the Curve-only 300 s gap allowance.

use mitch::common::message_type;
use mitch::header::MitchHeader;
use mitch::index::Index;
use nxr_sdk::ipc::record::IndexRecord;
use nxr_sdk::shard::{day_start_ms, idx_dir, shard_path, MS_PER_DAY};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Command;

fn rec(id: u64, ts_ms: i64, price: f64, flags: u8) -> IndexRecord {
    let mut idx = Index::new(id, price, price, 0, 0, 0, 1, 0, 1, 0);
    idx.flags = flags;
    let header = MitchHeader::new(
        message_type::INDEX,
        0,
        mitch::timestamp::from_epoch_ms(ts_ms),
        1,
    );
    IndexRecord { header, index: idx }
}

fn write_day(root: &Path, id: u64, date: &str, recs: &[IndexRecord]) {
    let d = date.parse().unwrap();
    let dir = idx_dir(root, id);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(shard_path(&dir, d, "idx"), bytemuck::cast_slice(recs)).unwrap();
}

fn tmp(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!(
        "continuity-cli-{tag}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn run(args: &[&str]) -> (i32, String) {
    let out = Command::new(env!("CARGO_BIN_EXE_continuity-check"))
        .args(args)
        .output()
        .expect("run continuity-check");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).into_owned(),
    )
}

fn good_root() -> (PathBuf, u64, u64) {
    let root = tmp("good");
    let (id, ref_id) = (901u64, 902u64);
    let day = "2026-12-01";
    let d0 = day_start_ms(day.parse().unwrap());
    let (mut rows, mut refs) = (vec![], vec![]);
    let mut ref_px = 100.0f64;
    for k in 0..(MS_PER_DAY / 60_000) {
        let t = d0 + k * 60_000;
        let (px, flags) = if (600..660).contains(&k) {
            (1.0 + 600.0 * 1e-5, 0x01)
        } else if k >= 660 {
            (1.0 + (600 + k - 659) as f64 * 1e-5, 0)
        } else {
            (1.0 + k as f64 * 1e-5, 0)
        };
        rows.push(rec(id, t, px, flags));
        if k > 0 {
            ref_px *= if k % 2 == 0 { 1.00001 } else { 0.99999 };
        }
        refs.push(rec(ref_id, t, ref_px, 0));
    }
    write_day(&root, id, day, &rows);
    write_day(&root, ref_id, day, &refs);
    (root, id, ref_id)
}

#[test]
fn cli_good_window_exits_zero() {
    let (root, id, ref_id) = good_root();
    let (code, out) = run(&[
        "--data-root", root.to_str().unwrap(),
        "--ticker-id", &id.to_string(),
        "--from", "2026-12-01", "--to", "2026-12-01",
        "--ref-ticker-id", &ref_id.to_string(),
        "--json",
    ]);
    assert_eq!(code, 0, "out={out}");
    assert!(out.contains("\"ok\": true"), "out={out}");
    std::fs::remove_dir_all(&root).ok();
}

#[test]
fn cli_gappy_window_exits_one_and_cli_curve_override_works() {
    let root = tmp("bad");
    let bad = 911u64;
    let curve = 912u64;
    let day = "2026-12-02";
    let d0 = day_start_ms(day.parse().unwrap());
    let mut rows = vec![rec(bad, d0, 1.0, 0)];
    rows.push(rec(bad, d0 + 180_000, 1.0, 0)); // 180 s gap
    rows.push(rec(bad, d0 + 180_000, 1.0, 0)); // duplicate ts
    rows.push(rec(bad, d0 + 120_000, 1.0, 0)); // out of order
    let mut t = d0 + 240_000;
    while t < d0 + MS_PER_DAY {
        rows.push(rec(bad, t, 1.01, 0x01));
        t += 60_000;
    }
    rows.push(rec(bad, d0 + MS_PER_DAY - 1, 1.01, 0x01));
    write_day(&root, bad, day, &rows);
    let (code, out) = run(&[
        "--data-root", root.to_str().unwrap(),
        "--ticker-id", &bad.to_string(),
        "--from", "2026-12-02", "--to", "2026-12-02",
        "--json",
    ]);
    assert_eq!(code, 1, "out={out}");
    assert!(out.contains("\"duplicate_ts\": 1"), "out={out}");
    assert!(out.contains("\"out_of_order\": 1"), "out={out}");
    assert!(out.contains("\"gaps_over_max\": 2"), "out={out}");
    assert!(out.contains("\"ok\": false"), "out={out}");

    // Same 180 s hole with no dup/out-of-order: fails 60 s, passes 300 s Curve-only.
    let mut crows = vec![rec(curve, d0, 1.0, 0x01)];
    let mut t = d0 + 180_000;
    while t < d0 + MS_PER_DAY {
        crows.push(rec(curve, t, 1.0, 0x01));
        t += 60_000;
    }
    crows.push(rec(curve, d0 + MS_PER_DAY - 1, 1.0, 0x01));
    write_day(&root, curve, day, &crows);
    let (code1, out1) = run(&[
        "--data-root", root.to_str().unwrap(),
        "--ticker-id", &curve.to_string(),
        "--from", "2026-12-02", "--to", "2026-12-02",
        "--json",
    ]);
    assert_eq!(code1, 1, "out1={out1}");
    assert!(out1.contains("\"gaps_over_max\": 1"), "out1={out1}");
    let (code2, out2) = run(&[
        "--data-root", root.to_str().unwrap(),
        "--ticker-id", &curve.to_string(),
        "--curve-only-ticker", &curve.to_string(),
        "--from", "2026-12-02", "--to", "2026-12-02",
        "--json",
    ]);
    assert_eq!(code2, 0, "out2={out2}");
    assert!(out2.contains("\"gaps_over_max\": 0"), "out2={out2}");
    assert!(out2.contains("\"ok\": true"), "out2={out2}");
    std::fs::remove_dir_all(&root).ok();
}

#[test]
fn cli_ref_map_skips_missing_refs() {
    let (root, id, _) = good_root();
    let map = root.join("refs.txt");
    std::fs::write(&map, format!("{id}=-\n")).unwrap();
    let (code, out) = run(&[
        "--data-root", root.to_str().unwrap(),
        "--ticker-id", &id.to_string(),
        "--from", "2026-12-01", "--to", "2026-12-01",
        "--ref-map", map.to_str().unwrap(),
        "--json",
    ]);
    assert_eq!(code, 0, "out={out}");
    assert!(out.contains("\"jump\": null"), "out={out}");
    // unused helper reference keeps std map import honest if extended
    let _m: BTreeMap<u64, Option<u64>> = BTreeMap::new();
    std::fs::remove_dir_all(&root).ok();
}

#[test]
fn cli_absent_series_without_range_exits_nonzero() {
    let root = tmp("absent");
    let (code, _out) = run(&[
        "--data-root", root.to_str().unwrap(),
        "--ticker-id", "424242", "--json",
    ]);
    assert_ne!(code, 0, "absent series without range must exit nonzero");
    let (code, out) = run(&[
        "--data-root", root.to_str().unwrap(),
        "--ticker-id", "424242",
        "--from", "2026-12-01", "--to", "2026-12-01", "--json",
    ]);
    assert_eq!(code, 1, "out={out}");
    assert!(out.contains("\"ok\": false"), "out={out}");
    std::fs::remove_dir_all(&root).ok();
}

#[test]
fn cli_jump_step_zero_without_sigma_rejected() {
    let (root, id, ref_id) = good_root();
    let (code, out) = run(&[
        "--data-root", root.to_str().unwrap(),
        "--ticker-id", &id.to_string(),
        "--from", "2026-12-01", "--to", "2026-12-01",
        "--ref-ticker-id", &ref_id.to_string(),
        "--jump-step-ms", "0", "--json",
    ]);
    assert_ne!(code, 0, "step-0 without sigma must be rejected, out={out}");
    let (code, out) = run(&[
        "--data-root", root.to_str().unwrap(),
        "--ticker-id", &id.to_string(),
        "--from", "2026-12-01", "--to", "2026-12-01",
        "--ref-ticker-id", &ref_id.to_string(),
        "--jump-step-ms", "0", "--jump-sigma", "0.01", "--json",
    ]);
    assert_eq!(code, 0, "step-0 with sigma must run, out={out}");
    std::fs::remove_dir_all(&root).ok();
}

#[test]
fn cli_late_reference_exits_one() {
    let root = tmp("lateref");
    let (id, ref_id) = (931u64, 932u64);
    let day = "2026-12-03";
    let d0 = day_start_ms(day.parse().unwrap());
    let mut rows = vec![]; let mut refs = vec![];
    let mut t = d0;
    while t < d0 + MS_PER_DAY {
        rows.push(rec(id, t, 1.0 + (t / 60_000 % 97) as f64 * 1e-5, 0));
        if t >= d0 + 3_600_000 { refs.push(rec(ref_id, t, 100.0, 0)); }
        t += 60_000;
    }
    write_day(&root, id, day, &rows);
    write_day(&root, ref_id, day, &refs);
    let (code, out) = run(&[
        "--data-root", root.to_str().unwrap(),
        "--ticker-id", &id.to_string(),
        "--from", "2026-12-03", "--to", "2026-12-03",
        "--ref-ticker-id", &ref_id.to_string(),
        "--jump-sigma", "0.01", "--json",
    ]);
    assert_eq!(code, 1, "out={out}");
    assert!(out.contains("\"ref_missing\":"), "out={out}");
    assert!(out.contains("\"ok\": false"), "out={out}");
    std::fs::remove_dir_all(&root).ok();
}

#[test]
fn cli_ref_first_row_30s_late_within_tol_exits_zero() {
    // Real 30 s late first ref row (d0+30s extra row, then minute grid from
    // d0+60s). Checked rows track the ref walk exactly; sigma derived.
    // RED before: checked sawtooth-wrap vs +-1bp ref -> jumps_over_k=15.
    let root = tmp("refedge");
    let (id, ref_id) = (941u64, 942u64);
    let day = "2026-12-04";
    let d0 = day_start_ms(day.parse().unwrap());
    let (mut rows, mut refs) = (vec![], vec![]);
    let walk = |k: i64| -> f64 { if k % 2 == 0 { 1.00001 } else { 0.99999 } };
    let mut px = 1.0f64;
    for k in 0..(MS_PER_DAY / 60_000) {
        if k > 0 { px *= walk(k); }
        rows.push(rec(id, d0 + k * 60_000, px, 0));
    }
    refs.push(rec(ref_id, d0 + 30_000, 100.0, 0));
    let mut rp = 100.0f64;
    for kk in 1..(MS_PER_DAY / 60_000) {
        rp *= walk(kk);
        refs.push(rec(ref_id, d0 + kk * 60_000, rp, 0));
    }
    write_day(&root, id, day, &rows);
    write_day(&root, ref_id, day, &refs);
    let (code, out) = run(&[
        "--data-root", root.to_str().unwrap(),
        "--ticker-id", &id.to_string(),
        "--from", "2026-12-04", "--to", "2026-12-04",
        "--ref-ticker-id", &ref_id.to_string(),
        "--json",
    ]);
    assert_eq!(code, 0, "out={out}");
    assert!(out.contains("\"ok\": true"), "out={out}");
    std::fs::remove_dir_all(&root).ok();
}

#[test]
fn cli_truncated_reference_tail_exits_one() {
    let root = tmp("reftailcli");
    let (id, ref_id) = (951u64, 952u64);
    let day = "2026-12-05";
    let d0 = day_start_ms(day.parse().unwrap());
    let (mut rows, mut refs) = (vec![], vec![]);
    let mut t = d0;
    while t < d0 + MS_PER_DAY {
        rows.push(rec(id, t, 1.0 + (t / 60_000 % 89) as f64 * 1e-5, 0));
        if t < d0 + MS_PER_DAY - 7_200_000 { refs.push(rec(ref_id, t, 100.0, 0)); }
        t += 60_000;
    }
    write_day(&root, id, day, &rows);
    write_day(&root, ref_id, day, &refs);
    let (code, out) = run(&[
        "--data-root", root.to_str().unwrap(),
        "--ticker-id", &id.to_string(),
        "--from", "2026-12-05", "--to", "2026-12-05",
        "--ref-ticker-id", &ref_id.to_string(),
        "--jump-sigma", "0.01", "--json",
    ]);
    assert_eq!(code, 1, "out={out}");
    assert!(out.contains("\"ok\": false"), "out={out}");
    std::fs::remove_dir_all(&root).ok();
}

/// Full day of 1 s rows: the reference steps +114 bp at 12:00:00, the checked
/// series follows 60 s late (on-chain pool lag); `spike` adds a one-minute
/// +300 bp bad print at 15:00 to the checked series.
fn lag_root(spike: bool) -> (PathBuf, u64, u64) {
    let root = tmp(if spike { "lagspike" } else { "lag" });
    let (id, ref_id) = (931u64, 932u64);
    let day = "2026-12-18";
    let d0 = day_start_ms(day.parse().unwrap());
    let px = |s: i64| 100_000.0 * if s >= 43_200 { (114e-4f64).exp() } else { 1.0 };
    let (mut rows, mut refs) = (vec![], vec![]);
    for s in 0..(MS_PER_DAY / 1000) {
        let bad = if spike && (54_000..54_060).contains(&s) { (300e-4f64).exp() } else { 1.0 };
        let w = 1.0 + 1e-6 * (s % 2) as f64; // no flat-fill runs
        rows.push(rec(id, d0 + s * 1000, px(s - 60) * bad * w, 0));
        refs.push(rec(ref_id, d0 + s * 1000, px(s) * w, 0));
    }
    write_day(&root, id, day, &rows);
    write_day(&root, ref_id, day, &refs);
    (root, id, ref_id)
}

#[test]
fn cli_ref_lag_flag_strict_by_default_excuses_lag_not_bad_prints() {
    for spike in [false, true] {
        let (root, id, ref_id) = lag_root(spike);
        let (r, i, f) = (root.to_str().unwrap(), id.to_string(), ref_id.to_string());
        let base = ["--data-root", r, "--ticker-id", &i, "--ref-ticker-id", &f, "--from", "2026-12-18", "--to", "2026-12-18",
            "--jump-sigma", "0.03880480542953528", "--json"];
        let (code, out) = run(&base);
        assert_eq!(code, 1, "strict (no flag) must flag the lagged step: {out}");
        let mut lag = base.to_vec();
        lag.extend(["--jump-ref-lag-ms", "120000"]);
        let (code, out) = run(&lag);
        let v: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(v[0]["jump"]["ref_lag_ms"], 120_000, "{out}");
        assert!(v[0]["jump"]["lag_excused"].as_u64().unwrap() >= 1, "{out}");
        if spike {
            assert_eq!(code, 1, "bad print must still fail with the lag flag: {out}");
            assert_eq!(v[0]["jumps_over_k"], 2, "{out}");
        } else {
            assert_eq!(code, 0, "pure lag must pass with the flag: {out}");
        }
        std::fs::remove_dir_all(&root).ok();
    }
}

#[test]
fn cli_ref_lag_over_10_min_rejected() {
    let (root, id, ref_id) = good_root();
    let (r, i, f) = (root.to_str().unwrap(), id.to_string(), ref_id.to_string());
    let out = Command::new(env!("CARGO_BIN_EXE_continuity-check"))
        .args(["--data-root", r, "--ticker-id", &i, "--ref-ticker-id", &f, "--from", "2026-12-01", "--to", "2026-12-01"])
        .args(["--jump-ref-lag-ms", "600001"])
        .output()
        .unwrap();
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("--jump-ref-lag-ms must be <= 600000"));
    std::fs::remove_dir_all(&root).ok();
}
