//! `ticks-to-idx` and `merge-idx` honour their UTC window: nothing outside it is
//! folded, stamped or written, and a shard of a day outside it is never touched.

use mitch::common::message_type;
use mitch::header::MitchHeader;
use mitch::index::Index;
use mitch::timestamp::from_epoch_ms;
use nxr_sdk::ipc::record::IndexRecord;
use series_factory::TickFrame;
use std::path::{Path, PathBuf};
use std::process::Command;

const DAY_MS: i64 = 86_400_000;
/// 2026-08-10 00:00:00 UTC.
const D10: i64 = 1_786_320_000_000;

fn root(tag: &str) -> PathBuf {
    let p = std::env::temp_dir().join(format!("sf-window-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    std::fs::create_dir_all(&p).unwrap();
    p
}

fn run(bin: &str, root: &Path, args: &[&str]) {
    let out = Command::new(bin)
        .args(args)
        .env("NXR_DATA_ROOT", root)
        .env(
            "NXR_CONFIG",
            concat!(env!("CARGO_MANIFEST_DIR"), "/config.yml"),
        )
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

fn idx_ts(path: &Path) -> Vec<i64> {
    let b = std::fs::read(path).unwrap();
    bytemuck::cast_slice::<u8, IndexRecord>(&b)
        .iter()
        .map(|r| mitch::timestamp::to_epoch_ms(r.header.get_timestamp()))
        .collect()
}

fn idx_record(ms: i64) -> IndexRecord {
    let header = MitchHeader::new(message_type::INDEX, 101, from_epoch_ms(ms), 1);
    IndexRecord::new(header, Index::new(1, 100.0, 100.0, 0, 5, 5, 1, 1, 1, 0))
}

/// The closing flush must not rotate into the day after the window and replace
/// that day's finished shard.
#[test]
fn merge_final_flush_stays_inside_the_window() {
    let r = root("merge");
    let dir = r.join("indexes/binance");
    std::fs::create_dir_all(&dir).unwrap();
    let recs: Vec<IndexRecord> = [D10 + 1_000, D10 + DAY_MS - 900, D10 + DAY_MS - 100]
        .iter()
        .map(|&t| idx_record(t))
        .collect();
    std::fs::write(dir.join("BTC-USDT.idx"), bytemuck::cast_slice(&recs)).unwrap();
    let out = r.join("indexes/out");
    std::fs::create_dir_all(&out).unwrap();
    let next = out.join("2026-08-11.idx");
    let finished = idx_record(D10 + DAY_MS + 5_000);
    std::fs::write(&next, bytemuck::bytes_of(&finished)).unwrap();
    let before = std::fs::read(&next).unwrap();
    run(
        env!("CARGO_BIN_EXE_merge-idx"),
        &r,
        &[
            "BTC",
            "USDT",
            "--exchange",
            "binance",
            "--out-dir",
            out.to_str().unwrap(),
            "--from-date",
            "2026-08-10",
            "--to-date",
            "2026-08-10",
        ],
    );
    assert_eq!(
        std::fs::read(&next).unwrap(),
        before,
        "next day's shard was touched"
    );
    let ts = idx_ts(&out.join("2026-08-10.idx"));
    assert!(!ts.is_empty() && ts.iter().all(|t| *t < D10 + DAY_MS));
}

/// Ticks outside the window are not folded, and no record is stamped past it.
#[test]
fn t2i_window_drops_outside_ticks_and_final_stamp() {
    let r = root("t2i");
    let dir = r.join("ticks/binance/BTCUSDT");
    std::fs::create_dir_all(&dir).unwrap();
    let tick = |ms: i64| {
        TickFrame::new(
            101,
            from_epoch_ms(ms),
            mitch::Tick {
                ticker: 1,
                bid: 100.0,
                ask: 100.0,
                vbid: 0,
                vask: 5,
            },
        )
    };
    let ticks: Vec<TickFrame> = [
        D10 - 500,
        D10 + 1_000,
        D10 + 2_000,
        D10 + DAY_MS - 100,
        D10 + DAY_MS + 500,
    ]
    .iter()
    .map(|&t| tick(t))
    .collect();
    std::fs::write(dir.join("a.ticks"), bytemuck::cast_slice(&ticks)).unwrap();
    let out = r.join("out.idx");
    run(
        env!("CARGO_BIN_EXE_ticks-to-idx"),
        &r,
        &[
            "binance",
            "BTC",
            "USDT",
            "--out",
            out.to_str().unwrap(),
            "--from-date",
            "2026-08-10",
            "--to-date",
            "2026-08-10",
        ],
    );
    let ts = idx_ts(&out);
    assert!(!ts.is_empty());
    assert!(ts.iter().all(|t| *t >= D10 && *t < D10 + DAY_MS), "{ts:?}");
}

/// A same-second run of a whole-second venue (Bitget) split over two files is
/// spread once across the second: one record per slot, time never going back.
#[test]
fn t2i_spreads_a_coarse_stamp_run_across_files() {
    let r = root("spread");
    let dir = r.join("ticks/bitget/BTCUSDT");
    std::fs::create_dir_all(&dir).unwrap();
    let s = D10 + 10_000;
    let tick = |ms: i64| {
        TickFrame::new(
            102,
            from_epoch_ms(ms),
            mitch::Tick {
                ticker: 1,
                bid: 100.0,
                ask: 100.0,
                vbid: 0,
                vask: 5,
            },
        )
    };
    let a = [tick(s), tick(s)];
    let b = [tick(s), tick(s), tick(s + 1000)];
    std::fs::write(dir.join("20260810_001.ticks"), bytemuck::cast_slice(&a)).unwrap();
    std::fs::write(dir.join("20260810_002.ticks"), bytemuck::cast_slice(&b)).unwrap();
    let out = r.join("out.idx");
    run(
        env!("CARGO_BIN_EXE_ticks-to-idx"),
        &r,
        &["bitget", "BTC", "USDT", "--out", out.to_str().unwrap()],
    );
    let ts = idx_ts(&out);
    assert!(ts.windows(2).all(|w| w[0] <= w[1]), "{ts:?}");
    let in_second = ts.iter().filter(|t| **t > s && **t <= s + 1000).count();
    assert_eq!(in_second, 4, "four trades, four slots: {ts:?}");
}

fn touch_later(p: &Path) {
    let later = std::time::SystemTime::now() + std::time::Duration::from_secs(10);
    std::fs::File::options()
        .write(true)
        .open(p)
        .unwrap()
        .set_modified(later)
        .unwrap();
}

/// A fresh `.s10` day between two stale ones is left alone: the gapless fill
/// does not run across it.
#[test]
fn s10_does_not_rewrite_a_fresh_day_between_stale_days() {
    let r = root("s10");
    let (inp, out) = (r.join("in"), r.join("out"));
    std::fs::create_dir_all(&inp).unwrap();
    for (i, day) in ["2026-08-10", "2026-08-11", "2026-08-12"]
        .iter()
        .enumerate()
    {
        let rec = idx_record(D10 + i as i64 * DAY_MS + 1_000);
        std::fs::write(inp.join(format!("{day}.idx")), bytemuck::bytes_of(&rec)).unwrap();
    }
    let cfg = concat!(env!("CARGO_MANIFEST_DIR"), "/config.yml");
    let go = || {
        run(
            env!("CARGO_BIN_EXE_s10-from-idx"),
            &r,
            &[
                cfg,
                "BTC-USDT",
                "--in-dir",
                inp.to_str().unwrap(),
                "--out-dir",
                out.to_str().unwrap(),
            ],
        )
    };
    go();
    let mid = out.join("2026-08-11.s10");
    let before = (
        std::fs::read(&mid).unwrap(),
        std::fs::metadata(&mid).unwrap().modified().unwrap(),
    );
    touch_later(&inp.join("2026-08-10.idx"));
    touch_later(&inp.join("2026-08-12.idx"));
    go();
    let after = (
        std::fs::read(&mid).unwrap(),
        std::fs::metadata(&mid).unwrap().modified().unwrap(),
    );
    assert_eq!(before, after, "the fresh middle day was rewritten");
}

/// A combined (non-idx) manifest must abort merge-idx-gapfill BEFORE any prod
/// write: the prod shard bytes stay unchanged and the manifest is not touched.
#[test]
fn merge_idx_gapfill_refuses_combined_manifest_without_writing() {
    use nxr_sdk::shard::{idx_dir, manifest_path, shard_path, write_manifest, Manifest};
    let r = root("gapfill-manifest");
    let id = 4242u64;
    let day: chrono::NaiveDate = "2026-08-10".parse().unwrap();
    let pdir = idx_dir(&r, id);
    std::fs::create_dir_all(&pdir).unwrap();
    let pp = shard_path(&pdir, day, "idx");
    let prod: Vec<IndexRecord> = (0..10).map(|k| idx_record(D10 + k * 60_000)).collect();
    std::fs::write(&pp, bytemuck::cast_slice(&prod)).unwrap();
    let before = std::fs::read(&pp).unwrap();
    let mp = manifest_path(&pdir);
    write_manifest(&mp, &Manifest::new(id.to_string(), id, "idx,s10")).unwrap();
    let man_before = std::fs::read(&mp).unwrap();
    let sdir = idx_dir(&r.join("staging"), id);
    std::fs::create_dir_all(&sdir).unwrap();
    let stag: Vec<IndexRecord> = (0..10).map(|k| idx_record(D10 + k * 60_000 + 30_000)).collect();
    std::fs::write(shard_path(&sdir, day, "idx"), bytemuck::cast_slice(&stag)).unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_merge-idx-gapfill"))
        .args([
            "--data-root", r.to_str().unwrap(),
            "--staging-root", r.join("staging").to_str().unwrap(),
            "--ticker-id", &id.to_string(),
            "--from", "2026-08-10", "--to", "2026-08-10",
            "--commit",
        ])
        .output()
        .expect("run merge-idx-gapfill");
    assert!(!out.status.success(), "combined manifest must abort: {out:?}");
    assert_eq!(std::fs::read(&pp).unwrap(), before, "prod shard bytes must be unchanged");
    assert_eq!(std::fs::read(&mp).unwrap(), man_before, "manifest must be unchanged");
    let _ = std::fs::remove_dir_all(&r);
}

/// A staging row that fills only the LEFT edge of a prod hole leaves most of
/// the hole uncovered. The old residual check required a staging ts strictly
/// inside the hole, so it reported success and the shell continuity-check
/// caught the gap only after the shard was rewritten. The preflight must abort
/// before the write.
#[test]
fn merge_idx_gapfill_aborts_on_left_edge_only_fill_without_writing() {
    use nxr_sdk::shard::{idx_dir, manifest_path, shard_path, write_manifest, Manifest};
    let r = root("gapfill-residual");
    let id = 4343u64;
    let day: chrono::NaiveDate = "2026-08-10".parse().unwrap();
    let pdir = idx_dir(&r, id);
    std::fs::create_dir_all(&pdir).unwrap();
    let pp = shard_path(&pdir, day, "idx");
    // Prod: one row at 70 s. Hole [0, 70 s) is 70 s > max_gap 60 s.
    std::fs::write(&pp, bytemuck::cast_slice(&[idx_record(D10 + 70_000)])).unwrap();
    let before = std::fs::read(&pp).unwrap();
    let mp = manifest_path(&pdir);
    write_manifest(&mp, &Manifest::new(id.to_string(), id, "idx")).unwrap();
    let man_before = std::fs::read(&mp).unwrap();
    let sdir = idx_dir(&r.join("staging"), id);
    std::fs::create_dir_all(&sdir).unwrap();
    // Staging: one row at 5 s, inside the hole but near its left edge.
    std::fs::write(shard_path(&sdir, day, "idx"), bytemuck::cast_slice(&[idx_record(D10 + 5_000)])).unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_merge-idx-gapfill"))
        .args([
            "--data-root", r.to_str().unwrap(),
            "--staging-root", r.join("staging").to_str().unwrap(),
            "--ticker-id", &id.to_string(),
            "--from", "2026-08-10", "--to", "2026-08-10",
            "--commit",
        ])
        .output()
        .expect("run merge-idx-gapfill");
    assert!(!out.status.success(), "uncovered hole must abort the preflight: {out:?}");
    assert_eq!(std::fs::read(&pp).unwrap(), before, "prod shard bytes must be unchanged");
    assert_eq!(std::fs::read(&mp).unwrap(), man_before, "manifest must be unchanged");
    let _ = std::fs::remove_dir_all(&r);
}

const D11: i64 = D10 + DAY_MS;

fn gapfill(r: &Path, id: u64, from: &str, to: &str, extra: &[&str]) -> std::process::Output {
    let (data, staging) = (r.display().to_string(), r.join("staging").display().to_string());
    let id = id.to_string();
    let mut args = vec!["--data-root", &data, "--staging-root", &staging, "--ticker-id", &id, "--from", from, "--to", to];
    args.extend_from_slice(extra);
    Command::new(env!("CARGO_BIN_EXE_merge-idx-gapfill")).args(&args).output().expect("run merge-idx-gapfill")
}

/// Write `ts` rows as the `day` shard under `dir`; returns its path.
fn put_shard(dir: &Path, day: &str, ts: impl IntoIterator<Item = i64>) -> PathBuf {
    std::fs::create_dir_all(dir).unwrap();
    let p = nxr_sdk::shard::shard_path(dir, day.parse().unwrap(), "idx");
    let rows: Vec<IndexRecord> = ts.into_iter().map(idx_record).collect();
    std::fs::write(&p, bytemuck::cast_slice(&rows)).unwrap();
    p
}

/// Day 1 of the two-day fixtures: prod every 60 s, rows 11..=14 missing (a
/// 300 s hole from 00:10 to 00:15) that staging fills every 30 s, so day 1 is
/// a day the merge rewrites (kept > 0).
fn day1_staged_hole(r: &Path, id: u64) -> PathBuf {
    use nxr_sdk::shard::idx_dir;
    let pp = put_shard(&idx_dir(r, id), "2026-08-10", (0..1440).filter(|k| !(11..=14).contains(k)).map(|k| D10 + k * 60_000));
    put_shard(&idx_dir(&r.join("staging"), id), "2026-08-10", (1..10).map(|j| D10 + 600_000 + j * 30_000));
    pp
}

/// A wide prod hole on a day with NO staging rows (kept == 0) must abort
/// --commit before the first write, even though another day in the range
/// would be rewritten: the strict prod continuity-check would fail on it
/// only after prod was half-written.
#[test]
fn merge_idx_gapfill_aborts_on_unstaged_day_hole_before_first_write() {
    use nxr_sdk::shard::{idx_dir, manifest_path, write_manifest, Manifest};
    let r = root("gapfill-unstaged");
    let id = 4444u64;
    let p1 = day1_staged_hole(&r, id);
    // Day 2: prod only, a 1 h hole (rows 100..160 missing), no staging shard.
    let p2 = put_shard(&idx_dir(&r, id), "2026-08-11", (0..1440).filter(|k| !(100..160).contains(k)).map(|k| D11 + k * 60_000));
    let mp = manifest_path(&idx_dir(&r, id));
    write_manifest(&mp, &Manifest::new(id.to_string(), id, "idx")).unwrap();
    let (b1, b2, bm) = (std::fs::read(&p1).unwrap(), std::fs::read(&p2).unwrap(), std::fs::read(&mp).unwrap());
    let out = gapfill(&r, id, "2026-08-10", "2026-08-11", &["--commit"]);
    assert!(!out.status.success(), "unstaged hole must abort: {out:?}");
    assert!(String::from_utf8_lossy(&out.stderr).contains("2026-08-11T01:39"), "{out:?}");
    assert_eq!(std::fs::read(&p1).unwrap(), b1, "day 1 must not be written");
    assert_eq!(std::fs::read(&p2).unwrap(), b2);
    assert_eq!(std::fs::read(&mp).unwrap(), bm, "manifest must be unchanged");
    // Control: day 1 alone passes and is rewritten with the 9 staged rows.
    let out = gapfill(&r, id, "2026-08-10", "2026-08-10", &["--commit"]);
    assert!(out.status.success(), "{out:?}");
    assert_eq!(idx_ts(&p1).len(), 1436 + 9);
    let _ = std::fs::remove_dir_all(&r);
}

/// Day 1 ends at 23:59:00 and day 2 starts at 00:01:00: each day's edge is
/// 60 s (<= max_gap) but continuity-check sees one 120 s gap across midnight.
/// The preflight must stitch days and abort before the first write.
#[test]
fn merge_idx_gapfill_aborts_on_cross_midnight_gap() {
    use nxr_sdk::shard::idx_dir;
    let r = root("gapfill-midnight");
    let id = 4545u64;
    let p1 = day1_staged_hole(&r, id);
    let p2 = put_shard(&idx_dir(&r, id), "2026-08-11", (0..1439).map(|k| D11 + 60_000 + k * 60_000));
    let (b1, b2) = (std::fs::read(&p1).unwrap(), std::fs::read(&p2).unwrap());
    let out = gapfill(&r, id, "2026-08-10", "2026-08-11", &["--commit"]);
    assert!(!out.status.success(), "120 s seam must abort: {out:?}");
    assert!(String::from_utf8_lossy(&out.stderr).contains("(120000 ms)"), "{out:?}");
    assert_eq!(std::fs::read(&p1).unwrap(), b1, "day 1 must not be written");
    assert_eq!(std::fs::read(&p2).unwrap(), b2);
    // Control: each day alone is gap-free after the merge.
    assert!(gapfill(&r, id, "2026-08-11", "2026-08-11", &["--commit"]).status.success());
    assert!(gapfill(&r, id, "2026-08-10", "2026-08-10", &["--commit"]).status.success());
    let _ = std::fs::remove_dir_all(&r);
}

/// A run killed after its shard writes leaves the manifest stale. The re-run
/// sees the day filled (every staging row collides, kept == 0), writes no
/// shard, and must still refresh the manifest; a third run leaves it as is.
#[test]
fn merge_idx_gapfill_rerun_after_crash_refreshes_manifest() {
    use nxr_sdk::shard::{idx_dir, manifest_path, read_manifest, write_manifest, Manifest};
    let r = root("gapfill-crash");
    let id = 4646u64;
    let pdir = idx_dir(&r, id);
    let pp = day1_staged_hole(&r, id);
    // Manifest as it was before the killed run: lists the holed shard.
    let mut m = Manifest::new(id.to_string(), id, "idx");
    m.refresh_kind::<IndexRecord>(&pdir, "idx").unwrap();
    let mp = manifest_path(&pdir);
    write_manifest(&mp, &m).unwrap();
    let stale = m.shards[0].sha256.clone();
    // The killed run wrote the merged shard, then died before the manifest.
    let filled: Vec<i64> = {
        let mut t: Vec<i64> = (0..1440).filter(|k| !(11..=14).contains(k)).map(|k| D10 + k * 60_000).collect();
        t.extend((1..10).map(|j| D10 + 600_000 + j * 30_000));
        t.sort();
        t
    };
    put_shard(&pdir, "2026-08-10", filled);
    let shard_bytes = std::fs::read(&pp).unwrap();
    let out = gapfill(&r, id, "2026-08-10", "2026-08-10", &["--commit"]);
    assert!(out.status.success(), "{out:?}");
    assert_eq!(std::fs::read(&pp).unwrap(), shard_bytes, "nothing to merge: shard untouched");
    let m2 = read_manifest(&mp).unwrap().unwrap();
    assert_eq!(m2.shards.len(), 1);
    assert_ne!(m2.shards[0].sha256, stale, "stale manifest must be refreshed");
    let mut fresh = Manifest::new(id.to_string(), id, "idx");
    fresh.refresh_kind::<IndexRecord>(&pdir, "idx").unwrap();
    assert_eq!(m2.shards[0].sha256, fresh.shards[0].sha256);
    // Idempotent: a further run leaves the manifest bytes unchanged.
    let man = std::fs::read(&mp).unwrap();
    assert!(gapfill(&r, id, "2026-08-10", "2026-08-10", &["--commit"]).status.success());
    assert_eq!(std::fs::read(&mp).unwrap(), man);
    let _ = std::fs::remove_dir_all(&r);
}

/// The dry-run preview holds exactly the post-merge state (prod untouched);
/// --commit with the preview refuses once staging changed, and writes the
/// preview bytes when it still matches.
#[test]
fn merge_idx_gapfill_commit_requires_matching_preview() {
    use nxr_sdk::shard::{idx_dir, shard_path};
    let r = root("gapfill-preview");
    let id = 4747u64;
    let pp = day1_staged_hole(&r, id);
    let before = std::fs::read(&pp).unwrap();
    let pv = r.join("preview");
    let pvs = pv.display().to_string();
    let vp = shard_path(&idx_dir(&pv, id), "2026-08-10".parse().unwrap(), "idx");
    assert!(gapfill(&r, id, "2026-08-10", "2026-08-10", &["--preview-root", &pvs]).status.success());
    assert_eq!(std::fs::read(&pp).unwrap(), before, "a preview never writes prod");
    assert_eq!(idx_ts(&vp).len(), 1436 + 9);
    // A second preview into a used dir is refused.
    assert!(!gapfill(&r, id, "2026-08-10", "2026-08-10", &["--preview-root", &pvs]).status.success());
    // Preview must differ from prod and staging roots.
    let data = r.display().to_string();
    assert!(!gapfill(&r, id, "2026-08-10", "2026-08-10", &["--preview-root", &data]).status.success());
    // Staging changes after the preview (one row dropped, still gap-free).
    put_shard(&idx_dir(&r.join("staging"), id), "2026-08-10", (1..10).filter(|&j| j != 5).map(|j| D10 + 600_000 + j * 30_000));
    let out = gapfill(&r, id, "2026-08-10", "2026-08-10", &["--commit", "--preview-root", &pvs]);
    assert!(!out.status.success(), "stale preview must refuse: {out:?}");
    assert_eq!(std::fs::read(&pp).unwrap(), before);
    // Fresh preview, then commit writes exactly the previewed bytes.
    std::fs::remove_dir_all(&pv).unwrap();
    assert!(gapfill(&r, id, "2026-08-10", "2026-08-10", &["--preview-root", &pvs]).status.success());
    let out = gapfill(&r, id, "2026-08-10", "2026-08-10", &["--commit", "--preview-root", &pvs]);
    assert!(out.status.success(), "{out:?}");
    assert_eq!(std::fs::read(&pp).unwrap(), std::fs::read(&vp).unwrap());
    let _ = std::fs::remove_dir_all(&r);
}
