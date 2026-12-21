//! `onchain-backfill` stdout carries only machine-read JSON: library tracing goes
//! to stderr (12-21: an info/ERROR line ahead of the dry-run JSON broke
//! backfill-manifest-1218.sh resolve_id), and `--print-ticker-id` resolves the
//! id offline (no network, no staging write).

use std::process::Command;

#[test]
fn print_ticker_id_stdout_is_pure_json_and_logs_go_to_stderr() {
    let dir = std::env::temp_dir().join(format!("obf-cli-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let cfg = dir.join("config.yml");
    std::fs::write(&cfg, "{}\n").unwrap();
    let out_root = dir.join("staging");
    let out = Command::new(env!("CARGO_BIN_EXE_onchain-backfill"))
        .args(["--config", cfg.to_str().unwrap(), "--asset", "cbbtc", "--from", "2026-01-01", "--to", "2026-01-02"])
        .args(["--out-root", out_root.to_str().unwrap(), "--print-ticker-id"])
        .env("RUST_LOG", "trace")
        .env_remove("NXR_LOG_FORMAT")
        .env_remove("HYPERSYNC_API_KEY")
        .output()
        .expect("run onchain-backfill");
    let (stdout, stderr) = (String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
    assert!(out.status.success(), "stdout:\n{stdout}\nstderr:\n{stderr}");
    assert_eq!(stdout.lines().count(), 1, "stdout must be one JSON line:\n{stdout}");
    let v: serde_json::Value = serde_json::from_str(stdout.trim()).expect("stdout is JSON");
    assert_eq!(v["asset"], "CBBTC");
    assert_eq!(v["ticker"], "CBBTC/USD");
    assert_eq!(v["ticker_id"].as_u64(), Some(nxr_sdk::resolve_ticker_id("CBBTC/USD")));
    assert!(stderr.contains("print-ticker-id"), "tracing line must be on stderr:\n{stderr}");
    assert!(!out_root.exists(), "--print-ticker-id must not create the staging root");
    let _ = std::fs::remove_dir_all(&dir);
}
