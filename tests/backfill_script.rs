//! Runs the offline shell test of `scripts/backfill-manifest-1218.sh` (restore
//! bookkeeping: created-file `rm` lines, snapshot pristine on re-runs, preview
//! failure before any prod write). Needs bash >= 4.4 and python3.

use std::process::Command;

#[test]
fn backfill_manifest_script_restore_bookkeeping() {
    let script = concat!(env!("CARGO_MANIFEST_DIR"), "/scripts/backfill-manifest-1218.test.sh");
    let out = Command::new("bash").arg(script).output().expect("run bash");
    assert!(
        out.status.success(),
        "stdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}
