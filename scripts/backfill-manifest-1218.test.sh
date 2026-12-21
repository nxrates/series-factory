#!/usr/bin/env bash
# Offline test of backfill-manifest-1218.sh restore bookkeeping: the backfill,
# check and merge binaries are PATH stubs, nothing touches a real data root.
#   * a shard the merge CREATES is listed as an `rm -f` restore line, a
#     pre-existing one as a `cp -p` snapshot line (never rm); manifest.json is
#     never cp'd back or rm'd: the hint rebuilds it with --refresh-manifest;
#   * a new asset dir (no prod dir before the merge) still gets rm lines when
#     the merge fails mid-write;
#   * a re-run never snapshots a file an earlier merge created, also when that
#     merge was interrupted (SIGINT) before the post-merge bookkeeping;
#   * a failed preview check aborts before the snapshot and the prod merge;
#   * commit mode resolves the id with --print-ticker-id (never a 2nd dry-run);
#   * --allow-sparse / --ref-lag / --allow-empty-legs reach only the listed assets
#     (default strict), bad --ref-lag values are refused;
#   * onchain-backfill converts quotes by the --data-root NXR series (--bridge-root);
#   * every check passes --seam-root $DATA and the script refuses a check without two ok seams;
#   * the staging check (only) passes --level-root $DATA --level-bridge-id REF and the script
#     refuses a staging check without an ok level block.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
SCRIPT="$HERE/backfill-manifest-1218.sh"
T=$(mktemp -d "${TMPDIR:-/tmp}/bf1218-test.XXXXXX")
trap 'rm -rf "$T"' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }
mkdir -p "$T/bin"
cat > "$T/bin/onchain-backfill" << 'STUB'
#!/usr/bin/env bash
echo "onchain-backfill $*" >> "${STUB_ARGS:-/dev/null}"
out=""; asset=""; dry=0; pid=0
while [[ $# -gt 0 ]]; do case "$1" in --out-root) out="$2"; shift 2;; --asset) asset="$2"; shift 2;; --dry-run) dry=1; shift;; --print-ticker-id) pid=1; shift;; *) shift;; esac; done
if (( pid )); then echo '{"asset": "X", "ticker": "X/USD", "ticker_id": 7}'
elif (( dry )); then echo '{"ticker_id": 7, "dry_run": true}'
else mkdir -p "$out"; echo '{"skipped_days": []}' > "$out/onchain-backfill.$asset.json"; fi
STUB
cat > "$T/bin/continuity-check" << 'STUB'
#!/usr/bin/env bash
echo "continuity-check $*" >> "${STUB_ARGS:-/dev/null}"
root=""
while [[ $# -gt 0 ]]; do case "$1" in --data-root) root="$2"; shift 2;; *) shift;; esac; done
if [[ "$root" == "${STUB_FAIL_ROOT:-/nonexistent}" || ( -n "${STUB_FAIL_PREVIEW:-}" && "$root" == *.merge-preview* ) ]]; then
  echo '[{"ok": false, "jump": {"jumps_over_k": 0}, "ref_missing": 0}]'; exit 1
fi
if [[ -n "${STUB_NO_SEAMS:-}" ]]; then echo '[{"ok": true, "jump": {"jumps_over_k": 0}, "ref_missing": 0}]'; exit 0; fi
lv=', "level": {"ok": true, "points": 5, "max_abs_bps": 0.1, "mean_bps": 0.0, "threshold_bps": 2.0, "stitches": []}'
[[ -n "${STUB_LEVEL_BAD:-}" ]] && lv=', "level": {"ok": false, "points": 5, "max_abs_bps": 9.0, "mean_bps": 9.0, "threshold_bps": 2.0}'
[[ -n "${STUB_NO_LEVEL:-}" ]] && lv=''
echo '[{"ok": true, "jump": {"jumps_over_k": 0, "seams": [{"edge": "lead", "ok": true}, {"edge": "trail", "ok": true}]}, "ref_missing": 0'"$lv"'}]'
STUB
# merge stub: preview writes the post-merge days (2026-08-10, 2026-08-11)
# under --preview-root; --commit rewrites the existing 2026-08-10 shard,
# creates 2026-08-11 and (if absent) the manifest; STUB_KILL interrupts the
# calling script (SIGINT) after the writes, like ^C / a dropped ssh session.
cat > "$T/bin/merge-idx-gapfill" << 'STUB'
#!/usr/bin/env bash
data=""; id=""; pv=""; commit=0
while [[ $# -gt 0 ]]; do case "$1" in --data-root) data="$2"; shift 2;; --ticker-id) id="$2"; shift 2;; --preview-root) pv="$2"; shift 2;; --commit) commit=1; shift;; *) shift;; esac; done
if (( ! commit )); then mkdir -p "$pv/indexes/$id"; echo preview > "$pv/indexes/$id/2026-08-10.idx"; echo preview > "$pv/indexes/$id/2026-08-11.idx"; echo '{}'; exit 0; fi
echo commit >> "$STUB_LOG"
d="$data/indexes/$id"; mkdir -p "$d"
[[ -f "$d/2026-08-10.idx" ]] && echo merged >> "$d/2026-08-10.idx"
echo new > "$d/2026-08-11.idx"
[[ -n "${STUB_MERGE_FAIL:-}" ]] && exit 1
[[ -f "$d/manifest.json" ]] || echo '{}' > "$d/manifest.json"
if [[ -n "${STUB_KILL:-}" ]]; then kill -INT "$PPID"; kill -INT $$; fi
STUB
chmod +x "$T/bin/"*
export PATH="$T/bin:$PATH" STUB_LOG="$T/merge.log"
printf 'GHO=9\nCBBTC=9\n' > "$T/refmap.txt"
run() { # out-root data-root [extra args] -> combined output in $T/out.txt, returns script rc
  local rc=0 o="$1" d="$2"; shift 2
  bash "$SCRIPT" --config /dev/null --out-root "$o" --data-root "$d" --from 2026-08-10 --to 2026-08-11 \
    --commit --assets "${ASSETS_UNDER_TEST:-GHO}" --ref-map "$T/refmap.txt" "$@" > "$T/out.txt" 2>&1 || rc=$?
  return $rc
}
has() { grep -qF -- "$1" "$T/out.txt" || { cat "$T/out.txt" >&2; fail "missing: $1"; }; }
hasnt() { ! grep -qF -- "$1" "$T/out.txt" || { cat "$T/out.txt" >&2; fail "unexpected: $1"; }; }

# 1. Existing dir (one shard, no manifest), prod check fails after the merge.
OUT="$T/out1"; DATA="$T/data1"; P="$DATA/indexes/7"
mkdir -p "$P"; echo orig > "$P/2026-08-10.idx"
STUB_FAIL_ROOT="$DATA" run "$OUT" "$DATA" && fail "prod check failure must exit nonzero"
has "prod check FAILED for GHO"
has "cp -p $OUT/.prod-snapshot/7/2026-08-10.idx $P/"
has "rm -f $P/2026-08-11.idx"
hasnt "rm -f $P/manifest.json"
hasnt "manifest.json $P/"
has "merge-idx-gapfill --data-root $DATA --staging-root $OUT --ticker-id 7 --from 2026-08-10 --to 2026-08-11 --refresh-manifest"
hasnt "rm -f $P/2026-08-10.idx"
[[ "$(cat "$OUT/.prod-snapshot/7/2026-08-10.idx")" == orig ]] || fail "snapshot is not the pre-merge bytes"
[[ "$(sort "$OUT/.prod-created-7.txt" | tr '\n' ' ')" == "2026-08-11.idx manifest.json " ]] || fail "created list: $(cat "$OUT/.prod-created-7.txt")"

# 2. Re-run over the same prod: merge output of run 1 is never snapshotted and
# stays on the delete list.
run "$OUT" "$DATA" || { cat "$T/out.txt" >&2; fail "re-run must pass"; }
[[ ! -e "$OUT/.prod-snapshot/7/2026-08-11.idx" ]] || fail "created shard was snapshotted"
[[ ! -e "$OUT/.prod-snapshot/7/manifest.json" ]] || fail "created manifest was snapshotted"
[[ "$(cat "$OUT/.prod-snapshot/7/2026-08-10.idx")" == orig ]] || fail "first snapshot must win"
has "rm -f $P/2026-08-11.idx"

# 3. New asset dir (no prod dir), merge fails after writing a shard.
OUT="$T/out3"; DATA="$T/data3"; P="$DATA/indexes/7"; mkdir -p "$DATA"
STUB_MERGE_FAIL=1 run "$OUT" "$DATA" && fail "merge failure must exit nonzero"
has "merge FAILED for GHO"
has "rm -f $P/2026-08-11.idx"
hasnt "continuity-check prod"

# 4. Preview check fails: no snapshot, no prod merge.
OUT="$T/out4"; DATA="$T/data4"; P="$DATA/indexes/7"
mkdir -p "$P"; echo orig > "$P/2026-08-10.idx"; : > "$STUB_LOG"
STUB_FAIL_PREVIEW=1 run "$OUT" "$DATA" && fail "preview failure must exit nonzero"
has "preview check FAILED for GHO"
hasnt "snapshot prod shards"
[[ ! -s "$STUB_LOG" ]] || fail "prod merge ran after a failed preview"
[[ "$(cat "$P/2026-08-10.idx")" == orig && ! -e "$P/2026-08-11.idx" ]] || fail "prod changed"

# 5. Merge interrupted (SIGINT) after creating 2026-08-11 + manifest: the
# created list was written before the merge, so the re-run never snapshots
# that merge output and still prints rm for it.
OUT="$T/out5"; DATA="$T/data5"; P="$DATA/indexes/7"
mkdir -p "$P"; echo orig > "$P/2026-08-10.idx"
STUB_KILL=1 run "$OUT" "$DATA" && fail "interrupted merge must exit nonzero"
has "rm -f $P/2026-08-11.idx"   # pre-merge hint already lists it
hasnt "continuity-check prod"
[[ -e "$P/2026-08-11.idx" && -e "$P/manifest.json" ]] || fail "stub did not write before the interrupt"
STUB_FAIL_ROOT="$DATA" run "$OUT" "$DATA" && fail "prod check failure must exit nonzero"
has "prod check FAILED for GHO"
has "rm -f $P/2026-08-11.idx"
hasnt "cp -p $OUT/.prod-snapshot/7/2026-08-11.idx"
[[ ! -e "$OUT/.prod-snapshot/7/2026-08-11.idx" ]] || fail "interrupted merge output was snapshotted"
[[ ! -e "$OUT/.prod-snapshot/7/manifest.json" ]] || fail "interrupted merge manifest was snapshotted"
[[ "$(cat "$OUT/.prod-snapshot/7/2026-08-10.idx")" == orig ]] || fail "snapshot is not the pre-merge bytes"

# 6. Commit mode: id via --print-ticker-id, never a dry-run pass; defaults are
# strict (no --jump-ref-lag-ms, no --allow-sparse).
OUT="$T/out6"; DATA="$T/data6"; mkdir -p "$DATA"; export STUB_ARGS="$T/args6.txt"; : > "$STUB_ARGS"
run "$OUT" "$DATA" || { cat "$T/out.txt" >&2; fail "plain commit must pass"; }
grep -q -- "--print-ticker-id" "$STUB_ARGS" || fail "id not resolved via --print-ticker-id"
! grep -q -- "--dry-run" "$STUB_ARGS" || fail "commit mode ran a dry-run pass: $(grep -- --dry-run "$STUB_ARGS")"
! grep -q -- "--jump-ref-lag-ms" "$STUB_ARGS" || fail "lag passed by default"
! grep -q -- "--allow-sparse" "$STUB_ARGS" || fail "allow-sparse passed by default"
! grep -q -- "--allow-empty-legs" "$STUB_ARGS" || fail "allow-empty-legs passed by default"
[[ $(grep "^continuity-check" "$STUB_ARGS" | grep -c -- "--seam-root $DATA") == 3 ]] || fail "a check lacks --seam-root $DATA: $(cat "$STUB_ARGS")"
grep "^onchain-backfill" "$STUB_ARGS" | grep -v -- "--print-ticker-id" | grep -q -- "--bridge-root $DATA" || fail "bridge not the --data-root series: $(cat "$STUB_ARGS")"
has "ok jumps=0 lag_excused=0 seams=2 ok"
has "staging GHO: ok jumps=0 lag_excused=0 seams=2 ok level max=0.10bp"
[[ $(grep -c "^continuity-check" "$STUB_ARGS") == 3 ]] || fail "expected 3 continuity checks"
[[ $(grep "^continuity-check" "$STUB_ARGS" | grep -c -- "--level-root $DATA --level-bridge-id 9") == 1 ]] || fail "level only on staging, bridge = ref: $(cat "$STUB_ARGS")"

# 7. --ref-lag cbbtc=180000 + --allow-sparse GHO: each reaches its asset only,
# the lag in all three CBBTC checks (staging, preview, prod).
OUT="$T/out7"; DATA="$T/data7"; mkdir -p "$DATA"; export STUB_ARGS="$T/args7.txt"; : > "$STUB_ARGS"
ASSETS_UNDER_TEST=GHO,CBBTC run "$OUT" "$DATA" --ref-lag cbbtc=180000 --allow-sparse GHO --allow-empty-legs gho \
  || { cat "$T/out.txt" >&2; fail "lag/sparse commit must pass"; }
python3 - "$STUB_ARGS" << 'CHK' || fail "per-asset flag routing: $(cat "$STUB_ARGS")"
import sys
cur = None
seen = {a: {"cc": 0, "lag": 0, "sparse": 0, "empty": 0} for a in ("GHO", "CBBTC")}
for c in (l.split() for l in open(sys.argv[1])):
    if c[0] == "onchain-backfill":
        cur = c[c.index("--asset") + 1]
        if "--allow-sparse" in c:
            seen[cur]["sparse"] += 1
        seen[cur]["empty"] += "--allow-empty-legs" in c
    else:
        seen[cur]["cc"] += 1
        if "--jump-ref-lag-ms" in c:
            assert c[c.index("--jump-ref-lag-ms") + 1] == "180000", c
            seen[cur]["lag"] += 1
assert seen["GHO"] == {"cc": 3, "lag": 0, "sparse": 1, "empty": 1}, seen
assert seen["CBBTC"] == {"cc": 3, "lag": 3, "sparse": 0, "empty": 0}, seen
CHK
has "ref_lag_ms=180000 allow_sparse=0 allow_empty_legs=0"
has "ref_lag_ms=0 allow_sparse=1 allow_empty_legs=1"

# 8. Dry mode passes --allow-sparse only to the listed asset.
export STUB_ARGS="$T/args8.txt"; : > "$STUB_ARGS"
bash "$SCRIPT" --config /dev/null --out-root "$T/out8" --assets GHO,CBBTC --allow-sparse gho > /dev/null 2>&1 || fail "dry run must pass"
[[ "$(grep -c -- '--dry-run' "$STUB_ARGS")" == 2 ]] || fail "dry: $(cat "$STUB_ARGS")"
grep -- "--asset GHO" "$STUB_ARGS" | grep -q -- "--allow-sparse" || fail "dry GHO lacks --allow-sparse"
! grep -- "--asset CBBTC" "$STUB_ARGS" | grep -q -- "--allow-sparse" || fail "dry CBBTC got --allow-sparse"

# 9. Bad --ref-lag values are refused before any work.
for bad in CBBTC=0 CBBTC=600001 CBBTC= =100 CBBTC=1e5 CBBTC; do
  rc=0; bash "$SCRIPT" --config /dev/null --out-root "$T/out9" --ref-lag "$bad" > "$T/out.txt" 2>&1 || rc=$?
  [[ $rc == 2 ]] || fail "--ref-lag $bad: rc=$rc"
  has "--ref-lag ASSET=MS"
done

# 10. A check JSON without two ok seams (old binary, seam skipped) fails the staging check.
OUT="$T/out10"; DATA="$T/data10"; mkdir -p "$DATA"; export STUB_ARGS="$T/args10.txt"; : > "$STUB_ARGS"
rc=0; STUB_NO_SEAMS=1 STUB_LOG="$T/merge10.log" run "$OUT" "$DATA" || rc=$?
[[ $rc != 0 ]] || fail "a check without seams must fail"
has "staging check FAILED"
[[ ! -e "$T/merge10.log" ]] || fail "seamless check reached the prod merge"
[[ ! -d "$OUT/.prod-snapshot" ]] || fail "seamless check reached the snapshot"

# 11. A staging check whose level block is missing or not ok fails before the merge.
for v in STUB_NO_LEVEL STUB_LEVEL_BAD; do
  OUT="$T/out11$v"; DATA="$T/data11$v"; mkdir -p "$DATA"; export STUB_ARGS="$T/args11.txt"; : > "$STUB_ARGS"
  rc=0; env "$v=1" STUB_LOG="$T/merge11.log" bash -c "$(declare -f run); T='$T' SCRIPT='$SCRIPT'; run '$OUT' '$DATA'" || rc=$?
  [[ $rc != 0 ]] || fail "$v: a staging check without an ok level must fail"
  has "level not checked ok"
  [[ ! -e "$T/merge11.log" ]] || fail "$v: reached the prod merge"
done
unset STUB_ARGS
echo "backfill-manifest-1218.test.sh: 11 scenarios ok"
