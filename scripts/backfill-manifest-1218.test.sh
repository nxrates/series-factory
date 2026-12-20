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
#   * a failed preview check aborts before the snapshot and the prod merge.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
SCRIPT="$HERE/backfill-manifest-1218.sh"
T=$(mktemp -d "${TMPDIR:-/tmp}/bf1218-test.XXXXXX")
trap 'rm -rf "$T"' EXIT
fail() { echo "FAIL: $*" >&2; exit 1; }
mkdir -p "$T/bin"
cat > "$T/bin/onchain-backfill" << 'STUB'
#!/usr/bin/env bash
out=""; asset=""; dry=0
while [[ $# -gt 0 ]]; do case "$1" in --out-root) out="$2"; shift 2;; --asset) asset="$2"; shift 2;; --dry-run) dry=1; shift;; *) shift;; esac; done
if (( dry )); then echo '{"ticker_id": 7}'; else mkdir -p "$out"; echo '{"skipped_days": []}' > "$out/onchain-backfill.$asset.json"; fi
STUB
cat > "$T/bin/continuity-check" << 'STUB'
#!/usr/bin/env bash
root=""
while [[ $# -gt 0 ]]; do case "$1" in --data-root) root="$2"; shift 2;; *) shift;; esac; done
if [[ "$root" == "${STUB_FAIL_ROOT:-/nonexistent}" || ( -n "${STUB_FAIL_PREVIEW:-}" && "$root" == *.merge-preview* ) ]]; then
  echo '[{"ok": false, "jump": {"jumps_over_k": 0}, "ref_missing": 0}]'; exit 1
fi
echo '[{"ok": true, "jump": {"jumps_over_k": 0}, "ref_missing": 0}]'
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
echo "GHO=9" > "$T/refmap.txt"
run() { # out-root data-root -> combined output in $T/out.txt, returns script rc
  local rc=0
  bash "$SCRIPT" --config /dev/null --out-root "$1" --data-root "$2" --from 2026-08-10 --to 2026-08-11 \
    --commit --assets GHO --ref-map "$T/refmap.txt" > "$T/out.txt" 2>&1 || rc=$?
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
echo "backfill-manifest-1218.test.sh: 5 scenarios ok"
