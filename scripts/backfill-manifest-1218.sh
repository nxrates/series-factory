#!/usr/bin/env bash
# HyperSync backfill for every manifest gap (12-18 audit). Stages to --out-root,
# checks staging, merges idempotently (prod-wins), re-checks prod.
# NEVER writes prod directly: merge-idx-gapfill --commit is the only prod write and it
# refuses days >= today. Run --dry-run first per asset to see rows/day.
#
# Ticker IDs are RESOLVED offline via `onchain-backfill --print-ticker-id` (JSON
# "ticker_id"; no network, no second full dry-run pass), never placeholder 0. The
# range bounds (--from/--to) are required in commit mode.
#
# --allow-sparse A,B,...: pass onchain-backfill --allow-sparse for THESE assets only
# (a leg dropped by the hold cap > 25% of the range is accepted; the dropped % stays
# in the sidecar leg_dropped_by_hold_cap_pct). Default: none (fail closed).
#
# --ref-lag ASSET=MS (repeatable): continuity-check --jump-ref-lag-ms MS for that
# asset in all three checks (staging, preview, prod). ONLY for wrapped/on-chain
# assets checked against a CEX reference (CBBTC vs BTC/USD): the pool lags sharp
# 1-min CEX moves; a step is excused only if it matches the reference over a
# lagged window (continuity_check.rs module doc). Default: strict (no lag) for
# every asset. MS in 1..600000.
#
# --allow-empty-legs A,B,...: pass onchain-backfill --allow-empty-legs for THESE assets
# only (a configured leg with no usable swap in lookback + range is excluded and listed in
# the sidecar legs_excluded, e.g. DOLA's dead ethereum uniswap-v4 pool). Default: none (a
# zero-event leg fails the asset: it may be a wrong pool id or topic).
#
# Quote -> USD: onchain-backfill converts each leg at t by the NXR <Q>/USD .idx under
# --data-root (--bridge-root), the same series every check here uses as the reference
# (12-18: a bridge folded into the TWAP lagged USDC/USD one minute on every stable).
# A USDT/USDS bridge is used only if it passes the strict jump check against USDC/USD over
# the whole grid; otherwise its legs are excluded (sidecar bridges_rejected).
#
# Seams: every check runs with --seam-root $DATA: the two steps straddling the range edges
# (FROM-1 23:59 -> FROM 00:01, TO 23:59 -> TO+1 00:01) are jump-checked against the prod
# neighbour days, so a level offset at the outer stitch fails like an inner one.
# Each passing check prints its jumps / lag_excused / seam counts.
#
# Level (r6): the staging check also runs --level-root $DATA --level-bridge-id REF: the
# staged series' ratio to its reference against the live prod ratio on every overlapping
# minute (12-15 before the gap, 12-18 after ~21:5x), so a constant level offset or a
# live|backfill stitch inside a partly live day fails (K * sigma * sqrt(t), sigma of the
# live ratio over the 7 days before FROM). The staging check refuses a JSON without an ok
# level block; preview and prod (prod wins on overlap) only repeat it trivially.
#
# --commit REQUIRES --ref-map <file> (ticker_id=ref_id or asset=ref_id lines;
# "-" = explicitly no reference, not allowed in commit mode).
# Every asset in --commit mode must have a nonzero reference; the script fails
# closed if the reference is missing, if continuity-check emits jump:null, or if
# ref_missing/ref_missing_shards > 0. A single global --ref-ticker-id is rejected
# in --commit mode (per-asset refs differ by family).
#
# Staging check: onchain-backfill writes shards only for days with rows, so the
# staging continuity-check is range-wide EXCEPT days listed in the sidecar
# skipped_days, passed via --allow-days (checked-root missing only; reference
# shards never tolerated). The prod check stays strict range-wide.
#
# Usage:
#   HYPERSYNC_API_KEY=... scripts/backfill-manifest-1218.sh \
#     --config /path/config.yml --out-root /staging/bf1218 --data-root /data \
#     --from 2026-12-01 --to 2026-12-17 --commit [--assets GHO,AUSD,...] \
#     --ref-map refmap.txt [--force] [--allow-sparse GHO,...] [--ref-lag CBBTC=180000]... [--allow-empty-legs DOLA,...]
#     [--curve-only-ticker <id>]... (repeatable; curve-only
#     assets CRVUSD/USDTB/USDAT — pass each resolved id; see GAP-MANIFEST
#     families.pool_legs.assets curve_only flags. Only USDAT shows 60-300s gaps
#     in the audit, but all three get the 300s allowance when listed.)
# Commit flow per asset: onchain-backfill -> continuity-check (staging) ->
# merge-idx-gapfill preview (dry run, post-merge state of the whole range under
# $OUT/.merge-preview/$ID, never prod) -> continuity-check (preview, strict like
# prod: gaps, dup/ooo, flat runs, jumps at the prod|staging seams) -> snapshot
# prod shards -> merge-idx-gapfill --commit --preview-root (fills ONLY prod
# holes > --max-gap-ms, never interleaving with live rows; refuses unless the
# post-merge state still equals the checked preview) -> continuity-check (prod).
# Any check failure aborts with the failing asset named; a preview failure
# leaves prod unwritten.
# --force is passed to onchain-backfill (re-stage over existing staging shards,
# sidecar and manifest): needed to re-run after a staging check failure, since
# staging is otherwise refused as already written (onchain_backfill.rs precheck).
# Prod shards are snapshotted per day under $OUT/.prod-snapshot/$ID/<day>.idx
# plus manifest.json, before the merge. Files the merge CREATES (no pre-merge
# copy: a new day, a new asset dir, a new manifest) are listed in
# $OUT/.prod-created-$ID.txt BEFORE the merge (preview days and manifest absent
# from prod, fsync'd, so an interrupted run still lists them) and cross-checked
# by diffing the dir listing after it.
# A merge or prod-check failure prints the restore commands (cp for snapshots,
# rm for created shards, then merge-idx-gapfill --refresh-manifest); it does NOT
# restore for you: prod is already written. manifest.json is never copied back:
# the live writer upserts it at every day rotation, so the snapshot copy goes
# stale; it is kept as a forensic copy only.
# WBTC: BLOCKED here. The WBTC/USD leg is not a stored pool_legs composite, so
# there is no WBTC asset to stage; its basis CSV is regenerated from the
# backfilled .idx afterwards (run-order step 7) and cannot be produced by this
# script.
set -euo pipefail
CONFIG=""; OUT=""; DATA=""; FROM=""; TO=""; DRY=1; COMMIT=0; REF_ID=""; REF_MAP=""; CURVE_IDS=(); FORCE=0
SPARSE=""; EMPTY=""; declare -A LAG=()
ASSETS="GHO,AUSD,CBBTC,CRVUSD,USDTB,WEETH,FRXUSD,WSTETH,OUSD,SYRUPUSDC,MUSD,USDAT,DOLA"
while [[ $# -gt 0 ]]; do case "$1" in
  --config) CONFIG="$2"; shift 2;; --out-root) OUT="$2"; shift 2;; --data-root) DATA="$2"; shift 2;;
  --from) FROM="$2"; shift 2;; --to) TO="$2"; shift 2;;
  --ref-ticker-id) REF_ID="$2"; shift 2;; --ref-map) REF_MAP="$2"; shift 2;;
  --curve-only-ticker) CURVE_IDS+=("$2"); shift 2;; --force) FORCE=1; shift;;
  --dry-run) DRY=1; shift;; --commit) COMMIT=1; DRY=0; shift;;
  --assets) ASSETS="$2"; shift 2;; --allow-sparse) SPARSE="$2"; shift 2;; --allow-empty-legs) EMPTY="$2"; shift 2;;
  --ref-lag) [[ "${2:-}" =~ ^([A-Za-z0-9]+)=([1-9][0-9]*)$ ]] && (( BASH_REMATCH[2] <= 600000 )) \
      || { echo "--ref-lag ASSET=MS (1..600000), got '${2:-}'" >&2; exit 2; }
    LAG[${BASH_REMATCH[1]^^}]=${BASH_REMATCH[2]}; shift 2;;
  *) echo "unknown arg $1" >&2; exit 2;; esac; done
[[ -n "$CONFIG" && -n "$OUT" ]] || { echo "--config and --out-root required" >&2; exit 2; }
if (( COMMIT )); then
  [[ -n "$DATA" && -n "$FROM" && -n "$TO" ]] || { echo "--data-root, --from and --to required with --commit" >&2; exit 2; }
  [[ -n "$REF_MAP" ]] || { echo "--ref-map required with --commit (per-asset reference; global --ref-ticker-id rejected)" >&2; exit 2; }
  [[ -z "$REF_ID" ]] || { echo "--ref-ticker-id rejected with --commit: use --ref-map (one ref does not fit all families)" >&2; exit 2; }
fi
FROM="${FROM:-2026-12-01}"; TO="${TO:-2026-12-17}"
resolve_id() { # asset -> ticker_id, offline (no network, no staging write)
  onchain-backfill --config "$CONFIG" --asset "$1" --from "$FROM" --to "$TO" --out-root "$OUT" --print-ticker-id \
    | python3 -c "import sys,json; d=json.load(sys.stdin); tid=d.get('ticker_id'); assert tid and int(tid)!=0, d; print(int(tid))"
}
sparse_flag() { # asset -> --allow-sparse iff listed in --allow-sparse
  [[ ",${SPARSE^^}," == *",${1^^},"* ]] && echo --allow-sparse || true
}
empty_flag() { # asset -> --allow-empty-legs iff listed in --allow-empty-legs
  [[ ",${EMPTY^^}," == *",${1^^},"* ]] && echo --allow-empty-legs || true
}
ref_for_id() { # ticker_id -> ref_id from --ref-map ("-" or missing = empty); asset lines also accepted
  local want="$1" asset="$2" line k v
  [[ -n "$REF_MAP" ]] || return 1
  while IFS= read -r line; do
    line="${line%%#*}"; line="$(printf '%s' "$line" | tr -d '[:space:]')"
    [[ -z "$line" ]] && continue
    k="${line%%=*}"; v="${line#*=}"
    if [[ "$k" == "$want" || "$k" == "$asset" ]]; then
      [[ "$v" == "-" || -z "$v" ]] && return 1
      printf '%s' "$v"; return 0
    fi
  done < "$REF_MAP"
  return 1
}
check_series() { # root id ref_id [allow-days-file] [level]   (uses $A for --ref-lag)
  local extra=(--ref-ticker-id "$3" --ref-root "$DATA" --seam-root "$DATA")
  [[ "${5:-}" == level ]] && extra+=(--level-root "$DATA" --level-bridge-id "$3")
  [[ -n "${LAG[${A^^}]:-}" ]] && extra+=(--jump-ref-lag-ms "${LAG[${A^^}]}")
  for cid in "${CURVE_IDS[@]}"; do extra+=(--curve-only-ticker "$cid"); done
  [[ -n "${4:-}" ]] && extra+=(--allow-days "$4")
  continuity-check --data-root "$1" --ticker-id "$2" --from "$FROM" --to "$TO" "${extra[@]}" --json
}
assert_jump_ok() { # file asset label
  python3 - "$1" "$2" "$3" << 'PY'
import json,sys
path,asset,label=sys.argv[1:4]
rows=json.load(open(path)); r=rows[0] if isinstance(rows,list) else rows
j=r.get("jump")
assert j is not None, f"{label} {asset}: jump null (reference silently off)"
assert int(r.get("ref_missing",0) or 0)==0, f"{label} {asset}: ref_missing={r.get('ref_missing')}"
assert not r.get("ref_missing_shards"), f"{label} {asset}: ref_missing_shards={r.get('ref_missing_shards')}"
assert int(j.get("jumps_over_k",0) or 0)==0, f"{label} {asset}: jumps_over_k={j.get('jumps_over_k')}"
assert r.get("ok") is True, f"{label} {asset}: ok != true: {json.dumps(r)[:800]}"
seams=j.get("seams")
assert isinstance(seams,list) and len(seams)==2 and all(s.get("ok") is True for s in seams), f"{label} {asset}: seams not both checked ok: {seams}"
lv=""
if label=="staging":
    l=r.get("level")
    assert isinstance(l,dict) and l.get("ok") is True and int(l.get("points",0) or 0)>0, f"{label} {asset}: level not checked ok: {json.dumps(l)[:800]}"
    lv=f" level max={l['max_abs_bps']:.2f}bp mean={l['mean_bps']:.2f}bp thr={l['threshold_bps']:.2f}bp points={l['points']} stitches={len(l.get('stitches') or [])}"
print(f"   {label} {asset}: ok jumps=0 lag_excused={j.get('lag_excused', 0)} seams=2 ok{lv}")
PY
}
restore_hint() { # snap-dir prod-dir created-list ticker-id
  local snap="$1" dest="$2" created="$3" id="$4" f any=0
  echo "restore (whole-day revert to the first snapshot; re-merges of those days are lost):"
  shopt -s nullglob
  if [[ -d "$snap" ]]; then
    for f in "$snap"/*.idx; do echo "  cp -p $f $dest/"; any=1; done
  fi
  shopt -u nullglob
  if grep -q '\.idx$' "$created" 2>/dev/null; then
    echo "  # created by a merge (no pre-merge copy): delete to revert"
    while IFS= read -r f; do [[ "$f" == *.idx ]] && { echo "  rm -f $dest/$f"; any=1; }; done < "$created"
  fi
  if (( any )); then
    # Never cp the snapshot manifest back: the live writer upserted days into
    # the prod one since. Rebuild it from disk (drops rm'd days, re-hashes cp'd).
    echo "  # then rebuild manifest.json from the shards on disk (keeps live-writer days):"
    echo "  merge-idx-gapfill --data-root $DATA --staging-root $OUT --ticker-id $id --from $FROM --to $TO --refresh-manifest"
    [[ -f "$snap/manifest.json" ]] && echo "  # $snap/manifest.json is a forensic copy only: do not cp it back"
  fi
  (( any )) || echo "  nothing to restore (no prod file before the merge, none created)"
}
fsync_file() { # path: data + parent dir durable before the prod write
  python3 -c 'import os,sys
p=sys.argv[1]
for q in (p, os.path.dirname(os.path.abspath(p))):
    fd=os.open(q, os.O_RDONLY); os.fsync(fd); os.close(fd)' "$1"
}
prod_files() { # dir -> basenames of its .idx shards and manifest.json, one per line
  local f
  shopt -s nullglob
  for f in "$1"/*.idx "$1"/manifest.json; do [[ -e "$f" ]] && basename "$f"; done
  shopt -u nullglob
}
TMPD=$(mktemp -d "${TMPDIR:-/tmp}/backfill1218.XXXXXX")
trap 'rm -rf "$TMPD"' EXIT
IFS=',' read -ra LIST <<< "$ASSETS"
for A in "${LIST[@]}"; do
  echo "== $A $FROM..$TO dry=$DRY commit=$COMMIT"
  if (( DRY )); then
    onchain-backfill --config "$CONFIG" --asset "$A" --from "$FROM" --to "$TO" --out-root "$OUT" --bridge-root "${DATA:-/data}" --dry-run $(sparse_flag "$A") $(empty_flag "$A")
    continue
  fi
  ID=$(resolve_id "$A")
  [[ "$ID" =~ ^[1-9][0-9]*$ ]] || { echo "bad ticker id for $A: $ID" >&2; exit 1; }
  REF=$(ref_for_id "$ID" "$A") || { echo "--commit: no nonzero reference for $A (id $ID) in $REF_MAP" >&2; exit 1; }
  [[ "$REF" =~ ^[1-9][0-9]*$ ]] || { echo "bad ref id for $A: $REF" >&2; exit 1; }
  # continuity-check only special-cases ref_root==data_root && ref_id==id; here the
  # ref root is always $DATA, so REF==ID makes the jump check a self-comparison.
  [[ "$REF" != "$ID" ]] || { echo "--commit: ref id $REF equals ticker id $ID for $A (self-comparison); fix $REF_MAP" >&2; exit 1; }
  echo "   ticker_id=$ID ref_ticker_id=$REF ref_lag_ms=${LAG[${A^^}]:-0} allow_sparse=$([[ -n "$(sparse_flag "$A")" ]] && echo 1 || echo 0) allow_empty_legs=$([[ -n "$(empty_flag "$A")" ]] && echo 1 || echo 0)"
  onchain-backfill --config "$CONFIG" --asset "$A" --from "$FROM" --to "$TO" --out-root "$OUT" --bridge-root "$DATA" $( (( FORCE )) && echo --force ) $(sparse_flag "$A") $(empty_flag "$A")
  # Staged-day set from the sidecar: days with no staged rows are tolerated only there.
  ALLOW="$OUT/.allow-days-${A}.txt"
  python3 - "$OUT/onchain-backfill.${A}.json" "$ALLOW" << 'PY'
import json,sys
d=json.load(open(sys.argv[1]))
open(sys.argv[2],"w").write("\n".join(d.get("skipped_days",[])) + ("\n" if d.get("skipped_days") else ""))
PY
  echo "   continuity-check staging $A ($ID)"
  # set -e would abort on a nonzero continuity-check before the message below;
  # capture the status so a failing check always names itself.
  rc=0; check_series "$OUT" "$ID" "$REF" "$ALLOW" level > "$TMPD/continuity-${A}-staging.json" || rc=$?
  if (( rc != 0 )) || ! assert_jump_ok "$TMPD/continuity-${A}-staging.json" "$A" staging; then
    echo "staging check FAILED for $A (continuity-check rc=$rc)" >&2
    cat "$TMPD/continuity-${A}-staging.json" >&2; exit 1
  fi
  CHECK_GAP="${MAX_GAP_MS:-60000}"
  for cid in "${CURVE_IDS[@]}"; do [[ "$cid" == "$ID" ]] && CHECK_GAP=300000; done   # continuity-check --curve-only-ticker gap
  MERGE=(merge-idx-gapfill --data-root "$DATA" --staging-root "$OUT" --ticker-id "$ID" --from "$FROM" --to "$TO"
    --max-gap-ms "${MAX_GAP_MS:-60000}" --check-max-gap-ms "$CHECK_GAP")
  # Preflight on the exact rows the merge will write: preview the post-merge
  # state of the whole range (never prod) and run the strict prod check on it.
  PREVIEW="$OUT/.merge-preview/$ID"
  rm -rf "$PREVIEW"
  echo "   merge preview $A ($ID)"
  "${MERGE[@]}" --preview-root "$PREVIEW" > "$TMPD/merge-${A}-preview.json" \
    || { echo "merge preview FAILED for $A: prod NOT written" >&2; exit 1; }
  rc=0; check_series "$PREVIEW" "$ID" "$REF" "" > "$TMPD/continuity-${A}-preview.json" || rc=$?
  if (( rc != 0 )) || ! assert_jump_ok "$TMPD/continuity-${A}-preview.json" "$A" preview; then
    echo "preview check FAILED for $A (continuity-check rc=$rc): prod NOT written" >&2
    cat "$TMPD/continuity-${A}-preview.json" >&2; exit 1
  fi
  echo "   snapshot prod shards $A ($ID)"
  # merge rewrites the prod shard in place (no backup): copy each file ONCE,
  # plus the manifest. A re-run with a WIDER range snapshots the new days
  # and KEEPS the existing per-day copies (pristine: they are the pre-merge
  # bytes of the first run that touched that day). A copy failure leaves no
  # partial snapshot dir: copies go to $SNAP.tmp, renamed only on success.
  # NOTE: a kept day is the state at its first snapshot, not at the start of
  # this run: restoring it also reverts any later successful merge of that day.
  SNAP="$OUT/.prod-snapshot/$ID"
  PDIR="$DATA/indexes/$ID"
  # Files a merge creates have no pre-merge copy: they are recorded here (diff
  # of the dir listing before/after the merge) so the restore deletes them. A
  # file an EARLIER run created is merge output too: never snapshot it (its
  # pristine state is "absent"), keep it on the delete list.
  CREATED="$OUT/.prod-created-$ID.txt"
  touch "$CREATED"
  PRE="$TMPD/prod-pre-$ID.txt"
  prod_files "$PDIR" > "$PRE"
  mkdir -p "$SNAP"
  while IFS= read -r b; do
    grep -qxF "$b" "$CREATED" && continue
    [[ -e "$SNAP/$b" ]] && continue   # first snapshot wins (pristine)
    rm -rf "$SNAP.tmp"; mkdir -p "$SNAP.tmp"
    cp -p "$PDIR/$b" "$SNAP.tmp/$b" || { rm -rf "$SNAP.tmp"; echo "snapshot copy FAILED for $A: $PDIR/$b" >&2; exit 1; }
    mv "$SNAP.tmp/$b" "$SNAP/$b"
  done < "$PRE"
  rm -rf "$SNAP.tmp"
  # Every pre-merge file must be restorable: snapshotted, or earlier merge output.
  while IFS= read -r b; do
    grep -qxF "$b" "$CREATED" || [[ -e "$SNAP/$b" ]] || { echo "snapshot MISSING $b for $A ($ID): refusing to merge without a backup" >&2; exit 1; }
  done < "$PRE"
  # Record what the merge WILL create before it runs: an interrupt (SIGINT,
  # SIGHUP, dropped ssh) mid-merge skips record_created, and a re-run would
  # then snapshot that merge output as if it were pristine. Preview days =
  # post-merge days; those absent from prod are new shards; so is a manifest.
  shopt -s nullglob
  for f in "$PREVIEW/indexes/$ID"/*.idx; do
    b=$(basename "$f")
    grep -qxF "$b" "$PRE" || grep -qxF "$b" "$CREATED" || echo "$b" >> "$CREATED"
  done
  shopt -u nullglob
  grep -qxF manifest.json "$PRE" || grep -qxF manifest.json "$CREATED" || echo manifest.json >> "$CREATED"
  fsync_file "$CREATED"
  restore_hint "$SNAP" "$PDIR" "$CREATED" "$ID"
  record_created() { # cross-check: anything else the merge created
    local b
    while IFS= read -r b; do
      grep -qxF "$b" "$PRE" || grep -qxF "$b" "$CREATED" || echo "$b" >> "$CREATED"
    done < <(prod_files "$PDIR")
  }
  echo "   merge $A ($ID)"
  rc=0; "${MERGE[@]}" --preview-root "$PREVIEW" --commit || rc=$?
  record_created
  if (( rc != 0 )); then
    echo "merge FAILED for $A (rc=$rc): prod may be PARTLY written" >&2
    restore_hint "$SNAP" "$PDIR" "$CREATED" "$ID" >&2
    exit 1
  fi
  echo "   continuity-check prod $A ($ID)"
  rc=0; check_series "$DATA" "$ID" "$REF" "" > "$TMPD/continuity-${A}-prod.json" || rc=$?
  if (( rc != 0 )) || ! assert_jump_ok "$TMPD/continuity-${A}-prod.json" "$A" prod; then
    echo "prod check FAILED for $A after merge (continuity-check rc=$rc): prod is WRITTEN" >&2
    cat "$TMPD/continuity-${A}-prod.json" >&2
    restore_hint "$SNAP" "$PDIR" "$CREATED" "$ID" >&2
    exit 1
  fi
done
