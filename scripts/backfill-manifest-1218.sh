#!/usr/bin/env bash
# HyperSync backfill for every manifest gap (12-18 audit). Stages to --out-root,
# checks staging, merges idempotently (prod-wins), re-checks prod.
# NEVER writes prod directly: merge-idx-gapfill --commit is the only prod write and it
# refuses days >= today. Run --dry-run first per asset to see rows/day.
#
# Ticker IDs are RESOLVED from the onchain-backfill dry-run JSON ("ticker_id"), never
# placeholder 0. The range bounds (--from/--to) are required in commit mode.
#
# Usage:
#   HYPERSYNC_API_KEY=... scripts/backfill-manifest-1218.sh \
#     --config /path/config.yml --out-root /staging/bf1218 --data-root /data \
#     [--from 2026-12-01] [--to 2026-12-17] [--dry-run] [--commit] [--assets GHO,AUSD,...] \
#     [--ref-ticker-id <id>] [--curve-only-ticker <id>]
# Commit flow per asset: onchain-backfill -> continuity-check (staging) ->
# merge-idx-gapfill --commit -> continuity-check (prod). Any check failure aborts (set -e).
set -euo pipefail
CONFIG=""; OUT=""; DATA=""; FROM=""; TO=""; DRY=1; COMMIT=0; REF_ID=""; CURVE_ID=""
ASSETS="GHO,AUSD,CBBTC,CRVUSD,USDTB,WEETH,FRXUSD,WSTETH,OUSD,SYRUPUSDC,MUSD,USDAT,DOLA"
while [[ $# -gt 0 ]]; do case "$1" in
  --config) CONFIG="$2"; shift 2;; --out-root) OUT="$2"; shift 2;; --data-root) DATA="$2"; shift 2;;
  --from) FROM="$2"; shift 2;; --to) TO="$2"; shift 2;;
  --ref-ticker-id) REF_ID="$2"; shift 2;; --curve-only-ticker) CURVE_ID="$2"; shift 2;;
  --dry-run) DRY=1; shift;; --commit) COMMIT=1; DRY=0; shift;;
  --assets) ASSETS="$2"; shift 2;; *) echo "unknown arg $1" >&2; exit 2;; esac; done
[[ -n "$CONFIG" && -n "$OUT" ]] || { echo "--config and --out-root required" >&2; exit 2; }
if (( COMMIT )); then
  [[ -n "$DATA" && -n "$FROM" && -n "$TO" ]] || { echo "--data-root, --from and --to required with --commit" >&2; exit 2; }
fi
FROM="${FROM:-2026-12-01}"; TO="${TO:-2026-12-17}"
resolve_id() { # asset -> ticker_id via dry-run JSON (no network staging write)
  onchain-backfill --config "$CONFIG" --asset "$1" --from "$FROM" --to "$TO" --out-root "$OUT" --dry-run \
    | python3 -c "import sys,json; d=json.load(sys.stdin); tid=d.get('ticker_id'); assert tid and int(tid)!=0, d; print(int(tid))"
}
check_series() { # root id
  local extra=()
  [[ -n "$REF_ID" ]] && extra+=(--ref-ticker-id "$REF_ID" --ref-root "$DATA")
  [[ -n "$CURVE_ID" ]] && extra+=(--curve-only-ticker "$CURVE_ID")
  continuity-check --data-root "$1" --ticker-id "$2" --from "$FROM" --to "$TO" "${extra[@]}" --json
}
IFS=',' read -ra LIST <<< "$ASSETS"
for A in "${LIST[@]}"; do
  echo "== $A $FROM..$TO dry=$DRY commit=$COMMIT"
  if (( DRY )); then
    onchain-backfill --config "$CONFIG" --asset "$A" --from "$FROM" --to "$TO" --out-root "$OUT" --dry-run
    continue
  fi
  ID=$(resolve_id "$A")
  [[ "$ID" =~ ^[1-9][0-9]*$ ]] || { echo "bad ticker id for $A: $ID" >&2; exit 1; }
  echo "   ticker_id=$ID"
  onchain-backfill --config "$CONFIG" --asset "$A" --from "$FROM" --to "$TO" --out-root "$OUT"
  echo "   continuity-check staging $A ($ID)"
  check_series "$OUT" "$ID" > "/tmp/continuity-${A}-staging.json"
  grep -q '"ok": true' "/tmp/continuity-${A}-staging.json" || { echo "staging check FAILED for $A" >&2; cat "/tmp/continuity-${A}-staging.json" >&2; exit 1; }
  merge-idx-gapfill --data-root "$DATA" --staging-root "$OUT" --ticker-id "$ID" --from "$FROM" --to "$TO" --commit
  echo "   continuity-check prod $A ($ID)"
  check_series "$DATA" "$ID" > "/tmp/continuity-${A}-prod.json"
  grep -q '"ok": true' "/tmp/continuity-${A}-prod.json" || { echo "prod check FAILED for $A after merge" >&2; cat "/tmp/continuity-${A}-prod.json" >&2; exit 1; }
done
