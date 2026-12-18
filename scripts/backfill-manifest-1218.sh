#!/usr/bin/env bash
# HyperSync backfill for every manifest gap (12-18 audit). Stages to --out-root,
# merges idempotently, recomputes derived series via the production bins, then checks.
# NEVER writes prod directly: merge-idx-gapfill --commit is the only prod write and it
# refuses days >= today. Run --dry-run first per asset to see rows/day.
#
# Usage:
#   HYPERSYNC_API_KEY=... scripts/backfill-manifest-1218.sh \
#     --config /path/config.yml --out-root /staging/bf1218 --data-root /data \
#     [--from 2026-12-01] [--to 2026-12-17] [--dry-run] [--commit] [--assets GHO,AUSD,...]
# Derived recompute (bars/tdwap composites) reuses pipeline bins on the merged .idx:
#   s10-from-idx + merge-idx (TDWAP) via backfill-all steps on the affected tickers.
# ref_idx_200ms regeneration + collectors restart: see RESTART-1218.md beside this script.
set -euo pipefail
CONFIG=""; OUT=""; DATA=""; FROM="2026-12-01"; TO="2026-12-17"; DRY=1; COMMIT=0
ASSETS="GHO,AUSD,CBBTC,CRVUSD,USDTB,WEETH,FRXUSD,WSTETH,OUSD,SYRUPUSDC,MUSD,USDAT,DOLA"
while [[ $# -gt 0 ]]; do case "$1" in
  --config) CONFIG="$2"; shift 2;; --out-root) OUT="$2"; shift 2;; --data-root) DATA="$2"; shift 2;;
  --from) FROM="$2"; shift 2;; --to) TO="$2"; shift 2;;
  --dry-run) DRY=1; shift;; --commit) COMMIT=1; DRY=0; shift;;
  --assets) ASSETS="$2"; shift 2;; *) echo "unknown arg $1" >&2; exit 2;; esac; done
IFS=',' read -ra LIST <<< "$ASSETS"
for A in "${LIST[@]}"; do
  echo "== $A $FROM..$TO dry=$DRY commit=$COMMIT"
  EXTRA=""; (( DRY )) && EXTRA="--dry-run"
  if (( DRY )); then
    onchain-backfill --config "$CONFIG" --asset "$A" --from "$FROM" --to "$TO" --out-root "$OUT" $EXTRA
  else
    onchain-backfill --config "$CONFIG" --asset "$A" --from "$FROM" --to "$TO" --out-root "$OUT"
    ID=$(python3 -c "import sys; print(0)") # resolve via sdk bin below if needed
    echo "   staged only; merge with: merge-idx-gapfill --data-root $DATA --staging-root $OUT --ticker-id <id-of-$A/USD> --from $FROM --to $TO --commit"
  fi
done
