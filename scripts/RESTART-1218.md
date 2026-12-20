# Collector restart / re-enable list (12-18) — commands per node, gated where price-path
Observed state: see manifest audit. Price-path rolls ONLY via price-path-gate.py (lock, no --force).
Proxy top-up (owner): webshare >=250 GB plan (entry 1 TB fine); decodo 500 GB. Post-fix need ~0.19 TB/mo (RPC-BYTES-1218).

## Vienna (SoT .idx + QuestDB btr-questdb-data)
- nxr-oracle: rollout restart (onchain_rpc route now direct on main; verify image sha has fix/rpc-bytes)
  kubectl -n nxr rollout restart deploy/nxr-oracle   # price-path-adjacent (.idx producer): gate first
- nxr (sink/tdwap): kubectl -n nxr rollout restart deploy/nxr
- nxr-crypto: kubectl -n nxr rollout restart deploy/nxr-crypto
- CronJobs suspended: nxr-weights, nxr-weights-discover (resume only after proxy top-up + direct pacing fix):
  kubectl -n nxr patch cronjob nxr-weights --type merge -p '{"spec":{"suspend":false}}'
  kubectl -n nxr patch cronjob nxr-weights-discover --type merge -p '{"spec":{"suspend":false}}'
- nxr-backfill (archive OHLC, NOT HyperSync): leave suspended; HyperSync path is onchain-backfill.

## nx-b (QuestDB replica)
- verify replica lag 0 after Vienna writes settle; no collector restart needed for history.

## nx-a (recovery tail 12-18)
- nxr-oracle already resumed 18:14Z (owner 19:55Z roll). Vienna lacks 12-18T18:14-21:03; nx-a lacks 12-16/17.
  Reconcile by merge-idx-gapfill from nx-a copy into Vienna staging, then continuity-check.

## btr namespace (keepers crashloop: eth_chainId probe, no egress proxy carried)
- btr-keeper-guards-monad-2 / btr-keeper-risk-monad-2: fix CM uses=[direct,...] or fallback_direct_when_no_proxies=true,
  then: kubectl -n btr rollout restart deploy/btr-keeper-guards-monad-2 deploy/btr-keeper-risk-monad-2
- Error jobs nxr-price-path-coherence, nxr-signer-cm-drift: inspect logs before re-run; price-path job via gate only.

## Backfill execution order
1. Top up proxies (owner) OR confirm direct routes; HyperSync itself needs 0 proxy.
2. Dry-run per asset (scripts/backfill-manifest-1218.sh --dry-run): record rows/day.
3. Real run: scripts/backfill-manifest-1218.sh --commit (resolves real ticker IDs from dry-run JSON, never ID=0; stages -> continuity-check staging -> merge-idx-gapfill --commit prod-wins -> continuity-check prod; aborts on any check failure).
4. Recompute derived: s10-from-idx + merge-idx (TDWAP) over filled ranges (backfill-all pipeline steps).
5. 12-18 tail and 12-19: the script default TO=12-17 leaves 12-18T00:00..~21:50Z unfilled; today is
   12-20 so 12-18 and 12-19 are backfillable (`--to 2026-12-19`). Live collectors own only today;
   merge fills ONLY prod holes > max_gap, so staged rows never interleave with the live tail.
   Snapshots of prod shards are taken before each merge (no in-place backup otherwise).
7. WBTC basis: BLOCKED. WBTC/USD is not a stored pool_legs composite, so no tool here stages it;
   the basis CSV can only be regenerated after a WBTC/USD .idx backfill exists. Do not run step 7
   expecting this script to produce it.
6. ref_idx_200ms 6 stopped feeds: regenerate from repaired .idx via /v1/idx path (not HyperSync).
   ref_marks CMC/CG + PYUSD stop: NOT chain history — config/proxy fix, cannot backfill.
