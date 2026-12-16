#!/usr/bin/env bash
# Local runner for the SGX index pipeline (levels + hygiene + membership).
#
#   ./sgx_scrape/run_sgx_indices.sh levels       # daily: last month, upsert
#   ./sgx_scrape/run_sgx_indices.sh membership   # weekly: STI/Next50 + S-REIT Leaders/Low Carbon 40/MSCI SG
#   ./sgx_scrape/run_sgx_indices.sh prune        # weekly: drop null/zero-price rows
#   ./sgx_scrape/run_sgx_indices.sh all          # prune -> levels -> membership
#
# Order matters: prune before levels so a resurrected null row cannot shadow a real close,
# and levels before membership so an index code exists in index_daily_data before any
# company is tagged with it.
set -euo pipefail

PY="${PY:-$HOME/miniconda3/envs/scraper-fix/bin/python}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
LOG="${LOG:-$HERE/../sgx_index_daily.log}"

case "${1:-all}" in
  levels)     "$PY" "$HERE/sgx_index_daily.py" --incremental --write --yes ;;
  membership) "$PY" "$HERE/sgx_index_membership.py" --write --yes ;;
  prune)      "$PY" "$HERE/sgx_index_prune.py" --write --yes ;;
  backfill)   "$PY" "$HERE/sgx_index_daily.py" --since "${2:-2019-01-02}" --write --yes ;;
  all)
    "$PY" "$HERE/sgx_index_prune.py" --write --yes
    "$PY" "$HERE/sgx_index_daily.py" --incremental --write --yes
    "$PY" "$HERE/sgx_index_membership.py" --write --yes
    ;;
  *) echo "unknown mode: $1 (levels|membership|prune|backfill|all)" >&2; exit 2 ;;
esac | tee -a "$LOG"
