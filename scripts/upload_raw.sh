#!/usr/bin/env bash
# Upload the Eurostat files used by the pipeline to the 'raw' container.
# Usage: scripts/upload_raw.sh <storage-account> [source-dir]
set -euo pipefail
ACCT="$1"; SRC="${2:-../eu-ecommerce-market/data/raw}"
for f in isoc_ec_ib20.tsv isoc_ec_esels.tsv codelist_GEO.tsv; do
  az storage blob upload --auth-mode login --account-name "$ACCT" \
    -c raw -f "$SRC/$f" -n "$f" --overwrite
done
