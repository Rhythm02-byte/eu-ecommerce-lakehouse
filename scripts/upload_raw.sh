#!/usr/bin/env bash
# Upload the Eurostat files to the 'raw' volume (on Azure the volume is the ADLS 'raw' container).
# Usage: scripts/upload_raw.sh [catalog] [source-dir]     catalog: workspace (Free Edition) or dbw_euecom (Azure)
set -euo pipefail
cd "$(dirname "$0")/.."
CATALOG="${1:-workspace}"; SRC="${2:-../eu-ecommerce-market/data/raw}"
for f in isoc_ec_esels isoc_ec_evals isoc_ec_ib20 isoc_ec_ibos isoc_ec_ibuy codelist_GEO; do
  databricks fs cp --overwrite "$SRC/$f.tsv" "dbfs:/Volumes/$CATALOG/euecom/raw/$f.tsv"
done
