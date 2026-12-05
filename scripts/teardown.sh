#!/usr/bin/env bash
# Delete everything this project created, so nothing keeps billing.
# Usage: scripts/teardown.sh [resource-group]
set -euo pipefail
RG="${1:-rg-euecom}"
az group delete -n "$RG" --yes --no-wait
echo "Deleting $RG (Databricks also removes its managed resource group)."
