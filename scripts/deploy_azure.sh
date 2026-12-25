#!/usr/bin/env bash
# Create the Azure resources, deploy the job, upload the data and run it once. COSTS MONEY: set a budget alert first.
# Needs: az (logged in), databricks CLI, uv, jq.   Usage: scripts/deploy_azure.sh [location] [resource-group]
set -euo pipefail
cd "$(dirname "$0")/.."
LOCATION="${1:-germanywestcentral}"; RG="${2:-rg-euecom}"

az group create -n "$RG" -l "$LOCATION" -o none
OUT=$(az deployment group create -g "$RG" -f infra/main.bicep --query properties.outputs -o json)
ACCOUNT=$(jq -r .storageAccount.value <<<"$OUT")
CONNECTOR=$(jq -r .accessConnectorId.value <<<"$OUT")
DATABRICKS_HOST=$(jq -r .databricksUrl.value <<<"$OUT")
export DATABRICKS_HOST DATABRICKS_AUTH_TYPE=azure-cli

# The storage credential is the one object a bundle can't create
databricks storage-credentials get euecom >/dev/null 2>&1 ||
  databricks storage-credentials create --json \
    "{\"name\": \"euecom\", \"azure_managed_identity\": {\"access_connector_id\": \"$CONNECTOR\"}}"

databricks bundle deploy -t azure --var "storage_account=$ACCOUNT"
scripts/upload_raw.sh dbw_euecom
databricks bundle run -t azure --var "storage_account=$ACCOUNT" lakehouse_pipeline
echo "Done: $DATABRICKS_HOST   Remember scripts/teardown.sh when finished."
