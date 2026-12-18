#!/usr/bin/env bash
# Deploy the checked-in resource definitions using Azure Resource Manager.
# Prerequisites: Azure CLI, jq, an existing factory and storage account, and RBAC.
set -euo pipefail
cd "$(dirname "$0")/.."
ENVIRONMENT=${1:?Usage: deploy.sh dev|prod}
case "$ENVIRONMENT" in dev|prod) ;; *) exit 2;; esac
CFG="config/$ENVIRONMENT.json"
RG=$(jq -er .resource_group "$CFG")
FACTORY=$(jq -er .factory "$CFG")
STORAGE=$(jq -er .storage_account "$CFG")
[[ "$FACTORY" != REPLACE && "$STORAGE" != REPLACE ]] || { echo 'Edit config first'; exit 2; }
SUB=$(az account show --query id -o tsv)
BASE="https://management.azure.com/subscriptions/$SUB/resourceGroups/$RG/providers/Microsoft.DataFactory/factories/$FACTORY"
# Storage containers are provisioned separately.
# All five DEV containers have already been created in ADLS Gen2.
# This deployment script focuses exclusively on ADF resources.
# ADF uses its managed identity to access the storage containers.
TMP=$(mktemp)
trap 'rm -f "$TMP"' EXIT
# Deploy in dependency order; triggers are not started by this script.
for kind in linkedServices datasets dataflows pipelines triggers; do
  for file in adf/"$kind"/*.json; do
    name=$(jq -er .name "$file")
    jq --arg url "https://$STORAGE.dfs.core.windows.net" --arg env "$ENVIRONMENT" '
      if .name == "ls_lake" then .properties.typeProperties.url=$url
      elif .name == "pl_seismic_end_to_end" then .properties.parameters.env.defaultValue=$env
      elif .name == "tr_seismic_15min" then .properties.pipelines[0].parameters.env=$env | del(.properties.runtimeState)
      else . end' "$file" > "$TMP"
    az rest --method put --url "$BASE/$kind/$name?api-version=2018-06-01" --body "@$TMP" --only-show-errors >/dev/null
    echo "Deployed $kind/$name"
  done
done
