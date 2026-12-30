#!/usr/bin/env bash
# Run in Azure Cloud Shell (Bash), from inside this folder:  bash deploy.sh
set -euo pipefail
LOCATION=${LOCATION:-centralindia}
SUFFIX=${SUFFIX:-$RANDOM}
RG=rg-configguard
STORAGE=stcfgguard$SUFFIX
APP=func-configguard-$SUFFIX

az group create -n $RG -l $LOCATION -o none
az storage account create -n $STORAGE -g $RG -l $LOCATION --sku Standard_LRS --allow-blob-public-access false -o none
az functionapp create -g $RG -n $APP --storage-account $STORAGE \
  --flexconsumption-location $LOCATION --runtime python --runtime-version 3.12 -o none
rm -f app.zip && zip -qr app.zip function_app.py host.json requirements.txt core -x '*__pycache__*'
az functionapp deployment source config-zip -g $RG -n $APP --src app.zip --build-remote true -o none

# upload demo data (3 tenants)
python3 -m venv .venv && .venv/bin/pip install -q azure-storage-blob jsonschema
DATA_CONNECTION=$(az storage account show-connection-string -n $STORAGE -g $RG --query connectionString -o tsv) \
  .venv/bin/python seed.py

echo "export APP=$APP RG=$RG STORAGE=$STORAGE" > azure.env
echo "Done. App: https://$APP.azurewebsites.net"
echo "Key:  az functionapp keys list -g $RG -n $APP --query functionKeys.default -o tsv"
