# ConfigGuard: catch bad setting changes, orchestrate runs, rerun failures

## Architecture
```mermaid
flowchart TD
  C[Settings change] -->|POST /changes| K{3 checks: format, values, test run}
  K -->|fail| X[Rejected, never saved]
  K -->|pass| V[(Immutable version in Blob)]
  V --> O[Durable rollout orchestrator]
  O --> T1[Canary tenant]
  T1 -->|errors rise| R[Restore old version, rerun, alert]
  T1 -->|healthy| W[Waves of 2, 4, ... tenants]
  W -->|errors rise| R
  L[(landing/ files)] --> S[Timer every 1 min] --> E[Run orchestrator, 3 attempts]
  E --> D{Schema drift?}
  D -->|new optional column| N[extras/ saved, report unchanged]
  D -->|breaking| P[quarantine/, pause, alert]
  D -->|none| G[staging/ -> validate -> published/]
  E --> RR[(runs/ records)]
  H[POST /rerun] --> E
```

| Need | Azure service |
|---|---|
| Orchestration, retry, schedule | Azure Functions (Flex Consumption) + Durable Functions |
| Settings, state, data, run records | Blob Storage |
| Alerts | Application Insights (search `CONFIGGUARD_ALERT`), optional `ALERT_WEBHOOK_URL` |

## Run locally (no Azure)
    pip install -r requirements.txt pytest
    python -m pytest -q tests
    python demo.py

## Deploy
Upload the zip to Azure Cloud Shell, then:

    unzip configguard.zip && cd configguard && bash deploy.sh

## Live demo (Cloud Shell)
    source azure.env
    KEY=$(az functionapp keys list -g $RG -n $APP --query functionKeys.default -o tsv)
    API=https://$APP.azurewebsites.net/api
    CONN=$(az storage account show-connection-string -n $STORAGE -g $RG --query connectionString -o tsv)
    post(){ curl -s -X POST "$API/$1" -H "x-functions-key: $KEY" -H "Content-Type: application/json" -d "$2"; echo; }
    drop(){ az storage blob upload --connection-string "$CONN" -c configguard -f $1 -n landing/orders/$2/$3.csv --overwrite -o none; }
    status(){ curl -s "$API/status/orders" -H "x-functions-key: $KEY"; echo; }

    post changes @settings/bad_typo.json                 # 1 rejected
    post changes @settings/orders.json; sleep 60; status # 2 staged rollout
    drop samples/new_column.csv tenant-a batch-002; sleep 90; status   # 3 captured in extras/
    drop samples/breaking.csv tenant-b batch-002;  sleep 90; status    # 4 paused + alert
    drop samples/good.csv tenant-b batch-002                           # 5 source fixed
    post rerun '{"pipeline":"orders","resume":true}'; sleep 30; status
    post approve-column '{"pipeline":"orders","column":"coupon","type":"string","base_version":1}'

Clean up afterwards: `az group delete -n rg-configguard`

## Team contracts
- Member 1 (registry): replace `publish_version` / `settings_path` with registry calls.
- Member 2 (engine): replace `core/engine.py`; keep `evaluate()`'s result shape.
- Member 4 (environments): connection values come from app settings, not the settings JSON.
- Member 5 (run records): read `runs/<pipeline>/<tenant>/<batch>/*.json`.

## Rules worth knowing
- Canary rolls back if it breaks, crashes, or its bad-row share rises more than 1 point over the old version.
- Reruns write to the same output path, so no duplicates.
- A rerun uses the tenant's currently deployed version.

## Limits (prototype)
- State is JSON blobs without locking; use Table/Cosmos DB with ETags for production.
- A tenant added after a rollout needs the settings posted again to receive a version.
- Each batch is read fully into memory.
