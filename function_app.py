"""Azure orchestration: Durable Functions around the core logic."""
import json, logging
import azure.functions as func
import azure.durable_functions as df
from core import pipeline as pl
from core.store import default_store, safe

app = df.DFApp(http_auth_level=func.AuthLevel.FUNCTION)
RETRY = df.RetryOptions(first_retry_interval_in_milliseconds=5000, max_number_of_attempts=3)

def reply(obj, code=200):
    return func.HttpResponse(json.dumps(obj, indent=2), status_code=code, mimetype="application/json")

# ---------- orchestrators ----------
@app.orchestration_trigger(context_name="context")
def rollout_orchestrator(context: df.DurableOrchestrationContext):
    job = context.get_input()
    waves = yield context.call_activity("plan_activity", job)
    deployed = []
    for wave in waves:
        tasks = [context.call_activity("deploy_activity", {**job, "tenant": t}) for t in wave]
        results = yield context.task_all(tasks)
        deployed += results
        if not all(r["healthy"] for r in results):
            yield context.call_activity_with_retry("rollback_activity", RETRY, {**job, "deployed": deployed})
            return {"result": "rolled_back", "results": deployed}
    return {"result": "completed", "results": deployed}

@app.orchestration_trigger(context_name="context")
def run_orchestrator(context: df.DurableOrchestrationContext):
    # retries cover temporary errors; bad data is returned as a status, not retried
    record = yield context.call_activity_with_retry("run_activity", RETRY, context.get_input())
    return record

# ---------- activities ----------
@app.activity_trigger(input_name="job")
def plan_activity(job: dict):
    return pl.plan(default_store(), job["pipeline"], job["version"])

@app.activity_trigger(input_name="job")
def deploy_activity(job: dict):
    return pl.deploy_tenant(default_store(), job["tenant"], job["pipeline"], job["version"])

@app.activity_trigger(input_name="job")
def rollback_activity(job: dict):
    pl.rollback(default_store(), job["pipeline"], job["deployed"])
    return True

@app.activity_trigger(input_name="job")
def run_activity(job: dict):
    return pl.run_batch(default_store(), job["tenant"], job["pipeline"], job["batch"])

# ---------- HTTP API ----------
ACTIVE = (df.OrchestrationRuntimeStatus.Pending, df.OrchestrationRuntimeStatus.Running)

async def rollout_running(client, pipeline):
    current = await client.get_status(f"rollout~{pipeline}")
    return bool(current) and current.runtime_status in ACTIVE

async def start_rollout(client, result):
    result["rollout_id"] = await client.start_new(
        "rollout_orchestrator", f"rollout~{result['pipeline']}",
        {"pipeline": result["pipeline"], "version": result["version"]})
    return reply(result, 202)
@app.route(route="changes", methods=["POST"])
@app.durable_client_input(client_name="client")
async def propose_change(req: func.HttpRequest, client):
    """Body = settings JSON. Runs the 3 checks, then starts the staged rollout."""
    try:
        settings = req.get_json()
    except ValueError:
        return reply({"ok": False, "stage": "format", "errors": ["body is not valid JSON"]}, 400)
    name = settings.get("pipeline") if isinstance(settings, dict) else None
    if await rollout_running(client, name):
        return reply({"ok": False, "errors": ["a rollout is already running for this pipeline"]}, 409)
    result = pl.check_and_publish(default_store(), settings)
    if not result["ok"]:
        return reply(result, 400)
    return await start_rollout(client, result)

@app.route(route="rerun", methods=["POST"])
@app.durable_client_input(client_name="client")
async def rerun(req: func.HttpRequest, client):
    """{"pipeline": "orders"} reruns all failed; add tenant + batch for one. "resume": true unpauses."""
    try:
        body = req.get_json()
        store = default_store()
        if "batch" in body:
            jobs = [{k: body[k] for k in ("tenant", "pipeline", "batch")}]
            safe(*jobs[0].values())
        else:
            jobs = pl.failed_batches(store, body["pipeline"])
        if body.get("resume"):
            for tenant in {j["tenant"] for j in jobs}:
                pl.resume(store, tenant, body["pipeline"])
    except (ValueError, KeyError, TypeError) as exc:
        return reply({"error": str(exc)}, 400)
    ids = [await client.start_new("run_orchestrator", client_input=j) for j in jobs]
    return reply({"started": len(ids), "jobs": jobs, "instance_ids": ids}, 202)

@app.route(route="approve-column", methods=["POST"])
@app.durable_client_input(client_name="client")
async def approve(req: func.HttpRequest, client):
    try:
        b = req.get_json()
        if await rollout_running(client, b["pipeline"]):
            return reply({"error": "a rollout is already running for this pipeline"}, 409)
        result = pl.approve_column(default_store(), b["pipeline"], b["column"], b["type"], b["base_version"])
    except (ValueError, KeyError, TypeError) as exc:
        return reply({"error": str(exc)}, 400)
    if not result["ok"]:
        return reply(result, 400)
    return await start_rollout(client, result)

@app.route(route="status/{pipeline}", methods=["GET"])
def status(req: func.HttpRequest):
    store, p = default_store(), req.route_params["pipeline"]
    try:
        safe(p)
    except ValueError as exc:
        return reply({"error": str(exc)}, 400)
    return reply({t: {**pl.get_state(store, t, p), "runs": {
        b: (pl.latest_run(store, t, p, b) or {}).get("status", "pending")
        for b in pl.batches(store, t, p)}} for t in pl.tenants(store, p)})

# ---------- scheduler: pick up new batches ----------
@app.timer_trigger(schedule="0 */1 * * * *", arg_name="timer")
@app.durable_client_input(client_name="client")
async def scheduler(timer: func.TimerRequest, client):
    store = default_store()
    for path in store.list("landing"):
        parts = path.split("/")
        if len(parts) != 4 or not path.endswith(".csv"):
            continue
        _, p, t, file = parts
        b = file[:-4]
        try:
            safe(p, t, b)
        except ValueError:
            logging.warning("skipping badly named file %s", path)
            continue
        state = pl.get_state(store, t, p)
        if state["paused"] or state["version"] is None or pl.latest_run(store, t, p, b):
            continue
        instance = f"run~{p}~{t}~{b}"
        current = await client.get_status(instance)
        if current and current.runtime_status in ACTIVE:
            continue
        await client.start_new("run_orchestrator", instance, {"tenant": t, "pipeline": p, "batch": b})
