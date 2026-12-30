"""Versions, runs, reruns, schema review and staged rollout."""
import copy, uuid
from .checks import run_checks
from .engine import evaluate, to_csv, alert, now
from .store import safe

TOLERANCE = 0.01  # allowed rise in bad-row share before rollback

# ---------- settings and state ----------
def settings_path(p, v): return f"settings/{p}/v{v:04d}.json"
def state_path(t, p):    return f"state/{p}/{t}.json"
def landing_path(t, p, b): return f"landing/{p}/{t}/{b}.csv"

def get_state(store, tenant, pipeline):
    return store.read_json(state_path(tenant, pipeline),
                           {"version": None, "paused": False, "reason": None})

def tenants(store, pipeline):
    return sorted({p.split("/")[2] for p in store.list(f"landing/{pipeline}")})

def batches(store, tenant, pipeline):
    return [p.rsplit("/", 1)[1][:-4] for p in store.list(f"landing/{pipeline}/{tenant}")]

def publish_version(store, settings):
    """Save an immutable new version. Only called after the checks pass."""
    p = settings["pipeline"]
    version = len(store.list(f"settings/{p}")) + 1
    store.write_json(settings_path(p, version), {**settings, "version": version})
    return version

def check_and_publish(store, settings):
    name = settings.get("pipeline") if isinstance(settings, dict) else None
    try:
        safe(name)
    except ValueError as exc:
        return {"ok": False, "stage": "format", "errors": [str(exc)]}
    ok, stage, errors = run_checks(settings, store.read(f"samples/{name}.csv"))
    if not ok:
        return {"ok": False, "stage": stage, "errors": errors}
    return {"ok": True, "pipeline": name, "version": publish_version(store, settings)}

# ---------- runs ----------
def run_batch(store, tenant, pipeline, batch, version=None):
    safe(tenant, pipeline, batch)
    state = get_state(store, tenant, pipeline)
    version = version or state["version"]  # pinned once, at the start of the run
    record = {"run_id": uuid.uuid4().hex, "tenant": tenant, "pipeline": pipeline,
              "batch": batch, "version": version, "started": now()}
    if state["paused"] or version is None:
        record.update(status="skipped", errors=[state["reason"] or "no version deployed"])
    else:
        settings = store.read_json(settings_path(pipeline, version))
        text = store.read(landing_path(tenant, pipeline, batch))
        if settings is None or text is None:
            record.update(status="failed", errors=["settings version or batch not found"])
        else:
            result = evaluate(settings, text)
            record.update({k: result[k] for k in ("status", "errors", "rows", "error_rate", "new_columns")})
            key = f"{pipeline}/{tenant}/{batch}.csv"  # same key on rerun, so no duplicates
            columns = list(settings["schema"]["columns"])
            if result["status"] == "breaking":
                store.write(f"quarantine/{key}", text)
                state.update(paused=True, reason="; ".join(result["errors"]))
                store.write_json(state_path(tenant, pipeline), state)
                alert(f"{pipeline}/{tenant} PAUSED: {state['reason']}")
            else:
                if result["new_columns"]:  # kept aside; main output is unchanged
                    store.write(f"extras/{key}", to_csv(result["data"],
                                columns[:1] + result["new_columns"]))
                store.write(f"staging/{key}", to_csv(result["data"], columns))  # load
                if result["status"] == "success":                             # validate
                    store.write(f"published/{key}", to_csv(result["data"], columns))
                else:
                    alert(f"{pipeline}/{tenant}/{batch} failed: {record['errors']}")
    record["finished"] = now()
    stamp = record["started"].replace(":", "-")
    store.write_json(f"runs/{pipeline}/{tenant}/{batch}/{stamp}-{record['run_id'][:6]}.json", record)
    return record

def latest_run(store, tenant, pipeline, batch):
    files = store.list(f"runs/{pipeline}/{tenant}/{batch}")
    return store.read_json(files[-1]) if files else None

def resume(store, tenant, pipeline):
    safe(tenant, pipeline)
    state = get_state(store, tenant, pipeline)
    state.update(paused=False, reason=None)
    store.write_json(state_path(tenant, pipeline), state)

def failed_batches(store, pipeline):
    safe(pipeline)
    out = []
    for t in tenants(store, pipeline):
        for b in batches(store, t, pipeline):
            last = latest_run(store, t, pipeline, b)
            if last and last["status"] != "success":
                out.append({"tenant": t, "pipeline": pipeline, "batch": b})
    return out

# ---------- new column review ----------
def approve_column(store, pipeline, column, col_type, base_version):
    """A reviewer accepts an optional column. Creates a new version; roll it out as usual."""
    safe(pipeline)
    s = copy.deepcopy(store.read_json(settings_path(pipeline, base_version)))
    s["schema"]["columns"][column] = {"type": col_type, "required": False}
    s.pop("version")
    sample = store.read(f"samples/{pipeline}.csv")
    ok, stage, errors = run_checks(s, sample)
    if not ok:
        return {"ok": False, "stage": stage, "errors": errors}
    return {"ok": True, "pipeline": pipeline, "version": publish_version(store, s)}

# ---------- staged rollout ----------
def plan(store, pipeline, version):
    """Canary tenant first, then waves of growing size."""
    safe(pipeline)
    if store.read_json(settings_path(pipeline, version)) is None:
        raise ValueError("unknown version")
    # paused tenants go last, so the canary is always a tenant that can run
    ts = sorted(tenants(store, pipeline), key=lambda t: get_state(store, t, pipeline)["paused"])
    if not ts:
        raise ValueError("no tenants with data")
    waves, i, size = [], 0, 1
    while i < len(ts):
        waves.append(ts[i:i + size])
        i, size = i + size, size * 2
    return waves

def deploy_tenant(store, tenant, pipeline, version):
    """Switch one tenant, run its latest batch, compare against the old version."""
    previous = get_state(store, tenant, pipeline)
    batch = batches(store, tenant, pipeline)[-1]
    if previous["paused"]:  # takes the new version, stays paused until a rerun with resume
        store.write_json(state_path(tenant, pipeline), {**previous, "version": version})
        return {"tenant": tenant, "batch": batch, "previous": previous, "healthy": True,
                "status": "paused", "error_rate": 0.0, "baseline": 0.0}
    old = previous["version"]
    baseline = 0.0
    if old:
        baseline = evaluate(store.read_json(settings_path(pipeline, old)),
                            store.read(landing_path(tenant, pipeline, batch)))["error_rate"]
    store.write_json(state_path(tenant, pipeline), {**previous, "version": version})
    try:
        record = run_batch(store, tenant, pipeline, batch)
        rate, status = record.get("error_rate", 1.0), record["status"]
    except Exception as exc:
        rate, status = 1.0, f"crashed: {exc}"
    healthy = status == "success" or (status == "failed" and rate <= baseline + TOLERANCE)
    return {"tenant": tenant, "batch": batch, "previous": previous, "healthy": healthy,
            "status": status, "error_rate": rate, "baseline": baseline}

def rollback(store, pipeline, deployed):
    for d in deployed:
        store.write_json(state_path(d["tenant"], pipeline), d["previous"])
        if d["previous"]["version"] and not d["previous"]["paused"]:
            run_batch(store, d["tenant"], pipeline, d["batch"])  # repair output with old version
    alert(f"{pipeline} ROLLED BACK for {[d['tenant'] for d in deployed]}")

def rollout(store, pipeline, version):
    """Local version of the orchestration (Azure uses Durable Functions)."""
    deployed = []
    for wave in plan(store, pipeline, version):
        results = [deploy_tenant(store, t, pipeline, version) for t in wave]
        deployed += results
        if not all(r["healthy"] for r in results):
            rollback(store, pipeline, deployed)
            return {"result": "rolled_back", "results": deployed}
    return {"result": "completed", "results": deployed}
