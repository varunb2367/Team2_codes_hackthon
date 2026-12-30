import json, pathlib, sys
ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import pytest
from core import pipeline as pl
from core.store import LocalStore

GOOD = (ROOT / "samples/good.csv").read_text()
SETTINGS = json.loads((ROOT / "settings/orders.json").read_text())
TENANTS = ["tenant-a", "tenant-b", "tenant-c"]

@pytest.fixture
def store(tmp_path):
    s = LocalStore(tmp_path)
    s.write("samples/orders.csv", GOOD)
    for t in TENANTS:
        s.write(f"landing/orders/{t}/batch-001.csv", GOOD)
    return s

@pytest.fixture
def live(store):
    pl.rollout(store, "orders", pl.check_and_publish(store, SETTINGS)["version"])
    return store

@pytest.mark.parametrize("change,stage", [
    ({"freshnes_minutes": 5}, "format"),
    ({"freshness_minutes": "60"}, "format"),
    ({"connector": "cvs"}, "values"),
    ({"freshness_minutes": 1}, "values"),
    ({"rules": ["uniqe:order_id"]}, "values"),
    ({"connector": "jsonl"}, "test_run"),
])
def test_bad_change_rejected_and_never_saved(store, change, stage):
    r = pl.check_and_publish(store, {**SETTINGS, **change})
    assert not r["ok"] and r["stage"] == stage
    assert store.list("settings") == []

def test_new_column_captured_report_unchanged(live):
    live.write("landing/orders/tenant-a/batch-002.csv", (ROOT / "samples/new_column.csv").read_text())
    assert pl.run_batch(live, "tenant-a", "orders", "batch-002")["status"] == "success"
    assert "coupon" not in live.read("published/orders/tenant-a/batch-002.csv")
    assert "NY27" in live.read("extras/orders/tenant-a/batch-002.csv")
    assert pl.approve_column(live, "orders", "coupon", "string", 1)["version"] == 2

@pytest.mark.parametrize("data", [
    "order_id,total,order_date\n1,2,2026-12-30\n",
    "order_id,amount,order_date\n1,abc,2026-12-30\n",
])
def test_breaking_change_pauses(live, data):
    live.write("landing/orders/tenant-a/batch-002.csv", data)
    assert pl.run_batch(live, "tenant-a", "orders", "batch-002")["status"] == "breaking"
    assert pl.get_state(live, "tenant-a", "orders")["paused"]
    assert live.read("published/orders/tenant-a/batch-002.csv") is None
    assert pl.run_batch(live, "tenant-a", "orders", "batch-002")["status"] == "skipped"

def test_rerun_no_duplicates(live):
    before = live.read("published/orders/tenant-a/batch-001.csv")
    pl.run_batch(live, "tenant-a", "orders", "batch-001")
    assert live.read("published/orders/tenant-a/batch-001.csv") == before

def test_canary_failure_rolls_back_and_spares_others(live):
    live.write("landing/orders/tenant-a/batch-002.csv", "order_id,amount,order_date,note\n9,1,2026-12-30,\n")
    v = pl.check_and_publish(live, {**SETTINGS, "rules": ["not_null:note"]})
    assert v["ok"] is False  # sample already has an empty note
    live.write("samples/orders.csv", GOOD.replace(",\n", ",x\n"))
    v = pl.check_and_publish(live, {**SETTINGS, "rules": ["not_null:note"]})["version"]
    r = pl.rollout(live, "orders", v)
    assert r["result"] == "rolled_back" and len(r["results"]) == 1
    assert all(pl.get_state(live, t, "orders")["version"] == 1 for t in TENANTS)

def test_path_traversal_refused(store):
    assert not pl.check_and_publish(store, {**SETTINGS, "pipeline": "../x"})["ok"]
    with pytest.raises(ValueError):
        pl.run_batch(store, "..", "orders", "batch-001")
