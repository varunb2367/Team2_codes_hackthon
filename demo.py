"""End-to-end demo on your laptop, no Azure needed:  python demo.py"""
import json, logging, pathlib, shutil, tempfile
from core import pipeline as pl
from core.store import LocalStore

logging.disable(logging.CRITICAL)
here = pathlib.Path(__file__).parent
read = lambda f: (here / f).read_text()
root = tempfile.mkdtemp()
store = LocalStore(root)
store.write("samples/orders.csv", read("samples/good.csv"))
T = ["tenant-a", "tenant-b", "tenant-c"]
for t in T:
    store.write(f"landing/orders/{t}/batch-001.csv", read("samples/good.csv"))

def step(title, value):
    print(f"\n=== {title}\n{value}")

step("1. Typo is rejected", pl.check_and_publish(store, json.loads(read("settings/bad_typo.json"))))
v1 = pl.check_and_publish(store, json.loads(read("settings/orders.json")))["version"]
step("2. Good settings roll out", pl.rollout(store, "orders", v1)["result"])

store.write("landing/orders/tenant-a/batch-002.csv", read("samples/new_column.csv"))
r = pl.run_batch(store, "tenant-a", "orders", "batch-002")
step("3. New column captured", f"{r['status']}\nextras: {store.read('extras/orders/tenant-a/batch-002.csv')}"
     f"report: {store.read('published/orders/tenant-a/batch-002.csv')}")

store.write("landing/orders/tenant-b/batch-002.csv", read("samples/breaking.csv"))
r = pl.run_batch(store, "tenant-b", "orders", "batch-002")
step("4. Breaking change pauses pipeline", f"{r['status']}: {r['errors']}\n{pl.get_state(store, 'tenant-b', 'orders')}")

store.write("landing/orders/tenant-b/batch-002.csv", read("samples/good.csv"))  # source team fixes file
pl.resume(store, "tenant-b", "orders")
step("5. Rerun after fix", [pl.run_batch(store, **j)["status"] for j in pl.failed_batches(store, "orders")])

# passes the checks on the sample, but fails on the canary tenant's real data
store.write("landing/orders/tenant-a/batch-003.csv", "order_id,amount,order_date,note\n6,5,2026-12-30,\n")
store.write("samples/orders.csv", read("samples/good.csv").replace(",\n", ",x\n"))
v2 = pl.check_and_publish(store, {**json.loads(read("settings/orders.json")),
                                  "rules": ["not_null:note"]})["version"]
result = pl.rollout(store, "orders", v2)["result"]
step("6. Bad rollout is undone", f"{result}; tenant-a is on v{pl.get_state(store, 'tenant-a', 'orders')['version']}")
shutil.rmtree(root)
