"""Upload sample data for 3 tenants. Set DATA_CONNECTION to seed Azure; otherwise seeds ./.data"""
import pathlib
from core.store import default_store

store, here = default_store(), pathlib.Path(__file__).parent
good = (here / "samples/good.csv").read_text()
store.write("samples/orders.csv", good)
for tenant in ("tenant-a", "tenant-b", "tenant-c"):
    store.write(f"landing/orders/{tenant}/batch-001.csv", good)
print("seeded", type(store).__name__)
