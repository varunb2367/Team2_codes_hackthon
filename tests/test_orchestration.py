"""Drives the real Durable orchestrator generator with a fake context (no Azure needed)."""
import pytest
pytest.importorskip("azure.durable_functions")
import function_app as fa

class Ctx:
    def __init__(self, job, healthy): self.job, self.healthy, self.calls = job, healthy, []
    def get_input(self): return self.job
    def call_activity(self, name, data):
        self.calls.append(name)
        if name == "plan_activity": return [["a"], ["b", "c"]]
        return {"tenant": data["tenant"], "healthy": self.healthy[data["tenant"]]}
    def call_activity_with_retry(self, name, _retry, data):
        self.calls.append(name); return True
    def task_all(self, tasks): return tasks

def drive(ctx):
    fn = fa.rollout_orchestrator
    user = fn._function._func.orchestrator_function
    gen, value = user(ctx), None
    try:
        while True:
            value = gen.send(value)
    except StopIteration as done:
        return done.value

@pytest.mark.parametrize("healthy,result,deploys", [
    ({"a": True, "b": True, "c": True}, "completed", 3),
    ({"a": False, "b": True, "c": True}, "rolled_back", 1),
    ({"a": True, "b": True, "c": False}, "rolled_back", 3),
])
def test_rollout(healthy, result, deploys):
    ctx = Ctx({"pipeline": "orders", "version": 2}, healthy)
    assert drive(ctx)["result"] == result
    assert ctx.calls.count("deploy_activity") == deploys
