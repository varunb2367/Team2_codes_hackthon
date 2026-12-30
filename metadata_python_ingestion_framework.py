"""Metadata-driven ingestion and data quality framework. Plain Python, standard library only."""
import csv, io, json, re, sqlite3

# ---------------- TEST DATA ----------------
DATA = {
"day1.csv": """customer_id,name,email,age,updated_at
1,Asha,asha@example.com,31,2026-12-01
2,Ben,ben@example.com,45,2026-12-01
3,Chen,chen-at-example.com,29,2026-12-01
4,Dia,dia@example.com,-4,2026-12-01
,Eli,eli@example.com,38,2026-12-01
6,Fay,fay@example.com,abc,2026-12-01
7,Gus,gus@example.com,52,2026-12-01
7,Gus,gus@example.com,52,2026-12-01
9,Hana,hana@example.com,27,2026-12-01
""",
"day2.csv": """customer_id,name,email,age,updated_at
2,Ben,ben@newmail.com,46,2026-12-02
10,Ira,ira@example.com,33,2026-12-02
""",
"new_column.csv": """customer_id,name,email,age,updated_at,tier
11,Jai,jai@example.com,40,2026-12-03,GOLD
""",
"missing_column.csv": """customer_id,name,age,updated_at
12,Kim,22,2026-12-04
""",
}

# ---------------- METADATA REGISTRY ----------------
db = sqlite3.connect(":memory:")
db.executescript("""
CREATE TABLE registry(name TEXT, version INT, config TEXT, PRIMARY KEY(name, version));
CREATE TABLE deployed(name TEXT PRIMARY KEY, version INT, state TEXT);
CREATE TABLE target(pipeline TEXT, key TEXT, record TEXT, PRIMARY KEY(pipeline, key));
CREATE TABLE quarantine(pipeline TEXT, record TEXT, errors TEXT);
CREATE TABLE events(pipeline TEXT, version INT, event TEXT, detail TEXT, ts TEXT DEFAULT CURRENT_TIMESTAMP);
""")

def publish(name, config):
    """Every change is a new immutable version."""
    v = db.execute("SELECT COALESCE(MAX(version),0)+1 FROM registry WHERE name=?", (name,)).fetchone()[0]
    db.execute("INSERT INTO registry VALUES(?,?,?)", (name, v, json.dumps(config)))
    return v

def config(name, version):
    row = db.execute("SELECT config FROM registry WHERE name=? AND version=?", (name, version)).fetchone()
    if not row: raise ValueError(f"{name} v{version} not found")
    return json.loads(row[0])

# ---------------- PLUGGABLE CONNECTORS AND RULES ----------------
SOURCES = {"csv": lambda p: list(csv.DictReader(io.StringIO(DATA[p["file"]])))}
TYPES = {"int": int, "float": float, "str": str}
RULES = {   # returns True when the value PASSES
    "not_null": lambda v, p, col: v is not None,
    "regex":    lambda v, p, col: v is None or re.fullmatch(p["pattern"], str(v)) is not None,
    "range":    lambda v, p, col: v is None or p["min"] <= v <= p["max"],
    "unique":   lambda v, p, col: v is None or col.count(v) == 1,
}

# ---------------- ENGINE ----------------
def validate(cfg):
    errors, cols = [], cfg.get("schema", {})
    if cfg.get("source", {}).get("type") not in SOURCES: errors.append("unknown source type")
    if cfg.get("key") not in cols: errors.append("key not in schema")
    if cfg.get("sla_minutes", 0) <= 0: errors.append("sla_minutes must be positive")
    errors += [f"bad type for {c}" for c, t in cols.items() if t not in TYPES]
    for r in cfg.get("rules", []):
        if r["type"] not in RULES: errors.append(f"unknown rule {r['type']}")
        if r["column"] not in cols: errors.append(f"rule column {r['column']} not in schema")
    return errors

def deploy(name, version):
    problems = validate(config(name, version))
    if problems: raise ValueError(f"deploy blocked: {problems}")
    db.execute("REPLACE INTO deployed VALUES(?,?,'ACTIVE')", (name, version))

def set_state(name, state):
    db.execute("UPDATE deployed SET state=? WHERE name=?", (state, name))

def emit(name, version, event, **detail):
    db.execute("INSERT INTO events(pipeline,version,event,detail) VALUES(?,?,?,?)",
               (name, version, event, json.dumps(detail)))

def run(name):
    version, state = db.execute("SELECT version,state FROM deployed WHERE name=?", (name,)).fetchone()
    if state != "ACTIVE": return {"status": "PAUSED"}
    cfg = config(name, version); schema = cfg["schema"]
    raw = SOURCES[cfg["source"]["type"]](cfg["source"])
    seen = set(raw[0]) if raw else set(schema)
    missing, extra = sorted(set(schema) - seen), sorted(seen - set(schema))
    if missing:                                   # breaking change: stop, target untouched
        emit(name, version, "RUN_FAILED", missing=missing)
        return {"status": "FAILED", "missing": missing}
    if extra: emit(name, version, "SCHEMA_DRIFT", new_columns=extra)

    records, errors = [], []
    for row in raw:                               # type casting
        rec, errs = {}, []
        for col, t in schema.items():
            try: rec[col] = TYPES[t](row[col]) if row[col] not in ("", None) else None
            except ValueError: rec[col] = None; errs.append(f"bad_{t}:{col}")
        if extra: rec["_extra"] = {c: row[c] for c in extra}    # captured, never silently dropped
        records.append(rec); errors.append(errs)

    for r in cfg["rules"]:                        # data quality
        column = [x[r["column"]] for x in records]
        for rec, errs in zip(records, errors):
            if not RULES[r["type"]](rec[r["column"]], r, column): errs.append(f"{r['type']}:{r['column']}")

    loaded = 0
    for rec, errs in zip(records, errors):
        if errs:
            db.execute("INSERT INTO quarantine VALUES(?,?,?)", (name, json.dumps(rec), json.dumps(errs)))
        else:                                     # upsert by key, safe to rerun
            db.execute("REPLACE INTO target VALUES(?,?,?)", (name, str(rec[cfg["key"]]), json.dumps(rec)))
            loaded += 1
    result = {"status": "SUCCESS", "read": len(raw), "loaded": loaded, "rejected": len(raw) - loaded}
    emit(name, version, "COMPLETENESS", **result)
    return result

def target(name):
    return {k: json.loads(v) for k, v in db.execute("SELECT key,record FROM target WHERE pipeline=?", (name,))}

# ---------------- TESTS ----------------
def check(label, actual, expected):
    print(("PASS" if actual == expected else "FAIL"), label, "->", actual)
    assert actual == expected, f"{label}: expected {expected}"

base = {
    "source": {"type": "csv", "file": "day1.csv"},
    "schema": {"customer_id": "int", "name": "str", "email": "str", "age": "int", "updated_at": "str"},
    "key": "customer_id", "sla_minutes": 15,
    "rules": [
        {"type": "not_null", "column": "customer_id"},
        {"type": "unique",   "column": "customer_id"},
        {"type": "regex",    "column": "email", "pattern": r"[^@ ]+@[^@ ]+"},
        {"type": "range",    "column": "age", "min": 0, "max": 120},
    ],
}
def use(file):
    v = publish("customers", {**base, "source": {"type": "csv", "file": file}})
    deploy("customers", v)
    return run("customers")

check("day 1 load", use("day1.csv"), {"status": "SUCCESS", "read": 9, "loaded": 3, "rejected": 6})
check("day 1 keys", sorted(target("customers"), key=int), ["1", "2", "9"])
use("day2.csv")
check("day 2 upsert count", len(target("customers")), 4)
check("day 2 update applied", target("customers")["2"]["email"], "ben@newmail.com")
run("customers")
check("rerun is idempotent", len(target("customers")), 4)
use("new_column.csv")
check("new column captured", target("customers")["11"]["_extra"], {"tier": "GOLD"})
check("missing column fails", use("missing_column.csv")["status"], "FAILED")
check("target untouched", len(target("customers")), 5)
bad = publish("customers", {**base, "sla_minutes": 0})
try: deploy("customers", bad); blocked = False
except ValueError: blocked = True
check("bad metadata blocked", blocked, True)
set_state("customers", "PAUSED")
check("paused pipeline", run("customers"), {"status": "PAUSED"})
print("\nALL TESTS PASSED")
