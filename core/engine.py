"""Minimal extract -> load -> validate engine.
Member 2 owns the real engine: replace CONNECTORS / run_batch, keep the result shape."""
import csv, io, logging, os, urllib.request, json
from datetime import datetime, timezone

def _parse_date(v):
    datetime.strptime(v, "%Y-%m-%d")

TYPES = {"string": str, "integer": int, "number": float, "date": _parse_date}

def extract_csv(text):
    reader = csv.DictReader(io.StringIO(text))
    rows = list(reader)
    return list(reader.fieldnames or []), rows

def extract_jsonl(text):
    rows = [json.loads(line) for line in text.splitlines() if line.strip()]
    header = list(dict.fromkeys(k for r in rows for k in r))
    return header, [{k: "" if r.get(k) is None else str(r[k]) for k in header} for r in rows]

CONNECTORS = {"csv": extract_csv, "jsonl": extract_jsonl}

RULES = {  # rule name -> function(values) returning indexes of bad rows
    "not_null": lambda vals: [i for i, v in enumerate(vals) if v in ("", None)],
    "unique": lambda vals: [i for i, v in enumerate(vals) if v in vals[:i]],
    "non_negative": lambda vals: [i for i, v in enumerate(vals) if str(v).startswith("-")],
}

def detect_drift(settings, header, rows):
    cols = settings["schema"]["columns"]
    breaking, new = [], [h for h in header if h not in cols]
    for name, spec in cols.items():
        if name not in header:
            if spec["required"]:
                breaking.append(f"required column '{name}' removed or renamed")
            continue
        for i, row in enumerate(rows):
            value = row.get(name)
            if value in ("", None):
                continue
            try:
                TYPES[spec["type"]](value)
            except (ValueError, TypeError):
                breaking.append(f"column '{name}' is not {spec['type']} (row {i + 1}: {value!r})")
                break
    return breaking, new

def evaluate(settings, text):
    """Pure function: no writes. Used by the test run, canary baseline and real runs."""
    header, rows = CONNECTORS[settings["connector"]](text)
    if not rows:
        return {"status": "failed", "errors": ["no rows"], "rows": 0, "error_rate": 1.0,
                "new_columns": [], "data": []}
    breaking, new = detect_drift(settings, header, rows)
    if breaking:
        return {"status": "breaking", "errors": breaking, "rows": len(rows), "error_rate": 1.0,
                "new_columns": new, "data": rows}
    bad, errors = set(), []
    for rule in settings["rules"]:
        kind, col = rule.split(":", 1)
        hits = RULES[kind]([r.get(col, "") for r in rows])
        if hits:
            bad.update(hits)
            errors.append(f"{rule}: {len(hits)} bad row(s)")
    return {"status": "failed" if bad else "success", "errors": errors, "rows": len(rows),
            "error_rate": len(bad) / len(rows), "new_columns": new, "data": rows}

def to_csv(rows, columns):
    out = io.StringIO()
    w = csv.DictWriter(out, columns, extrasaction="ignore", restval="", lineterminator="\n")
    w.writeheader()
    w.writerows(rows)
    return out.getvalue()

def alert(message):
    logging.error("CONFIGGUARD_ALERT %s", message)
    url = os.getenv("ALERT_WEBHOOK_URL")
    if url:
        try:
            req = urllib.request.Request(url, json.dumps({"text": message}).encode(),
                                         {"Content-Type": "application/json"})
            urllib.request.urlopen(req, timeout=10)
        except Exception:
            logging.exception("alert webhook failed")

def now():
    return datetime.now(timezone.utc).isoformat()
