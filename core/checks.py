"""The three checks every settings change must pass."""
from jsonschema import Draft202012Validator
from .engine import CONNECTORS, RULES, TYPES, evaluate
from .store import NAME

FRESHNESS_LIMITS = (5, 1440)  # minutes

SETTINGS_SCHEMA = {
    "type": "object",
    "additionalProperties": False,  # catches typos such as "freshnes_minutes"
    "required": ["pipeline", "connector", "freshness_minutes", "rules", "schema"],
    "properties": {
        "pipeline": {"type": "string", "pattern": NAME.pattern},
        "version": {"type": "integer"},
        "connector": {"type": "string"},
        "freshness_minutes": {"type": "integer"},
        "rules": {"type": "array", "items": {"type": "string", "pattern": "^[a-z_]+:.+$"}},
        "schema": {
            "type": "object", "additionalProperties": False, "required": ["columns"],
            "properties": {"columns": {
                "type": "object", "minProperties": 1,
                "additionalProperties": {
                    "type": "object", "additionalProperties": False,
                    "required": ["type", "required"],
                    "properties": {"type": {"enum": list(TYPES)}, "required": {"type": "boolean"}},
                }}},
        },
    },
}

def check_format(s):
    return [f"{'/'.join(map(str, e.path)) or 'settings'}: {e.message}"
            for e in Draft202012Validator(SETTINGS_SCHEMA).iter_errors(s)]

def check_values(s):
    errors = []
    if s["connector"] not in CONNECTORS:
        errors.append(f"connector '{s['connector']}' does not exist")
    low, high = FRESHNESS_LIMITS
    if not low <= s["freshness_minutes"] <= high:
        errors.append(f"freshness_minutes must be between {low} and {high}")
    for rule in s["rules"]:
        kind, col = rule.split(":", 1)
        if kind not in RULES:
            errors.append(f"rule '{kind}' does not exist")
        if col not in s["schema"]["columns"]:
            errors.append(f"rule '{rule}' uses unknown column '{col}'")
    return errors

def check_test_run(s, sample):
    if sample is None:
        return ["no sample data for this pipeline"]
    try:
        result = evaluate(s, sample)
    except Exception as exc:
        return [f"test run crashed: {exc}"]
    return [] if result["status"] == "success" else result["errors"]

def run_checks(settings, sample):
    """Returns (ok, stage_that_failed, errors). Stops at the first failing stage."""
    for stage, fn in (("format", lambda: check_format(settings)),
                      ("values", lambda: check_values(settings)),
                      ("test_run", lambda: check_test_run(settings, sample))):
        errors = fn()
        if errors:
            return False, stage, errors
    return True, None, []
