"""What the published schema of the arena's cycle document says about a document."""
import json
from importlib import resources

from jsonschema import Draft202012Validator

_SCHEMA = json.loads(resources.files("nousergon_lib.contracts").joinpath("arena_cycle.schema.json").read_text())


def contract_errors(payload: object) -> list[str]:
    return sorted(e.message for e in Draft202012Validator(_SCHEMA).iter_errors(payload))
