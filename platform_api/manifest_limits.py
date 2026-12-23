"""What the agent's manifest asks of a new run: the shape of its input and lower limits."""

from typing import Any

from jsonschema import Draft202012Validator
from jsonschema.exceptions import ValidationError
from referencing import Registry

from platform_api.errors import ApiError


def _names(schema: Any) -> set[str]:
    """Every field name the schema itself declares."""
    if isinstance(schema, list):
        return set().union(*map(_names, schema))
    if not isinstance(schema, dict):
        return set()
    found = set().union(*map(_names, schema.values()))
    if isinstance(properties := schema.get("properties"), dict):
        found |= set(properties)
    if isinstance(required := schema.get("required"), list):
        found |= {name for name in required if isinstance(name, str)}
    return found


def _field(error: ValidationError, schema: Any) -> str:
    """Where the input fails. A key the schema does not declare was sent by the caller and may
    hold content, so it is shown as '*'."""
    names = _names(schema)
    path = [p if isinstance(p, int) or p in names else "*" for p in error.absolute_path]
    required, instance = error.validator_value, error.instance
    if error.validator == "required" and isinstance(required, list) and isinstance(instance, dict):
        path += [n for n in required if n not in instance][:1]
    return ".".join(map(str, path))


def check_input(manifest: dict[str, Any], input_: dict[str, Any]) -> None:
    schema = manifest.get("input_schema")
    if schema is None:
        return
    try:
        Draft202012Validator.check_schema(schema)
        # An empty registry: a reference outside the schema fails instead of being fetched.
        error = next(Draft202012Validator(schema, registry=Registry()).iter_errors(input_), None)
        field = _field(error, schema) if error else ""
    except Exception as exc:  # noqa: BLE001 - a schema that cannot be applied lets nothing in
        message = "the agent's input_schema cannot be used"
        raise ApiError(409, "input_schema_unusable", message) from exc
    if error is None:
        return
    where = f"field '{field}'" if field else "the input"
    raise ApiError(
        422,
        "invalid_input",
        f"input does not fit the agent's schema: {where} ({error.validator})",
    )


def lowered(manifest: dict[str, Any], name: str, limit: int) -> int:
    """The platform's limit, or the manifest's ``limits.<name>`` when that is lower."""
    limits = manifest.get("limits")
    if limits is None:
        return limit
    value = limits.get(name) if isinstance(limits, dict) else 0
    if value is None:
        return limit
    if type(value) is not int or value < 1:
        raise ApiError(409, "invalid_limits", "the agent's limits cannot be read")
    return min(limit, value)
