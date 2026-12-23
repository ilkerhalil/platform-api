"""Flow definitions (flow.yaml): load, check, and the order they describe."""

import json
from pathlib import Path
from typing import Any

import jsonschema
import yaml

SCHEMA = json.loads(Path(__file__).with_name("flow.schema.json").read_text(encoding="utf-8"))


def step_ids_before(definition: dict[str, Any]) -> dict[str, set[str]]:
    """For every step, the steps that are certainly over when it starts."""
    before: dict[str, set[str]] = {}
    previous: list[str] = []
    for step in definition["steps"]:
        direct = step.get("after", previous)
        before[step["id"]] = set(direct).union(*(before[name] for name in direct))
        previous = [step["id"]]
    return before


def loop_body(definition: dict[str, Any], target: str) -> set[str]:
    """The steps that run again when a loop goes back to `target`."""
    before = step_ids_before(definition)
    return {target} | {name for name, earlier in before.items() if target in earlier}


def check(definition: dict[str, Any]) -> None:
    """Raises ValueError or a jsonschema error for a flow that cannot run."""
    jsonschema.validate(definition, SCHEMA, cls=jsonschema.Draft202012Validator)
    steps: dict[str, dict[str, Any]] = {}
    for step in definition["steps"]:
        name = step["id"]
        if name in steps:
            raise ValueError(f"step {name} is defined twice")
        unknown = [other for other in step.get("after", []) if other not in steps]
        if unknown:  # only earlier steps, so there is no cycle
            raise ValueError(f"step {name}: after names {unknown}, which are not earlier steps")
        steps[name] = step
        jsonschema.Draft202012Validator.check_schema(step.get("output", {}))
    jsonschema.Draft202012Validator.check_schema(definition.get("input", {}))
    before = step_ids_before(definition)
    fields = {n: set(s.get("output", {}).get("properties", {})) for n, s in steps.items()}
    fields["input"] = set(definition.get("input", {}).get("properties", {}))

    def declared(ref: str, name: str, allowed: set[str]) -> None:
        source, _, field = ref.partition(".")
        if source not in allowed | {"input"} or field not in fields[source]:
            raise ValueError(f"step {name}: {ref} is not a declared field of an earlier step")

    for name, step in steps.items():
        # A step may also read what a later step said when it sent the flow back.
        feedback = {
            other
            for other, late in steps.items()
            if "loop" in late and name in loop_body(definition, late["loop"]["to"])
        }
        for source in step.get("input", {}).values():
            if "from" in source:
                declared(source["from"], name, before[name] | feedback)
        if "when" in step:
            declared(step["when"]["from"], name, before[name])
        if loop := step.get("loop"):
            if loop["to"] not in before[name] | {name}:
                raise ValueError(f"step {name}: loop.to must be this step or an earlier one")
            declared(f"{name}.{loop['field']}", name, {name})


class FlowCatalog:
    """The flows of a directory, by tenant and name. A broken file stops the start."""

    def __init__(self, directory: Path | None) -> None:
        self._flows: dict[tuple[str, str], dict[str, Any]] = {}
        if directory is None:
            return
        if not directory.is_dir():
            raise ValueError(f"flows_dir {directory} is not a directory")
        for path in sorted(directory.glob("*.yaml")):
            definition = yaml.safe_load(path.read_text(encoding="utf-8"))
            try:
                check(definition)
            except (ValueError, jsonschema.ValidationError, jsonschema.SchemaError) as exc:
                raise ValueError(f"{path.name}: {exc}") from exc
            key = (definition["tenant"], definition["flow"])
            if key in self._flows:
                raise ValueError(f"{path.name}: flow {key[1]} of {key[0]} is defined twice")
            self._flows[key] = definition

    def get(self, tenant: str, name: str) -> dict[str, Any] | None:
        return self._flows.get((tenant, name))
