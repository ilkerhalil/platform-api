"""Tool definitions from agent-catalog. An approval can only be asked for a tool described here.

The text a person approves is rendered from the definition and the checked arguments, never taken
from the model.
"""

import json
import re
import unicodedata
from pathlib import Path
from typing import Any

import jsonschema
import platform_contracts
import yaml

from platform_api.errors import ApiError

_PLACEHOLDER = re.compile(r"\{([A-Za-z_][A-Za-z0-9_]*)\}")
_VALUE_CHARS = 200


def _show(value: Any) -> str:
    """One line, no control or direction characters that could rearrange what the person reads."""
    text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
    text = "".join(
        f"\\u{ord(c):04x}" if unicodedata.category(c) in ("Cc", "Cf", "Zl", "Zp") else c
        for c in text
    )
    if len(text) > _VALUE_CHARS:
        return f"{text[:_VALUE_CHARS]}... ({len(text)} characters)"
    return text


class ToolCatalog:
    def __init__(self, directory: Path) -> None:
        if not directory.is_dir():
            raise ValueError(f"tools_dir {directory} is not a directory")
        self._tools: dict[str, dict[str, Any]] = {}
        for path in sorted(directory.glob("*.yaml")):
            tool = yaml.safe_load(path.read_text(encoding="utf-8"))
            platform_contracts.validate("tool", tool)
            self._tools[tool["name"]] = tool

    def definitions(self) -> list[dict[str, Any]]:
        fields = ("name", "description", "kind", "data_class")
        return [{f: tool[f] for f in fields} for _, tool in sorted(self._tools.items())]

    def summary(self, name: str, arguments: dict[str, Any]) -> str:
        tool = self._tools.get(name)
        if tool is None or not tool.get("summary_template"):
            raise ApiError(403, "tool_not_approvable", f"tool {name} has no approval definition")
        validator = jsonschema.Draft202012Validator(tool["input_schema"])
        error = next(validator.iter_errors(arguments), None)
        if error is not None:
            # Where, not what: values are customer data.
            raise ApiError(
                422,
                "invalid_arguments",
                f"arguments of {name} do not fit its schema",
                details={"path": list(error.absolute_path), "rule": str(error.validator)},
            )
        template: str = tool["summary_template"]
        missing = [key for key in _PLACEHOLDER.findall(template) if key not in arguments]
        if missing:
            raise ApiError(
                422,
                "invalid_arguments",
                f"arguments of {name} lack fields its summary needs",
                details={"missing": missing},
            )
        return _PLACEHOLDER.sub(lambda match: _show(arguments[match[1]]), template)
