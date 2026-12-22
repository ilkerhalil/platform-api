"""Write openapi.json. The console generates its types from it."""

import json
from pathlib import Path

from platform_api.api.app import create_app

PATH = Path(__file__).resolve().parents[1] / "openapi.json"


def render() -> str:
    return json.dumps(create_app().openapi(), indent=2, sort_keys=True) + "\n"


if __name__ == "__main__":
    PATH.write_text(render(), encoding="utf-8")
