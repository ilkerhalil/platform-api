from scripts.export_openapi import PATH, render


def test_openapi_json_is_current() -> None:
    message = "run: uv run python scripts/export_openapi.py"
    assert PATH.read_text(encoding="utf-8") == render(), message
