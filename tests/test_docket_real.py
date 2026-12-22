"""API-02 and API-06 against a real docket.

Set DOCKET_BIN to the `docket` command of an installed agent-registry checkout and
DOCKET_DATABASE_URL to an empty database (its `public` schema is dropped).
"""

import os
import socket
import subprocess
from collections.abc import Callable, Iterator
from pathlib import Path

import httpx
import psycopg
import pytest

from platform_api.config import Settings
from tests.conftest import Api, until

DOCKET_BIN = os.environ.get("DOCKET_BIN")
DOCKET_DB = os.environ.get("DOCKET_DATABASE_URL", "")
pytestmark = pytest.mark.skipif(not DOCKET_BIN, reason="DOCKET_BIN is not set")

DIGEST = "sha256:" + "c" * 64
MANIFEST = {
    "agent": "kb-rag",
    "version": "1.0.0",
    "owner": "support-ops",
    "tenant": "acme",
    "purpose": "Answers support questions with cited articles",
    "model_policy": {
        "primary": "embedding-small",
        "budget_usd_per_task": 0.25,
        "max_latency_p95_ms": 4000,
    },
    "cloud_allowed": True,
    "tools": ["kb_search", "doc_fetch"],
    "data_scopes": ["kb:read"],
    "evals": {"suite": "kb-rag-v1", "min_success_rate": 0.8},
    "content_digest": DIGEST,
    "sla": {"availability": 99.0, "fallback": "show the article link"},
}
EVIDENCE = {
    "suite": "kb-rag-v1",
    "success_rate": 0.9,
    "total_cases": 100,
    "dataset_hash": "sha256:" + "d" * 64,
    "harness_version": "docket-evalkit-0.1.1",
    "started_at": "2030-01-01T00:00:00Z",
    "finished_at": "2030-01-01T00:10:00Z",
    "package_digest": DIGEST,
}


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


@pytest.fixture
def docket(
    start_api: Callable[[Settings], Api],
    make_settings: Callable[..., Settings],
    tmp_path: Path,
) -> Iterator[tuple[Api, str]]:
    assert DOCKET_BIN and DOCKET_DB
    with psycopg.connect(DOCKET_DB, autocommit=True) as connection:
        connection.execute("DROP SCHEMA public CASCADE")
        connection.execute("CREATE SCHEMA public")
    port = free_port()
    url = f"http://127.0.0.1:{port}"
    api = start_api(make_settings(docket_url=url))
    env = {
        **os.environ,
        "DATABASE_URL": DOCKET_DB,
        "ARTIFACT_DIR": str(tmp_path / "artifacts"),
        "REGISTRY_SIGNING_KEY": "synthetic-signing-key-for-tests-only",
        "REGISTRY_API_KEYS": '{"seed":{"actor":"seed","roles":["publisher"],"tenants":["acme"]},'
        '"audit":{"actor":"audit","roles":["security"],"tenants":["*"]}}',
        "OIDC_ISSUER": "platform-api",
        "OIDC_AUDIENCE": "docket",
        "OIDC_JWKS_URL": f"{api.url}/.well-known/jwks.json",
    }
    subprocess.run([DOCKET_BIN, "init-db"], env=env, check=True, capture_output=True, timeout=60)
    log = (tmp_path / "docket.log").open("wb")
    server = subprocess.Popen(
        [DOCKET_BIN, "serve", "--host", "127.0.0.1", "--port", str(port)],
        env=env,
        stdout=log,
        stderr=log,
    )

    def healthy() -> bool:
        try:
            return httpx.get(f"{url}/healthz").status_code == 200
        except httpx.HTTPError:
            return False

    try:
        until(healthy)
        yield api, url
    finally:
        server.kill()
        server.wait()
        log.close()


def publish(url: str) -> None:
    with httpx.Client(base_url=url, headers={"Authorization": "Bearer seed"}) as seed:
        base = "/v1/agents/acme/kb-rag"
        for path, body in (
            (
                "/v1/agents",
                {
                    "name": "kb-rag",
                    "tenant": "acme",
                    "owner_team": "support-ops",
                    "purpose": MANIFEST["purpose"],
                },
            ),
            (f"{base}/versions", {"manifest": MANIFEST}),
            (f"{base}/versions/1.0.0:validate", EVIDENCE),
            (f"{base}/versions/1.0.0:promote", {"env": "pilot"}),
        ):
            response = seed.post(path, json=body)
            assert response.status_code in (200, 201), f"{path}: {response.text}"


def test_real_docket_accepts_the_platform_identity_and_audits_the_person(
    docket: tuple[Api, str],
) -> None:
    api, url = docket
    publish(url)
    accepted = api.invoke(agent="kb-rag")
    assert accepted.status_code == 202, accepted.text
    run = accepted.json()
    assert (run["version"], run["package_digest"]) == ("1.0.0", DIGEST)

    base = "/v1/agents/acme/kb-rag"
    dora = api.auth(sub="dora", roles=("developer",))
    sam = api.auth(sub="sam", roles=("security",))
    frozen = api.http.post(f"{base}:freeze", json={"reason": "drill"}, headers=dora)
    assert frozen.status_code == 200, frozen.text
    assert api.run(run["run_id"])["status"] == "frozen"
    refused = api.invoke(agent="kb-rag")
    assert (refused.status_code, refused.json()["error"]["code"]) == (423, "agent_frozen")

    asked = api.http.post(f"{base}:request-unfreeze", headers=sam)
    request_id = asked.json()["request_id"]
    own = api.http.post(f"{base}:unfreeze", params={"request_id": request_id}, headers=sam)
    assert (own.status_code, own.json()["error"]["code"]) == (409, "self_approval")
    eve = api.auth(sub="eve", roles=("security",))
    lifted = api.http.post(f"{base}:unfreeze", params={"request_id": request_id}, headers=eve)
    assert lifted.status_code == 200, lifted.text
    assert api.invoke(agent="kb-rag").status_code == 202

    for path in ("/v1/agents", base, f"{base}/versions", "/v1/decisions"):
        response = api.http.get(path, headers=api.auth(roles=("viewer",)))
        assert response.status_code == 200, f"{path}: {response.text}"

    audit = httpx.get(f"{url}/v1/audit", headers={"Authorization": "Bearer audit"}).json()
    entries = (
        audit if isinstance(audit, list) else next(v for v in audit.values() if isinstance(v, list))
    )
    actors = {(e["action"], e["actor"]) for e in entries}
    assert {
        ("agent.freeze", "dora"),
        ("agent.unfreeze_requested", "sam"),
        ("agent.unfreeze", "eve"),
        ("version.resolve", "platform-api"),
    } <= actors
