import json
import os
import subprocess
import sys
import time
import uuid
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import httpx
import jwt
import psycopg
import pytest
from alembic import command
from alembic.config import Config
from cryptography.fernet import Fernet
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec, rsa

from platform_api.api.app import create_app
from platform_api.config import Settings
from tests.fakes import TOOLS, World, fake_app, serve

DATABASE_URL = os.environ.get(
    "TEST_DATABASE_URL", "postgresql+psycopg://postgres:dev@127.0.0.1:55432/platform_api"
)
CONNINFO = DATABASE_URL.replace("+psycopg", "", 1)
ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="session")
def database() -> None:
    with psycopg.connect(CONNINFO, autocommit=True) as connection:
        connection.execute("DROP SCHEMA public CASCADE")
        connection.execute("CREATE SCHEMA public")
    config = Config(str(ROOT / "alembic.ini"))
    config.set_main_option("sqlalchemy.url", DATABASE_URL)
    command.upgrade(config, "head")


@pytest.fixture
def db(database: None) -> Iterator[psycopg.Connection[Any]]:
    with psycopg.connect(CONNINFO, autocommit=True) as connection:
        connection.execute(
            "TRUNCATE flow_run, run, run_event, idempotency_key, subject, approval, checkpoint, "
            "checkpoint_write, feedback, webhook_event, catalog_change, procrastinate_jobs, "
            "procrastinate_workers CASCADE"
        )
        yield connection


@pytest.fixture(scope="session")
def idp_key() -> rsa.RSAPrivateKey:
    return rsa.generate_private_key(public_exponent=65537, key_size=2048)


def write_ec_key(path: Path) -> Path:
    key = ec.generate_private_key(ec.SECP256R1())
    path.write_bytes(
        key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    return path


@pytest.fixture(scope="session")
def fakes(idp_key: rsa.RSAPrivateKey) -> Iterator[tuple[World, str]]:
    world = World(idp_key.public_key())
    with serve(fake_app(world)) as url:
        yield world, url


@pytest.fixture
def world(fakes: tuple[World, str]) -> World:
    fakes[0].reset()
    return fakes[0]


@pytest.fixture
def make_settings(
    db: psycopg.Connection[Any], fakes: tuple[World, str], world: World, tmp_path: Path
) -> Callable[..., Settings]:
    key_file = write_ec_key(tmp_path / "run-token.pem")
    tools = tmp_path / "tools"
    tools.mkdir()
    for name, text in TOOLS.items():
        (tools / f"{name}.yaml").write_text(text, encoding="utf-8")
    data_key = Fernet.generate_key().decode()

    def make(**overrides: Any) -> Settings:
        url = fakes[1]
        values: dict[str, Any] = {
            "database_url": DATABASE_URL,
            "oidc_issuer": "https://idp.test",
            "oidc_audience": "platform-api",
            "oidc_jwks_url": f"{url}/idp/jwks.json",
            "run_token_key_file": key_file,
            "pseudonym_key": "synthetic-pseudonym-key",
            "docket_url": url,
            "runtime_url": url,
            "runtime_token": "synthetic-runtime-token",
            "poll_seconds": 0.2,
            "heartbeat_timeout_seconds": 30,
            "stalled_worker_seconds": 2,
            "tools_dir": tools,
            "data_key": data_key,
            "sweep_seconds": 0.2,
        }
        return Settings(**{**values, **overrides})

    return make


@pytest.fixture
def settings(make_settings: Callable[..., Settings]) -> Settings:
    return make_settings()


@pytest.fixture
def make_token(idp_key: rsa.RSAPrivateKey) -> Callable[..., str]:
    def make(
        sub: str = "alice",
        tenant: str = "acme",
        roles: tuple[str, ...] = ("developer",),
        key: Any = None,
        **claims: Any,
    ) -> str:
        body = {
            "iss": "https://idp.test",
            "aud": "platform-api",
            "exp": int(time.time()) + 600,
            "sub": sub,
            "tenant": tenant,
            "roles": list(roles),
            **claims,
        }
        return jwt.encode(body, key or idp_key, algorithm="RS256", headers={"kid": "idp-1"})

    return make


class Api:
    """A thin client of one running API instance."""

    def __init__(self, url: str, token: Callable[..., str]) -> None:
        self.url = url
        self.token = token
        self.http = httpx.Client(base_url=url, timeout=30)

    def auth(self, **who: Any) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.token(**who)}"}

    def invoke(
        self,
        key: str | None = None,
        input_: dict[str, Any] | None = None,
        agent: str = "triage",
        tenant: str = "acme",
        wait: int = 0,
        who: dict[str, Any] | None = None,
        **body: Any,
    ) -> httpx.Response:
        headers = {**self.auth(**(who or {})), "Idempotency-Key": key or uuid.uuid4().hex}
        return self.http.post(
            f"/v1/agents/{tenant}/{agent}/runs",
            params={"wait": wait} if wait else {},
            json={"input": input_ or {"ticket": "T-1"}, **body},
            headers=headers,
        )

    def run(self, run_id: str, **who: Any) -> dict[str, Any]:
        response = self.http.get(f"/v1/runs/{run_id}", headers=self.auth(**who))
        assert response.status_code == 200, response.text
        result: dict[str, Any] = response.json()
        return result


@pytest.fixture
def start_api(make_token: Callable[..., str]) -> Iterator[Callable[[Settings], Api]]:
    contexts = []
    clients = []

    def start(config: Settings) -> Api:
        context = serve(create_app(config))
        url = context.__enter__()
        contexts.append(context)
        clients.append(Api(url, make_token))
        return clients[-1]

    yield start
    for client in clients:
        client.http.close()
    for context in reversed(contexts):
        context.__exit__(None, None, None)


@pytest.fixture
def api(start_api: Callable[[Settings], Api], settings: Settings) -> Api:
    return start_api(settings)


def worker_env(config: Settings) -> dict[str, str]:
    env = dict(os.environ)
    for name, value in config.model_dump(mode="python").items():
        if name == "run_token_previous_key_files" or name == "oidc_algorithms":
            continue
        secret = getattr(value, "get_secret_value", None)
        if isinstance(value, dict):
            value = json.dumps(value)
        env[f"PLATFORM_{name.upper()}"] = secret() if secret else str(value)
    return env


class Workers:
    def __init__(self, config: Settings, log: Path) -> None:
        self.config = config
        self.log = log
        self.processes: list[subprocess.Popen[bytes]] = []

    def start(self) -> subprocess.Popen[bytes]:
        with self.log.open("ab") as output:
            process = subprocess.Popen(
                [sys.executable, "-m", "platform_api.worker"],
                env=worker_env(self.config),
                stdout=output,
                stderr=subprocess.STDOUT,
            )
        self.processes.append(process)
        return process


@pytest.fixture
def workers(settings: Settings, tmp_path: Path) -> Iterator[Workers]:
    pool = Workers(settings, tmp_path / "worker.log")
    yield pool
    for process in pool.processes:
        process.kill()
        process.wait()


@pytest.fixture
def worker(workers: Workers) -> subprocess.Popen[bytes]:
    return workers.start()


def until(condition: Callable[[], Any], timeout: float = 20) -> Any:
    deadline = time.time() + timeout
    while True:
        value = condition()
        if value:
            return value
        assert time.time() < deadline, "condition not reached in time"
        time.sleep(0.05)


def box_auth(world: World, run_id: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {world.requests[run_id]['run_token']}"}
