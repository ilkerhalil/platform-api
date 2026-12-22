# platform-api

Entry point of the agent platform: it accepts runs, keeps their state, signs run tokens, streams
run events and bridges to docket. The endpoints are in `openapi.json`; the rules shared between
services are in `platform-ops/CONTRACTS.md`.

```
platform_api/api/      FastAPI endpoints
platform_api/worker/   one job per run: start the box through runtime-controller, watch it
platform_api/db/       models, the one status transition function, Alembic migrations
platform_api/bridges/  docket and runtime-controller clients
```

## Run

API, worker and schema migration are the same image:

```
docker build --build-context contracts=../platform-ops/contracts -t platform-api .
docker run --env-file <file> platform-api alembic upgrade head
docker run --env-file <file> -p 8401:8401 platform-api
docker run --env-file <file> platform-api python -m platform_api.worker
```

| Variable (`PLATFORM_` prefix) | Meaning |
|---|---|
| `DATABASE_URL` | `postgresql+psycopg://...`, an own database, never docket's |
| `OIDC_ISSUER`, `OIDC_AUDIENCE`, `OIDC_JWKS_URL` | corporate identity provider |
| `OIDC_ALGORITHMS` | JSON list, default `["RS256","ES256"]` |
| `RUN_TOKEN_KEY_FILE` | P-256 private key (PEM), mounted from the vault |
| `RUN_TOKEN_PREVIOUS_KEY_FILES` | JSON list of older or next keys, published and accepted |
| `PSEUDONYM_KEY` | key of the subject pseudonym; changing it changes every pseudonym |
| `DOCKET_URL`, `DOCKET_AUDIENCE` | docket, audience default `docket` |
| `RUNTIME_URL`, `RUNTIME_TOKEN` | runtime-controller |
| `MAX_SECONDS`, `MAX_STEPS` | run limits, default 900 and 50 |
| `WORKER_CONCURRENCY` | runs one worker watches at once, default 50 |
| `POLL_SECONDS`, `HEARTBEAT_TIMEOUT_SECONDS`, `STALLED_WORKER_SECONDS` | 2, 60, 30 |

Every variable without a default is required; authentication cannot be switched off.

**Key rotation:** add the new key to `RUN_TOKEN_PREVIOUS_KEY_FILES` everywhere (published first),
then make it `RUN_TOKEN_KEY_FILE` and keep the old one in the list for at least `MAX_SECONDS`.

**docket** verifies the platform as an OIDC issuer, so its audit log names the person:

```
OIDC_ISSUER=platform-api
OIDC_AUDIENCE=docket
OIDC_JWKS_URL=http://platform-api:8401/.well-known/jwks.json
```

Platform role `developer` becomes docket `publisher`, `security` stays `security`; `resolve` is
made as `platform-api` with the role `runtime`.

**Sequential runs:** runs whose input names the same repository (`input.repo`) execute one at a
time within a tenant.

## Develop

```
uv sync
uv run pytest        # needs PostgreSQL; TEST_DATABASE_URL, its public schema is dropped
uv run ruff check . && uv run mypy
uv run python scripts/export_openapi.py    # after changing an endpoint
```

`tests/test_docket_real.py` runs against a real docket when `DOCKET_BIN` and
`DOCKET_DATABASE_URL` are set.
