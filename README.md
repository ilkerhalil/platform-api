# platform-api

Entry point of the agent platform: it accepts runs, keeps their state, signs run tokens, streams
run events, pauses runs for approval, takes feedback and webhooks and bridges to docket. The endpoints are in `openapi.json`; the rules shared between
services are in `platform-ops/CONTRACTS.md`.

```
platform_api/api/      FastAPI endpoints
platform_api/worker/   one job per run: start the box through runtime-controller, watch it
platform_api/db/       models, the one status transition function, Alembic migrations
platform_api/bridges/  docket, runtime-controller, content store, webhooks, decisions
```

## Run

API, worker and schema migration are the same image:

```
docker build --build-context contracts=../platform-ops/contracts \
  --build-context catalog=../agent-catalog -t platform-api .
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
| `WORKER_CONCURRENCY` | runs one worker watches at once, default 50. A running run holds one: keep it (times the workers) above the runs that may run at once, teams times their `running` limit; what is over waits in the job queue, holding its team slot |
| `POLL_SECONDS`, `HEARTBEAT_TIMEOUT_SECONDS`, `STALLED_WORKER_SECONDS` | 2, 60, 30 |
| `TOOLS_DIR` | **required**: agent-catalog `tools/`, mounted; a tool without a file gets no approval |
| `FLOWS_DIR` | flow definitions, one `flow.yaml` per file, checked against `platform_api/flow.schema.json` at start |
| `DATA_KEY` | **required**: Fernet key from the vault (checkpoints, approval arguments, webhooks) |
| `APPROVAL_TTL_SECONDS` | 86400 |
| `SWEEP_SECONDS` | 1; expiry of approvals and handing out free slots |
| `SEPARATE_APPROVER` | `true`: who started a run cannot decide |
| `MAX_RUNNING_PER_TEAM` | 10, at least 2 |
| `MAX_RUNS_PER_TEAM_PER_DAY` | 1000 |
| `TEAM_LIMITS` | `{}`, JSON such as `{"cards": {"running": 4, "daily": 200}}` |
| `CONTENT_STORE_URL` | unset: run content answers 503; the store must accept our users' tokens |
| `GITHUB_WEBHOOK_SECRET`, `JIRA_WEBHOOK_SECRET` | unset: that source is refused |
| `JIRA_WEBHOOK_MODE` | `signature` (default) or `secret_path`: `/v1/webhooks/jira/<secret>` |
| `WEBHOOK_ROUTES` | unset: path of the routing table (YAML), read on every event |
| `CATALOG_REPO`, `CATALOG_TOKEN_FILE` | unset: catalog changes answer 503. `owner/name` of agent-catalog and a credential with no merge right |
| `GITHUB_API_URL`, `CATALOG_BRANCH` | `https://api.github.com`, `main` |
| `LITELLM_URL`, `LITELLM_API_KEY` | unset: the fleet view shows no team budget or spend |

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

**Pause and resume:** `TOOLS_DIR` and `DATA_KEY` are needed by API and worker. Changing
`DATA_KEY` makes the state of paused runs unreadable. Time spent waiting does not count against
`MAX_SECONDS`.

**Teams:** a team is the `owner` of the agent's manifest. Its runs wait for one of its slots; a
paused run holds none. While background work (services without `wait`, webhooks) is waiting, one
slot is kept for it; the other slots go to the runs people wait for first. The limits are
placeholders until capacity has been measured.

**Catalog changes:** the console opens pull requests on `console/*` branches, never merges. Only
`agent.yaml`, `prompt.md`, `skills/**`, `evals/<agent>/**` of the caller's tenant and
`evals/skills/<skill>.yaml` of a skill only this agent has. The draft of a
test case comes from agent-catalog (`catalog_kit.failure`), a path dependency like `contracts`. The
draft is only shown; the expert posts it back with invented question and tool texts.

**Agent calls agent** (`CONTRACTS.md`): a called agent has worker slots of its own, and one child
at a time runs on its parent's team slot, so waiting parents cannot block their children.

**Webhooks** (`WEBHOOK_ROUTES`):

```yaml
agent_accounts: ["platform-agent[bot]"]   # what the agents write with: starts nothing
routes:
  - {source: github, match: acme/payments, tenant: acme, agent: triage}
  - {source: jira, match: CARD, tenant: acme, agent: claims, events: ["jira:issue_created"]}
  - {source: github, match: acme/legacy, system: agentteam}   # stays with the other system
```

Runs started this way are tainted: the text comes from outside. `allowed_callers` and
`pilot_groups` apply, with the caller `webhook-github` or `webhook-jira`. Polling Jira where no
webhook can be set up is not built.

**Sequential runs:** runs whose input names the same repository (`input.repo`) execute one at a
time within a tenant.

## Input schema and limits

When the manifest has `input_schema`, every new run (API, flow step, webhook, child) is checked
before anything is queued: 422 `invalid_input`, naming the field and never its value. A schema that
cannot be applied refuses the run (409 `input_schema_unusable`); references are never fetched.
`limits.max_seconds` and `limits.max_steps` can only lower the platform's limits.

## Develop

```
uv sync
uv run pytest        # needs PostgreSQL; TEST_DATABASE_URL, its public schema is dropped
uv run ruff check . && uv run mypy
uv run python scripts/export_openapi.py    # after changing an endpoint
```

`tests/test_docket_real.py` runs against a real docket when `DOCKET_BIN` and
`DOCKET_DATABASE_URL` are set.
