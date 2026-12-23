from dataclasses import dataclass
from typing import Annotated, Any

import jwt
import procrastinate
from cryptography.fernet import Fernet
from fastapi import Depends, Path, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from platform_contracts import ContractError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from platform_api.api.notifier import Notifier
from platform_api.auth import OidcVerifier, Principal
from platform_api.bridges.content import ContentStore
from platform_api.bridges.decisions import DecisionSource
from platform_api.bridges.docket import DocketClient
from platform_api.bridges.github import Repository
from platform_api.bridges.litellm import LiteLlm
from platform_api.bridges.runtime import RuntimeClient
from platform_api.catalog import ToolCatalog
from platform_api.config import Settings
from platform_api.db.models import Run
from platform_api.db.runs import get_run
from platform_api.errors import ApiError
from platform_api.flow_spec import FlowCatalog
from platform_api.tokens import Signer


@dataclass
class Services:
    settings: Settings
    sessions: async_sessionmaker[AsyncSession]
    queue: procrastinate.App
    notifier: Notifier
    signer: Signer
    oidc: OidcVerifier
    docket: DocketClient
    runtime: RuntimeClient
    catalog: ToolCatalog
    fernet: Fernet
    decisions: DecisionSource
    content: ContentStore
    repository: Repository
    litellm: LiteLlm
    flows: FlowCatalog


def get_services(request: Request) -> Services:
    services: Services = request.app.state.services
    return services


ServicesDep = Annotated[Services, Depends(get_services)]
# The name becomes part of docket URLs, so nothing but a contract name may pass.
AgentName = Annotated[str, Path(pattern=r"^[a-z][a-z0-9-]{1,62}$")]

_bearer = HTTPBearer(auto_error=False)


def _token(
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(_bearer)],
) -> str:
    if credentials is None:
        raise ApiError(401, "missing_token", "a bearer token is required")
    return credentials.credentials


async def _principal(token: Annotated[str, Depends(_token)], services: ServicesDep) -> Principal:
    return await services.oidc.verify(token)


PrincipalDep = Annotated[Principal, Depends(_principal)]
TokenDep = Annotated[str, Depends(_token)]


def _box_claims(
    run_id: str, token: Annotated[str, Depends(_token)], services: ServicesDep
) -> dict[str, Any]:
    try:
        claims = services.signer.verify_run_token(token)
    except (jwt.PyJWTError, ContractError) as exc:
        raise ApiError(401, "invalid_run_token", "run token is not valid") from exc
    if claims["run_id"] != run_id:
        raise ApiError(403, "run_mismatch", "the token belongs to another run")
    return claims


BoxDep = Annotated[dict[str, Any], Depends(_box_claims)]


def token_attempt(claims: dict[str, Any]) -> int:
    """The worker puts the attempt into the token id."""
    number = claims["jti"].partition(".")[0]
    return int(number) if number.isdigit() else 0


async def live_run(
    session: AsyncSession, claims: dict[str, Any], *, for_update: bool = False
) -> Run:
    """The run of a box call. A token works only while the run runs, in the box that got it."""
    run = await get_run(session, claims["tenant"], claims["run_id"], for_update=for_update)
    if run is None or run.status != "running" or token_attempt(claims) != run.attempt:
        raise ApiError(401, "run_finished", "the token belongs to a run that no longer accepts it")
    return run
