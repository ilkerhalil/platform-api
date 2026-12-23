"""Corporate OIDC tokens."""

import asyncio
from dataclasses import dataclass

import jwt

from platform_api.config import Settings
from platform_api.errors import ApiError

ROLES = frozenset(
    {"viewer", "developer", "approver", "security", "expert", "content_reader", "service"}
)


@dataclass(frozen=True)
class Principal:
    sub: str
    tenant: str
    roles: frozenset[str]
    client_id: str | None
    groups: frozenset[str] = frozenset()

    @property
    def is_service(self) -> bool:
        return "service" in self.roles

    @property
    def caller(self) -> str:
        """Scope of an Idempotency-Key within the tenant."""
        return f"{self.client_id or ''}:{self.sub}"

    def require(self, *roles: str) -> None:
        if not self.roles & set(roles):
            raise ApiError(403, "forbidden", f"one of these roles is required: {', '.join(roles)}")


class OidcVerifier:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._jwks = jwt.PyJWKClient(settings.oidc_jwks_url, cache_keys=True, lifespan=300)

    async def verify(self, token: str) -> Principal:
        try:
            key = await asyncio.to_thread(self._jwks.get_signing_key_from_jwt, token)
            claims = jwt.decode(
                token,
                key.key,
                algorithms=self._settings.oidc_algorithms,
                audience=self._settings.oidc_audience,
                issuer=self._settings.oidc_issuer,
                options={"require": ["exp", "iss", "aud", "sub"]},
            )
        except jwt.PyJWKClientConnectionError as exc:
            raise ApiError(503, "identity_provider_unavailable", "cannot fetch JWKS") from exc
        except jwt.PyJWTError as exc:
            raise ApiError(401, "invalid_token", "token is not valid") from exc
        tenant, roles = claims.get("tenant"), claims.get("roles")
        if not isinstance(tenant, str) or not tenant or not isinstance(roles, list):
            raise ApiError(401, "invalid_token", "tenant and roles claims are required")
        known = ROLES & {str(role) for role in roles}
        if not known:
            raise ApiError(403, "forbidden", "token carries no platform role")
        client_id = claims.get("client_id")
        groups = claims.get("groups")
        return Principal(
            sub=str(claims["sub"]),
            tenant=tenant,
            roles=frozenset(known),
            client_id=str(client_id) if client_id else None,
            groups=frozenset(map(str, groups)) if isinstance(groups, list) else frozenset(),
        )
