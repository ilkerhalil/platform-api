"""Everything platform-api signs: run tokens, docket assertions and subject pseudonyms."""

import base64
import hashlib
import hmac
import json
import time
import uuid
from pathlib import Path
from typing import Any

import jwt
import platform_contracts
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import load_pem_private_key, load_pem_public_key
from jwt.algorithms import ECAlgorithm

ISSUER = "platform-api"
RUN_AUDIENCE = ["agent-gateway", "platform-api"]


def pseudonym(key: str, tenant: str, subject_type: str, subject_id: str) -> str:
    message = "\0".join((tenant, subject_type, subject_id)).encode()
    return "sub_" + hmac.new(key.encode(), message, hashlib.sha256).hexdigest()[:40]


def _jwk(public: ec.EllipticCurvePublicKey) -> dict[str, str]:
    jwk = json.loads(ECAlgorithm.to_jwk(public))
    members = {name: jwk[name] for name in ("crv", "kty", "x", "y")}
    # RFC 7638 thumbprint as kid: the same key has the same id everywhere.
    digest = hashlib.sha256(json.dumps(members, separators=(",", ":")).encode()).digest()
    kid = base64.urlsafe_b64encode(digest).rstrip(b"=").decode()
    return {**members, "kid": kid, "alg": "ES256", "use": "sig"}


def _public_key(path: Path) -> ec.EllipticCurvePublicKey:
    pem = path.read_bytes()
    if b"PRIVATE KEY" in pem:
        key: object = load_pem_private_key(pem, None).public_key()
    else:
        key = load_pem_public_key(pem)
    if not isinstance(key, ec.EllipticCurvePublicKey) or key.curve.name != "secp256r1":
        raise ValueError(f"{path} is not a P-256 key")
    return key


class Signer:
    def __init__(self, key_file: Path, previous_key_files: list[Path]) -> None:
        private = load_pem_private_key(key_file.read_bytes(), None)
        if not isinstance(private, ec.EllipticCurvePrivateKey):
            raise ValueError(f"{key_file} is not an EC private key")
        self._private = private
        publics = [_public_key(path) for path in (key_file, *previous_key_files)]
        self._jwks = [_jwk(public) for public in publics]
        self._publics = {
            jwk["kid"]: public for jwk, public in zip(self._jwks, publics, strict=True)
        }
        self.kid = self._jwks[0]["kid"]

    def jwks(self) -> dict[str, list[dict[str, str]]]:
        return {"keys": self._jwks}

    def _sign(self, claims: dict[str, Any]) -> str:
        return jwt.encode(claims, self._private, algorithm="ES256", headers={"kid": self.kid})

    def run_token(self, claims: dict[str, Any], expires_at: int) -> str:
        full = {
            "iss": ISSUER,
            "aud": RUN_AUDIENCE,
            "iat": int(time.time()),
            "exp": expires_at,
            "jti": uuid.uuid4().hex,
            **claims,
        }
        platform_contracts.validate("run-token", full)
        return self._sign(full)

    def verify_run_token(self, token: str) -> dict[str, Any]:
        """Raises jwt.PyJWTError or ContractError."""
        key = self._publics.get(jwt.get_unverified_header(token).get("kid", ""))
        if key is None:
            raise jwt.InvalidTokenError("unknown key id")
        claims: dict[str, Any] = jwt.decode(
            token, key, algorithms=["ES256"], audience="platform-api", issuer=ISSUER
        )
        platform_contracts.validate("run-token", claims)
        return claims

    def docket_assertion(self, audience: str, actor: str, roles: list[str], tenant: str) -> str:
        """A short OIDC token that docket verifies against our JWKS; `sub` lands in its audit log.

        The audience differs from a run token's, so neither is accepted in place of the other.
        """
        issued = int(time.time())
        return self._sign(
            {
                "iss": ISSUER,
                "aud": audience,
                "sub": actor,
                "roles": roles,
                "tenants": [tenant],
                "iat": issued,
                "exp": issued + 60,
            }
        )
