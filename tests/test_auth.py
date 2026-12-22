import time
from collections.abc import Callable

import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa

from tests.conftest import Api


@pytest.mark.parametrize(
    "claims",
    [
        {"exp": int(time.time()) - 10},
        {"iss": "https://other.test"},
        {"aud": "another-service"},
        {"tenant": None},
    ],
    ids=["expired", "issuer", "audience", "no-tenant"],
)
def test_bad_claims_are_401(api: Api, claims: dict[str, object]) -> None:
    response = api.http.get("/v1/runs", headers=api.auth(**claims))
    assert response.status_code == 401
    assert response.json()["error"]["code"] == "invalid_token"


def test_missing_token_foreign_key_and_other_algorithms_are_401(
    api: Api, make_token: Callable[..., str]
) -> None:
    other = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    unsigned = jwt.encode({"sub": "a"}, None, algorithm="none", headers={"kid": "idp-1"})
    symmetric = jwt.encode({"sub": "a"}, "k" * 32, algorithm="HS256", headers={"kid": "idp-1"})
    assert api.http.get("/v1/runs").status_code == 401
    for token in (make_token(key=other), unsigned, symmetric, "not-a-jwt"):
        response = api.http.get("/v1/runs", headers={"Authorization": f"Bearer {token}"})
        assert response.status_code == 401, token


def test_token_without_a_platform_role_is_403(api: Api) -> None:
    assert api.http.get("/v1/runs", headers=api.auth(roles=("cook",))).status_code == 403
