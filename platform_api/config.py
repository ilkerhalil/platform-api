"""Settings, read from PLATFORM_* environment variables. There is no switch that turns auth off."""

from pathlib import Path

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_prefix="PLATFORM_")

    database_url: str  # postgresql+psycopg://user:password@host:port/database

    oidc_issuer: str
    oidc_audience: str
    oidc_jwks_url: str
    oidc_algorithms: list[str] = ["RS256", "ES256"]

    # Mounted from the vault. Previous keys stay published and accepted during a rotation.
    run_token_key_file: Path
    run_token_previous_key_files: list[Path] = []
    pseudonym_key: SecretStr

    docket_url: str
    docket_audience: str = "docket"
    runtime_url: str
    runtime_token: SecretStr

    # docket's manifest has no run limits, so they are set here.
    max_seconds: int = 900
    max_steps: int = 50

    worker_concurrency: int = 50
    poll_seconds: float = 2.0
    heartbeat_timeout_seconds: float = 60.0
    stalled_worker_seconds: float = 30.0

    @property
    def conninfo(self) -> str:
        """The same database for drivers that do not understand SQLAlchemy URLs."""
        return self.database_url.replace("postgresql+psycopg://", "postgresql://", 1)
