"""Settings, read from PLATFORM_* environment variables. There is no switch that turns auth off."""

from pathlib import Path
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class TeamLimit(BaseModel):
    """What differs from the default for one team."""

    model_config = ConfigDict(extra="forbid")

    running: int | None = Field(default=None, ge=2)
    daily: int | None = Field(default=None, ge=1)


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

    content_store_url: str | None = None

    # Catalog changes from the console become pull requests with this credential. It needs no
    # merge right.
    github_api_url: str = "https://api.github.com"
    catalog_repo: str | None = None  # "owner/name"
    catalog_branch: str = "main"
    catalog_token_file: Path | None = None

    # Team budgets and spend in the fleet view.
    litellm_url: str | None = None
    litellm_api_key: SecretStr = SecretStr("")

    # Feedback is also written to Langfuse as a score when this is set.
    langfuse_url: str | None = None
    langfuse_public_key: str = ""
    langfuse_secret_key: SecretStr = SecretStr("")

    # Webhooks. A source without a secret is refused.
    github_webhook_secret: SecretStr | None = None
    jira_webhook_secret: SecretStr | None = None
    jira_webhook_mode: Literal["signature", "secret_path"] = "signature"
    webhook_routes: Path | None = None

    # docket's manifest has no run limits, so they are set here.
    max_seconds: int = 900
    max_steps: int = 50

    # agent-catalog's tools/ directory: what a tool is and how its approval reads.
    tools_dir: Path
    flows_dir: Path | None = None  # flow definitions, one *.yaml each
    # Fernet key for checkpoints and approval arguments at rest.
    data_key: SecretStr
    approval_ttl_seconds: int = 86400
    sweep_seconds: float = 1.0
    separate_approver: bool = True

    # Per team (the manifest's owner). Placeholders until RTM-10 has measured capacity.
    max_running_per_team: int = Field(default=10, ge=2)  # one slot is kept for background work
    max_runs_per_team_per_day: int = Field(default=1000, ge=1)
    team_limits: dict[str, TeamLimit] = {}

    worker_concurrency: int = 50
    poll_seconds: float = 2.0
    heartbeat_timeout_seconds: float = 60.0
    stalled_worker_seconds: float = 30.0

    def running_limit(self, team: str) -> int:
        limit = self.team_limits.get(team)
        return limit.running if limit and limit.running else self.max_running_per_team

    def daily_limit(self, team: str) -> int:
        limit = self.team_limits.get(team)
        return limit.daily if limit and limit.daily else self.max_runs_per_team_per_day

    @property
    def conninfo(self) -> str:
        """The same database for drivers that do not understand SQLAlchemy URLs."""
        return self.database_url.replace("postgresql+psycopg://", "postgresql://", 1)
