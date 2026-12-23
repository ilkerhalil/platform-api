import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from cryptography.fernet import Fernet
from fastapi import FastAPI
from platform_contracts.models.error import ErrorResponse
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from platform_api.api import (
    agents,
    approvals,
    box,
    catalog,
    children,
    content,
    events,
    feedback,
    fleet,
    flows,
    pause,
    runs,
    webhooks,
)
from platform_api.api.deps import Services, ServicesDep
from platform_api.api.notifier import Notifier
from platform_api.auth import OidcVerifier
from platform_api.bridges.content import ContentStore
from platform_api.bridges.decisions import ConsoleDecisions
from platform_api.bridges.docket import DocketClient
from platform_api.bridges.github import Repository
from platform_api.bridges.litellm import LiteLlm
from platform_api.bridges.runtime import RuntimeClient
from platform_api.catalog import ToolCatalog
from platform_api.config import Settings
from platform_api.errors import install_error_handlers
from platform_api.flow_spec import FlowCatalog
from platform_api.queue import queue_app
from platform_api.tokens import Signer


def create_app(settings: Settings | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        config = settings or Settings()  # fails at start when a setting is missing
        signer = Signer(config.run_token_key_file, config.run_token_previous_key_files)
        engine = create_async_engine(
            config.database_url, pool_size=10, max_overflow=20, hide_parameters=True
        )
        services = Services(
            settings=config,
            sessions=async_sessionmaker(engine, expire_on_commit=False),
            queue=queue_app(config.conninfo),
            notifier=Notifier(config.conninfo),
            signer=signer,
            oidc=OidcVerifier(config),
            docket=DocketClient(config.docket_url, config.docket_audience, signer),
            runtime=RuntimeClient(config.runtime_url, config.runtime_token.get_secret_value()),
            catalog=ToolCatalog(config.tools_dir),
            fernet=Fernet(config.data_key.get_secret_value()),
            decisions=ConsoleDecisions(),
            content=ContentStore(config.content_store_url),
            repository=Repository(
                config.github_api_url, config.catalog_repo, config.catalog_token_file
            ),
            litellm=LiteLlm(config.litellm_url, config.litellm_api_key.get_secret_value()),
            flows=FlowCatalog(config.flows_dir),
        )
        app.state.services = services
        logging.getLogger("uvicorn.access").addFilter(webhooks.RedactSecretPath())
        await services.notifier.start()
        try:
            yield
        finally:
            await services.notifier.stop()
            await services.docket.close()
            await services.runtime.close()
            await services.content.close()
            await services.repository.close()
            await services.litellm.close()
            await engine.dispose()

    app = FastAPI(
        title="platform-api",
        version="0.2.0",
        lifespan=lifespan,
        responses={"4XX": {"model": ErrorResponse}, 503: {"model": ErrorResponse}},
    )
    install_error_handlers(app)
    for module in (
        runs,
        box,
        pause,
        approvals,
        events,
        agents,
        fleet,
        feedback,
        content,
        webhooks,
        children,
        catalog,
        flows,
    ):
        app.include_router(module.router)

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/.well-known/jwks.json")
    async def jwks(services: ServicesDep) -> dict[str, list[dict[str, str]]]:
        return services.signer.jwks()

    return app
