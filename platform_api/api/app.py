from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from platform_contracts.models.error import ErrorResponse
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from platform_api.api import agents, box, events, runs
from platform_api.api.deps import Services, ServicesDep
from platform_api.api.notifier import Notifier
from platform_api.auth import OidcVerifier
from platform_api.bridges.docket import DocketClient
from platform_api.bridges.runtime import RuntimeClient
from platform_api.config import Settings
from platform_api.errors import install_error_handlers
from platform_api.queue import queue_app
from platform_api.tokens import Signer


def create_app(settings: Settings | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        config = settings or Settings()  # fails at start when a setting is missing
        signer = Signer(config.run_token_key_file, config.run_token_previous_key_files)
        engine = create_async_engine(config.database_url, pool_size=10, max_overflow=20)
        services = Services(
            settings=config,
            sessions=async_sessionmaker(engine, expire_on_commit=False),
            queue=queue_app(config.conninfo),
            notifier=Notifier(config.conninfo),
            signer=signer,
            oidc=OidcVerifier(config),
            docket=DocketClient(config.docket_url, config.docket_audience, signer),
            runtime=RuntimeClient(config.runtime_url, config.runtime_token.get_secret_value()),
        )
        app.state.services = services
        await services.notifier.start()
        try:
            yield
        finally:
            await services.notifier.stop()
            await services.docket.close()
            await services.runtime.close()
            await engine.dispose()

    app = FastAPI(
        title="platform-api",
        version="0.2.0",
        lifespan=lifespan,
        responses={"4XX": {"model": ErrorResponse}, 503: {"model": ErrorResponse}},
    )
    install_error_handlers(app)
    for module in (runs, box, events, agents):
        app.include_router(module.router)

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/.well-known/jwks.json")
    async def jwks(services: ServicesDep) -> dict[str, list[dict[str, str]]]:
        return services.signer.jwks()

    return app
