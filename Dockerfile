# One image, three commands:
#   API     (default)
#   worker  python -m platform_api.worker
#   schema  alembic upgrade head
# Build: docker build --build-context contracts=../platform-ops/contracts \
#          --build-context catalog=../agent-catalog -t platform-api .
FROM ghcr.io/astral-sh/uv@sha256:10787c682e4184e4f290de1171fd4703dc63de99221f10fe1c99002ce7fa9acc AS uv

FROM python:3.12-slim@sha256:d348349087e79cfc52b4a3eda389c62ff9cee8f71f01cafb9e0f4e3e7eb70c14 AS build
COPY --from=uv /uv /bin/uv
ENV UV_PROJECT_ENVIRONMENT=/opt/venv UV_PYTHON_DOWNLOADS=never UV_COMPILE_BYTECODE=1
WORKDIR /src/platform-api
COPY --from=contracts . /src/platform-ops/contracts
COPY --from=catalog pyproject.toml README.md /src/agent-catalog/
COPY --from=catalog catalog_kit /src/agent-catalog/catalog_kit
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --no-install-project
COPY platform_api ./platform_api
RUN uv sync --frozen --no-dev --no-editable

FROM python:3.12-slim@sha256:d348349087e79cfc52b4a3eda389c62ff9cee8f71f01cafb9e0f4e3e7eb70c14
ENV PATH=/opt/venv/bin:$PATH PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
COPY --from=build /opt/venv /opt/venv
COPY alembic.ini ./
RUN useradd --uid 10001 --no-create-home app
USER 10001
EXPOSE 8401
CMD ["uvicorn", "--factory", "platform_api.api.app:create_app", "--host", "0.0.0.0", \
     "--port", "8401", "--timeout-graceful-shutdown", "5"]
