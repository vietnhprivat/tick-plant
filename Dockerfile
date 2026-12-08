FROM python:3.13-slim AS base
COPY --from=ghcr.io/astral-sh/uv:0.12.16 /uv /bin/uv
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PYTHONUNBUFFERED=1 \
    PATH="/app/.venv/bin:$PATH"
WORKDIR /app
COPY pyproject.toml uv.lock ./
COPY pipeline/pyproject.toml pipeline/pyproject.toml


FROM base AS producer
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --package tickplant --extra producer --no-install-workspace
COPY pipeline/src pipeline/src
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --package tickplant --extra producer
CMD ["python", "-m", "tickplant.producer.main"]


FROM base AS sink
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --package tickplant --extra sink --no-install-workspace
COPY pipeline/src pipeline/src
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --package tickplant --extra sink
CMD ["python", "-m", "tickplant.sinks.clickhouse"]
