FROM python:3.13-slim
COPY --from=ghcr.io/astral-sh/uv:0.12.16 /uv /bin/uv
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PYTHONUNBUFFERED=1 \
    DAGSTER_HOME=/opt/dagster/home \
    PATH="/app/.venv/bin:$PATH"
WORKDIR /app
COPY pyproject.toml uv.lock ./
COPY pipeline/pyproject.toml pipeline/pyproject.toml
COPY orchestration/pyproject.toml orchestration/pyproject.toml
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-install-workspace --package tickplant-orchestration
COPY pipeline/src pipeline/src
COPY orchestration/src orchestration/src
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --package tickplant-orchestration
COPY orchestration/dagster.yaml orchestration/workspace.yaml /opt/dagster/home/
