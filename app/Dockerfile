FROM python:3.13-slim
COPY --from=ghcr.io/astral-sh/uv:0.12.16 /uv /bin/uv
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never \
    PYTHONUNBUFFERED=1 \
    PATH="/app/.venv/bin:$PATH"
WORKDIR /app
COPY pyproject.toml uv.lock ./
COPY pipeline/pyproject.toml pipeline/pyproject.toml
COPY quant/pyproject.toml quant/pyproject.toml
COPY app/pyproject.toml app/pyproject.toml
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-install-workspace --package tickplant-app
COPY pipeline/src pipeline/src
COPY quant/src quant/src
COPY app/src app/src
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --package tickplant-app
COPY app/streamlit_app.py app/streamlit_app.py
COPY app/.streamlit app/.streamlit
EXPOSE 8501
CMD ["streamlit", "run", "app/streamlit_app.py", "--server.port", "8501", "--server.address", "0.0.0.0"]
