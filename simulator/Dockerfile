# CRM simulator image (task 3.2). Dependencies only are installed into the
# venv; project packages are imported from the working directory.
FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim

WORKDIR /app

COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --no-install-project

COPY flowbench ./flowbench
COPY simulator ./simulator
COPY benchmark ./benchmark
COPY implementations ./implementations

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

EXPOSE 8100

CMD ["uvicorn", "simulator.crm.app:app", "--host", "0.0.0.0", "--port", "8100"]
