# ==============================================================
# Multi-stage Dockerfile for Trading System
# ==============================================================
# Stage 1: Install dependencies (cached unless requirements change)
# Stage 2: Copy app code (changes frequently, rebuilds fast)
#
# Why multi-stage? If you only change Python code, Docker skips
# the dependency installation step entirely — builds in seconds.
# ==============================================================

# --- Stage 1: Dependencies ---
FROM public.ecr.aws/docker/library/python:3.12-slim AS builder

# System dependencies for pandas, numpy, and async DB drivers
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    libpq-dev \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

# Copy only dependency file first (Docker caches this layer)
COPY pyproject.toml .

# Install Python dependencies into a virtual environment
RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir .

# --- Stage 2: Application ---
FROM public.ecr.aws/docker/library/python:3.12-slim AS runtime

# Only the minimal system libraries needed at runtime
# Upgrade existing packages first to pick up security patches (e.g. openssl)
RUN apt-get update && apt-get upgrade -y && apt-get install -y --no-install-recommends \
    libpq5 \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Copy virtual environment from builder
COPY --from=builder /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"
ENV PYTHONPATH="/app"

# Create non-root user for security
# Trading systems should NEVER run as root
RUN useradd --create-home --shell /bin/bash trader
USER trader
WORKDIR /app

# Copy application code
COPY --chown=trader:trader src/ ./src/
COPY --chown=trader:trader config/ ./config/
COPY --chown=trader:trader alembic/ ./alembic/
COPY --chown=trader:trader alembic.ini ./
COPY --chown=trader:trader docker/entrypoint.sh ./

# Health check endpoint for Docker and ECS
HEALTHCHECK --interval=30s --timeout=10s --start-period=15s --retries=3 \
    CMD curl -f http://localhost:8000/health || exit 1

# Expose the API port
EXPOSE 8000

# Entrypoint runs Alembic migrations then starts Uvicorn
CMD ["./entrypoint.sh"]
