FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    JAVA_HOME=/usr/lib/jvm/temurin-21-jdk-amd64

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl gnupg ca-certificates procps \
    && mkdir -p /etc/apt/keyrings \
    && curl -fsSL https://packages.adoptium.net/artifactory/api/gpg/key/public | gpg --dearmor -o /etc/apt/keyrings/adoptium.gpg \
    && echo "deb [signed-by=/etc/apt/keyrings/adoptium.gpg] https://packages.adoptium.net/artifactory/deb bookworm main" > /etc/apt/sources.list.d/adoptium.list \
    && apt-get update \
    && apt-get install -y --no-install-recommends temurin-21-jdk \
    && rm -rf /var/lib/apt/lists/*

COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /uvx /bin/

WORKDIR /workspace
COPY pyproject.toml uv.lock .python-version README.md ./
COPY src ./src
COPY conf ./conf
COPY dados ./dados
COPY capitulos ./capitulos

RUN uv sync --extra benchmark --frozen

CMD ["uv", "run", "pytest", "--gabarito", "-v"]
