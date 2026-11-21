FROM rust:1-slim-bookworm AS rust-toolchain
FROM python:3.12-slim AS base

# Definir variáveis de ambiente para Python
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    TZ=UTC

# Instalar dependências do sistema necessárias
# gcc e python3-dev para compilar certas libs pip
# curl para healthcheck
RUN apt-get update && apt-get install -y --no-install-recommends \
    gcc \
    python3-dev \
    curl \
    git \
    && rm -rf /var/lib/apt/lists/*

FROM base AS rust-wheel
RUN apt-get update && apt-get install -y --no-install-recommends libc6-dev \
    && rm -rf /var/lib/apt/lists/*
ENV CARGO_HOME=/usr/local/cargo \
    RUSTUP_HOME=/usr/local/rustup \
    PATH=/usr/local/cargo/bin:$PATH
COPY --from=rust-toolchain /usr/local/cargo/bin/ /usr/local/cargo/bin/
COPY --from=rust-toolchain /usr/local/rustup/ /usr/local/rustup/
COPY rust/ /build/rust/
RUN python -m pip wheel --no-cache-dir --no-deps --wheel-dir /wheels /build/rust

FROM base

# Configurar diretório de trabalho
WORKDIR /app

# Criar usuário não-root parametrizável por UID/GID para segurança no host/OCI
ARG APP_UID=1000
ARG APP_GID=1000
RUN groupadd -g ${APP_GID} trader && useradd -u ${APP_UID} -g trader -m -s /bin/bash trader

# Copiar apenas requirements primeiro para cache do Docker
COPY requirements.txt .

# Instalar dependências Python
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt

COPY --from=rust-wheel /wheels/ /tmp/rust-wheels/
RUN python -m pip install --no-cache-dir /tmp/rust-wheels/*.whl && \
    rm -rf /tmp/rust-wheels

# Instalar playwright browsers se necessário (comentado se não for crítico para produção)
# RUN playwright install chromium --with-deps

# Copiar o restante do código
COPY . .

# Criar diretórios persistentes necessários e ajustar permissões
RUN mkdir -p dados logs features ml/models && \
    chown -R trader:trader /app

# Mudar para o usuário não-root
USER trader

# Expor porta do servidor Prometheus (/metrics)
EXPOSE 8000

# Healthcheck: /health decide 200 (saudável) / 503 (pipeline travado)
HEALTHCHECK --interval=30s --timeout=10s --start-period=60s --retries=3 \
  CMD curl -f http://localhost:8000/health || exit 1

# Comando de entrada
CMD ["python", "main.py"]
