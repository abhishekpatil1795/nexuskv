# syntax=docker/dockerfile:1
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
WORKDIR /app
RUN groupadd --gid 10001 nexus && useradd --uid 10001 --gid 10001 --no-create-home nexus \
    && install -d -m 0700 -o nexus -g nexus /state
COPY pyproject.toml ./
COPY src ./src
RUN --mount=type=secret,id=build_ca \
    if [ -f /run/secrets/build_ca ]; then \
      export PIP_CERT=/run/secrets/build_ca; \
    fi; \
    pip install --no-cache-dir .
USER 10001:10001
ENTRYPOINT ["nexuskv"]
