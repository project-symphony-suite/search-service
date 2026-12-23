FROM python:3.12-alpine@sha256:3ed2b2d6f92e4b4fce1ae0ea0e6759f05799626387ec288962e947565ab7d3dc AS base
RUN apk upgrade --no-cache
WORKDIR /app

FROM base AS build
RUN apk add --no-cache build-base
RUN pip install --no-cache-dir uv==0.12.8
COPY pyproject.toml uv.lock ./
COPY src ./src
RUN uv sync --locked --no-dev --no-editable

FROM base
RUN adduser -S -u 10001 app
COPY --from=build /app/.venv /app/.venv
USER 10001
EXPOSE 8080
CMD ["/app/.venv/bin/python", "-m", "search_service"]
