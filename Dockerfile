FROM python:3.12.12-slim AS build
WORKDIR /app
RUN pip install --no-cache-dir uv==0.12.8
COPY pyproject.toml ./
COPY src ./src
RUN uv build

FROM python:3.12.12-slim
WORKDIR /app
RUN useradd --system --uid 10001 app
COPY --from=build /app/dist /dist
RUN pip install --no-cache-dir /dist/*.whl && rm -rf /dist
USER 10001
EXPOSE 8080
CMD ["python", "-m", "search_service"]
