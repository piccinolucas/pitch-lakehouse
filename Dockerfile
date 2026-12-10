# Default image: Polars engine, no JVM
# imagen por defecto: engine Polars, sin JVM
FROM python:3.12-slim AS base
WORKDIR /app
COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir ".[mcp]"
ENV PITCH_LAKE=/app/lake
ENTRYPOINT ["pitch"]
CMD ["run", "--statsbomb", "43:106"]

# Spark image: docker build --target spark -t pitch-spark .
# imagen con Spark: docker build --target spark -t pitch-spark .
FROM base AS spark
RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
 && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir ".[spark]"
CMD ["--engine", "spark", "run", "--statsbomb", "43:106"]
