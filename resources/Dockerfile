FROM python:3.11-slim-bookworm

ENV PYTHONDONTWRITEBYTECODE=1 MPLBACKEND=Agg
WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src
COPY config.yaml ./config.yaml
COPY resources ./resources
RUN pip --disable-pip-version-check install --no-cache-dir .

CMD ["python", "-m", "src.controller.benchmark_controller"]
