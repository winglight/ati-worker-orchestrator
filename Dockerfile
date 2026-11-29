ARG PYTHON_BASE_IMAGE=python:3.11-slim
FROM ${PYTHON_BASE_IMAGE}
WORKDIR /app
COPY pyproject.toml /app/pyproject.toml
COPY LICENSE LICENSE.zh-CN.md /app/
COPY src /app/src
RUN pip install --no-cache-dir .
ENV PYTHONPATH=/app/src
CMD ["python", "-m", "worker_orchestrator.main"]
