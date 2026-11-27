FROM python:3.12-slim

RUN useradd -m sidecar
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

USER sidecar
# Bake DuckDB extensions into the image so pods don't download them at startup.
RUN python -c "import duckdb; c = duckdb.connect(); [c.install_extension(e) for e in ('httpfs', 'avro', 'iceberg')]; print('extensions installed')"

COPY --chown=sidecar sidecar.py app.py dashboard.html ./
EXPOSE 8080
CMD ["python", "-m", "uvicorn", "sidecar:app", "--host", "0.0.0.0", "--port", "8080", "--log-level", "warning"]
