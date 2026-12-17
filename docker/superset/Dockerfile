FROM apache/superset:6.0.0
USER root
RUN uv pip install --no-cache clickhouse-connect==0.15.1
COPY superset_config.py /app/pythonpath/superset_config.py
USER superset
