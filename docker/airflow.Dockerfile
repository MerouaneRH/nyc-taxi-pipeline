# Tag: apache/airflow:2.10.5-python3.12
FROM apache/airflow@sha256:027275fd9c9e4a646b4a91e1b2a0cf4cf3bf04b3c6a7f22e7894f1d04ede55f7

# Project deps + dbt live in a dedicated venv so they cannot clash with
# Airflow's constrained dependency set. DAG tasks call /opt/venv/bin/*.
USER root
RUN python -m venv /opt/venv && chown -R airflow:0 /opt/venv
USER airflow

# NOTE: ingestion deps below mirror pyproject.toml runtime deps; boto3 is
# pulled in by dbt-athena. Keep in sync when ingestion/ adds libraries.
# boto3/tenacity versions match uv.lock. tenacity is imported by ingestion/ (also a
# transitive dbt-athena dep, but pinned explicitly). dbt-athena is the adapter;
# pyproject's dbt-athena-community is a thin wrapper that resolves to the same 1.11.1.
RUN /opt/venv/bin/pip install --no-cache-dir \
      "dbt-core==1.12.6" \
      "dbt-athena==1.11.1" \
      "pandas<3" \
      "pyarrow>=26.0.0" \
      "requests>=2.34.2" \
      "boto3==1.43.118" \
      "tenacity==9.2.1"

ENV PYTHONPATH=/opt/project
