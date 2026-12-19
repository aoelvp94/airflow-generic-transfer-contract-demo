# The aip132 package, the Dag and the API health check on top of the local
# base image (Dockerfile.base). That tag exists only on this machine, so
# BuildKit resolves it from the local image store and never asks a registry.
# The Dag and the aip132 package are copied in. A bind mount of those paths
# is not used: when the source is not visible to the daemon, Compose creates
# an empty directory and the Dag processor finds no files. `just aip132-e2e`
# stages `build/` before `docker compose build`.
FROM aip132-airflow-base:3.4.0

COPY --chown=airflow:root build/aip132 /opt/airflow/aip132_src/aip132
COPY --chown=airflow:root build/aip132_s3_prefix_to_gcs.py /opt/airflow/dags/aip132_s3_prefix_to_gcs.py

COPY --chown=airflow:root api_healthcheck.py /opt/airflow/api_healthcheck.py
