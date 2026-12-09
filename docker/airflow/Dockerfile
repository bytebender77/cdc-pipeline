# Airflow with a separate virtualenv for our code (docs/DESIGN.md §2.4), so Airflow's own
# dependency pins never meet ours. DAG tasks call /opt/cdc-venv/bin/cdc.
# Build context is the repository root (docker-compose.yml sets it).
FROM apache/airflow:3.0.6-python3.11

USER root
RUN mkdir -p /opt/cdc-venv /opt/cdc /data && chown -R airflow:root /opt/cdc-venv /opt/cdc /data
COPY --chmod=0755 docker/airflow/entrypoint.sh /opt/cdc-entrypoint.sh

USER airflow
COPY --chown=airflow:root requirements.txt /tmp/requirements.txt
RUN python -m venv /opt/cdc-venv \
    && /opt/cdc-venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt

# README.md is there because pyproject.toml names it as the package readme. docker-compose.yml
# mounts ./src over /opt/cdc/src, so edits to the code apply without a rebuild.
COPY --chown=airflow:root pyproject.toml README.md /opt/cdc/
COPY --chown=airflow:root src /opt/cdc/src
RUN /opt/cdc-venv/bin/pip install --no-cache-dir -e /opt/cdc --no-deps

# Airflow's own entrypoint runs any command that is not an airflow subcommand as it is.
CMD ["bash", "/opt/cdc-entrypoint.sh"]
