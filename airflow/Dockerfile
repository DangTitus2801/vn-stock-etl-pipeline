FROM apache/airflow:3.4.0-python3.12

COPY --from=ghcr.io/astral-sh/uv:0.11.13 /uv /uvx /bin/

USER root

RUN mkdir -p /opt/venvs /opt/dbt_packages /opt/build /opt/dbt_bootstrap \
    && chown -R airflow:0 /opt/venvs /opt/dbt_packages /opt/build /opt/dbt_bootstrap

WORKDIR /opt/build
COPY --chown=airflow:0 pyproject.toml uv.lock LICENSE README.md ./
COPY --chown=airflow:0 dbt_vn_stock/dbt_project.yml dbt_vn_stock/packages.yml dbt_vn_stock/package-lock.yml dbt_vn_stock/profiles.yml /opt/dbt_bootstrap/

USER airflow

RUN uv venv /opt/venvs/etl --python /usr/python/bin/python \
    && UV_PROJECT_ENVIRONMENT=/opt/venvs/etl uv sync --frozen --no-dev --no-install-project \
    && uv venv /opt/venvs/dbt --python /usr/python/bin/python \
    && uv pip install --python /opt/venvs/dbt/bin/python "dbt-core==1.12.8" "dbt-postgres==1.11.0" \
    && DBT_LOG_PATH=/tmp/dbt_build_logs DBT_SEND_ANONYMOUS_USAGE_STATS=false \
       /opt/venvs/dbt/bin/dbt deps --project-dir /opt/dbt_bootstrap --profiles-dir /opt/dbt_bootstrap \
    && mv /opt/dbt_bootstrap/dbt_packages/* /opt/dbt_packages/ \
    && rm -rf /tmp/dbt_build_logs /home/airflow/.cache/uv

USER root
RUN rm -rf /opt/build /opt/dbt_bootstrap
USER airflow

WORKDIR /opt/airflow

ENV PYTHONDONTWRITEBYTECODE=1 \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false \
    DBT_BIN=/opt/venvs/dbt/bin/dbt \
    DBT_PACKAGES_DIR=/opt/dbt_packages \
    PYTHONPATH=/opt/project/src
