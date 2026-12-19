FROM apache/airflow:2.10.3-python3.12

USER airflow

COPY airflow/requirements.txt /tmp/requirements.txt

# Isola o dbt-duckdb em um virtualenv dedicado (/opt/airflow/dbt_venv) para evitar
# conflitos de protobuf/jinja2 com o runtime do Airflow 2.10 e remove symlinks órfãos.
RUN pip install --no-cache-dir duckdb==1.1.3 boto3==1.35.76 && \
    python -m venv /opt/airflow/dbt_venv && \
    /opt/airflow/dbt_venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt && \
    find /opt/airflow/dbt_venv -xtype l -delete

USER root
RUN mkdir -p /opt/airflow/lakehouse_data && chown -R airflow:root /opt/airflow/lakehouse_data
USER airflow

COPY --chown=airflow:root airflow/bootstrap.py /opt/airflow/bootstrap.py

EXPOSE 8080

ENTRYPOINT []
CMD ["python", "/opt/airflow/bootstrap.py"]
