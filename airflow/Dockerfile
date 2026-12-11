FROM apache/airflow:3.3.2
RUN pip install --no-cache-dir apache-airflow-providers-databricks==7.24.0
RUN python -m venv /home/airflow/dbt-venv && /home/airflow/dbt-venv/bin/pip install --no-cache-dir dbt-core==1.12.7 dbt-databricks==1.13.1 