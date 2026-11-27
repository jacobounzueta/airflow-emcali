FROM apache/airflow:3.3.2

# Dependencias del ETL EMCALI (extracción HTML -> Markdown y carga a PostgreSQL)
COPY requirements-airflow.txt /requirements-airflow.txt
RUN pip install --no-cache-dir -r /requirements-airflow.txt
