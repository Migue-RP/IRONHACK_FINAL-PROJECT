TO SEE UI OF DBT
docker exec -it workspace-sleek-airflow-1 bash
cd /opt/airflow/pipeline/dbt/customer_churn_dbt
dbt docs serve --profiles-dir /opt/airflow/pipeline/dbt --port 8081