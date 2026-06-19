from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import datetime, timedelta

# Database constants
DB_SCHEMA = "IRONHACK_FP_PHASE4.PUBLIC"

default_args = {
    "owner": "Miguel",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="nba_snowflake_etl",
    default_args=default_args,
    schedule="@weekly",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["snowflake", "nba", "etl"],
) as dag:

    # Task 1: Upload CSV to Snowflake stage
    def upload_to_stage():
        hook = SnowflakeHook(snowflake_conn_id="snowflake_default")

        hook.run(
            """
            PUT file:///opt/airflow/data/raw/nba.csv
            @my_stage
            AUTO_COMPRESS=TRUE
            OVERWRITE=TRUE;
            """
        )

    task_upload = PythonOperator(
        task_id="upload_csv",
        python_callable=upload_to_stage,
    )

    # Task 2: Create raw table and load CSV
    create_and_load_sql = f"""
    CREATE OR REPLACE TABLE {DB_SCHEMA}.NBA_RAW (
        Name STRING,
        Team STRING,
        Number STRING,
        Position STRING,
        Age INTEGER,
        Height STRING,
        Weight INTEGER,
        College STRING,
        Salary FLOAT
    );

    COPY INTO {DB_SCHEMA}.NBA_RAW
    FROM @my_stage
    FILE_FORMAT = (
        TYPE = CSV
        SKIP_HEADER = 1
        FIELD_OPTIONALLY_ENCLOSED_BY = '"'
    );
    """

    task_load = SQLExecuteQueryOperator(
        task_id="create_and_load_raw",
        conn_id="snowflake_default",
        sql=create_and_load_sql,
    )

    # Task 3: Transform data
    transform_sql = f"""
    CREATE OR REPLACE TABLE {DB_SCHEMA}.NBA_TRANSFORMED AS
    SELECT
        Name,
        Team,
        Position,
        Age,
        COALESCE(Salary, 0) AS Salary,
        CASE
            WHEN Age < 25 THEN 'Young'
            ELSE 'Veteran'
        END AS Experience_Group
    FROM {DB_SCHEMA}.NBA_RAW;
    """

    task_transform = SQLExecuteQueryOperator(
        task_id="transform_data",
        conn_id="snowflake_default",
        sql=transform_sql,
    )

    # Task 4: Row count report
    task_report = SQLExecuteQueryOperator(
        task_id="row_count_report",
        conn_id="snowflake_default",
        sql=f"""
        SELECT COUNT(*) AS total_rows
        FROM {DB_SCHEMA}.NBA_TRANSFORMED;
        """,
    )

    # Task dependencies
    task_upload >> task_load >> task_transform >> task_report