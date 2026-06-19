from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.providers.smtp.operators.smtp import EmailOperator
from airflow.operators.python import BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule
from datetime import datetime, timedelta

def notify_failure(context):
    subject = f"Airflow Task Failed: {context['task_instance'].task_id}"
    html_content = f"""
    <h3>Task Failed! ❌</h3>
    <p>DAG: {context['task_instance'].dag_id}</p>
    <p>Task: {context['task_instance'].task_id}</p>
    <p>Execution Date: {context['execution_date']}</p>
    <p>Check the Airflow logs for details.</p>
    """
    email_op = EmailOperator(
        task_id="failure_email",
        to="crackrojo89@gmail.com",
        subject=subject,
        html_content=html_content,
    )
    email_op.execute(context)

def choose_load():
    # Monday=0 ... Sunday=6
    today = datetime.today().weekday()
    if today >= 5:  # Saturday or Sunday
        return "full_load"
    else:
        return "incremental_load"

default_args = {
    "owner": "Miguel",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email": "crackrojo89@gmail.com",
    "email_on_failure": True,
    "email_on_retry": False,
    "on_failure_callback": notify_failure,
}

with DAG(
    dag_id="dbt_branch_customer_churn_pipeline",
    default_args=default_args,
    description="Orchestrates dbt churn pipeline",
    schedule="@daily",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["dbt", "snowflake", "churn"],
) as dag:

    dbt_deps = BashOperator(
        task_id="dbt_deps",
        bash_command="""
            export PYTHONPATH=/opt/airflow/pipeline/dbt/customer_churn_dbt && 
            cd /opt/airflow/pipeline/dbt/customer_churn_dbt && 
            dbt deps --profiles-dir /opt/airflow/pipeline/dbt
        """
    )

    branch_task = BranchPythonOperator(
        task_id="branch_load_type",
        python_callable=choose_load,
    )


    full_load = BashOperator(
        task_id="full_load",
        bash_command=f"""
        export PYTHONPATH=/opt/airflow/pipeline/dbt/customer_churn_dbt &&
        cd /opt/airflow/pipeline/dbt/customer_churn_dbt &&
        dbt run --full-refresh --profiles-dir /opt/airflow/pipeline/dbt
        """
    )

    incremental_load = BashOperator(
        task_id="incremental_load",
        bash_command=f"""
        export PYTHONPATH=/opt/airflow/pipeline/dbt/customer_churn_dbt &&
        cd /opt/airflow/pipeline/dbt/customer_churn_dbt &&
        dbt run --profiles-dir /opt/airflow/pipeline/dbt
        """
    )

    merge_branches = EmptyOperator(
        task_id="merge_branches",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    dbt_test = BashOperator(
        task_id="dbt_test",
        bash_command="""
            export PYTHONPATH=/opt/airflow/pipeline/dbt/customer_churn_dbt && 
            cd /opt/airflow/pipeline/dbt/customer_churn_dbt && 
            dbt test --profiles-dir /opt/airflow/pipeline/dbt
        """
    )

    dbt_docs = BashOperator(
        task_id="dbt_docs_generate",
        bash_command="""
            export PYTHONPATH=/opt/airflow/pipeline/dbt/customer_churn_dbt && 
            cd /opt/airflow/pipeline/dbt/customer_churn_dbt && 
            dbt docs generate --profiles-dir /opt/airflow/pipeline/dbt
        """
    )

    success_email = EmailOperator(
        task_id="success_email",
        to="crackrojo89@gmail.com",
        subject="dbt pipeline SUCCESS - Customer Churn",
        html_content="""
            <h3>dbt Pipeline Completed Successfully ✅</h3>
            <p>All steps finished without errors.</p>
        """,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    # Dependencies
    dbt_deps >> branch_task
    branch_task >> [full_load, incremental_load] >> merge_branches
    merge_branches >> dbt_test >> dbt_docs >> success_email
