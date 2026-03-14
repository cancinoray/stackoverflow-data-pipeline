import os
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator

from cosmos import DbtTaskGroup, ProjectConfig, ProfileConfig, ExecutionConfig
from cosmos.profiles import GoogleCloudServiceAccountFileProfileMapping

from include.scraper import scrape_and_upload
from include.local_extract import extract_csvs_locally
from include.transform_and_upload_bigquery import transform_and_upload_to_bigquery

# Path to the service account file
SERVICE_ACCOUNT_PATH = "/usr/local/airflow/gcloud/application_default_credentials.json"

profile_config = ProfileConfig(
    profile_name="default",
    target_name="dev",
    profile_mapping=GoogleCloudServiceAccountFileProfileMapping(
        conn_id="bigquery_conn",
        profile_args={
            "project": "stackoverflow-survey-456106",
            "dataset": "stackoverflow_survey_dataset",
            "location": "US",
            "keyfile": SERVICE_ACCOUNT_PATH,
        },
    ),
)

with DAG(
    dag_id="stackoverflow_end_to_end_dag",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@once",
    catchup=False,
    tags=["python", "scraper", "dbt", "stackoverflow"],
) as dag:

    # Task 1: Scrape and download survey ZIPs to local storage
    t1 = PythonOperator(
        task_id="scrape_and_download_locally",
        python_callable=scrape_and_upload,
    )

    # Task 2: Extract CSVs from local ZIP files
    t2 = PythonOperator(
        task_id="local_extract_csvs",
        python_callable=extract_csvs_locally,
    )

    # Task 3: Transform with pandas and upload cleaned data to BigQuery
    t3 = PythonOperator(
        task_id="transform_and_upload_to_bigquery",
        python_callable=transform_and_upload_to_bigquery,
    )

    # Task 4: dbt transformations
    dbt_taskgroup = DbtTaskGroup(
        group_id="dbt_transformation",
        project_config=ProjectConfig("/usr/local/airflow/dbt_pipeline"),
        operator_args={"install_deps": True},
        profile_config=profile_config,
        execution_config=ExecutionConfig(
            dbt_executable_path=f"{os.environ['AIRFLOW_HOME']}/dbt_venv/bin/dbt"
        ),
    )

    # Set dependencies
    t1 >> t2 >> t3 >> dbt_taskgroup
