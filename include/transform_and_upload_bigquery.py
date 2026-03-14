import os
import pandas as pd
from google.cloud import bigquery

from transforms.transform_2011 import transform_2011
from transforms.transform_2012 import transform_2012
from transforms.transform_2013 import transform_2013
from transforms.transform_2014 import transform_2014
from transforms.transform_2015 import transform_2015
from transforms.transform_2016 import transform_2016
from transforms.transform_2017 import transform_2017
from transforms.transform_2018 import transform_2018
from transforms.transform_2019 import transform_2019
from transforms.transform_2020 import transform_2020
from transforms.transform_2021 import transform_2021
from transforms.transform_2022 import transform_2022
from transforms.transform_2023 import transform_2023
from transforms.transform_2024 import transform_2024

LOCAL_CLEANED_DIR = "/usr/local/airflow/survey_outputs/cleaned_csv"


def apply_transformation(df, year):
    transform_functions = {
        2011: transform_2011,
        2012: transform_2012,
        2013: transform_2013,
        2014: transform_2014,
        2015: transform_2015,
        2016: transform_2016,
        2017: transform_2017,
        2018: transform_2018,
        2019: transform_2019,
        2020: transform_2020,
        2021: transform_2021,
        2022: transform_2022,
        2023: transform_2023,
        2024: transform_2024,
    }

    transform_func = transform_functions.get(year)
    if transform_func:
        return transform_func(df)
    else:
        raise ValueError(f"No transformation defined for year {year}")


def transform_and_upload_to_bigquery(start_year=2011, end_year=2024):
    bq_project = os.getenv("GCP_PROJECT", "stackoverflow-survey-456106")
    bq_dataset = os.getenv("GCP_BGQUERY", "stackoverflow_survey_dataset")

    bq_client = bigquery.Client(project=bq_project)

    for year in range(start_year, end_year + 1):
        csv_path = os.path.join(LOCAL_CLEANED_DIR, f"{year}-survey.csv")

        if not os.path.exists(csv_path):
            print(f"File not found for year {year}: {csv_path}, skipping.")
            continue

        try:
            df = pd.read_csv(csv_path, encoding='latin1', low_memory=False)
            print(f"Loaded {year} CSV: {len(df)} rows")

            cleaned_df = apply_transformation(df, year)
            print(f"Transformed {year}: {len(cleaned_df)} rows")

            table_id = f"{bq_project}.{bq_dataset}.{year}_survey"
            job_config = bigquery.LoadJobConfig(
                write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
                autodetect=True,
            )

            job = bq_client.load_table_from_dataframe(
                cleaned_df, table_id, job_config=job_config
            )
            job.result()
            print(f"Uploaded to BigQuery: {table_id}")

        except Exception as e:
            print(f"Error processing year {year}: {e}")
