import os
import re
import zipfile
import shutil

LOCAL_RAW_DIR = "/usr/local/airflow/survey_outputs/raw"
LOCAL_CLEANED_DIR = "/usr/local/airflow/survey_outputs/cleaned_csv"


def extract_csvs_locally():
    os.makedirs(LOCAL_CLEANED_DIR, exist_ok=True)

    for filename in os.listdir(LOCAL_RAW_DIR):
        if not filename.endswith(".zip"):
            continue

        zip_path = os.path.join(LOCAL_RAW_DIR, filename)
        print(f"Processing: {filename}")

        match = re.search(r'(20\d{2})', filename)
        year = match.group(1) if match else "unknown"

        with zipfile.ZipFile(zip_path, 'r') as zip_ref:
            csv_files = [f for f in zip_ref.namelist() if f.endswith(".csv")]
            if not csv_files:
                print(f"No CSV found in {filename}")
                continue

            largest_csv = max(csv_files, key=lambda f: zip_ref.getinfo(f).file_size)
            destination = os.path.join(LOCAL_CLEANED_DIR, f"{year}-survey.csv")

            with zip_ref.open(largest_csv) as src, open(destination, "wb") as dst:
                shutil.copyfileobj(src, dst)

            print(f"Extracted to {destination}")
