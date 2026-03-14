import pandas as pd
import numpy as np


def _comp_bucket(series):
    s = pd.to_numeric(series, errors="coerce")
    conditions = [
        s.isna(),
        s == 0,
        s < 10000,
        (s >= 10000) & (s < 20000),
        (s >= 20000) & (s < 30000),
        (s >= 30000) & (s < 40000),
        (s >= 40000) & (s < 50000),
        (s >= 50000) & (s < 60000),
        (s >= 60000) & (s < 70000),
        (s >= 70000) & (s < 80000),
        (s >= 80000) & (s < 90000),
        (s >= 90000) & (s < 100000),
        (s >= 100000) & (s < 110000),
        (s >= 110000) & (s < 120000),
        (s >= 120000) & (s < 130000),
        (s >= 130000) & (s < 140000),
        (s >= 140000) & (s < 150000),
        (s >= 150000) & (s < 160000),
        (s >= 160000) & (s < 170000),
        s > 200000,
    ]
    choices = [
        None, "0", "<10,000", "10,000 - 20,000", "20,000 - 30,000", "30,000 - 40,000",
        "40,000 - 50,000", "50,000 - 60,000", "60,000 - 70,000", "70,000 - 80,000",
        "80,000 - 90,000", "90,000 - 100,000", "100,000 - 110,000", "110,000 - 120,000",
        "120,000 - 130,000", "130,000 - 140,000", "140,000 - 150,000", "150,000 - 160,000",
        "160,000 - 170,000", ">200,000",
    ]
    return np.select(conditions, choices, default=None)


def transform_2024(df):
    df = df[["Country", "EdLevel", "DevType", "YearsCode", "ConvertedCompYearly",
             "LanguageHaveWorkedWith", "LanguageWantToWorkWith",
             "OpSysProfessional use", "Age", "JobSat"]].copy()

    df = df.rename(columns={
        "Country": "country",
        "Age": "age",
        "DevType": "occupation",
        "YearsCode": "experience_years",
        "ConvertedCompYearly": "annual_compensation",
        "LanguageHaveWorkedWith": "prog_language_proficient_in",
        "LanguageWantToWorkWith": "prog_language_desired",
        "OpSysProfessional use": "os_used",
        "JobSat": "job_satisfaction",
        "EdLevel": "education",
    })

    df["year"] = "2024"
    df["tech_own"] = None
    df["sex"] = None

    reordered = ["year", "country", "sex", "age", "education", "occupation",
                 "experience_years", "annual_compensation", "job_satisfaction",
                 "tech_own", "os_used", "prog_language_proficient_in", "prog_language_desired"]
    df = df[reordered].copy()

    df["year"] = pd.to_numeric(df["year"], errors="coerce").astype("Int64")

    exp = pd.to_numeric(df["experience_years"], errors="coerce")
    df["experience_years"] = np.select(
        [exp < 2, (exp >= 2) & (exp <= 5), (exp >= 6) & (exp <= 10), exp > 10],
        ["<2", "2-5", "6-10", "11+"],
        default=None
    )

    age_map = {
        "Under 18 years old": "<18", "25-34 years old": "25-34", "35-44 years old": "35-44",
        "18-24 years old": "18-24", "45-54 years old": "45-54", "55-64 years old": "55-64",
        "65 years or older": ">65"
    }
    df["age"] = df["age"].map(age_map)

    df["annual_compensation_usd"] = _comp_bucket(df["annual_compensation"])
    df = df.drop(columns=["annual_compensation"])
    print(df.groupby("annual_compensation_usd", dropna=False).size())

    df["os_used"] = np.select(
        [df["os_used"].isna(),
         df["os_used"].str.startswith("Windows", na=False),
         df["os_used"].str.startswith("Linux", na=False),
         df["os_used"].str.startswith("Ubuntu", na=False),
         df["os_used"].str.startswith("Arch", na=False),
         df["os_used"].str.startswith("macOS", na=False),
         df["os_used"].str.startswith("MacOS", na=False),
         df["os_used"].str.startswith("iOs", na=False)],
        [None, "Windows", "Linux", "Linux", "Linux", "Mac OS", "Mac OS", "Mac OS"],
        default=None
    )

    print(df.head())
    return df
