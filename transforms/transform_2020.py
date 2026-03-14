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


def transform_2020(df):
    df = df[["Country", "EdLevel", "DevType", "YearsCode", "JobSat", "ConvertedComp",
             "LanguageWorkedWith", "LanguageDesireNextYear", "OpSys", "Age", "Gender"]].copy()

    df["DevType"] = df["DevType"].astype(str).str.split(";").str[0]

    df = df.rename(columns={
        "Country": "country",
        "Age": "age",
        "Gender": "sex",
        "DevType": "occupation",
        "YearsCode": "experience_years",
        "ConvertedComp": "annual_compensation",
        "LanguageWorkedWith": "prog_language_proficient_in",
        "LanguageDesireNextYear": "prog_language_desired",
        "JobSat": "job_satisfaction",
        "OpSys": "os_used",
        "EdLevel": "education",
    })

    df["year"] = "2020"
    df["tech_own"] = None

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

    age = pd.to_numeric(df["age"], errors="coerce")
    df["age"] = np.select(
        [age.isna(), age < 20, (age >= 20) & (age <= 24), (age >= 25) & (age <= 29),
         (age >= 30) & (age <= 34), (age >= 35) & (age <= 39), (age >= 40) & (age <= 50),
         (age >= 51) & (age <= 60)],
        ["null", "< 20", "20-24", "25-29", "30-34", "35-39", "40-50", "51-60"],
        default=">60"
    )

    df["sex"] = np.select(
        [df["sex"] == "Man", df["sex"] == "Woman"],
        ["Male", "Female"],
        default=None
    )

    df["annual_compensation_usd"] = _comp_bucket(df["annual_compensation"])
    df = df.drop(columns=["annual_compensation"])

    df["os_used"] = np.select(
        [df["os_used"] == "Windows", df["os_used"] == "Linux-based",
         df["os_used"] == "MacOS", df["os_used"] == "NA"],
        ["Windows", "Linux", "Mac OS", None],
        default="Others"
    )

    print(df.head())
    return df
