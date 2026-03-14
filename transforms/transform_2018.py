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


def transform_2018(df):
    df = df[["Country", "FormalEducation", "DevType", "YearsCoding", "JobSatisfaction",
             "ConvertedSalary", "LanguageWorkedWith", "LanguageDesireNextYear",
             "OperatingSystem", "Gender", "Age"]].copy()

    df["DevType"] = df["DevType"].astype(str).str.split(";").str[0]

    df = df.rename(columns={
        "Country": "country",
        "Age": "age",
        "Gender": "sex",
        "DevType": "occupation",
        "YearsCoding": "experience_years",
        "ConvertedSalary": "annual_compensation",
        "LanguageWorkedWith": "prog_language_proficient_in",
        "LanguageDesireNextYear": "prog_language_desired",
        "JobSatisfaction": "job_satisfaction",
        "OperatingSystem": "os_used",
        "FormalEducation": "education",
    })

    df["year"] = "2018"
    df["tech_own"] = None

    reordered = ["year", "country", "sex", "age", "education", "occupation",
                 "experience_years", "annual_compensation", "job_satisfaction",
                 "tech_own", "os_used", "prog_language_proficient_in", "prog_language_desired"]
    df = df[reordered].copy()

    df["year"] = pd.to_numeric(df["year"], errors="coerce").astype("Int64")

    exp_map_in = ["0-2 years"]
    exp_map_2_5 = ["3-5 years"]
    exp_map_6_10 = ["6-8 years", "9-11 years"]
    exp_map_11 = ["12-14 years", "15-17 years", "18-20 years", "21-23 years",
                  "24-26 years", "27-29 years", "30 or more years"]
    df["experience_years"] = np.select(
        [df["experience_years"].isin(exp_map_in),
         df["experience_years"].isin(exp_map_2_5),
         df["experience_years"].isin(exp_map_6_10),
         df["experience_years"].isin(exp_map_11)],
        ["<2", "2-5", "6-10", "11+"],
        default=None
    )

    df["annual_compensation_usd"] = _comp_bucket(df["annual_compensation"])
    df = df.drop(columns=["annual_compensation"])
    print(df.groupby("annual_compensation_usd", dropna=False).size())

    age_map = {
        "55 - 64 years old": "55-64", "45 - 54 years old": "45-54",
        "18 - 24 years old": "18-24", "35 - 44 years old": "35-44",
        "25 - 34 years old": "25-34", "65 years or older": ">65",
        "Under 18 years old": "<18"
    }
    df["age"] = df["age"].map(age_map)

    df["os_used"] = np.select(
        [df["os_used"] == "Windows", df["os_used"] == "Linux-based",
         df["os_used"] == "MacOS", df["os_used"] == "NA"],
        ["Windows", "Linux", "Mac OS", None],
        default=None
    )

    sex = df["sex"].astype(str).str.lower()
    df["sex"] = np.select(
        [df["sex"].isna(),
         sex.isin(["prefer not to disclose", "i prefer not to answer", "i don't know/not sure"]),
         sex.str.contains(r"degree|high schoocollege|primary|no education", regex=True, na=False),
         sex == "male",
         sex == "female",
         sex.str.contains("non-binary", na=False),
         sex.str.contains("genderqueer", na=False),
         sex.str.contains("gender non-conforming", na=False),
         sex.str.contains("transgender", na=False),
         sex.str.contains("other", na=False),
         df["sex"].astype(str).str.contains(";", na=False)],
        ["Unknown", "Unknown", "Unknown", "Male", "Female", "Non-binary",
         "Non-binary", "Non-binary", "Transgender", "Other", "Multiple"],
        default="Other"
    )

    print(df.head())
    return df
