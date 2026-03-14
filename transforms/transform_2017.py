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


def transform_2017(df):
    df = df[["Country", "YearsProgram", "DeveloperType", "JobSatisfaction",
             "FormalEducation", "WantWorkLanguage", "HaveWorkedFramework",
             "Overpaid", "StackOverflowFoundAnswer", "ExpectedSalary",
             "HighestEducationParents"]].copy()

    df["DeveloperType"] = df["DeveloperType"].astype(str).str.split(";").str[0]

    expected_salary = pd.to_numeric(df["ExpectedSalary"], errors="coerce")
    df["ExpectedSalary"] = np.where(df["Overpaid"] == "U.S. dollars ($)", expected_salary, np.nan)

    df["annual_compensation_usd"] = _comp_bucket(df["ExpectedSalary"])
    df = df.drop(columns=["ExpectedSalary", "Overpaid"])

    df = df.rename(columns={
        "Country": "country",
        "HighestEducationParents": "sex",
        "DeveloperType": "occupation",
        "YearsProgram": "experience_years",
        "WantWorkLanguage": "prog_language_proficient_in",
        "HaveWorkedFramework": "prog_language_desired",
        "JobSatisfaction": "job_satisfaction",
        "StackOverflowFoundAnswer": "tech_own",
        "FormalEducation": "education",
    })

    df["year"] = "2017"
    df["os_used"] = None
    df["age"] = None

    reordered = ["year", "country", "sex", "age", "education", "occupation",
                 "experience_years", "annual_compensation_usd", "job_satisfaction",
                 "tech_own", "os_used", "prog_language_proficient_in", "prog_language_desired"]
    df = df[reordered].copy()

    df["year"] = pd.to_numeric(df["year"], errors="coerce").astype("Int64")

    exp_in = ["Less than a year", "1 to 2 years", "2 to 3 years"]
    exp_2_5 = ["3 to 4 years", "4 to 5 years", "5 to 6 years"]
    exp_6_10 = ["6 to 7 years", "7 to 8 years", "8 to 9 years", "9 to 10 years"]
    exp_11 = ["10 to 11 years", "12 to 13 years", "13 to 14 years", "14 to 15 years",
              "15 to 16 years", "17 to 18 years", "18 to 19 years", "19 to 20 years",
              "20 or more years"]
    df["experience_years"] = np.select(
        [df["experience_years"].isin(exp_in),
         df["experience_years"].isin(exp_2_5),
         df["experience_years"].isin(exp_6_10),
         df["experience_years"].isin(exp_11)],
        ["<2", "2-5", "6-10", "11+"],
        default="NA"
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
