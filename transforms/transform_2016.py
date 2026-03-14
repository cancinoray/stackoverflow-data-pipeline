import pandas as pd
import numpy as np


def transform_2016(df):
    df = df[["country", "age_range", "gender", "occupation", "experience_range",
             "salary_range", "tech_do", "tech_want", "job_satisfaction",
             "desktop_os", "education"]].copy()

    df = df.rename(columns={
        "age_range": "age",
        "gender": "sex",
        "experience_range": "experience_years",
        "salary_range": "annual_compensation",
        "tech_do": "prog_language_proficient_in",
        "tech_want": "prog_language_desired",
        "desktop_os": "os_used",
    })

    df["year"] = "2016"
    df["tech_own"] = None

    reordered = ["year", "country", "sex", "age", "education", "occupation",
                 "experience_years", "annual_compensation", "job_satisfaction",
                 "tech_own", "os_used", "prog_language_proficient_in", "prog_language_desired"]
    df = df[reordered].copy()

    df["year"] = pd.to_numeric(df["year"], errors="coerce").astype("Int64")

    exp_map = {
        "11+ years": "11+", "2 - 5 years": "2-5", "6 - 10 years": "6-10",
        "1 - 2 years": "<2", "Less than 1 year": "<2"
    }
    df["experience_years"] = df["experience_years"].map(exp_map)

    comp = df["annual_compensation"].astype(str)
    df["annual_compensation_usd"] = np.select(
        [comp == "Unemployed", comp == "Rather not say",
         comp == "Less than $10,000", comp == "More than $200,000"],
        ["0", None, "<10,000", ">200,000"],
        default=comp.str.replace("$", "", regex=False)
    )
    df = df.drop(columns=["annual_compensation"])

    print(df.head())
    return df
