import pandas as pd
import numpy as np


def transform_2012(df):
    lang_cols = [
        "Which languages are you proficient in?",
        "_c23", "_c24", "_c25", "_c26", "_c27", "_c28", "_c29", "_c30",
        "_c31", "_c32", "_c33", "_c34", "_c35", "_c36",
    ]
    tech_cols = [
        "Which technology products do you own? (You can choose more than one)",
        "_c45", "_c46", "_c47", "_c48", "_c49", "_c50", "_c51", "_c52",
        "_c53", "_c54", "_c55", "_c56", "_c57", "_c58", "_c59", "_c60",
        "_c61", "_c62", "_c63"
    ]

    df["prog_language_proficient_in"] = df[lang_cols].apply(
        lambda r: ", ".join(v for v in r.dropna().astype(str) if v.strip()), axis=1
    )
    df["tech_own"] = df[tech_cols].apply(
        lambda r: ", ".join(v for v in r.dropna().astype(str) if v.strip()), axis=1
    )

    df = df.rename(columns={
        "What Country or Region do you live in?": "country",
        "How old are you?": "age",
        "How many years of IT/Programming experience do you have?": "experience_years",
        "Which of the following best describes your occupation?": "occupation",
        "Which desktop operating system do you use the most?": "os_used",
        "What best describes your career / job satisfaction? ": "job_satisfaction",
        "Including bonus, what is your annual compensation in USD?": "annual_compensation",
    })

    df = df[["country", "age", "experience_years", "occupation", "os_used",
             "job_satisfaction", "annual_compensation", "prog_language_proficient_in", "tech_own"]].copy()

    # Drop duplicate header row
    df = df.iloc[1:].reset_index(drop=True)

    df["year"] = "2012"
    df["sex"] = None
    df["education"] = None
    df["prog_language_desired"] = None

    reordered = ["year", "country", "sex", "age", "education", "occupation",
                 "experience_years", "annual_compensation", "job_satisfaction",
                 "tech_own", "os_used", "prog_language_proficient_in", "prog_language_desired"]
    df = df[reordered].copy()

    df["year"] = pd.to_numeric(df["year"], errors="coerce").astype("Int64")

    exp_map = {"11": "11+", "40944": "6-10", "41070": "2-5", "<2": "<2"}
    df["experience_years"] = df["experience_years"].map(exp_map)

    comp = df["annual_compensation"].astype(str)
    df["annual_compensation_usd"] = np.select(
        [comp == "Student / Unemployed", comp == "Rather not say"],
        ["0", None],
        default=comp.str.replace("$", "", regex=False)
    )
    df = df.drop(columns=["annual_compensation"])

    df["os_used"] = np.select(
        [df["os_used"].isna(),
         df["os_used"].str.startswith("Windows", na=False),
         df["os_used"].str.fullmatch("Linux", na=False),
         df["os_used"].str.startswith("Mac OS", na=False)],
        [None, "Windows", "Linux", "Mac OS"],
        default=None
    )

    print(df.head())
    return df
