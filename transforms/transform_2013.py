import pandas as pd
import numpy as np


def transform_2013(df):
    lang_cols = [
        "Which of the following languages or technologies have you used significantly in the past year?",
        "_c57", "_c58", "_c59", "_c60", "_c61", "_c62", "_c63", "_c64",
        "_c65", "_c66", "_c67", "_c68", "_c69"
    ]
    excited_cols = [
        "Which technologies are you excited about?",
        "_c71", "_c72", "_c73", "_c74", "_c75", "_c76", "_c77", "_c78", "_c79", "_c80",
    ]
    tech_cols = [
        "Including bonus, what is your annual compensation in USD?",
        "Which technology products do you own? (You can choose more than one)",
        "_c103", "_c104", "_c105", "_c106", "_c107", "_c108", "_c109",
        "_c110", "_c111", "_c112", "_c113", "_c114",
    ]

    df["prog_language_proficient_in"] = df[lang_cols].apply(
        lambda r: ", ".join(v for v in r.dropna().astype(str) if v.strip()), axis=1
    )
    df["prog_language_desired"] = df[excited_cols].apply(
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
        "Have you changed jobs in the last 12 months?": "job_satisfaction",
        "What best describes your career / job satisfaction?": "annual_compensation",
    })

    df = df[["country", "age", "experience_years", "occupation", "os_used",
             "job_satisfaction", "annual_compensation", "prog_language_proficient_in",
             "tech_own", "prog_language_desired"]].copy()

    # Drop duplicate header row
    df = df.iloc[1:].reset_index(drop=True)

    df["year"] = "2013"
    df["sex"] = None
    df["education"] = None

    reordered = ["year", "country", "sex", "age", "education", "occupation",
                 "experience_years", "annual_compensation", "job_satisfaction",
                 "tech_own", "os_used", "prog_language_proficient_in", "prog_language_desired"]
    df = df[reordered].copy()

    df["year"] = pd.to_numeric(df["year"], errors="coerce").astype("Int64")

    exp_map = {"11": "11+", "2/5/2013": "2-5", "6/10/2013": "6-10", "<2": "<2"}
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
