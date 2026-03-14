import pandas as pd
import numpy as np


def transform_2015(df):
    tech_cols = ["Select all that apply8", "_c9", "_c48"]
    lang_cols = [
        "_c10", "_c11", "_c12", "_c13", "_c14", "_c15", "_c16", "_c17", "_c18", "_c19",
        "_c20", "_c21", "_c22", "_c23", "_c24", "_c25", "_c26", "_c27", "_c28", "_c29",
        "_c30", "_c31", "_c32", "_c33", "_c34", "_c35", "_c36", "_c37", "_c38", "_c39",
        "_c40", "_c41", "_c42", "_c43", "_c44", "_c45", "_c46", "_c47", "_c49", "_c50"
    ]
    desired_cols = [
        "_c53", "_c54", "_c55", "_c56", "_c57", "_c58", "_c59", "_c60", "_c61", "_c62",
        "_c63", "_c64", "_c65", "_c66", "_c67", "_c68", "_c69", "_c70", "_c71", "_c72",
        "_c73", "_c74", "_c75", "_c76", "_c77", "_c78", "_c79", "_c80", "_c81", "_c82",
        "_c83", "_c84", "_c85", "_c86", "_c87", "_c88", "_c89", "_c90", "_c92", "_c93",
    ]
    edu_cols = [
        "Select all that apply94", "_c95", "_c96", "_c97", "_c98", "_c99",
        "_c100", "_c101", "_c102", "_c103", "_c104",
    ]

    df["tech_own"] = df[tech_cols].apply(
        lambda r: ", ".join(v for v in r.dropna().astype(str) if v.strip()), axis=1
    )
    df["prog_language_proficient_in"] = df[lang_cols].apply(
        lambda r: ", ".join(v for v in r.dropna().astype(str) if v.strip()), axis=1
    )
    df["prog_language_desired"] = df[desired_cols].apply(
        lambda r: ", ".join(v for v in r.dropna().astype(str) if v.strip()), axis=1
    )
    df["education"] = df[edu_cols].apply(
        lambda r: ", ".join(v for v in r.dropna().astype(str) if v.strip()), axis=1
    )

    df = df.rename(columns={
        "_c0": "country", "_c1": "age", "_c2": "sex", "_c4": "experience_years",
        "_c5": "occupation", "_c6": "os_used", "_c105": "annual_compensation",
        "_c109": "job_satisfaction",
    })

    df = df[["country", "age", "sex", "experience_years", "occupation", "os_used",
             "annual_compensation", "job_satisfaction", "education", "tech_own",
             "prog_language_proficient_in", "prog_language_desired"]].copy()

    # Drop duplicate header row
    df = df.iloc[1:].reset_index(drop=True)

    df["year"] = "2015"

    reordered = ["year", "country", "sex", "age", "education", "occupation",
                 "experience_years", "annual_compensation", "job_satisfaction",
                 "tech_own", "os_used", "prog_language_proficient_in", "prog_language_desired"]
    df = df[reordered].copy()

    exp_map = {
        "11+ years": "11+", "2 - 5 years": "2-5", "6 - 10 years": "6-10",
        "1 - 2 years": "<2", "Less than 1 year": "<2"
    }
    df["experience_years"] = df["experience_years"].map(exp_map)

    comp = df["annual_compensation"].astype(str)
    df["annual_compensation_usd"] = np.select(
        [comp == "Unemployed", comp == "Rather not say",
         comp == "More than $160,000", comp == "Less than $20,000"],
        ["0", None, ">160,000", "<20,000"],
        default=comp.str.replace("$", "", regex=False)
    )
    df = df.drop(columns=["annual_compensation"])

    print(df.head())
    return df
