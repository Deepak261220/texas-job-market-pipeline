"""Texas job market pipeline - local runner.

Reads the synthetic sample postings CSV, cleans it (Silver logic),
extracts skills, computes Gold KPIs, prints them, and writes CSV
outputs to output/. Pure Python + pandas, no Azure needed locally.
The Databricks notebooks under notebooks/ implement the same logic
in PySpark against ADLS Gen2 (abfss) for the cloud version.
"""
from pathlib import Path
import json

import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
INPUT = ROOT / "data" / "sample" / "texas_job_postings.csv"
OUTPUT = ROOT / "output"

ROLE_RULES = [
    ("Data Analyst", "Data Analyst"),
    ("Data Engineer", "Data Engineer"),
    ("Data Scientist", "Data Scientist"),
]


def role_family(title: str) -> str:
    for needle, family in ROLE_RULES:
        if needle.lower() in str(title).lower():
            return family
    return "Other"


def clean(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df.columns = [c.strip().lower() for c in df.columns]
    for col in ["job_id", "title", "industry", "location",
                "experience_years", "skills"]:
        df[col] = df[col].astype(str).str.strip()
    df = df.drop_duplicates(subset=["job_id"])
    df["posted_date"] = pd.to_datetime(df["posted_date"], errors="coerce")
    df["salary_min"] = pd.to_numeric(df["salary_min"], errors="coerce")
    df["salary_max"] = pd.to_numeric(df["salary_max"], errors="coerce")
    # Drop rows that fail core validity checks.
    df = df.dropna(subset=["posted_date", "salary_min", "salary_max"])
    df = df[(df["salary_min"] > 0) & (df["salary_max"] >= df["salary_min"])]
    df["salary_mid"] = (df["salary_min"] + df["salary_max"]) / 2
    df["role_family"] = df["title"].apply(role_family)
    df["city"] = df["location"].str.split(",").str[0].str.strip()
    df["posted_month"] = df["posted_date"].dt.to_period("M").astype(str)
    df["skill_list"] = (
        df["skills"].str.split(";")
        .apply(lambda xs: [x.strip() for x in xs if x.strip()])
    )
    df["skill_count"] = df["skill_list"].apply(len)
    return df.reset_index(drop=True)


def dq_checks(raw: pd.DataFrame, silver: pd.DataFrame) -> dict:
    return {
        "raw_rows": int(len(raw)),
        "silver_rows": int(len(silver)),
        "duplicate_job_ids_removed": int(raw["job_id"].duplicated().sum()),
        "nulls_in_raw": int(raw.isna().sum().sum()),
        "invalid_salary_rows": int(
            (pd.to_numeric(raw["salary_max"], errors="coerce")
             < pd.to_numeric(raw["salary_min"], errors="coerce")).sum()
        ),
        "rows_with_skills": int((silver["skill_count"] > 0).sum()),
        "date_min": str(silver["posted_date"].min().date()),
        "date_max": str(silver["posted_date"].max().date()),
    }


def kpis(silver: pd.DataFrame) -> dict:
    openings_by_role = (
        silver.groupby("role_family")
        .agg(openings=("job_id", "count"),
             avg_salary_mid=("salary_mid", "mean"),
             median_salary_mid=("salary_mid", "median"))
        .round(0).reset_index()
        .sort_values("openings", ascending=False)
    )
    openings_by_title = (
        silver.groupby(["title", "role_family"]).size()
        .rename("openings").reset_index()
        .sort_values("openings", ascending=False)
    )
    skills = silver.explode("skill_list").rename(
        columns={"skill_list": "skill"})
    skills_demand = (
        skills.groupby("skill")
        .agg(postings=("job_id", "count"),
             avg_salary_mid=("salary_mid", "mean"))
        .round(0).reset_index()
    )
    skills_demand["share_of_postings_pct"] = (
        skills_demand["postings"] / len(silver) * 100).round(1)
    skills_demand = skills_demand.sort_values(
        "postings", ascending=False).reset_index(drop=True)

    salary_by_city = (
        silver.groupby("location")
        .agg(openings=("job_id", "count"),
             avg_salary_min=("salary_min", "mean"),
             avg_salary_max=("salary_max", "mean"),
             avg_salary_mid=("salary_mid", "mean"),
             median_salary_mid=("salary_mid", "median"))
        .round(0).reset_index()
        .sort_values("avg_salary_mid", ascending=False)
    )
    by_experience = (
        silver.groupby("experience_years")
        .agg(openings=("job_id", "count"),
             avg_salary_mid=("salary_mid", "mean"))
        .round(0).reset_index()
    )
    by_industry = (
        silver.groupby("industry")
        .agg(openings=("job_id", "count"),
             avg_salary_mid=("salary_mid", "mean"))
        .round(0).reset_index()
        .sort_values("openings", ascending=False)
    )
    by_month = (
        silver.groupby("posted_month").size()
        .rename("openings").reset_index()
    )
    # Sponsorship share: the sample has no sponsorship / visa column,
    # so this KPI is reported as not available instead of invented.
    sponsorship = (
        "not_available - sample has no sponsorship column"
        if "sponsorship" not in silver.columns else "available"
    )
    return {
        "openings_by_role": openings_by_role,
        "openings_by_title": openings_by_title,
        "skills_demand": skills_demand,
        "salary_by_city": salary_by_city,
        "openings_by_experience": by_experience,
        "openings_by_industry": by_industry,
        "openings_by_month": by_month,
        "sponsorship_share": sponsorship,
    }


def main() -> None:
    raw = pd.read_csv(INPUT)
    silver = clean(raw)
    dq = dq_checks(raw, silver)
    tables = kpis(silver)

    OUTPUT.mkdir(parents=True, exist_ok=True)
    silver_out = silver.drop(columns=["skill_list"])
    silver_out.to_csv(OUTPUT / "silver_job_postings.csv", index=False)
    for name, table in tables.items():
        if isinstance(table, pd.DataFrame):
            table.to_csv(OUTPUT / f"gold_{name}.csv", index=False)

    summary = {
        "dq": dq,
        "total_openings": int(len(silver)),
        "avg_salary_mid": round(float(silver["salary_mid"].mean()), 0),
        "median_salary_mid": round(float(silver["salary_mid"].median()), 0),
        "sponsorship_share": tables["sponsorship_share"],
        "top_skill": str(tables["skills_demand"].iloc[0]["skill"]),
        "top_skill_postings": int(tables["skills_demand"].iloc[0]["postings"]),
    }
    (OUTPUT / "summary.json").write_text(
        json.dumps(summary, indent=2) + "\n", encoding="utf-8")

    print("Texas job market pipeline - local run (synthetic sample)")
    print(f"Input: {INPUT}")
    print("\nData quality:")
    for key, value in dq.items():
        print(f"  {key}: {value}")
    print(f"\nTotal openings (Silver): {summary['total_openings']}")
    print(f"Avg salary midpoint: ${summary['avg_salary_mid']:,.0f}")
    print(f"Median salary midpoint: ${summary['median_salary_mid']:,.0f}")
    print(f"Sponsorship share: {summary['sponsorship_share']}")
    for name in ["openings_by_role", "skills_demand", "salary_by_city",
                 "openings_by_experience", "openings_by_industry"]:
        print(f"\n{name}:")
        print(tables[name].to_string(index=False))
    print(f"\nOutputs written to: {OUTPUT}")


if __name__ == "__main__":
    main()
