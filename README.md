# Texas Job Market Pipeline

An Azure lakehouse pipeline that tracks Data Analyst, Data Engineer,
and Data Scientist job postings in Texas (plus Remote - US): which
roles are hiring, which skills employers ask for, and how salary
ranges compare by city and experience band.

Built by Dharma Cheemakurthi as a portfolio project. The local runner
works end to end on the bundled sample; the Databricks notebooks show
the same logic in PySpark for the cloud version.

## Data note - synthetic sample

`data/sample/texas_job_postings.csv` contains 150 synthetic
(generated) postings created for this project. The numbers in this
README and in `dashboard.html` describe that sample only - they are
not real job market figures.

Future real sources (not wired up yet): public job APIs and feeds
such as the Adzuna API, the USAJOBS API, The Muse API, and
company career-page feeds where their terms allow it. The ingestion
step is designed so a Python API pull can land raw JSON/CSV in Bronze
without changing the Silver or Gold logic.

## Architecture

```
Public job APIs / sample CSV
        |
        v
Python ingestion (requests / pandas locally)
        |
        v
ADLS Gen2 Bronze   raw postings, as received
        |
        v
Databricks PySpark Silver   clean, dedupe, validate, derive
        |                   role_family, city, salary_mid, skill list
        |                   + data quality checks
        v
Gold KPI Delta tables   openings by role, skills demand,
        |               salary by city, experience, industry, month
        v
dashboard.html / Power BI   KPI dashboard
```

Locally, `src/run_pipeline.py` (pure Python + pandas) performs the
Silver cleaning and Gold KPI steps and writes CSV outputs, so the
whole flow can be verified without an Azure subscription.

## Schema

Sample / Bronze columns:

| Column | Type | Notes |
| --- | --- | --- |
| job_id | string | Unique posting id, dedupe key |
| title | string | e.g. Junior Data Analyst, Azure Data Engineer |
| industry | string | Healthcare, Banking, Energy, Retail, etc. |
| location | string | Dallas, TX / Austin, TX / Houston, TX / San Antonio, TX / Remote - US |
| experience_years | string | Band: 0-1, 1-3, 2-3, 3+ |
| salary_min | int | Annual USD, lower bound of posted range |
| salary_max | int | Annual USD, upper bound of posted range |
| skills | string | Semicolon-separated, e.g. `Python;SQL;ADF` |
| posted_date | date | Posting date |

Silver adds: `salary_mid` (midpoint of the range), `role_family`
(Data Analyst / Data Engineer / Data Scientist, mapped from title),
`city`, `posted_month`, `skill_list`, `skill_count`.

There is no company or sponsorship column in the sample, so a
sponsorship-share KPI is reported as not available rather than
invented. Adding a `sponsorship` flag at ingestion would enable it
with one extra Gold aggregation.

## KPIs

- Openings by role family (DA / DE / DS) and by exact title
- Skills demand: postings per skill, share of postings, avg salary
- Salary by city: avg / median salary midpoint per location
- Openings by experience band, industry, and posted month
- Sponsorship share: not available in the sample (see above)

## How to run

Local (no Azure needed):

```bash
pip install pandas
python3 src/run_pipeline.py
```

This reads `data/sample/texas_job_postings.csv`, prints data quality
checks and KPIs, and writes `output/silver_job_postings.csv`,
`output/gold_*.csv`, and `output/summary.json`. Open
`dashboard.html` in a browser for the visual summary.

Cloud version: land the CSV in an ADLS Gen2 `bronze` container, set
your storage account in the `abfss://` paths, then run
`notebooks/01_bronze_to_silver.py` followed by
`notebooks/02_silver_to_gold.py` on Databricks. `sql/gold_kpis.sql`
holds the same KPI logic as Spark SQL / Databricks SQL queries
against the Silver table.

## Verified results (actual local run)

Run on the bundled synthetic sample (150 postings, posted
2025-01-04 to 2025-12-28):

- Data quality: 150 raw rows, 150 Silver rows, 0 duplicate job ids,
  0 nulls, 0 invalid salary ranges, all 150 rows have skills.
- Total openings: 150. Average salary midpoint: $103,600.
  Median salary midpoint: $105,000.
- Openings by role: Data Scientist 58 (avg $107,672),
  Data Analyst 46 (avg $101,087), Data Engineer 46 (avg $100,978).
- Top skills: PySpark 71 postings (47.3%), Azure Synapse 68 (45.3%),
  Snowflake 65 (43.3%), ADF 62 (41.3%), Tableau 62 (41.3%),
  Power BI 58 (38.7%), Python 58 (38.7%), SQL 56 (37.3%),
  Delta Lake 55 (36.7%), Databricks 52 (34.7%).
- Salary by city (avg midpoint): Dallas, TX $107,097 (31 openings),
  Remote - US $104,306 (36), Houston, TX $102,200 (25),
  Austin, TX $102,031 (32), San Antonio, TX $101,731 (26).
- Experience bands: 0-1 years 46 openings, 2-3 years 38,
  3+ years 37, 1-3 years 29.
- Top industries: Technology 25, Energy 24, Insurance 22,
  Logistics 22, Banking 20, Retail 19, Healthcare 18.
- Sponsorship share: not available - no sponsorship column in the
  sample source.

## Project layout

```
texas-job-market-pipeline/
  README.md
  dashboard.html                 self-contained dashboard (sample data)
  src/run_pipeline.py            local Python/pandas runner
  notebooks/
    01_bronze_to_silver.py       PySpark, ADLS Gen2 abfss, Delta Silver
    02_silver_to_gold.py         PySpark Gold KPI Delta tables
  sql/gold_kpis.sql              KPI queries (Spark SQL)
  data/sample/texas_job_postings.csv
  output/                        generated Silver/Gold CSVs + summary.json
```
