# Rearc Data Quest: Databricks Edition

BLS productivity time series + US population → a Spark Declarative Pipeline
(Bronze / Silver / Gold) that answers three questions, with each answer
implemented in both Spark SQL and PySpark and checked against each other on
every run.

See **[PROCESS.md](PROCESS.md)** for architecture, trade-offs, AI usage and retrospective.

```
 BLS dir listing ─┐                                     ┌─ gold.q1_population_stats        (SQL)
 DataUSA API ─────┤ ingest.py ──► UC Volume ──► Bronze ─► Silver ─┼─ gold.q2_series_best_year        (PySpark)
                  │ (manifest:     (immutable   (Auto    (typed,  └─ gold.q3_series_value_with_population (SQL)
                  │  new/changed/   version      Loader,  validated,
                  │  removed)       folders)     raw)     latest    validation.* : the other language + parity checks
                  └──────────── one Job: ingest_bls ∥ ingest_population ──► refresh_pipeline
```

## Repository layout

| Path | What it is |
|---|---|
| `src/ingestion/ingest.py` | Sources BLS (all files, discovered from the listing) and DataUSA into the Volume. Idempotent via a Delta manifest. |
| `src/pipeline/01_bronze.py` | Auto Loader streaming tables: raw lines / payloads + lineage. |
| `src/pipeline/02_silver.py` | Parse against the `pr.txt` layout, type, validate (expectations), keep latest snapshot, decode series labels. |
| `src/pipeline/03…05_gold_*` | Primary answers: Q1 SQL, Q2 PySpark, Q3 SQL. |
| `src/pipeline/alternatives/` | Q1 PySpark, Q2 SQL, Q3 PySpark + `parity_checks.py` (fails the update on any mismatch). |
| `databricks.yml`, `resources/` | Asset Bundle: pipeline + orchestrating job. |
| `setup/` | One-time catalog/schemas/Volume, and read-only analyst grants on Gold. |
| `analysis/answers.sql` | Queries used for the screenshots. |
| `genie/space_setup.md` | Genie space instructions and sample questions for non-technical users. |
| `tests/test_ingest.py` | Unit tests: listing parsing, sync planning (new/changed/removed), safety guard, hashing, User-Agent. |
| `tests/pipeline_logic_check.py` | Runs the real Silver/Gold code on local Spark with synthetic BLS-shaped data (revisions, deletions, Q05, ties, drift). |
| `screenshots/` | Pipeline graph, tables, and the output of each question. |

## Run it

Prerequisites: a Databricks workspace with Unity Catalog and serverless compute (Free
Edition works), the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/) logged in
to it (`databricks auth login --host <workspace-url>`), and permission to create a
catalog. Set your workspace host under `targets.dev.workspace.host` in `databricks.yml`.

1. **One-time setup** – run `setup/00_setup.sql` (and optionally `setup/01_analyst_access.sql`).
2. **Deploy and run** with the Databricks CLI:
   ```bash
   databricks bundle deploy --var="contact=Your Name <you@example.com>"
   databricks bundle run quest_job --var="contact=Your Name <you@example.com>"
   ```
   The contact goes into the `User-Agent` (and `From`) header, which is what BLS's
   [access policy](https://www.bls.gov/bls/pss.htm) requires; without it BLS returns 403.
3. **Re-run** the job any time. Unchanged files are skipped, changed files land as a
   new version, removed files are archived, and the pipeline processes only new files.
4. **Answers** – run `analysis/answers.sql`.

## Tests

```bash
pip install -r requirements-dev.txt
pytest -q                                # ingestion unit tests
python tests/pipeline_logic_check.py     # pipeline logic on local Spark (Java 17+)
```

## Answers

From the run of 2026-12-09 (BLS and DataUSA data as published that day). All four
SQL-vs-PySpark parity and coverage checks returned 0 mismatched rows.

**Q1. US population, 2013–2018 (6 years)**

| Mean | Std dev (sample, n−1) | Std dev (population, n) |
|---|---|---|
| 322,069,808 | 4,158,441 | 3,796,120 |

**Q2. Best year per series.** 337 series, all with an answer (54 of them publish annual
averages only, flagged `basis = 'annual_value_only'`). First rows:

| series_id | best_year | summed_value | value_type |
|---|---|---|---|
| PRS30006011 | 2022 | 16.4 | % change same quarter 1 year ago |
| PRS30006012 | 2022 | 13.0 | % change from previous quarter |
| PRS30006013 | 1989 | 578.369 | Index (2017=100) |
| PRS30006014 | 1989 | 73.69 | Level |
| PRS30006021 | 2010 | 14.2 | % change same quarter 1 year ago |

**Q3. `PRS30006032`, `Q01`, with population.** 39 rows (1988–2026). Population is filled
where DataUSA has it (2013–2024); it is empty before 2013, for 2020 (no 2020 ACS 1-year
estimate in the source) and for 2025–2026. Recent rows:

| year | value | population |
|---|---|---|
| 2018 | 0.5 | 327,167,439 |
| 2019 | -1.6 | 328,239,523 |
| 2020 | -7.0 | – |
| 2021 | 0.5 | 331,893,745 |
| 2022 | 5.3 | 333,287,562 |
| 2023 | 0.5 | 334,914,896 |
| 2024 | -0.7 | 340,110,990 |

Full tables: `rearc_quest.gold.*`, queried by `analysis/answers.sql`.

## Screenshots

| | |
|---|---|
| Pipeline graph | [01_pipeline_graph.png](screenshots/01_pipeline_graph.png) |
| Job run (ingest ∥ ingest → pipeline) | [02_job_run.png](screenshots/02_job_run.png) |
| Q1 population stats | [03_q1_population_stats.png](screenshots/03_q1_population_stats.png) |
| Q2 best year per series | [04_q2_series_best_year.png](screenshots/04_q2_series_best_year.png) |
| Q3 value with population | [05_q3_value_with_population.png](screenshots/05_q3_value_with_population.png) |
| SQL vs PySpark parity checks | [06_parity_checks.png](screenshots/06_parity_checks.png) |
| Ingestion manifest (idempotency) | [07_ingestion_manifest.png](screenshots/07_ingestion_manifest.png) |

![Pipeline graph](screenshots/01_pipeline_graph.png)
