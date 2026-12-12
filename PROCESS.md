# PROCESS

## 1. Architecture

### Sourcing (Step 1)

**Discovery, not hardcoding.** `ingest.py` reads the BLS directory listing and treats it
as the source of truth for which files exist, so a new file published by BLS is picked
up with no code change.

**Being a good citizen.** Every request carries a `User-Agent` with a contact email and
a `From` header, per BLS's access policy (that's what fixes the 403). It also uses
retry with exponential backoff on 429/5xx, honours `Retry-After`, and pauses between
downloads. A 403 raises a clear error naming the policy instead of a bare HTTP error.

**Idempotent re-runs via a manifest.** A Delta table (`raw.ingestion_manifest`) holds one
row per file: size, last-modified, SHA-256, version, status. Each run diffs the listing
against it:

| Source state | Action |
|---|---|
| New file | Download and land as a new version |
| Same size + last-modified | Skip without downloading |
| Listing metadata changed | Download and compare the hash; land only if the bytes changed |
| Gone from source | Soft delete: move to `_archive/`, status `removed`; Silver stops reading it |

**Immutable landing paths.** Files land at `.../bls/pr/<file>/<version>/<file>`. A changed
file is therefore a new path, so Auto Loader picks it up as new without
`allowOverwrites`, and Bronze keeps every version for audit. Downloads go to `_staging/`
first and are moved into place only when complete, so the pipeline never reads a
partial file.

**Safety guard.** If more than 50% of known files vanish from the listing (an outage or
error page, say), the run aborts instead of archiving the dataset.

**Population.** The API response is landed raw. Its fingerprint hashes only the `data`
records (sorted), so response metadata or row-order changes don't create new versions.

### Modeling (Step 2)

**Bronze** (streaming tables, Auto Loader): raw text lines / raw JSON payloads plus file
path, version, and modification time. BLS files are read as text on purpose. Their
headers are whitespace-padded (`"series_id        "`, `"       value"`), which Delta
rejects as column names and which a CSV reader can silently shunt into `_rescued_data`.

**Silver** (materialized views):
- **Parsed against BLS's documentation.** Column layouts come from `pr.txt`, corrected
  where the live files differ from it (see the retrospective). Each file's header row is
  checked against the layout, ignoring case. A missing, renamed or reordered column
  **fails** the update; extra trailing columns are tolerated (additive drift).
- **Latest snapshot only.** Every BLS file is a full snapshot, so Silver reads only the
  latest landed version. That one rule handles additions, BLS's routine revisions of
  prior quarters, and deleted rows.
- **Removed files are excluded.** Bronze is append-only, so it still holds the rows of a
  file BLS has stopped publishing. Silver reads only files the ingestion manifest marks
  `active`, so a removed file drops out of Silver and Gold on the next update, while
  Bronze and `_archive/` keep it for audit. `pr.data.0.Current` is a subset of
  `pr.data.1.AllData`, so only AllData is used; unioning both would double count.
- **Expectations:** expected schema (fail); non-null `series_id`; valid `year`;
  `period` in `Q01`–`Q05`; numeric `value` (drop, counted in the event log).
  Population: non-null year, positive population (drop).
- **`dim_series`** decodes every code in a series ID through the BLS mapping files into a
  readable label, e.g. *Labor productivity (output per hour) | Nonfarm business | All
  workers | % change same quarter a year ago | Seasonally adjusted*. Codes stay STRING
  so measure code `01` doesn't become `1`.

**Gold** (materialized views): one table per question, analyst-facing.

**Validation schema:** the alternate-language version of each answer, plus
`parity_checks`. That table compares primary and alternate row-for-row (EXCEPT ALL in
both directions) and checks that every Silver series has a Q2 answer. Any mismatch
fails the update, so the documented alternative can't drift.

### Data decisions taken from `pr.txt` rather than assumed

- **`Q05` is the annual average, not a fifth quarter.** Q2 sums `Q01`–`Q04` only.
  Including Q05 would inflate every year's total.
- **Some series publish only annual averages.** Filtering to quarters would silently drop
  them, yet Q2 asks for *every* series. For those series the Q05 value is used and the
  row is flagged `basis = 'annual_value_only'`.
- **Ties** go to the most recent year. Sums are rounded to 3 dp, BLS's stored precision,
  so float noise can't decide a tie.
- **`periods_summed`** exposes partial years (e.g. the current year with 2 quarters).
- **Q1 standard deviation:** sample (n−1) is the headline; population (n) is shown
  alongside. A warning expectation flags the result if any of the 6 years is missing.
- **Q3** uses a LEFT JOIN, since population is only available for recent years.

**Interpretive caveat worth raising with the client.** Summing values is meaningful for
some series but not for others. Summing quarterly *percent changes* or *index levels*
is a ranking device, not an economic quantity. I implemented the question as asked and
surfaced `value_type` next to every answer so nobody misreads it.

### SQL vs PySpark choice

| Q | Primary | Why |
|---|---|---|
| 1 | SQL | A single filtered aggregate is clearest declaratively. |
| 2 | PySpark | Multi-step logic (quarterly sums, annual-only fallback, ranking window, dimension join) reads better as named DataFrame steps. |
| 3 | SQL | A filter plus two lookups is a natural SQL join. |

The Q2 SQL alternate uses a ranked CTE rather than Databricks' `QUALIFY`, so the same
file also runs on open-source Spark for the local logic check.

### Orchestration and deployment

A single job runs both ingestion tasks in parallel, then triggers the pipeline. It is
scheduled for weekdays after BLS's 8:30 AM ET release, with `max_concurrent_runs: 1`
because the manifest assumes a single writer. Everything is deployed with a Databricks
Asset Bundle. Catalog, schemas and Volume are created once in SQL, because
development-mode bundles prefix schema names.

## 2. Trade-offs: what I'd do differently for a real client

- **Schema drift:** today breaking drift fails fast and additive drift is tolerated. For
  a client I'd route a header mismatch to a quarantine table and an alert, so one bad
  file doesn't block the rest of the refresh.
- **Volume:** reprocessing full AllData snapshots is fine at this size (MBs). At scale I
  would switch to incremental CDC: `AUTO CDC` keyed on `(series_id, year, period)`, or
  `AUTO CDC FROM SNAPSHOT` to also infer deletes. I'd also add retention on Bronze
  versions and old landed files.
- **Cost:** serverless and triggered (no idle compute), refreshed only after a release,
  and the hash check avoids pointless downloads and recomputes. Next step: skip the
  pipeline task entirely when ingestion landed nothing.
- **Access control:** analysts read Gold only (`setup/01_analyst_access.sql`). In
  production the job would run as a service principal, and raw/bronze would be limited
  to the engineering group. Row filters or column masks aren't needed for public data.
- **Monitoring:** expectation metrics from the event log (`analysis/answers.sql`), job
  failure notifications, and alerts on the manifest (a file marked `removed`, or no new
  version within N days of a scheduled release = freshness SLA). Lakehouse Monitoring on
  Gold would add drift detection on the answers themselves.
- **Delivery semantics:** landing is at-least-once. A crash between moving a file and
  updating the manifest can land the same bytes twice under two versions, but Silver's
  latest-snapshot rule makes that harmless.
- **Testing:** pure ingestion logic is unit tested. Pipeline logic is checked on local
  Spark with synthetic data. For a client I'd run the same check in CI on every PR
  before `bundle deploy`.

## 3. AI usage

I used Claude (Anthropic) as a pair programmer:

- **Drafting:** it produced the first scaffold of the ingestion script, pipeline files,
  bundle and these docs, from an approach I had agreed with it first.
- **Reading the docs together:** we pulled `pr.txt` and took the file layouts, the
  meaning of `Q05`, and the "some series are annual-only" note from it, rather than
  guessing from the raw files.
- **Validation:**
  - I had it run the real Silver/Gold code on local Spark against synthetic BLS-shaped
    data covering revisions, deletions, Q05, ties, annual-only series and a renamed
    header (`tests/pipeline_logic_check.py`).
  - That run caught that `QUALIFY` doesn't parse on open-source Spark, so the SQL
    alternate was rewritten as a ranked CTE.
  - It also caught that Q1 rendered in scientific notation, so the outputs were cast to
    DECIMAL.
  - It also flagged a mistake in its own test fixture, a padding error that made a
    deletion look like it wasn't applied, before I accepted the result.
- **Deploying and debugging on Databricks:** I set up the workspace (Free Edition),
  logged in the CLI and chose the BLS contact. Claude deployed the bundle, ran the job,
  read the task logs and pipeline event log when runs failed, proposed each fix, and
  checked the real file headers in the Volume before rerunning. The three failures and
  their fixes are listed in the retrospective below.
- **Verifying the result:** the final run's answers were queried from the Gold tables,
  and all four parity and coverage checks returned 0 mismatched rows.

## 4. Retrospective

What was hardest to get right:
- **"Don't reprocess, but handle changes and removals."** Separating *discovery*
  (manifest) from *processing* (Auto Loader checkpoint) and *current state*
  (latest-snapshot Silver) was the key design decision.
- **Reading the provider's docs.** The Q05 annual average and annual-only series would
  each have silently produced a plausible-looking but wrong Q2.
- **Padded headers.** They broke the obvious CSV approach.

What went wrong on the first Databricks runs, and how it was fixed:
- **A successful script reported as a failure.** Both ingestion tasks downloaded and
  landed every file, then failed with `SystemExit: 0`. Databricks serverless treats any
  `sys.exit()`, even exit code 0, as a task failure, so the pipeline was skipped. The
  script now exits explicitly only on a non-zero code. Useful side effect: Databricks
  retried each task, and the retries skipped every file as unchanged, which is real
  evidence that the manifest makes re-runs idempotent.
- **A capitalised header.** `pr.seasonal`'s header is `Seasonal_code`, not
  `seasonal_code`. Matching was case-sensitive, so the header row was read as data and
  the `expected_schema` expectation stopped the update. Header names are now matched
  case-insensitively; case is not a layout change.
- **The documentation was out of date.** The live `pr.series` file has a `series_title`
  column (after `footnote_codes`) that `pr.txt` does not mention. Following the
  documentation alone would have shifted `begin_year` and every later column by one.
  The header check would have caught it; it was found first by reading the real headers
  of all landed files before rerunning. The layout now includes it, and `dim_series`
  keeps it as BLS's own readable name for each series.
- **Lesson:** validate the documented layout against the real files, and make the
  pipeline fail loudly when they disagree. The schema expectation did exactly that.
- **Data gap worth noting:** DataUSA has no population figure for 2020, so Q3 shows an
  empty population for that year; the LEFT JOIN keeps the row rather than dropping it.
