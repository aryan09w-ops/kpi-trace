# KPI Trace

**A data pipeline that tells a D2C brand not just that revenue dropped, but which segment and which cause.**

**[Open the live dashboard](https://aryan09w-ops-kpi-trace-appdashboard-vhbwtv.streamlit.app/)** (a fixed snapshot of one pipeline run; it may take a moment to wake up)

A direct-to-consumer apparel store keeps its orders in one database, its ad spend behind an API, and its
courier and payment data in CSV files that arrive late, duplicated or malformed. KPI Trace joins them into
one tested warehouse, splits every weekly revenue change into its causes, and checks that every order was paid.

The business is simulated, with incidents and payment errors planted on purpose. The simulator keeps the
answer key and the pipeline never reads it, so `python -m sim score` can mark the results:

| Check | Result (six months, 94k orders, 740k+ source rows) |
|---|---|
| Orders and gross value, source vs warehouse | exact match |
| Planted incidents traced to the right segment and cause | 3 of 3 |
| Payment leaks past the grace period | 100% precision, 100% recall |
| Other weeks alerted | 1, the real drop in traffic after the Diwali peak |

These scores come from simulated data whose errors are clean by design. Real data would score lower.

## How it works

```mermaid
flowchart LR
  A[(Store database<br/>change log)] -->|CDC, watermark| R
  B[Courier and payment CSVs] -->|contract, quarantine| R
  C[Marketing API] -->|retries, 7-day lookback| R
  R[(raw<br/>append only)] --> S[staging<br/>latest version of each record]
  S --> D[core<br/>star schema, SCD2]
  D --> M[marts<br/>KPIs, drivers, reconciliation]
  M -->|only if all tests pass| P[Published Parquet]
  P --> U[Streamlit]
  P -.-> V[Power BI / Tableau]
```

**Stack:** Python, Pandas, SQL, DuckDB, dbt, Dagster, Streamlit, pytest, GitHub Actions. No Docker needed.

## Run it

Needs Python 3.12. The first run takes about three minutes and 300 MB of disk for data, plus the installed libraries.

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt

python -m pipeline demo --days 3      # six months of history, then three daily incremental runs
python -m sim score                   # mark the pipeline against the answer key
streamlit run app/dashboard.py
```

| Also | |
|---|---|
| `pytest` | failure and correctness tests |
| `python -m pipeline status` | recent batches |
| `python -m pipeline export-bi` | star schema as Parquet in `data/bi` for Power BI |
| `python -m sim api`, then in another terminal `dagster dev -m pipeline.definitions` | lineage, asset checks, daily schedule |

## Design decisions

**Watermarks commit with the data.** The CDC position and the rows it covers share one transaction, so a crash
keeps both or neither. A test kills the load between chunks and checks that nothing is lost or repeated.

**Incremental models follow batches, not dates.** An order is rebuilt when *any* of its inputs arrived in a newer
batch. A courier file that is three days late still updates its orders. A date filter would miss it.
A test proves the incremental result is identical to a full rebuild.

**Product history comes from the change stream.** dbt snapshots only see the state at the moment they run. Building
SCD2 from change events keeps every cost change, so margin uses the cost on the day of the order.

**Bad rows are quarantined, bad files are rejected.** Contracts live in `pipeline/contracts.yml`. A broken row is
stored with its reason and line number while the rest of the file loads. A file with missing columns or too
many bad rows is refused without blocking the others.

**Nothing untested is published.** Dashboards follow a pointer that moves only after every dbt test passes.
A failed run leaves the last good version live.

**Young orders are held back.** An order can take 14 days to be delivered and possibly returned. Counting it early
looks like lost revenue, so KPIs use only mature days and weeks.

**Personal data is hashed before it lands.** Names, emails and phones become keyed hashes at extraction. When the
store deletes a customer, their attributes disappear from `dim_customers`.

## Explaining a revenue change

Revenue is a product: `traffic x conversion x basket value x share delivered and kept`. Comparing factors one at a
time leaves a remainder that belongs to nobody. KPI Trace uses LMDI decomposition, a method from energy economics,
which splits the change into parts that sum exactly:

```
contribution of factor x = L(R1, R0) * ln(x1 / x0)      where L(a, b) = (a - b) / ln(a / b)
```

A dbt test enforces that the parts equal the real change within one rupee, for every week and dimension. An alert
fires when a driver costs at least 3% of revenue and sits 4 robust deviations from its own history.

This is attribution, not proof of cause. It shows that Meta conversion fell. It cannot know a checkout bug did it.

## Known limits

- SQLite triggers stand in for Postgres logical replication. The loader needs only an ordered change log, so
  Debezium or a replication slot could feed the same table.
- DuckDB allows one writer. A team would swap in Snowflake, BigQuery or Postgres. The dbt models are mostly
  portable, but the JSON and `QUALIFY` syntax would need checking.
- Alert thresholds were chosen while looking at this simulated data, so the 3 of 3 score is not an unbiased estimate.
- A re-sent file can correct or add rows. A row silently *removed* from a re-sent file is not detected.
- Raw keeps the hashed fields of erased customers. Full erasure would also need a raw-layer purge.

## Layout

```
sim/        the simulated store, partner files, marketing API and answer key
pipeline/   extract, load, publish, Dagster definitions
dbt/        staging, core and marts models, with tests
app/        dashboard, plus a small results snapshot used when it is hosted
tests/      failure and correctness tests
```
