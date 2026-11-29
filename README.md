## BCRA Exchange-Rate Pipeline: incremental Medallion on Databricks

**Business question.** A company that buys in US dollars and sells in pesos needs to see how the peso cost of one dollar moved month by month, and which days had sharp jumps. Doing it by hand means opening the central bank site and copying numbers into a spreadsheet. This project automates that: it pulls the official quotes from the BCRA public API (the Argentine central bank), validates and stores them, and keeps a monthly summary up to date by itself.

Real public data, not simulated. Built on Databricks (Delta Lake, Unity Catalog, Jobs). Figures below are a snapshot as of **26 Nov 2026**.

## Results

- **36 daily quotes loaded** (1 Oct to 26 Nov 2026), one row per day, no duplicates.
- **October 2026 (21 days with a quote):** the USD quote moved from 1,524.5 to 1,534 pesos (**+0.62%**), average 1,524.64.
- **November 2026, partial month through the 26th (15 days):** from 1,545.5 to 1,601.5 pesos (**+3.62%**), average 1,561.80.
- **Largest single-day move: 0.96%** (19 to 20 Nov). **No day reached 1%**, the threshold I chose in advance as a "sharp jump" (an assumption, see Limitations).
- **0 rows rejected** with the current data. The quarantine step is a guard for when the API returns something unexpected.
- **Idempotent:** running Silver twice over the same input gave 0 rows inserted and 0 updated. Adding one new day gave exactly 1 inserted and 0 updated.
- **Incremental:** after the first load, a run only asks the API for days after the last one already stored. When there is nothing new, it stops cleanly ("already up to date").
- **A full run of the four-task job takes about 1 min 27 s** on serverless (manual run).

## The data source

- API: BCRA *Estadísticas Cambiarias* v1.0, endpoint `Cotizaciones/{moneda}` with `fechadesde`, `fechahasta`, `limit`, `offset`. No authentication required.
- Series used: **"Dólar Estadounidense"** from the BCRA quotes by date. `tipoCotizacion` is the value in pesos per unit of currency. For the dollar, `tipoPase` is 0 (the dollar is the base currency), as in BCRA's own CSV download.
- **It is not the Com. A 3500 reference rate.** BCRA publishes that as a separate series.
- Check I did: the 25 Nov 2026 value from the API (1,604) matches the BCRA quotes CSV.
- Days without a quote (weekends, holidays) return an empty result with status 200. A future date returns status 400.

## Architecture

| Layer | Object | Purpose |
|---|---|---|
| Bronze (raw files) | Volume `workspace.bcra_bronze.landing/cotizaciones/*.json` | Each API response saved as received, with request parameters and ingestion time. Files are never overwritten (the name includes the UTC timestamp). |
| Silver | `workspace.bcra_silver.cotizaciones_clean` | One row per day and currency, typed (`DATE`, `DOUBLE`). `NOT NULL` and `CHECK (tipo_cotizacion > 0)`. |
| Silver | `workspace.bcra_silver.cotizaciones_quarantine` | Rejected rows with raw values and a `reject_reason`. |
| Gold | `workspace.bcra_gold.cotizacion_mensual` | Per currency and month: days with quote, average, min, max, first, last, monthly change %, largest daily move %, days above the jump threshold. |

Notebooks: `00_setup`, `01_bronze_ingest`, `02_silver_transform`, `03_gold_summary`, `04_pipeline_tests`. (`scratch_api_test` is my exploration notebook and is not part of the job.)

## Incremental load

`01_bronze_ingest` decides what to ask for:

1. Read the latest date already in `cotizaciones_clean` (Silver). If Silver is empty, start at a fixed initial date.
2. Ask the API from the next day up to **today in Buenos Aires time** (using UTC would make the "to" date a day ahead at night, and the API answers 400 for future dates).
3. If there is nothing to ask for, or the API returns no days, the notebook exits without error and writes no file.
4. Otherwise it saves the response to the landing volume.

**Design decision:** the watermark comes from Silver, not Bronze. Silver is what was successfully processed, so if a run downloads data but a later task fails, the next run asks for those days again and nothing is lost. The cost is that the ingestion notebook reads one Silver table (a small coupling between layers).

## Data quality and idempotency

Silver classifies each row with a `reject_reason`: `invalid_fecha`, `missing_moneda`, `invalid_cotizacion` (null or not positive).

- **Silver clean:** `MERGE INTO` on `(fecha, codigo_moneda)`. A `ROW_NUMBER()` over that key (latest `ingested_at` first) keeps one record if the same day arrives twice. Matched rows are updated only if the quote actually changed, using null-safe comparison.
- **Silver quarantine:** insert-only `MERGE` on `(source_file, fecha, codigo_moneda)` with null-safe equality, because rejected rows can have null keys. The same bad quote arriving in two files would be stored twice.
- **Gold:** `INSERT OVERWRITE`, fully recomputed from Silver.

## Orchestration

Databricks Job `bcra_fx_medallion_pipeline`, four tasks in sequence:

`bronze_ingest -> silver_transform -> gold_summary -> pipeline_tests`

- Each task runs only if the previous one succeeded.
- `bronze_ingest` is configured to retry up to 3 times with 1 minute between attempts (4 attempts in total), since it depends on an external API. The other tasks do not retry.
- **Schedule:** daily at 21:00, time zone `America/Argentina/Buenos_Aires`. The time is an assumption: I did not verify when BCRA publishes each day's quote. If the quote is not there yet, the run ends without error and picks it up the next day.
- **Email on failure** to the job owner.
- Tests are the last task: a failed assertion fails the run.

## Tests

`04_pipeline_tests` runs five assertions:

1. Reconciliation: Silver clean + quarantined distinct days = distinct days that reached Bronze.
2. No duplicate `(fecha, codigo_moneda)` in Silver.
3. No null or non-positive quotes in Silver.
4. Every quarantined row has a `reject_reason`.
5. Gold total days = Silver clean rows.

## Limitations

- **Small volume:** 36 rows and one currency. I do not partition the tables at this size; at millions of rows I would.
- **Bronze is files, not a table:** Silver re-reads every raw JSON file on each run. This does not scale.
- **No pagination:** the API returns at most 1,000 days per request. The code stops with an error if it reaches the limit instead of cutting data silently.
- Only the **USD** series is loaded.
- **November is a partial month**, so its change is not comparable with October's.
- The **"sharp jump" threshold (1%) is my assumption**, chosen before looking at the result.
- **The rejection rules have never fired on real data** (0 rejected), so tests 3 and 4 cannot fail with the current data.
- The reconciliation test assumes a rejected day does not also appear as a valid day in another file.
- This is the **official BCRA quote for the dollar**, not necessarily the rate any given company used for an invoice. It does not forecast anything.
- **Scheduled runs: verified by status only.** In Jobs & Pipelines → Runs, the job launched "By scheduler" on 27 Nov and 28 Nov 2026 at 21:00 (Buenos Aires) and both runs show *Succeeded* (about 1.5 minutes each). I checked the run status, not the rows each run loaded, and I did not review earlier scheduled runs. All runs before 27 Nov were started manually.

## What I would do next

- Load the raw files with **Auto Loader** into a Bronze Delta table, so each file is processed once and Silver reads a table instead of re-reading files.
- Add more currencies using BCRA's currency list endpoint and a small star schema (`dim_moneda`, `dim_fecha` with a business-day flag).
- Paginate with `offset` for long histories.

## How to run

1. `00_setup` once: creates schemas, the landing volume and the Silver tables.
2. Run the job `bcra_fx_medallion_pipeline`, or the notebooks in order: `01_bronze_ingest`, `02_silver_transform`, `03_gold_summary`, `04_pipeline_tests`.
