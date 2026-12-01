# airbnb_pipeline (dbt project)

dbt project for the Chicago Airbnb pipeline. See the [repository README](../README.md) for the full architecture, data model, and setup.

```text
models/staging/   stg_listings, stg_hosts, stg_calendar, stg_reviews (views over AIRBNB.RAW)
models/marts/     dim_listing, dim_host, dim_date, fact_calendar_day, fct_reviews,
                  est_occupancy, pricing_gap
macros/           extract_snapshot_date: parses dt=YYYY-MM-DD from the S3 file path
tests/            singular tests: SCD2 windows, positive prices, occupancy bounds, orphan share
```

Run from this directory:

```bash
dbt deps
dbt build --profiles-dir ../airflow/include --target prod
```

The profile reads Snowflake credentials from the `AIRBNB_SNOWFLAKE_*` environment variables listed in `airflow/.env.example`.
