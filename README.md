# Healthcare Claims Lakehouse

A production-shaped **medallion (bronze → silver → gold) pipeline** for institutional
healthcare claims, built on **Apache Spark + Delta Lake** and packaged for **Databricks**
(Delta Live Tables + Asset Bundle). It ships with a **pure-Python synthetic data
generator** and a **DuckDB local runner** so the entire thing clones-and-runs on a laptop
with no cluster and no Java — while the exact same SQL marts run unchanged on Databricks.

> Built as a portfolio piece for a Databricks **Delivery Solutions Architect (HLS)** role:
> it demonstrates the end-to-end pattern a DSA guides customers through — landing raw data,
> enforcing data quality, modeling curated marts, and tying each mart to a concrete
> business outcome (readmission reduction, payer-leakage recovery).

---

## The business problem

A payer/provider wants to stand up readmission and cost analytics on Databricks. Three
questions drive real dollars:

| Gold mart | Question it answers | Who consumes it |
|---|---|---|
| `readmission_risk` | Which diagnoses + age bands drive 30-day readmissions? | Care management / VBC team |
| `claims_cost_summary` | Where is payer leakage (paid-vs-allowed) and denial concentrated? | Finance / RCM |
| `provider_performance` | Which specialties/regions run high LOS + readmission? | Network / quality |

Each is a curated, dashboard-ready Delta table.

## Architecture

```
 raw CSV landing                BRONZE                 SILVER                       GOLD
 (object store / Volume)   (immutable + lineage)  (clean·dedupe·conform·enrich)  (curated marts)
 ┌────────────┐            ┌──────────────┐        ┌───────────────────────┐      ┌────────────────────┐
 │ claims.csv │──ingest──▶ │ bronze.claims│──────▶ │ silver.claims         │──┐   │ readmission_risk   │
 │ patients   │            │ bronze.pat…  │        │  • dedupe on claim_id │  ├─▶ │ claims_cost_summary│
 │ providers  │            │ bronze.prov… │        │  • drop bad charges   │  │   │ provider_performance│
 └────────────┘            └──────────────┘        │  • length_of_stay     │  │   └────────────────────┘
                                                    │  • 30-day readmit flag│  │           │
                                                    │  • join provider dims │  │     Databricks SQL
                                                    └───────────────────────┘  │     dashboard / BI
                                          data-quality expectations ───────────┘
```

**Why business logic lives in silver:** the gold layer is pure aggregation, so the same
`.sql` files run byte-for-byte on **Spark SQL (Databricks)** and **DuckDB (local/CI)**.
Derived facts (readmission flag, length of stay) are computed once, upstream, where they
can be quality-checked.

## Quickstart (no cluster, no Java)

```bash
pip install -r requirements.txt
make local          # generate synthetic data + run the medallion on DuckDB
make test           # validate the gold marts (same SQL the Spark job runs)
```

`make local` prints the top rows of each gold mart. `make test` runs the SQL marts against
freshly generated data and asserts business invariants (readmission rate ∈ [0,1], paid ≤
allowed, negative charges filtered, etc.).

## Run it on Spark / Databricks

The Spark path produces the identical marts as managed **Delta** tables.

```bash
pip install -r requirements-spark.txt      # needs a Java 8/11/17 runtime
make spark
```

On **Databricks**, two deployment artifacts are included:

- **`databricks/dlt_pipeline.py`** — the medallion as a **Delta Live Tables** pipeline with
  `@dlt.expect` data-quality constraints (drops non-positive charges and invalid date
  ranges, tracks unknown patients).
- **`databricks.yml`** — a **Databricks Asset Bundle** that deploys the DLT pipeline plus a
  scheduled refresh job: `databricks bundle deploy -t dev`.
- **`databricks/notebooks/01_explore_gold.py`** — exploration notebook backing a Databricks
  SQL dashboard.

## Layout

```
src/claims_lakehouse/
  generate_data.py   synthetic claims/patients/providers (stdlib only)
  bronze.py          raw → Delta with lineage columns
  silver.py          clean · dedupe · derive · enrich   (PySpark)
  gold.py            executes the shared SQL marts        (PySpark)
  local_runner.py    same marts on DuckDB — no Java       (local/CI)
  run_pipeline.py    bronze→silver→gold driver
sql/                 portable, aggregation-only gold marts (shared by Spark + DuckDB)
databricks/          DLT pipeline + notebook
databricks.yml       Asset Bundle (pipeline + scheduled job)
tests/               data-generator + end-to-end mart validation
```

## Design notes a reviewer might ask about

- **One source of truth for the marts.** Both engines execute the same files in `sql/`;
  there is no second copy of the business logic to drift.
- **Dirty-by-design source data.** The generator injects nulls, mixed-case genders,
  duplicate claim ids, and a few negative charges so the silver cleaning rules and DLT
  expectations have something real to catch — and the tests prove they do.
- **Idempotent + schema-evolving** writes (`overwrite` + `overwriteSchema`) so reruns are
  safe, matching how a DSA would set up a customer's first pipeline.

## License

MIT
