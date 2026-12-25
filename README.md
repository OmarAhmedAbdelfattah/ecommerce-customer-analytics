# E-commerce Customer Analytics (Olist)

Customer, delivery and seller analytics for a Brazilian marketplace, built on the public Olist dataset
(~100k orders, Sep 2016 to Aug 2018) and the ECB BRL/USD rates from the Frankfurter API.
Python ingestion, dbt on Postgres, Airflow, Docker Compose, Power BI, with the same observability layer
and test discipline as a production platform.

The Kaggle snapshot is replayed as daily source extracts, so the incremental models, freshness checks and
volume checks run the way they would on a live feed.

![Overview](docs/images/overview.png)

## Background

I have built RFM, cohort and CLTV models for years, mostly on data I cannot share. Olist is the closest public
dataset to a real marketplace: real orders, real late deliveries, real one-star reviews. I wanted the same work on
data anyone can download, built the way I would build it at work, with daily loads and checks rather than a
one-off notebook.

---

## Business questions

| Team | Question | Model |
|---|---|---|
| Leadership | How much GMV do we process, in BRL and USD, and how is it trending? | `rpt_gmv_monthly` |
| CRM | Who are our best, new and at-risk customers? | `rpt_customer_rfm` |
| CRM | Do customers come back after their first order? | `rpt_cohort_retention` |
| Finance / CRM | What is a customer worth today and over the next 12 months? | `rpt_customer_ltv` |
| CRM | Who has churned (no order in 180 days)? | `dim_customers.is_churned` |
| Operations | Do we deliver by the promised date, and where do we miss it? | `rpt_delivery_performance_monthly` |
| Customer experience | What drives bad reviews? | `rpt_review_drivers` |
| Marketplace | Which sellers and categories carry the business, and how do they perform? | `rpt_seller_performance`, `rpt_category_monthly` |
| Data platform | Is every source fresh, complete and passing its tests? Which source issues are we living with? | `obs_pipeline_health`, `dq_issue_summary` |

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        OL[Olist Kaggle export<br/>9 CSV files · read-only mount]
        FX[Frankfurter API<br/>ECB BRL→USD · JSON]
    end

    subgraph Ingestion [Python ingestion]
        REL[pipeline/release.py<br/>replays the snapshot day by day]
        LF[load_files.py<br/>checksum · idempotent · schema registry]
        FXC[fx_frankfurter.py<br/>retries · monthly cache]
    end

    subgraph Warehouse [Postgres · database ecommerce · dbt]
        RAW[raw]
        STG[staging]
        INT[intermediate]
        MARTS[core · customers · operations · quality]
        OBS[observability]
    end

    OL --> REL --> LF --> RAW
    FX --> FXC --> LF
    RAW --> STG --> INT --> MARTS --> OBS
    RAW -. ingestion log & schema registry .-> OBS
    MARTS --> PBI[Power BI]
    OBS --> PBI

    AF{{Airflow}} -. orchestrates .-> Ingestion
    AF -. orchestrates .-> Warehouse
```

### Airflow DAG `ecommerce_daily`

```
release_next_day ─► ingest ─┬─ load_files[orders]       (CSV)  ─┐
                            ├─ load_files[order_items]  (CSV)   │
                            ├─ load_files[payments]     (CSV)   │
                            ├─ load_files[reviews]      (CSV)   ├─► dbt_build_staging ─► dbt_build_marts ─► dbt_build_observability ─► health_check
                            ├─ load_files[customers]    (CSV)   │
                            ├─ load_files[catalogs x3]  (CSV)   │
                            └─ load_fx                  (API)  ─┘
```

`ecommerce_bootstrap` releases and loads the history up to a date (default 2018-08-25) and builds everything.

## Sources

| Source | Format | Load pattern | Notes |
|---|---|---|---|
| Orders, order items, payments, customers | CSV, daily extract by purchase date | Checksum-based file loads, latest delivery wins in staging | Orders arrive with their final status (the snapshot has no status history) |
| Reviews | CSV, daily extract by creation date | Same | A review never lands before its order (see design decisions) |
| Products, sellers, category names | CSV catalog snapshot | Loaded once, reloaded only if the file changes | 610 products have no category |
| FX rates | JSON, Frankfurter API, one response per month | Cached per month, retried with backoff, `jsonb` in raw | ECB business days only; carried forward in dbt |

The Kaggle files are **not** in this repository. Download them from
https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce, unzip into any folder and point `OLIST_DIR` in `.env`
at it. Docker mounts the folder read-only; the daily extracts derived from it live in a Docker volume, not in the repo.

## Data model

```mermaid
erDiagram
    dim_customers ||--o{ fct_orders : "customer_unique_id"
    fct_orders ||--|{ fct_order_items : ""
    dim_products ||--o{ fct_order_items : ""
    dim_sellers ||--o{ fct_order_items : ""
    dim_date ||--o{ fct_orders : "purchase_date"
    dim_customers ||--|| rpt_customer_rfm : ""
    dim_customers ||--|| rpt_customer_ltv : ""
```

| Layer | Schema | What happens there |
|---|---|---|
| raw | `raw` | Files as delivered: text columns, the FX response as `jsonb`, plus load metadata |
| staging | `staging` | Typing, de-duplication by latest delivery, JSON flattening. Views |
| intermediate | `intermediate` | Calendar-complete FX, order-level payments/items/reviews, customer order sequence |
| marts | `core`, `customers`, `operations`, `quality` | Facts, dimensions, RFM, cohorts, CLTV, delivery, reviews, data quality catalog |
| observability | `observability` | Freshness vs SLA, volume vs trailing average, schema changes, dbt run and test history, health checks |

`fct_order_items` is incremental (`delete+insert`) on the latest delivery time of the item rows; a check rebuilds
it from scratch and compares row by row.

## Results (history through 2018-08-28)

| | |
|---|---|
| Orders | 99,402 orders from 96,075 customers |
| GMV | R$15.73M = **$4.69M** at the daily ECB rate; average order R$160 |
| FX | BRL moved between $0.240 and $0.329; 218 of 730 calendar days use a carried-forward rate |
| Delivery | **93.2%** of delivered orders arrive by the promised date; 12.5 days on average against 24.4 promised |

What the data says:

* **Late delivery is what makes customers unhappy.** On-time orders score 4.29 with 9% negative reviews; 1-3 days
  late drops to 3.28 (32% negative), 8+ days late to 1.69 (79% negative).
* **Orders split across sellers review badly**: 2.85 average and 47% negative, against 4.12 for single-seller orders.
* **Customers rarely come back.** 3.1% of customers ever place a second order; size-weighted month-1 retention is
  0.48% and stays below 0.4% after that. The simple CLTV model therefore expects only 0.05 further orders in the next
  12 months from a one-time buyer (0.19 from a repeat buyer).
* **59% of customers count as churned** (no order in 180 days), which for a marketplace with this repeat rate is the
  normal state, not an alarm. RFM finds 1,236 champions and 1,651 loyal customers out of 94,979 paying customers.
* **The North-East waits longest**: Maranhão (82.6% on time), Ceará (86.2%) and Bahia (87.8%) are the worst large states.
* Top categories by GMV: health & beauty (R$1.44M), watches & gifts (R$1.30M), bed/bath/table (R$1.24M).

## Data quality

150 dbt checks run on every build (110 data tests plus models and seeds): keys, relationships, accepted values,
integrity tests across layers (items reconcile to orders, every order has an FX rate, cohort sizes add up), and
tests written for the issues the real data has. Known issues warn; a jump past the documented level fails the build.

| Issue found in the Olist data | Affected | Handling |
|---|---|---|
| Carrier pickup recorded before payment approval | 1,359 orders | Kept; warns in the health check (1.4% of orders) |
| Review id shared by several orders | 773 review ids | Grain is review x order; flagged |
| Order with several reviews | 546 orders | Latest review used per order |
| Product without a category | 610 products | Category `unknown` |
| Paid amount differs from items + freight by more than R$1 | 249 orders | Flagged; vouchers and installment interest |
| Review dated before its (canceled) order was placed | 38 in the loaded range, 64 overall | Released with the order instead of before it |
| `delivered` status without a delivery date / delivery date on an undelivered order | 8 / 6 | Flagged |
| Order without payment record | 1 | Flagged, warns |
| Delivered or approved before purchase | 0 | Asserted by a test |

All of them are listed per entity in `quality.dq_order_issues` and summarised in `dq_issue_summary`.

## Observability

| Model | Shows |
|---|---|
| `obs_source_freshness` | Hours since each source last loaded vs the SLA seed (daily, monthly FX, catalogs on change) |
| `obs_ingestion_volume` | Rows per source and day vs the trailing 7-day average |
| `obs_schema_changes` | New CSV columns or JSON key paths after a source's first load |
| `obs_dbt_invocations`, `obs_dbt_model_timings`, `obs_dbt_test_results` | Every dbt run, model duration and test result, from an `on-run-end` hook |
| `obs_pipeline_health` | One row per check with `ok` / `warn` / `error`; the DAG fails on any `error` |

After the bootstrap and three daily runs: 21 checks ok and 5 warnings. One is the carrier-before-approval rate, and
four are low volume on 2018-08-28. The order volume warnings are real: the Olist export thins out at the end of
August 2018 (44 orders that day against a 7-day average of about 125).

## Dashboards

**Built for:** the growth and marketing team. Customer, retention and seller KPIs up front, trends underneath. Every page has the same header: report name, buttons to move between pages, and the date the data runs to.

Power BI report in [powerbi/Ecommerce.pbix](powerbi/Ecommerce.pbix), import mode on the `ecommerce` database (server and
database are parameters).

| Page | What it answers |
|---|---|
| Executive | GMV in BRL and USD, orders, customers, AOV, monthly trend, on-time rate, review score |
| Customers | RFM segments, monthly cohort retention, CLTV, churn |
| Delivery & Reviews | On-time rate by state and month, review score by delivery delay and other drivers |
| Sellers & Products | GMV by category, seller scorecard (volume, on-time, reviews) |
| Pipeline Health | Status board, freshness vs SLA, volume vs 7-day average, dbt runs, data quality issues |

Screenshots (exported from Power BI Desktop):

**Customers**

![Customers](docs/images/customers.png)

**Delivery and reviews**

![Delivery and reviews](docs/images/delivery_and_reviews.png)

**Sellers and products**

![Sellers and products](docs/images/sellers_and_products.png)

**Pipeline health**

![Pipeline health](docs/images/pipeline_health.png)

## Limitations and next steps

- Only 3.1% of customers ever order twice, so RFM frequency carries little signal and the CLTV prediction is
  deliberately simple. On this data, a more complex model would mostly be fitting noise.
- The Kaggle snapshot is replayed as a daily feed. Late corrections to old orders, which a live source would send,
  are not part of the data.
- Reviews are in Portuguese and only the score is used, not the text.

Next steps:

- Topic modelling on review text, to explain low scores that are not about late delivery.
- A delivery-time estimate at checkout, trained on the seller, distance and category.
- Seller churn: which sellers are about to stop selling, and how much GMV goes with them.

## Running it

### With Docker (recommended)

Requirements: Docker Desktop, the Olist files unzipped somewhere on disk.

```bash
cp .env.example .env            # Windows PowerShell: copy .env.example .env, then set OLIST_DIR
docker compose up -d --build
```

* Airflow: http://localhost:8080 (admin / admin)
* Postgres: `localhost:5432`, database `ecommerce` (warehouse / warehouse)

Trigger **`ecommerce_bootstrap`** once (releases and loads the history through 2018-08-25), then unpause
**`ecommerce_daily`** or trigger it by hand: each run releases one more day.

### Without Docker

Requirements: Python 3.12 and Postgres 16 with the credentials in `.env.example`.

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
export OLIST_DIR=/path/to/olist                      # Windows: set OLIST_DIR=C:\path\to\olist
python -m pipeline bootstrap --through 2018-08-25
python -m pipeline daily                             # repeat to move forward one day
```

Other commands: `python -m pipeline reset`, `make lint`, `make test`, `make docs`.

## Repository layout

```
ingestion/          CSV/JSON loader with checksum, ingestion log and schema registry; Frankfurter client
pipeline/           CLI (bootstrap, daily, reset) and the release step that replays the snapshot
airflow/            Dockerfile and DAGs
dbt/
  models/staging/         olist, fx, ops
  models/intermediate/    FX calendar, order aggregates, customer order sequence
  models/marts/           core, customers, operations, quality
  models/observability/   pipeline health
  seeds/                  freshness SLAs
  tests/                  integrity and data quality tests
scripts/            incremental vs full-refresh check, health printout
docs/               design decisions
powerbi/            Power BI report (.pbix)
```

## Stack

Python · Postgres 16 · dbt-core 1.9 · Apache Airflow 2.10 · Docker Compose · GitHub Actions · SQLFluff · Power BI
