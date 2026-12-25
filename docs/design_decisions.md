# Design decisions

Notes on the choices behind the project, and on the problems found while building it.

## Sources

### Replaying a snapshot as a daily feed
Olist publishes one end-state export. Loading it once would leave nothing for incremental models,
freshness or volume checks to do, so `pipeline/release.py` writes it out as daily extracts: orders purchased
that day with their customers, items and payments, and reviews created that day. Catalogs are released once.
The cost is that an order arrives with its final status; there is no history of status changes to replay.
In a real deployment the release step is removed and the loaders pick up whatever the source drops.

### The Kaggle files never enter the repo
`OLIST_DIR` points at the unzipped download and is mounted read-only. The daily extracts derived from it go to
a Docker volume (`ecommerce-landing`), not to `data/` inside the project, and `*.csv` is ignored except for seeds.

### A review cannot arrive before its order
The first bootstrap failed a relationship test: 21 reviews pointed to orders that had not been released yet.
They were not late orders: 64 reviews in the snapshot are dated before their order was placed, all on canceled
orders. The release step now lands a review on the later of its creation date and its order's purchase date,
and `dq_order_issues` keeps the 64 visible as `review_before_purchase`.

### FX from a public API
Frankfurter serves ECB reference rates without a key. Rates are fetched per calendar month: a month that is
fully in the past is downloaded once and read from the landing cache afterwards; responses are written with
sorted keys so an unchanged response has an unchanged checksum and is skipped by the loader. Transient errors
(5xx, 429, timeouts) are retried with exponential backoff; other 4xx fail at once.

Two details of the API mattered:

* A range that starts on a non-business day begins at the previous business day, so consecutive months overlap.
  `stg_fx__rates` keeps the latest load per date.
* ECB publishes on business days only, while orders happen every day. `int_fx__daily_rates` carries the last
  rate forward on an integer date spine (218 of 730 days), and a test fails if a carried rate is more than five
  days old, which would mean the API stopped returning data rather than a weekend.

The schema registry records JSON key paths with dates collapsed (`rates.*.USD`); otherwise every new day would
look like a schema change.

## Modelling

### Customer identity
Olist issues a new `customer_id` for every order; the person is `customer_unique_id`. Everything about customers
(RFM, cohorts, CLTV, churn) is keyed on the unique id. Using `customer_id` would show a 0% repeat rate.

### RFM with fixed frequency scores
97% of customers order once. Quintiles on frequency would split identical one-order customers into different
scores by tie-breaking, so frequency is scored on order counts (1 order = 1, 2 = 3, 3 = 4, 4+ = 5). Recency and
monetary use quintiles.

### A deliberately simple CLTV prediction
Historical CLTV is what a customer paid. The 12-month prediction is average order value x expected further orders,
learned from customers who had a full year to come back: one-order customers from the 12 months after a first
order, repeat customers from the 12 months after a second order. A first version split the training set by
"has ever repeated", which gives one-order customers zero expected orders by construction; anchoring on the order
number fixed that. With a 3% repeat rate a probabilistic model (BG/NBD) would add little here.

### GMV definition
GMV is item price plus freight on orders that were not canceled or unavailable, converted at the rate of the
purchase date. Paid amounts are kept separately: 249 orders were paid a different amount than items + freight
(vouchers, installment interest), and that difference is a data quality flag, not a GMV adjustment.

### Incremental fact on the latest delivery
`fct_order_items` is incremental (`delete+insert` on order and item number) with the watermark on the latest
`_loaded_at` of the item rows, the same pattern as the payments project: a re-delivered file moves the watermark,
so changed rows are reprocessed without a lookback window. `scripts/check_incremental_matches_full.py` rebuilds the
model from scratch and compares: after the bootstrap and three daily runs, 112,633 rows on both sides, 0 differing.

## Testing

### Tests that fit the real data
Generic `not_null` / `unique` tests would either fail forever on Olist or be switched off. The known issues
are tested with `warn_if: >0` and an `error_if` threshold above the count in the full snapshot: today they warn,
a broken extract that multiplies them fails the build. Rules the data actually satisfies (no delivery or approval
before purchase) are asserted as errors. A catalog test fails if any documented issue type stops being detected,
which would mean a rule silently stopped matching.

### Data quality in the health check
`dq_issue_summary` feeds `obs_pipeline_health`: an issue type is `warn` above 1% of orders and `error` above 5%.
Carrier pickups recorded before payment approval (1.4%) are the one standing warning.

## Operations

### Volume warnings at the end of the data
After the daily runs, four volume checks warn on 2018-08-28: 44 orders against a 7-day average of about 125.
That is the dataset, not the pipeline: the Olist export thins out at the end of August 2018 and has only
16 orders in September and 4 in October. The check is doing its job.

### Landing volume permissions
The Airflow containers run as uid 50000, and a fresh named volume is owned by root. The image creates
`/opt/landing` owned by airflow, and Docker copies that ownership into a new named volume on first mount, so no
init step has to run as root.
