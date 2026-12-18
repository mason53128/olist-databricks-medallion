# Late Deliveries & Customer Reviews: A Databricks Medallion Pipeline

**Do late deliveries hurt customer reviews, and what predicts a late delivery?**

An end-to-end analytics project on ~100k real e-commerce orders from Olist, a Brazilian online marketplace. Raw CSVs flow through a **bronze → silver → gold medallion architecture** in **Databricks**, with automated data-quality checks at each layer. The result feeds a star schema, a late-delivery prediction model, and a dashboard.

> 🚧 **Status:** Bronze and silver layers are complete. Gold layer, analysis, model and dashboard are in progress.

**Tools:** Databricks (Unity Catalog, Delta Lake, serverless) · PySpark · SQL · Python

---

## Architecture

```mermaid
flowchart LR
    A[9 raw CSVs<br/>Olist dataset] --> B[(Bronze<br/>raw text tables<br/>+ audit columns)]
    B --> C[(Silver<br/>typed, deduplicated,<br/>validated tables)]
    C --> D[(Gold<br/>star schema)]
    D --> E[Analysis &<br/>late-delivery model]
    D --> F[Dashboard]
```

| Layer | Purpose | Key design choices |
|---|---|---|
| **Bronze** | Faithful copy of the source | Every column kept as text so malformed values can't break ingestion; `_source_file` and `_ingested_at` audit columns for traceability |
| **Silver** | Clean, trustworthy tables | Explicit type casting with checks that no values were lost; primary-key and orphan-record checks; derived delivery metrics |
| **Gold** | Business-ready star schema | *In progress* |

All loads use overwrite mode and `IF NOT EXISTS`, so every notebook can safely be re-run.

---

## Data

[Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (Kaggle): 9 related tables covering orders from 2016–2018.

| Table | Rows | Grain |
|---|---:|---|
| orders | 99,441 | one per order |
| order_items | 112,650 | one per item in an order |
| order_payments | 103,886 | one per payment |
| order_reviews | 99,224 → **98,673** after deduplication | one per order |
| customers | 99,441 | one per order's customer record |
| sellers | 3,095 | one per seller |
| products | 32,951 | one per product |
| category_translation | 71 | Portuguese → English category names |
| geolocation | 1,000,163 | zip-code coordinates (not yet used) |

---

## Data quality findings

Data-quality issues found and handled in the silver layer:

- **Lateness is only defined for orders that can be measured.** 96,478 orders are marked `delivered`, but **8 of them have no delivery date**. `days_late` is calculated for the remaining **96,470** orders. Canceled or undelivered orders get null rather than 0, so they don't count as "on time."
- **Duplicate reviews.** The reviews table has 99,224 rows but only 98,673 unique orders, and the same review ID appears on multiple orders. The pipeline keeps the most recent review per order using a `ROW_NUMBER()` window function.
- **768 orders have no review at all.** They are kept through left joins so they aren't silently dropped from delivery statistics.
- **Impossible timestamps.** 2 orders show a carrier handoff before the purchase date. They're kept and documented here because they don't materially affect results.
- **Source typos and gaps.** Column names misspelled in the source (`product_name_lenght`) are corrected. Two product categories (`pc_gamer`, `portateis_cozinha_e_preparadores_de_alimentos`) have no English translation and fall back to the Portuguese name.
- **Customer identity.** `customer_id` is unique per *order*; `customer_unique_id` identifies the actual person. Any repeat-purchase analysis must use the latter.

Checks built into the pipeline:
- Row counts verified against the source at ingestion
- No values lost when converting text to timestamps, integers or decimals
- Unique primary keys, including composite keys such as `(order_id, order_item_id)`
- No orphan records (every order item matches a real order)
- Review scores within the valid 1–5 range

---

## Delivery metrics (silver `orders`)

| Column | Definition |
|---|---|
| `days_late` | Delivered date − estimated date (only for measurable delivered orders) |
| `is_late` | `days_late > 0` |
| `total_delivery_days` | Purchase → customer delivery |
| `seller_handling_days` | Purchase → handed to carrier |
| `carrier_transit_days` | Handed to carrier → customer delivery |

Splitting delivery time into seller handling and carrier transit makes it possible to tell **who** is causing a delay, not just whether one happened.

---

## Repository structure

```
├── 01_bronze_ingest    # Load raw CSVs from a Unity Catalog volume into bronze Delta tables
├── 02_silver           # Clean, type, deduplicate and validate; reusable clean_table() helper
└── README.md
```

## How to reproduce

1. Create a free [Databricks Free Edition](https://www.databricks.com/learn/free-edition) workspace.
2. In the SQL editor, create the schemas and a volume:
   ```sql
   CREATE SCHEMA IF NOT EXISTS workspace.bronze;
   CREATE SCHEMA IF NOT EXISTS workspace.silver;
   CREATE SCHEMA IF NOT EXISTS workspace.gold;
   CREATE VOLUME IF NOT EXISTS workspace.bronze.raw_files;
   ```
3. Download the dataset from Kaggle and upload the 9 CSVs to `/Volumes/workspace/bronze/raw_files/brazilian-ecommerce-dataset/`.
4. Run `01_bronze_ingest`, then `02_silver`.

---

## Roadmap

- [x] Bronze ingestion with audit columns
- [x] Silver cleaning and data-quality checks
- [ ] Gold star schema (fact and dimension tables in SQL)
- [ ] Analysis: impact of late delivery on review scores
- [ ] Model: predict late deliveries and identify their drivers
- [ ] Dashboard
- [ ] Scheduled job running bronze → silver → gold in order

---

*Built by [Mason Mikolajczak](https://www.masonmikolajczak.com/) · [LinkedIn](https://www.linkedin.com/in/mason-mikolajczak)*
