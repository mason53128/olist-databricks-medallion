# Late Deliveries & Customer Reviews: A Databricks Medallion Pipeline

**Do late deliveries hurt customer reviews, and what predicts a late delivery?**

An end-to-end analytics project on ~100k real e-commerce orders from Olist, a Brazilian online marketplace. Raw CSVs flow through a **bronze → silver → gold medallion architecture** in **Databricks**, with automated data-quality checks at every layer. The pipeline feeds a SQL star schema, a statistical analysis, a leakage-safe machine-learning model, and a **Power BI** dashboard.

**Tools:** Databricks (Unity Catalog, Delta Lake, serverless) · PySpark · SQL · Python (pandas, SciPy, scikit-learn) · Power BI (DAX)

---

## Key findings

**1. Late deliveries cost about 2 stars.** Only **6.8%** of orders arrive late, but those orders average **2.27 stars vs. 4.29** for on-time orders. The damage grows with each step of delay:

| Delivery timing | Orders | Avg review | 1-star reviews |
|---|---:|---:|---:|
| 10+ days early | 61,523 | 4.32 | 6.4% |
| On time to 9 days early | 27,920 | 4.22 | 7.1% |
| 1–3 days late | 1,852 | 3.29 | **25.1%** |
| 4–7 days late | 1,748 | 2.10 | **58.6%** |
| 8+ days late | 2,781 | 1.70 | **69.8%** |

The difference is large, not just statistically significant: a random on-time order has a better review than a random late order **82%** of the time (Mann-Whitney U test).

**2. Sellers matter, but most delays happen after handoff.** When a seller misses its shipping deadline, the order is late **20.8%** of the time vs. **5.4%** when it ships on time, about 4x the risk. But only **~28%** of late orders involve a missed seller deadline. Most delays happen *in transit*, so the bigger opportunity is on the carrier and logistics side.

**3. Geography and timing drive risk.**
- Northeastern states have the most late deliveries: Maranhão (MA) 17.4%, Ceará (CE) 13.8%, Bahia (BA) 12.2%. São Paulo (SP), the largest market with 40k orders, is at 4.5%.
- **Rio de Janeiro (RJ) is the outlier:** it's close to São Paulo yet 12.1% late across 12,350 orders, with lower reviews (3.88 vs. 4.17). Distance doesn't explain it, which points to a carrier or last-mile issue worth investigating.
- Lateness spiked in **Nov 2017** (Black Friday) and **Feb–Mar 2018** (near 20%).

**4. Delivery estimates are very cautious.** **64%** of orders arrive 10+ days *early*, yet early arrival barely improves reviews (4.32 vs. 4.22). Padded estimates may cost conversions at checkout without buying satisfaction.

**5. Late deliveries can only partly be predicted at checkout.** A gradient boosting model flags the riskiest 10% of orders and catches **23% of late deliveries (2.3x random)**, with a ROC AUC of **0.70** vs. **0.46** for a state-based baseline. Most delays aren't visible at purchase time, so bigger gains would need in-transit data such as carrier tracking events.

---

## Dashboard (Power BI)

Three pages, built on the gold star schema with Import mode and DAX measures. All numbers are checked against the SQL results.

| Page | What it shows |
|---|---|
| **Late Deliveries vs Reviews** | KPI cards; average review and 1-star rate by delivery timing, with late buckets highlighted |
| **Where Delays Happen** | Monthly late-rate trend; late rate by customer state (500+ orders); state detail table |
| **Seller Performance** | Scatter of missed-deadline rate vs. late rate per seller (50+ orders); ranked seller table |

![Late Deliveries vs Reviews](images/dashboard_reviews.png)
![Where Delays Happen](images/dashboard_delays.png)
![Seller Performance](images/dashboard_sellers.png)

---

## Architecture

```mermaid
flowchart LR
    A[9 raw CSVs<br/>Olist dataset] --> B[(Bronze<br/>raw text tables<br/>+ audit columns)]
    B --> C[(Silver<br/>typed, deduplicated,<br/>validated tables)]
    C --> D[(Gold<br/>star schema)]
    D --> E[SQL analysis &<br/>stats tests]
    D --> F[Late-delivery<br/>model]
    D --> G[Power BI<br/>dashboard]
```

| Layer | Purpose | Key design choices |
|---|---|---|
| **Bronze** | Faithful copy of the source | Every column kept as text so malformed values can't break ingestion; `_source_file` and `_ingested_at` audit columns |
| **Silver** | Clean, trustworthy tables | Explicit type casting with checks that no values were lost; primary-key and orphan-record checks; derived delivery metrics; reusable `clean_table()` helper |
| **Gold** | Business-ready star schema | Two fact tables at different grains plus four dimensions, built in SQL |

All loads use `CREATE OR REPLACE` / overwrite mode, so every notebook can safely be re-run.

### Gold star schema

```
                 dim_date
                    │
dim_customer ── fact_orders          (1 row per order: lateness, review, totals)
                    │
               fact_order_items ── dim_product
                    │                (1 row per item: price, freight, seller, product)
               dim_seller
```

Order-level facts (lateness, review score) and item-level facts (seller, product, price) are kept in **separate fact tables**. Putting them in one table would double-count reviews on multi-item orders. Item totals are aggregated in CTEs *before* joining, and reconciliation confirms revenue matches exactly at both grains (**R$13,591,643.70**).

---

## Data

[Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) (Kaggle): 9 related tables covering 2016–2018.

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
| geolocation | 1,000,163 | zip-code coordinates (not used) |

---

## Data quality findings

- **Lateness is only defined where it can be measured.** 96,478 orders are `delivered`, but **8 have no delivery date**. `days_late` is calculated for the remaining **96,470** orders. Undelivered orders get null rather than 0, so they never count as "on time."
- **Duplicate reviews.** 99,224 review rows cover only 98,673 orders, and some review IDs appear on several orders. The pipeline keeps the most recent review per order with a `ROW_NUMBER()` window function.
- **768 orders have no review.** They're kept with left joins so delivery statistics don't silently lose them.
- **775 orders have no line items.** 767 of them (99%) are `unavailable` or `canceled`, meaning they were never fulfilled. That's expected business behavior, not a pipeline bug.
- **Impossible timestamps.** 2 orders show a carrier handoff before the purchase date. They're documented here and kept, since they don't materially affect results.
- **Source typos and gaps.** Misspelled source columns (`product_name_lenght`) are corrected. Two categories (`pc_gamer`, `portateis_cozinha_e_preparadores_de_alimentos`) have no English translation and fall back to the Portuguese name.
- **Customer identity.** `customer_id` is unique per *order*; `customer_unique_id` identifies the actual person.

**Checks built into the pipeline:** source row counts, no values lost when converting types, unique primary keys (including composite keys), no orphan records, valid review range (1–5), and revenue reconciliation across fact tables.

---

## Delivery metrics

| Column | Definition |
|---|---|
| `days_late` | Delivered date − estimated date (only for measurable delivered orders) |
| `is_late` | `days_late > 0` |
| `seller_handling_days` | Purchase → handed to carrier |
| `carrier_transit_days` | Handed to carrier → customer delivery |
| `seller_missed_ship_deadline` | Carrier handoff after the seller's `shipping_limit_date` (gold, item level) |

---

## Model: predicting late deliveries at checkout

| | ROC AUC | Late orders caught in riskiest 10% |
|---|---:|---:|
| Baseline (customer state's historical late rate) | 0.456 | 9% |
| **Gradient boosting** (scikit-learn) | **0.697** | **23%** |

**How it avoids misleading results:**
- **No data leakage.** It only uses information known at checkout, such as the promised delivery window, order size and value, freight, product category, and customer and seller state. Post-purchase fields like transit time and review score are excluded.
- **Time-based split.** It trains on orders up to May 2018 and tests on later ones, rather than shuffling randomly.
- **The right metrics for rare events.** With only 6.8% of orders late, accuracy would be misleading, so it reports AUC and catch rate.
- **A baseline for comparison,** plus permutation importance measured on the test set.

**Experiment:** adding a leakage-safe seller track record (each seller's late rate using *only* deliveries completed before the order was placed), with features selected on a separate validation period, gave AUC **0.678**. It didn't improve on the original model. That's consistent with Finding 2: seller behavior explains only a small share of lateness. The original model, designed before seeing any test results, is reported as the main result.

**Strongest signal:** the promised delivery window. On its own it has a weak relationship with lateness (only 35+ day promises are clearly safer at 3.6% late). The model uses it *in combination with* destination, since the same promise is generous for São Paulo and tight for Maranhão.

---

## Limitations

- **Right-censoring:** the data ends in late 2018 and only delivered orders are measurable, so late orders placed near the end may not have arrived yet. That makes the most recent period look better than it was.
- **Distribution shift:** the late rate fell from 7.6% (train period) to 3.5% (test period), so the model was evaluated on a different situation from the one it learned on.
- **Multi-seller orders:** order lateness is attributed to every seller in the order. Seller-deadline flags separate seller-caused delays where possible.
- Review scores are taken as given. Some low reviews may reflect product issues unrelated to delivery.

---

## Repository structure

```
├── 01_bronze_ingest      # Load raw CSVs from a Unity Catalog volume into bronze Delta tables
├── 02_silver             # Clean, type, deduplicate and validate; reusable clean_table() helper
├── 03_gold               # Star schema in SQL: 2 fact tables + 4 dimensions, reconciliation checks
├── 04_analysis           # Lateness vs reviews, Mann-Whitney test, seller/state breakdowns
├── 05_model              # Leakage-safe, time-validated late-delivery model
├── images/               # Dashboard screenshots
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
4. Run the notebooks in order: `01_bronze_ingest` → `02_silver` → `03_gold` → `04_analysis` → `05_model`.
5. **Dashboard:** in Power BI Desktop, use **Get data → Azure Databricks** (this connector works for Databricks on any cloud) with your SQL warehouse's hostname and HTTP path and a personal access token, in **Import** mode. Load the 6 gold tables and relate them as in the star schema above.

---

## Roadmap

- [x] Bronze ingestion with audit columns
- [x] Silver cleaning and data-quality checks
- [x] Gold star schema in SQL
- [x] Analysis: impact of late delivery on reviews
- [x] Model: predict late deliveries at checkout
- [x] Power BI dashboard


---

*Built by [Mason Mikolajczak](https://www.masonmikolajczak.com/) · [LinkedIn](https://www.linkedin.com/in/mason-mikolajczak)*
