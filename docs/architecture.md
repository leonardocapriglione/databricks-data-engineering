# Architecture

```
 synthetic CSVs ──► BRONZE ──► SILVER ──────────► GOLD
 (customers,        raw +       typed, deduped,     daily_revenue
  orders)           metadata    validated           customer_summary
                                   │
                                   └──► orders_quarantine (rejected rows + reason)
```

## Layers

| Layer | Purpose | Tables |
| --- | --- | --- |
| Bronze | Land data as-is (all strings) with `_ingested_at` and `_source_file` | `customers`, `orders` |
| Silver | Cast types, trim/normalize, keep latest record per key, quarantine invalid rows | `customers`, `orders`, `orders_quarantine` |
| Gold | Business aggregates for analytics consumers | `daily_revenue`, `customer_summary` |

## Design decisions

- **Bronze keeps raw strings** so malformed values are never lost at ingestion.
- **Quarantine instead of drop**: every rejected order is stored with a `reject_reason`, which makes data issues visible and auditable.
- **Latest record wins**: duplicates are resolved by `updated_at`, then `_ingested_at`.
- **Revenue definition lives in Gold**: only `completed` orders count as revenue.
- **Storage abstraction** (`medallion/io.py`): identical transformation code runs on local Parquet files or on Delta tables in Unity Catalog.

## Unity Catalog layout

One catalog (`case_study`) with one schema per layer (`bronze`, `silver`, `gold`). See `sql/00_unity_catalog_setup.sql` for the example access model (engineers write, analysts read Gold only).
