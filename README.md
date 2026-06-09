# Formula 1 Data Engineering Project

Medallion Architecture (Bronze → Silver → Gold) on **Databricks Free Edition**.

## Architecture

```
CSV Files (DBFS)
     ↓
[01_bronze_ingestion]  → Bronze Delta Tables (raw, immutable)
     ↓
[02_silver_transformations] → Silver Delta Tables (cleaned, validated)
     ↓
[03_gold_aggregations] → Gold Delta Tables (aggregated, analytics-ready)
     ↓
[04_analytics_queries] → Dashboards & Insights
```

## Dataset

- **Source**: [Kaggle F1 Dataset](https://www.kaggle.com/datasets/rohanrao/formula-1-world-championship-1950-2024) (1950–2024)
- **Tables**: circuits, drivers, constructors, races, results, lap_times, pit_stops, qualifying, seasons, status

## Notebooks (Run in Order)

| # | Notebook | Layer | Description |
|---|----------|-------|-------------|
| 0 | `00_setup_data` | Setup | Create databases, upload data instructions |
| 1 | `01_bronze_ingestion` | Bronze | CSV → Delta tables with defined schemas |
| 2 | `02_silver_transformations` | Silver | Clean, deduplicate, add derived columns |
| 3 | `03_gold_aggregations` | Gold | Driver standings, constructor standings, race results |
| 4 | `04_analytics_queries` | Analytics | SQL queries for insights |

## How to Use on Databricks Free Edition

1. Download F1 dataset from Kaggle
2. Create a new Databricks Community Edition workspace
3. Upload CSV files via **Data → Add Data → Upload File**
4. Import these notebooks (.py files) into Databricks
5. Run `00_setup_data` → `01_bronze_ingestion` → `02_silver_transformations` → `03_gold_aggregations` → `04_analytics_queries`

## Gold Layer Tables

- `f1_gold.driver_standings` — Yearly driver points, wins, podiums
- `f1_gold.constructor_standings` — Yearly constructor points, wins
- `f1_gold.race_results` — Race-level results with driver/constructor/circuit details
- `f1_gold.dominant_drivers` — All-time driver statistics
