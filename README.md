# Retail Data Engineering Pipeline

**Databricks · PySpark · Spark SQL · Delta Lake · Unity Catalog**

An end-to-end batch data pipeline that ingests, validates, cleans, and transforms four retail CSV datasets into reliable analytical outputs using Databricks and Delta Lake.

## Pipeline at a glance

| Layer | Purpose | Verified output |
|---|---|---|
| **Bronze** | Raw ingestion into Delta tables | 146,133 records across 4 datasets |
| **Silver** | Deduplication, validation, cleaning, and quarantine | 145,133 clean records; 738 quarantined |
| **Gold** | Business-level aggregations | Daily Sales: 365 daily records, 35,907 completed orders, 6,420,369.71 net sales |

## Architecture

```mermaid
flowchart LR
    SRC["Source CSVs<br/>4 datasets · 146,133 records"]
    BRZ["Bronze · Delta<br/>Raw ingestion<br/>146,133 records"]
    SLV["Silver · Delta<br/>Deduplicated · validated · cleaned<br/>145,133 records"]
    QUAR["Silver quarantine<br/>738 records"]
    GLD["Gold · Delta<br/>Business aggregations"]

    SRC --> BRZ --> SLV --> GLD
    SLV -. "Validation failures" .-> QUAR
```

- **Bronze** preserves the source records in Delta tables.
- **Silver** removes exact duplicates, applies data-quality rules, and routes invalid records to quarantine.
- **Gold** aggregates Silver data into business-ready metrics.

## Datasets and record reconciliation

| Dataset | Bronze records | Duplicates removed | Quarantined | Silver records |
|---|---:|---:|---:|---:|
| Customers (`customers.csv`) | 5,012 | 12 | 0 | 5,000 |
| Products (`products.csv`) | 1,000 | 0 | 0 | 1,000 |
| Orders (`orders.csv`) | 50,100 | 100 | 230 | 49,770 |
| Order Items (`order_items.csv`) | 90,021 | 150 | 508 | 89,363 |
| **Total** | **146,133** | **262** | **738** | **145,133** |

The counts reconcile exactly: 146,133 Bronze records − 262 duplicate records − 738 quarantined records = 145,133 Silver records.

## Verified Gold result — Daily Sales

| Metric | Value |
|---|---:|
| Reporting period | January 1 – December 31, 2025 |
| Daily records | 365 |
| Completed orders | 35,907 |
| Net sales | 6,420,369.71 (6.42M) |
| Average order value | 178.81 |

The verified Daily Sales output covers every day in the 2025 reporting period. Average order value is calculated as net sales divided by completed orders.

## Technology stack

| Technology | Role |
|---|---|
| Databricks Free Edition | Workspace and compute |
| Apache Spark / PySpark | Batch data processing |
| Spark SQL | Data validation, transformations, and aggregations |
| Delta Lake | Storage format for the Bronze, Silver, and Gold layers |
| Unity Catalog | Catalog and data governance |
| Python | Pipeline implementation in notebooks |

## Implementation status

| Component | Status | Evidence |
|---|---|---|
| Bronze ingestion | Implemented | 4 Delta tables; 146,133 raw records |
| Silver cleaning, validation, deduplication, and quarantine | Implemented | 145,133 clean records; 738 quarantined |
| Gold business aggregations | Implemented | Daily Sales verified: 365 rows, 35,907 completed orders, 6,420,369.71 net sales |
| Detailed documentation | In progress | README completed; detailed documents planned below |

### Not claimed in this version

The following are not implemented or verified in the current scope: streaming ingestion, workflow orchestration, automated tests and CI/CD, BI dashboards, and alerting/monitoring.

The source data is synthetic and was generated for learning and portfolio purposes. It does not represent real customers or transactions.

## Documentation roadmap

| File |                         Purpose                                     | Status |
|---   |---                                                                  |---     |
| `README.md` | Project overview, architecture summary, and verified results | Complete |
| `docs/architecture.md` | Detailed pipeline architecture and layer boundaries | Planned |
| `docs/data-ingestion.md` | Bronze ingestion process and input schemas | Planned |
| `docs/data-quality.md` | Silver validation rules, deduplication, and quarantine | Planned |
| `docs/data-transformation.md` | Gold transformation logic and business metrics | Planned |
| `docs/data-model.md` | Tables, schemas, keys, and relationships | Planned |
| `docs/decisions.md` | Engineering decisions, trade-offs, and challenges | Planned |
