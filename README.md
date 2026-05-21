# Real-Time E-commerce Order Analytics Pipeline
### End-to-End Data Engineering Project | Python · Kafka · AWS MSK · AWS Glue · S3 · Athena

---

## Architecture

```
Python Producer → Amazon MSK (Kafka) → AWS Glue Streaming → S3 Bronze
                                                           → S3 Silver (cleaned)
                                                           → S3 Gold  (aggregated)
                                                           → Glue Catalog → Athena SQL
```

## Tech Stack
| Layer | Technology |
|---|---|
| Event Streaming | Apache Kafka (Amazon MSK) |
| Stream Processing | AWS Glue Streaming (PySpark) |
| Batch Processing | AWS Glue ETL (PySpark) |
| Storage | Amazon S3 (Parquet, partitioned) |
| Catalog | AWS Glue Data Catalog |
| Querying | Amazon Athena (SQL) |
| Language | Python 3.9+ |

## Project Structure
```
realtime-order-analytics/
├── producer/
│   └── order_producer.py         # Kafka event producer
├── glue_jobs/
│   ├── glue_bronze_streaming.py  # Streaming → S3 Bronze
│   ├── glue_silver_transform.py  # Bronze → Silver (clean)
│   └── glue_gold_aggregation.py  # Silver → Gold (aggregate)
├── sql/
│   └── athena_queries.sql        # Athena analytics queries
├── utils/
│   └── setup_glue_crawler.py     # Auto-register tables in Glue Catalog
├── config/
│   └── config.yaml               # All configuration (update before running)
├── docs/
│   └── SOP.md                    # Full setup guide
└── requirements.txt
```

## Quick Start
See `docs/SOP.md` for the complete step-by-step setup guide.

```bash
pip install -r requirements.txt
# Configure config/config.yaml with your AWS details
python producer/order_producer.py
```

## Data Flow
- **Bronze**: Raw events from Kafka, written as Parquet every 60 seconds
- **Silver**: Deduplicated, validated, cleaned records (runs every 15 min)
- **Gold**: Pre-aggregated analytics tables (runs every 30 min)
- **Quarantine**: ~5% intentional bad records caught by quality checks
