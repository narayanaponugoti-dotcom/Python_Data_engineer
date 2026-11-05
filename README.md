# Real-Time E-Commerce Order Analytics

A portfolio project demonstrating an end-to-end streaming data pipeline: synthetic order events are published to Kafka, transformed through Bronze/Silver/Gold layers with AWS Glue and Apache Spark, stored as Parquet in Amazon S3, and queried with Amazon Athena.

> **Portfolio/demo project.** AWS resources are optional and may incur charges. Review current AWS pricing, configure least-privilege access, and tear down resources when finished. Do not expose Kafka brokers or AWS credentials to the public internet.

## Architecture

```text
order_producer.py
       │ JSON events
       ▼
Local Kafka (Docker Compose) ──► AWS Glue Streaming job
                                      │
                                      ▼
                              S3 Bronze (Parquet)
                                      │
                              Glue Silver batch job
                           validate · quarantine · dedupe
                                      │
                                      ▼
                              S3 Silver (Parquet)
                                      │
                              Glue Gold batch job
                                      │
                                      ▼
                       S3 Gold aggregates → Athena
```

The repository includes a local Kafka setup, a synthetic producer, Glue job scripts, a crawler utility, and example Athena SQL. AWS deployment requires configuring your own account, network connectivity, IAM role, bucket, and Glue jobs; it is not provisioned automatically by this repository.

## Technology

- Python and `kafka-python` for synthetic event production
- Apache Kafka with Docker Compose for local event streaming
- AWS Glue / PySpark for Bronze, Silver, and Gold processing
- Amazon S3 for Parquet data and streaming checkpoints
- AWS Glue Data Catalog and Amazon Athena for discovery and SQL analytics

## Repository map

| File | Purpose |
|---|---|
| `order_producer.py` | Generates sample order events and publishes to Kafka |
| `diagnose.py` | Checks broker connectivity before running the producer |
| `docker-compose.yml` | Starts local Kafka, ZooKeeper, and Kafka UI |
| `glue_bronze_streaming.py` | Reads Kafka events and writes partitioned Bronze data |
| `glue_silver_transform.py` | Validates, quarantines, deduplicates, and standardizes orders |
| `glue_gold_aggregation.py` | Produces revenue, product, city, and payment aggregates |
| `setup_glue_crawler.py` | Registers Silver and Gold datasets in the Glue Catalog |
| `athena_queries.sql` | Example analytics and data-quality queries |
| `config.yaml` | Local project configuration template; replace placeholders before use |
| `SOP.md` | Setup and deployment notes |

## Quick start: local Kafka and producer

Prerequisites: Docker with Compose support and Python 3.10+.

1. Clone the repository and enter its directory.
2. Create and activate a virtual environment:

   ```bash
   python -m venv .venv
   # macOS/Linux
   source .venv/bin/activate
   # Windows PowerShell
   # .venv\Scripts\Activate.ps1
   ```

3. Install local dependencies and review `config.yaml`:

   ```bash
   python -m pip install -r requirements.txt
   ```

   The sample configuration targets `localhost:9092`. Replace the S3 bucket and Glue role placeholders only if you intend to deploy to AWS. Never commit credentials or private keys.

4. Start the local services and verify connectivity:

   ```bash
   docker compose up -d
   python diagnose.py
   ```

5. Start the event producer:

   ```bash
   python order_producer.py
   ```

Kafka UI is available at <http://localhost:8080>. Stop the producer with `Ctrl+C`, then stop the containers with `docker compose down`.

## AWS deployment

The Glue scripts are intended to run in AWS Glue, where Glue/PySpark libraries are provided by the managed runtime. Before deploying, configure an S3 bucket, Glue execution role with least-privilege permissions, catalog database, job parameters, and a secure route from the Glue job to Kafka. A locally running broker is **not** automatically reachable from AWS Glue. Do not expose an unauthenticated Kafka listener publicly; prefer private networking and authenticated/encrypted connections.

Pass job arguments as documented in each script's `getResolvedOptions` list. Set S3 paths and checkpoint locations to your own bucket. Review overwrite/append behavior, retention, access policies, and costs before running jobs against real data. `setup_glue_crawler.py` uses the AWS credentials and region configured in your environment/AWS CLI; use an IAM role or short-lived credentials rather than embedding access keys.

See [SOP.md](SOP.md) for a high-level deployment checklist and [athena_queries.sql](athena_queries.sql) for sample queries.

## Data quality and outputs

The producer creates synthetic e-commerce orders and injects some invalid records for demonstration. The Silver job tags and quarantines invalid rows, deduplicates by order ID, standardizes fields, and writes curated data. The Gold job creates hourly revenue, product, city/status, and payment-method summaries.

These scripts are educational examples, not a production-ready service. Validate schema assumptions and timestamp formats against your actual inputs before use. Review the jobs for idempotency, incremental processing, observability, retries, and data retention before production deployment.

## Security

- Never commit AWS access keys, private keys, `.env` files, or account-specific credentials.
- If a credential or private key was ever committed, treat it as compromised: revoke/rotate it immediately. Deleting it from the latest version does not remove it from Git history; rewrite history and coordinate force-pushes if you need to purge it.
- Keep Kafka private and authenticated; do not expose broker ports to untrusted networks.
- See [SECURITY.md](SECURITY.md) for reporting and remediation guidance.

## License

No license is currently specified. Unless a license is added, reuse and redistribution rights are not granted by default.
