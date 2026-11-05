# Real-Time Order Analytics — setup and deployment checklist

This project is a learning/portfolio demonstration, not a production deployment recipe. AWS prices and free-tier eligibility change; check current pricing and set budget alerts before creating resources. Never assume a cloud workload is free.

## Local development

1. Install Docker with Compose and Python 3.10+.
2. From the repository root, install dependencies: `python -m pip install -r requirements.txt`.
3. Start local Kafka: `docker compose up -d`.
4. Check the broker: `python diagnose.py`.
5. Produce sample orders: `python order_producer.py`.
6. Stop the producer with Ctrl+C and stop containers with `docker compose down`.

The producer reads `config.yaml` relative to the script. Its default broker is local Kafka. The configuration contains placeholders for AWS resources and does not contain usable credentials.

## AWS deployment checklist

AWS setup is account-specific and is not automated here. Before running any job:

- Create a private S3 bucket and a Glue execution role scoped to the required bucket, catalog, and logging resources.
- Set the bucket, region, role ARN, S3 paths, and Glue job arguments to values for your own environment.
- Upload the Glue scripts to a private S3 location and configure the required Glue runtime and job parameters.
- Provide secure network connectivity from Glue to Kafka. A local `localhost` broker cannot be reached by Glue. Avoid public unauthenticated Kafka endpoints; use private networking and TLS/SASL where appropriate.
- Configure checkpoints for the streaming job and review the jobs' write modes, partitioning, retention, and recovery behavior.
- Run the crawler utility only after creating the target resources and verifying AWS CLI/IAM access. It loads `config.yaml` from the repository directory.
- Query cataloged tables with the examples in `athena_queries.sql` after setting Athena's results location.
- Monitor CloudWatch logs, S3 storage, Glue DPU usage, Athena scanned data, and billing. Stop jobs and remove resources when finished.

The Glue scripts require the AWS Glue managed runtime, which supplies Glue and Spark libraries; local `requirements.txt` is for the producer and crawler utilities only.

## Security and cleanup

Do not put access keys, private keys, personal IP addresses, or account-specific connection details in tracked files or documentation. Use IAM roles or short-lived credentials. Keep local secrets in ignored files and review `git status` before committing.

If a secret or key has ever been committed, revoke/rotate it immediately. Removing it in a new commit does not purge repository history or copies. History cleanup needs a coordinated history rewrite and still cannot make an exposed credential safe again.

For local cleanup: `docker compose down`. For AWS, stop Glue jobs and delete demo resources only after confirming they are no longer needed and no retained data is required.
