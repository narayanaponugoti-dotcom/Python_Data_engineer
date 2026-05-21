# SOP — Real-Time Order Analytics Pipeline
## FREE TIER Setup Guide | Local Kafka + AWS Free Tier

---

## COST BREAKDOWN (What you pay)

| Service | Free Tier | Cost |
|---|---|---|
| Local Kafka (Docker) | Runs on your machine | FREE forever |
| ngrok | Free plan, 1 tunnel | FREE |
| AWS S3 | 5 GB storage, 20K GET, 2K PUT/month | FREE |
| AWS Glue | 1 million DPU-seconds/month | FREE (dev usage) |
| Amazon Athena | 5 GB queries/month | FREE |
| AWS Glue Crawler | Included in Glue free tier | FREE |

**Total AWS cost for this project: $0** (within free tier limits)

---

## ARCHITECTURE (Free Tier Version)

```
[Your Machine]                        [AWS Cloud — Free Tier]
──────────────────────                ──────────────────────────────────────
Docker Kafka (local)
  └── topic: orders-raw
        │
        │  exposed via ngrok (free)
        │  OR EC2 t2.micro (free tier)
        ▼
  Public URL (ngrok)  ─────────────►  AWS Glue Streaming Job
  e.g: 0.tcp.ngrok.io:15432          (glue_bronze_streaming.py)
                                              │
                                              ▼
                                       S3 Bronze Layer
                                       /bronze/orders/
                                              │
                                       Glue Trigger (15 min)
                                              ▼
                                       Glue Silver Job
                                       (clean + validate)
                                              │
                                       Glue Trigger (30 min)
                                              ▼
                                       Glue Gold Job
                                       (aggregate tables)
                                              │
                                       Glue Crawler
                                              ▼
                                       Glue Data Catalog
                                              │
                                       Amazon Athena (SQL)
```

---

## PREREQUISITES — Install These First

### 1. Docker Desktop
```
Download: https://www.docker.com/products/docker-desktop/
Install and start Docker Desktop.
Verify: docker --version
```

### 2. ngrok (free account)
```
1. Go to: https://ngrok.com  → Sign up (free)
2. Download ngrok for Windows/Mac/Linux
3. Run the auth command shown on ngrok dashboard:
   ngrok config add-authtoken YOUR_TOKEN
4. Verify: ngrok --version
```

### 3. Python + dependencies
```bash
pip install -r requirements.txt
# Installs: kafka-python, boto3, pyyaml
```

### 4. AWS CLI
```bash
# Install: https://aws.amazon.com/cli/
aws configure
# Enter your Access Key, Secret Key, region (ap-south-1), output (json)
```AKIAVDGPSFUSLDLJO44D 

---

## PHASE 1 — START LOCAL KAFKA (Your Machine)

**What:** Runs Kafka + Zookeeper in Docker containers on your laptop. FREE.

### Step 1: Start Kafka with Docker
```bash
# From project root folder (where docker-compose.yml is):
docker-compose up -d

# Verify containers are running:
docker ps
# You should see: zookeeper, kafka, kafka-ui
```

### Step 2: Verify Kafka UI (optional but helpful)
```
Open browser → http://localhost:8080
You should see the Kafka UI dashboard.
The topic "orders-raw" will appear here once producer runs.
```

### Step 3: Manually create topic (optional — auto-created on first message)
```bash
docker exec -it kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --create \
  --topic orders-raw \
  --partitions 3 \
  --replication-factor 1
```

---

## PHASE 2 — EXPOSE KAFKA TO AWS GLUE (via ngrok)

**Why:** AWS Glue runs in the cloud and cannot see your localhost:9092.
ngrok creates a secure public tunnel → Glue can reach your local Kafka.

### Step 1: Start ngrok tunnel
```bash
# Open a NEW terminal window (keep it open while project runs):
ngrok tcp 9092
```

You will see output like:
```
Forwarding  tcp://0.tcp.ngrok.io:15432  →  localhost:9092
```

### Step 2: Copy the ngrok address
```
From the output above, copy: 0.tcp.ngrok.io:15432
(Your port number will be different each time you restart ngrok)
```

### Step 3: Update config.yaml
```yaml
kafka:
  broker: "0.tcp.ngrok.io:15432"   # paste YOUR ngrok address here
```

> ⚠️ IMPORTANT: ngrok URL changes every time you restart it.
> Update config.yaml and Glue job parameters whenever you restart ngrok.

---

## PHASE 2B — ALTERNATIVE: EC2 t2.micro Kafka (Permanent Free Option)

Use this if you don't want to keep ngrok running. EC2 t2.micro is always free.

### Step 1: Launch EC2 instance
```
AWS Console → EC2 → Launch Instance
  Name           : kafka-server
  AMI            : Amazon Linux 2023 (free tier eligible)
  Instance type  : t2.micro  ✓ Free tier eligible
  Key pair       : Create new → download .pem file
  Security group : Create new with these inbound rules:
    Port 22   → My IP (SSH access)
    Port 9092 → My IP (Kafka access)
    Port 9092 → Glue security group (for Glue job access)
→ Launch
```
ssh -i C:\Users\naray\OneDrive\Desktop\ETL_prject\aws\Creation_of_key_pair.pem ec2-user@3.108.56.34

ssh -i your-key.pem ec2-user@YOUR-EC2-PUBLIC-IP
### Step 2: Install Docker on Eo2
```bash
# SSH into EC2:
ssh -i Creation_of_key_pair.pem ec2-user@13.206.121.1
3.108.56.34
13.206.121.1
# Install Docker:
sudo yum update -y
sudo yum install docker -y
sudo service docker start
sudo usermod -a -G docker ec2-user

# Install Docker Compose:
sudo curl -L "https://github.com/docker/compose/releases/download/v2.24.0/docker-compose-linux-x86_64" -o /usr/local/bin/docker-compose

sudo chmod +x /usr/local/bin/docker-compose

# Verify installation:
docker-compose --version
```
## to copy the key to ec2
scp -i Creation_of_key_pair.pem ec2-user@3.108.56.34:/home/ec2-user/
used to debug  : ssh -v -i Creation_of_key_pair.pem ec2-user@13.206.121.1
final 2 scp -i Creation_of_key_pair.pem Creation_of_key_pair.pem ec2-user@13.206.121.1:/home/ec2-user/
### Step 3: Copy and run docker-compose on EC2
```bash
# Copy docker-compose.yml to EC2:
scp -i your-key.pem docker-compose.yml ec2-user@YOUR-EC2-IP:~/
scp -i Creation_of_key_pair.pem docker-compose.yml ec2-user@13.206.121.1:~/
ssh -i Creation_of_key_pair.pem ec2-user@13.206.121.1
# SSH in and start Kafka:
ssh -i Creation_of_key_pair.pem ec2-user@YOUR-EC2-IP
docker-compose up -d
```
## 13.206.121.1
### Step 4: Update config.yaml
```yaml
kafka:
  broker: "YOUR-EC2-PUBLIC-IP:9092"
```

---

## PHASE 3 — AWS S3 SETUP

### Step 1: Create S3 bucket
```
AWS Console → S3 → Create Bucket
  Bucket name       : ecommerce-analytics-yourname-2025
  Region            : ap-south-1
  Block all public  : ON (default)
→ Create Bucket
```

### Step 2: Create folders inside the bucket
```
Inside your bucket → Create folder (one by one):
  bronze/
  silver/
  gold/
  quarantine/
  checkpoints/
  glue-scripts/
  athena-results/
```

### Step 3: Update config.yaml
```yaml
aws:
  s3_bucket: "ecommerce-analytics-yourname-2025"
```

---

## PHASE 4 — IAM ROLE FOR GLUE

### Step 1: Create IAM Role
```
AWS Console → IAM → Roles → Create Role
  Trusted entity : AWS Service → Glue
  Add permissions:
    ✔ AmazonS3FullAccess
    ✔ AWSGlueServiceRole
    ✔ CloudWatchLogsFullAccess
  Role name: GlueServiceRole
→ Create Role
```

### Step 2: Copy Role ARN
```
IAM → Roles → GlueServiceRole → copy ARN
Example: arn:aws:iam::123456789012:role/GlueServiceRole
role arn :arn:aws:iam::350475136292:role/Ecommerce_Glue_sevice_role
```

### Step 3: Update config.yaml
```yaml
aws:
  glue_role_arn: "arn:aws:iam::123456789012:role/GlueServiceRole"
```

---

## PHASE 5 — UPLOAD GLUE SCRIPTS TO S3

```bash
# From project root:
aws s3 cp C:\Users\naray\OneDrive\Desktop\ETL_prject\aws\glue_bronze_streaming.py  s3://ecommerce-analytics-satya-2026/bronze_layer/
aws s3 cp C:\Users\naray\OneDrive\Desktop\ETL_prject\aws\glue_silver_transform.py  s3://ecommerce-analytics-satya-2026/silver_layer/
aws s3 cp glue_jobs/glue_gold_aggregation.py  s3://your-bucket/glue-scripts/
aws s3 cp C:\Users\naray\OneDrive\Desktop\ETL_prject\aws\glue_gold_aggregation.py  s3://ecommerce-analytics-satya-2026/gold_layer/
# Verify:
aws s3 ls s3://your-bucket/glue-scripts/
```

---

## PHASE 6 — CREATE AWS GLUE JOBS (3 jobs)

### Job 1: Bronze Streaming (runs continuously)
```
AWS Console → AWS Glue → ETL Jobs → Spark Script Editor → Create
  Job name        : bronze-streaming-job
  Type            : Spark Streaming
  Glue version    : Glue 4.0
  IAM Role        : GlueServiceRole
  Script location : s3://your-bucket/glue-scripts/glue_bronze_streaming.py
  Worker type     : G.1X
  Workers         : 2

Advanced → Job parameters → Add:
  Key                    Value
  --kafka_broker         localhost:9092   ← your local Kafka broker
  --kafka_topic          orders-raw
  --s3_bronze_path       s3://your-bucket/bronze/orders/
  --s3_checkpoint_path   s3://your-bucket/checkpoints/bronze/

→ Save
```

### Job 2: Silver Transform (batch)
```
Job name        : silver-transform-job
Type            : Spark (batch)
Glue version    : Glue 4.0
IAM Role        : GlueServiceRole
Script          : s3://your-bucket/glue-scripts/glue_silver_transform.py
Worker type     : G.1X
Workers         : 2

Job parameters:
  --s3_bronze_path      s3://your-bucket/bronze/orders/
  --s3_silver_path      s3://your-bucket/silver/orders/
  --s3_quarantine_path  s3://your-bucket/quarantine/orders/

Add Trigger:
  Glue → Triggers → Add Trigger
  Name     : silver-trigger
  Type     : Scheduled → Every 15 minutes
  Job      : silver-transform-job
```

### Job 3: Gold Aggregation (batch)
```
Job name   : gold-aggregation-job
Type       : Spark (batch)
Script     : s3://your-bucket/glue-scripts/glue_gold_aggregation.py

Job parameters:
  --s3_silver_path  s3://your-bucket/silver/orders/
  --s3_gold_path    s3://your-bucket/gold/

Add Trigger:
  Name     : gold-trigger
  Type     : Scheduled → Every 30 minutes
  Job      : gold-aggregation-job
```

---

## PHASE 7 — RUN THE PIPELINE

### Terminal 1 — Keep Kafka running
```bash
docker-compose up -d
# Kafka runs in background
```

### Terminal 2 — Keep ngrok running
```bash
ngrok tcp 9092
# Copy the URL shown → update Glue job parameter if changed
```

### Terminal 3 — Start the producer
```bash
cd producer/
python order_producer.py
```

Expected output:
```
2025-01-15 10:00:01 [PRODUCER] INFO — Producer started → broker=localhost:9092
2025-01-15 10:00:01 [PRODUCER] INFO — Sent → topic=orders-raw partition=0 offset=0
2025-01-15 10:00:02 [PRODUCER] INFO — Batch of 10 events flushed.
```

### AWS Console — Start Bronze Streaming Job
```
AWS Glue → ETL Jobs → bronze-streaming-job → Run
Status will show: Running (stays running until you stop it)
```

---

## PHASE 8 — VERIFY DATA FLOW

### Check Bronze S3 (after ~2 minutes)
```bash
aws s3 ls s3://your-bucket/bronze/orders/ --recursive | head -10
```
You should see Parquet files appearing.

### Check Silver S3 (after ~15 minutes)
```bash
aws s3 ls s3://your-bucket/silver/orders/ --recursive | head -10
```

### Check Glue Job logs
```
AWS Console → CloudWatch → Log Groups → /aws-glue/jobs/output
```

---

## PHASE 9 — GLUE CRAWLERS

```bash
cd utils/
python setup_glue_crawler.py
```

OR manually:
```
AWS Glue → Crawlers → Create Crawler
  Name     : crawler-silver
  Source   : S3 → s3://your-bucket/silver/orders/
  Role     : GlueServiceRole
  Database : ecommerce_analytics  (create new)
  Prefix   : silver_
→ Run crawler

Repeat for each gold/ subfolder with prefix: gold_
```

---

## PHASE 10 — QUERY IN ATHENA

```
AWS Console → Amazon Athena
  Settings → Query result location → s3://your-bucket/athena-results/

Query Editor → Database: ecommerce_analytics

Run:
SELECT COUNT(*) FROM ecommerce_analytics.silver_orders;
```

Paste full queries from: sql/athena_queries.sql

---

## FULL EXECUTION CHECKLIST

```
□ Docker Desktop running
□ docker-compose up -d           (Kafka started)
□ ngrok tcp 9092                 (tunnel started, URL copied)
□ config.yaml updated            (bucket, broker, role ARN)
□ Glue scripts uploaded to S3
□ 3 Glue jobs created with correct parameters
□ Silver + Gold triggers created
□ Bronze job started in Glue console
□ python producer/order_producer.py  (producing events)
□ Wait 2 min → check S3 bronze/
□ Wait 15 min → check S3 silver/
□ Wait 30 min → check S3 gold/
□ Run setup_glue_crawler.py
□ Open Athena → run queries
```

---

## TROUBLESHOOTING

| Problem | Cause | Fix |
|---|---|---|
| Producer can't connect to Kafka | Docker not running | Run: docker-compose up -d |
| Glue job can't reach Kafka | ngrok not running or URL changed | Restart ngrok, update Glue job parameter |
| No files in S3 bronze/ | Bronze job not running | Check Glue job status and CloudWatch logs |
| Silver reads 0 records | Bronze hasn't written yet | Wait 2 minutes after bronze job starts |
| Athena table not found | Crawler not run | Run crawler manually once first |
| ngrok session expired | Free plan 2hr limit | Restart ngrok, update broker URL in Glue |

---

## STOP EVERYTHING

```bash
# Stop producer: Ctrl+C in Terminal 3
# Stop ngrok:    Ctrl+C in Terminal 2
# Stop Kafka:    docker-compose down
# Stop Glue:     AWS Console → Glue → bronze-streaming-job → Stop
```

---

*Stack: Python · Docker Kafka · ngrok · AWS Glue · S3 · Athena | 100% Free Tier*
