# Patient Health Monitoring Pipeline

AWS data pipeline for processing hourly patient monitoring data from ICU systems, wearable devices, and hospital management systems.

## Architecture

```
S3 (raw/) → Lambda → Glue Crawler → Glue ETL (PySpark) → S3 (processed/ + rejected/)
```

See [docs/architecture.md](docs/architecture.md) for full details.

## Project Structure

```
├── data/                        # Sample healthcare CSV files
│   ├── patient_vitals.csv
│   ├── patient_details.csv
│   └── device_logs.csv
├── src/
│   ├── etl/
│   │   └── glue_etl_job.py      # PySpark ETL — clean, transform, join, write Parquet
│   └── lambda/
│       └── trigger_handler.py   # Lambda — S3 event → trigger crawler + ETL
├── infra/
│   ├── setup_s3.sh              # Create S3 bucket and folder structure
│   ├── setup_iam.sh             # Create IAM roles for Glue and Lambda
│   ├── setup_glue_crawler.sh    # Create and run Glue crawler
│   └── setup_glue_job.sh        # Register Glue ETL job
└── docs/
    └── architecture.md
```

## Prerequisites

- AWS CLI configured (`aws configure`)
- IAM user/role with permissions for S3, Glue, IAM, Lambda
- `AWS_REGION` env var set (defaults to `us-east-1`)

## Deployment

Run infra scripts in order from the repo root:

```bash
# 1. S3 bucket + folder structure + sample data upload
bash infra/setup_s3.sh

# 2. IAM roles for Glue and Lambda
bash infra/setup_iam.sh

# 3. Glue database + crawler (runs initial catalog pass)
bash infra/setup_glue_crawler.sh

# 4. Register Glue ETL job
bash infra/setup_glue_job.sh
```

### Lambda Deployment (Manual)

1. Zip the Lambda function:
   ```bash
   zip lambda.zip src/lambda/trigger_handler.py
   ```
2. Create Lambda function in AWS Console (Python 3.12 runtime)
3. Upload `lambda.zip`
4. Set environment variables:
   - `CRAWLER_NAME` = `healthcare-raw-crawler`
   - `GLUE_JOB_NAME` = `healthcare-etl-job`
   - `BUCKET_NAME` = `patient-health-monitoring`
5. Add S3 trigger: bucket `patient-health-monitoring`, prefix `raw/`, event `PUT`
6. Attach role `LambdaHealthcarePipelineRole`

## Pipeline Behavior

| Trigger | Action |
|---|---|
| File uploaded to `raw/` | Lambda starts crawler, waits, then starts ETL job |
| Null critical readings | Record moved to `rejected/vitals/` |
| Duplicate records | Silently deduplicated |
| Schema change (new column) | Glue catalog auto-updates (`MergeNewColumns`) |

## Health Status Rules

| Condition | Status |
|---|---|
| oxygen_level < 90 | Critical |
| temperature > 100 | Fever |
| heart_rate > 100 | High Risk |
| Borderline values | Warning |
| All normal | Normal |

## Sample Output

| patient_id | patient_name | disease | heart_rate | oxygen_level | temperature | health_status |
|---|---|---|---|---|---|---|
| P1001 | Rahul Sharma | Diabetes | 72 | 98 | 98.6 | Normal |
| P1002 | Priya Verma | Hypertension | 95 | 96 | 99.1 | Warning |
| P1003 | Amit Singh | Heart Disease | 45 | 88 | 101.2 | Critical |
