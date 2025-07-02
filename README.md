# YDP SEO Rank ETL Pipeline - Orchestrated Version (Lambda + S3 + Glue + EventBridge)

This CloudFormation stack deploys an orchestrated ETL pipeline for SEO rank data using AWS Lambda, S3, Glue, and EventBridge. It is designed to ingest keyword-based SEO data, orchestrate ingestion via scheduled Lambda executions, transform data with AWS Glue, and catalog the results using a Glue Crawler.

---

## Stack Overview

### Resources Created:
- **S3 Bucket**: `ydp-seo-rank-data-bucket-orchestrated` to store raw and processed SEO rank data.
- **Lambda Functions**:
  - `seo-rank-ingest-orchestrated`: Ingests SEO rank data.
  - `seo-rank-orchestrator`: Triggers the ingest Lambda in parallel based on keywords.
- **IAM Roles**:
  - Execution roles for Lambda, Glue job, and Glue crawler.
- **AWS Glue**:
  - **Job**: Transforms raw data to Parquet format.
  - **Crawler**: Scans processed data and updates Glue Data Catalog.
- **EventBridge Rule**: Schedules the orchestrator Lambda to run daily at 9 AM UTC.

---

## Prerequisites

Before deploying the stack, ensure the following files are uploaded to an existing S3 bucket named `ydp-seo-keyword-lake`:

| File | Description | Example S3 Key |
|------|-------------|----------------|
| `lambda_ingest_payload.zip` | Zipped code for the ingest Lambda | `lambda_ingest_payload.zip` |
| `orchestrator_payload.zip` | Zipped code for the orchestrator Lambda | `orchestrator_payload.zip` |
| `ydp-seo-etl-raw-to-parquet.py` | Glue job script to transform data | `ydp-seo-etl-raw-to-parquet.py` |
| `keywords.csv` | Keyword input file used by the orchestrator | `keywords.csv` (in `ydp-seo-keyword-lake` bucket) |

---

## Parameters

| Parameter | Description |
|----------|-------------|
| `LambdaCodeS3Bucket` | S3 bucket name where code files are stored |
| `IngestLambdaCodeS3Key` | Key to the zipped ingest Lambda code |
| `OrchestratorCodeS3Key` | Key to the zipped orchestrator Lambda code |

---

## Deployment

Deploy the CloudFormation stack using the AWS CLI:

```bash
aws cloudformation deploy \
  --template-file ydp-seo-rank-orchestrated.yaml \
  --stack-name ydp-seo-rank-etl-stack \
  --capabilities CAPABILITY_NAMED_IAM \
  --parameter-overrides \
    LambdaCodeS3Bucket=ydp-seo-keyword-lake \
    IngestLambdaCodeS3Key=lambda/lambda_ingest_payload.zip \
    OrchestratorCodeS3Key=lambda/orchestrator_payload.zip
```
___
## Bonus: GitHub Actions Automation 🚀

This project includes a GitHub Actions workflow to automatically deploy the CloudFormation template on every push to the `main` branch. The workflow:

- Checks out the repo.
- Configures AWS credentials using GitHub secrets.
- Uploads the CloudFormation template to the S3 bucket.
- Deploys (or updates) the stack using the AWS CLI.

**Environment Variables Used:**
- `STACK_NAME=ydp-seo-rank-etl-pipeline-orchestrated`
- `TEMPLATE_FILE=ydp-seo-rank-orchestrated.yaml`
- `LOCAL_FILE=cloud_formation/ydp-seo-rank-orchestrated.yaml`
- `S3_BUCKET=ydp-seo-keyword-lake`
- `S3_KEY=ydp-seo-rank-orchestrated.yaml`
- `AWS_REGION=us-east-2`

This enables continuous deployment of infrastructure with minimal manual effort.

You’ll find the workflow in `.github/workflows/deploy_cloudformation.yml`.