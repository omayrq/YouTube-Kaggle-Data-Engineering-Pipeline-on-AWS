# Implementation Plan - AWS YouTube & Kaggle Data Pipeline

This plan outlines the design, architecture, and deployment steps to make a live, end-to-end Data Engineering pipeline on AWS. The pipeline extracts, processes, validates, and aggregates YouTube API and Kaggle data across Bronze, Silver, and Gold S3 layers.

## Architecture Overview

The architecture follows a modern Lakehouse pattern:
1. **Data Sources**:
   - **YouTube API**: Extracted via an AWS Lambda function (`YtExtractorLambda`). It fetches popular/trending videos, writes raw JSON to the S3 Bronze bucket.
   - **Kaggle Dataset**: A local Python script simulates/uploads a raw Kaggle CSV dataset of trending videos to the S3 Bronze bucket.
2. **Bronze Layer (Raw S3)**:
   - Buckets store immutable raw data: `youtube-datapipe-bronze-<account-id>`.
3. **Silver Layer (Cleaned Parquet S3)**:
   - Buckets store parquet-formatted cleaned data: `youtube-datapipe-silver-<account-id>`.
   - **YouTube Raw to Parquet**: Triggered by S3 events, a Lambda function (`RawToParquetLambda`) converts JSON to Parquet. It uses the AWS SDK for Pandas (AWSDataWrangler) layer.
   - **Kaggle CSV to Parquet**: Triggered via an AWS Glue ETL Job (`KaggleBronzeToSilverJob`) that reads CSV and writes Parquet.
4. **Data Quality Gate**:
   - An AWS Lambda function (`DqValidatorLambda`) is triggered by new Parquet files in the Silver bucket.
   - If checks (e.g. empty file, missing schema, high null rate) fail, it publishes an alert notification to an AWS SNS Topic (`DqAlertTopic`).
5. **Gold Layer (Aggregated S3)**:
   - Stores analytical datasets ready for querying: `youtube-datapipe-gold-<account-id>`.
   - An AWS Glue Job (`GoldAggregationJob`) aggregates data from the Silver layer into three reporting tables:
     - `trending_analytics`
     - `channel_analytics`
     - `category_analytics`
   - These tables are registered in the AWS Glue Data Catalog.
6. **Analytics**:
   - **AWS Athena**: Query the Gold layer catalog database (`youtube_gold_db`) via standard SQL.
   - **AWS QuickSight**: Visualize trends (configuration instructions documented in the README).

---

## Directory Structure

We will create the following files in the project workspace:

```
e:\bootcamp_smit\Youtube _ Datapipe/
├── Architecture.jpeg                    # Existing architecture diagram
├── README.md                            # Comprehensive user guide and walkthrough
├── template.yaml                        # CloudFormation template for AWS infrastructure
├── deploy.py                            # Deployment automation script (Python)
├── requirements.txt                     # Dependencies for local scripts (boto3, pandas, etc.)
├── src/
│   ├── lambda/
│   │   ├── yt_extractor/
│   │   │   └── lambda_function.py      # YouTube API extractor (with mock fallback)
│   │   ├── raw_to_parquet/
│   │   │   └── lambda_function.py      # JSON to Parquet converter (using awswrangler)
│   │   └── dq_validator/
│   │       └── lambda_function.py      # Data Quality Validator with SNS integration
│   ├── glue/
│   │   ├── kaggle_etl.py                # PySpark Glue Job: Kaggle CSV -> Parquet
│   │   └── gold_aggregation_etl.py     # PySpark Glue Job: Silver -> Gold aggregates
│   └── sample_data/
│       ├── generate_sample_data.py     # Script to generate representative Kaggle CSV/JSON files
│       ├── USvideos_sample.csv          # Sample Kaggle CSV data
│       └── US_category_id.json          # YouTube category mappings
```

---

## Proposed Changes

We will introduce the following AWS resources via a CloudFormation template (`template.yaml`):

### 1. Storage & Messaging
* **S3 Buckets**:
  * `youtube-datapipe-bronze-<account-id>`
  * `youtube-datapipe-silver-<account-id>`
  * `youtube-datapipe-gold-<account-id>`
  * `youtube-datapipe-deploy-<account-id>` (For uploading code assets/packages)
* **SNS Topic**:
  * `DqAlertTopic` (Sends email notifications if Data Quality validation fails)

### 2. AWS Lambda Functions
* **`YtExtractorLambda`**: Runs on-demand or schedule. Queries YouTube API or generates mock data if API key is not present. Writes JSON to S3 Bronze.
* **`RawToParquetLambda`**: Triggered on S3 upload to `bronze/youtube_api/`. Converts JSON to Parquet. Uses AWS SDK for Pandas Lambda Layer.
* **`DqValidatorLambda`**: Triggered on S3 upload to `silver/`. Performs row checks, null checks. Publishes to SNS on failure.

### 3. AWS Glue ETL Resources
* **Glue Database**: `youtube_gold_db`
* **Glue Jobs**:
  * `KaggleBronzeToSilverJob` (PySpark): Converts Kaggle CSV to Parquet in Silver.
  * `GoldAggregationJob` (PySpark): Reads Silver parquet, aggregates, and writes Parquet to Gold S3 + catalogs tables.
* **IAM Role for Glue**: `GlueServiceRole` with permissions to read/write S3 buckets, write CloudWatch logs, and update Glue catalogs.

---

## Open Questions

> [!IMPORTANT]
> 1. **YouTube API Key**: Do you have a YouTube Data API v3 key? If not, we will configure the extractor Lambda to automatically fallback to generating realistic YouTube trending videos data so the entire pipeline runs successfully out-of-the-box.
> 2. **Alert Email**: What email address should receive notifications if the Data Quality Gate validation fails? We can add a CloudFormation parameter to subscribe this email to the SNS topic.

---

## Verification Plan

### Automated Verification
We will verify the implementation by:
1. Running the `deploy.py` script to package code, create/update the CloudFormation stack, and provision resources.
2. Generating and uploading sample Kaggle CSV data to S3 Bronze using a local script.
3. Invoking the `YtExtractorLambda` to generate raw JSON data in S3 Bronze.
4. Monitoring CloudWatch Logs to ensure:
   - `RawToParquetLambda` succeeds and writes Parquet to Silver S3.
   - `DqValidatorLambda` runs validations successfully.
5. Running the `KaggleBronzeToSilverJob` and `GoldAggregationJob` in Glue.
6. Querying the Gold layer tables in AWS Athena using SQL (e.g. `SELECT * FROM youtube_gold_db.trending_analytics LIMIT 10;`).

### Manual Verification
1. Logging into the AWS Management Console to inspect the S3 bucket structures.
2. Confirming receipt of the AWS SNS subscription confirmation email.
3. Verifying that tables are visible in AWS Glue Data Catalog.
