# YouTube & Kaggle Data Engineering Pipeline on AWS

This project implements a fully automated, scalable, and live end-to-end Data Engineering pipeline on AWS. It ingests YouTube API trending videos and Kaggle datasets, clean-transforms them into optimized Parquet formats (Silver layer), performs automated data quality validation checks with alerting (Quality Gate), and generates consolidated analytical datasets (Gold layer) for SQL querying in AWS Athena and BI visualization in QuickSight.

![Architecture Diagram](Architecture.jpeg)

---

## Architecture Design & Data Flow

The architecture follows a standard **Lakehouse (Medallion) Architecture** spanning three S3 storage tiers:

### 1. Ingestion (Bronze Layer)
* **YouTube API Data**: An AWS Lambda function (`YtExtractorLambda`) fetches popular/trending videos from the YouTube v3 API. If no API key is provided, it automatically falls back to generating a realistic mock dataset to ensure the pipeline runs out-of-the-box. The raw JSON is saved to `s3://youtube-datapipe-bronze-<account-id>/youtube_api/`.
* **Kaggle Dataset**: A local Python script simulates/uploads Kaggle's popular "YouTube trending statistics" dataset (CSV and category JSON) to `s3://youtube-datapipe-bronze-<account-id>/kaggle_data/`.

### 2. Processing & Cleaning (Silver Layer)
* **YouTube Transformer**: An S3 object-creation trigger invokes a Lambda function (`RawToParquetLambda`) when new JSON is written to S3 Bronze. It flattens the nested JSON, standardizes data types, and writes the clean data to the S3 Silver bucket as Parquet format. It leverages the **AWS SDK for Pandas (AWSDataWrangler)** Lambda layer.
* **Kaggle Transformer**: A PySpark AWS Glue Job (`KaggleBronzeToSilverJob`) reads the raw Kaggle CSV data from S3 Bronze, cleans column values, standardizes data types, aligns the schema with the YouTube API data (e.g. mapping column names, creating default fields), and writes the output as Parquet to S3 Silver.

### 3. Data Quality Gate (Validation & Alerting)
* Any new Parquet file written to the S3 Silver bucket (from either YouTube or Kaggle streams) automatically triggers a Data Quality validation Lambda function (`DqValidatorLambda`).
* The validator checks:
  * **Null values** in critical fields (`video_id`, `title`).
  * **Empty files** (row count > 0).
  * **Incorrect values** (negative views, likes, or comments).
* **Alerting**: If any validation check fails, the Lambda publishes a detailed alert message to an **AWS SNS Topic (`DqAlertTopic`)**, which broadcasts an email alert to the subscribed address.

### 4. Analytics & Aggregation (Gold Layer)
* A PySpark AWS Glue Job (`GoldAggregationJob`) reads cleaned Parquet data from both YouTube and Kaggle Silver layers.
* It unions the datasets while tagging the `data_source` ('youtube_api' or 'kaggle_data').
* It creates three analytical tables:
  1. `trending_analytics`: Deduplicated peak-trending metrics (highest views) per unique video.
  2. `channel_analytics`: Aggregated metrics (total videos, total views, likes, comments, and average views) grouped by channel.
  3. `category_analytics`: Total engagement metrics grouped by category.
* The job writes the aggregated data to S3 Gold (`s3://youtube-datapipe-gold-<account-id>/`) and automatically catalogs them into the **AWS Glue Data Catalog** under database `youtube_gold_db`.

### 5. Analytics (Athena & QuickSight)
* **AWS Athena**: Allows query analysts to run SQL queries against the Gold catalog tables directly.
* **AWS QuickSight**: Connects to Athena to create dashboards visualizing trending categories, top channels, and engagement statistics.

---

## Prerequisites

* **AWS CLI**: Configured locally with administrator permissions.
* **Python**: Python 3.10+ installed locally.
* **Alert Email**: An email address to receive alerts if data quality validation fails.
* **(Optional) YouTube API Key**: An API key for YouTube Data API v3. If omitted, mock data will be generated.

---

## Project Structure

```
.
├── Architecture.jpeg                  # Project architecture diagram
├── deploy.py                          # Python automation script to package, upload, and deploy CF stack
├── template.yaml                      # CloudFormation template defining all AWS resources
├── requirements.txt                   # Local Python dependencies (boto3, pandas, etc.)
├── output.json                        # Temp file containing Lambda invocation response
├── src/
│   ├── lambda/
│   │   ├── yt_extractor/
│   │   │   └── lambda_function.py    # YouTube API extractor (fetches JSON to Bronze S3)
│   │   ├── raw_to_parquet/
│   │   │   └── lambda_function.py    # Triggered Lambda: JSON -> Parquet in Silver S3
│   │   └── dq_validator/
│   │       └── lambda_function.py    # Triggered Lambda: Silver Parquet validation & SNS alert
│   ├── glue/
│   │   ├── kaggle_etl.py              # Glue PySpark Job: CSV -> Parquet in Silver S3
│   │   └── gold_aggregation_etl.py   # Glue PySpark Job: Silver Parquet -> Gold Tables & Catalog
│   └── sample_data/
│       ├── generate_sample_data.py   # Generates sample Kaggle files locally
│       ├── USvideos_sample.csv        # Local sample Kaggle CSV data
│       └── US_category_id.json        # YouTube Category mapping JSON
```

---

## How to Deploy (Step-by-Step)

### Step 1: Install Dependencies
Install the required python packages locally for scripts:
```bash
pip install -r requirements.txt
```

### Step 2: Generate Sample Datasets
Generate the sample Kaggle dataset files locally in the workspace:
```bash
python src/sample_data/generate_sample_data.py
```

### Step 3: Run the Deployer Script
Run the automated deployment script by providing your email address (for SNS alerts) and optionally your YouTube API key:
```bash
python deploy.py --email your-email@example.com --api-key YOUR_YOUTUBE_API_KEY
```
*Note: If `--api-key` is omitted, the YouTube extractor function will run in mock mode, producing realistic simulated data so the pipeline still runs fully.*

The script will:
1. Create a deployment S3 bucket `youtube-datapipe-deploy-<account-id>`.
2. Package all 3 Lambda functions and upload their zip archives.
3. Upload Glue scripts to S3.
4. Deploy the AWS CloudFormation stack `youtube-datapipe-stack`.
5. Upload the sample Kaggle dataset files directly to the S3 Bronze bucket to bootstrap the Kaggle pipeline.

### Step 4: Confirm SNS Subscription
Open your email inbox and search for an email from **AWS Notifications** with the subject "AWS Notification - Subscription Confirmation". Click the **Confirm Subscription** link.

---

## Running the Pipeline

### 1. Ingest YouTube Data
Invoke the YouTube Extractor Lambda function using AWS CLI to pull raw YouTube trending data and upload it to Bronze S3:
```bash
# Get the Lambda function name from deploy output, then invoke it:
aws lambda invoke --function-name youtube-datapipe-yt-extractor output.json
```
This writes a JSON file to `youtube-datapipe-bronze-<account-id>/youtube_api/`, which immediately triggers the `raw-to-parquet` Lambda, converting it to Parquet in the Silver bucket, which then triggers the `dq-validator` Lambda for validation.

### 2. Ingest Kaggle Data
Trigger the AWS Glue job to convert the Kaggle CSV data in Bronze S3 into Parquet in Silver S3:
```bash
aws glue start-job-run --job-name youtube-datapipe-kaggle-csv-to-parquet
```
*Wait for this job to finish (about 2 minutes). Once completed, the file `youtube-datapipe-silver-<account-id>/kaggle_data/` is created, which automatically triggers the `dq-validator` Lambda.*

### 3. Generate Analytical Reports (Gold Layer)
Once both YouTube and Kaggle Parquet datasets exist in the Silver bucket and have passed validations, run the Gold Aggregator Glue job to union the data, perform channel/category aggregations, and register tables in the Data Catalog:
```bash
aws glue start-job-run --job-name youtube-datapipe-gold-aggregation
```
*Wait for this job to finish (about 2 minutes).*

---

## Verifying Data with Athena (SQL)

Once the Gold aggregation job finishes, log in to the **AWS Management Console** and navigate to **AWS Athena**.

1. Select **youtube_gold_db** in the Database dropdown.
2. Run these query examples:

#### Check Unioned Trending Videos (Peak Views)
```sql
SELECT title, channel_title, views, likes, comment_count, data_source
FROM youtube_gold_db.trending_analytics
ORDER BY views DESC
LIMIT 10;
```

#### Top Channels by Total Views & Average Views
```sql
SELECT channel_title, total_videos, total_views, avg_views_per_video
FROM youtube_gold_db.channel_analytics
ORDER BY total_views DESC
LIMIT 5;
```

#### Categories with Highest User Engagement
```sql
SELECT category_id, total_videos, total_views, total_likes
FROM youtube_gold_db.category_analytics
ORDER BY total_views DESC;
```
