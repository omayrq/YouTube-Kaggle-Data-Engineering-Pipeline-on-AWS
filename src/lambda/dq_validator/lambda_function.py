import os
import json
import urllib.parse
import boto3
import pandas as pd
import awswrangler as wr

# Initialize clients
sns_client = boto3.client('sns')

def send_sns_alert(topic_arn, file_path, failure_reasons):
    """Publishes a detailed failure alert to the SNS topic."""
    subject = f"⚠️ DATA QUALITY ALERT: Pipeline Validation Failed"
    message_body = (
        f"Data Quality validation failed for file:\n"
        f"S3 Path: {file_path}\n\n"
        f"Failure Details:\n"
        + "\n".join([f"- {reason}" for reason in failure_reasons])
        + f"\n\nTimestamp (UTC): {pd.Timestamp.utcnow().strftime('%Y-%m-%d %H:%M:%S')}\n"
        f"Action Required: Please check the source files and transformation logs."
    )
    
    print(f"Publishing failure alert to SNS topic {topic_arn}...")
    try:
        response = sns_client.publish(
            TopicArn=topic_arn,
            Subject=subject,
            Message=message_body
        )
        print(f"SNS notification sent successfully. MessageId: {response['MessageId']}")
    except Exception as e:
        print(f"Failed to publish message to SNS: {str(e)}")

def lambda_handler(event, context):
    sns_topic_arn = os.environ.get('SNS_TOPIC_ARN')
    if not sns_topic_arn:
        raise ValueError("SNS_TOPIC_ARN environment variable must be set.")
        
    print(f"Received event: {json.dumps(event)}")
    
    # Get the object details from the S3 trigger event
    try:
        record = event['Records'][0]
        bucket = record['s3']['bucket']['name']
        key = urllib.parse.unquote_plus(record['s3']['object']['key'], encoding='utf-8')
        s3_path = f"s3://{bucket}/{key}"
        print(f"Validating file: {s3_path}")
    except KeyError as e:
        print(f"Error parsing S3 event structure: {str(e)}")
        return {
            'statusCode': 400,
            'body': json.dumps("Invalid S3 event structure.")
        }
        
    # Read Parquet file from Silver bucket
    try:
        df = wr.s3.read_parquet(path=s3_path)
        row_count = len(df)
        print(f"Loaded Parquet file into DataFrame. Row count: {row_count}, Columns: {list(df.columns)}")
    except Exception as e:
        error_msg = f"Failed to read Parquet file from Silver: {str(e)}"
        print(error_msg)
        send_sns_alert(sns_topic_arn, s3_path, [error_msg])
        return {
            'statusCode': 500,
            'body': json.dumps(error_msg)
        }

    # Perform Data Quality checks
    failures = []
    
    # Check 1: File must contain at least 1 record
    if row_count == 0:
        failures.append("Data quality check failed: File contains 0 rows.")
        
    # Check 2: Core columns must exist
    required_cols = ['video_id', 'title']
    for col in required_cols:
        if col not in df.columns:
            failures.append(f"Schema check failed: Missing required column '{col}'.")
            
    # Check 3: Video ID must not be all nulls
    if 'video_id' in df.columns:
        null_count = df['video_id'].isnull().sum()
        if null_count == row_count and row_count > 0:
            failures.append("Data quality check failed: All 'video_id' values are NULL.")
            
    # Check 4: Views and likes must not be negative
    if 'views' in df.columns:
        negative_views = (df['views'] < 0).sum()
        if negative_views > 0:
            failures.append(f"Data quality check failed: Found {negative_views} rows with negative view count.")
            
    if 'likes' in df.columns:
        negative_likes = (df['likes'] < 0).sum()
        if negative_likes > 0:
            failures.append(f"Data quality check failed: Found {negative_likes} rows with negative like count.")

    # Process validation results
    if failures:
        print(f"Data validation failed with {len(failures)} issues.")
        send_sns_alert(sns_topic_arn, s3_path, failures)
        return {
            'statusCode': 200,
            'body': json.dumps({
                'status': 'FAILED',
                'file': s3_path,
                'failures': failures
            })
        }
    else:
        print("Data Quality validation passed successfully!")
        return {
            'statusCode': 200,
            'body': json.dumps({
                'status': 'PASSED',
                'file': s3_path,
                'row_count': row_count
            })
        }
