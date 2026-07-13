import os
import json
import urllib.parse
import boto3
import pandas as pd
import awswrangler as wr
from datetime import datetime

# Initialize clients
s3_client = boto3.client('s3')

def lambda_handler(event, context):
    silver_bucket = os.environ.get('SILVER_BUCKET')
    if not silver_bucket:
        raise ValueError("SILVER_BUCKET environment variable must be set.")
        
    print(f"Received event: {json.dumps(event)}")
    
    # Get the object from the event
    try:
        record = event['Records'][0]
        bronze_bucket = record['s3']['bucket']['name']
        raw_key = urllib.parse.unquote_plus(record['s3']['object']['key'], encoding='utf-8')
        print(f"Triggered by file: s3://{bronze_bucket}/{raw_key}")
    except KeyError as e:
        print(f"Error parsing S3 event structure: {str(e)}")
        return {
            'statusCode': 400,
            'body': json.dumps("Invalid S3 event structure.")
        }
        
    # Read raw JSON from S3 Bronze
    try:
        response = s3_client.get_object(Bucket=bronze_bucket, Key=raw_key)
        raw_json_content = json.loads(response['Body'].read().decode('utf-8'))
        print(f"Successfully read raw JSON from S3. Item count in JSON: {len(raw_json_content.get('items', []))}")
    except Exception as e:
        print(f"Error reading JSON from Bronze bucket: {str(e)}")
        return {
            'statusCode': 500,
            'body': json.dumps(f"Failed to read raw file from Bronze: {str(e)}")
        }

    # Parse and flatten YouTube API items
    parsed_videos = []
    items = raw_json_content.get('items', [])
    
    for item in items:
        try:
            snippet = item.get('snippet', {})
            stats = item.get('statistics', {})
            
            video_data = {
                'video_id': item.get('id'),
                'title': snippet.get('title'),
                'published_at': snippet.get('publishedAt'),
                'channel_id': snippet.get('channelId'),
                'channel_title': snippet.get('channelTitle'),
                'category_id': int(snippet.get('categoryId', 0)),
                'views': int(stats.get('viewCount', 0)),
                'likes': int(stats.get('likeCount', 0)),
                'comment_count': int(stats.get('commentCount', 0)),
                'extracted_at': datetime.utcnow().strftime('%Y-%m-%dT%H:%M:%SZ')
            }
            parsed_videos.append(video_data)
        except Exception as item_error:
            print(f"Error parsing individual video item {item.get('id', 'unknown')}: {str(item_error)}")
            continue

    if not parsed_videos:
        print("No valid video items parsed from JSON. Skipping parquet write.")
        return {
            'statusCode': 200,
            'body': json.dumps("No valid records found in JSON.")
        }

    # Convert to DataFrame
    df = pd.DataFrame(parsed_videos)
    print(f"DataFrame created with shape: {df.shape}")
    
    # Enforce data types
    df['video_id'] = df['video_id'].astype(str)
    df['title'] = df['title'].astype(str)
    df['published_at'] = pd.to_datetime(df['published_at'])
    df['channel_id'] = df['channel_id'].astype(str)
    df['channel_title'] = df['channel_title'].astype(str)
    df['category_id'] = df['category_id'].astype(int)
    df['views'] = df['views'].astype(int)
    df['likes'] = df['likes'].astype(int)
    df['comment_count'] = df['comment_count'].astype(int)
    df['extracted_at'] = pd.to_datetime(df['extracted_at'])

    # Determine silver file name based on bronze name
    base_name = os.path.basename(raw_key).replace('.json', '.parquet')
    silver_key = f"youtube_api/{base_name}"
    silver_s3_path = f"s3://{silver_bucket}/{silver_key}"
    
    # Write to Silver bucket in Parquet format using awswrangler
    try:
        print(f"Writing Parquet file to: {silver_s3_path}")
        result = wr.s3.to_parquet(
            df=df,
            path=silver_s3_path,
            dataset=False # Write as a single file, not a partitioned dataset here
        )
        print(f"Parquet file written successfully. Result metadata: {result}")
        return {
            'statusCode': 200,
            'body': json.dumps({
                'message': 'Raw JSON converted to Parquet successfully!',
                'destination_path': silver_s3_path,
                'rows_processed': len(df)
            })
        }
    except Exception as wr_error:
        print(f"Error writing parquet to S3 using awswrangler: {str(wr_error)}")
        return {
            'statusCode': 500,
            'body': json.dumps(f"Failed to write Parquet: {str(wr_error)}")
        }
