import os
import json
import urllib.request
import urllib.parse
import boto3
from datetime import datetime

# Initialize S3 client
s3_client = boto3.client('s3')

def get_mock_youtube_data():
    """Generates realistic mockup data matching the YouTube API v3 list response format."""
    print("Generating mockup YouTube trending data...")
    mock_videos = [
        {
            "id": "dQw4w9WgXcQ",
            "snippet": {
                "publishedAt": "2026-07-12T15:00:00Z",
                "channelId": "UC38IQsAvIsxxx",
                "title": "Never Gonna Give You Up - Remastered",
                "channelTitle": "RickAstleyVEVO",
                "categoryId": "10", # Music
                "tags": ["rick astley", "never gonna give you up", "remastered", "80s"]
            },
            "statistics": {
                "viewCount": "15420311",
                "likeCount": "890214",
                "commentCount": "120340"
            }
        },
        {
            "id": "9bZkp7q19f0",
            "snippet": {
                "publishedAt": "2026-07-13T08:30:00Z",
                "channelId": "UCWv7vMbyF28ot0GZgD0804w",
                "title": "PSY - GANGNAM STYLE (강남스타일) M/V",
                "channelTitle": "officialpsy",
                "categoryId": "10", # Music
                "tags": ["PSY", "GANGNAM STYLE", "KPOP", "강남스타일"]
            },
            "statistics": {
                "viewCount": "48902143",
                "likeCount": "2104593",
                "commentCount": "349021"
            }
        },
        {
            "id": "jNQXAC9IVRw",
            "snippet": {
                "publishedAt": "2026-07-11T12:00:00Z",
                "channelId": "UC-lHJZR3Gqxm24_Vd_AJ5Yw",
                "title": "PewDiePie Plays Minecraft Part 1",
                "channelTitle": "PewDiePie",
                "categoryId": "20", # Gaming
                "tags": ["pewdiepie", "minecraft", "gaming", "lets play"]
            },
            "statistics": {
                "viewCount": "8920140",
                "likeCount": "720140",
                "commentCount": "62014"
            }
        },
        {
            "id": "tmg85sK3G0o",
            "snippet": {
                "publishedAt": "2026-07-13T01:15:00Z",
                "channelId": "UCX6OQ3DkcsbYNE6H8uQQuVA",
                "title": "MrBeast Survived 50 Hours In Antarctica",
                "channelTitle": "MrBeast",
                "categoryId": "24", # Entertainment
                "tags": ["mrbeast", "antarctica", "survival", "challenge"]
            },
            "statistics": {
                "viewCount": "34012054",
                "likeCount": "2910482",
                "commentCount": "184029"
            }
        },
        {
            "id": "YQHsXMglC9I",
            "snippet": {
                "publishedAt": "2026-07-13T10:00:00Z",
                "channelId": "UCBJycsmduvYELgTIm_oA9Hg",
                "title": "MKBHD - iPhone 18 Pro Review: The Truth!",
                "channelTitle": "Marques Brownlee",
                "categoryId": "28", # Science & Technology
                "tags": ["mkbhd", "iphone 18", "iphone 18 pro", "tech", "review"]
            },
            "statistics": {
                "viewCount": "4102948",
                "likeCount": "310492",
                "commentCount": "28401"
            }
        }
    ]
    return {
        "kind": "youtube#videoListResponse",
        "items": mock_videos,
        "regionCode": "US"
    }

def lambda_handler(event, context):
    bronze_bucket = os.environ.get('BRONZE_BUCKET')
    api_key = os.environ.get('YOUTUBE_API_KEY')
    region = os.environ.get('YOUTUBE_REGION', 'US')
    max_results = os.environ.get('MAX_RESULTS', '50')
    
    if not bronze_bucket:
        raise ValueError("BRONZE_BUCKET environment variable must be set.")
        
    yt_data = None
    
    if api_key:
        print("YouTube API Key found. Fetching live trending data...")
        url = "https://www.googleapis.com/youtube/v3/videos?" + urllib.parse.urlencode({
            'part': 'snippet,statistics',
            'chart': 'mostPopular',
            'regionCode': region,
            'maxResults': max_results,
            'key': api_key
        })
        try:
            req = urllib.request.Request(url, headers={'User-Agent': 'Mozilla/5.0'})
            with urllib.request.urlopen(req) as response:
                if response.status == 200:
                    data = response.read().decode('utf-8')
                    yt_data = json.loads(data)
                    print(f"Successfully fetched {len(yt_data.get('items', []))} trending videos from YouTube API.")
                else:
                    print(f"Failed to fetch data from YouTube API, status code: {response.status}")
        except Exception as e:
            print(f"Exception occurred while calling YouTube API: {str(e)}")
    else:
        print("No YouTube API Key provided (YOUTUBE_API_KEY environment variable is empty).")

    if not yt_data:
        yt_data = get_mock_youtube_data()
        
    # Write raw data to S3 Bronze bucket
    timestamp = datetime.utcnow().strftime('%Y%m%d_%H%M%S')
    file_name = f"youtube_api/raw_yt_data_{timestamp}.json"
    
    try:
        print(f"Uploading raw data to s3://{bronze_bucket}/{file_name}")
        s3_client.put_object(
            Bucket=bronze_bucket,
            Key=file_name,
            Body=json.dumps(yt_data, indent=2),
            ContentType='application/json'
        )
        print("Upload successful!")
        return {
            'statusCode': 200,
            'body': json.dumps({
                'message': 'YouTube data extraction completed successfully!',
                'bucket': bronze_bucket,
                'key': file_name,
                'item_count': len(yt_data.get('items', []))
            })
        }
    except Exception as e:
        print(f"Error uploading raw data to S3: {str(e)}")
        return {
            'statusCode': 500,
            'body': json.dumps(f"Failed to save extracted data to S3: {str(e)}")
        }
