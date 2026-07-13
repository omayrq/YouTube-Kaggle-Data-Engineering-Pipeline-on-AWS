import os
import json
import pandas as pd

def generate_data():
    output_dir = os.path.dirname(os.path.abspath(__file__))
    os.makedirs(output_dir, exist_ok=True)
    
    # 1. Generate Kaggle YouTube Trending Video Sample CSV
    csv_file_path = os.path.join(output_dir, 'USvideos_sample.csv')
    print(f"Generating sample CSV: {csv_file_path}")
    
    sample_videos = [
        {
            "video_id": "2kyS6AlOq24",
            "trending_date": "20.14.11",
            "title": "WE WANT TO TALK ABOUT THIS",
            "channel_title": "CaseyNeistat",
            "category_id": 22, # People & Blogs
            "publish_time": "2026-07-11T17:00:03.000Z",
            "tags": "casey neistat|casey|neistat|vlog|daily|vlog|daily vlog|camera|gadget|lifestyle",
            "views": 748374,
            "likes": 57527,
            "dislikes": 2966,
            "comment_count": 15954,
            "thumbnail_link": "https://i.ytimg.com/vi/2kyS6AlOq24/default.jpg",
            "comments_disabled": "False",
            "ratings_disabled": "False",
            "video_error_or_removed": "False",
            "description": "SHIRTS BEING SOLD HERE: http://caseyneistat.com"
        },
        {
            "video_id": "1ZAPwfrtAFY",
            "trending_date": "20.14.11",
            "title": "The Trump Presidency: Last Week Tonight with John Oliver (HBO)",
            "channel_title": "LastWeekTonight",
            "category_id": 24, # Entertainment
            "publish_time": "2026-07-12T07:30:00.000Z",
            "tags": "last week tonight trump presidency|last week tonight john oliver|john oliver trump",
            "views": 2418783,
            "likes": 97185,
            "dislikes": 6146,
            "comment_count": 12703,
            "thumbnail_link": "https://i.ytimg.com/vi/1ZAPwfrtAFY/default.jpg",
            "comments_disabled": "False",
            "ratings_disabled": "False",
            "video_error_or_removed": "False",
            "description": "One year after the presidential election, John Oliver discusses..."
        },
        {
            "video_id": "5qpjK5DGCt4",
            "trending_date": "20.14.11",
            "title": "Racist Superman | Rudy Mancuso & King Bach",
            "channel_title": "RudyMancuso",
            "category_id": 23, # Comedy
            "publish_time": "2026-07-12T19:00:08.000Z",
            "tags": "racist superman|rudy mancuso|king bach|racist|superman|rudy|mancuso|bach|comedy",
            "views": 3191434,
            "likes": 146033,
            "dislikes": 5339,
            "comment_count": 8181,
            "thumbnail_link": "https://i.ytimg.com/vi/5qpjK5DGCt4/default.jpg",
            "comments_disabled": "False",
            "ratings_disabled": "False",
            "video_error_or_removed": "False",
            "description": "WATCH MY PREVIOUS VIDEO ▶ https://youtu.be/ud5hqqFj2vo"
        },
        {
            "video_id": "puqaWrECNyM",
            "trending_date": "20.14.11",
            "title": "Nickelback Explains Meme-ification of 'Photograph'",
            "channel_title": "NickelbackOfficial",
            "category_id": 10, # Music
            "publish_time": "2026-07-10T14:00:00.000Z",
            "tags": "nickelback|photograph|meme|look at this photograph|rock|band",
            "views": 401294,
            "likes": 23410,
            "dislikes": 204,
            "comment_count": 3942,
            "thumbnail_link": "https://i.ytimg.com/vi/puqaWrECNyM/default.jpg",
            "comments_disabled": "False",
            "ratings_disabled": "False",
            "video_error_or_removed": "False",
            "description": "The band looks back on the legacy of their iconic hit..."
        },
        {
            "video_id": "gHZgRqUK28M",
            "trending_date": "20.14.11",
            "title": "Star Wars: The Last Jedi - Official Trailer",
            "channel_title": "StarWars",
            "category_id": 1, # Film & Animation
            "publish_time": "2026-07-09T01:45:00.000Z",
            "tags": "star wars|the last jedi|trailer|official trailer|lucasfilm|disney",
            "views": 52109284,
            "likes": 2019482,
            "dislikes": 40219,
            "comment_count": 284019,
            "thumbnail_link": "https://i.ytimg.com/vi/gHZgRqUK28M/default.jpg",
            "comments_disabled": "False",
            "ratings_disabled": "False",
            "video_error_or_removed": "False",
            "description": "Star Wars: The Last Jedi. In theaters December 15."
        }
    ]
    
    # Write to CSV
    df = pd.DataFrame(sample_videos)
    df.to_csv(csv_file_path, index=False)
    print("CSV sample created successfully.")

    # 2. Generate US_category_id.json
    json_file_path = os.path.join(output_dir, 'US_category_id.json')
    print(f"Generating category JSON: {json_file_path}")
    
    category_data = {
        "kind": "youtube#videoCategoryListResponse",
        "etag": "\"ld9biwPecxgoXXt383jyPk94QWw/1v2mrzYSYGvQbOfB8q4FTihW7Y0\"",
        "items": [
            {
                "kind": "youtube#videoCategory",
                "etag": "\"ld9biwPecxgoXXt383jyPk94QWw/Xy1mB4_y4kiHLnlQDwcaN4-35p8\"",
                "id": "1",
                "snippet": {
                    "channelId": "UCBR8-g2vf9BEm8C__zSDFnw",
                    "title": "Film & Animation",
                    "assignable": True
                }
            },
            {
                "kind": "youtube#videoCategory",
                "etag": "\"ld9biwPecxgoXXt383jyPk94QWw/Q2jZBPjBCFOgC36Wq4507m7ODAI\"",
                "id": "10",
                "snippet": {
                    "channelId": "UCBR8-g2vf9BEm8C__zSDFnw",
                    "title": "Music",
                    "assignable": True
                }
            },
            {
                "kind": "youtube#videoCategory",
                "etag": "\"ld9biwPecxgoXXt383jyPk94QWw/nt13_DqgZ7s5X4Y1a2L1A6TAs5c\"",
                "id": "20",
                "snippet": {
                    "channelId": "UCBR8-g2vf9BEm8C__zSDFnw",
                    "title": "Gaming",
                    "assignable": True
                }
            },
            {
                "kind": "youtube#videoCategory",
                "etag": "\"ld9biwPecxgoXXt383jyPk94QWw/b65xaf48p1208n3p2_z-29d38k\"",
                "id": "22",
                "snippet": {
                    "channelId": "UCBR8-g2vf9BEm8C__zSDFnw",
                    "title": "People & Blogs",
                    "assignable": True
                }
            },
            {
                "kind": "youtube#videoCategory",
                "etag": "\"ld9biwPecxgoXXt383jyPk94QWw/n7s3_dqgZ7s5X4Y1a2L1A6TAs5d\"",
                "id": "23",
                "snippet": {
                    "channelId": "UCBR8-g2vf9BEm8C__zSDFnw",
                    "title": "Comedy",
                    "assignable": True
                }
            },
            {
                "kind": "youtube#videoCategory",
                "etag": "\"ld9biwPecxgoXXt383jyPk94QWw/w5s3_dqgZ7s5X4Y1a2L1A6TAs5e\"",
                "id": "24",
                "snippet": {
                    "channelId": "UCBR8-g2vf9BEm8C__zSDFnw",
                    "title": "Entertainment",
                    "assignable": True
                }
            },
            {
                "kind": "youtube#videoCategory",
                "etag": "\"ld9biwPecxgoXXt383jyPk94QWw/I3OfPrjSyJspU7N-KDatavKj7wA\"",
                "id": "28",
                "snippet": {
                    "channelId": "UCBR8-g2vf9BEm8C__zSDFnw",
                    "title": "Science & Technology",
                    "assignable": True
                }
            }
        ]
    }
    
    with open(json_file_path, 'w') as f:
        json.dump(category_data, f, indent=2)
    print("JSON categories created successfully.")

if __name__ == '__main__':
    generate_data()
