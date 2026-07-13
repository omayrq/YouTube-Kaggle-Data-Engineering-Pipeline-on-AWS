import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, max, sum, count, avg, desc, row_number
from pyspark.sql.window import Window

# Retrieve arguments
args = getResolvedOptions(sys.argv, ['JOB_NAME', 'SILVER_BUCKET', 'GOLD_BUCKET', 'GLUE_DATABASE'])

# Initialize context
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

silver_bucket = args['SILVER_BUCKET']
gold_bucket = args['GOLD_BUCKET']
glue_db = args['GLUE_DATABASE']

print(f"Starting Gold Layer Aggregation Job: {args['JOB_NAME']}")
print(f"Silver Bucket: {silver_bucket}")
print(f"Gold Bucket: {gold_bucket}")
print(f"Glue Database: {glue_db}")

# Paths for Silver inputs
yt_silver_path = f"s3://{silver_bucket}/youtube_api/"
kaggle_silver_path = f"s3://{silver_bucket}/kaggle_data/"

try:
    # 1. Load silver data sources
    print("Loading YouTube API Parquet data...")
    yt_df = None
    try:
        yt_df = spark.read.parquet(yt_silver_path)
        yt_df = yt_df.withColumn("data_source", lit("youtube_api"))
        print(f"Loaded YouTube API data: {yt_df.count()} records.")
    except Exception as e:
        print(f"No YouTube API data found or error loading: {str(e)}")
        
    print("Loading Kaggle Parquet data...")
    kaggle_df = None
    try:
        kaggle_df = spark.read.parquet(kaggle_silver_path)
        kaggle_df = kaggle_df.withColumn("data_source", lit("kaggle_data"))
        print(f"Loaded Kaggle data: {kaggle_df.count()} records.")
    except Exception as e:
        print(f"No Kaggle data found or error loading: {str(e)}")

    # 2. Union datasets
    from pyspark.sql.functions import lit
    union_df = None
    if yt_df and kaggle_df:
        union_df = yt_df.unionByName(kaggle_df)
    elif yt_df:
        union_df = yt_df
    elif kaggle_df:
        union_df = kaggle_df
    else:
        raise ValueError("No data found in either YouTube API or Kaggle Silver folders.")
        
    print(f"Total unioned records: {union_df.count()}")
    union_df.createOrReplaceTempView("unioned_silver")
    
    # 3. Create trending_analytics (Peak stats per video)
    # Get the latest/highest views record for each unique video
    window_spec = Window.partitionBy("video_id").orderBy(desc("views"), desc("extracted_at"))
    trending_analytics = union_df.withColumn("rn", row_number().over(window_spec)) \
                                 .filter(col("rn") == 1) \
                                 .drop("rn")
    
    # 4. Create channel_analytics
    channel_analytics = union_df.groupBy("channel_title") \
                                .agg(
                                    count("video_id").alias("total_videos"),
                                    sum("views").alias("total_views"),
                                    sum("likes").alias("total_likes"),
                                    sum("comment_count").alias("total_comments"),
                                    avg("views").alias("avg_views_per_video")
                                )
                                
    # 5. Create category_analytics
    category_analytics = union_df.groupBy("category_id") \
                                 .agg(
                                     count("video_id").alias("total_videos"),
                                     sum("views").alias("total_views"),
                                     sum("likes").alias("total_likes"),
                                     sum("comment_count").alias("total_comments")
                                 )

    # 6. Write and catalog Gold tables
    gold_tables = {
        "trending_analytics": trending_analytics,
        "channel_analytics": channel_analytics,
        "category_analytics": category_analytics
    }
    
    # Ensure Spark is configured to use Hive Metastore for Glue Data Catalog cataloging
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {glue_db}")
    
    for table_name, df in gold_tables.items():
        s3_output_path = f"s3://{gold_bucket}/{table_name}/"
        print(f"Writing Gold table '{table_name}' to: {s3_output_path}")
        
        # Save Parquet data
        df.write \
          .mode("overwrite") \
          .parquet(s3_output_path)
          
        # Create external table in Glue Catalog
        # First drop table if it exists
        spark.sql(f"DROP TABLE IF EXISTS {glue_db}.{table_name}")
        
        # Spark SQL create table pointing to S3 path
        # Let Spark infer the schema from the DataFrame
        df.write \
          .mode("overwrite") \
          .format("parquet") \
          .option("path", s3_output_path) \
          .saveAsTable(f"{glue_db}.{table_name}")
          
        print(f"Registered table '{glue_db}.{table_name}' in Glue Catalog.")
        
    print("Gold Layer Aggregation completed successfully!")

except Exception as e:
    print(f"Error occurred during Gold aggregation: {str(e)}")
    raise e
finally:
    job.commit()
