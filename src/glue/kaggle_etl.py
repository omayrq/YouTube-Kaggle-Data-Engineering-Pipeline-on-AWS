import sys
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.sql.functions import col, lit, current_timestamp, to_timestamp

# Retrieve arguments passed to the job
args = getResolvedOptions(sys.argv, ['JOB_NAME', 'BRONZE_BUCKET', 'SILVER_BUCKET'])

# Initialize Spark and Glue Contexts
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

bronze_bucket = args['BRONZE_BUCKET']
silver_bucket = args['SILVER_BUCKET']

print(f"Starting Kaggle ETL Job: {args['JOB_NAME']}")
print(f"Bronze Bucket: {bronze_bucket}")
print(f"Silver Bucket: {silver_bucket}")

# S3 input and output paths
input_path = f"s3://{bronze_bucket}/kaggle_data/*.csv"
output_path = f"s3://{silver_bucket}/kaggle_data/"

try:
    print(f"Reading CSV data from: {input_path}")
    # Load all CSV files in the folder
    raw_df = spark.read \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .option("multiline", "true") \
        .option("escape", "\"") \
        .csv(input_path)
    
    print(f"Raw schema:")
    raw_df.printSchema()
    
    row_count = raw_df.count()
    print(f"Successfully loaded {row_count} raw records.")
    
    if row_count > 0:
        # standardizing columns and data types
        # Kaggle schema: video_id, trending_date, title, channel_title, category_id, publish_time, tags, views, likes, dislikes, comment_count...
        # Map to standard schema: video_id, title, published_at, channel_id, channel_title, category_id, views, likes, comment_count, extracted_at
        
        # Standardize publish_time to timestamp. Kaggle uses 'YYYY-MM-DDTHH:MM:SS.000Z' or similar
        cleaned_df = raw_df.select(
            col("video_id").cast("string").alias("video_id"),
            col("title").cast("string").alias("title"),
            to_timestamp(col("publish_time")).alias("published_at"),
            lit("N/A").cast("string").alias("channel_id"),  # Kaggle data does not have channel_id, populate with default N/A
            col("channel_title").cast("string").alias("channel_title"),
            col("category_id").cast("integer").alias("category_id"),
            col("views").cast("integer").alias("views"),
            col("likes").cast("integer").alias("likes"),
            col("comment_count").cast("integer").alias("comment_count"),
            current_timestamp().alias("extracted_at")
        )
        
        print("Cleaned schema:")
        cleaned_df.printSchema()
        
        # Write out to Silver bucket as Parquet
        print(f"Writing Parquet data to: {output_path}")
        cleaned_df.write \
            .mode("overwrite") \
            .parquet(output_path)
            
        print("Kaggle ETL job completed successfully!")
    else:
        print("No raw records found. Skipping processing.")

except Exception as e:
    print(f"Error occurred during Kaggle Glue ETL: {str(e)}")
    raise e
finally:
    job.commit()
