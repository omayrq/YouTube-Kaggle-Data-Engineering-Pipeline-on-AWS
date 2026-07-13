import os
import sys
import zipfile
import io
import argparse
import time
import boto3
from botocore.exceptions import ClientError

def package_lambda(folder_path):
    """Zips the contents of a Lambda folder and returns the bytes."""
    zip_buffer = io.BytesIO()
    with zipfile.ZipFile(zip_buffer, 'a', zipfile.ZIP_DEFLATED, False) as zip_file:
        for root, _, files in os.walk(folder_path):
            for file in files:
                file_path = os.path.join(root, file)
                # Keep file structure relative to folder_path
                arcname = os.path.relpath(file_path, folder_path)
                zip_file.write(file_path, arcname)
    zip_buffer.seek(0)
    return zip_buffer.getvalue()

def create_deploy_bucket(s3_client, bucket_name, region):
    """Creates the S3 deployment bucket if it does not exist."""
    try:
        s3_client.head_bucket(Bucket=bucket_name)
        print(f"Deployment bucket '{bucket_name}' already exists.")
    except ClientError as e:
        error_code = e.response['Error']['Code']
        if error_code == '404':
            print(f"Creating deployment bucket '{bucket_name}' in region '{region}'...")
            try:
                if region == 'us-east-1':
                    s3_client.create_bucket(Bucket=bucket_name)
                else:
                    s3_client.create_bucket(
                        Bucket=bucket_name,
                        CreateBucketConfiguration={'LocationConstraint': region}
                    )
                print(f"Deployment bucket '{bucket_name}' created successfully.")
            except Exception as create_err:
                print(f"Failed to create bucket: {str(create_err)}")
                raise create_err
        else:
            raise e

def upload_file_to_s3(s3_client, bucket, key, data, content_type='binary/octet-stream'):
    """Uploads bytes or file content to S3."""
    print(f"Uploading s3://{bucket}/{key}...")
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=data,
        ContentType=content_type
    )

def main():
    parser = argparse.ArgumentParser(description="Deploy AWS YouTube & Kaggle Data Pipeline")
    parser.add_argument('--email', default='datapipe-alerts@example.com', help='Notification email for Data Quality validation failures')
    parser.add_argument('--api-key', default='', help='YouTube API v3 Key (Optional)')
    args = parser.parse_args()

    email = args.email
    api_key = args.api_key
    project_name = "youtube-datapipe"

    print("==================================================")
    print("[START] Starting Youtube & Kaggle Data Pipeline Deployment")
    print("==================================================")

    # 1. AWS Credentials & Region Check
    sts_client = boto3.client('sts')
    cf_client = boto3.client('cloudformation')
    s3_client = boto3.client('s3')
    
    try:
        caller_identity = sts_client.get_caller_identity()
        account_id = caller_identity['Account']
        arn = caller_identity['Arn']
        print(f"Connected to AWS Account: {account_id}")
        print(f"Executing User ARN: {arn}")
    except Exception as e:
        print(f"Error: Unable to connect to AWS. Verify CLI credentials: {str(e)}")
        sys.exit(1)

    region = s3_client.meta.region_name
    print(f"Target Region: {region}")

    # Names of buckets
    deploy_bucket_name = f"{project_name}-deploy-{account_id}"
    bronze_bucket_name = f"{project_name}-bronze-{account_id}"

    # 2. Ensure Deployment Bucket Exists
    create_deploy_bucket(s3_client, deploy_bucket_name, region)

    # 3. Package and Upload Lambda Zip files
    print("\n[PACKAGING] Packaging and uploading Lambda functions...")
    lambdas = {
        'yt_extractor': 'src/lambda/yt_extractor',
        'raw_to_parquet': 'src/lambda/raw_to_parquet',
        'dq_validator': 'src/lambda/dq_validator'
    }

    for name, path in lambdas.items():
        if not os.path.exists(path):
            print(f"Error: Lambda folder not found at {path}")
            sys.exit(1)
        zip_data = package_lambda(path)
        key = f"lambda/{name}.zip"
        upload_file_to_s3(s3_client, deploy_bucket_name, key, zip_data, 'application/zip')

    # 4. Upload Glue Scripts
    print("\n[UPLOADING] Uploading AWS Glue PySpark scripts...")
    glue_scripts = {
        'glue/kaggle_etl.py': 'src/glue/kaggle_etl.py',
        'glue/gold_aggregation_etl.py': 'src/glue/gold_aggregation_etl.py'
    }

    for key, path in glue_scripts.items():
        if not os.path.exists(path):
            print(f"Error: Glue script not found at {path}")
            sys.exit(1)
        with open(path, 'r', encoding='utf-8') as f:
            script_content = f.read()
        upload_file_to_s3(s3_client, deploy_bucket_name, key, script_content, 'text/plain')

    # 5. Read CloudFormation Template
    template_path = "template.yaml"
    if not os.path.exists(template_path):
        print(f"Error: CloudFormation template not found at {template_path}")
        sys.exit(1)
    with open(template_path, 'r', encoding='utf-8') as f:
        template_body = f.read()

    # 6. Deploy CloudFormation Stack
    stack_name = f"{project_name}-stack"
    print(f"\n[CLOUDFORMATION] Deploying CloudFormation Stack: {stack_name}...")
    
    parameters = [
        {'ParameterKey': 'ProjectName', 'ParameterValue': project_name},
        {'ParameterKey': 'AlertEmail', 'ParameterValue': email},
        {'ParameterKey': 'YoutubeApiKey', 'ParameterValue': api_key}
    ]

    stack_exists = False
    try:
        cf_client.describe_stacks(StackName=stack_name)
        stack_exists = True
        print(f"Stack {stack_name} already exists. Preparing update...")
    except ClientError as e:
        if 'does not exist' not in str(e):
            raise e

    try:
        if stack_exists:
            # Update Stack
            cf_client.update_stack(
                StackName=stack_name,
                TemplateBody=template_body,
                Parameters=parameters,
                Capabilities=['CAPABILITY_NAMED_IAM']
            )
            print("Waiting for stack update to complete...")
            waiter = cf_client.get_waiter('stack_update_complete')
            waiter.wait(StackName=stack_name)
        else:
            # Create Stack
            cf_client.create_stack(
                StackName=stack_name,
                TemplateBody=template_body,
                Parameters=parameters,
                Capabilities=['CAPABILITY_NAMED_IAM']
            )
            print("Waiting for stack creation to complete (this may take 2-4 minutes)...")
            waiter = cf_client.get_waiter('stack_create_complete')
            waiter.wait(StackName=stack_name)
            
        print("[SUCCESS] CloudFormation stack deployed successfully!")
    except ClientError as e:
        if 'No updates are to be performed' in str(e):
            print("No changes detected. Stack is already up to date.")
        else:
            print(f"Error deploying stack: {str(e)}")
            sys.exit(1)
    except Exception as e:
        print(f"Stack operation failed: {str(e)}")
        sys.exit(1)

    # Get outputs
    response = cf_client.describe_stacks(StackName=stack_name)
    outputs = response['Stacks'][0].get('Outputs', [])
    output_dict = {o['OutputKey']: o['OutputValue'] for o in outputs}
    
    print("\n[OUTPUT] Stack Output Resources:")
    for k, v in output_dict.items():
        print(f"  - {k}: {v}")

    # 7. Upload local sample Kaggle dataset files to Bronze bucket
    print("\n[BOOTSTRAP] Uploading sample Kaggle files to Bronze S3...")
    local_sample_dir = "src/sample_data"
    csv_file = "USvideos_sample.csv"
    json_file = "US_category_id.json"
    
    csv_path = os.path.join(local_sample_dir, csv_file)
    json_path = os.path.join(local_sample_dir, json_file)
    
    if os.path.exists(csv_path) and os.path.exists(json_path):
        try:
            # Upload CSV
            with open(csv_path, 'r', encoding='utf-8') as f:
                csv_data = f.read()
            upload_file_to_s3(s3_client, bronze_bucket_name, f"kaggle_data/{csv_file}", csv_data, 'text/csv')
            
            # Upload JSON
            with open(json_path, 'r', encoding='utf-8') as f:
                json_data = f.read()
            upload_file_to_s3(s3_client, bronze_bucket_name, f"kaggle_data/{json_file}", json_data, 'application/json')
            
            print("Uploaded sample Kaggle dataset to Bronze S3 bucket.")
        except Exception as upload_err:
            print(f"Failed to upload sample data to Bronze: {str(upload_err)}")
    else:
        print("Warning: Sample Kaggle files not found. Generate them before running.")

    print("\n==================================================")
    print("[FINISHED] Deployment Finished Successfully!")
    print("==================================================")
    print("Next steps:")
    print(f"1. Check your email ({email}) and confirm the AWS SNS Subscription.")
    print("2. Run the YouTube Extractor Lambda function to fetch YouTube data:")
    print(f"   aws lambda invoke --function-name {output_dict.get('YtExtractorLambdaName')} output.json")
    print("3. Run the Kaggle ETL Glue Job to convert Kaggle data to parquet:")
    print(f"   aws glue start-job-run --job-name {output_dict.get('KaggleEtlJobName')}")
    print("4. Monitor the raw-to-parquet Lambda execution in CloudWatch Logs.")
    print("5. Once both Parquet files are validated in the Silver bucket, run the Gold Aggregator Job:")
    print(f"   aws glue start-job-run --job-name {output_dict.get('GoldAggregationJobName')}")
    print("==================================================")

if __name__ == '__main__':
    main()
