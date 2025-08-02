#!/usr/bin/env python3
import os
import boto3
from dotenv import load_dotenv
from botocore.exceptions import ClientError

# Load environment variables
load_dotenv()

print("Testing AWS S3 connection and creating bucket...")
print(f"AWS Region: {os.getenv('AWS_REGION')}")
print(f"S3 Bucket: {os.getenv('S3_BUCKET_NAME')}")

try:
    # Initialize S3 client
    s3_client = boto3.client(
        's3',
        aws_access_key_id=os.getenv('AWS_ACCESS_KEY_ID'),
        aws_secret_access_key=os.getenv('AWS_SECRET_ACCESS_KEY'),
        region_name=os.getenv('AWS_REGION')
    )
    
    bucket_name = os.getenv('S3_BUCKET_NAME')
    region = os.getenv('AWS_REGION')
    
    # Check if bucket exists
    print(f"\nChecking if bucket '{bucket_name}' exists...")
    try:
        s3_client.head_bucket(Bucket=bucket_name)
        print(f"Bucket '{bucket_name}' exists and is accessible")
    except ClientError as e:
        error_code = e.response['Error']['Code']
        if error_code == '404':
            print(f"Bucket '{bucket_name}' does not exist. Creating it...")
            
            try:
                if region == 'us-east-1':
                    s3_client.create_bucket(Bucket=bucket_name)
                else:
                    s3_client.create_bucket(
                        Bucket=bucket_name,
                        CreateBucketConfiguration={'LocationConstraint': region}
                    )
                print(f"Successfully created bucket '{bucket_name}'")
                
                # Verify bucket creation
                s3_client.head_bucket(Bucket=bucket_name)
                print(f"Verified: Bucket '{bucket_name}' is now accessible")
                
            except ClientError as create_error:
                if create_error.response['Error']['Code'] == 'BucketAlreadyOwnedByYou':
                    print(f"Bucket '{bucket_name}' already exists and is owned by you")
                elif create_error.response['Error']['Code'] == 'BucketAlreadyExists':
                    print(f"Bucket name '{bucket_name}' is already taken by someone else")
                    print("Please choose a different bucket name in your .env file")
                else:
                    print(f"Failed to create bucket: {create_error}")
                    
        elif error_code == '403':
            print(f"Access denied to bucket '{bucket_name}'. Check your IAM permissions.")
        else:
            print(f"Error accessing bucket: {e}")
    
    # Test basic S3 operations
    print(f"\nTesting basic S3 operations on bucket '{bucket_name}'...")
    
    # Try to put a test object
    test_key = "test-migration-tool.txt"
    test_content = "This is a test file from the Google Drive to S3 migration tool."
    
    try:
        s3_client.put_object(
            Bucket=bucket_name,
            Key=test_key,
            Body=test_content,
            Metadata={'test': 'true'}
        )
        print(f"Successfully uploaded test file: {test_key}")
        
        # Try to read it back
        response = s3_client.get_object(Bucket=bucket_name, Key=test_key)
        retrieved_content = response['Body'].read().decode('utf-8')
        
        if retrieved_content == test_content:
            print("Successfully retrieved test file - S3 operations working correctly")
        else:
            print("WARNING: Retrieved content doesn't match uploaded content")
            
        # Clean up test file
        s3_client.delete_object(Bucket=bucket_name, Key=test_key)
        print("Cleaned up test file")
        
    except ClientError as test_error:
        print(f"Error during S3 operations test: {test_error}")
        
except Exception as e:
    print(f"Unexpected error: {e}")
    import traceback
    traceback.print_exc()