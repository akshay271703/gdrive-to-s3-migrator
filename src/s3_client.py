import logging
import io
import time
from typing import Dict, Optional, List
import boto3
from botocore.exceptions import ClientError, BotoCoreError
import hashlib
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed

logger = logging.getLogger(__name__)


class S3Client:
    """AWS S3 client for uploading files."""
    
    def __init__(self, access_key_id: str, secret_access_key: str, region: str):
        """Initialize the S3 client.
        
        Args:
            access_key_id: AWS access key ID
            secret_access_key: AWS secret access key
            region: AWS region
        """
        self.s3_client = boto3.client(
            's3',
            aws_access_key_id=access_key_id,
            aws_secret_access_key=secret_access_key,
            region_name=region
        )
        self.region = region
    
    def upload_file(self, file_content: bytes, bucket_name: str, object_key: str, 
                   metadata: Optional[Dict] = None) -> bool:
        """Upload a file to S3 with automatic multipart upload for large files.
        
        Args:
            file_content: File content as bytes
            bucket_name: S3 bucket name
            object_key: S3 object key (path)
            metadata: Optional metadata to attach to the object
            
        Returns:
            True if upload successful, False otherwise
        """
        file_size = len(file_content)
        multipart_threshold = 100 * 1024 * 1024  # 100MB threshold for multipart
        
        try:
            start_time = time.time()
            
            # Calculate MD5 checksum for verification
            md5_hash = hashlib.md5(file_content).hexdigest()
            
            extra_args = {}
            if metadata:
                extra_args['Metadata'] = metadata
            else:
                extra_args['Metadata'] = {}
            
            extra_args['Metadata']['md5-checksum'] = md5_hash
            
            # Use multipart upload for large files
            if file_size > multipart_threshold:
                logger.info(f"Using multipart upload for {object_key} ({file_size / (1024*1024):.1f} MB)")
                success = self._multipart_upload(file_content, bucket_name, object_key, extra_args)
            else:
                # Regular upload for smaller files
                self.s3_client.put_object(
                    Bucket=bucket_name,
                    Key=object_key,
                    Body=file_content,
                    **extra_args
                )
                success = True
            
            if success:
                upload_time = time.time() - start_time
                upload_speed = (file_size / (1024*1024)) / upload_time if upload_time > 0 else 0
                logger.info(f"Successfully uploaded {object_key} to {bucket_name} in {upload_time:.1f}s @ {upload_speed:.1f} MB/s")
                return True
            else:
                return False
            
        except ClientError as error:
            logger.error(f"Failed to upload {object_key}: {error}")
            return False
        except BotoCoreError as error:
            logger.error(f"BotoCore error uploading {object_key}: {error}")
            return False

    def _multipart_upload(self, file_content: bytes, bucket_name: str, object_key: str, 
                         extra_args: Dict) -> bool:
        """Perform multipart upload for large files.
        
        Args:
            file_content: File content as bytes
            bucket_name: S3 bucket name
            object_key: S3 object key
            extra_args: Additional arguments including metadata
            
        Returns:
            True if upload successful, False otherwise
        """
        try:
            # Start multipart upload
            multipart_args = {}
            if 'Metadata' in extra_args:
                multipart_args['Metadata'] = extra_args['Metadata']
                
            response = self.s3_client.create_multipart_upload(
                Bucket=bucket_name,
                Key=object_key,
                **multipart_args
            )
            
            upload_id = response['UploadId']
            
            # Split file into parts (50MB each for optimal performance)
            part_size = 50 * 1024 * 1024  # 50MB parts
            file_obj = io.BytesIO(file_content)
            parts = []
            part_number = 1
            
            # Upload parts in parallel
            with ThreadPoolExecutor(max_workers=4) as executor:
                futures = []
                
                while True:
                    chunk = file_obj.read(part_size)
                    if not chunk:
                        break
                        
                    future = executor.submit(
                        self._upload_part,
                        bucket_name, object_key, upload_id, part_number, chunk
                    )
                    futures.append((future, part_number))
                    part_number += 1
                
                # Collect results
                for future, part_num in futures:
                    try:
                        etag = future.result()
                        parts.append({
                            'ETag': etag,
                            'PartNumber': part_num
                        })
                    except Exception as e:
                        logger.error(f"Failed to upload part {part_num}: {e}")
                        # Abort multipart upload on failure
                        self.s3_client.abort_multipart_upload(
                            Bucket=bucket_name,
                            Key=object_key,
                            UploadId=upload_id
                        )
                        return False
            
            # Complete multipart upload
            self.s3_client.complete_multipart_upload(
                Bucket=bucket_name,
                Key=object_key,
                UploadId=upload_id,
                MultipartUpload={'Parts': sorted(parts, key=lambda x: x['PartNumber'])}
            )
            
            return True
            
        except Exception as e:
            logger.error(f"Multipart upload failed for {object_key}: {e}")
            try:
                # Abort multipart upload on failure
                self.s3_client.abort_multipart_upload(
                    Bucket=bucket_name,
                    Key=object_key,
                    UploadId=upload_id
                )
            except:
                pass
            return False

    def _upload_part(self, bucket_name: str, object_key: str, upload_id: str, 
                    part_number: int, chunk: bytes) -> str:
        """Upload a single part of a multipart upload.
        
        Args:
            bucket_name: S3 bucket name
            object_key: S3 object key
            upload_id: Multipart upload ID
            part_number: Part number
            chunk: Chunk data
            
        Returns:
            ETag of the uploaded part
        """
        response = self.s3_client.upload_part(
            Bucket=bucket_name,
            Key=object_key,
            PartNumber=part_number,
            UploadId=upload_id,
            Body=chunk
        )
        return response['ETag']
    
    def check_bucket_exists(self, bucket_name: str) -> bool:
        """Check if an S3 bucket exists and is accessible.
        
        Args:
            bucket_name: S3 bucket name
            
        Returns:
            True if bucket exists and is accessible, False otherwise
        """
        try:
            # Try head_bucket first
            self.s3_client.head_bucket(Bucket=bucket_name)
            return True
        except ClientError as error:
            error_code = error.response['Error']['Code']
            if error_code == '404':
                logger.error(f"Bucket {bucket_name} does not exist")
                return False
            elif error_code == '403':
                # Access denied to head_bucket, but bucket might still be accessible for read/write
                # Try a test upload to verify we can actually use the bucket
                logger.info(f"HeadBucket access denied for {bucket_name}, testing with upload operation")
                try:
                    # Try a minimal test upload
                    test_key = ".migration-tool-test"
                    test_content = "test"
                    
                    self.s3_client.put_object(
                        Bucket=bucket_name,
                        Key=test_key,
                        Body=test_content
                    )
                    
                    # Clean up test object
                    try:
                        self.s3_client.delete_object(Bucket=bucket_name, Key=test_key)
                    except:
                        pass  # Ignore cleanup errors
                    
                    logger.info(f"Bucket {bucket_name} is accessible for operations")
                    return True
                    
                except ClientError as upload_error:
                    upload_error_code = upload_error.response['Error']['Code']
                    if upload_error_code == '404' or upload_error_code == 'NoSuchBucket':
                        logger.error(f"Bucket {bucket_name} does not exist")
                    else:
                        logger.error(f"Cannot access bucket {bucket_name}: {upload_error}")
                    return False
            else:
                logger.error(f"Error checking bucket {bucket_name}: {error}")
                return False
    
    def create_bucket(self, bucket_name: str) -> bool:
        """Create an S3 bucket.
        
        Args:
            bucket_name: S3 bucket name
            
        Returns:
            True if bucket created successfully, False otherwise
        """
        try:
            if self.region == 'us-east-1':
                self.s3_client.create_bucket(Bucket=bucket_name)
            else:
                self.s3_client.create_bucket(
                    Bucket=bucket_name,
                    CreateBucketConfiguration={'LocationConstraint': self.region}
                )
            logger.info(f"Successfully created bucket {bucket_name}")
            return True
            
        except ClientError as error:
            logger.error(f"Failed to create bucket {bucket_name}: {error}")
            return False
    
    def list_objects(self, bucket_name: str, prefix: str = '') -> List[Dict]:
        """List objects in an S3 bucket with a given prefix.
        
        Args:
            bucket_name: S3 bucket name
            prefix: Prefix to filter objects
            
        Returns:
            List of object metadata dictionaries
        """
        objects = []
        
        try:
            paginator = self.s3_client.get_paginator('list_objects_v2')
            page_iterator = paginator.paginate(
                Bucket=bucket_name,
                Prefix=prefix
            )
            
            for page in page_iterator:
                if 'Contents' in page:
                    objects.extend(page['Contents'])
                    
        except ClientError as error:
            logger.error(f"Failed to list objects in {bucket_name}: {error}")
            
        return objects
    
    def object_exists(self, bucket_name: str, object_key: str) -> bool:
        """Check if an object exists in S3.
        
        Args:
            bucket_name: S3 bucket name
            object_key: S3 object key
            
        Returns:
            True if object exists, False otherwise
        """
        try:
            self.s3_client.head_object(Bucket=bucket_name, Key=object_key)
            return True
        except ClientError as error:
            error_code = error.response['Error']['Code']
            if error_code == '404':
                return False
            elif error_code == '403':
                # Access denied to head_object, but object might not exist
                # For migration purposes, we'll assume it doesn't exist
                # This allows the migration to proceed even with limited permissions
                logger.debug(f"HeadObject access denied for {object_key}, assuming object doesn't exist")
                return False
            else:
                logger.error(f"Error checking object {object_key}: {error}")
                raise
    
    def delete_object(self, bucket_name: str, object_key: str) -> bool:
        """Delete an object from S3.
        
        Args:
            bucket_name: S3 bucket name
            object_key: S3 object key
            
        Returns:
            True if deletion successful, False otherwise
        """
        try:
            self.s3_client.delete_object(Bucket=bucket_name, Key=object_key)
            logger.info(f"Successfully deleted {object_key} from {bucket_name}")
            return True
            
        except ClientError as error:
            logger.error(f"Failed to delete {object_key}: {error}")
            return False
    
    def upload_files_batch(self, file_uploads: List[Dict], bucket_name: str) -> Dict[str, bool]:
        """Upload multiple files to S3 in a batch for better performance.
        
        Args:
            file_uploads: List of dicts with keys: file_content, object_key, metadata
            bucket_name: S3 bucket name
            
        Returns:
            Dictionary mapping object keys to success status
        """
        results = {}
        
        # Use ThreadPoolExecutor for parallel uploads
        from concurrent.futures import ThreadPoolExecutor, as_completed
        
        def upload_single(upload_data):
            try:
                return self.upload_file(
                    upload_data['file_content'],
                    bucket_name,
                    upload_data['object_key'],
                    upload_data.get('metadata')
                ), upload_data['object_key']
            except Exception as e:
                logger.error(f"Batch upload failed for {upload_data['object_key']}: {e}")
                return False, upload_data['object_key']
        
        with ThreadPoolExecutor(max_workers=10) as executor:
            futures = [executor.submit(upload_single, upload) for upload in file_uploads]
            
            for future in as_completed(futures):
                success, key = future.result()
                results[key] = success
                
        return results