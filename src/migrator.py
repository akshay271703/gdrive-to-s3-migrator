import logging
import os
import json
import time
import asyncio
from typing import List, Dict, Optional, Tuple
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from tqdm import tqdm
import hashlib

from .drive_client import DriveClient
from .s3_client import S3Client
from .utils import sanitize_path, format_file_size, setup_logging, get_timestamp

logger = logging.getLogger(__name__)


class DriveToS3Migrator:
    """Main class for migrating files from Google Drive to AWS S3."""
    
    def __init__(self, drive_client: DriveClient, s3_client: S3Client, 
                 bucket_name: str, s3_prefix: str = '', 
                 batch_size: int = 10, max_retries: int = 3):
        """Initialize the migrator.
        
        Args:
            drive_client: Initialized Google Drive client
            s3_client: Initialized S3 client
            bucket_name: S3 bucket name
            s3_prefix: Prefix for S3 object keys
            batch_size: Number of files to process in parallel
            max_retries: Maximum number of retry attempts
        """
        self.drive_client = drive_client
        self.s3_client = s3_client
        self.bucket_name = bucket_name
        self.s3_prefix = s3_prefix.rstrip('/') + '/' if s3_prefix else ''
        self.batch_size = batch_size
        self.max_retries = max_retries
        
        self.batch_stats = {
            'batch_start_time': None,
            'batch_end_time': None,
            'total_successful_files': 0,
            'total_failed_files': 0,
            'folders': []
        }
    
    def migrate_folders(self, folder_names: Optional[List[str]] = None, 
                       skip_existing: bool = True) -> Dict:
        """Migrate multiple folders from Google Drive to S3.
        
        Args:
            folder_names: List of folder names to migrate. If None or empty, migrate all root folders
            skip_existing: Whether to skip files that already exist in S3
            
        Returns:
            Migration statistics
        """
        self.batch_stats['batch_start_time'] = datetime.now()
        
        # Check if bucket exists
        if not self.s3_client.check_bucket_exists(self.bucket_name):
            logger.error(f"Bucket {self.bucket_name} does not exist")
            raise ValueError(f"Bucket {self.bucket_name} does not exist")
        
        # Get folders to migrate
        folders_to_migrate = []
        
        if not folder_names:
            # Get all root folders
            logger.info("No folder names specified, getting all root folders")
            folders_to_migrate = self.drive_client.list_root_folders()
        else:
            # Get specific folders by name
            logger.info(f"Looking for folders: {folder_names}")
            for folder_name in folder_names:
                folder = self.drive_client.get_folder_by_name(folder_name)
                if folder:
                    folders_to_migrate.append(folder)
                else:
                    logger.warning(f"Folder '{folder_name}' not found in root directory")
        
        logger.info(f"Found {len(folders_to_migrate)} folders to migrate")
        
        # Migrate each folder
        for folder in folders_to_migrate:
            folder_stats = self._migrate_single_folder(folder, skip_existing)
            self.batch_stats['folders'].append(folder_stats)
            self.batch_stats['total_successful_files'] += folder_stats['successful_files']
            self.batch_stats['total_failed_files'] += folder_stats['failed_files']
        
        self.batch_stats['batch_end_time'] = datetime.now()
        
        # Calculate average files per minute
        duration_seconds = (self.batch_stats['batch_end_time'] - self.batch_stats['batch_start_time']).total_seconds()
        duration_minutes = duration_seconds / 60
        avg_files_per_minute = (
            self.batch_stats['total_successful_files'] / duration_minutes 
            if duration_minutes > 0 else 0
        )
        self.batch_stats['average_files_per_minute'] = round(avg_files_per_minute, 2)
        
        # Save metadata to S3
        self._save_metadata_to_s3()
        
        # Log summary
        logger.info(f"Batch migration completed in {duration_seconds:.2f} seconds")
        logger.info(f"Total successful files: {self.batch_stats['total_successful_files']}")
        logger.info(f"Total failed files: {self.batch_stats['total_failed_files']}")
        logger.info(f"Average files per minute: {self.batch_stats['average_files_per_minute']}")
        
        return self.batch_stats
    
    def _migrate_single_folder(self, folder: Dict, skip_existing: bool) -> Dict:
        """Migrate a single folder and all its contents.
        
        Args:
            folder: Folder metadata from Google Drive
            skip_existing: Whether to skip existing files
            
        Returns:
            Folder migration statistics
        """
        folder_id = folder['id']
        folder_name = folder['name']
        
        logger.info(f"Starting migration of folder: {folder_name}")
        
        folder_stats = {
            'folder_name': folder_name,
            'folder_id': folder_id,
            'start_time': datetime.now().isoformat(),
            'end_time': None,
            'total_files': 0,
            'successful_files': 0,
            'failed_files': 0,
            'total_size': 0,
            'subfolder_count': 0
        }
        
        # Get all files and count subfolders
        all_items = self._get_all_items_recursive(folder_id)
        files = [item for item in all_items if item['mimeType'] != 'application/vnd.google-apps.folder']
        folders = [item for item in all_items if item['mimeType'] == 'application/vnd.google-apps.folder']
        
        folder_stats['total_files'] = len(files)
        folder_stats['subfolder_count'] = len(folders)
        
        logger.info(f"Found {len(files)} files and {len(folders)} subfolders in {folder_name}")
        
        # Process files with controlled concurrency for optimal performance
        max_workers = min(self.batch_size, len(files), 4)  # Limit to 4 concurrent downloads
        
        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            with tqdm(total=len(files), desc=f"Migrating {folder_name}") as pbar:
                # Submit all files for processing
                future_to_file = {}
                for file_info in files:
                    relative_path = self._get_relative_path(file_info, folder_id, folder_name)
                    future = executor.submit(
                        self._migrate_single_file,
                        file_info,
                        skip_existing,
                        relative_path
                    )
                    future_to_file[future] = file_info
                
                # Process completed futures
                for future in as_completed(future_to_file):
                    file_info = future_to_file[future]
                    try:
                        result = future.result()
                        
                        if result['success'] and not result.get('skipped', False):
                            folder_stats['successful_files'] += 1
                            folder_stats['total_size'] += result.get('size', 0)
                        elif result.get('skipped', False):
                            folder_stats['successful_files'] += 1  # Count skipped as successful
                        else:
                            folder_stats['failed_files'] += 1
                            
                    except Exception as e:
                        logger.error(f"Error processing file {file_info['name']}: {e}")
                        folder_stats['failed_files'] += 1
                    finally:
                        pbar.update(1)
        
        folder_stats['end_time'] = datetime.now().isoformat()
        
        logger.info(f"Completed migration of {folder_name}: "
                   f"{folder_stats['successful_files']} successful, "
                   f"{folder_stats['failed_files']} failed")
        
        return folder_stats
    
    def _get_all_items_recursive(self, folder_id: str) -> List[Dict]:
        """Get all items (files and folders) recursively from a folder.
        
        Args:
            folder_id: Google Drive folder ID
            
        Returns:
            List of all items with metadata
        """
        all_items = []
        folders_to_process = [(folder_id, '')]
        processed_folders = set()
        
        while folders_to_process:
            current_folder_id, current_path = folders_to_process.pop(0)
            
            if current_folder_id in processed_folders:
                continue
                
            processed_folders.add(current_folder_id)
            
            try:
                items = self.drive_client.list_files(current_folder_id)
                
                for item in items:
                    # Add path information
                    item['_path'] = current_path
                    all_items.append(item)
                    
                    if item['mimeType'] == 'application/vnd.google-apps.folder':
                        new_path = os.path.join(current_path, item['name'])
                        folders_to_process.append((item['id'], new_path))
                        
            except Exception as error:
                logger.error(f"Error processing folder {current_folder_id}: {error}")
                continue
                
        return all_items
    
    def _get_relative_path(self, file_info: Dict, root_folder_id: str, root_folder_name: str) -> str:
        """Get the relative path for a file within the folder structure.
        
        Args:
            file_info: File metadata
            root_folder_id: Root folder ID
            root_folder_name: Root folder name
            
        Returns:
            Relative path for S3 key
        """
        file_path = file_info.get('_path', '')
        file_name = file_info['name']
        
        if file_path:
            return os.path.join(root_folder_name, file_path, file_name)
        else:
            return os.path.join(root_folder_name, file_name)
    
    def _migrate_single_file(self, file_info: Dict, skip_existing: bool, relative_path: str) -> Dict:
        """Migrate a single file from Google Drive to S3.
        
        Args:
            file_info: File metadata from Google Drive
            skip_existing: Whether to skip existing files
            relative_path: Relative path for S3 key
            
        Returns:
            Result dictionary with success status and details
        """
        file_id = file_info['id']
        file_name = file_info['name']
        file_size = int(file_info.get('size', 0))
        
        # Construct S3 object key
        s3_key = self.s3_prefix + sanitize_path(relative_path)
        
        # Check if file already exists in S3
        if skip_existing and self.s3_client.object_exists(self.bucket_name, s3_key):
            logger.debug(f"Skipping {file_name} - already exists in S3")
            return {'success': True, 'skipped': True, 'size': 0}
        
        # Retry logic
        for attempt in range(self.max_retries):
            try:
                # Download from Google Drive
                logger.info(f"Downloading {file_name} from Google Drive (size: {format_file_size(file_size)})")
                file_content = self.drive_client.download_file(file_id, file_name, max_retries=5)
                
                # Calculate checksum
                md5_hash = hashlib.md5(file_content).hexdigest()
                
                # Prepare metadata
                metadata = {
                    'google-drive-id': file_id,
                    'original-name': file_name,
                    'modified-time': file_info.get('modifiedTime', ''),
                    'mime-type': file_info.get('mimeType', ''),
                    'md5-checksum': md5_hash,
                    'migration-timestamp': datetime.now().isoformat()
                }
                
                # Upload to S3
                logger.debug(f"Uploading {file_name} to S3 as {s3_key}")
                success = self.s3_client.upload_file(
                    file_content, 
                    self.bucket_name, 
                    s3_key, 
                    metadata
                )
                
                if success:
                    return {'success': True, 'size': file_size}
                else:
                    raise Exception("Upload failed")
                    
            except Exception as e:
                logger.error(f"Attempt {attempt + 1} failed for {file_name}: {e}")
                if attempt < self.max_retries - 1:
                    time.sleep(2 ** attempt)  # Exponential backoff
                else:
                    return {'success': False, 'error': str(e)}
        
        return {'success': False, 'error': 'Max retries exceeded'}
    
    def _save_metadata_to_s3(self):
        """Save migration metadata to S3."""
        timestamp = get_timestamp()
        metadata_key = f"data-migration/{timestamp}.json"
        
        # Convert datetime objects to strings
        metadata = {
            'batch_start_time': self.batch_stats['batch_start_time'].isoformat(),
            'batch_end_time': self.batch_stats['batch_end_time'].isoformat(),
            'total_successful_files': self.batch_stats['total_successful_files'],
            'total_failed_files': self.batch_stats['total_failed_files'],
            'average_files_per_minute': self.batch_stats['average_files_per_minute'],
            'folders': self.batch_stats['folders']
        }
        
        metadata_json = json.dumps(metadata, indent=2)
        
        try:
            self.s3_client.upload_file(
                metadata_json.encode('utf-8'),
                self.bucket_name,
                metadata_key,
                {'content-type': 'application/json'}
            )
            logger.info(f"Metadata saved to s3://{self.bucket_name}/{metadata_key}")
        except Exception as e:
            logger.error(f"Failed to save metadata to S3: {e}")
    
    async def migrate_folders_async(self, folder_names: Optional[List[str]] = None, 
                                  skip_existing: bool = True) -> Dict:
        """Async version of migrate_folders for better performance.
        
        Args:
            folder_names: List of folder names to migrate
            skip_existing: Whether to skip existing files
            
        Returns:
            Migration statistics
        """
        # This is a placeholder for future async implementation
        # For now, we'll use the sync version
        return self.migrate_folders(folder_names, skip_existing)