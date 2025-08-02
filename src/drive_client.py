import os
import io
import logging
import time
from typing import List, Dict, Optional
from googleapiclient.discovery import build
from google.oauth2 import service_account
from googleapiclient.errors import HttpError
import requests
from urllib.parse import urlencode
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import concurrent.futures
import threading

logger = logging.getLogger(__name__)


class DriveClient:
    """Google Drive API client for downloading files."""
    
    def __init__(self, credentials_path: str):
        """Initialize the Drive client with service account credentials.
        
        Args:
            credentials_path: Path to the service account JSON file
        """
        self.credentials = service_account.Credentials.from_service_account_file(
            credentials_path,
            scopes=['https://www.googleapis.com/auth/drive.readonly']
        )
        
        # Build service with credentials
        self.service = build('drive', 'v3', credentials=self.credentials)
        
        # Create a high-performance requests session with connection pooling
        self.session = requests.Session()
        
        # Configure retry strategy
        retry_strategy = Retry(
            total=3,
            backoff_factor=1,
            status_forcelist=[429, 500, 502, 503, 504],
        )
        
        # Configure HTTP adapter with connection pooling
        adapter = HTTPAdapter(
            pool_connections=10,
            pool_maxsize=20,
            max_retries=retry_strategy
        )
        
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)
        
        self.session.headers.update({
            'User-Agent': 'Google-Drive-S3-Migrator/1.0',
            'Connection': 'keep-alive'
        })
        
        # Lock for thread-safe credential refresh
        self._credential_lock = threading.Lock()
    
    def list_files(self, folder_id: str, page_size: int = 100) -> List[Dict]:
        """List all files in a Google Drive folder.
        
        Args:
            folder_id: The ID of the folder to list files from
            page_size: Number of files to retrieve per page
            
        Returns:
            List of file metadata dictionaries
        """
        files = []
        page_token = None
        
        try:
            while True:
                query = f"'{folder_id}' in parents and trashed = false"
                response = self.service.files().list(
                    q=query,
                    pageSize=page_size,
                    fields="nextPageToken, files(id, name, mimeType, size, modifiedTime, parents)",
                    pageToken=page_token
                ).execute()
                
                files.extend(response.get('files', []))
                page_token = response.get('nextPageToken')
                
                if not page_token:
                    break
                    
        except HttpError as error:
            logger.error(f"An error occurred while listing files: {error}")
            raise
            
        return files
    
    def download_file(self, file_id: str, file_name: str, max_retries: int = 3) -> bytes:
        """Download a file from Google Drive using optimized HTTP requests.
        
        Args:
            file_id: The ID of the file to download
            file_name: The name of the file (for logging purposes)
            max_retries: Maximum number of retry attempts for failed downloads
            
        Returns:
            File content as bytes
        """
        # Thread-safe credential refresh
        with self._credential_lock:
            if not self.credentials.valid:
                self.credentials.refresh(requests.Request())
        
        # Get download URL
        download_url = f"https://www.googleapis.com/drive/v3/files/{file_id}?alt=media"
        
        headers = {
            'Authorization': f'Bearer {self.credentials.token}',
            'User-Agent': 'Google-Drive-S3-Migrator/1.0'
        }
        
        for attempt in range(max_retries + 1):
            try:
                logger.info(f"Starting download of {file_name} (attempt {attempt + 1}/{max_retries + 1})")
                start_time = time.time()
                
                # Optimized stream download with larger chunks and shorter timeouts
                response = self.session.get(
                    download_url,
                    headers=headers,
                    stream=True,
                    timeout=(10, 60),  # Shorter timeouts for faster failure detection
                    allow_redirects=True
                )
                
                response.raise_for_status()
                
                # Download with larger chunks for better performance
                content = io.BytesIO()
                downloaded_size = 0
                chunk_size = 8 * 1024 * 1024  # 8MB chunks for better throughput
                last_log_time = time.time()
                
                for chunk in response.iter_content(chunk_size=chunk_size):
                    if chunk:  # Filter out keep-alive chunks
                        content.write(chunk)
                        downloaded_size += len(chunk)
                        
                        # Log progress every 2 seconds or 100MB
                        current_time = time.time()
                        if (current_time - last_log_time > 2) or (downloaded_size % (100 * 1024 * 1024) == 0):
                            speed_mbps = (downloaded_size / (1024*1024)) / (current_time - start_time)
                            logger.info(f"Downloaded {downloaded_size / (1024*1024):.1f} MB of {file_name} @ {speed_mbps:.1f} MB/s")
                            last_log_time = current_time
                
                content.seek(0)
                file_content = content.read()
                
                total_time = time.time() - start_time
                avg_speed = (len(file_content) / (1024*1024)) / total_time if total_time > 0 else 0
                logger.info(f"Successfully downloaded {file_name} ({len(file_content)} bytes) in {total_time:.1f}s @ {avg_speed:.1f} MB/s")
                return file_content
                
            except (requests.exceptions.RequestException, 
                    requests.exceptions.Timeout,
                    requests.exceptions.ConnectionError,
                    requests.exceptions.SSLError) as error:
                
                if attempt < max_retries:
                    wait_time = min(2 ** attempt, 5)  # Cap wait time at 5 seconds
                    logger.warning(f"Download attempt {attempt + 1} failed for {file_name}: {error}")
                    logger.info(f"Retrying in {wait_time} seconds...")
                    time.sleep(wait_time)
                    
                    # Refresh credentials before retry
                    with self._credential_lock:
                        if not self.credentials.valid:
                            self.credentials.refresh(requests.Request())
                            headers['Authorization'] = f'Bearer {self.credentials.token}'
                else:
                    logger.error(f"All download attempts failed for {file_name}: {error}")
                    raise
                    
            except Exception as error:
                logger.error(f"Unexpected error downloading {file_name}: {error}")
                raise
        
        raise Exception(f"Failed to download {file_name} after {max_retries + 1} attempts")
    
    def get_file_metadata(self, file_id: str) -> Dict:
        """Get detailed metadata for a specific file.
        
        Args:
            file_id: The ID of the file
            
        Returns:
            File metadata dictionary
        """
        try:
            file_metadata = self.service.files().get(
                fileId=file_id,
                fields="id, name, mimeType, size, modifiedTime, parents, md5Checksum"
            ).execute()
            return file_metadata
            
        except HttpError as error:
            logger.error(f"An error occurred while getting file metadata: {error}")
            raise
    
    def list_root_folders(self) -> List[Dict]:
        """List all folders at the root level of Google Drive.
        
        For service accounts, this includes:
        1. Folders with no parents
        2. Folders whose parents are not accessible to the service account
        
        Returns:
            List of folder metadata dictionaries
        """
        try:
            # First, get all folders the service account has access to
            all_folders = []
            page_token = None
            
            while True:
                query = "mimeType='application/vnd.google-apps.folder' and trashed = false"
                response = self.service.files().list(
                    q=query,
                    pageSize=100,
                    fields="nextPageToken, files(id, name, mimeType, modifiedTime, parents)",
                    pageToken=page_token
                ).execute()
                
                all_folders.extend(response.get('files', []))
                page_token = response.get('nextPageToken')
                
                if not page_token:
                    break
            
            # Get IDs of all accessible folders
            accessible_folder_ids = {folder['id'] for folder in all_folders}
            
            # Find root folders (no parents or parents not in accessible folders)
            root_folders = []
            for folder in all_folders:
                parents = folder.get('parents', [])
                
                # If no parents or none of the parents are accessible, it's a root folder
                if not parents or not any(parent in accessible_folder_ids for parent in parents):
                    root_folders.append(folder)
                    
        except HttpError as error:
            logger.error(f"An error occurred while listing root folders: {error}")
            raise
            
        return root_folders
    
    def get_folder_by_name(self, folder_name: str, parent_id: str = None) -> Optional[Dict]:
        """Get a folder by its name.
        
        For service accounts, searches among root-level folders
        (folders with no parents or inaccessible parents).
        
        Args:
            folder_name: Name of the folder to find
            parent_id: Not used for service accounts (kept for compatibility)
            
        Returns:
            Folder metadata dictionary or None if not found
        """
        try:
            # Get all root folders
            root_folders = self.list_root_folders()
            
            # Find the folder by name
            for folder in root_folders:
                if folder['name'] == folder_name:
                    return folder
                    
            return None
            
        except HttpError as error:
            logger.error(f"An error occurred while searching for folder {folder_name}: {error}")
            raise
    
    def list_all_files_recursive(self, folder_id: str) -> List[Dict]:
        """Recursively list all files in a folder and its subfolders.
        
        Args:
            folder_id: The ID of the root folder
            
        Returns:
            List of all file metadata dictionaries including those in subfolders
        """
        all_files = []
        folders_to_process = [folder_id]
        processed_folders = set()
        
        while folders_to_process:
            current_folder_id = folders_to_process.pop(0)
            
            if current_folder_id in processed_folders:
                continue
                
            processed_folders.add(current_folder_id)
            
            try:
                # List all items in the current folder
                items = self.list_files(current_folder_id)
                
                for item in items:
                    if item['mimeType'] == 'application/vnd.google-apps.folder':
                        # Add subfolder to process queue
                        folders_to_process.append(item['id'])
                    else:
                        # Add file to results
                        all_files.append(item)
                        
            except HttpError as error:
                logger.error(f"Error processing folder {current_folder_id}: {error}")
                continue
                
        return all_files
    
    def __del__(self):
        """Clean up the requests session."""
        if hasattr(self, 'session'):
            self.session.close()