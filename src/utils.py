import os
import re
import logging
from datetime import datetime
from typing import Optional

def setup_logging(log_level: str = 'INFO', log_file: Optional[str] = None):
    """Set up logging configuration.
    
    Args:
        log_level: Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
        log_file: Optional log file path
    """
    log_format = '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    
    handlers = [logging.StreamHandler()]
    
    if log_file:
        # Create logs directory if it doesn't exist
        os.makedirs(os.path.dirname(log_file), exist_ok=True)
        handlers.append(logging.FileHandler(log_file))
    
    logging.basicConfig(
        level=getattr(logging, log_level.upper()),
        format=log_format,
        handlers=handlers
    )

def sanitize_path(path: str) -> str:
    """Sanitize a file path for use as an S3 object key.
    
    Args:
        path: Original file path
        
    Returns:
        Sanitized path safe for S3
    """
    # Replace backslashes with forward slashes
    path = path.replace('\\', '/')
    
    # Remove invalid characters for S3
    path = re.sub(r'[<>:"|?*]', '_', path)
    
    # Remove leading/trailing slashes and spaces
    path = path.strip('/ ')
    
    # Replace multiple slashes with single slash
    path = re.sub(r'/+', '/', path)
    
    return path

def format_file_size(size_bytes: int) -> str:
    """Format file size in human-readable format.
    
    Args:
        size_bytes: Size in bytes
        
    Returns:
        Formatted size string
    """
    for unit in ['B', 'KB', 'MB', 'GB', 'TB']:
        if size_bytes < 1024.0:
            return f"{size_bytes:.2f} {unit}"
        size_bytes /= 1024.0
    return f"{size_bytes:.2f} PB"

def parse_google_drive_url(url: str) -> Optional[str]:
    """Extract folder/file ID from a Google Drive URL.
    
    Args:
        url: Google Drive URL
        
    Returns:
        Folder/file ID or None if not found
    """
    patterns = [
        r'folders/([a-zA-Z0-9-_]+)',
        r'id=([a-zA-Z0-9-_]+)',
        r'd/([a-zA-Z0-9-_]+)',
        r'open\?id=([a-zA-Z0-9-_]+)'
    ]
    
    for pattern in patterns:
        match = re.search(pattern, url)
        if match:
            return match.group(1)
    
    # If no pattern matches, assume the input is already an ID
    if re.match(r'^[a-zA-Z0-9-_]+$', url):
        return url
    
    return None

def create_progress_report(stats: dict) -> str:
    """Create a formatted progress report from migration statistics.
    
    Args:
        stats: Migration statistics dictionary
        
    Returns:
        Formatted report string
    """
    if not stats.get('start_time'):
        return "No migration statistics available"
    
    duration = 0
    if stats.get('end_time'):
        duration = (stats['end_time'] - stats['start_time']).total_seconds()
    
    report = f"""
Migration Progress Report
========================
Start Time: {stats['start_time'].strftime('%Y-%m-%d %H:%M:%S') if stats['start_time'] else 'N/A'}
End Time: {stats['end_time'].strftime('%Y-%m-%d %H:%M:%S') if stats['end_time'] else 'In Progress'}
Duration: {duration:.2f} seconds

Files:
------
Total Files: {stats.get('total_files', 0)}
Successfully Uploaded: {stats.get('successful_uploads', 0)}
Failed: {stats.get('failed_uploads', 0)}
Skipped (Already Exist): {stats.get('skipped_files', 0)}

Data Transfer:
-------------
Total Size: {format_file_size(stats.get('total_size', 0))}
Average Speed: {format_file_size(stats.get('total_size', 0) / duration if duration > 0 else 0)}/s

Success Rate: {(stats.get('successful_uploads', 0) / stats.get('total_files', 1) * 100):.1f}%
"""
    
    return report

def validate_environment():
    """Validate that all required environment variables are set.
    
    Raises:
        ValueError: If required environment variables are missing
    """
    required_vars = [
        'GOOGLE_CREDENTIALS_PATH',
        'AWS_ACCESS_KEY_ID',
        'AWS_SECRET_ACCESS_KEY',
        'AWS_REGION',
        'S3_BUCKET_NAME'
    ]
    
    missing_vars = []
    for var in required_vars:
        if not os.getenv(var):
            missing_vars.append(var)
    
    if missing_vars:
        raise ValueError(f"Missing required environment variables: {', '.join(missing_vars)}")

def get_timestamp() -> str:
    """Get a timestamp string for file naming.
    
    Returns:
        Timestamp string in format YYYYMMDD_HHMMSS
    """
    return datetime.now().strftime('%Y%m%d_%H%M%S')