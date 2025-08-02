#!/usr/bin/env python3
import os
import sys
import argparse
import logging
import json
from dotenv import load_dotenv

from src.drive_client import DriveClient
from src.s3_client import S3Client
from src.migrator import DriveToS3Migrator
from src.utils import (
    setup_logging, 
    validate_environment, 
    get_timestamp,
    format_file_size
)

logger = logging.getLogger(__name__)


def main():
    """Main entry point for the Google Drive to S3 migration tool."""
    
    # Parse command line arguments
    parser = argparse.ArgumentParser(
        description='Migrate files from Google Drive to AWS S3'
    )
    parser.add_argument(
        'folders',
        nargs='*',
        help='Folder names to migrate (if empty, migrate all root folders)'
    )
    parser.add_argument(
        '--no-skip-existing',
        action='store_true',
        help='Overwrite existing files in S3'
    )
    parser.add_argument(
        '--list-folders',
        action='store_true',
        help='List all root folders without migrating'
    )
    parser.add_argument(
        '--dry-run',
        action='store_true',
        help='Preview migration without actually transferring files'
    )
    parser.add_argument(
        '--log-level',
        choices=['DEBUG', 'INFO', 'WARNING', 'ERROR', 'CRITICAL'],
        default='INFO',
        help='Set logging level'
    )
    parser.add_argument(
        '--async-mode',
        action='store_true',
        help='Use async processing (experimental)'
    )
    
    args = parser.parse_args()
    
    # Load environment variables
    load_dotenv()
    
    # Override log level if provided via command line
    log_level = args.log_level or os.getenv('LOG_LEVEL', 'INFO')
    
    # Set up logging
    log_file = os.path.join('logs', f'migration_{get_timestamp()}.log')
    setup_logging(log_level, log_file)
    
    logger.info("Starting Google Drive to S3 migration tool")
    
    try:
        # Validate environment
        validate_environment()
        
        # Initialize clients
        logger.info("Initializing Google Drive client")
        drive_client = DriveClient(os.getenv('GOOGLE_CREDENTIALS_PATH'))
        
        # List folders mode
        if args.list_folders:
            logger.info("Listing all root folders")
            folders = drive_client.list_root_folders()
            
            print("\nRoot folders in Google Drive:")
            print("-" * 50)
            for folder in folders:
                print(f"- {folder['name']} (ID: {folder['id']})")
            print(f"\nTotal: {len(folders)} folders")
            return
        
        logger.info("Initializing S3 client")
        s3_client = S3Client(
            os.getenv('AWS_ACCESS_KEY_ID'),
            os.getenv('AWS_SECRET_ACCESS_KEY'),
            os.getenv('AWS_REGION')
        )
        
        # Get configuration from environment
        bucket_name = os.getenv('S3_BUCKET_NAME')
        s3_prefix = os.getenv('S3_PREFIX', '')
        batch_size = int(os.getenv('BATCH_SIZE', '3'))  # Reduced for large files
        max_retries = int(os.getenv('MAX_RETRIES', '5'))  # Increased retries
        
        # Initialize migrator
        migrator = DriveToS3Migrator(
            drive_client,
            s3_client,
            bucket_name,
            s3_prefix,
            batch_size,
            max_retries
        )
        
        # Dry run mode
        if args.dry_run:
            logger.info("Running in dry-run mode - preview only")
            
            # Get folders to migrate
            if args.folders:
                print(f"\nFolders to migrate: {args.folders}")
                folders_to_check = []
                for folder_name in args.folders:
                    folder = drive_client.get_folder_by_name(folder_name)
                    if folder:
                        folders_to_check.append(folder)
                    else:
                        print(f"WARNING: Folder '{folder_name}' not found")
            else:
                print("\nMigrating ALL root folders")
                folders_to_check = drive_client.list_root_folders()
            
            print(f"\nFound {len(folders_to_check)} folders:")
            print("-" * 70)
            
            total_files = 0
            total_size = 0
            
            for folder in folders_to_check:
                items = migrator._get_all_items_recursive(folder['id'])
                files = [item for item in items if item['mimeType'] != 'application/vnd.google-apps.folder']
                folders_count = len([item for item in items if item['mimeType'] == 'application/vnd.google-apps.folder'])
                folder_size = sum(int(f.get('size', 0)) for f in files)
                
                print(f"\n{folder['name']}:")
                print(f"  - Files: {len(files)}")
                print(f"  - Subfolders: {folders_count}")
                print(f"  - Total size: {format_file_size(folder_size)}")
                
                total_files += len(files)
                total_size += folder_size
            
            print("\n" + "=" * 70)
            print(f"TOTAL: {total_files} files, {format_file_size(total_size)}")
            return
        
        # Perform migration
        if args.async_mode:
            logger.info("Using async migration (experimental)")
            import asyncio
            stats = asyncio.run(migrator.migrate_folders_async(
                args.folders if args.folders else None,
                skip_existing=not args.no_skip_existing
            ))
        else:
            stats = migrator.migrate_folders(
                args.folders if args.folders else None,
                skip_existing=not args.no_skip_existing
            )
        
        # Print summary report
        print("\n" + "=" * 70)
        print("MIGRATION SUMMARY")
        print("=" * 70)
        print(f"Start time: {stats['batch_start_time']}")
        print(f"End time: {stats['batch_end_time']}")
        print(f"Duration: {(stats['batch_end_time'] - stats['batch_start_time']).total_seconds():.2f} seconds")
        print(f"\nTotal successful files: {stats['total_successful_files']}")
        print(f"Total failed files: {stats['total_failed_files']}")
        print(f"Average files per minute: {stats['average_files_per_minute']}")
        
        print("\nFolder Details:")
        print("-" * 70)
        for folder in stats['folders']:
            print(f"\n{folder['folder_name']}:")
            print(f"  - Files: {folder['total_files']}")
            print(f"  - Successful: {folder['successful_files']}")
            print(f"  - Failed: {folder['failed_files']}")
            print(f"  - Subfolders: {folder['subfolder_count']}")
            print(f"  - Total size: {format_file_size(folder['total_size'])}")
        
        # Exit with appropriate code
        if stats['total_failed_files'] > 0:
            logger.warning(f"Migration completed with {stats['total_failed_files']} failures")
            sys.exit(1)
        else:
            logger.info("Migration completed successfully")
            sys.exit(0)
            
    except KeyboardInterrupt:
        logger.info("Migration interrupted by user")
        sys.exit(130)
    except Exception as e:
        logger.error(f"Migration failed: {e}", exc_info=True)
        sys.exit(1)


if __name__ == '__main__':
    main()