# Google Drive to AWS S3 Migration Tool

A Python tool to migrate files from Google Drive to AWS S3 with progress tracking, error handling, and verification.

## Features

- **Selective Folder Migration**: Migrate specific folders by name or all root folders
- **Recursive Processing**: Automatically includes all subfolders and maintains directory structure
- **Batch Processing**: Parallel file transfers with configurable batch size
- **Migration Reports**: Detailed JSON metadata saved to S3 after each batch
- **Progress Tracking**: Real-time progress bars with performance metrics
- **Resume Capability**: Skip already migrated files to resume interrupted transfers
- **Metadata Preservation**: Maintains file metadata including timestamps and MIME types
- **Error Handling**: Comprehensive retry logic with exponential backoff
- **Dry-run Mode**: Preview migration without transferring files
- **Detailed Logging**: Timestamped logs for debugging and auditing

## Prerequisites

- Python 3.7 or higher
- Google Cloud Platform project with Drive API enabled
- AWS account with S3 access
- Service account credentials for Google Drive
- AWS IAM user with S3 permissions

## Installation

1. Clone the repository:

```bash
cd google-drive-to-s3
```

2. Create a virtual environment:

```bash
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

3. Install dependencies:

```bash
pip install -r requirements.txt
```

## Configuration

1. Copy `.env.example` to `.env`:

```bash
cp .env.example .env
```

2. Edit `.env` with your credentials:

```env
# Google Drive Settings
GOOGLE_CREDENTIALS_PATH=credentials.json

# AWS S3 Settings
AWS_ACCESS_KEY_ID=your-access-key-id
AWS_SECRET_ACCESS_KEY=your-secret-access-key
AWS_REGION=us-east-1
S3_BUCKET_NAME=your-migration-bucket

# Application Settings
LOG_LEVEL=INFO
BATCH_SIZE=10
MAX_RETRIES=3
```

3. Place your Google service account credentials JSON file in the project root (default name: `credentials.json`)

## Usage

### Basic usage:

```bash
# Migrate specific folders by name
python main.py "Trip 1" "Trip 2"

# Migrate all root folders
python main.py

# List available folders
python main.py --list-folders
```

### With options:

```bash
# Dry run to preview migration
python main.py "Trip 1" "Trip 2" --dry-run

# Overwrite existing files
python main.py "Trip 1" --no-skip-existing

# Set log level
python main.py --log-level DEBUG

# Use async processing (experimental)
python main.py "Trip 1" --async
```

### Examples:

```bash
# Migrate two specific folders
python main.py "Vacation Photos" "Work Documents"

# List all root folders in Google Drive
python main.py --list-folders

# Preview migration without transferring files
python main.py "Project Files" --dry-run

# Force re-upload of all files
python main.py "Archive" --no-skip-existing
```

## Command Line Options

- `folders`: Folder names to migrate (optional - if not provided, migrates all root folders)
- `--list-folders`: List all root folders without migrating
- `--no-skip-existing`: Overwrite existing files in S3
- `--dry-run`: Preview migration without transferring files
- `--log-level`: Set logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
- `--async`: Use async processing for better performance (experimental)

## Project Structure

```
google-drive-to-s3/
├── src/
│   ├── __init__.py
│   ├── drive_client.py      # Google Drive API wrapper
│   ├── s3_client.py         # AWS S3 API wrapper
│   ├── migrator.py          # Main migration logic
│   └── utils.py             # Helper functions
├── logs/                    # Log files directory
├── tests/                   # Unit tests
├── .env                     # Environment variables (DO NOT COMMIT)
├── .env.example             # Example environment file
├── .gitignore              # Git ignore file
├── requirements.txt        # Python dependencies
├── README.md               # This file
└── main.py                 # Entry point
```

## Logging

Logs are saved to the `logs/` directory with timestamps. The log level can be configured via:

- Environment variable: `LOG_LEVEL`
- Command line argument: `--log-level`

## Error Handling

The tool implements:

- Exponential backoff for retries
- Graceful handling of API rate limits
- Detailed error logging
- Non-zero exit codes for failures

## Security Notes

- Never commit credentials to version control
- Use environment variables for sensitive data
- Regularly rotate AWS access keys
- Follow the principle of least privilege for IAM policies

## Performance

- Parallel processing with configurable batch size
- Batch S3 uploads for optimal throughput
- Efficient handling of large files with streaming
- Progress tracking with real-time metrics
- Rate limiting to respect API quotas
- Average files per minute tracking

## Migration Reports

After each migration batch, a detailed JSON report is saved to S3:

- Location: `s3-bucket/data-migration/YYYYMMDD_HHMMSS.json`
- Contains per-folder statistics including:
  - Number of files and subfolders
  - Total data size transferred
  - Success/failure counts
  - Migration timestamps
  - Average transfer rate

## Troubleshooting

1. **Authentication errors**: Check credentials and permissions
2. **Rate limiting**: Reduce BATCH_SIZE in .env
3. **Network issues**: Check MAX_RETRIES setting
4. **Missing files**: Run with --verify to check migration
