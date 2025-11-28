# GCS Pub/Sub to BigQuery Consumer

A high-performance Python application that consumes messages from Google Cloud Pub/Sub, downloads JSON files from Google Cloud Storage, cleanses and filters data according to BigQuery schema, and inserts records into BigQuery.

## Features

- **High Performance**: Multi-threaded processing with configurable worker pool
- **Schema-Aware Filtering**: Automatically filters JSON fields based on BigQuery table schema
- **Periodic Schema Refresh**: Refreshes BigQuery schema every 10 minutes (configurable)
- **Data Cleansing**: Applies comprehensive data cleansing rules
- **Dead Letter Queue**: Failed messages are sent to a dead letter topic
- **Graceful Shutdown**: Properly handles in-flight messages during shutdown
- **Message Loss Prevention**: Ensures no messages are lost during application termination

## Requirements

- Python 3.12
- Google Cloud Project with:
  - Pub/Sub subscription
  - Cloud Storage bucket
  - BigQuery dataset and table
  - Service account with appropriate permissions

## Installation

### 1. Clone the repository

```bash
git clone <repository-url>
cd gcs-pubsub-bigquery
```

### 2. Setup virtual environment

Run the provided setup script:

```bash
./setup-venv.sh
```

Or manually:

```bash
python3.12 -m venv venv
source venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt
```

### 3. Configure environment

Copy the example environment file and update with your values:

```bash
cp .env.example .env
```

Edit `.env` and set the following variables:

```bash
GCP_PROJECT_ID=your-gcp-project-id
PUBSUB_SUBSCRIPTION_ID=your-subscription-id
PUBSUB_DEAD_LETTER_TOPIC_ID=your-dead-letter-topic-id
BIGQUERY_DATASET_ID=your-dataset-id
BIGQUERY_TABLE_ID=your-table-id
MAX_WORKERS=10
MAX_MESSAGES=100
SCHEMA_REFRESH_INTERVAL=600
```

### 4. Setup Google Cloud authentication

Set the path to your service account key:

```bash
export GOOGLE_APPLICATION_CREDENTIALS="/path/to/your/service-account-key.json"
```

## Usage

Activate the virtual environment and run the application:

```bash
source venv/bin/activate
python main.py
```

## How It Works

### Message Flow

1. **Consume**: Application subscribes to Pub/Sub and receives messages
2. **Validate**: Checks if the file is a JSON file (skips non-JSON files)
3. **Download**: Downloads the file from GCS bucket
4. **Cleanse**: Applies data cleansing rules to the JSON content
5. **Filter**: Filters JSON fields based on BigQuery schema
6. **Enrich**: Adds metadata fields (insertedAt, uuid, createdDate)
7. **Insert**: Inserts the record into BigQuery
8. **Handle Result**:
   - Success: Acknowledges the message
   - Failure: Sends to dead letter topic and acknowledges

### Data Cleansing Rules

The application applies the following cleansing operations:

- Removes timezone suffixes (+0700, +07:00)
- Removes milliseconds from timestamps
- Removes `inBillCouponItemCount` field
- Removes empty arrays and objects (TopupAmountList, secondCurrency, etc.)
- Removes empty date fields
- Removes `_id:` fields

### Schema Filtering

- Compares JSON fields with BigQuery table schema
- Drops fields not present in the schema
- Handles nested objects and arrays
- Logs all dropped fields with full path

### Added Fields

The application automatically adds these fields:

- `createdDate`: Extracted from `createdAt` field
- `insertedAt`: Current timestamp in Bangkok timezone
- `uuid`: Pub/Sub message ID
- `serverTimestamp`: Modified to remove 'Z' suffix

## Configuration

### Environment Variables

| Variable | Description | Default |
|----------|-------------|---------|
| `GCP_PROJECT_ID` | Google Cloud Project ID | Required |
| `PUBSUB_SUBSCRIPTION_ID` | Pub/Sub subscription ID | Required |
| `PUBSUB_DEAD_LETTER_TOPIC_ID` | Dead letter topic ID | Required |
| `BIGQUERY_DATASET_ID` | BigQuery dataset ID | Required |
| `BIGQUERY_TABLE_ID` | BigQuery table ID | Required |
| `MAX_WORKERS` | Number of worker threads | 10 |
| `MAX_MESSAGES` | Max messages to pull at once | 100 |
| `SCHEMA_REFRESH_INTERVAL` | Schema refresh interval (seconds) | 600 |

### Performance Tuning

- **MAX_WORKERS**: Increase for higher throughput (consider BigQuery quotas)
- **MAX_MESSAGES**: Adjust based on message size and processing time
- **SCHEMA_REFRESH_INTERVAL**: Decrease if schema changes frequently

## Monitoring

The application logs the following events:

- Schema refresh operations
- File processing (success/failure)
- Dropped fields with full path
- Dead letter topic messages
- In-flight message counts during shutdown

## Graceful Shutdown

The application handles `SIGTERM` and `SIGINT` signals:

1. Stops accepting new messages
2. Waits for in-flight messages to complete (max 60 seconds)
3. Shuts down thread pool
4. Exits cleanly

## Error Handling

- **Download Errors**: Logged and sent to dead letter topic
- **Parse Errors**: Logged and sent to dead letter topic
- **BigQuery Errors**: Logged and sent to dead letter topic
- **Schema Errors**: Application fails fast on startup

## Service Account Permissions

The service account needs the following roles:

- `roles/pubsub.subscriber` - Read from subscription
- `roles/pubsub.publisher` - Publish to dead letter topic
- `roles/storage.objectViewer` - Read from GCS bucket
- `roles/bigquery.dataEditor` - Insert into BigQuery table
- `roles/bigquery.jobUser` - Run BigQuery jobs

## Troubleshooting

### Messages not being processed

- Check Pub/Sub subscription exists and has messages
- Verify service account permissions
- Check logs for errors

### BigQuery insert failures

- Verify table schema matches expected format
- Check BigQuery quotas and limits
- Review dropped fields in logs

### Schema refresh errors

- Verify BigQuery table exists
- Check service account has `bigquery.tables.get` permission
- Review error logs

## Development

### Running Tests

```bash
# TODO: Add tests
```

### Code Structure

- `Config`: Environment configuration
- `SchemaManager`: BigQuery schema management with caching
- `DataCleaner`: Data cleansing operations
- `FieldFilter`: Schema-based field filtering
- `GCSDownloader`: GCS file operations
- `BigQueryInserter`: BigQuery insert operations
- `MessageProcessor`: Main message processing logic
- `PubSubConsumer`: Pub/Sub consumer with threading

## License

[Add your license here]

## Support

For issues and questions, please [create an issue](https://github.com/your-repo/issues).
