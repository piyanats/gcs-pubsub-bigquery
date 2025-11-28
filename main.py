#!/usr/bin/env python3
"""
Pub/Sub Consumer for GCS to BigQuery Pipeline
Consumes messages from Pub/Sub, downloads JSON files from GCS,
cleanses data, filters fields by BigQuery schema, and inserts to BigQuery.
"""

import os
import re
import json
import signal
import threading
import time
import logging
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Dict, List, Any, Optional, Set

import pytz
from dotenv import load_dotenv
from google.cloud import pubsub_v1, storage, bigquery
from google.api_core import retry
from google.cloud.exceptions import NotFound


# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class Config:
    """Application configuration from environment variables."""

    def __init__(self):
        load_dotenv()

        # GCP Project
        self.project_id = os.getenv('GCP_PROJECT_ID')

        # Pub/Sub
        self.subscription_id = os.getenv('PUBSUB_SUBSCRIPTION_ID')
        self.dead_letter_topic_id = os.getenv('PUBSUB_DEAD_LETTER_TOPIC_ID')

        # BigQuery
        self.bq_dataset_id = os.getenv('BIGQUERY_DATASET_ID')
        self.bq_table_id = os.getenv('BIGQUERY_TABLE_ID')

        # Performance settings
        self.max_workers = int(os.getenv('MAX_WORKERS', '10'))
        self.max_messages = int(os.getenv('MAX_MESSAGES', '100'))

        # Schema refresh interval (seconds)
        self.schema_refresh_interval = int(os.getenv('SCHEMA_REFRESH_INTERVAL', '600'))

        self._validate()

    def _validate(self):
        """Validate required configuration."""
        required = [
            'project_id', 'subscription_id', 'dead_letter_topic_id',
            'bq_dataset_id', 'bq_table_id'
        ]
        for field in required:
            if not getattr(self, field):
                raise ValueError(f"Missing required configuration: {field.upper()}")


class SchemaManager:
    """Manages BigQuery schema with periodic refresh."""

    def __init__(self, config: Config):
        self.config = config
        self.bq_client = bigquery.Client(project=config.project_id)
        self.schema_fields: Dict[str, Any] = {}
        self.last_refresh = 0
        self.lock = threading.Lock()

    def get_schema(self) -> Dict[str, Any]:
        """Get schema, refreshing if needed."""
        current_time = time.time()

        with self.lock:
            if (current_time - self.last_refresh) > self.config.schema_refresh_interval:
                self._refresh_schema()
                self.last_refresh = current_time

            return self.schema_fields

    def _refresh_schema(self):
        """Refresh schema from BigQuery."""
        try:
            table_ref = f"{self.config.project_id}.{self.config.bq_dataset_id}.{self.config.bq_table_id}"
            table = self.bq_client.get_table(table_ref)

            self.schema_fields = self._parse_schema(table.schema)
            logger.info(f"Schema refreshed successfully. Fields count: {len(self.schema_fields)}")

        except Exception as e:
            logger.error(f"Failed to refresh schema: {e}")
            raise

    def _parse_schema(self, schema: List[bigquery.SchemaField], prefix: str = "") -> Dict[str, Any]:
        """Parse BigQuery schema into nested dictionary."""
        fields = {}

        for field in schema:
            field_name = f"{prefix}{field.name}" if prefix else field.name

            if field.field_type == 'RECORD':
                # Nested field
                nested_fields = self._parse_schema(field.fields, f"{field_name}.")
                fields[field_name] = {
                    'type': 'RECORD',
                    'fields': nested_fields
                }
            else:
                fields[field_name] = {
                    'type': field.field_type,
                    'mode': field.mode
                }

        return fields


class DataCleaner:
    """Handles data cleansing operations."""

    @staticmethod
    def cleanse_json_string(content: str) -> str:
        """Apply all cleansing rules to JSON string."""
        json_data_string = content.replace('+0700"', '"').replace('+07:00"', '"')
        json_data_string = re.sub(r"\.\d{3}\+\d{4}", "", json_data_string)
        json_data_string = re.sub(r"\+\d{2}:\d{2}", "", json_data_string)

        # Remove inBillCouponItemCount
        json_data_string = re.sub(r',\s*"inBillCouponItemCount":\s*\d+', "", json_data_string)
        json_data_string = re.sub(r'"inBillCouponItemCount":\s*\d+\s*,', "", json_data_string)

        # Remove empty fields
        json_data_string = json_data_string.replace('"TopupAmountList":[],', '')
        json_data_string = json_data_string.replace('"secondCurrency":{},', '')
        json_data_string = json_data_string.replace('"expire_date":"",', '')
        json_data_string = json_data_string.replace('"created_at":"",', '')
        json_data_string = json_data_string.replace('"pointExpireDate":"",', '')
        json_data_string = json_data_string.replace('"current_point_date":"",', '')

        # Remove _id: field
        pattern = r'"_id:":.*?,'
        json_data_string = re.sub(pattern, '', json_data_string)

        return json_data_string


class FieldFilter:
    """Filters JSON fields based on BigQuery schema."""

    @staticmethod
    def filter_fields(data: Dict[str, Any], schema: Dict[str, Any], filename: str, path: str = "") -> Dict[str, Any]:
        """
        Filter JSON data to match BigQuery schema.
        Logs dropped fields with full path.
        """
        if not isinstance(data, dict):
            return data

        filtered_data = {}

        for key, value in data.items():
            current_path = f"{path}.{key}" if path else key

            if key not in schema:
                logger.warning(f"Dropped field - File: {filename}, Path: {current_path}")
                continue

            field_info = schema[key]

            if field_info.get('type') == 'RECORD' and isinstance(value, dict):
                # Nested object
                nested_schema = field_info.get('fields', {})
                filtered_data[key] = FieldFilter.filter_fields(
                    value, nested_schema, filename, current_path
                )
            elif field_info.get('type') == 'RECORD' and isinstance(value, list):
                # Array of records
                nested_schema = field_info.get('fields', {})
                filtered_data[key] = [
                    FieldFilter.filter_fields(item, nested_schema, filename, f"{current_path}[]")
                    if isinstance(item, dict) else item
                    for item in value
                ]
            else:
                # Simple field
                filtered_data[key] = value

        return filtered_data


class GCSDownloader:
    """Handles GCS file downloads."""

    def __init__(self, config: Config):
        self.storage_client = storage.Client(project=config.project_id)

    def download_as_text(self, bucket_name: str, file_name: str) -> str:
        """Download file from GCS as text."""
        try:
            bucket = self.storage_client.bucket(bucket_name)
            blob = bucket.blob(file_name)
            content = blob.download_as_text()
            return content
        except Exception as e:
            logger.error(f"Failed to download {bucket_name}/{file_name}: {e}")
            raise


class BigQueryInserter:
    """Handles BigQuery insertions."""

    def __init__(self, config: Config):
        self.config = config
        self.bq_client = bigquery.Client(project=config.project_id)
        self.table_ref = f"{config.project_id}.{config.bq_dataset_id}.{config.bq_table_id}"

    def insert_row(self, data: Dict[str, Any]) -> bool:
        """Insert a single row to BigQuery."""
        try:
            errors = self.bq_client.insert_rows_json(
                self.table_ref,
                [data],
                retry=retry.Retry(deadline=60)
            )

            if errors:
                logger.error(f"BigQuery insert errors: {errors}")
                return False

            return True

        except Exception as e:
            logger.error(f"BigQuery insert exception: {e}")
            return False


class MessageProcessor:
    """Processes Pub/Sub messages."""

    def __init__(self, config: Config):
        self.config = config
        self.schema_manager = SchemaManager(config)
        self.gcs_downloader = GCSDownloader(config)
        self.bq_inserter = BigQueryInserter(config)
        self.data_cleaner = DataCleaner()
        self.field_filter = FieldFilter()

        # Dead letter topic
        self.publisher = pubsub_v1.PublisherClient()
        self.dead_letter_topic_path = self.publisher.topic_path(
            config.project_id, config.dead_letter_topic_id
        )

        # Bangkok timezone
        self.bkk_tz = pytz.timezone("Asia/Bangkok")

        # Initialize schema
        self.schema_manager.get_schema()
        logger.info("Schema initialized successfully")

    def process_message(self, message: pubsub_v1.subscriber.message.Message):
        """Process a single Pub/Sub message."""
        try:
            # Parse message data
            message_data = json.loads(message.data.decode('utf-8'))
            file_name = message_data.get('name')
            bucket_name = message_data.get('bucket')

            if not file_name or not bucket_name:
                logger.warning(f"Invalid message data: {message_data}")
                message.ack()
                return

            # Skip non-JSON files
            if not file_name.endswith('.json'):
                logger.info(f"Skipping non-JSON file: {file_name}")
                message.ack()
                return

            # Download file from GCS
            content = self.gcs_downloader.download_as_text(bucket_name, file_name)

            # Cleanse data
            cleansed_content = self.data_cleaner.cleanse_json_string(content)

            # Parse JSON
            json_data = json.loads(cleansed_content)

            # Add required fields
            if 'createdAt' in json_data:
                extract_date_from_created_at = json_data['createdAt'].split("T")[0]
                json_data['createdDate'] = extract_date_from_created_at

            ts = datetime.now(tz=self.bkk_tz).strftime('%Y-%m-%dT%H:%M:%S')
            json_data['insertedAt'] = ts
            json_data['uuid'] = message.message_id

            if "serverTimestamp" in json_data:
                json_data['serverTimestamp'] = json_data['serverTimestamp'].replace("Z", "")

            # Get current schema
            schema = self.schema_manager.get_schema()

            # Filter fields based on schema
            filtered_data = self.field_filter.filter_fields(json_data, schema, file_name)

            # Insert to BigQuery
            success = self.bq_inserter.insert_row(filtered_data)

            if success:
                logger.info(f"Successfully processed: {file_name}")
                message.ack()
            else:
                logger.error(f"Failed to insert to BigQuery: {file_name}")
                self._send_to_dead_letter(message_data)
                message.ack()

        except Exception as e:
            logger.error(f"Error processing message: {e}", exc_info=True)
            try:
                message_data = json.loads(message.data.decode('utf-8'))
                self._send_to_dead_letter(message_data)
            except:
                pass
            message.ack()

    def _send_to_dead_letter(self, message_data: Dict[str, Any]):
        """Send message to dead letter topic."""
        try:
            data = json.dumps(message_data).encode('utf-8')
            future = self.publisher.publish(self.dead_letter_topic_path, data)
            future.result(timeout=30)
            logger.info(f"Sent to dead letter topic: {message_data.get('name')}")
        except Exception as e:
            logger.error(f"Failed to send to dead letter topic: {e}")


class PubSubConsumer:
    """Main Pub/Sub consumer application."""

    def __init__(self, config: Config):
        self.config = config
        self.subscriber = pubsub_v1.SubscriberClient()
        self.subscription_path = self.subscriber.subscription_path(
            config.project_id, config.subscription_id
        )
        self.message_processor = MessageProcessor(config)
        self.executor = ThreadPoolExecutor(max_workers=config.max_workers)
        self.futures: Set[Any] = set()
        self.shutdown_event = threading.Event()

        # Setup signal handlers
        signal.signal(signal.SIGTERM, self._signal_handler)
        signal.signal(signal.SIGINT, self._signal_handler)

    def _signal_handler(self, signum, frame):
        """Handle shutdown signals."""
        logger.info(f"Received signal {signum}, initiating shutdown...")
        self.shutdown_event.set()

    def _callback(self, message: pubsub_v1.subscriber.message.Message):
        """Callback for received messages."""
        if self.shutdown_event.is_set():
            message.nack()
            return

        # Submit to thread pool
        future = self.executor.submit(self.message_processor.process_message, message)
        self.futures.add(future)
        future.add_done_callback(lambda f: self.futures.discard(f))

    def run(self):
        """Run the consumer."""
        logger.info(f"Starting consumer for subscription: {self.subscription_path}")
        logger.info(f"Max workers: {self.config.max_workers}")
        logger.info(f"Schema refresh interval: {self.config.schema_refresh_interval} seconds")

        flow_control = pubsub_v1.types.FlowControl(
            max_messages=self.config.max_messages,
            max_bytes=100 * 1024 * 1024,  # 100 MB
        )

        streaming_pull_future = self.subscriber.subscribe(
            self.subscription_path,
            callback=self._callback,
            flow_control=flow_control
        )

        logger.info("Listening for messages...")

        try:
            # Wait for shutdown signal
            while not self.shutdown_event.is_set():
                time.sleep(1)

            logger.info("Shutdown initiated, canceling subscription...")
            streaming_pull_future.cancel()

            # Wait for in-flight messages to complete
            logger.info(f"Waiting for {len(self.futures)} in-flight messages to complete...")
            for future in as_completed(self.futures, timeout=60):
                try:
                    future.result()
                except Exception as e:
                    logger.error(f"Error in message processing: {e}")

            logger.info("All in-flight messages processed")

        except Exception as e:
            logger.error(f"Error in consumer: {e}", exc_info=True)
            streaming_pull_future.cancel()
        finally:
            self.executor.shutdown(wait=True)
            logger.info("Consumer shutdown complete")


def main():
    """Main entry point."""
    try:
        config = Config()
        consumer = PubSubConsumer(config)
        consumer.run()
    except Exception as e:
        logger.error(f"Fatal error: {e}", exc_info=True)
        return 1

    return 0


if __name__ == "__main__":
    exit(main())
