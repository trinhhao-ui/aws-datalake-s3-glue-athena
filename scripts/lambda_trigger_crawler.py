"""AWS Lambda handler (Python 3.11) to trigger Glue Crawler on S3 ObjectCreated events.

Uses LabRole and reads crawler name from environment variable CRAWLER_NAME.
No credentials or secrets are hardcoded.
"""

import json
import logging
import os
import urllib.parse

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

CRAWLER_NAME = os.environ.get("CRAWLER_NAME", "nyc-taxi-raw-crawler")
EXPECTED_PREFIX = os.environ.get("EXPECTED_PREFIX", "raw/trips/")
EXPECTED_SUFFIX = os.environ.get("EXPECTED_SUFFIX", ".csv")

glue_client = boto3.client("glue")


def handler(event, context):
    """Trigger Glue Crawler when new CSV files land under raw/trips/."""
    records = event.get("Records", [])
    matched_keys = []

    for record in records:
        s3_info = record.get("s3", {})
        raw_key = s3_info.get("object", {}).get("key", "")
        key = urllib.parse.unquote_plus(raw_key)
        if key.startswith(EXPECTED_PREFIX) and key.endswith(EXPECTED_SUFFIX):
            matched_keys.append(key)

    if not matched_keys:
        logger.info("No matching keys for prefix=%s suffix=%s; skipping.", EXPECTED_PREFIX, EXPECTED_SUFFIX)
        return {"status": "skipped", "matched_keys": []}

    logger.info("Matched %d object(s): %s", len(matched_keys), matched_keys)

    try:
        glue_client.start_crawler(Name=CRAWLER_NAME)
        logger.info("Started Glue Crawler: %s", CRAWLER_NAME)
        return {
            "status": "started",
            "crawler": CRAWLER_NAME,
            "matched_keys": matched_keys,
        }
    except ClientError as exc:
        error_code = exc.response.get("Error", {}).get("Code", "")
        if error_code == "CrawlerRunningException":
            logger.info("Crawler %s is already running; ignoring duplicate trigger.", CRAWLER_NAME)
            return {
                "status": "already_running",
                "crawler": CRAWLER_NAME,
                "matched_keys": matched_keys,
            }
        logger.error("Failed to start crawler %s: %s", CRAWLER_NAME, json.dumps(exc.response, default=str))
        raise
