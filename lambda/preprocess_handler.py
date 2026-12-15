"""
AWS Lambda Stream Preprocessor
Consumes Amazon Kinesis Data Streams telemetry batches, decodes base64 payloads,
archives raw frames to Amazon S3, normalizes sensor windows per asset,
and forwards payloads to the ECS Fargate FastAPI inference endpoint.
"""

import base64
import json
import logging
import os
import urllib.error
import urllib.request
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Dict, List

import boto3

logger = logging.getLogger()
logger.setLevel(os.getenv("LOG_LEVEL", "INFO"))

INFERENCE_ENDPOINT = os.getenv("INFERENCE_ENDPOINT", "http://internal-alb.local/infer")
RAW_BUCKET = os.getenv("RAW_S3_BUCKET", "")
REQUEST_TIMEOUT_SEC = float(os.getenv("REQUEST_TIMEOUT_SEC", "5.0"))

s3_client = boto3.client("s3")


def normalize_sensor_window(records: List[List[float]]) -> List[List[float]]:
    """Z-score normalize each sensor column across the telemetry window."""
    if not records:
        return []
    num_rows = len(records)
    num_cols = len(records[0])
    means = [sum(row[c] for row in records) / num_rows for c in range(num_cols)]
    stds = []
    for c in range(num_cols):
        var = sum((row[c] - means[c]) ** 2 for row in records) / max(1, num_rows)
        stds.append((var ** 0.5) + 1e-6)

    normalized = []
    for row in records:
        normalized.append([round((row[c] - means[c]) / stds[c], 6) for c in range(num_cols)])
    return normalized


def archive_raw_batch(batch_records: List[Dict[str, Any]]) -> None:
    """Persist raw decoded telemetry records to S3 Data Lake raw zone."""
    if not RAW_BUCKET or not batch_records:
        return
    now = datetime.now(timezone.utc)
    key = (
        f"raw/year={now.year}/month={now.month:02d}/day={now.day:02d}/"
        f"telemetry-{now.strftime('%H%M%S%f')}.json"
    )
    body = "\n".join(json.dumps(r) for r in batch_records)
    s3_client.put_object(Bucket=RAW_BUCKET, Key=key, Body=body.encode("utf-8"))


def forward_to_inference(payload: Dict[str, Any]) -> Dict[str, Any]:
    """Send normalized sliding window payload to ECS Fargate inference service."""
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        INFERENCE_ENDPOINT,
        data=data,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=REQUEST_TIMEOUT_SEC) as resp:
        return json.loads(resp.read().decode("utf-8"))


def lambda_handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    raw_records: List[Dict[str, Any]] = []
    grouped_windows: Dict[str, Dict[str, Any]] = defaultdict(
        lambda: {"plant_id": "UNKNOWN", "readings": [], "latest_ts": None}
    )

    for record in event.get("Records", []):
        try:
            payload_bytes = base64.b64decode(record["kinesis"]["data"])
            msg = json.loads(payload_bytes.decode("utf-8"))
            raw_records.append(msg)

            asset_id = msg["asset_id"]
            grouped_windows[asset_id]["plant_id"] = msg.get("plant_id", "PLANT-DEFAULT")
            grouped_windows[asset_id]["latest_ts"] = msg.get(
                "timestamp", datetime.now(timezone.utc).isoformat()
            )
            if "sensors" in msg:
                grouped_windows[asset_id]["readings"].append(msg["sensors"])
            elif "sensor_window" in msg:
                grouped_windows[asset_id]["readings"].extend(msg["sensor_window"])
        except Exception as exc:
            logger.error(f"Failed to decode Kinesis record: {exc}")

    archive_raw_batch(raw_records)

    processed_assets = 0
    failed_assets = 0
    for asset_id, bundle in grouped_windows.items():
        if not bundle["readings"]:
            continue
        norm_window = normalize_sensor_window(bundle["readings"])
        inference_payload = {
            "asset_id": asset_id,
            "plant_id": bundle["plant_id"],
            "timestamp": bundle["latest_ts"],
            "sensor_window": norm_window,
        }
        try:
            result = forward_to_inference(inference_payload)
            logger.info(
                f"Inference complete asset={asset_id} score={result.get('composite_drift_score')} "
                f"severity={result.get('severity')}"
            )
            processed_assets += 1
        except urllib.error.URLError as exc:
            logger.error(f"Inference call failed for asset={asset_id}: {exc}")
            failed_assets += 1

    return {
        "statusCode": 200 if failed_assets == 0 else 207,
        "processed_assets": processed_assets,
        "failed_assets": failed_assets,
        "total_records": len(raw_records),
    }
