"""
AWS Cloud-Native Multi-Sensor Drift Detection Inference Service
Implements sliding-window preprocessing, PyTorch Autoencoder latent drift scoring
(Euclidean, Cosine, and Mahalanobis distances), DynamoDB state tracking,
RDS PostgreSQL event logging, and Amazon SNS alerting.
"""

import json
import logging
import os
import time
from datetime import datetime, timezone
from typing import Dict, List, Optional

import boto3
import numpy as np
import psycopg2
import torch
import torch.nn as nn
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

# ---------------------------------------------------------------------------
# Configuration & Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format='{"time":"%(asctime)s","level":"%(levelname)s","logger":"%(name)s","msg":"%(message)s"}',
)
logger = logging.getLogger("drift-inference")

AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
DYNAMODB_TABLE = os.getenv("DYNAMODB_TABLE", "industrial-asset-drift-state")
SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "")
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = int(os.getenv("DB_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", "drift_detection")
DB_USER = os.getenv("DB_USER", "driftadmin")
DB_PASSWORD = os.getenv("DB_PASSWORD", "")

NUM_SENSORS = int(os.getenv("NUM_SENSORS", "6"))
WINDOW_SIZE = int(os.getenv("WINDOW_SIZE", "20"))
LATENT_DIM = int(os.getenv("LATENT_DIM", "4"))
DRIFT_THRESHOLD = float(os.getenv("DRIFT_THRESHOLD", "2.5"))

dynamodb = boto3.resource("dynamodb", region_name=AWS_REGION)
sns_client = boto3.client("sns", region_name=AWS_REGION)


# ---------------------------------------------------------------------------
# PyTorch Autoencoder Model
# ---------------------------------------------------------------------------
class MultiSensorAutoencoder(nn.Module):
    def __init__(self, input_dim: int, latent_dim: int = 4):
        super().__init__()
        self.encoder = nn.Sequential(
            nn.Linear(input_dim, 32),
            nn.ReLU(),
            nn.Linear(32, 16),
            nn.ReLU(),
            nn.Linear(16, latent_dim),
        )
        self.decoder = nn.Sequential(
            nn.Linear(latent_dim, 16),
            nn.ReLU(),
            nn.Linear(16, 32),
            nn.ReLU(),
            nn.Linear(32, input_dim),
        )

    def forward(self, x: torch.Tensor):
        z = self.encoder(x)
        recon = self.decoder(z)
        return recon, z


model = MultiSensorAutoencoder(input_dim=NUM_SENSORS, latent_dim=LATENT_DIM)
model.eval()
MODEL_PATH = os.getenv("MODEL_PATH", "/app/models/autoencoder.pt")
if os.path.exists(MODEL_PATH):
    model.load_state_dict(torch.load(MODEL_PATH, map_location="cpu"))
    logger.info(f"Loaded pretrained autoencoder weights from {MODEL_PATH}")
else:
    logger.warning("Pretrained weights not found; using initialized baseline model.")


# ---------------------------------------------------------------------------
# Pydantic Schemas
# ---------------------------------------------------------------------------
class TelemetryWindowRequest(BaseModel):
    asset_id: str = Field(..., example="TURBINE-001")
    plant_id: str = Field(..., example="PLANT-US-EAST-01")
    timestamp: Optional[str] = Field(default=None)
    sensor_window: List[List[float]] = Field(
        ..., description="2D matrix [window_size x num_sensors] of normalized readings"
    )


class DriftScoreResponse(BaseModel):
    asset_id: str
    timestamp: str
    euclidean_distance: float
    cosine_distance: float
    mahalanobis_distance: float
    reconstruction_mse: float
    composite_drift_score: float
    severity: str
    drift_detected: bool
    latency_ms: float


# ---------------------------------------------------------------------------
# Helper Functions: Preprocessing, Scoring, AWS Integrations
# ---------------------------------------------------------------------------
def preprocess_sliding_window(raw_window: List[List[float]]) -> np.ndarray:
    arr = np.asarray(raw_window, dtype=np.float32)
    if arr.ndim != 2 or arr.shape[1] != NUM_SENSORS:
        raise ValueError(f"Expected shape (N, {NUM_SENSORS}), got {arr.shape}")
    if arr.shape[0] > WINDOW_SIZE:
        arr = arr[-WINDOW_SIZE:]
    mean = arr.mean(axis=0, keepdims=True)
    std = arr.std(axis=0, keepdims=True) + 1e-6
    return (arr - mean) / std


def compute_latent_distances(
    z_current: np.ndarray,
    baseline_mean: np.ndarray,
    baseline_cov_inv: np.ndarray,
) -> Dict[str, float]:
    diff = z_current - baseline_mean

    # 1. Euclidean distance
    euclidean = float(np.linalg.norm(diff))

    # 2. Cosine distance (1 - cosine similarity)
    norm_curr = np.linalg.norm(z_current) + 1e-8
    norm_base = np.linalg.norm(baseline_mean) + 1e-8
    cosine_sim = float(np.dot(z_current, baseline_mean) / (norm_curr * norm_base))
    cosine_dist = max(0.0, 1.0 - cosine_sim)

    # 3. Mahalanobis distance
    mahal_sq = float(np.dot(np.dot(diff, baseline_cov_inv), diff.T))
    mahalanobis = float(np.sqrt(max(0.0, mahal_sq)))

    return {
        "euclidean": round(euclidean, 6),
        "cosine": round(cosine_dist, 6),
        "mahalanobis": round(mahalanobis, 6),
    }


def classify_severity(score: float) -> str:
    if score >= DRIFT_THRESHOLD * 2.0:
        return "CRITICAL"
    if score >= DRIFT_THRESHOLD * 1.4:
        return "HIGH"
    if score >= DRIFT_THRESHOLD:
        return "MEDIUM"
    return "LOW"


def update_dynamodb_state(asset_id: str, score: float, drift_detected: bool, ts: str) -> None:
    try:
        table = dynamodb.Table(DYNAMODB_TABLE)
        table.update_item(
            Key={"asset_id": asset_id},
            UpdateExpression=(
                "SET last_score = :s, drift_detected = :d, updated_at = :t "
                "ADD drift_streak :inc"
            ),
            ExpressionAttributeValues={
                ":s": str(round(score, 4)),
                ":d": drift_detected,
                ":t": ts,
                ":inc": 1 if drift_detected else 0,
            },
        )
    except Exception as exc:
        logger.error(f"DynamoDB state update failed for {asset_id}: {exc}")


def log_drift_event_rds(
    asset_id: str,
    plant_id: str,
    ts: str,
    distances: Dict[str, float],
    recon_mse: float,
    composite_score: float,
    severity: str,
) -> None:
    if not DB_PASSWORD:
        logger.debug("DB_PASSWORD not set; skipping RDS logging.")
        return
    conn = None
    try:
        conn = psycopg2.connect(
            host=DB_HOST,
            port=DB_PORT,
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD,
            connect_timeout=3,
        )
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO drift_events (
                    asset_id, plant_id, event_timestamp, euclidean_distance,
                    cosine_distance, mahalanobis_distance, reconstruction_mse,
                    composite_score, severity
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    asset_id,
                    plant_id,
                    ts,
                    distances["euclidean"],
                    distances["cosine"],
                    distances["mahalanobis"],
                    recon_mse,
                    composite_score,
                    severity,
                ),
            )
            if severity in ("HIGH", "CRITICAL"):
                cur.execute(
                    """
                    INSERT INTO maintenance_alerts (
                        asset_id, severity, alert_message, status, created_at
                    ) VALUES (%s, %s, %s, 'OPEN', %s)
                    """,
                    (
                        asset_id,
                        severity,
                        f"Multi-sensor drift detected (score={composite_score:.3f})",
                        ts,
                    ),
                )
        conn.commit()
    except Exception as exc:
        logger.error(f"RDS PostgreSQL logging failed for {asset_id}: {exc}")
    finally:
        if conn:
            conn.close()


def publish_sns_alert(asset_id: str, plant_id: str, severity: str, score: float, ts: str) -> None:
    if not SNS_TOPIC_ARN:
        return
    try:
        payload = {
            "asset_id": asset_id,
            "plant_id": plant_id,
            "severity": severity,
            "composite_drift_score": round(score, 4),
            "timestamp": ts,
            "message": f"[{severity}] Multi-sensor drift detected on {asset_id} at {plant_id}.",
        }
        sns_client.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=f"[{severity}] Drift Alert - {asset_id}",
            Message=json.dumps(payload),
        )
    except Exception as exc:
        logger.error(f"SNS publish failed for {asset_id}: {exc}")


# ---------------------------------------------------------------------------
# FastAPI Application & Endpoints
# ---------------------------------------------------------------------------
app = FastAPI(
    title="Industrial Multi-Sensor Drift Detection API",
    version="1.0.0",
    description="AWS ECS Fargate PyTorch Autoencoder Inference Service",
)


@app.get("/health")
def health_check():
    return {
        "status": "healthy",
        "service": "cloud-multi-sensor-drift-detection",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


@app.post("/infer", response_model=DriftScoreResponse)
def infer_drift(request: TelemetryWindowRequest):
    start_time = time.perf_counter()
    ts = request.timestamp or datetime.now(timezone.utc).isoformat()

    try:
        window_norm = preprocess_sliding_window(request.sensor_window)
    except ValueError as ve:
        raise HTTPException(status_code=422, detail=str(ve))

    tensor_in = torch.tensor(window_norm, dtype=torch.float32)
    with torch.no_grad():
        recon, latent = model(tensor_in)
        recon_mse = float(torch.mean((tensor_in - recon) ** 2).item())
        z_mean = latent.mean(dim=0).numpy()

    baseline_mean = np.zeros(LATENT_DIM, dtype=np.float32)
    baseline_cov_inv = np.eye(LATENT_DIM, dtype=np.float32)

    distances = compute_latent_distances(z_mean, baseline_mean, baseline_cov_inv)
    composite_score = (
        0.4 * distances["mahalanobis"]
        + 0.35 * distances["euclidean"]
        + 0.25 * (distances["cosine"] * 5.0)
        + recon_mse
    )
    severity = classify_severity(composite_score)
    drift_detected = composite_score >= DRIFT_THRESHOLD

    update_dynamodb_state(request.asset_id, composite_score, drift_detected, ts)
    if drift_detected:
        log_drift_event_rds(
            request.asset_id,
            request.plant_id,
            ts,
            distances,
            recon_mse,
            composite_score,
            severity,
        )
        if severity in ("HIGH", "CRITICAL"):
            publish_sns_alert(request.asset_id, request.plant_id, severity, composite_score, ts)

    latency_ms = round((time.perf_counter() - start_time) * 1000.0, 2)
    return DriftScoreResponse(
        asset_id=request.asset_id,
        timestamp=ts,
        euclidean_distance=distances["euclidean"],
        cosine_distance=distances["cosine"],
        mahalanobis_distance=distances["mahalanobis"],
        reconstruction_mse=round(recon_mse, 6),
        composite_drift_score=round(composite_score, 6),
        severity=severity,
        drift_detected=drift_detected,
        latency_ms=latency_ms,
    )
