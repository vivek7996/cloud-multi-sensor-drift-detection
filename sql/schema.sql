-- Cognizant Cloud-Native Industrial Telemetry & Drift Detection Platform
-- PostgreSQL Relational Schema

CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- -----------------------------------------------------------------------------
-- 1. Industrial Assets Registry
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS assets (
    asset_id        VARCHAR(64) PRIMARY KEY,
    asset_name      VARCHAR(128) NOT NULL,
    asset_type      VARCHAR(64) NOT NULL,
    facility_zone   VARCHAR(64) NOT NULL,
    status          VARCHAR(32) NOT NULL DEFAULT 'ACTIVE',
    installed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_assets_facility_zone ON assets (facility_zone);
CREATE INDEX IF NOT EXISTS idx_assets_status ON assets (status);

-- -----------------------------------------------------------------------------
-- 2. Multi-Sensor Drift Events
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS drift_events (
    event_id            UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    asset_id            VARCHAR(64) NOT NULL REFERENCES assets (asset_id) ON DELETE CASCADE,
    window_start        TIMESTAMPTZ NOT NULL,
    window_end          TIMESTAMPTZ NOT NULL,
    euclidean_distance  DOUBLE PRECISION NOT NULL,
    cosine_distance     DOUBLE PRECISION NOT NULL,
    mahalanobis_score   DOUBLE PRECISION NOT NULL,
    is_anomaly          BOOLEAN NOT NULL DEFAULT FALSE,
    severity            VARCHAR(16) NOT NULL DEFAULT 'NORMAL',
    s3_archive_key      VARCHAR(512),
    recorded_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_drift_events_asset_recorded
    ON drift_events (asset_id, recorded_at DESC);

CREATE INDEX IF NOT EXISTS idx_drift_events_anomaly_flag
    ON drift_events (is_anomaly, recorded_at DESC);

-- -----------------------------------------------------------------------------
-- 3. Predictive Maintenance Alerts
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS maintenance_alerts (
    alert_id        UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
    event_id        UUID NOT NULL REFERENCES drift_events (event_id) ON DELETE CASCADE,
    asset_id        VARCHAR(64) NOT NULL REFERENCES assets (asset_id) ON DELETE CASCADE,
    alert_status    VARCHAR(32) NOT NULL DEFAULT 'OPEN',
    priority        VARCHAR(16) NOT NULL DEFAULT 'HIGH',
    summary         TEXT NOT NULL,
    acknowledged_by VARCHAR(128),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at     TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_maintenance_alerts_asset_status
    ON maintenance_alerts (asset_id, alert_status);

CREATE INDEX IF NOT EXISTS idx_maintenance_alerts_created_at
    ON maintenance_alerts (created_at DESC);
