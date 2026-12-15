# AWS Cloud-Native Industrial Telemetry & Multi-Sensor Drift Detection Platform

Enterprise-grade, cloud-native industrial telemetry ingestion, real-time multi-sensor drift detection, and predictive maintenance platform built on AWS and tailored to **Cognizant Engineering & Cloud Delivery Standards**.

---

## 1. Business Context & Problem Statement

Modern industrial manufacturing, energy, and process-engineering environments rely on hundreds of heterogeneous IoT sensors (vibration, temperature, pressure, acoustic, current) operating across distributed plant floors. Over time, physical wear, calibration shifts, environmental changes, and process anomalies cause **multi-sensor concept and data drift**—degrading asset reliability and causing unplanned downtime.

### Business Objectives
- **Minimize Unplanned Downtime:** Detect subtle, multi-dimensional sensor drift prior to catastrophic equipment failure.
- **Standardized Telemetry Governance:** Unify edge-to-cloud ingestion, schema validation, and immutable audit logging.
- **Actionable Predictive Maintenance:** Translate latent-space drift scores into prioritized maintenance alerts with SLA tracking.
- **Enterprise Scalability & FinOps:** Support thousands of concurrent industrial assets with serverless/containerized elasticity and predictable unit economics.

---

## 2. AWS Cloud Architecture

The platform follows an event-driven, decoupled microservices architecture on AWS:

```text
[Industrial Edge / PLC]
        │  MQTT / TLS 1.3
        ▼
  [AWS IoT Core] ──(IoT Rule)──► [Amazon Kinesis Data Streams]
                                        │
                 ┌──────────────────────┴──────────────────────┐
                 ▼                                             ▼
      [Amazon S3 Data Lake]                         [AWS Lambda Preprocessor]
   (Raw + Parquet / Lifecycle)                    (Windowing & Normalization)
                                                               │
                                                               ▼  HTTPS (Private ALB)
                                                  [Amazon ECS Fargate Service]
                                                (PyTorch Autoencoder + FastAPI)
                                                               │
                 ┌──────────────────────┬──────────────────────┼──────────────────────┐
                 ▼                      ▼                      ▼                      ▼
        [Amazon DynamoDB]    [Amazon RDS PostgreSQL]     [Amazon SNS]       [Amazon CloudWatch]
    (Asset State & Watermark) (Drift Events & Alerts)  (Ops Notifications) (Metrics, Logs, Alarms)
```

### Core AWS Services
| Component | AWS Service | Responsibility |
| :--- | :--- | :--- |
| **Edge Ingestion** | AWS IoT Core | Mutual-TLS device authentication, MQTT broker, and rule-based routing. |
| **Stream Backbone** | Amazon Kinesis Data Streams | High-throughput, ordered ingestion of multi-sensor telemetry frames. |
| **Data Lake** | Amazon S3 | Immutable raw telemetry landing zone (`raw/`) and Glacier archive (`archive/`) with lifecycle policies. |
| **Stream Preprocessing** | AWS Lambda | Consumes Kinesis batches, applies sliding-window normalization, and invokes the inference API. |
| **Inference Engine** | Amazon ECS Fargate | Serverless container hosting the PyTorch Autoencoder & FastAPI drift-scoring service. |
| **Hot State Store** | Amazon DynamoDB | Low-latency tracking of per-asset rolling state, baseline statistics, and drift streak counters. |
| **Relational Store** | Amazon RDS PostgreSQL | ACID-compliant storage for `assets`, `drift_events`, and `maintenance_alerts`. |
| **Alerting** | Amazon SNS | Fan-out notifications to maintenance teams, PagerDuty, or ticketing systems. |
| **Observability** | Amazon CloudWatch | Centralized structured JSON logs, custom drift metrics, and latency/error alarms. |

---

## 3. VPC Security & IAM Model

### Network Isolation (Defense-in-Depth)
- **Custom VPC (`10.20.0.0/16`)** spanning 2+ Availability Zones for high availability.
- **Public Subnets:** Host NAT Gateways and external-facing Application Load Balancers (if enabled).
- **Private Subnets:** Host ECS Fargate tasks, AWS Lambda ENIs, and RDS PostgreSQL instances with **zero direct internet ingress**.
- **Security Groups:** Strict least-privilege chaining:
  - Lambda SG → ECS Fargate SG (port `8000` only)
  - ECS Fargate SG → RDS PostgreSQL SG (port `5432` only)
- **VPC Endpoints:** Gateway endpoints for S3 and DynamoDB keep data-plane traffic off the public internet.

### IAM & Data Protection
- **Least-Privilege IAM Roles:** Dedicated execution and task roles for Lambda and ECS Fargate scoped to specific S3 buckets, DynamoDB tables, and SNS topics.
- **Encryption at Rest:** KMS/SSE-S3 encryption on S3 buckets, encrypted EBS/RDS storage, and DynamoDB server-side encryption.
- **Encryption in Transit:** TLS 1.3 for IoT Core, HTTPS for internal/external API calls, and SSL-enforced PostgreSQL connections.

---

## 4. Drift Detection Methodology

The FastAPI inference service (`app/main.py`) evaluates incoming sliding windows using a PyTorch Autoencoder latent representation and computes three complementary distance metrics against the asset's healthy baseline:
1. **Euclidean Distance ($L_2$):** Captures absolute magnitude shifts in latent feature space.
2. **Cosine Distance ($1 - \cos\theta$):** Captures directional correlation changes across sensors.
3. **Mahalanobis Distance:** Accounts for covariance structure across latent dimensions to detect multivariate anomalies.

A composite drift score triggers severity classification (`LOW`, `MEDIUM`, `HIGH`, `CRITICAL`), updates DynamoDB state, logs the event to RDS PostgreSQL, and publishes an SNS alert when thresholds are breached.

---

## 5. CI/CD & DevOps Workflow

Automated via **GitHub Actions** (`.github/workflows/deploy.yml`):
1. **Lint & Static Analysis:** `flake8` and `black --check` enforce Python code quality.
2. **Automated Testing:** `pytest` validates preprocessing, drift-scoring math, and API contracts.
3. **Container Build & Scan:** Multi-stage `Dockerfile` builds a slim, non-root production image.
4. **Amazon ECR Push:** Authenticates via IAM OIDC / credentials and pushes immutable SHA-tagged images.
5. **ECS Fargate Deployment:** Updates the ECS task definition and triggers a rolling zero-downtime deployment.

---

## 6. FinOps Optimization

- **Fargate Right-Sizing & Auto Scaling:** CPU/memory-based target tracking scales tasks down during off-shift plant hours.
- **S3 Intelligent-Tiering & Lifecycle Policies:** Transitions raw telemetry to S3 Standard-IA after 30 days and Glacier Deep Archive after 90 days.
- **DynamoDB On-Demand / Pay-Per-Request:** Eliminates over-provisioned RCU/WCU waste for bursty industrial workloads.
- **Lambda Memory Tuning:** Right-sized memory allocation balances execution duration and GB-second billing.
- **RDS Storage Autoscaling & Reserved Instances:** Predictable baseline capacity with automated storage expansion.

---

## 7. Repository Structure

```text
├── .github/workflows/deploy.yml   # GitHub Actions CI/CD pipeline
├── app/main.py                    # FastAPI + PyTorch drift detection service
├── lambda/preprocess_handler.py   # Kinesis stream preprocessor Lambda
├── sql/schema.sql                 # PostgreSQL schema, indexes & analytical queries
├── terraform/
│   ├── main.tf                    # VPC, S3, ECS, RDS, DynamoDB, SNS, IAM IaC
│   └── variables.tf               # Configurable Terraform variables
├── Dockerfile                     # Multi-stage production container build
├── requirements.txt               # Python runtime dependencies
└── README.md                      # Architecture & operational documentation
```

---

## 8. Setup & Deployment Instructions

### Prerequisites
- AWS CLI v2 configured with appropriate deployment permissions
- Terraform `>= 1.5.0`
- Docker `>= 24.0`
- Python `3.11+`

### 1. Provision AWS Infrastructure
```bash
cd terraform
terraform init
terraform plan -var="environment=prod" -var="db_password=<SECURE_PASSWORD>"
terraform apply -auto-approve -var="environment=prod" -var="db_password=<SECURE_PASSWORD>"
```

### 2. Initialize PostgreSQL Schema
```bash
psql -h <RDS_ENDPOINT> -U driftadmin -d drift_detection -f sql/schema.sql
```

### 3. Run Inference Service Locally
```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

### 4. Build & Run Container
```bash
docker build -t cloud-multi-sensor-drift-detection:latest .
docker run -p 8000:8000 cloud-multi-sensor-drift-detection:latest
```
