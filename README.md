# NEXUS

NEXUS is a cluster-only TPC-DI lakehouse benchmark scaffold for VM/Spark/MinIO
deployments. Local runtime execution is not supported: operational state lives
under `/data` on the cluster VMs or in MinIO/S3A buckets.

Main flow:

```text
TPC-DI data -> Bronze -> Silver -> Gold -> quality metrics / audit / lineage
```

The current benchmark scope is TPC-DI only, with exactly three supported scale
factors:

```text
SF=3, SF=10, SF=50
```

## Architecture

Core services:

| Component | Purpose |
| --- | --- |
| Spark master/workers | Run generate, Bronze, Silver, and Gold jobs |
| MinIO/S3A | Store datasets, lakehouse outputs, and reports |
| Kafka | DLQ and event streaming |
| Airflow | Optional orchestration for longer workflows |
| Trino | Query lakehouse tables |
| Superset | BI dashboards |
| Hive Metastore | Catalog for Trino/Spark |
| Governance DB | Store audit, quality, and governance events |
| Marquez/OpenLineage | Lineage, enabled when configured |
| OpenMetadata | Metadata service, enabled through the metadata profile |

Repository map:

```text
cli/                    Operational CLI
common/                 Config, storage, registry, contracts
domains/tpc/            Catalog, schemas, quality rules, semantic rules
governance/             Quality, audit, lineage, recovery, quarantine
ingestion/              Data Caterer wrapper and TPC-DI adapters
processing/             TPC-DI Bronze/Silver/Gold Python processors
scripts/                Active Spark entrypoints
infra/docker/           Docker Compose for master/worker nodes
infra/terraform/aws/    AWS Terraform cluster
serving/                FastAPI, Trino, Superset, Streamlit configs
benchmark/              TPC-DI runner, scoring, correctness/resource audits
tests/                  Unit/workflow tests
```

## Active Scripts

The `scripts/` directory intentionally keeps only the entrypoints required for
the cluster benchmark flow:

```text
scripts/generate_tpc_spark.py   Generate benchmark CSV data with Spark
scripts/bronze_spark.py         Read datasets from S3A and write Bronze Parquet
scripts/silver_spark.py         Read Bronze, deduplicate/cleanse, write Silver
scripts/gold_spark.py           Read Silver and write Gold analytics outputs
```

Dashboard/demo/one-off scripts were removed to avoid accidental execution of
old flows.

## Requirements

On the operations machine or master VM:

- Linux VM, Ubuntu recommended.
- Docker and the Docker Compose plugin.
- Python virtualenv for the CLI.
- Terraform >= 1.6 if deploying AWS with Terraform.
- AWS CLI configured if using `infra/terraform/aws`.

Required runtime posture:

```text
NEXUS_RUNTIME_MODE=vm
NEXUS_RUNTIME_DIR=/data
NEXUS_DISTRIBUTED_MODE=true
NEXUS_GOVERNANCE_STORAGE=postgres
```

Do not set `NEXUS_RUNTIME_MODE=local`.

## Environment

Create the environment file from the template:

```bash
cp .env.example .env
```

Check at least these values:

```bash
NEXUS_RUNTIME_MODE=vm
NEXUS_RUNTIME_DIR=/data
NEXUS_DISTRIBUTED_MODE=true

MINIO_ENDPOINT=http://minio-1:9000
MINIO_ROOT_USER=minioadmin
MINIO_ROOT_PASSWORD=minioadmin
NEXUS_BUCKET=nexus-lakehouse
NEXUS_WAREHOUSE_BUCKET=data-lake-warehouse

SPARK_MASTER_URL=spark://spark-master:7077
KAFKA_BOOTSTRAP_SERVERS=kafka-1:9092,kafka-2:9092,kafka-3:9092

NEXUS_GOVERNANCE_STORAGE=postgres
NEXUS_GOVERNANCE_DATABASE_URL=postgresql://nexus_governance:nexus_governance@governance-db:5432/nexus_governance
```

When deployed through Terraform, the startup script rewrites `.env` on each VM
with the internal master, MinIO, Kafka, and Spark addresses.

## Deploy With Docker Compose

Use this path when you already have a master VM and want to run the service
stack directly on that machine.

```bash
cd /opt/nexus/NEXUS
cp .env.example .env
docker compose --env-file .env -f infra/docker/docker-compose.yml config --quiet
docker compose --env-file .env -f infra/docker/docker-compose.yml up -d
```

Check containers:

```bash
docker compose --env-file .env -f infra/docker/docker-compose.yml ps
```

Start the metadata profile if you need OpenMetadata/Marquez:

```bash
docker compose --env-file .env -f infra/docker/docker-compose.yml --profile metadata up -d
```

Stop the stack:

```bash
docker compose --env-file .env -f infra/docker/docker-compose.yml down
```

## Deploy With AWS Terraform

Terraform creates one public master VM and N private worker VMs.

Prepare AWS CLI and an SSH key:

```bash
aws sts get-caller-identity
ssh-keygen -t ed25519 -f ~/.ssh/nexus_aws -C "nexus-aws"
```

Create Terraform variables:

```bash
cd infra/terraform/aws
cp terraform.tfvars.example terraform.tfvars
```

Edit `terraform.tfvars`. At minimum, verify:

```hcl
ssh_public_key = "ssh-ed25519 ..."
allowed_admin_cidrs = ["<your-public-ip>/32"]
worker_count = 4
master_instance_type = "m5zn.3xlarge"
worker_instance_type = "m7i.xlarge"
```

Apply:

```bash
terraform init
terraform plan
terraform apply
```

SSH to the master:

```bash
ssh -i ~/.ssh/nexus_aws ubuntu@<master_public_ip>
```

The master startup script installs these helpers:

```bash
start-nexus-compose
nexus-spark-submit
nexus-run-workers
```

Worker VMs start Spark workers automatically on boot. To restart a worker
manually:

```bash
start-nexus-worker
stop-nexus-worker
```

Destroy AWS resources:

```bash
cd infra/terraform/aws
terraform destroy
```

## Post-Deploy Checks

Run on the master:

```bash
cd /opt/nexus/NEXUS
source .venv/bin/activate

python -m cli.nexus --help
python -m cli.nexus worker status
python -m cli.nexus registry list
python -m cli.nexus contract show --dataset tpcdi_dim_customer
python -m cli.nexus quality gx-suite --dataset tpcdi_dim_customer >/tmp/nexus_gx_suite.json
```

Check the Spark submit helper:

```bash
nexus-spark-submit --version
```

Main UIs:

| Service | URL |
| --- | --- |
| FastAPI | `http://<master-public-ip>:8000/docs` |
| Airflow | `http://<master-public-ip>:8080` |
| Spark master | `http://<master-public-ip>:8081` |
| Trino | `http://<master-public-ip>:8085` |
| Superset | `http://<master-public-ip>:8088` |
| MinIO Console | `http://<master-public-ip>:9001` |
| OpenMetadata | `http://<master-public-ip>:8585` |
| Marquez UI | `http://<master-public-ip>:3000` |

Expose these ports only to your admin CIDR.

## Generate Benchmark Data

NEXUS uses only these benchmark scales:

```text
SF=3, SF=10, SF=50
```

Generate data with the CLI:

```bash
python -m cli.nexus generate tpcdi --scale-factor 3 --error-profile moderate
python -m cli.nexus generate tpcdi --scale-factor 10 --error-profile moderate
python -m cli.nexus generate tpcdi --scale-factor 50 --error-profile moderate
```

Preview the command without running it:

```bash
python -m cli.nexus generate tpcdi --scale-factor 3 --dry-run
```

The CLI calls this Spark script:

```text
/opt/nexus/scripts/generate_tpc_spark.py
```

Default output locations:

```text
/data/datasets/tpcdi_sf3
/data/datasets/tpcdi_sf10
/data/datasets/tpcdi_sf50
```

For Spark medallion jobs, the dataset root can be overridden:

```bash
export TPCDI_SCALE_FACTOR=3
export NEXUS_TPCDI_DATASET_ROOT=s3a://data-lake-warehouse/datasets/tpcdi_sf3
```

## Run The Medallion Pipeline

Run from the master so the Spark driver can connect back to worker executors:

```bash
cd /opt/nexus/NEXUS

export TPCDI_SCALE_FACTOR=3
export NEXUS_WAREHOUSE_BUCKET=data-lake-warehouse

nexus-spark-submit /opt/nexus/scripts/bronze_spark.py
nexus-spark-submit /opt/nexus/scripts/silver_spark.py
nexus-spark-submit /opt/nexus/scripts/gold_spark.py
```

Change scale through `TPCDI_SCALE_FACTOR`:

```bash
export TPCDI_SCALE_FACTOR=10
nexus-spark-submit /opt/nexus/scripts/bronze_spark.py
nexus-spark-submit /opt/nexus/scripts/silver_spark.py
nexus-spark-submit /opt/nexus/scripts/gold_spark.py
```

Default paths:

```text
s3a://<warehouse-bucket>/datasets/tpcdi_sf<SF>
s3a://<warehouse-bucket>/lake/bronze/tpcdi
s3a://<warehouse-bucket>/lake/silver/tpcdi
s3a://<warehouse-bucket>/lake/gold/tpcdi
```

Override paths when needed:

```bash
export NEXUS_BRONZE_ROOT=s3a://data-lake-warehouse/lake/bronze/tpcdi
export NEXUS_SILVER_ROOT=s3a://data-lake-warehouse/lake/silver/tpcdi
export NEXUS_GOLD_ROOT=s3a://data-lake-warehouse/lake/gold/tpcdi
```

## Quality, Contracts, Governance

Show a contract:

```bash
python -m cli.nexus contract show --dataset tpcdi_dim_customer
```

Generate a Great Expectations suite payload:

```bash
python -m cli.nexus quality gx-suite --dataset tpcdi_dim_customer
```

Validate a cluster-accessible file:

```bash
python -m cli.nexus quality bronze-validate \
  --dataset tpcdi_dim_customer \
  --source /data/datasets/tpcdi_sf3/tpcdi_dim_customer.csv \
  --no-exit-on-fail
```

Semantic metadata:

```bash
python -m cli.nexus semantic list --domain tpc
python -m cli.nexus semantic show --dataset tpcdi_dim_customer
python -m cli.nexus semantic export --kind glossary --domain tpc
```

Deterministic governance-agent review:

```bash
python -m cli.nexus agent review --dataset tpcdi_dim_customer --batch-id manual
```

LLM-backed review is optional. Configure it only when needed:

```bash
export OPENAI_API_KEY=<key>
export OPENAI_BASE_URL=https://api.openai.com/v1
export NEXUS_AGENT_MODEL=<model>
```

## Failure Injection And Benchmark Scoring

Default TPC-DI source roots:

```text
/data/tpcdi/sf3
/data/tpcdi/sf10
/data/tpcdi/sf50
```

Run a clean baseline:

```bash
python -c "from benchmark.tpcdi.runner import TpcdiRunner; r=TpcdiRunner(scale_factor=3).run_milestone4(clean_outputs=True); print(r)"
```

Run one E2E scenario:

```bash
python -c "from benchmark.tpcdi.scenario_runner import TpcdiScenarioRunner; r=TpcdiScenarioRunner(scale_factor=3).run_scenario('tpcdi_trade_scenario','extra_field','trade',line_numbers=[100,200,300]); print(r['scoring_report']['summary'])"
```

Artifacts:

```text
/data/tpcdi/scenarios/<scenario_id>/injection_manifest.json
/data/tpcdi/scenarios/<scenario_id>/detected_errors.json
/data/tpcdi/scenarios/<scenario_id>/recovery_log.json
/data/tpcdi/scenarios/<scenario_id>/scoring_report.json
```

Primary scoring metrics:

| Metric | Meaning |
| --- | --- |
| `precision` | Share of detected errors that are true errors |
| `recall` | Share of injected errors that were detected |
| `f1_score` | Balance between precision and recall |
| `detection_rate` | Error detection rate |
| `recovery_rate` | Error recovery rate |
| `leakage_rate` | Errors that leaked through the pipeline |
| `false_positive_rate` | Incorrect alerts |
| `mttr_seconds` | Mean time to recover |

Use `readiness_score` only as an internal aggregate/dashboard metric when
needed. For reports, prefer the direct metrics above.

## OpenLineage

The Spark wrapper injects OpenLineage settings automatically when
`OPENLINEAGE_URL` is set:

```bash
export OPENLINEAGE_URL="http://marquez-api:5000"
export OPENLINEAGE_ENDPOINT="/api/v1/lineage"
export OPENLINEAGE_NAMESPACE="nexus"

nexus-spark-submit /opt/nexus/scripts/bronze_spark.py
```

Record lineage manually:

```bash
python -m cli.nexus lineage record \
  --job-name tpcdi_trade_scenario \
  --inputs bronze.tpcdi_trade \
  --outputs silver.tpcdi_trade
```

## Troubleshooting

Check runtime mode:

```bash
python - <<'PY'
from common.config import get_runtime_mode, get_effective_runtime_dir, get_spark_master_url
print(get_runtime_mode())
print(get_effective_runtime_dir())
print(get_spark_master_url())
PY
```

Expected result:

```text
vm
(PosixPath('/data'), 'vm')
spark://<master>:7077
```

If a Spark job cannot see MinIO:

```bash
grep -E 'MINIO_ENDPOINT|MINIO_ROOT_USER|NEXUS_WAREHOUSE_BUCKET|SPARK_MASTER_URL' .env
docker compose --env-file .env -f infra/docker/docker-compose.yml ps
```

If Great Expectations is too slow on a constrained environment:

```bash
export NEXUS_GX_ENABLED=false
```

If Python package versions are wrong:

```bash
source .venv/bin/activate
python -m pip show great_expectations jsonschema pyspark pytest
```

Restart the master stack:

```bash
docker compose --env-file .env -f infra/docker/docker-compose.yml restart
```

On a Terraform cluster:

```bash
sudo systemctl status docker
start-nexus-compose
nexus-run-workers -- "sudo systemctl status docker --no-pager"
```

## Development Checks

Before handing off changes:

```bash
source .venv/bin/activate
python -m compileall -q cli common governance ingestion processing benchmark scripts
python -m py_compile scripts/*.py
docker compose --env-file .env -f infra/docker/docker-compose.yml config --quiet
docker compose --env-file .env -f infra/docker/docker-compose.worker.yml config --quiet
```

Test suite:

```bash
python -m pytest -q
```

Some older tests may still emit non-blocking warnings. Do not ignore real
failures.
