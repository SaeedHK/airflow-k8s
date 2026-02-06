# Airflow on K8s

A prototype GIS data pipeline for processing satellite thermal imagery at the field level.

## Overview

This project implements a prototype DAG workflow for GIS data processing. The pipeline downloads satellite tiles, clips them to Areas of Interest (AOIs), and computes field-level temperature averages using polygon masking. Built on Apache Airflow running on Kubernetes with the KubernetesExecutor, each task runs in its own worker pod, with handlers implementing business logic through PythonOperator calls.

## Pipeline Workflow

The pipeline uses a 3-DAG workflow that processes satellite thermal data from tiles down to individual agricultural fields.

### DAG Structure

```
DAG1: trigger_download_tiles_data
│
├── get_tiles (handler)
│
└── TriggerDagRunOperator [for each Tile]
         │
         ▼
    DAG2: download_tile_data
    │
    ├── download_tile_data (handler) → Tile TIFF to S3
    ├── extract_aois (handler) → Clip tile to AOI bounds → AOI TIFFs to S3
    │
    └── TriggerDagRunOperator [for each AOI]
              │
              ▼
         DAG3: compute_aoi_data
         │
         ├── Read AOI TIFF from S3
         ├── get_fields(aoi_id) → Get field polygons
         │
         └── For each Field:
             ├── Polygon mask extraction (shapely + rasterio)
             └── Compute avg temperature → Store JSON result
```

### DAG Descriptions

| DAG                           | Purpose                                                                                        |
| ----------------------------- | ---------------------------------------------------------------------------------------------- |
| `trigger_download_tiles_data` | Entry point. Fetches Tiles and triggers DAG2 for each one using dynamic task mapping.          |
| `download_tile_data`          | Downloads thermal data for a Tile, extracts AOI clips, and triggers DAG3 for each AOI.         |
| `compute_aoi_data`            | Computes field-level temperature averages using polygon masking within the AOI's thermal data. |

DAGs are chained using `TriggerDagRunOperator` with dynamic task mapping (`.expand()`), allowing parallel processing of multiple AOIs and fields.

### Data Flow

```
Satellite API → Tile TIFF (S3)
                    │
                    ├── AOI 1 TIFF (S3) → Field 1 JSON (S3)
                    │                   → Field 2 JSON (S3)
                    │
                    └── AOI 2 TIFF (S3) → Field 3 JSON (S3)
```

### Domain Models

| Model             | Description                                            |
| ----------------- | ------------------------------------------------------ |
| `Tile`            | Large satellite image covering a geographic region     |
| `AOI`             | Area of Interest within a Tile (e.g., park, farm area) |
| `FieldModel`      | Individual field with polygon geometry within an AOI   |
| `PolygonGeometry` | GeoJSON-compatible polygon with shapely conversion     |

### DAG Config Models

DAG configurations are validated at trigger time using Pydantic models:

| Model                       | DAG                  | Fields                                                     |
| --------------------------- | -------------------- | ---------------------------------------------------------- |
| `DownloadTileDataDagConfig` | `download_tile_data` | `tile_id`, `date`, `force_refresh`                         |
| `ComputeAoiDataDagConfig`   | `compute_aoi_data`   | `tile_id`, `aoi_id`, `date`, `aoi_s3_key`, `force_refresh` |

## Project Structure

```
airflow-k8s/
├── dags/                     # Airflow DAG files
│   ├── trigger_download_tiles_data.py
│   ├── download_tile_data.py
│   └── compute_aoi_data.py
├── src/
│   └── airflow_k8s/          # Main Python package
│       ├── logger.py         # Shared logger
│       ├── config.py         # Environment config (pydantic-settings)
│       ├── constants.py      # S3 key patterns
│       ├── s3.py             # S3 client utilities
│       ├── models/           # Pydantic models
│       │   ├── domain.py     # Domain models (Tile, AOI, FieldModel, PolygonGeometry)
│       │   └── dag_config.py # DAG config models for validation at trigger
│       └── handlers/         # Handler functions with Pydantic schemas
│           ├── data.py       # Mock data functions (get_tiles, get_aois, get_fields)
│           ├── download_tile_data.py   # Tile download and AOI extraction
│           └── compute_aoi_data.py     # Field temperature computation
├── docker/
│   ├── worker/Dockerfile     # Worker image (DAGs + src + dependencies)
│   └── base/Dockerfile       # Base image (DAGs only, for scheduler/webserver/triggerer)
├── helm/
│   └── airflow-k8s/          # Helm chart (wraps official Airflow chart)
│       ├── Chart.yaml
│       ├── values.yaml       # Base configuration
│       └── values-dev.yaml   # Local dev configuration (Minikube)
├── .github/workflows/
│   └── ci.yml                # Lint, typecheck, tests
└── tests/
    ├── test_models.py
    ├── test_data.py
    └── test_handlers.py
```

## Development

### Prerequisites

- Python 3.12 with [Poetry 2.2.1](https://python-poetry.org/)
- [Minikube 1.37](https://minikube.sigs.k8s.io/)
- [Helm 3.19](https://helm.sh/)
- Docker

### Running Locally with Minikube

Start minikube with dags and src mounts (keep this terminal running):

```bash
make minikube-start
```

In a separate terminal, deploy Airflow:

```bash
make k8s-start
```

Access the UIs:

```bash
make all-ui
# Airflow:  http://localhost:8080
# MinIO:    http://localhost:9001 (minioadmin/minioadmin)
# Grafana:  http://localhost:3000 (admin/admin)
```

Teardown:

```bash
make k8s-stop
```

### Live Development

Both `dags/` and `src/airflow_k8s/` are mounted into the cluster via hostPath volumes:

- **DAG changes** are picked up within ~10-15 seconds
- **Handler changes** take effect on the next task execution

No Docker image rebuild is required for code changes during development.

### Code Quality

```bash
make format      # Format code with ruff
make lint        # Lint code with ruff
make typecheck   # Type check with pyright
```

### Tests

```bash
make test             # All tests
make test-unit        # Unit tests only
make test-integration # Integration tests (requires MinIO, see below)
```

Integration tests need a running MinIO instance:

```bash
docker compose -f docker-compose.test.yml up -d
make test-integration
docker compose -f docker-compose.test.yml down
```

### Make Targets

| Command                    | Description                              |
| -------------------------- | ---------------------------------------- |
| `make format`              | Format code with ruff                    |
| `make lint`                | Lint code with ruff                      |
| `make typecheck`           | Type check with pyright                  |
| `make test`                | Run all tests                            |
| `make test-unit`           | Run unit tests only                      |
| `make test-integration`    | Run integration tests (requires MinIO)   |
| `make minikube-start`      | Start Minikube with dags and src mounts  |
| `make k8s-start`           | Deploy Airflow to Minikube               |
| `make k8s-stop`            | Remove Airflow deployment and namespace  |
| `make all-ui`              | Start all port-forwards                  |
| `make stop-port-forwards`  | Stop all port-forward processes          |

## Architecture

### Docker Images

| Image             | Contents                     | Used by                                  |
| ----------------- | ---------------------------- | ---------------------------------------- |
| `airflow-k8s-base`   | DAGs only                    | Scheduler, webserver, triggerer, dag-processor |
| `airflow-k8s-worker` | DAGs + src + dependencies    | Worker pods                              |

### KubernetesExecutor

With KubernetesExecutor, each Airflow task runs in its own worker pod. Tasks use PythonOperator to call handler functions directly within the worker pod.

## Observability

The stack includes Grafana for log exploration. Logs are pushed in JSON format to Loki, providing a convenient framework for searching and filtering logs across all worker pods.

## Related

- [Apache Airflow Issue #56498](https://github.com/apache/airflow/issues/56498)
