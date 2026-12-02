# Unified Data Onboarding Platform

**Metadata-driven batch ingestion | PySpark · Azure Databricks · Parquet · YAML**

A reusable ingestion framework designed to reduce dataset-specific ETL development. Dataset configuration drives CSV/JSON ingestion, schema checks, quality rules, quarantine and Bronze/Silver processing.

## Architecture

```mermaid
flowchart LR
 A[Raw CSV or JSON] --> B[Universal reader]
 C[YAML and JSON schemas] --> B
 B --> D[Schema and DQ validation]
 D --> E[Bronze good Parquet]
 D --> F[Bronze bad Parquet]
 E --> G[Silver transformation]
 G --> H[Partitioned Silver Parquet]
 D -.-> I[Run metadata]
 G -.-> I
 I --> J[Parquet audit history]
```

The upstream [Kafka ingestion project](https://github.com/divin-di/Binance_Transaction_Streaming) can supply landed events. Transfer to cloud storage and ADF orchestration are deployment integration steps, not automated by this repository.

## Implementation map

| Component | Source |
|---|---|
| Runtime widgets and dataset selection | [main.py](src/pipeline/main.py) |
| Layer processing and status | [dataset_processor.py](src/pipeline_logic/dataset_processor.py) |
| Format routing and schema parsing | [universal_reader.py](src/readers/universal_reader.py) |
| Validation | [validation](src/validation/) |
| Audit history | [run_metadata_writer.py](src/observability/run_metadata_writer.py) |
| Dataset configuration | [pipeline.yml](configs/pipeline.yml) |

## Run in Databricks

1. Import the repository into a Databricks workspace with Spark available.
2. Install dependencies from requirements.txt and configure authorized storage access.
3. Adapt the workspace paths in the entrypoint and processor and the dataset paths in YAML to your environment. Prepare the JSON schema and raw files.
4. Run the entrypoint in a notebook context with dbutils available. Set widgets config_path, layer (bronze, silver or both), and dataset (all or a configured name).
5. Inspect good/bad Bronze outputs, Silver partitions and metadata under the configured storage locations.

Do not run against production storage without reviewing overwrite behavior.

## Design decisions and review

- Batch-first execution separates ingestion from downstream processing.
- Bronze isolates rejected records; Silver reads accepted Parquet and adds ingestion metadata.
- Silver uses overwrite mode and ingestion-date partitioning; incremental merge semantics are not implemented.
- The processor emits flat counters, while the metadata writer expects nested metrics and timestamps. Audit counters may be zero or incomplete until aligned.
- Workspace and metadata paths are hard-coded; portability requires configuration changes.
- Critical dataset exceptions can be returned as metadata rather than failing orchestration. Validate failure propagation and schema fallback behavior.

## Validation checklist

Use synthetic CSV/JSON inputs containing valid and invalid rows. Reconcile input, accepted and rejected counts; verify audit counts, failure signaling and rerun behavior. Runtime tests have not been performed as part of this documentation review.

## Roadmap

Align metadata contracts, externalize paths, add automated tests and idempotent Delta writes, then integrate orchestration and monitoring. Gold and native streaming processing are future extensions.
