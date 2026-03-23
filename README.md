# Batch Report Processor

A production-grade batch data processing pipeline built with Spring Batch and orchestrated with Apache Airflow. Processes large CSV datasets, applies business rules, aggregates results, and generates summary reports — designed to handle millions of records reliably with retry logic, skip policies, and full audit logging.

## Tech Stack

- **Java 17** · Spring Boot 3.x · Spring Batch 5
- **Orchestration:** Apache Airflow 2.x (Python DAG)
- **Database:** PostgreSQL · Spring Data JPA · Flyway
- **Resilience:** Configurable retry, skip, and restart policies
- **Monitoring:** Spring Batch Admin-compatible metadata tables · Custom listeners
- **Build:** Maven · Docker

## Architecture

```
Airflow DAG
    └── trigger Spring Batch job via REST API
            └── Step 1: Read CSV chunks (chunk size: 1000)
            └── Step 2: Validate & transform records
            └── Step 3: Write to PostgreSQL
            └── Step 4: Aggregate and generate summary report
            └── Step 5: Email/notify on completion
```

## Features

- Chunk-oriented processing with configurable chunk size
- Parallel step execution using Spring Batch partitioning
- Skip policy — skips malformed records, logs them separately
- Retry policy — retries transient DB errors (up to 3 times)
- Restartable jobs — resume from last checkpoint on failure
- Job parameters support for dynamic input file paths and date ranges
- Apache Airflow DAG for scheduling, dependency management, and alerting
- Full audit trail: job execution, step execution, and item-level skip logs
- REST endpoint to trigger jobs and check status

## Getting Started

### Run with Maven

```bash
git clone https://github.com/ijasalik/batch-report-processor.git
cd batch-report-processor
mvn spring-boot:run
```

### Trigger a job manually

```bash
curl -X POST http://localhost:8080/api/v1/jobs/sales-report \
  -H "Content-Type: application/json" \
  -d '{"inputFile": "data/sales_2025_01.csv", "reportDate": "2025-01-31"}'
```

### Check job status

```bash
curl http://localhost:8080/api/v1/jobs/{jobExecutionId}/status
```

## Project Structure

```
src/main/java/com/ijasalik/batch/
├── config/
│   └── BatchConfig.java           # Job, Step, datasource config
├── job/
│   └── SalesReportJobConfig.java  # Full job definition
├── reader/
│   └── SalesCsvItemReader.java    # FlatFileItemReader config
├── processor/
│   └── SalesRecordProcessor.java  # Validation + transformation
├── writer/
│   └── SalesRecordWriter.java     # JPA batch writer
├── model/
│   ├── SalesRecord.java           # Raw CSV row
│   └── SalesSummary.java          # Aggregated output
├── listener/
│   ├── JobCompletionListener.java # Post-job summary logging
│   └── SkipRecordListener.java    # Skip audit logging
└── service/
    └── JobLauncherService.java    # REST-triggered job launcher

dags/
└── sales_report_dag.py            # Airflow DAG
```

## Running Tests

```bash
mvn test
```

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `DB_URL` | H2 in-memory | PostgreSQL JDBC URL |
| `DB_USERNAME` | `sa` | Database username |
| `DB_PASSWORD` | `` | Database password |
| `BATCH_CHUNK_SIZE` | `1000` | Records per chunk |
| `BATCH_SKIP_LIMIT` | `100` | Max skippable records before job fails |
| `BATCH_RETRY_LIMIT` | `3` | Max retries on transient errors |
| `INPUT_DIR` | `./data` | Directory for input CSV files |
| `OUTPUT_DIR` | `./reports` | Directory for output reports |

## Airflow Setup

1. Copy `dags/sales_report_dag.py` to your Airflow DAGs folder
2. Set Airflow variable `batch_api_url` to your Spring Boot base URL
3. The DAG runs daily at 02:00, passing yesterday's date as the report date

## License

MIT
