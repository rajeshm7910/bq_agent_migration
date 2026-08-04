# BigQuery Data Agent & Dataset Migration Utilities

This utility suite provides CLI tools to:
1.  Export, import, and clone BigQuery Data Agents (also known as Conversational Analytics Agents) across projects and locations.
2.  Migrate entire BigQuery datasets (tables, views, materialized views, ML models, and UDF routines) from one GCP project to another.

## Prerequisites

1.  **Python 3.9+** is required.
2.  Install the required dependencies:
    ```bash
    pip install google-cloud-geminidataanalytics google-cloud-bigquery protobuf pytest
    ```
3.  Ensure your environment is authenticated with Google Cloud:
    ```bash
    gcloud auth application-default login
    ```
4.  Enable the **Data Analytics API with Gemini** (`geminidataanalytics.googleapis.com`) and **BigQuery API** on both source and target GCP projects.

## Project Structure

- `bq_agent_migration.py`: CLI script for migrating/cloning Data Agents.
- `bq_dataset_migration.py`: CLI script for migrating BigQuery datasets (tables, views, routines, models).
- `test_migration.py`: Unit tests for agent migration.
- `test_dataset_migration.py`: Unit tests for dataset migration.
- `requirements.txt`: Python package dependencies list.

## Usage - BigQuery Data Agent Migration

### 1. Export Agent Configuration
To download an existing agent's configuration to a local JSON file:
```bash
python bq_agent_migration.py export \
  --name "projects/<SOURCE_PROJECT>/locations/global/dataAgents/<AGENT_ID>" \
  --output my_agent_backup.json
```

### 2. Import Agent Configuration
To create a new agent from a saved JSON file, applying project/dataset/table name transformations:
```bash
python bq_agent_migration.py import \
  --input my_agent_backup.json \
  --parent "projects/<TARGET_PROJECT>/locations/global" \
  --agent-id "my-imported-agent" \
  --project-map "source-project:target-project" \
  --dataset-map "source-dataset:target-dataset" \
  --table-map "source-table:target-table" \
  --replace-in-sql
```
*Note: The `--replace-in-sql` flag will recursively scan and update SQL queries in verified (golden) queries to use the target project/dataset/table values.*

### 3. Clone Direct (In-Memory)
To clone an agent from one project to another in a single command (in-memory):
```bash
python bq_agent_migration.py clone \
  --source "projects/<SOURCE_PROJECT>/locations/global/dataAgents/<AGENT_ID>" \
  --target-parent "projects/<TARGET_PROJECT>/locations/global" \
  --target-agent-id "my-cloned-agent" \
  --project-map "source-project:target-project" \
  --dataset-map "source-dataset:target-dataset" \
  --table-map "source-table:target-table" \
  --replace-in-sql
```

---

## Usage - BigQuery Dataset Migration

To migrate an entire dataset from one project to another, copying tables and models while recreating and translating view/UDF query definitions:

```bash
python bq_dataset_migration.py \
  --source-project "my-source-project" \
  --source-dataset "my_source_dataset" \
  --target-project "my-target-project" \
  --target-dataset "my_target_dataset" \
  --location "US" \
  --replace-in-views
```

### Parameters:
*   `--source-project`: Source GCP project ID.
*   `--source-dataset`: Source BigQuery dataset ID.
*   `--target-project`: Target GCP project ID.
*   `--target-dataset`: Target BigQuery dataset ID.
*   `--location`: Optional. The location for the target dataset (e.g. `US`, `EU`, `us-central1`). If omitted, it automatically matches the source dataset's location.
*   `--replace-in-views`: Optional. If specified, rewrites hardcoded references to the source project and dataset inside view queries, UDF functions, and stored procedures to use the target project and dataset.

---

## Running Unit Tests
To run the mock-based unit tests to verify the translation, cleaning, and renaming logic:
```bash
python -m pytest
```

