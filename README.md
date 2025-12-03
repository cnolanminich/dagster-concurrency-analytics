# Dagster Concurrency Analytics

This project analyzes Dagster run concurrency to compute percentile metrics for concurrent runs over 5-second intervals.

## Overview

This project provides **two assets** for analyzing concurrency:

### 1. `run_concurrency_stats_graphql` - GraphQL API Analysis
- Queries Dagster Cloud via GraphQL API
- **Requires authentication** (API token)
- Use for analyzing Dagster Cloud deployments
- Can query any accessible Dagster Cloud instance

### 2. `run_concurrency_stats_dagster_instance` - Dagster Instance Analysis
- Queries the Dagster instance directly
- **No authentication required**
- Use for local development and testing
- Analyzes runs from the current instance

Both assets:
- Use DuckDB to analyze concurrency patterns in 5-second buckets
- Compute daily percentile metrics (5th, 25th, 50th, 75th, 90th, 95th) and max concurrent runs
- Support configurable time periods (default: 30 days)

## Environment Variables

**Only required for `run_concurrency_stats_graphql` (GraphQL version):**

```bash
export DAGSTER_GRAPHQL_URL="https://your-org.dagster.cloud/graphql"
export DAGSTER_CLOUD_API_TOKEN="your-api-token"
```

**Not required for `run_concurrency_stats_dagster_instance`** - it uses the instance directly.

## Getting started

### Installing dependencies

**Option 1: uv**

Ensure [`uv`](https://docs.astral.sh/uv/) is installed following their [official documentation](https://docs.astral.sh/uv/getting-started/installation/).

Create a virtual environment, and install the required dependencies using _sync_:

```bash
uv sync
```

Then, activate the virtual environment:

| OS | Command |
| --- | --- |
| MacOS | ```source .venv/bin/activate``` |
| Windows | ```.venv\Scripts\activate``` |

**Option 2: pip**

Install the python dependencies with [pip](https://pypi.org/project/pip/):

```bash
python3 -m venv .venv
```

Then activate the virtual environment:

| OS | Command |
| --- | --- |
| MacOS | ```source .venv/bin/activate``` |
| Windows | ```.venv\Scripts\activate``` |

Install the required dependencies:

```bash
pip install -e ".[dev]"
```

### Running Dagster

Start the Dagster UI web server:

```bash
dg dev
```

Open http://localhost:3000 in your browser to see the project.

## Asset Details

Both assets share the same configuration and output format.

### Configuration

**Parameters:**
- `days` (int, default: 30): Number of days to analyze
- `deployments` (list[str], default: []): List of Dagster Cloud deployment names to query
  - Empty list (default) = automatically discover and query ALL active deployments (including branch deployments)
  - Specify deployment names to query specific deployments (e.g., ["data-eng-prod", "data-eng-staging"])
  - Only applies to `run_concurrency_stats_graphql`

**To override the defaults:**

Query all active deployments for 60 days (default behavior):
```yaml
days: 60
```

Query specific deployments only (aggregates runs from specified deployments):
```yaml
days: 30
deployments: ["data-eng-prod", "data-eng-staging"]
```

Programmatically:
```python
from dagster import materialize

# All active deployments (default)
materialize(
    [run_concurrency_stats_graphql],
    run_config={"ops": {"run_concurrency_stats_graphql": {"config": {"days": 60}}}}
)

# Specific deployments only
materialize(
    [run_concurrency_stats_graphql],
    run_config={"ops": {"run_concurrency_stats_graphql": {"config": {
        "days": 30,
        "deployments": ["data-eng-prod", "data-eng-staging"]
    }}}}
)
```

**Returns:** A DataFrame with the following columns:
- `run_date`: The date for the analysis
- `_5th_percentile`: 5th percentile of concurrent runs
- `_25th_percentile`: 25th percentile of concurrent runs
- `_50th_percentile`: Median concurrent runs
- `_75th_percentile`: 75th percentile of concurrent runs
- `_90th_percentile`: 90th percentile of concurrent runs
- `_95th_percentile`: 95th percentile of concurrent runs
- `max_concurrent_runs`: Maximum concurrent runs observed

**Metadata provided:**
- Total runs analyzed
- Number of deployments queried (GraphQL version only)
- Deployment names (GraphQL version only)
- Median of each percentile across all days
- Maximum concurrency observed
- Complete data table with all daily statistics

**How it works (GraphQL version):**
1. If no deployments specified (default):
   - Queries Dagster Cloud for all deployments via GraphQL
   - Filters to active deployments (includes both main and branch deployments)
   - Iterates through each discovered deployment
2. If deployments are specified:
   - Uses the provided deployment names
3. For each deployment:
   - Sets the `Dagster-Cloud-Deployment` header to target that deployment
   - Fetches run data via GraphQL API from that specific deployment
4. Aggregates runs from all queried deployments into a single dataset
5. Processes timestamps using pandas
6. Uses DuckDB SQL to compute concurrency for every 5-second bucket throughout each day
7. Aggregates daily statistics using percentile functions

**How it works (Instance version):**
1. Fetches run data directly from the local Dagster instance
2. Processes timestamps using pandas
3. Uses DuckDB SQL to compute concurrency for every 5-second bucket throughout each day
4. Aggregates daily statistics using percentile functions

## Dependencies

- `dagster`: Orchestration framework
- `dagster-graphql`: GraphQL client for Dagster API
- `duckdb`: In-process analytical database for concurrency analysis
- `pandas`: Data manipulation and analysis

## Learn more

To learn more about this template and Dagster in general:

- [Dagster Documentation](https://docs.dagster.io/)
- [Dagster University](https://courses.dagster.io/)
- [Dagster Slack Community](https://dagster.io/slack)
