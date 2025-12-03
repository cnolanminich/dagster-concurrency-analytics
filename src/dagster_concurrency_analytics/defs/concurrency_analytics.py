import datetime
import os

import duckdb
import pandas as pd
from dagster import AssetExecutionContext, Config, MaterializeResult, MetadataValue, asset
from dagster._core.storage.dagster_run import DagsterRunStatus, RunsFilter
from dagster_graphql import DagsterGraphQLClient


class ConcurrencyStatsConfig(Config):
    """Configuration for the run_concurrency_stats asset."""

    days: int = 30


GRAPHQL_URL = os.getenv("DAGSTER_GRAPHQL_URL", "https://your-org.dagster.cloud/graphql")
GRAPHQL_TOKEN_ENV_VAR = "DAGSTER_CLOUD_API_TOKEN"


RUNS_QUERY = """
query RunsQuery($filter: RunsFilter, $limit: Int) {
  pipelineRunsOrError(filter: $filter, limit: $limit) {
    ... on Runs {
      results {
        runId
        startTime
        endTime
      }
    }
  }
}
"""


@asset(description="Run concurrency percentiles via GraphQL API (requires auth)")
def run_concurrency_stats_graphql(context: AssetExecutionContext, config: ConcurrencyStatsConfig) -> MaterializeResult:
    """
    Fetch Dagster runs via GraphQL, then use DuckDB SQL to compute concurrent
    runs over 5-second buckets and aggregate percentiles.

    Args:
        config: Configuration object with 'days' parameter (default: 30)
    """
    # --- GraphQL client setup ---
    token = os.environ[GRAPHQL_TOKEN_ENV_VAR]

    # Parse the URL to extract hostname, port, and scheme
    from urllib.parse import urlparse
    parsed_url = urlparse(GRAPHQL_URL)
    hostname = parsed_url.hostname
    port = parsed_url.port
    use_https = parsed_url.scheme == "https"

    # Set up headers with the API token
    headers = {
        "Dagster-Cloud-Api-Token": token,
    }

    client = DagsterGraphQLClient(
        hostname=hostname,
        port_number=port,
        use_https=use_https,
        headers=headers,
    )

    # --- Fetch runs for the configured number of days ---
    days_ago_ts = int(
        (datetime.datetime.utcnow() - datetime.timedelta(days=config.days)).timestamp()
    )

    variables = {
        "filter": {
            "createdAfter": days_ago_ts,
        },
        "limit": 5000,  # adjust / add pagination as needed
    }

    result = client._execute(query=RUNS_QUERY, variables=variables)
    runs = result["pipelineRunsOrError"]["results"]

    if not runs:
        # Return empty frame with expected columns so downstream assets don't explode
        return pd.DataFrame(
            columns=[
                "run_date",
                "_5th_percentile",
                "_25th_percentile",
                "_50th_percentile",
                "_75th_percentile",
                "_90th_percentile",
                "_95th_percentile",
                "max_concurrent_runs",
            ]
        )

    # --- Pandas preprocessing ---
    df = pd.DataFrame(runs)

    # normalize names to match your SQL
    df = df.rename(columns={"runId": "run_id", "startTime": "start_time", "endTime": "end_time"})

    # timestamps as pandas datetimes
    df["start_time"] = pd.to_datetime(df["start_time"], unit="s", errors="coerce")
    df["end_time"] = pd.to_datetime(df["end_time"], unit="s", errors="coerce")

    df = df.dropna(subset=["start_time"])

    # --- DuckDB: concurrency analysis ---
    con = duckdb.connect()
    con.register("runs", df)

    # Note: this is adapted to DuckDB syntax (INTERVALs, generate_series, etc.)
    sql = f"""
    WITH seconds_in_day AS (
      SELECT unnest(generate_series(0, 86400 - 1, 5)) AS sec
    ),
    base_days AS (
      SELECT unnest(generate_series(
        CURRENT_DATE - INTERVAL {config.days} DAY,
        CURRENT_DATE,
        INTERVAL 1 DAY
      )) AS days
    ),
    days_and_seconds AS (
      SELECT
        base_days.days,
        base_days.days + CAST(seconds_in_day.sec AS INTEGER) * INTERVAL '1 SECOND' AS start_bucket,
        base_days.days + CAST(seconds_in_day.sec + 5 AS INTEGER) * INTERVAL '1 SECOND' AS end_bucket
      FROM base_days
      CROSS JOIN seconds_in_day
    ),
    concurrency_times AS (
      SELECT
        days_and_seconds.days,
        days_and_seconds.start_bucket,
        days_and_seconds.end_bucket,
        COUNT(runs.run_id) AS runs_running
      FROM days_and_seconds
      LEFT JOIN runs
        ON runs.start_time < days_and_seconds.end_bucket
        AND (runs.end_time > days_and_seconds.start_bucket OR runs.end_time IS NULL)
        AND date_trunc('day', runs.start_time) = days_and_seconds.days
      GROUP BY 1, 2, 3
    )
    SELECT
      days::DATE AS run_date,
      percentile_cont(0.05) WITHIN GROUP (ORDER BY runs_running)::INT AS _5th_percentile,
      percentile_cont(0.25) WITHIN GROUP (ORDER BY runs_running)::INT AS _25th_percentile,
      percentile_cont(0.5) WITHIN GROUP (ORDER BY runs_running)::INT AS _50th_percentile,
      percentile_cont(0.75) WITHIN GROUP (ORDER BY runs_running)::INT AS _75th_percentile,
      percentile_cont(0.9) WITHIN GROUP (ORDER BY runs_running)::INT AS _90th_percentile,
      percentile_cont(0.95) WITHIN GROUP (ORDER BY runs_running)::INT AS _95th_percentile,
      MAX(runs_running) AS max_concurrent_runs
    FROM concurrency_times
    GROUP BY days
    ORDER BY run_date DESC
    """

    result_df = con.execute(sql).df()

    # --- Calculate summary statistics for metadata and logging ---
    if not result_df.empty:
        # Calculate median of all percentiles across all days (convert numpy types to Python types)
        median_5th = float(result_df["_5th_percentile"].median())
        median_25th = float(result_df["_25th_percentile"].median())
        median_50th = float(result_df["_50th_percentile"].median())
        median_75th = float(result_df["_75th_percentile"].median())
        median_90th = float(result_df["_90th_percentile"].median())
        median_95th = float(result_df["_95th_percentile"].median())
        overall_max_concurrency = int(result_df["max_concurrent_runs"].max())
        total_days_analyzed = len(result_df)

        # Log summary information
        context.log.info(f"Analyzed {total_days_analyzed} days of run data (requested: {config.days} days)")
        context.log.info(f"Median percentiles across all days: p5={median_5th:.1f}, p25={median_25th:.1f}, p50={median_50th:.1f}, p75={median_75th:.1f}, p90={median_90th:.1f}, p95={median_95th:.1f}")
        context.log.info(f"Overall maximum concurrency: {overall_max_concurrency}")

        # Create markdown table for complete dataframe
        complete_table = result_df.to_markdown(index=False)

        return MaterializeResult(
            metadata={
                "total_days_analyzed": MetadataValue.int(total_days_analyzed),
                "median_5th_percentile": MetadataValue.float(float(round(median_5th, 2))),
                "median_25th_percentile": MetadataValue.float(float(round(median_25th, 2))),
                "median_50th_percentile": MetadataValue.float(float(round(median_50th, 2))),
                "median_75th_percentile": MetadataValue.float(float(round(median_75th, 2))),
                "median_90th_percentile": MetadataValue.float(float(round(median_90th, 2))),
                "median_95th_percentile": MetadataValue.float(float(round(median_95th, 2))),
                "max_concurrency": MetadataValue.int(overall_max_concurrency),
                "row_count": MetadataValue.int(len(result_df)),
                "complete_data": MetadataValue.md(complete_table),
            }
        )
    else:
        context.log.warning(f"No run data found for the last {config.days} days")
        return MaterializeResult(
            metadata={
                "total_days_analyzed": MetadataValue.int(0),
                "row_count": MetadataValue.int(0),
                "note": MetadataValue.text(f"No runs found in the last {config.days} days"),
            }
        )


@asset(description="Run concurrency percentiles via Dagster instance (no auth required)")
def run_concurrency_stats_dagster_instance(context: AssetExecutionContext, config: ConcurrencyStatsConfig) -> MaterializeResult:
    """
    Fetch Dagster runs from the local instance, then use DuckDB SQL to compute
    concurrent runs over 5-second buckets and aggregate percentiles.

    This version accesses run data directly from the Dagster instance without
    requiring GraphQL authentication, making it suitable for local development.

    Args:
        config: Configuration object with 'days' parameter (default: 30)
    """
    # --- Get runs from local instance ---
    instance = context.instance

    # Calculate the cutoff timestamp
    days_ago = datetime.datetime.utcnow() - datetime.timedelta(days=config.days)
    days_ago_ts = days_ago.timestamp()

    # Query runs from the instance
    context.log.info(f"Fetching runs from local instance for the last {config.days} days")

    # Get run records with timing information
    run_records = instance.get_run_records(
        filters=RunsFilter(
            created_after=days_ago,
        ),
        limit=5000,  # adjust as needed
    )

    if not run_records:
        context.log.warning(f"No run data found for the last {config.days} days")
        return MaterializeResult(
            metadata={
                "total_days_analyzed": MetadataValue.int(0),
                "row_count": MetadataValue.int(0),
                "note": MetadataValue.text(f"No runs found in the last {config.days} days"),
            }
        )

    # --- Convert to pandas DataFrame ---
    runs_data = []
    for record in run_records:
        if record.start_time is not None:
            runs_data.append({
                "run_id": record.dagster_run.run_id,
                "start_time": record.start_time,
                "end_time": record.end_time,
            })

    if not runs_data:
        context.log.warning("No runs with start times found")
        return MaterializeResult(
            metadata={
                "total_days_analyzed": MetadataValue.int(0),
                "row_count": MetadataValue.int(0),
                "note": MetadataValue.text("No runs with start times found"),
            }
        )

    df = pd.DataFrame(runs_data)

    # timestamps as pandas datetimes
    df["start_time"] = pd.to_datetime(df["start_time"], unit="s", errors="coerce")
    df["end_time"] = pd.to_datetime(df["end_time"], unit="s", errors="coerce")

    df = df.dropna(subset=["start_time"])

    context.log.info(f"Processing {len(df)} runs")

    # --- DuckDB: concurrency analysis ---
    con = duckdb.connect()
    con.register("runs", df)

    # Same SQL as the GraphQL version
    sql = f"""
    WITH seconds_in_day AS (
      SELECT unnest(generate_series(0, 86400 - 1, 5)) AS sec
    ),
    base_days AS (
      SELECT unnest(generate_series(
        CURRENT_DATE - INTERVAL {config.days} DAY,
        CURRENT_DATE,
        INTERVAL 1 DAY
      )) AS days
    ),
    days_and_seconds AS (
      SELECT
        base_days.days,
        base_days.days + CAST(seconds_in_day.sec AS INTEGER) * INTERVAL '1 SECOND' AS start_bucket,
        base_days.days + CAST(seconds_in_day.sec + 5 AS INTEGER) * INTERVAL '1 SECOND' AS end_bucket
      FROM base_days
      CROSS JOIN seconds_in_day
    ),
    concurrency_times AS (
      SELECT
        days_and_seconds.days,
        days_and_seconds.start_bucket,
        days_and_seconds.end_bucket,
        COUNT(runs.run_id) AS runs_running
      FROM days_and_seconds
      LEFT JOIN runs
        ON runs.start_time < days_and_seconds.end_bucket
        AND (runs.end_time > days_and_seconds.start_bucket OR runs.end_time IS NULL)
        AND date_trunc('day', runs.start_time) = days_and_seconds.days
      GROUP BY 1, 2, 3
    )
    SELECT
      days::DATE AS run_date,
      percentile_cont(0.05) WITHIN GROUP (ORDER BY runs_running)::INT AS _5th_percentile,
      percentile_cont(0.25) WITHIN GROUP (ORDER BY runs_running)::INT AS _25th_percentile,
      percentile_cont(0.5) WITHIN GROUP (ORDER BY runs_running)::INT AS _50th_percentile,
      percentile_cont(0.75) WITHIN GROUP (ORDER BY runs_running)::INT AS _75th_percentile,
      percentile_cont(0.9) WITHIN GROUP (ORDER BY runs_running)::INT AS _90th_percentile,
      percentile_cont(0.95) WITHIN GROUP (ORDER BY runs_running)::INT AS _95th_percentile,
      MAX(runs_running) AS max_concurrent_runs
    FROM concurrency_times
    GROUP BY days
    ORDER BY run_date DESC
    """

    result_df = con.execute(sql).df()

    # --- Calculate summary statistics for metadata and logging ---
    if not result_df.empty:
        # Calculate median of all percentiles across all days (convert numpy types to Python types)
        median_5th = float(result_df["_5th_percentile"].median())
        median_25th = float(result_df["_25th_percentile"].median())
        median_50th = float(result_df["_50th_percentile"].median())
        median_75th = float(result_df["_75th_percentile"].median())
        median_90th = float(result_df["_90th_percentile"].median())
        median_95th = float(result_df["_95th_percentile"].median())
        overall_max_concurrency = int(result_df["max_concurrent_runs"].max())
        total_days_analyzed = len(result_df)

        # Log summary information
        context.log.info(f"Analyzed {total_days_analyzed} days of run data (requested: {config.days} days)")
        context.log.info(f"Median percentiles across all days: p5={median_5th:.1f}, p25={median_25th:.1f}, p50={median_50th:.1f}, p75={median_75th:.1f}, p90={median_90th:.1f}, p95={median_95th:.1f}")
        context.log.info(f"Overall maximum concurrency: {overall_max_concurrency}")

        # Create markdown table for complete dataframe
        complete_table = result_df.to_markdown(index=False)

        return MaterializeResult(
            metadata={
                "total_days_analyzed": MetadataValue.int(total_days_analyzed),
                "median_5th_percentile": MetadataValue.float(float(round(median_5th, 2))),
                "median_25th_percentile": MetadataValue.float(float(round(median_25th, 2))),
                "median_50th_percentile": MetadataValue.float(float(round(median_50th, 2))),
                "median_75th_percentile": MetadataValue.float(float(round(median_75th, 2))),
                "median_90th_percentile": MetadataValue.float(float(round(median_90th, 2))),
                "median_95th_percentile": MetadataValue.float(float(round(median_95th, 2))),
                "max_concurrency": MetadataValue.int(overall_max_concurrency),
                "row_count": MetadataValue.int(len(result_df)),
                "complete_data": MetadataValue.md(complete_table),
            }
        )
    else:
        context.log.warning(f"No run data found for the last {config.days} days")
        return MaterializeResult(
            metadata={
                "total_days_analyzed": MetadataValue.int(0),
                "row_count": MetadataValue.int(0),
                "note": MetadataValue.text(f"No runs found in the last {config.days} days"),
            }
        )
