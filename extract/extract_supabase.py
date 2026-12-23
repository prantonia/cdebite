"""Supabase (Postgres) -> GCS lake -> BigQuery raw, incrementally, in three stages.

  check    For each table, run one cheap query: SELECT COUNT(*), MAX(<watermark column>).
           If MAX is not newer than the extract watermark, nothing changed and the table is skipped.
           If COUNT dropped since the last extract, rows were deleted: logged as a warning.
  extract  Pull only rows newer than the extract watermark, write them to the lake as Parquet,
           register the file in ops.lake_files, move the extract watermark forward.
  load     Append lake files not yet loaded (ops.lake_files.loaded_at IS NULL) to raw.supabase__<table>,
           mark them loaded, move the load watermark forward.

Nothing is downloaded or loaded twice: each stage only handles what is newer than its own watermark.
Raw is append-only; the dbt staging models keep the latest version of each row.

Usage:
  python extract/extract_supabase.py                         # all stages, all tables
  python extract/extract_supabase.py --stage check
  python extract/extract_supabase.py --stage extract --tables orders payments
  python extract/extract_supabase.py --list-tables
"""

import argparse
import decimal
import io
import json
import logging
import os
import re
from datetime import UTC, datetime

import boto3
import pandas as pd
import sqlalchemy as sa
from dotenv import load_dotenv
from google.cloud import bigquery, secretmanager, storage

SOURCE = "supabase"

# table -> watermark column (couriers and order_items have no updated_at)
TABLES = {
    "users": "updated_at",
    "restaurants": "updated_at",
    "couriers": "created_at",
    "orders": "updated_at",
    "order_items": "created_at",
    "payments": "updated_at",
}

log = logging.getLogger("extract_supabase")


# settings and clients
def project():
    return os.environ["GCP_PROJECT_ID"]


def bq_client():
    return bigquery.Client(project=project(), location=os.getenv("GCP_REGION", "europe-west3"))


def safe_batch_id(batch_id):
    """Airflow run ids contain ':' and '+'; keep only characters that are safe in file paths."""
    return re.sub(r"[^A-Za-z0-9_.-]", "", batch_id.replace("+00:00", "")) or "manual"


def now():
    return datetime.now(UTC)


def get_secret(secret_id):
    """Read a secret from GCP Secret Manager (an environment variable overrides it locally)."""
    env_name = secret_id.upper().replace("-", "_")  # aws-access-key-id -> AWS_ACCESS_KEY_ID
    if os.getenv(env_name):
        return os.environ[env_name]
    client = secretmanager.SecretManagerServiceClient()
    name = f"projects/{project()}/secrets/{secret_id}/versions/latest"
    return client.access_secret_version(name=name).payload.data.decode("utf-8")


def parse_db_credentials(ssm_value):
    """The SSM value is JSON with keys: username, password, host, database_name."""
    creds = json.loads(ssm_value)
    missing = {"username", "password", "host", "database_name"} - creds.keys()
    if missing:
        raise ValueError(f"SSM parameter is missing keys: {sorted(missing)}")
    return creds


def get_db_engine():
    """Credentials are read from AWS SSM on every run, so a password change never breaks the pipeline."""
    ssm = boto3.client(
        "ssm",
        region_name=os.getenv("AWS_REGION", "eu-central-1"),
        aws_access_key_id=get_secret("aws-access-key-id"),
        aws_secret_access_key=get_secret("aws-secret-access-key"),
    )
    parameter = ssm.get_parameter(Name=os.environ["SUPABASE_SSM_PARAMETER"], WithDecryption=True)
    creds = parse_db_credentials(parameter["Parameter"]["Value"])
    url = sa.URL.create(
        "postgresql+psycopg2",
        username=creds["username"],
        password=creds["password"],
        host=creds["host"].strip(),
        port=int(os.getenv("SUPABASE_PORT", "5432")),
        database=creds["database_name"],
    )
    return sa.create_engine(url, connect_args={"sslmode": "require", "connect_timeout": 20})


def db_schema():
    return os.getenv("SUPABASE_SCHEMA", "public")


# ops tables (watermarks, audit, lake register)
def run_query(bq, sql, **params):
    """Run a parameterised BigQuery query; every keyword becomes a STRING or INT64 parameter."""
    query_params = [
        bigquery.ScalarQueryParameter(name, "INT64" if isinstance(value, int) else "STRING", value)
        for name, value in params.items()
    ]
    return list(bq.query(sql, job_config=bigquery.QueryJobConfig(query_parameters=query_params)).result())


def get_watermark(bq, entity, stage):
    rows = run_query(
        bq,
        f"SELECT last_watermark, last_source_count FROM `{project()}.ops.ingestion_watermarks` "
        "WHERE source = @source AND entity = @entity AND stage = @stage",
        source=SOURCE,
        entity=entity,
        stage=stage,
    )
    return (rows[0].last_watermark, rows[0].last_source_count) if rows else (None, None)


def set_watermark(bq, entity, stage, column, value, batch_id, source_count=None):
    run_query(
        bq,
        f"""
        MERGE `{project()}.ops.ingestion_watermarks` t
        USING (SELECT @source AS source, @entity AS entity, @stage AS stage) s
        ON t.source = s.source AND t.entity = s.entity AND t.stage = s.stage
        WHEN MATCHED THEN UPDATE SET
            watermark_column = @column, last_watermark = @value, last_batch_id = @batch,
            last_source_count = SAFE_CAST(NULLIF(@count, '') AS INT64), updated_at = CURRENT_TIMESTAMP()
        WHEN NOT MATCHED THEN INSERT
            (source, entity, stage, watermark_column, last_watermark, last_source_count, last_batch_id, updated_at)
            VALUES (@source, @entity, @stage, @column, @value, SAFE_CAST(NULLIF(@count, '') AS INT64), @batch,
                    CURRENT_TIMESTAMP())
        """,
        source=SOURCE,
        entity=entity,
        stage=stage,
        column=column,
        value=value,
        batch=batch_id,
        count="" if source_count is None else str(source_count),
    )


def append_rows(bq, table, rows):
    """Append rows with a load job (not streaming), so they can be updated straight away."""
    job_config = bigquery.LoadJobConfig(write_disposition="WRITE_APPEND")
    bq.load_table_from_json(rows, f"{project()}.ops.{table}", job_config=job_config).result()


def new_audit(batch_id, entity, stage):
    return {
        "batch_id": batch_id,
        "source": SOURCE,
        "entity": entity,
        "stage": stage,
        "status": "running",
        "window_from": None,
        "window_to": None,
        "rows_extracted": 0,
        "rows_loaded": 0,
        "files": 0,
        "gcs_uri": None,
        "message": None,
        "started_at": now().isoformat(),
        "finished_at": None,
    }


def finish_audit(bq, audit):
    audit["finished_at"] = now().isoformat()
    append_rows(bq, "ingestion_audit", [audit])
    return {k: audit[k] for k in ("entity", "stage", "status", "rows_extracted", "rows_loaded", "files", "message")}


# change detection
def compare_with_watermark(source_count, source_max, last_watermark, last_count):
    """Decide whether a table needs extracting.

    Returns (changed, status, message). Pure function, so it is unit-tested.
    """
    if source_max is None:
        return False, "no_data", "table is empty"
    if last_watermark is None:
        return True, "success", "first extract"
    deleted = last_count is not None and source_count < last_count
    message = (
        f"row count fell from {last_count} to {source_count}: rows were deleted at the source" if deleted else None
    )
    if pd.Timestamp(source_max) > pd.Timestamp(last_watermark):
        return True, "warning" if deleted else "success", message or "new or updated rows"
    return False, "warning" if deleted else "skipped", message or "no change since last extract"


def check_table(engine, bq, table, batch_id):
    audit = new_audit(batch_id, table, "check")
    column = TABLES[table]
    try:
        sql = sa.text(f'SELECT COUNT(*) AS n, MAX("{column}") AS max_wm FROM "{db_schema()}"."{table}"')
        with engine.connect() as conn:
            source_count, source_max = conn.execute(sql).one()
        last_watermark, last_count = get_watermark(bq, table, "extract")
        changed, status, message = compare_with_watermark(source_count, source_max, last_watermark, last_count)
        audit.update(
            status=status,
            message=message,
            window_from=last_watermark,
            window_to=pd.Timestamp(source_max).isoformat() if source_max is not None else None,
        )
        if status == "warning":
            log.warning("%s: %s", table, message)
        log.info("%s: changed=%s (%s)", table, changed, message)
        summary = finish_audit(bq, audit)
        summary["changed"] = changed
        return summary
    except Exception as exc:
        audit.update(status="failed", message=str(exc)[:1000])
        finish_audit(bq, audit)
        raise


def pending_entities(bq):
    """Tables with lake files that were extracted but never loaded (e.g. a load that failed after its retries)."""
    rows = run_query(
        bq,
        f"SELECT DISTINCT entity FROM `{project()}.ops.lake_files` WHERE source = @source AND loaded_at IS NULL",
        source=SOURCE,
    )
    return {row.entity for row in rows}


def check_for_changes(batch_id, tables=None):
    """Return the tables that have new or updated rows, or lake files still waiting to be loaded.

    Without the second part, a file whose load failed would be orphaned: the next check sees no
    change in the source, so the load task is never scheduled for that table again.
    """
    engine, bq = get_db_engine(), bq_client()
    tables = tables or list(TABLES)
    results = [check_table(engine, bq, t, safe_batch_id(batch_id)) for t in tables]
    changed = {r["entity"] for r in results if r["changed"]}
    pending = pending_entities(bq) - changed
    if pending:
        log.warning("files extracted earlier but never loaded, loading them now: %s", sorted(pending))
    return [t for t in tables if t in changed or t in pending]


# extract: source -> lake
def prepare_dataframe(df, batch_id, source_name, loaded_at):
    """Make the data Parquet/BigQuery-friendly and add the load metadata columns."""
    df = df.copy()
    for col in df.columns:
        if col.endswith("_at"):
            # every timestamp column ends in _at; this also gives all-empty columns a real type
            df[col] = pd.to_datetime(df[col], utc=True)
        elif df[col].dtype == object:
            sample = df[col].dropna()
            if not sample.empty and isinstance(sample.iloc[0], decimal.Decimal):
                df[col] = df[col].astype(float)  # money columns; cast to NUMERIC in dbt
            elif not sample.empty and isinstance(sample.iloc[0], bool):
                df[col] = df[col].astype("boolean")
            else:
                # UUIDs and text -> plain strings
                df[col] = df[col].map(lambda v: None if pd.isna(v) else str(v)).astype("string")
    df["_loaded_at"] = loaded_at
    df["_batch_id"] = batch_id
    df["_source_file"] = source_name
    return df


def to_parquet_bytes(df):
    buffer = io.BytesIO()
    # BigQuery documents Parquet TIMESTAMP loads at millisecond/microsecond precision, so write microseconds
    df.to_parquet(buffer, index=False, compression="snappy", coerce_timestamps="us", allow_truncated_timestamps=True)
    return buffer.getvalue()


def extract_table(table, batch_id, engine=None, gcs=None, bq=None):
    batch_id = safe_batch_id(batch_id)
    engine, gcs, bq = engine or get_db_engine(), gcs or storage.Client(project=project()), bq or bq_client()
    bucket = os.environ["GCS_LAKE_BUCKET"]
    column = TABLES[table]
    audit = new_audit(batch_id, table, "extract")
    try:
        last_watermark, _ = get_watermark(bq, table, "extract")
        audit["window_from"] = last_watermark
        where = f'WHERE "{column}" > CAST(:watermark AS timestamptz)' if last_watermark else ""
        query = sa.text(f'SELECT * FROM "{db_schema()}"."{table}" {where} ORDER BY "{column}"')
        count_sql = sa.text(f'SELECT COUNT(*) FROM "{db_schema()}"."{table}"')
        with engine.connect() as conn:
            df = pd.read_sql(query, conn, params={"watermark": last_watermark} if last_watermark else {})
            source_count = conn.execute(count_sql).scalar_one()

        audit["rows_extracted"] = len(df)
        if df.empty:
            audit.update(status="skipped", message="no rows newer than the extract watermark")
            return finish_audit(bq, audit)

        extracted_at = now()
        df = prepare_dataframe(df, batch_id, f"supabase:{db_schema()}.{table}", extracted_at)
        path = f"raw/supabase/{table}/extracted_date={extracted_at:%Y-%m-%d}/{table}_{batch_id}.parquet"
        gcs.bucket(bucket).blob(path).upload_from_string(to_parquet_bytes(df))
        gcs_uri = f"gs://{bucket}/{path}"

        new_watermark = df[column].max().isoformat()
        append_rows(
            bq,
            "lake_files",
            [
                {
                    "gcs_uri": gcs_uri,
                    "source": SOURCE,
                    "entity": table,
                    "source_object": f"{db_schema()}.{table}",
                    "source_fingerprint": new_watermark,
                    "partition_key": None,
                    "row_count": len(df),
                    "batch_id": batch_id,
                    "extracted_at": extracted_at.isoformat(),
                    "loaded_at": None,
                    "load_batch_id": None,
                }
            ],
        )
        set_watermark(bq, table, "extract", column, new_watermark, batch_id, source_count)
        audit.update(status="success", files=1, gcs_uri=gcs_uri, window_to=new_watermark)
        log.info("%s: extracted %s rows to %s", table, len(df), gcs_uri)
        return finish_audit(bq, audit)
    except Exception as exc:
        audit.update(status="failed", message=str(exc)[:1000])
        finish_audit(bq, audit)
        raise


# load: lake -> warehouse
def load_table(table, batch_id, bq=None):
    batch_id = safe_batch_id(batch_id)
    bq = bq or bq_client()
    audit = new_audit(batch_id, table, "load")
    try:
        pending = run_query(
            bq,
            f"SELECT gcs_uri FROM `{project()}.ops.lake_files` "
            "WHERE source = @source AND entity = @entity AND loaded_at IS NULL ORDER BY extracted_at",
            source=SOURCE,
            entity=table,
        )
        uris = [row.gcs_uri for row in pending]
        if not uris:
            audit.update(status="skipped", message="no new lake files to load")
            return finish_audit(bq, audit)

        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition="WRITE_APPEND",
            schema_update_options=[bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION],
        )
        job = bq.load_table_from_uri(uris, f"{project()}.raw.{SOURCE}__{table}", job_config=job_config)
        job.result()

        run_query(
            bq,
            f"UPDATE `{project()}.ops.lake_files` SET loaded_at = CURRENT_TIMESTAMP(), load_batch_id = @batch "
            "WHERE source = @source AND entity = @entity AND loaded_at IS NULL "
            "AND gcs_uri IN UNNEST(SPLIT(@uris, '|'))",
            batch=batch_id,
            source=SOURCE,
            entity=table,
            uris="|".join(uris),
        )
        set_watermark(bq, table, "load", "lake_file", uris[-1], batch_id)
        audit.update(status="success", rows_loaded=job.output_rows, files=len(uris), gcs_uri=uris[-1])
        log.info("%s: loaded %s rows from %s file(s)", table, job.output_rows, len(uris))
        return finish_audit(bq, audit)
    except Exception as exc:
        audit.update(status="failed", message=str(exc)[:1000])
        finish_audit(bq, audit)
        raise


# command line
def main():
    load_dotenv()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Supabase -> GCS lake -> BigQuery raw")
    parser.add_argument("--stage", choices=["check", "extract", "load", "all"], default="all")
    parser.add_argument("--tables", nargs="*", choices=list(TABLES), default=list(TABLES))
    parser.add_argument("--batch-id", default=now().strftime("%Y%m%dT%H%M%S"))
    parser.add_argument("--list-tables", action="store_true", help="only list the tables in the database")
    args = parser.parse_args()

    if args.list_tables:
        print("\n".join(sa.inspect(get_db_engine()).get_table_names(schema=db_schema())))
        return

    if args.stage == "check":
        print("changed:", check_for_changes(args.batch_id, args.tables))
    elif args.stage == "extract":
        for table in args.tables:
            extract_table(table, args.batch_id)
    elif args.stage == "load":
        for table in args.tables:
            load_table(table, args.batch_id)
    else:
        for table in check_for_changes(args.batch_id, args.tables):
            extract_table(table, args.batch_id)
        for table in args.tables:  # also picks up files extracted earlier but not loaded yet
            load_table(table, args.batch_id)


if __name__ == "__main__":
    main()
