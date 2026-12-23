"""Client S3 (Parquet, partitioned by day) -> GCS lake -> BigQuery raw, one day at a time, in three stages.

  check    List the day's files in S3 and compare each file's ETag (a content fingerprint) with the files
           already registered in ops.lake_files. Only new or changed files need copying.
           A missing or empty day is reported as no_data and nothing is touched.
  extract  Copy only the new or changed files to the lake (same year=/month=/day= layout), adding the
           partition columns and load metadata; register each file; move the extract watermark.
  load     If the day has lake files not yet loaded, replace that day's rows in raw.s3__<entity> with the
           day's current lake files, mark them loaded, move the load watermark.

Usage:
  python extract/extract_s3.py --date 2026-10-05
  python extract/extract_s3.py --date 2026-10-05 --lookback 2 --stage check
"""

import argparse
import io
import logging
import os
import re
from datetime import UTC, date, datetime, timedelta

import boto3
import pandas as pd
from dotenv import load_dotenv
from google.api_core.exceptions import NotFound
from google.cloud import bigquery, secretmanager, storage

SOURCE = "s3"
ENTITIES = ["app_events", "driver_gps_pings"]

log = logging.getLogger("extract_s3")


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
    env_name = secret_id.upper().replace("-", "_")
    if os.getenv(env_name):
        return os.environ[env_name]
    client = secretmanager.SecretManagerServiceClient()
    name = f"projects/{project()}/secrets/{secret_id}/versions/latest"
    return client.access_secret_version(name=name).payload.data.decode("utf-8")


def s3_client():
    return boto3.client(
        "s3",
        region_name=os.getenv("AWS_REGION", "eu-central-1"),
        aws_access_key_id=get_secret("aws-access-key-id"),
        aws_secret_access_key=get_secret("aws-secret-access-key"),
    )


def partition_path(day):
    return f"year={day.year}/month={day.month:02d}/day={day.day:02d}"


def days_to_process(day, lookback):
    """The run's day plus `lookback` earlier days, oldest first (to catch partitions that arrive late)."""
    return [day - timedelta(days=n) for n in range(lookback, -1, -1)]


# ops tables (watermarks, audit, lake register)
def run_query(bq, sql, **params):
    query_params = [
        bigquery.ScalarQueryParameter(name, "INT64" if isinstance(value, int) else "STRING", value)
        for name, value in params.items()
    ]
    return list(bq.query(sql, job_config=bigquery.QueryJobConfig(query_parameters=query_params)).result())


def set_watermark(bq, entity, stage, day, batch_id):
    """Day watermarks only move forward (a lookback rerun of an older day never moves them back)."""
    run_query(
        bq,
        f"""
        MERGE `{project()}.ops.ingestion_watermarks` t
        USING (SELECT @source AS source, @entity AS entity, @stage AS stage) s
        ON t.source = s.source AND t.entity = s.entity AND t.stage = s.stage
        WHEN MATCHED AND t.last_watermark < @value THEN UPDATE SET
            last_watermark = @value, last_batch_id = @batch, updated_at = CURRENT_TIMESTAMP()
        WHEN NOT MATCHED THEN INSERT
            (source, entity, stage, watermark_column, last_watermark, last_batch_id, updated_at)
            VALUES (@source, @entity, @stage, 'partition_date', @value, @batch, CURRENT_TIMESTAMP())
        """,
        source=SOURCE,
        entity=entity,
        stage=stage,
        value=day.isoformat(),
        batch=batch_id,
    )


def append_rows(bq, table, rows):
    """Append rows with a load job (not streaming), so they can be updated straight away."""
    job_config = bigquery.LoadJobConfig(write_disposition="WRITE_APPEND")
    bq.load_table_from_json(rows, f"{project()}.ops.{table}", job_config=job_config).result()


def new_audit(batch_id, entity, stage, day):
    return {
        "batch_id": batch_id,
        "source": SOURCE,
        "entity": entity,
        "stage": stage,
        "status": "running",
        "window_from": day.isoformat(),
        "window_to": day.isoformat(),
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
    return {
        k: audit[k]
        for k in ("entity", "stage", "status", "window_from", "rows_extracted", "rows_loaded", "files", "message")
    }


# change detection
def list_source_files(s3, entity, day):
    """{s3_key: etag} for the day's Parquet files (paginated, in case a day ever has > 1,000 files)."""
    prefix = f"{os.environ['S3_SOURCE_PREFIX']}/{entity}/{partition_path(day)}/"
    files = {}
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=os.environ["S3_SOURCE_BUCKET"], Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet") and obj.get("Size", 1) > 0:
                files[obj["Key"]] = obj["ETag"].strip('"')
    return files


def registered_fingerprints(bq, entity, day):
    """{s3_key: etag} already copied to the lake for this day (latest registration per key)."""
    rows = run_query(
        bq,
        f"""
        SELECT source_object, source_fingerprint FROM `{project()}.ops.lake_files`
        WHERE source = @source AND entity = @entity AND partition_key = @day
        QUALIFY ROW_NUMBER() OVER (PARTITION BY source_object ORDER BY extracted_at DESC) = 1
        """,
        source=SOURCE,
        entity=entity,
        day=day.isoformat(),
    )
    return {row.source_object: row.source_fingerprint for row in rows}


def files_to_copy(source_files, registered):
    """S3 keys that are new, or whose ETag differs from the copy in the lake. Pure function, unit-tested."""
    return sorted(key for key, etag in source_files.items() if registered.get(key) != etag)


def check_day(entity, day, batch_id, s3=None, bq=None):
    batch_id = safe_batch_id(batch_id)
    s3, bq = s3 or s3_client(), bq or bq_client()
    audit = new_audit(batch_id, entity, "check", day)
    try:
        source_files = list_source_files(s3, entity, day)
        to_copy = files_to_copy(source_files, registered_fingerprints(bq, entity, day))
        if not source_files:
            audit.update(status="no_data", message="no files in S3 for this day (late or missing partition)")
            log.warning("%s %s: %s", entity, day, audit["message"])
        elif to_copy:
            audit.update(status="success", files=len(to_copy), message=f"{len(to_copy)} new or changed file(s)")
        else:
            audit.update(status="skipped", message="all files already in the lake, unchanged")
        summary = finish_audit(bq, audit)
        summary["changed"] = bool(to_copy)
        return summary
    except Exception as exc:
        audit.update(status="failed", message=str(exc)[:1000])
        finish_audit(bq, audit)
        raise


def pending_days(bq, entity):
    """Days with lake files that were copied but never loaded (e.g. a load that failed after its retries)."""
    rows = run_query(
        bq,
        f"SELECT DISTINCT partition_key FROM `{project()}.ops.lake_files` "
        "WHERE source = @source AND entity = @entity AND loaded_at IS NULL",
        source=SOURCE,
        entity=entity,
    )
    return {row.partition_key for row in rows}


def check_for_changes(day, batch_id, lookback=0, entities=None):
    """Return [(entity, 'YYYY-MM-DD'), ...] to process: days with new or changed S3 files, plus any day
    whose lake files are still waiting to be loaded (even outside the lookback window), so a failed
    load is retried on the next run instead of being orphaned.
    """
    s3, bq = s3_client(), bq_client()
    work = []
    for entity in entities or ENTITIES:
        for d in days_to_process(day, lookback):
            if check_day(entity, d, batch_id, s3, bq)["changed"]:
                work.append((entity, d.isoformat()))
        for pending_day in sorted(pending_days(bq, entity)):
            if (entity, pending_day) not in work:
                log.warning("%s %s: files copied earlier but never loaded, loading them now", entity, pending_day)
                work.append((entity, pending_day))
    return work


# extract: source -> lake
def prepare_dataframe(df, day, batch_id, source_name, loaded_at):
    """Add the partition columns (only in the S3 path, not in the files) and the load metadata."""
    df = df.copy()
    df["year"] = day.year
    df["month"] = day.month
    df["day"] = day.day
    df["_source_date"] = day.isoformat()
    df["_loaded_at"] = loaded_at
    df["_batch_id"] = batch_id
    df["_source_file"] = source_name
    return df


def to_parquet_bytes(df):
    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False, compression="snappy", coerce_timestamps="us", allow_truncated_timestamps=True)
    return buffer.getvalue()


def extract_day(entity, day, batch_id, s3=None, gcs=None, bq=None):
    batch_id = safe_batch_id(batch_id)
    day = date.fromisoformat(day) if isinstance(day, str) else day
    s3, gcs, bq = s3 or s3_client(), gcs or storage.Client(project=project()), bq or bq_client()
    s3_bucket, lake_bucket = os.environ["S3_SOURCE_BUCKET"], os.environ["GCS_LAKE_BUCKET"]
    lake_prefix = f"raw/s3/{entity}/{partition_path(day)}/"
    audit = new_audit(batch_id, entity, "extract", day)
    try:
        source_files = list_source_files(s3, entity, day)
        to_copy = files_to_copy(source_files, registered_fingerprints(bq, entity, day))
        if not to_copy:
            audit.update(status="skipped" if source_files else "no_data", message="nothing new to copy")
            return finish_audit(bq, audit)

        extracted_at, registrations = now(), []
        for key in to_copy:
            body = s3.get_object(Bucket=s3_bucket, Key=key)["Body"].read()
            df = pd.read_parquet(io.BytesIO(body))
            registration = {
                "gcs_uri": None,
                "source": SOURCE,
                "entity": entity,
                "source_object": key,
                "source_fingerprint": source_files[key],
                "partition_key": day.isoformat(),
                "row_count": len(df),
                "batch_id": batch_id,
                "extracted_at": extracted_at.isoformat(),
                "loaded_at": None,
                "load_batch_id": None,
            }
            if df.empty:
                # Nothing to copy or load, but register it (row_count 0, marked as loaded) so the next
                # check sees its ETag and doesn't report the same empty file as new on every run.
                log.warning("%s %s: empty file %s registered, not copied", entity, day, key)
                registration.update(
                    gcs_uri=f"not copied (0 rows): s3://{s3_bucket}/{key}",
                    loaded_at=extracted_at.isoformat(),
                    load_batch_id=batch_id,
                )
                registrations.append(registration)
                continue
            df = prepare_dataframe(df, day, batch_id, f"s3://{s3_bucket}/{key}", extracted_at)
            path = lake_prefix + key.rsplit("/", 1)[-1]
            gcs.bucket(lake_bucket).blob(path).upload_from_string(to_parquet_bytes(df))
            audit["rows_extracted"] += len(df)
            registration["gcs_uri"] = f"gs://{lake_bucket}/{path}"
            registrations.append(registration)

        append_rows(bq, "lake_files", registrations)
        if audit["rows_extracted"] == 0:
            audit.update(status="no_data", message="files exist but contain 0 rows")
            return finish_audit(bq, audit)
        set_watermark(bq, entity, "extract", day, batch_id)
        copied = sum(1 for r in registrations if r["row_count"])
        audit.update(status="success", files=copied, gcs_uri=f"gs://{lake_bucket}/{lake_prefix}")
        log.info("%s %s: copied %s file(s), %s rows", entity, day, copied, audit["rows_extracted"])
        return finish_audit(bq, audit)
    except Exception as exc:
        audit.update(status="failed", message=str(exc)[:1000])
        finish_audit(bq, audit)
        raise


# load: lake -> warehouse
def load_day(entity, day, batch_id, gcs=None, bq=None):
    batch_id = safe_batch_id(batch_id)
    day = date.fromisoformat(day) if isinstance(day, str) else day
    gcs, bq = gcs or storage.Client(project=project()), bq or bq_client()
    lake_bucket = os.environ["GCS_LAKE_BUCKET"]
    raw_table = f"{project()}.raw.{SOURCE}__{entity}"
    audit = new_audit(batch_id, entity, "load", day)
    try:
        pending = run_query(
            bq,
            f"SELECT COUNT(*) AS n FROM `{project()}.ops.lake_files` "
            "WHERE source = @source AND entity = @entity AND partition_key = @day AND loaded_at IS NULL",
            source=SOURCE,
            entity=entity,
            day=day.isoformat(),
        )[0].n
        if pending == 0:
            audit.update(status="skipped", message="no new lake files for this day")
            return finish_audit(bq, audit)

        # Replace the whole day: delete its rows, then load every current lake file for the day
        # (if only one of a day's files changed, the others must be reloaded too).
        uris = [
            f"gs://{lake_bucket}/{blob.name}"
            for blob in gcs.list_blobs(lake_bucket, prefix=f"raw/s3/{entity}/{partition_path(day)}/")
            if blob.name.endswith(".parquet")
        ]
        try:
            bq.get_table(raw_table)
            run_query(bq, f"DELETE FROM `{raw_table}` WHERE _source_date = @day", day=day.isoformat())
        except NotFound:
            pass  # first load creates the table
        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET, write_disposition="WRITE_APPEND"
        )
        job = bq.load_table_from_uri(uris, raw_table, job_config=job_config)
        job.result()

        run_query(
            bq,
            f"UPDATE `{project()}.ops.lake_files` SET loaded_at = CURRENT_TIMESTAMP(), load_batch_id = @batch "
            "WHERE source = @source AND entity = @entity AND partition_key = @day AND loaded_at IS NULL",
            batch=batch_id,
            source=SOURCE,
            entity=entity,
            day=day.isoformat(),
        )
        set_watermark(bq, entity, "load", day, batch_id)
        audit.update(status="success", rows_loaded=job.output_rows, files=len(uris))
        log.info("%s %s: loaded %s rows", entity, day, job.output_rows)
        return finish_audit(bq, audit)
    except Exception as exc:
        audit.update(status="failed", message=str(exc)[:1000])
        finish_audit(bq, audit)
        raise


# command line
def main():
    load_dotenv()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="S3 -> GCS lake -> BigQuery raw, by day")
    parser.add_argument("--date", required=True, type=date.fromisoformat, help="YYYY-MM-DD")
    parser.add_argument("--lookback", type=int, default=0, help="also process this many earlier days")
    parser.add_argument("--stage", choices=["check", "extract", "load", "all"], default="all")
    parser.add_argument("--entities", nargs="*", choices=ENTITIES, default=ENTITIES)
    parser.add_argument("--batch-id", help="defaults to the date")
    args = parser.parse_args()
    batch_id = args.batch_id or args.date.isoformat()
    days = days_to_process(args.date, args.lookback)

    if args.stage == "check":
        print("to extract:", check_for_changes(args.date, batch_id, args.lookback, args.entities))
    elif args.stage == "extract":
        for entity in args.entities:
            for day in days:
                extract_day(entity, day, batch_id)
    elif args.stage == "load":
        for entity in args.entities:
            for day in days:
                load_day(entity, day, batch_id)
    else:
        for entity, day in check_for_changes(args.date, batch_id, args.lookback, args.entities):
            extract_day(entity, day, batch_id)
        for entity in args.entities:
            for day in days:
                load_day(entity, day, batch_id)


if __name__ == "__main__":
    main()
