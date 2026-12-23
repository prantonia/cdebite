"""Google Sheets -> GCS lake -> BigQuery raw, in three stages.

  check    Ask the Drive API for each sheet's last-modified time and compare it with the extract
           watermark. Unchanged sheets are skipped without reading a single cell.
  extract  Read the changed sheet as text (exactly as people see it), drop blank rows, clean the headers,
           write a Parquet snapshot to the lake, register it, move the extract watermark.
  load     Replace raw.sheets__<name> with the newest snapshot not loaded yet, mark it loaded,
           move the load watermark.

The trackers are small and have no "changed rows" column, so each extract is a full snapshot of the sheet;
the change check makes sure that only happens when the sheet was actually edited.
All values stay text in raw; the dbt staging models cast them to dates and numbers.

Usage:
  python extract/extract_sheets.py
  python extract/extract_sheets.py --stage check
  python extract/extract_sheets.py --sheets promos refunds
"""

import argparse
import io
import logging
import os
import re
from datetime import UTC, datetime

import google.auth
import gspread
import pandas as pd
from dotenv import load_dotenv
from google.cloud import bigquery, storage

SOURCE = "sheets"
# table name in BigQuery -> environment variable holding the Google Sheet ID of your copy
SHEETS = {
    "courier_shifts": "SHEET_ID_COURIER_SHIFTS",
    "restaurant_contracts": "SHEET_ID_RESTAURANT_CONTRACTS",
    "refunds": "SHEET_ID_REFUNDS",
    "promos": "SHEET_ID_PROMOS",
}
SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets.readonly",
    "https://www.googleapis.com/auth/drive.readonly",
]

log = logging.getLogger("extract_sheets")


# settings and clients
def project():
    return os.environ["GCP_PROJECT_ID"]


def bq_client():
    return bigquery.Client(project=project(), location=os.getenv("GCP_REGION", "europe-west3"))


def sheets_client():
    credentials, _ = google.auth.default(scopes=SCOPES)
    return gspread.authorize(credentials)


def safe_batch_id(batch_id):
    return re.sub(r"[^A-Za-z0-9_.-]", "", batch_id.replace("+00:00", "")) or "manual"


def now():
    return datetime.now(UTC)


def sheet_id(name):
    value = os.getenv(SHEETS[name], "")
    if not value:
        raise RuntimeError(f"Set {SHEETS[name]} in .env to the ID of your copy of the {name} sheet")
    return value


# ops tables (watermarks, audit, lake register)
def run_query(bq, sql, **params):
    query_params = [bigquery.ScalarQueryParameter(n, "STRING", v) for n, v in params.items()]
    return list(bq.query(sql, job_config=bigquery.QueryJobConfig(query_parameters=query_params)).result())


def get_watermark(bq, name, stage):
    rows = run_query(
        bq,
        f"SELECT last_watermark FROM `{project()}.ops.ingestion_watermarks` "
        "WHERE source = @source AND entity = @entity AND stage = @stage",
        source=SOURCE,
        entity=name,
        stage=stage,
    )
    return rows[0].last_watermark if rows else None


def set_watermark(bq, name, stage, column, value, batch_id):
    run_query(
        bq,
        f"""
        MERGE `{project()}.ops.ingestion_watermarks` t
        USING (SELECT @source AS source, @entity AS entity, @stage AS stage) s
        ON t.source = s.source AND t.entity = s.entity AND t.stage = s.stage
        WHEN MATCHED THEN UPDATE SET
            watermark_column = @column, last_watermark = @value,
            last_batch_id = @batch, updated_at = CURRENT_TIMESTAMP()
        WHEN NOT MATCHED THEN INSERT
            (source, entity, stage, watermark_column, last_watermark, last_batch_id, updated_at)
            VALUES (@source, @entity, @stage, @column, @value, @batch, CURRENT_TIMESTAMP())
        """,
        source=SOURCE,
        entity=name,
        stage=stage,
        column=column,
        value=value,
        batch=batch_id,
    )


def append_rows(bq, table, rows):
    """Append rows with a load job (not streaming), so they can be updated straight away."""
    job_config = bigquery.LoadJobConfig(write_disposition="WRITE_APPEND")
    bq.load_table_from_json(rows, f"{project()}.ops.{table}", job_config=job_config).result()


def new_audit(batch_id, name, stage):
    return {
        "batch_id": batch_id,
        "source": SOURCE,
        "entity": name,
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
def check_sheet(gc, bq, name, batch_id):
    audit = new_audit(batch_id, name, "check")
    try:
        modified = gc.open_by_key(sheet_id(name)).get_lastUpdateTime()  # Drive API metadata only
        last = get_watermark(bq, name, "extract")
        changed = modified != last
        audit.update(
            status="success" if changed else "skipped",
            window_from=last,
            window_to=modified,
            message="sheet edited since last extract" if changed else "sheet unchanged",
        )
        summary = finish_audit(bq, audit)
        summary["changed"] = changed
        return summary
    except Exception as exc:
        audit.update(status="failed", message=str(exc)[:1000])
        finish_audit(bq, audit)
        raise


def pending_entities(bq):
    """Sheets with snapshots that were extracted but never loaded (e.g. a load that failed after its retries)."""
    rows = run_query(
        bq,
        f"SELECT DISTINCT entity FROM `{project()}.ops.lake_files` WHERE source = @source AND loaded_at IS NULL",
        source=SOURCE,
    )
    return {row.entity for row in rows}


def check_for_changes(batch_id, sheets=None):
    """Return the sheets edited since their last extract, or with a snapshot still waiting to be loaded."""
    gc, bq = sheets_client(), bq_client()
    sheets = sheets or list(SHEETS)
    results = [check_sheet(gc, bq, name, safe_batch_id(batch_id)) for name in sheets]
    changed = {r["entity"] for r in results if r["changed"]}
    pending = pending_entities(bq) - changed
    if pending:
        log.warning("snapshots extracted earlier but never loaded, loading them now: %s", sorted(pending))
    return [name for name in sheets if name in changed or name in pending]


# extract: source -> lake
def clean_header(name):
    """' Shift Start (TS) ' -> 'shift_start_ts'"""
    return re.sub(r"[^a-z0-9_]+", "_", name.strip().lower()).strip("_")


def values_to_dataframe(values):
    """First row is the header. Blank rows are dropped, short rows padded, empty cells become NULL."""
    if not values:
        raise ValueError("Sheet is empty")
    header = [clean_header(h) for h in values[0]]
    if "" in header or len(set(header)) != len(header):
        raise ValueError(f"Missing or duplicate column names: {values[0]}")
    rows = []
    for row in values[1:]:
        row = (row + [""] * len(header))[: len(header)]
        if any(cell.strip() for cell in row):
            rows.append([cell if cell != "" else None for cell in row])
    return pd.DataFrame(rows, columns=header, dtype="string")


def to_parquet_bytes(df):
    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False, compression="snappy", coerce_timestamps="us", allow_truncated_timestamps=True)
    return buffer.getvalue()


def extract_sheet(name, batch_id, gc=None, gcs=None, bq=None):
    batch_id = safe_batch_id(batch_id)
    gc, gcs, bq = gc or sheets_client(), gcs or storage.Client(project=project()), bq or bq_client()
    bucket = os.environ["GCS_LAKE_BUCKET"]
    audit = new_audit(batch_id, name, "extract")
    try:
        spreadsheet = gc.open_by_key(sheet_id(name))
        modified = spreadsheet.get_lastUpdateTime()
        if modified == get_watermark(bq, name, "extract"):
            # here only because an earlier snapshot is waiting to be loaded; the load task picks it up
            audit.update(status="skipped", message="sheet unchanged since last extract")
            return finish_audit(bq, audit)
        df = values_to_dataframe(spreadsheet.sheet1.get_all_values())
        extracted_at = now()
        df["_loaded_at"] = extracted_at
        df["_batch_id"] = batch_id
        df["_source_file"] = f"sheets:{spreadsheet.id}"

        path = f"raw/sheets/{name}/extracted_date={extracted_at:%Y-%m-%d}/{name}_{batch_id}.parquet"
        gcs.bucket(bucket).blob(path).upload_from_string(to_parquet_bytes(df))
        gcs_uri = f"gs://{bucket}/{path}"
        append_rows(
            bq,
            "lake_files",
            [
                {
                    "gcs_uri": gcs_uri,
                    "source": SOURCE,
                    "entity": name,
                    "source_object": spreadsheet.id,
                    "source_fingerprint": modified,
                    "partition_key": None,
                    "row_count": len(df),
                    "batch_id": batch_id,
                    "extracted_at": extracted_at.isoformat(),
                    "loaded_at": None,
                    "load_batch_id": None,
                }
            ],
        )
        set_watermark(bq, name, "extract", "drive_modified_time", modified, batch_id)
        audit.update(status="success", rows_extracted=len(df), files=1, gcs_uri=gcs_uri, window_to=modified)
        log.info("%s: extracted %s rows", name, len(df))
        return finish_audit(bq, audit)
    except Exception as exc:
        audit.update(status="failed", message=str(exc)[:1000])
        finish_audit(bq, audit)
        raise


# load: lake -> warehouse
def load_sheet(name, batch_id, bq=None):
    batch_id = safe_batch_id(batch_id)
    bq = bq or bq_client()
    audit = new_audit(batch_id, name, "load")
    try:
        pending = run_query(
            bq,
            f"SELECT gcs_uri FROM `{project()}.ops.lake_files` "
            "WHERE source = @source AND entity = @entity AND loaded_at IS NULL ORDER BY extracted_at DESC",
            source=SOURCE,
            entity=name,
        )
        if not pending:
            audit.update(status="skipped", message="no new snapshot to load")
            return finish_audit(bq, audit)

        newest = pending[0].gcs_uri  # a snapshot replaces the table, so only the newest one matters
        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET, write_disposition="WRITE_TRUNCATE"
        )
        job = bq.load_table_from_uri(newest, f"{project()}.raw.{SOURCE}__{name}", job_config=job_config)
        job.result()
        run_query(
            bq,
            f"UPDATE `{project()}.ops.lake_files` SET loaded_at = CURRENT_TIMESTAMP(), load_batch_id = @batch "
            "WHERE source = @source AND entity = @entity AND loaded_at IS NULL",
            batch=batch_id,
            source=SOURCE,
            entity=name,
        )
        set_watermark(bq, name, "load", "lake_file", newest, batch_id)
        audit.update(status="success", rows_loaded=job.output_rows, files=1, gcs_uri=newest)
        log.info("%s: loaded %s rows", name, job.output_rows)
        return finish_audit(bq, audit)
    except Exception as exc:
        audit.update(status="failed", message=str(exc)[:1000])
        finish_audit(bq, audit)
        raise


# command line
def main():
    load_dotenv()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Google Sheets -> GCS lake -> BigQuery raw")
    parser.add_argument("--stage", choices=["check", "extract", "load", "all"], default="all")
    parser.add_argument("--sheets", nargs="*", choices=list(SHEETS), default=list(SHEETS))
    parser.add_argument("--batch-id", default=now().strftime("%Y%m%dT%H%M%S"))
    args = parser.parse_args()

    if args.stage == "check":
        print("changed:", check_for_changes(args.batch_id, args.sheets))
    elif args.stage == "extract":
        for name in args.sheets:
            extract_sheet(name, args.batch_id)
    elif args.stage == "load":
        for name in args.sheets:
            load_sheet(name, args.batch_id)
    else:
        for name in check_for_changes(args.batch_id, args.sheets):
            extract_sheet(name, args.batch_id)
        for name in args.sheets:
            load_sheet(name, args.batch_id)


if __name__ == "__main__":
    main()
