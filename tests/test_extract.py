"""Unit tests for the extract scripts. No cloud access: clients and BigQuery helpers are replaced by fakes."""

import decimal
import io
import json
import uuid
from datetime import UTC, date, datetime

import pandas as pd
import pytest

import extract_s3
import extract_sheets
import extract_supabase

LOADED_AT = datetime(2026, 10, 5, 12, 0, tzinfo=UTC)


@pytest.fixture(autouse=True)
def env(monkeypatch):
    for key, value in {
        "GCP_PROJECT_ID": "proj",
        "GCS_LAKE_BUCKET": "lake",
        "S3_SOURCE_BUCKET": "src",
        "S3_SOURCE_PREFIX": "cdebite",
    }.items():
        monkeypatch.setenv(key, value)


# ================================================================ shared helpers
@pytest.mark.parametrize("module", [extract_supabase, extract_s3, extract_sheets])
def test_safe_batch_id(module):
    assert module.safe_batch_id("scheduled__2026-10-05T00:00:00+00:00") == "scheduled__2026-10-05T000000"
    assert module.safe_batch_id("::") == "manual"


# ================================================================ Supabase
def test_parse_db_credentials_reads_ssm_json():
    value = json.dumps({"username": "u", "password": "p", "host": "h", "database_name": "d"})
    assert extract_supabase.parse_db_credentials(value)["database_name"] == "d"


def test_parse_db_credentials_rejects_missing_keys():
    with pytest.raises(ValueError, match="password"):
        extract_supabase.parse_db_credentials(json.dumps({"username": "u", "host": "h", "database_name": "d"}))


@pytest.mark.parametrize(
    "count, source_max, last_wm, last_count, expected_changed, expected_status",
    [
        (100, None, None, None, False, "no_data"),  # empty table
        (100, "2026-10-31T10:00:00+00:00", None, None, True, "success"),  # first run
        (100, "2026-10-31T10:00:00+00:00", "2026-10-30T00:00:00+00:00", 90, True, "success"),  # new rows
        (100, "2026-10-31T10:00:00+00:00", "2026-10-31T10:00:00+00:00", 100, False, "skipped"),  # unchanged
        (95, "2026-10-31T10:00:00+00:00", "2026-10-31T10:00:00+00:00", 100, False, "warning"),  # deletes only
        (95, "2026-11-01T10:00:00+00:00", "2026-10-31T10:00:00+00:00", 100, True, "warning"),  # deletes + updates
    ],
)
def test_compare_with_watermark(count, source_max, last_wm, last_count, expected_changed, expected_status):
    changed, status, _ = extract_supabase.compare_with_watermark(count, source_max, last_wm, last_count)
    assert (changed, status) == (expected_changed, expected_status)


def test_supabase_prepare_dataframe_types_and_metadata():
    uid = uuid.uuid4()
    df = pd.DataFrame(
        {
            "order_id": [uid, None],
            "total_amount": [decimal.Decimal("12.50"), None],
            "cancelled_at": [None, None],  # all empty: must still become a timestamp
            "is_active": [True, None],
        }
    )
    out = extract_supabase.prepare_dataframe(df, "b1", "supabase:public.orders", LOADED_AT)
    assert out["order_id"].tolist()[0] == str(uid) and pd.isna(out["order_id"].tolist()[1])
    assert out["total_amount"].dtype == float
    assert isinstance(out["cancelled_at"].dtype, pd.DatetimeTZDtype)
    assert str(out["is_active"].dtype) == "boolean"
    assert list(out.columns[-3:]) == ["_loaded_at", "_batch_id", "_source_file"]
    assert extract_supabase.to_parquet_bytes(out)[:4] == b"PAR1"


# ================================================================ S3
def test_partition_path_and_days_to_process():
    assert extract_s3.partition_path(date(2026, 10, 5)) == "year=2026/month=10/day=05"
    assert extract_s3.days_to_process(date(2026, 10, 5), 2) == [date(2026, 10, 3), date(2026, 10, 4), date(2026, 10, 5)]


def test_files_to_copy_only_new_or_changed():
    source = {"a.parquet": "etag1", "b.parquet": "etag2", "c.parquet": "etag3"}
    registered = {"a.parquet": "etag1", "b.parquet": "OLD"}
    assert extract_s3.files_to_copy(source, registered) == ["b.parquet", "c.parquet"]
    assert extract_s3.files_to_copy(source, source) == []


def test_s3_prepare_dataframe_adds_partition_and_metadata():
    out = extract_s3.prepare_dataframe(pd.DataFrame({"event_id": ["a"]}), date(2026, 10, 5), "b1", "s3://x", LOADED_AT)
    row = out.iloc[0]
    assert (row["year"], row["month"], row["day"], row["_source_date"]) == (2026, 10, 5, "2026-10-05")


class FakeS3:
    """Just enough of boto3's S3 client: a paginated listing and get_object."""

    def __init__(self, files):
        self.files = files  # key -> DataFrame
        self.downloaded = []

    def get_paginator(self, _name):
        files = self.files

        class Paginator:
            def paginate(self, Bucket, Prefix):
                return [
                    {"Contents": [{"Key": k, "ETag": f'"etag-{k}"', "Size": 10} for k in files if k.startswith(Prefix)]}
                ]

        return Paginator()

    def get_object(self, Bucket, Key):
        self.downloaded.append(Key)
        buffer = io.BytesIO()
        self.files[Key].to_parquet(buffer, index=False)
        return {"Body": io.BytesIO(buffer.getvalue())}


class FakeGCS:
    def __init__(self):
        self.uploaded = []

    def bucket(self, name):
        gcs = self

        class Blob:
            def __init__(self, path):
                self.path = path

            def upload_from_string(self, data):
                gcs.uploaded.append(self.path)

        class Bucket:
            def blob(self, path):
                return Blob(path)

        return Bucket()


@pytest.fixture
def ops_calls(monkeypatch):
    """Capture writes to the ops tables instead of calling BigQuery."""
    calls = {"rows": [], "watermarks": []}
    for module in (extract_s3, extract_supabase, extract_sheets):
        monkeypatch.setattr(module, "append_rows", lambda bq, table, rows: calls["rows"].append((table, rows)))
        monkeypatch.setattr(module, "set_watermark", lambda *args, **kwargs: calls["watermarks"].append(args))
    return calls


DAY_KEY = "cdebite/app_events/year=2026/month=10/day=05/part-000.parquet"


def test_check_day_reports_missing_partition_as_no_data(ops_calls, monkeypatch):
    monkeypatch.setattr(extract_s3, "registered_fingerprints", lambda bq, entity, day: {})
    result = extract_s3.check_day("app_events", date(2026, 10, 5), "b1", s3=FakeS3({}), bq="fake-bq")
    assert (result["status"], result["changed"]) == ("no_data", False)


def test_check_day_skips_files_already_in_the_lake(ops_calls, monkeypatch):
    monkeypatch.setattr(extract_s3, "registered_fingerprints", lambda bq, entity, day: {DAY_KEY: f"etag-{DAY_KEY}"})
    s3 = FakeS3({DAY_KEY: pd.DataFrame({"event_id": ["a"]})})
    result = extract_s3.check_day("app_events", date(2026, 10, 5), "b1", s3=s3, bq="fake-bq")
    assert (result["status"], result["changed"]) == ("skipped", False)
    assert s3.downloaded == []  # nothing downloaded


def test_extract_day_copies_new_file_and_registers_it(ops_calls, monkeypatch):
    monkeypatch.setattr(extract_s3, "registered_fingerprints", lambda bq, entity, day: {})
    gcs = FakeGCS()
    s3 = FakeS3({DAY_KEY: pd.DataFrame({"event_id": ["a", "b"]})})
    result = extract_s3.extract_day("app_events", "2026-10-05", "b1", s3=s3, gcs=gcs, bq="fake-bq")
    assert (result["status"], result["rows_extracted"], result["files"]) == ("success", 2, 1)
    assert gcs.uploaded == ["raw/s3/app_events/year=2026/month=10/day=05/part-000.parquet"]
    registered = [rows for table, rows in ops_calls["rows"] if table == "lake_files"][0][0]
    assert registered["source_fingerprint"] == f"etag-{DAY_KEY}" and registered["loaded_at"] is None


def test_extract_day_with_only_empty_files_is_no_data(ops_calls, monkeypatch):
    monkeypatch.setattr(extract_s3, "registered_fingerprints", lambda bq, entity, day: {})
    s3 = FakeS3({DAY_KEY: pd.DataFrame({"event_id": pd.Series([], dtype="string")})})
    gcs = FakeGCS()
    result = extract_s3.extract_day("app_events", "2026-10-05", "b1", s3=s3, gcs=gcs, bq="fake-bq")
    assert result["status"] == "no_data" and gcs.uploaded == []
    # registered with 0 rows and marked loaded, so the next check skips it and nothing waits to load
    registered = [rows for table, rows in ops_calls["rows"] if table == "lake_files"][0][0]
    assert registered["row_count"] == 0 and registered["loaded_at"] is not None


# ================================================================ Sheets
def test_clean_header():
    assert extract_sheets.clean_header(" Shift Start (TS) ") == "shift_start_ts"


def test_values_to_dataframe_drops_blank_rows_and_keeps_text():
    values = [["Shift ID", "Rate"], ["SHF-1", "12"], ["", ""], ["SHF-2"], [" ", ""]]
    df = extract_sheets.values_to_dataframe(values)
    assert list(df.columns) == ["shift_id", "rate"]
    assert df["shift_id"].tolist() == ["SHF-1", "SHF-2"]
    assert pd.isna(df["rate"].tolist()[1])
    assert all(str(t) == "string" for t in df.dtypes)


def test_values_to_dataframe_rejects_duplicate_headers():
    with pytest.raises(ValueError):
        extract_sheets.values_to_dataframe([["a", "A"], ["1", "2"]])


def test_check_sheet_skips_unedited_sheet(ops_calls, monkeypatch):
    monkeypatch.setenv("SHEET_ID_PROMOS", "sheet-123")
    monkeypatch.setattr(extract_sheets, "get_watermark", lambda bq, name, stage: "2026-11-25T22:10:00Z")

    class Spreadsheet:
        def get_lastUpdateTime(self):
            return "2026-11-25T22:10:00Z"

    class Client:
        def open_by_key(self, key):
            return Spreadsheet()

    result = extract_sheets.check_sheet(Client(), "fake-bq", "promos", "b1")
    assert (result["status"], result["changed"]) == ("skipped", False)


# ================================================================ orphaned lake files (extracted, never loaded)
def test_supabase_check_includes_tables_with_unloaded_files(monkeypatch):
    monkeypatch.setattr(extract_supabase, "get_db_engine", lambda: "fake-engine")
    monkeypatch.setattr(extract_supabase, "bq_client", lambda: "fake-bq")
    monkeypatch.setattr(
        extract_supabase, "check_table", lambda engine, bq, t, b: {"entity": t, "changed": t == "orders"}
    )
    monkeypatch.setattr(extract_supabase, "pending_entities", lambda bq: {"payments", "orders"})
    assert extract_supabase.check_for_changes("b1", ["users", "orders", "payments"]) == ["orders", "payments"]


def test_s3_check_adds_unloaded_days_outside_the_lookback(monkeypatch):
    monkeypatch.setattr(extract_s3, "s3_client", lambda: "fake-s3")
    monkeypatch.setattr(extract_s3, "bq_client", lambda: "fake-bq")
    monkeypatch.setattr(extract_s3, "check_day", lambda entity, d, b, s3, bq: {"changed": d == date(2026, 10, 5)})
    monkeypatch.setattr(extract_s3, "pending_days", lambda bq, entity: {"2026-10-01", "2026-10-05"})
    work = extract_s3.check_for_changes(date(2026, 10, 5), "b1", lookback=1, entities=["app_events"])
    assert work == [("app_events", "2026-10-05"), ("app_events", "2026-10-01")]


def test_extract_sheet_skips_unchanged_sheet(ops_calls, monkeypatch):
    monkeypatch.setenv("SHEET_ID_PROMOS", "sheet-123")
    monkeypatch.setattr(extract_sheets, "get_watermark", lambda bq, name, stage: "2026-11-25T22:10:00Z")

    class Spreadsheet:
        def get_lastUpdateTime(self):
            return "2026-11-25T22:10:00Z"

    class Client:
        def open_by_key(self, key):
            return Spreadsheet()

    gcs = FakeGCS()
    result = extract_sheets.extract_sheet("promos", "b1", gc=Client(), gcs=gcs, bq="fake-bq")
    assert result["status"] == "skipped" and gcs.uploaded == []
