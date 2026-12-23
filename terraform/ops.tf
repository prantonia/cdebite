# Pipeline control tables in the `ops` dataset, written by the extract scripts and read by dbt.
#
#   ingestion_watermarks  one bookmark per source / entity / stage (extract = source -> lake,
#                         load = lake -> warehouse)
#   ingestion_audit       one row per task run: status, rows, files, errors, timings
#   lake_files            register of every file written to the lake: what source object it came from
#                         (for change detection) and when it was loaded into BigQuery (NULL = not yet)

resource "google_bigquery_table" "ingestion_watermarks" {
  dataset_id          = google_bigquery_dataset.layer["ops"].dataset_id
  table_id            = "ingestion_watermarks"
  description         = "Latest value processed per source, entity and stage; incremental runs start after it."
  deletion_protection = false
  labels              = local.labels

  schema = jsonencode([
    { name = "source", type = "STRING", mode = "REQUIRED", description = "supabase / s3 / sheets" },
    { name = "entity", type = "STRING", mode = "REQUIRED", description = "Table, entity or sheet name" },
    { name = "stage", type = "STRING", mode = "REQUIRED", description = "extract (source -> lake) or load (lake -> warehouse)" },
    { name = "watermark_column", type = "STRING", mode = "NULLABLE", description = "What the watermark measures, e.g. updated_at" },
    { name = "last_watermark", type = "STRING", mode = "NULLABLE", description = "Last value processed (ISO-8601 text)" },
    { name = "last_source_count", type = "INTEGER", mode = "NULLABLE", description = "Source row count at the last extract (detects deletes)" },
    { name = "last_batch_id", type = "STRING", mode = "NULLABLE" },
    { name = "updated_at", type = "TIMESTAMP", mode = "REQUIRED" },
  ])
}

resource "google_bigquery_table" "ingestion_audit" {
  dataset_id          = google_bigquery_dataset.layer["ops"].dataset_id
  table_id            = "ingestion_audit"
  description         = "One row per extract or load task run."
  deletion_protection = false
  labels              = local.labels

  time_partitioning {
    type  = "DAY"
    field = "started_at"
  }

  schema = jsonencode([
    { name = "batch_id", type = "STRING", mode = "REQUIRED" },
    { name = "source", type = "STRING", mode = "REQUIRED" },
    { name = "entity", type = "STRING", mode = "REQUIRED" },
    { name = "stage", type = "STRING", mode = "REQUIRED", description = "check / extract / load" },
    { name = "status", type = "STRING", mode = "REQUIRED", description = "success / skipped / no_data / warning / failed" },
    { name = "window_from", type = "STRING", mode = "NULLABLE" },
    { name = "window_to", type = "STRING", mode = "NULLABLE" },
    { name = "rows_extracted", type = "INTEGER", mode = "NULLABLE" },
    { name = "rows_loaded", type = "INTEGER", mode = "NULLABLE" },
    { name = "files", type = "INTEGER", mode = "NULLABLE" },
    { name = "gcs_uri", type = "STRING", mode = "NULLABLE" },
    { name = "message", type = "STRING", mode = "NULLABLE", description = "Error text, skip reason or warning" },
    { name = "started_at", type = "TIMESTAMP", mode = "REQUIRED" },
    { name = "finished_at", type = "TIMESTAMP", mode = "NULLABLE" },
  ])
}

resource "google_bigquery_table" "lake_files" {
  dataset_id          = google_bigquery_dataset.layer["ops"].dataset_id
  table_id            = "lake_files"
  description         = "Every Parquet file written to the lake, its source fingerprint, and when it was loaded."
  deletion_protection = false
  labels              = local.labels

  schema = jsonencode([
    { name = "gcs_uri", type = "STRING", mode = "REQUIRED", description = "Lake file" },
    { name = "source", type = "STRING", mode = "REQUIRED" },
    { name = "entity", type = "STRING", mode = "REQUIRED" },
    { name = "source_object", type = "STRING", mode = "NULLABLE", description = "S3 key, table or sheet the file came from" },
    { name = "source_fingerprint", type = "STRING", mode = "NULLABLE", description = "S3 ETag, sheet modifiedTime or max(updated_at): used to skip unchanged sources" },
    { name = "partition_key", type = "STRING", mode = "NULLABLE", description = "S3 day (YYYY-MM-DD); reloading a day replaces it in raw" },
    { name = "row_count", type = "INTEGER", mode = "NULLABLE" },
    { name = "batch_id", type = "STRING", mode = "NULLABLE" },
    { name = "extracted_at", type = "TIMESTAMP", mode = "REQUIRED" },
    { name = "loaded_at", type = "TIMESTAMP", mode = "NULLABLE", description = "NULL until loaded into BigQuery raw" },
    { name = "load_batch_id", type = "STRING", mode = "NULLABLE" },
  ])
}
