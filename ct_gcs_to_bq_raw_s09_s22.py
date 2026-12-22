"""CT CostIQ - load sources S09-S22 from GCS into BigQuery (all batch files of a source -> ONE final table).

gs://ct_cost_iq_raw/S09/raw_contract_header_v1_part00000.csv, ..._part00001.csv ...
    -> ct-cost-iq-dev.ct_ds_raw_dev.S09_raw_contract_header_v1   (all parts merged into one table)
Every source column is loaded as STRING (raw layer = 1:1 copy, cleansing happens later);
only ingestion_timestamp is a TIMESTAMP. Re-running is safe: each load replaces the table.
"""
import csv
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.utils.task_group import TaskGroup

PROJECT = "ct-cost-iq-dev"
BUCKET = "ct_cost_iq_raw"
DATASET = "ct_ds_raw_dev"      # existing dataset
LOCATION = "EU"                    # location of the dataset (a bucket in europe-west1 can load into EU)

SOURCES = {
    "S09": ["raw_contract_header_v1"],
    "S10": ["raw_contract_item_v1"],
    "S11": ["raw_incoterm_v1"],
    "S12": ["raw_supplier_master_mdm_v1"],
    "S13": ["raw_supplier_social_audit_v1"],
    "S14": ["raw_plant_master_v1"],
    "S15": ["raw_country_region_mapping_v1"],
    "S16": ["raw_cross_rates_v1"],
    "S17": ["raw_purchased_quantities_v1"],
    "S18": ["raw_purchase_plan_snapshot_v1"],
    "S19": ["raw_currency_master_v1"],
    "S20": ["raw_pir_breakdown_v1"],
    "S21": ["raw_supplier_production_site_v1"],
    "S22": ["ct_ref_driver_per_type", "ct_ref_division_map", "ct_ref_zone_map", "ct_ref_excluded_codes",
            "ct_ref_lcc", "ct_ref_value_map", "ct_ref_twin_tolerance"],
}


@dag(
    dag_id="ct_gcs_to_bq_raw_s09_s22",
    schedule=None,                       # run manually (Trigger DAG)
    start_date=datetime(2026, 12, 1),
    catchup=False,
    max_active_tasks=8,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["ct-costiq", "raw", "bigquery"],
)
def ct_gcs_to_bq_raw_s09_s22():

    @task
    def check_dataset():
        from google.api_core.exceptions import NotFound
        from google.cloud import bigquery
        try:
            ds = bigquery.Client(project=PROJECT).get_dataset(f"{PROJECT}.{DATASET}")
        except NotFound:
            raise ValueError(f"Dataset {PROJECT}.{DATASET} does not exist - create it first")
        print(f"Using dataset {ds.full_dataset_id} (location {ds.location})")

    @task
    def load_table(source: str, table: str) -> dict:
        from google.cloud import bigquery, storage

        gcs = storage.Client(project=PROJECT)
        bq = bigquery.Client(project=PROJECT, location=LOCATION)

        blobs = sorted((b for b in gcs.list_blobs(BUCKET, prefix=f"{source}/{table}") if b.name.endswith(".csv")),
                       key=lambda b: b.name)
        if not blobs:
            raise ValueError(f"No files found at gs://{BUCKET}/{source}/{table}*.csv")

        # every file starts with a header row; take the column names from the first one
        head = blobs[0].download_as_bytes(start=0, end=16383).decode("utf-8").splitlines()[0]
        columns = next(csv.reader([head]))
        schema = [bigquery.SchemaField(c, "TIMESTAMP" if c == "ingestion_timestamp" else "STRING") for c in columns]

        target = f"{source}_{table}"          # e.g. S01_raw_bom_explosion_v1
        job = bq.load_table_from_uri(
            f"gs://{BUCKET}/{source}/{table}*.csv",
            f"{PROJECT}.{DATASET}.{target}",
            job_config=bigquery.LoadJobConfig(
                source_format=bigquery.SourceFormat.CSV,
                skip_leading_rows=1,
                schema=schema,
                write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
                max_bad_records=0,
            ),
        )
        job.result()

        if job.input_files != len(blobs):
            raise ValueError(f"{target}: loaded {job.input_files} files but {len(blobs)} exist in GCS")
        rows = bq.get_table(f"{PROJECT}.{DATASET}.{target}").num_rows
        if rows != job.output_rows or rows == 0:
            raise ValueError(f"{target}: table has {rows} rows, load job reported {job.output_rows}")
        return {"table": target, "files": len(blobs), "gb": round(job.input_file_bytes / 1e9, 2), "rows": rows}

    @task
    def summary(results: list):
        from google.cloud import bigquery
        for r in sorted(results, key=lambda r: r["table"]):
            print(f"{r['table']:45s} files={r['files']:>4}  {r['gb']:>7} GB  rows={r['rows']:>12,}")
        print(f"{len(results)} tables loaded into {PROJECT}.{DATASET}")

    start = check_dataset()
    results = []
    for source, tables in SOURCES.items():
        with TaskGroup(group_id=source):
            for table in tables:
                t = load_table.override(task_id=f"load_{table}")(source, table)
                start >> t
                results.append(t)
    summary(results)


ct_gcs_to_bq_raw_s09_s22()
