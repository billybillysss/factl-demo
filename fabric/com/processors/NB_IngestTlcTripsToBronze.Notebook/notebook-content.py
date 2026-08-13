# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "11111111-1111-1111-1111-111111111111",
# META       "default_lakehouse_name": "LH_DP",
# META       "default_lakehouse_workspace_id": "33333333-3333-3333-3333-333333333333",
# META       "known_lakehouses": [
# META         {
# META           "id": "11111111-1111-1111-1111-111111111111"
# META         },
# META         {
# META           "id": "22222222-2222-2222-2222-222222222222"
# META         }
# META       ]
# META     },
# META     "environment": {
# META       "environmentId": "99999999-9999-9999-9999-999999999999",
# META       "workspaceId": "00000000-0000-0000-0000-000000000000"
# META     }
# META   }
# META }

# CELL ********************

dataset_months = ["2024-01", "2024-02"]
source_urls = []
replace_existing_batch = False
trip_table_name = "brz.raw_tlc_yellow_trips"
zone_table_name = "brz.ref_taxi_zone_lookup"
landing_root = "Files/landing/tlc/yellow"
reference_root = "Files/reference/tlc"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


import json
from pathlib import Path
import tempfile
import urllib.request

from pyspark.sql import functions as F


TLC_ZONE_LOOKUP_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"


def _ensure_list(value):
    if value is None:
        return []
    if isinstance(value, list):
        return value
    if isinstance(value, tuple):
        return list(value)
    if isinstance(value, str):
        stripped = value.strip()
        if not stripped:
            return []
        if stripped.startswith("["):
            return json.loads(stripped)
        return [part.strip() for part in stripped.split(",") if part.strip()]
    return [value]


def _month_to_url(month_value: str) -> str:
    return (
        f"https://d37ci6vzurychx.cloudfront.net/trip-data/"
        f"yellow_tripdata_{month_value}.parquet"
    )


def _table_exists(table_name: str) -> bool:
    return bool(spark.catalog.tableExists(table_name))


def _delete_existing_month(table_name: str, dataset_month: str, source_file: str) -> None:
    if not _table_exists(table_name):
        return

    remaining = spark.table(table_name).where(
        ~(
            (F.col("_dataset_month") == F.lit(dataset_month))
            & (F.col("_source_file") == F.lit(source_file))
        )
    )
    remaining.write.format("delta").mode("overwrite").saveAsTable(table_name)


def _already_loaded(table_name: str, dataset_month: str, source_file: str) -> bool:
    if not _table_exists(table_name):
        return False

    return (
        spark.table(table_name)
        .where(
            (F.col("_dataset_month") == F.lit(dataset_month))
            & (F.col("_source_file") == F.lit(source_file))
        )
        .limit(1)
        .count()
        > 0
    )


def _download_to_local(url: str, destination: Path) -> None:
    destination.parent.mkdir(parents=True, exist_ok=True)
    urllib.request.urlretrieve(url, str(destination))


def _copy_to_lakehouse(local_path: Path, target_path: str) -> None:
    parent_path = target_path.rsplit("/", 1)[0]
    notebookutils.fs.mkdirs(parent_path)
    copied = notebookutils.fs.cp(f"file:{local_path}", target_path)
    if not copied:
        raise RuntimeError(f"Failed to copy {local_path} to {target_path}.")


months = _ensure_list(dataset_months)
urls = _ensure_list(source_urls)
if not urls:
    urls = [_month_to_url(month_value) for month_value in months]

if not urls:
    raise ValueError("No TLC source URLs were resolved.")

batch_id = F.current_timestamp()
load_summaries = []

for index, url in enumerate(urls):
    source_file = url.rsplit("/", 1)[-1]
    dataset_month = months[index] if index < len(months) else source_file.replace("yellow_tripdata_", "").replace(".parquet", "")

    if _already_loaded(trip_table_name, dataset_month, source_file) and not replace_existing_batch:
        load_summaries.append({
            "dataset_month": dataset_month,
            "source_file": source_file,
            "status": "skipped",
        })
        continue

    with tempfile.TemporaryDirectory(prefix="tlc_ingest_") as temp_dir:
        local_path = Path(temp_dir) / source_file
        _download_to_local(url, local_path)

        lakehouse_path = f"{landing_root}/{dataset_month}/{source_file}"
        _copy_to_lakehouse(local_path, lakehouse_path)

        df = spark.read.parquet(lakehouse_path).withColumn("_ingested_at", F.current_timestamp())
        df = (
            df.withColumn("_source_system", F.lit("tlc"))
            .withColumn("_source_file", F.lit(source_file))
            .withColumn("_batch_id", F.sha2(F.concat_ws("|", F.lit(source_file), F.current_timestamp().cast("string")), 256))
            .withColumn("_load_date", F.current_date())
            .withColumn("_dataset_month", F.lit(dataset_month))
        )

        if replace_existing_batch:
            _delete_existing_month(trip_table_name, dataset_month, source_file)

        row_count = df.count()
        if row_count == 0:
            raise ValueError(f"Downloaded TLC file {source_file} but read zero rows.")

        df.write.format("delta").mode("append").saveAsTable(trip_table_name)
        load_summaries.append({
            "dataset_month": dataset_month,
            "source_file": source_file,
            "status": "loaded",
            "rows": row_count,
        })

with tempfile.TemporaryDirectory(prefix="tlc_zone_") as temp_dir:
    local_lookup = Path(temp_dir) / "taxi_zone_lookup.csv"
    _download_to_local(TLC_ZONE_LOOKUP_URL, local_lookup)
    reference_path = f"{reference_root}/{local_lookup.name}"
    _copy_to_lakehouse(local_lookup, reference_path)

    zone_df = spark.read.option("header", True).csv(reference_path)
    zone_df = (
        zone_df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_system", F.lit("tlc"))
        .withColumn("_source_file", F.lit(local_lookup.name))
        .withColumn("_batch_id", F.sha2(F.concat_ws("|", F.lit(local_lookup.name), F.current_timestamp().cast("string")), 256))
        .withColumn("_load_date", F.current_date())
    )
    if zone_df.count() == 0:
        raise ValueError("Taxi zone lookup was downloaded but no rows were read.")
    zone_df.write.format("delta").mode("overwrite").saveAsTable(zone_table_name)

result = {
    "trip_table_name": trip_table_name,
    "zone_table_name": zone_table_name,
    "loads": load_summaries,
}
print(json.dumps(result, indent=2))

try:
    notebookutils.notebook.exit(json.dumps(result))
except NameError:
    pass

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
