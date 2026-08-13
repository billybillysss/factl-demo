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

# Welcome to your new notebook
# Type here in the cell editor to add code!
station_id = "USW00094728"
start_date = "2024-01-01"
end_date = "2024-02-29"
replace_existing_batch = False
weather_table_name = "brz.raw_noaa_daily_weather"
landing_root = "Files/landing/noaa/daily"


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************


import json
import requests

from pyspark.sql import functions as F


def _table_exists(table_name: str) -> bool:
    return bool(spark.catalog.tableExists(table_name))


def _delete_existing_window(table_name: str, station: str, start_value: str, end_value: str, source_file: str) -> None:
    if not _table_exists(table_name):
        return

    remaining = spark.table(table_name).where(
        ~(
            (F.col("_station_id") == F.lit(station))
            & (F.col("_window_start") == F.lit(start_value))
            & (F.col("_window_end") == F.lit(end_value))
            & (F.col("_source_file") == F.lit(source_file))
        )
    )
    remaining.write.format("delta").mode("overwrite").saveAsTable(table_name)


def _already_loaded(table_name: str, station: str, start_value: str, end_value: str, source_file: str) -> bool:
    if not _table_exists(table_name):
        return False

    return (
        spark.table(table_name)
        .where(
            (F.col("_station_id") == F.lit(station))
            & (F.col("_window_start") == F.lit(start_value))
            & (F.col("_window_end") == F.lit(end_value))
            & (F.col("_source_file") == F.lit(source_file))
        )
        .limit(1)
        .count()
        > 0
    )


def _weather_url(station: str, start_value: str, end_value: str) -> str:
    return (
        "https://www.ncei.noaa.gov/access/services/data/v1"
        f"?dataset=daily-summaries&stations={station}"
        f"&startDate={start_value}&endDate={end_value}"
        "&format=json&includeAttributes=true&includeStationName=true"
    )


source_file = f"{station_id}_{start_date}_{end_date}.json"
if _already_loaded(weather_table_name, station_id, start_date, end_date, source_file) and not replace_existing_batch:
    result = {
        "weather_table_name": weather_table_name,
        "station_id": station_id,
        "start_date": start_date,
        "end_date": end_date,
        "status": "skipped",
    }
    print(json.dumps(result, indent=2))
    try:
        notebookutils.notebook.exit(json.dumps(result))
    except NameError:
        pass
else:
    response = requests.get(_weather_url(station_id, start_date, end_date), timeout=120)
    response.raise_for_status()
    payload = response.json()
    if not payload:
        raise ValueError("NOAA returned no daily weather rows for the requested station/date range.")

    raw_file_path = f"{landing_root}/{station_id}/{source_file}"
    notebookutils.fs.mkdirs(f"{landing_root}/{station_id}")
    if not notebookutils.fs.put(raw_file_path, json.dumps(payload, indent=2), True):
        raise RuntimeError(f"Failed to write NOAA payload to {raw_file_path}.")

    df = spark.createDataFrame(payload)
    df = (
        df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_system", F.lit("noaa"))
        .withColumn("_source_file", F.lit(source_file))
        .withColumn("_batch_id", F.sha2(F.concat_ws("|", F.lit(source_file), F.current_timestamp().cast("string")), 256))
        .withColumn("_load_date", F.current_date())
        .withColumn("_station_id", F.lit(station_id))
        .withColumn("_window_start", F.lit(start_date))
        .withColumn("_window_end", F.lit(end_date))
    )

    if replace_existing_batch:
        _delete_existing_window(weather_table_name, station_id, start_date, end_date, source_file)

    row_count = df.count()
    if row_count == 0:
        raise ValueError("NOAA payload parsed successfully but produced zero rows.")

    df.write.format("delta").mode("append").saveAsTable(weather_table_name)

    result = {
        "weather_table_name": weather_table_name,
        "station_id": station_id,
        "start_date": start_date,
        "end_date": end_date,
        "status": "loaded",
        "rows": row_count,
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
