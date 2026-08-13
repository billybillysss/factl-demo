# NYC Taxi Weather dbt Project

Starter dbt project for the public NYC taxi + NOAA weather medallion demo.

## Purpose

- read `LH_DP.brz` TLC and NOAA data
- build physical 3NF tables in `LH_DP.slv`
- publish curated dimension and fact tables in `LH_DP.gld`

## Expected Lakehouses

- `LH_DP.brz`
- `LH_DP.slv`
- `LH_DP.gld`

The project uses one schema-enabled Lakehouse with `brz`, `slv`, and `gld` schemas.

## First Build Scope

- TLC yellow taxi months: `2024-01`, `2024-02`
- one NOAA station: `USW00094728`
- two core outputs:
  - `fct_taxi_trips`
  - `dim_taxi_zones`

## Notes

This scaffold is intentionally small. It gives the repo a real dbt project shape and model contracts before the live ingestion and dbt execution processors are implemented.
