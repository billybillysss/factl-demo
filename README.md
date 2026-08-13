# factl-demo

`factl-demo` is a small Microsoft Fabric project built with `factl`.

It ingests public NYC taxi and NOAA weather data, then runs a dbt project to build curated tables. This README is written so you can replace the sample environment bindings with your own Fabric values and run the demo in your workspace.

## What the demo deploys

This repo contains four main parts:

- a workflow YAML file under `controls/workflows/`
- three reusable notebook processors under `fabric/com/processors/`
- a compiled Fabric pipeline under `fabric/com/workflows/`
- a dbt project under `controls/dbt/` that is deployed as a control asset

The workflow runs in three steps:

1. ingest NYC TLC yellow taxi data
2. ingest NOAA daily weather data
3. run dbt after both ingests finish

## Before you start

You will need:

- Python 3.12
- `uv`
- access to a Microsoft Fabric capacity and workspace
- Azure authentication, for example `az login`
- a personal Fabric workspace for isolated development
- `factl` installed through this repo's dependencies

Install the project dependencies:

```bash
uv sync
```

Authenticate:

```bash
az login
```

## Files you must update

This repo ships with placeholders. Replace the values marked with `<...>` before deploying.

### 1. Repo config

File: `.config/.factl/project.yaml`

Update:

- `project.repo_url`

Use your actual Git repository URL.

### 2. Shared target settings

File: `.config/.factl/targets.yaml`

Update at minimum:

- `targets.dev.com_workspace_id`
- `targets.test.com_workspace_id`
- `targets.prd.com_workspace_id`

If you plan to use shared database deployment, also update:

- `targets.dev.meta_database.host`
- `targets.dev.meta_database.name`
- `targets.test.meta_database.host`
- `targets.test.meta_database.name`
- production values if you use them

### 3. dbt target profiles

File: `controls/dbt/profiles.yml`

Update for each environment you plan to use:

- `workspaceid`
- `lakehouseid`
- `lakehouse`
- `schema`

This file tells dbt which Fabric workspace and Lakehouse to use.

### 4. Notebook parameter replacement values

File: `fabric/parameters/notebook.yml`

Check that the replacement values match the environment bindings you set in `controls/dbt/profiles.yml` and `.config/.factl/targets.yaml`.

This file is what remaps the placeholder notebook metadata values to the correct IDs during deployment.

## Placeholder reference

| File | Setting | Replace with |
|---|---|---|
| `.config/.factl/project.yaml` | `project.repo_url` | your repo URL |
| `.config/.factl/targets.yaml` | `targets.dev.com_workspace_id` | your shared dev common workspace GUID |
| `.config/.factl/targets.yaml` | `targets.test.com_workspace_id` | your shared test common workspace GUID |
| `.config/.factl/targets.yaml` | `targets.prd.com_workspace_id` | your shared prod common workspace GUID |
| `.config/.factl/targets.yaml` | `meta_database.*` | your metadata SQL host and database names |
| `controls/dbt/profiles.yml` | `workspaceid` | your data workspace GUID |
| `controls/dbt/profiles.yml` | `lakehouseid` | your Lakehouse GUID |
| `controls/dbt/profiles.yml` | `lakehouse` | your Lakehouse name |
| `controls/dbt/profiles.yml` | `schema` | the schema dbt should write to |
| `fabric/parameters/notebook.yml` | replacement values | IDs that match your environment |

## Set up your personal profile

Create a profile that points to your personal common workspace:

```bash
uv run factl profile set demo \
  --com-workspace-id <personal-workspace-guid> \
  --display-name "Your Name"
```

Confirm the active profile:

```bash
uv run factl profile current
```

## Run the demo

Deploy in this order.

### 1. Preview control asset deployment

```bash
uv run factl self deploy ctl --dry-run
```

This should show the files that will be uploaded to the control Lakehouse.

### 2. Deploy control assets

```bash
uv run factl self deploy ctl --auto-create
```

This uploads the dbt project and related control files from `controls/`.

### 3. Deploy common Fabric items

```bash
uv run factl self deploy com
```

This deploys the notebook processors, environment, and control Lakehouse definition from `fabric/com/`.

### 4. Compile and deploy orchestration

```bash
uv run factl self deploy orc
```

This compiles the workflow YAML into a Fabric DataPipeline and deploys it into your personal workspace.

## What to verify in Fabric

After deployment, open your personal workspace in Fabric and check for these items:

- notebook processors under the `processors` folder
- the compiled workflow under the `workflows` folder
- control Lakehouse assets uploaded from `controls/dbt`

The workflow in this demo should compile into a pipeline shaped like this:

![Compiled Fabric pipeline example](sample-worflow.png)

## YAML in, Fabric pipeline out

The workflow source is [`controls/workflows/daily_nyc_taxi_weather.yaml`](controls/workflows/daily_nyc_taxi_weather.yaml).

The dependency graph is simple:

```yaml
processors:
  - name: "NB_IngestTlcTripsToBronze"
    alias: "ingest_tlc"
    depends_on: []

  - name: "NB_IngestNoaaWeatherToBronze"
    alias: "ingest_weather"
    depends_on: []

  - name: "NB_RunDbtTaxiWeather"
    alias: "run_dbt"
    depends_on:
      - "ingest_tlc"
      - "ingest_weather"
```

`factl` compiles that YAML into the Fabric DataPipeline stored under `fabric/com/workflows/`.

The full workflow also includes schedules and parameters. For example, the `env` value is rendered from `.config/.factl/variables.yaml`, so the same workflow definition can be deployed in different environments.

## Project layout

```text
.config/.factl/
  project.yaml
  targets.yaml
  variables.yaml

controls/
  workflows/
  dbt/

fabric/
  com/
    processors/
    workflows/
    controls/
    environments/
  parameters/
```

The folders that matter most are:

- `.config/.factl/` for repo and environment configuration
- `controls/workflows/` for workflow YAML
- `controls/dbt/` for the dbt project deployed to the control Lakehouse
- `fabric/com/processors/` for the Fabric notebook processors
- `fabric/com/workflows/` for the compiled pipeline artifacts
- `fabric/parameters/` for parameter replacement files used during deployment

## Useful commands

Generate a view of the deployed workflow items:

```bash
uv run factl self generate workflow
```

Generate a view of the deployed schedules:

```bash
uv run factl self generate schedule
```

Deploy to a shared environment after replacing the target settings:

```bash
uv run factl dev deploy ctl
uv run factl dev deploy com
uv run factl dev deploy orc
```

## Troubleshooting

### `factl profile current` fails

You have not created or activated a profile yet. Run `factl profile set ...` first.

### `deploy ctl` fails because the control Lakehouse is missing

Use:

```bash
uv run factl self deploy ctl --auto-create
```

### The dbt notebook fails

Check:

- `controls/dbt/profiles.yml`
- the Lakehouse and workspace IDs you supplied
- that control assets were uploaded successfully with `deploy ctl`

### The notebooks deploy but point at the wrong environment

Check `fabric/parameters/notebook.yml` and make sure the replacement values match your actual workspace and Lakehouse IDs.

### Shared deploys fail

Check `.config/.factl/targets.yaml` and confirm you replaced all `<...>` placeholders for the environment you are deploying to.

## Notes

This is a demo repo, not a generic production template. The public TLC and NOAA endpoints are part of the sample; the Fabric workspace bindings are not. Replace the placeholders with values from your own tenant and use the repo structure as the reusable part.
