# Big Data project - Velib availability pipeline

## Authors
- CHEVALLIER Gabriel
- LEBOURDAIS Matéo

## Prerequisites
- Onyxia account with a `vscode-pyspark` service (2 CPU, 3 GB), a namespace with an S3 bucket and the Kubernetes admin role.
- Tools preinstalled in the service: `kubectl`, `aws` CLI, `duckdb` CLI, `uv`.

## Dataset
- Name: Velib' Metropole, real-time availability (Open Data Paris)
- URL: https://opendata.paris.fr/explore/dataset/velib-disponibilite-en-temps-reel/
- License: Licence Ouverte / Open Licence (Etalab)
- Download date: 2026-12-10 (snapshots every 5 minutes, then every 2 minutes, from 14:40 to 23:13 Paris time)
- Size: 3.5 MiB of raw JSON (144 files of about 25 KB)

## Problem statement
Which Velib' stations of central Paris are most often empty or full, and at which hours? We collect snapshots of 100 stations every 5 then every 2 minutes into S3 (bronze), clean them with dbt and DuckDB (silver) and aggregate them by hour and by station (gold). One result is recomputed independently with Spark and pandas.

## S3 paths
- Raw: `s3://user-g-chevallier-ece/bigdata_project/bronze/velib/`
- Processed: `s3://user-g-chevallier-ece/bigdata_project/silver/velib/` and `s3://user-g-chevallier-ece/bigdata_project/gold/velib/`

## Reproduction procedure
1. Clone and move in: `git clone https://github.com/Gabriel92340/bigdata_project.git && cd bigdata_project`
2. Export `LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"`.
3. Create the S3 config and credentials of the collector:
   - `kubectl create configmap s3-config --from-literal=AWS_ENDPOINT_URL="https://$AWS_S3_ENDPOINT" --from-literal=AWS_DEFAULT_REGION=us-east-1 --from-literal=LAB_BUCKET_NAME="$LAB_BUCKET_NAME"`
   - `kubectl create secret generic s3-credentials --from-literal=AWS_ACCESS_KEY_ID="$AWS_ACCESS_KEY_ID" --from-literal=AWS_SECRET_ACCESS_KEY="$AWS_SECRET_ACCESS_KEY" --from-literal=AWS_SESSION_TOKEN="$AWS_SESSION_TOKEN"`
4. Start the collection: `kubectl apply -f k8s/cronjob-velib.yaml`. Stop it with `kubectl patch cronjob velib-collecte -p '{"spec":{"suspend":true}}'`.
5. Create the DuckDB S3 secret (`CREATE PERSISTENT SECRET s3_onyxia_connection (TYPE s3, PROVIDER credential_chain, ENDPOINT 's3.seaweedfs.adm.adaltas.cloud', REGION 'us-east-1', URL_STYLE 'path')`), then run the pipeline: `cd src/dbt && uvx --from dbt-duckdb dbt build --profiles-dir .`
6. Spark silver: see `src/spark/`. Pandas verification: see `src/verification/`.
7. Restart notes: Onyxia credentials are temporary, so recreate the `s3-credentials` secret and the DuckDB secret after a service restart. A restart wipes `/home/onyxia/work`, so clone the repository again.
