#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

warehouse="$1"
class_name="$2"
shift 2

mkdir -p "$warehouse" runs/events runs/tmp
warehouse="$(cd "$warehouse" && pwd)"

~/tools/spark-3.5.10-bin-hadoop3/bin/spark-submit \
  --class "$class_name" \
  --master "local[2]" \
  --driver-memory 2g \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.12.0 \
  --conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions \
  --conf spark.sql.catalog.lab=org.apache.iceberg.spark.SparkCatalog \
  --conf spark.sql.catalog.lab.type=hadoop \
  --conf "spark.sql.catalog.lab.warehouse=file://$warehouse" \
  --conf spark.sql.session.timeZone=UTC \
  --conf spark.eventLog.enabled=true \
  --conf "spark.eventLog.dir=file://$PWD/runs/events" \
  --conf "spark.local.dir=$PWD/runs/tmp" \
  target/scala-2.12/spark-payments_2.12-0.1.0.jar "$@"
