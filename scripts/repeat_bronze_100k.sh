#!/usr/bin/env bash

set -euo pipefail

export PYTHONPATH="$HOME/dev/fintech-payments"
export PYTHONDONTWRITEBYTECODE=1

python_bin="$HOME/dev/fintech-payments/.venv/bin/python"
reference="runs/bronze-bench-100k/python-full-pilot"
run_dir="runs/bronze-bench-100k/repeats-$(date +%Y%m%d-%H%M%S)"

mkdir "$run_dir"

check_disk() {
    free_kib=$(df -k / | awk 'NR == 2 {print $4}')
    if [ "$free_kib" -lt 10747904 ]; then
        echo "Stopped: insufficient free disk space"
        exit 1
    fi
}

run_spark() {
    local threshold="$1"
    shift

    /usr/bin/time -l \
      "$HOME/tools/spark-3.5.10-bin-hadoop3/bin/spark-submit" \
      --class BenchmarkBronzeScala \
      --master "local[2]" \
      --driver-memory 2g \
      --conf spark.sql.shuffle.partitions=2 \
      --conf spark.sql.session.timeZone=UTC \
      --conf "spark.sql.sources.parallelPartitionDiscovery.threshold=$threshold" \
      --conf spark.sql.parquet.outputTimestampType=TIMESTAMP_MICROS \
      --conf spark.eventLog.enabled=true \
      --conf "spark.eventLog.dir=file://$PWD/runs/events" \
      --conf "spark.local.dir=$PWD/runs/tmp" \
      target/scala-2.12/spark-payments_2.12-0.1.0.jar "$@"
}

run_one() {
    local label="$1"
    local engine="$2"
    local threshold="${3:-32}"
    local output="$run_dir/$label"

    check_disk

    echo "=== $label ==="

    if [ "$engine" = "python" ]; then
        /usr/bin/time -l "$python_bin" \
          scripts/benchmark_bronze_python.py transform full "$output" \
          > "$output-transform.log" 2>&1

        "$python_bin" scripts/benchmark_bronze_python.py \
          verify full "$output" \
          > "$output-verify.log" 2>&1
    else
        run_spark "$threshold" transform full "$output" \
          > "$output-transform.log" 2>&1

        run_spark "$threshold" verify full "$output" "$reference" \
          > "$output-verify.log" 2>&1
    fi

    grep -E 'Elapsed seconds:|CPU seconds:|Rows/sec:|Output bytes:|maximum resident set size|Logging events to' \
      "$output-transform.log"

    grep 'OUTPUT VERIFIED' "$output-verify.log"
}

run_one tuned-r2 spark 1000
run_one python-r2 python
run_one default-r2 spark 32

run_one default-r3 spark 32
run_one tuned-r3 spark 1000
run_one python-r3 python

df -h /
sysctl vm.swapusage

echo "Run directory: $run_dir"
