# Spark Payments

I built this project to learn how Apache Spark processes data, using Scala and synthetic payments data.

I'd already built a [payments pipeline in Python](https://github.com/ashleyesau/fintech-payments), so I wanted to take some of the same problems and solve them with Spark. I was particularly interested in how joins, partitioning, caching and storage formats affect performance, and whether Spark could improve the CDC validation and Bronze transformation workloads I'd built in Python.

All of the experiments run locally on my 2017 MacBook Air. The aim is to understand the trade-offs, not just find out which implementation is faster.

## What I've worked on

| Area | What I explored |
| --- | --- |
| Payments pipeline | Cleaning and validating transactions, building merchant history (SCD Type 2), matching payments to merchant records and calculating daily GPV |
| Spark | Join strategies, data skew, salted joins, partitioning and caching |
| Storage | NDJSON vs Parquet, Iceberg partition pruning, compression, snapshots and file compaction |
| CDC | Comparing events against PostgreSQL, detecting duplicates and conflicting replays, checking transaction completeness and testing failures during Iceberg writes |
| Python vs Scala | Comparing Bronze transformation and validation times on full and incremental datasets |

Throughout the project I check that the outputs are correct, not just that the jobs finish faster. Where applicable, I compare row counts, schemas, keys and results against the reference output.

## Benchmark: validating one million CDC events

I ran the same synthetic CDC validation workload three times in Python and three times in Scala/Spark.

The test machine was a 2017 MacBook Air with 8 GiB of RAM. Spark ran in `local[2]` mode with 1,600 MiB of driver memory. Python used two workers.

| Metric (median) | Python | Scala / Spark |
| --- | ---: | ---: |
| Validation time | 136.825 s | 55.159 s |
| Total elapsed time | 141.35 s | 63.95 s |
| Process CPU time | 142.58 s | 140.86 s |
| Peak resident memory (relative to Python) | 1.00× | 4.27× |

Spark completed the validation 2.48 times as fast, reducing the median validation time by 59.69%.

All six runs produced identical summaries and identity and content digests. Each Spark run completed 32 successful tasks with no shuffle or execution spill.

What I found particularly interesting was the memory trade-off. Spark was faster on this workload, but used considerably more memory than Python. On an older laptop, that matters.

These results only apply to the local validation workload, not the full pipeline or a distributed production environment.

[Full benchmark results (EXP-019)](docs/benchmarks/exp019-validation-1m.md)

## Tech stack

| Tool | Version or purpose |
| --- | --- |
| Scala | 2.12.18 |
| Apache Spark | 3.5.10 |
| Apache Iceberg Spark runtime | 1.12.0 |
| sbt | 1.13.1 |
| PostgreSQL | Source data and reference results |
| Python | Test data generation, reference implementation and benchmarks |

## Repository structure

```text
spark-payments/
├── build.sbt
├── project/
├── src/main/scala/              # Spark jobs and benchmarks
├── scripts/                     # Python scripts and run helpers
└── docs/benchmarks/             # Benchmark results

# Generated locally (not tracked)
data/
runs/
target/
```

Some of the main files:

- [BuildBronze.scala](src/main/scala/BuildBronze.scala): loads and validates payment data.
- [BuildEnrichedPayments.scala](src/main/scala/BuildEnrichedPayments.scala): joins payments with merchant history.
- [BuildDailyGpv.scala](src/main/scala/BuildDailyGpv.scala): calculates daily gross payment value and compares results against PostgreSQL.
- [BenchmarkIcebergPruning.scala](src/main/scala/BenchmarkIcebergPruning.scala): tests the effect of partition pruning.
- [ProcessCdcBatch.scala](src/main/scala/ProcessCdcBatch.scala): checks CDC batches, writes them to Iceberg and handles replays.
- [BenchmarkValidationScala.scala](src/main/scala/BenchmarkValidationScala.scala): runs the Scala/Spark CDC validation benchmark.

## Getting started

You'll need a Java runtime compatible with Spark 3.5, sbt and Spark 3.5.10 built for Scala 2.12. Make sure `spark-submit` is available on your PATH.

Build the JAR and run the smoke test:

```bash
sbt package

spark-submit \
  --class SmokeTest \
  --master 'local[2]' \
  --driver-memory 1600m \
  target/scala-2.12/spark-payments_2.12-0.1.0.jar
```

The smoke test counts 100,000 generated rows. It doesn't need PostgreSQL or any external data.

The other experiments require synthetic test datasets generated locally. The CDC experiments also need a PostgreSQL lab database. The Python comparisons use the matching V1 Python implementation from the fintech-payments project. The Python reference builder generates the schema contract used by the Scala programs.

The script at `scripts/run-iceberg.sh` sets up a local Iceberg catalog. You may need to change the Spark installation path to match your machine.

For the PostgreSQL fixture builder, set the `SPARK_PAYMENTS_DB_PASSWORD` environment variable. Only use a dedicated lab database with empty source tables. The script writes synthetic data, and credentials and generated data should never be committed.

## What's next

The repeated one-million-event validation benchmark is complete. I still need to repeat the 200,000-event incremental benchmark and investigate larger transformation runs.

I also want to make the setup easier to reproduce on another machine. Some of the scripts currently rely on my local directory structure.

Ultimately, I want to understand when Spark is worth using and when the simpler Python implementation makes more sense.
