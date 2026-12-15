# Spark Payments — Performance and Correctness Lab

A hands-on data engineering project exploring Apache Spark, Scala and Apache Iceberg with synthetic payments data.

After building my [fintech-payments platform](https://github.com/ashleyesau/fintech-payments) in Python, I wanted to understand what changes when the same kinds of workloads move into Spark. I kept the domain familiar so I could focus on execution: how Spark joins and partitions data, where memory goes, how storage layout affects reads, and how to preserve correctness when reimplementing CDC logic.

This is a local experimentation lab, not a production deployment. The goal is to measure the trade-offs rather than assume that a different engine is faster.

## What I built

| Area | Experiments |
| --- | --- |
| Payments pipeline | Typed Bronze transactions, merchant history (SCD Type 2), temporal enrichment and daily merchant GPV |
| Spark execution | Join strategies, skewed merchant traffic, salted joins, partitioning, caching and wide versus narrow inputs |
| Storage | NDJSON versus Parquet, Iceberg partition pruning, compression (uncompressed, Snappy, Zstandard), snapshots and file compaction |
| CDC | Reconciliation against PostgreSQL source effects, replay handling, batch identity and content hashing, failure injection around Iceberg appends |
| Python vs Scala | Bronze transformation and pass-1 validation benchmarks against the Python implementation, including full and incremental workloads |

Correctness is part of the experiment. The programs check row counts, keys, schemas and output parity against reference results where applicable. The CDC probes also exercise conflicting replays, incomplete transactions, invalid types, malformed inputs and content-hash parity.

## Latest benchmark: one million CDC events

I ran the same synthetic pass-1 validation workload three times with each implementation on a 2017 MacBook Air (8 GiB RAM). Spark ran locally with two cores and a 1,600 MiB driver allocation; Python used two workers.

| Metric | Python | Scala / Spark |
| --- | ---: | ---: |
| Median internal elapsed time | 136.825 s | 55.159 s |
| Median external elapsed time | 141.35 s | 63.95 s |
| Median process CPU time | 142.58 s | 140.86 s |
| Median peak RSS (relative to Python) | 1.00× | 4.27× |

**2.48× speedup in median internal elapsed time**, a 59.69% reduction.

All six benchmark runs produced identical summaries and identity/content digests. The three Spark applications each completed 32 successful tasks, with no shuffle or execution spill.

Spark was faster for this workload, but its substantially higher peak memory usage matters, especially on a constrained machine. This is a local validation benchmark, not a claim about full-pipeline speed or distributed production performance.

[Read the measured results and limitations (EXP-019)](docs/benchmarks/exp019-validation-1m.md).

## Stack

| Component | Version |
| --- | --- |
| Scala | 2.12.18 |
| Apache Spark | 3.5.10 |
| Apache Iceberg Spark runtime | 1.12.0 |
| sbt | 1.13.1 |
| PostgreSQL | Source data and reconciliation fixture |
| Python | Fixture generation and comparison with the existing CDC / Bronze implementation |

## Repository structure

```text
spark-payments/
├── build.sbt
├── project/
├── src/main/scala/              # Spark jobs, validators and benchmark programs
├── scripts/                     # Python fixtures, reference outputs and run helpers
└── docs/benchmarks/             # Measured benchmark results

# Generated locally (not tracked)
data/
runs/
target/
```

Some useful starting points:

- [BuildBronze.scala](src/main/scala/BuildBronze.scala) — typed input and data quality checks
- [BuildEnrichedPayments.scala](src/main/scala/BuildEnrichedPayments.scala) — payment enrichment against merchant history
- [BuildDailyGpv.scala](src/main/scala/BuildDailyGpv.scala) — daily merchant aggregation and PostgreSQL result comparison
- [BenchmarkIcebergPruning.scala](src/main/scala/BenchmarkIcebergPruning.scala) — partition pruning experiment
- [ProcessCdcBatch.scala](src/main/scala/ProcessCdcBatch.scala) — batch reconciliation, append and replay checks
- [BenchmarkValidationScala.scala](src/main/scala/BenchmarkValidationScala.scala) — Scala/Spark pass-1 validator

## Getting started

Install a Java runtime compatible with Spark 3.5, sbt, and Spark 3.5.10 built for Scala 2.12. Ensure `spark-submit` is on your PATH.

From the repository root, build the JAR and run the self-contained smoke test:

```bash
sbt package

spark-submit \
  --class SmokeTest \
  --master 'local[2]' \
  --driver-memory 1600m \
  target/scala-2.12/spark-payments_2.12-0.1.0.jar
```

The smoke test counts 100,000 generated Spark rows and does not require PostgreSQL or external data.

The data-dependent experiments are not yet a one-command setup from a fresh clone. They require locally generated synthetic fixtures, a prepared PostgreSQL lab database for source reconciliation, and, for the Python comparisons, the matching V1 implementation from the fintech-payments project. The Python reference builder also produces the schema contract consumed by the Scala validation and transformation programs.

The Iceberg launcher at `scripts/run-iceberg.sh` configures a local Hadoop catalog. Review its Spark installation path before using it on another machine.

For the PostgreSQL fixture builder, supply your local database password through the `SPARK_PAYMENTS_DB_PASSWORD` environment variable. Use a dedicated lab database, not a production database; the script requires empty source tables and writes synthetic fixtures. Do not commit credentials or generated data.

## Current limitations and next steps

- The benchmarks run on a single laptop using synthetic data.
- The full 1M validation comparison is documented, but the repeated 200K incremental comparison and larger transformation repeats remain open.
- Memory usage is a meaningful trade-off: faster elapsed time does not imply lower resource consumption.
- Fixture setup and experiment reproduction need further documentation and more portable paths.

The question I want to answer next is where Spark's execution model provides a meaningful advantage, and where the simpler Python implementation is the better engineering choice.
